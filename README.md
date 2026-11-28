# Webhook-Ingestion-Storage-Service
FastAPI service that receives signed webhooks, stores each event's metadata in a
database and its optional document in blob storage, and hands received events to a
background worker. Python 3.11 or newer is required.

The application is **infrastructure-neutral**. It reaches the database and blob
storage through small interfaces, and only local development adapters (SQLite and a
local directory) ship today, so nothing here depends on a particular cloud. See
[Deferred until a platform is chosen](#deferred-until-a-platform-is-chosen).

## Architecture

| Concern | Interface | Shipped adapter | Selected by |
| --- | --- | --- | --- |
| Event metadata and work queue | `EventStore` in `database.py` | `SQLiteEventStore` | `DATABASE_BACKEND` |
| Document bytes | `BlobStore` in `storage.py` | `LocalBlobStore` | `STORAGE_BACKEND` |
| Event processing | `EventHandler` in `worker.py` | none, you provide it | `EVENT_HANDLER` |

To support a platform, implement the interface and register it in
`DATABASE_BACKENDS` or `STORAGE_BACKENDS`; nothing else changes. An event and its
queue entry are one record in the `EventStore`, so accepting an event is a single
atomic write (a transactional outbox): it cannot be stored without being queued.

`POST /webhook` verifies the signature, writes the document to the blob store,
inserts the event as `received` and responds `200`. A separate worker claims
`received` events, runs your handler and marks them `processed`.

## Run locally

```sh
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# Set WEBHOOK_SECRET in .env to a long, random shared secret.
uvicorn server:app --reload
```

Process events in a second terminal with `python -m cli worker` once
`EVENT_HANDLER` is set (see [Processing events](#processing-events)).

## Configuration

Settings come from environment variables or `.env` (see `.env.example`).

| Variable | Default | Purpose |
| --- | --- | --- |
| `WEBHOOK_SECRET` | required | HMAC key shared with the sender |
| `WEBHOOK_SECRET_PREVIOUS` | unset | Also accepted while rotating the secret |
| `DATABASE_BACKEND` | `sqlite` | Which `EventStore` adapter to use |
| `DATABASE_PATH` | `data/webhooks.sqlite3` | SQLite file (SQLite adapter) |
| `STORAGE_BACKEND` | `local` | Which `BlobStore` adapter to use |
| `STORAGE_PATH` | `data/blobs` | Blob directory (local adapter) |
| `MAX_BODY_BYTES` | `10485760` | Limit for the complete JSON request body |
| `LOG_LEVEL` | `INFO` | Log verbosity |
| `EVENT_HANDLER` | unset | `package.module:function` that processes events; required by the worker |
| `WORKER_POLL_SECONDS` | `1` | Wait between polls when no event is due |
| `WORKER_LEASE_SECONDS` | `300` | How long a claimed event is reserved before another worker may retry it; keep it longer than your slowest handler |
| `WORKER_MAX_ATTEMPTS` | `8` | Attempts before an event is parked as `failed` |
| `WORKER_RETRY_BASE_SECONDS`, `WORKER_RETRY_MAX_SECONDS` | `5`, `900` | Exponential backoff between attempts, and its cap |

Keep the secrets and stored data private. The SQLite file and blob directory must
persist across restarts, and the SQLite adapter supports a single node only.

## Webhook contract

Send `POST /webhook` with `Content-Type: application/json` and
`X-Webhook-Signature: sha256=<hex digest>`. The digest is HMAC-SHA256 of the
**exact request body bytes**, using the UTF-8 encoded `WEBHOOK_SECRET` as the
key. Sign the body after serialization, not a parsed or reserialized version.
Example body:

```json
{"event_id":"evt_123","event_type":"document.created","metadata":{"source":"example"},"document":{"content_base64":"aGVsbG8="}}
```

`event_id` and `event_type` are required. `event_id` is chosen by the sender, is
unique per event and is **identical on every redelivery**, so use the provider's own
event ID: it is the idempotency key. `metadata` is an optional JSON object for
structured, non-binary metadata, and `document` is optional. When present, it must
contain the document's standard base64-encoded bytes in `content_base64`. Do not put
binary or base64 content in `metadata`. The service does not fetch document URLs;
send document bytes in this field instead. Unknown top-level and document fields are
rejected. The database stores the event ID and type, UTC receipt time, status,
metadata and generated blob key, never the document field.

| Status | Meaning |
| --- | --- |
| `200` | Persisted: `{"id": <id>, "status": "received"}`. A redelivered `event_id` returns the original ID and stores nothing new; the first delivery wins and a different body for a known `event_id` is ignored. |
| `401` | Missing or invalid signature. |
| `413` | Body larger than `MAX_BODY_BYTES`. |
| `415` | Content type is not `application/json`. |
| `422` | Malformed payload, including a missing `event_id`. |
| `503` | Storage or database failure. Nothing was acknowledged, so the sender should retry; retrying is safe because of `event_id`. |

`received` means persisted, not processed.

For testing an external provider locally, run `ngrok http 8000`, configure its
HTTPS forwarding URL with the `/webhook` path, and configure the provider to
send the signature format above. Do not expose a development instance with a
weak secret or sensitive data.

## Processing events

Events are processed by a worker, a separate process from the web server:

```sh
EVENT_HANDLER=handlers:process python -m cli worker
```

The handler is any importable callable taking `(event, storage)`: a `StoredEvent`
(`id`, `event_id`, `event_type`, `received_at`, `metadata`, `storage_key`,
`attempts`) and the `BlobStore`. Return normally to succeed and raise to fail the
attempt:

```python
def process(event, storage):
    document = storage.get(event.storage_key) if event.storage_key else None
    ...
```

Delivery is **at-least-once**: an event can run again after a crash or when its lease
expires, so a handler must be idempotent. Do not put document contents in exception
messages, which are logged and stored with the event.

An event moves `received` → `processing` → `processed`. A failed attempt returns it
to `received` after an exponential backoff; after `WORKER_MAX_ATTEMPTS` it is parked
as `failed`. Several workers can run at once, and on `SIGTERM` or `SIGINT` a worker
finishes the event in progress before exiting.

## Operations

The commands use the same settings as the web server:

```sh
python -m cli requeue-failed --all     # or: --id 12 15
python -m cli reconcile-blobs          # dry run: lists unreferenced blobs older than 24 hours
python -m cli reconcile-blobs --delete
```

- `GET /health` is a liveness check. `GET /ready` is a readiness check: it returns
  `503` and the failing dependencies unless the database and blob storage both respond.
- Application logs are one JSON object per line on stdout. Events include `webhook.accepted`,
  `webhook.duplicate`, `webhook.rejected` (with a `reason`), `webhook.persist_failed`,
  `webhook.blob_unconfirmed`, `worker.processed`, `worker.retry_scheduled`,
  `worker.failed`, `worker.abandoned` and `worker.lease_lost`. Secrets, signatures,
  request bodies and documents are not logged. uvicorn's own startup, error and access
  lines keep its plain-text format; only the application's events are JSON.
- If saving an event fails in a way that may have committed it (logged as
  `webhook.blob_unconfirmed`), the uploaded blob is kept, because deleting it could lose
  the document of an event the sender redelivers. `reconcile-blobs` removes genuine
  orphans once they are older than `--grace-seconds`.
- To rotate the secret: set `WEBHOOK_SECRET_PREVIOUS` to the current secret and
  `WEBHOOK_SECRET` to the new one, then deploy; switch the sender to the new secret;
  finally remove `WEBHOOK_SECRET_PREVIOUS` and deploy again.
- The schema is versioned with forward-only migrations applied at startup. Databases
  created by earlier prototype versions have no `event_id` and are not migrated:
  delete `data/` (development data only) and let it be recreated.

## Deferred until a platform is chosen

These depend on the hosting vendor, so they are intentionally not built in yet. Each
one plugs in behind the interfaces above:

- A managed-database `EventStore` adapter (for example PostgreSQL) with its driver,
  pooling and multi-node queue claiming.
- An object-storage `BlobStore` adapter.
- Publishing from the outbox to a managed queue, if the in-database queue is outgrown.
- Secret-manager integration, TLS and ingress, infrastructure as code, a metrics and
  tracing backend, autoscaling, backups and retention.

Also still open, independent of the platform: a container image for the web server and
the worker, a CI workflow, provider-specific signature schemes and replay (timestamp)
checks, and a retention policy for stored events and documents.

Run tests with `python -m pytest`.
