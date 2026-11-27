# Webhook-Ingestion-Storage-Service
FastAPI webhook ingestion with SQLite metadata and local disk blob storage. Python
3.11 or newer is required. The local backend is intended for development; use
durable storage, TLS, backups and appropriate access controls in deployment.

## Run locally

```sh
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# Set WEBHOOK_SECRET in .env to a long, random shared secret.
uvicorn server:app --reload
```

`GET /health` is a liveness check. Configuration can be set using environment
variables or `.env`: `WEBHOOK_SECRET` is required; `DATABASE_PATH` and
`STORAGE_PATH` select the SQLite file and blob directory, and `MAX_BODY_BYTES`
limits the complete JSON request body (default 10 MiB). Keep the secret and
stored data private. SQLite and the local blob directory must be persistent
across restarts.

## Webhook contract

Send `POST /webhook` with `Content-Type: application/json` and
`X-Webhook-Signature: sha256=<hex digest>`. The digest is HMAC-SHA256 of the
**exact request body bytes**, using the UTF-8 encoded `WEBHOOK_SECRET` as the
key. Sign the body after serialization, not a parsed or reserialized version.
Example body:

```json
{"event_type":"document.created","metadata":{"source":"example"},"document":{"content_base64":"aGVsbG8="}}
```

`event_type` is required; `metadata` is an optional JSON object for structured,
non-binary metadata, and `document` is optional. When present, it must contain
the document's standard base64-encoded bytes in `content_base64`. Do not put
binary or base64 content in `metadata`. The service does not fetch document
URLs; send document bytes in this field instead. Unknown top-level and document
fields are rejected. The database stores the event type, UTC receipt time,
`received` status, metadata and generated blob key, never the document field.
`received` means persisted, not processed; no downstream worker is included.

Successful requests return `200` with the event ID after persistence. Invalid
signatures return `401`, malformed payloads `422`, unsupported content types
`415`, and oversized bodies `413`. Storage or database failures do not return
success. Providers may retry requests; this service does not deduplicate them.

For testing an external provider locally, run `ngrok http 8000`, configure its
HTTPS forwarding URL with the `/webhook` path, and configure the provider to
send the signature format above. Do not expose a development instance with a
weak secret or sensitive data.

Run tests with `python -m pytest`.
