## Summary

Hardens the service for production without choosing a cloud vendor. Persistence and blob
storage are now ports (`EventStore`, `BlobStore`) with SQLite and local-disk adapters behind
them. Adding a managed database or object store later means writing one adapter and selecting
it with `DATABASE_BACKEND` / `STORAGE_BACKEND`. No new dependencies; `requirements.txt` is
unchanged.

## Changes

- **Ports and adapters:** `EventStore` (`SQLiteEventStore`) and `BlobStore` (`LocalBlobStore`,
  renamed from `LocalStorage`), chosen through backend registries.
- **Idempotent ingestion:** `event_id` is required; a redelivery returns 200 without a second
  write (first write wins).
- **Failure semantics:** persistence failures return 503; `/ready` checks the database and
  blob storage, `/health` stays a liveness check.
- **Durable processing:** versioned schema (`PRAGMA user_version`, forward-only migrations).
  Events are a transactional outbox with attempts, a lease and a retry time. `worker.py` adds
  lease fencing, exponential backoff and crash-loop detection.
- **Operations:** `python -m cli worker | requeue-failed | reconcile-blobs`; secret rotation
  with `WEBHOOK_SECRET_PREVIOUS`; one-JSON-object-per-line application logs on stdout that
  never contain secrets, signatures or bodies; validation errors do not echo secrets.
- **Docs:** README covers the architecture, configuration, webhook contract, operations and
  what is deferred.

## Breaking changes

- `event_id` is required.
- Prototype databases are not migrated: delete `data/` (development data only).
- Persistence failures return 503.
- When saving an event fails ambiguously the uploaded blob is kept (logged as
  `webhook.blob_unconfirmed`); `reconcile-blobs` removes genuine orphans.
- Whitespace-only secrets are rejected.
- `LocalStorage` is now `LocalBlobStore`.

## Deliberately not included

Waiting on a vendor choice: PostgreSQL and object-storage adapters, a managed-queue relay,
secret-manager integration, infrastructure as code, TLS and ingress, autoscaling, a metrics
and tracing backend.

Waiting on a new dependency or a separate decision: JSON-formatted uvicorn logs (its startup
and access lines stay plain text), a linter and type checker, provider-specific signature
schemes and replay checks, a retention policy, Dependabot.

Planned as a separate PR: a platform-neutral container image and a CI workflow (tests on
Python 3.11 and 3.12 plus an image smoke test).

## Verification

- Before the work was finished, one local run of `tests/test_webhook.py` gave 21 passed and
  3 failed; all three were bugs in the tests and have been fixed.
- **The final code and tests have not been executed.** Test execution was not available while
  this was written. In its place: a static check (3.11 grammar, unused imports, 3.12-only
  f-strings) is clean on all 16 `.py` files, and an independent read-only review traced every
  test against the implementation and found none that would fail.
- This PR adds no CI workflow, so please run `python -m pytest` before merging.
