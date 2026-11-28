import base64
import binascii
import hashlib
import hmac
import json
import logging
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from starlette.concurrency import run_in_threadpool

from config import Settings
from database import EventStore, build_event_store
from logging_config import configure_logging
from models import WebhookEvent
from storage import BlobStore, build_blob_store

logger = logging.getLogger("webhook.server")


def rejected(status_code: int, reason: str, detail: str) -> HTTPException:
    logger.warning("webhook.rejected", extra={"reason": reason, "status_code": status_code})
    return HTTPException(status_code=status_code, detail=detail)


def signature_is_valid(settings: Settings, body: bytes, signature: str) -> bool:
    valid = False
    for secret in (settings.webhook_secret, settings.webhook_secret_previous):
        if secret is None:
            continue
        expected = "sha256=" + hmac.new(
            secret.get_secret_value().encode(), body, hashlib.sha256
        ).hexdigest()
        # Every configured secret is checked so timing does not reveal which matched.
        valid |= hmac.compare_digest(expected.encode(), signature.encode())
    return valid


def persist_event(
    database: EventStore, storage: BlobStore, event: WebhookEvent, content: bytes | None
) -> tuple[int, bool]:
    """Store an event once; returns (id, created). Redeliveries return the original ID."""
    existing = database.find_event(event.event_id)
    if existing is not None:
        return existing, False

    key = storage.put(content) if content is not None else None
    try:
        event_pk, created = database.insert_event(event, key)
    except Exception:
        # The insert may have committed before the failure surfaced, so the blob
        # may already be referenced. Deleting it could lose the document of an
        # event the sender will redeliver; reconcile-blobs removes real orphans.
        if key is not None:
            logger.warning("webhook.blob_unconfirmed", extra={"storage_key": key})
        raise
    if not created and key is not None:
        # Another delivery of this event committed first; only our copy is orphaned.
        try:
            storage.delete(key)
        except Exception:
            logger.warning("webhook.blob_cleanup_failed", extra={"storage_key": key}, exc_info=True)
    return event_pk, created


def failing_dependencies(app: FastAPI) -> list[str]:
    checks = {"database": app.state.database, "storage": app.state.storage}
    failed = []
    for name, dependency in checks.items():
        try:
            dependency.healthcheck()
        except Exception:
            logger.warning("readiness.check_failed", extra={"dependency": name}, exc_info=True)
            failed.append(name)
    return failed


def create_app(settings: Settings | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.settings = settings or Settings()
        configure_logging(app.state.settings.log_level)
        app.state.database = build_event_store(app.state.settings)
        app.state.storage = build_blob_store(app.state.settings)
        yield

    app = FastAPI(lifespan=lifespan)

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/ready")
    async def ready(request: Request):
        failed = await run_in_threadpool(failing_dependencies, request.app)
        if failed:
            return JSONResponse(status_code=503, content={"status": "unavailable", "failed": failed})
        return {"status": "ready"}

    @app.post("/webhook")
    async def webhook(request: Request):
        started = time.perf_counter()
        settings = request.app.state.settings
        if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
            raise rejected(415, "unsupported_content_type", "Expected application/json")

        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > settings.max_body_bytes:
                raise rejected(413, "body_too_large", "Request body too large")

        if not signature_is_valid(settings, bytes(body), request.headers.get("X-Webhook-Signature", "")):
            raise rejected(401, "invalid_signature", "Invalid signature")

        try:
            event = WebhookEvent.model_validate_json(body)
            content = (
                base64.b64decode(event.document.content_base64, validate=True)
                if event.document is not None
                else None
            )
            json.dumps(event.metadata, allow_nan=False)
        except (ValidationError, ValueError, binascii.Error):
            raise rejected(422, "invalid_payload", "Invalid webhook payload")

        try:
            event_pk, created = await run_in_threadpool(
                persist_event,
                request.app.state.database,
                request.app.state.storage,
                event,
                content,
            )
        except Exception:
            logger.exception("webhook.persist_failed", extra={"event_id": event.event_id})
            raise HTTPException(status_code=503, detail="Unable to persist the event")

        logger.info(
            "webhook.accepted" if created else "webhook.duplicate",
            extra={
                "event_id": event.event_id,
                "event_type": event.event_type,
                "id": event_pk,
                "duration_ms": round((time.perf_counter() - started) * 1000, 1),
            },
        )
        return {"id": event_pk, "status": "received"}

    return app


app = create_app()
