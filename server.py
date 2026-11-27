import base64
import binascii
import hashlib
import hmac
import json
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from pydantic import ValidationError
from starlette.concurrency import run_in_threadpool

from config import Settings
from database import Database
from models import WebhookEvent
from storage import LocalStorage


def create_app(settings: Settings | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.settings = settings or Settings()
        app.state.database = Database(app.state.settings.database_path)
        app.state.storage = LocalStorage(app.state.settings.storage_path)
        yield

    app = FastAPI(lifespan=lifespan)

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.post("/webhook")
    async def webhook(request: Request):
        if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
            raise HTTPException(status_code=415, detail="Expected application/json")

        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > request.app.state.settings.max_body_bytes:
                raise HTTPException(status_code=413, detail="Request body too large")

        expected = "sha256=" + hmac.new(
            request.app.state.settings.webhook_secret.get_secret_value().encode(),
            body,
            hashlib.sha256,
        ).hexdigest()
        signature = request.headers.get("X-Webhook-Signature", "")
        if not hmac.compare_digest(expected.encode(), signature.encode()):
            raise HTTPException(status_code=401, detail="Invalid signature")

        try:
            event = WebhookEvent.model_validate_json(body)
            content = (
                base64.b64decode(event.document.content_base64, validate=True)
                if event.document is not None
                else None
            )
            json.dumps(event.metadata, allow_nan=False)
        except (ValidationError, ValueError, binascii.Error):
            raise HTTPException(status_code=422, detail="Invalid webhook payload")

        def persist() -> int:
            storage = request.app.state.storage
            key = storage.put(content) if content is not None else None
            try:
                return request.app.state.database.save(event, key)
            except Exception:
                if key is not None:
                    storage.delete(key)
                raise

        event_id = await run_in_threadpool(persist)
        return {"id": event_id, "status": "received"}

    return app


app = create_app()
