import base64
import hashlib
import hmac
import json
import sqlite3

import pytest
from fastapi.testclient import TestClient

from config import Settings
from server import create_app


@pytest.fixture
def client(tmp_path):
    settings = Settings(
        webhook_secret="test-only-secret",
        database_path=tmp_path / "events.sqlite3",
        storage_path=tmp_path / "blobs",
        max_body_bytes=1024,
        _env_file=None,
    )
    with TestClient(create_app(settings)) as client:
        yield client


def signed(body: bytes) -> dict[str, str]:
    digest = hmac.new(b"test-only-secret", body, hashlib.sha256).hexdigest()
    return {"Content-Type": "application/json", "X-Webhook-Signature": f"sha256={digest}"}


def rows(client):
    with sqlite3.connect(client.app.state.settings.database_path) as connection:
        return connection.execute(
            "SELECT event_type, received_at, status, metadata, storage_key FROM webhook_events"
        ).fetchall()


def test_persists_metadata_and_document_separately(client):
    content = b"\x00binary document\xff"
    body = json.dumps({
        "event_type": "document.created",
        "metadata": {"source": "test"},
        "document": {"content_base64": base64.b64encode(content).decode()},
    }).encode()
    response = client.post("/webhook", content=body, headers=signed(body))

    assert response.status_code == 200
    assert response.json() == {"id": 1, "status": "received"}
    event_type, received_at, status, metadata, key = rows(client)[0]
    assert event_type == "document.created"
    assert received_at.endswith("+00:00")
    assert status == "received"
    assert json.loads(metadata) == {"source": "test"}
    assert (client.app.state.settings.storage_path / key).read_bytes() == content
    assert base64.b64encode(content).decode() not in metadata


def test_event_without_document_and_health(client):
    body = b'{"event_type":"ping"}'
    assert client.get("/health").json() == {"status": "ok"}
    assert client.post("/webhook", content=body, headers=signed(body)).status_code == 200
    assert rows(client)[0][-1] is None


@pytest.mark.parametrize("signature", ["", "sha256=incorrect", "sha256=" + "0" * 64])
def test_invalid_signature_is_not_persisted(client, signature):
    body = b'{"event_type":"ping"}'
    response = client.post(
        "/webhook", content=body,
        headers={"Content-Type": "application/json", "X-Webhook-Signature": signature},
    )
    assert response.status_code == 401
    assert rows(client) == []


@pytest.mark.parametrize("body", [
    b"not json",
    b'{"event_type":""}',
    b'{"event_type":"x","document":{"content_base64":"!"}}',
    b'{"event_type":"x","unexpected":"field"}',
    b'{"event_type":"x","metadata":{"value":NaN}}',
])
def test_invalid_payload_is_not_persisted(client, body):
    assert client.post("/webhook", content=body, headers=signed(body)).status_code == 422
    assert rows(client) == []
    assert list(client.app.state.settings.storage_path.iterdir()) == []


def test_content_type_and_body_limit(client):
    body = b'{"event_type":"ping"}'
    assert client.post("/webhook", content=body).status_code == 415
    large_body = b"x" * 1025
    assert client.post("/webhook", content=large_body, headers=signed(large_body)).status_code == 413
    assert rows(client) == []


def test_database_failure_removes_blob(client, monkeypatch):
    def fail(*args):
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(client.app.state.database, "save", fail)
    body = b'{"event_type":"x","document":{"content_base64":"aGVsbG8="}}'
    with pytest.raises(RuntimeError):
        client.post("/webhook", content=body, headers=signed(body))
    assert list(client.app.state.settings.storage_path.iterdir()) == []
