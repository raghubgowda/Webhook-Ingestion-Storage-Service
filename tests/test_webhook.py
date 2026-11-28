import base64
import hashlib
import hmac
import json
import logging
import sqlite3

import pytest
from fastapi.testclient import TestClient

from server import create_app


def signed(body: bytes, secret: str = "test-only-secret") -> dict[str, str]:
    digest = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return {"Content-Type": "application/json", "X-Webhook-Signature": f"sha256={digest}"}


def event(event_id: str = "evt-1", **fields) -> bytes:
    return json.dumps({"event_id": event_id, "event_type": "ping", **fields}).encode()


def rows(client):
    with sqlite3.connect(client.app.state.settings.database_path) as connection:
        return connection.execute(
            "SELECT event_id, event_type, received_at, status, metadata, storage_key"
            " FROM webhook_events"
        ).fetchall()


def blob_files(client):
    return list(client.app.state.settings.storage_path.iterdir())


def miss_next_lookup(database, monkeypatch):
    """Make only the next duplicate check miss, as if a concurrent delivery had not committed yet."""
    original = database.find_event
    missed = []

    def find_event(event_id):
        if not missed:
            missed.append(event_id)
            return None
        return original(event_id)

    monkeypatch.setattr(database, "find_event", find_event)


def test_persists_metadata_and_document_separately(client):
    content = b"\x00binary document\xff"
    body = event(
        event_type="document.created",
        metadata={"source": "test"},
        document={"content_base64": base64.b64encode(content).decode()},
    )
    response = client.post("/webhook", content=body, headers=signed(body))

    assert response.status_code == 200
    assert response.json() == {"id": 1, "status": "received"}
    event_id, event_type, received_at, status, metadata, key = rows(client)[0]
    assert event_id == "evt-1"
    assert event_type == "document.created"
    assert received_at.endswith("+00:00")
    assert status == "received"
    assert json.loads(metadata) == {"source": "test"}
    assert (client.app.state.settings.storage_path / key).read_bytes() == content
    assert base64.b64encode(content).decode() not in metadata


def test_event_without_document_and_health(client):
    body = event()
    assert client.get("/health").json() == {"status": "ok"}
    assert client.post("/webhook", content=body, headers=signed(body)).status_code == 200
    assert rows(client)[0][-1] is None


@pytest.mark.parametrize("signature", ["", "sha256=incorrect", "sha256=" + "0" * 64])
def test_invalid_signature_is_not_persisted(client, signature):
    body = event()
    response = client.post(
        "/webhook", content=body,
        headers={"Content-Type": "application/json", "X-Webhook-Signature": signature},
    )
    assert response.status_code == 401
    assert rows(client) == []


@pytest.mark.parametrize("body", [
    b"not json",
    b'{"event_id":"e","event_type":""}',
    b'{"event_type":"x"}',
    b'{"event_id":"","event_type":"x"}',
    b'{"event_id":"e","event_type":"x","document":{"content_base64":"!"}}',
    b'{"event_id":"e","event_type":"x","unexpected":"field"}',
    b'{"event_id":"e","event_type":"x","metadata":{"value":NaN}}',
])
def test_invalid_payload_is_not_persisted(client, body):
    assert client.post("/webhook", content=body, headers=signed(body)).status_code == 422
    assert rows(client) == []
    assert blob_files(client) == []


def test_content_type_and_body_limit(client):
    body = event()
    assert client.post("/webhook", content=body).status_code == 415
    large_body = b"x" * 1025
    assert client.post("/webhook", content=large_body, headers=signed(large_body)).status_code == 413
    assert rows(client) == []


def test_redelivered_event_is_stored_once(client):
    body = event(document={"content_base64": "aGVsbG8="})
    first = client.post("/webhook", content=body, headers=signed(body))
    second = client.post("/webhook", content=body, headers=signed(body))

    assert first.status_code == second.status_code == 200
    assert first.json() == second.json() == {"id": 1, "status": "received"}
    assert len(rows(client)) == 1
    assert len(blob_files(client)) == 1


def test_event_ids_are_independent(client):
    for event_id in ("evt-1", "evt-2"):
        body = event(event_id)
        assert client.post("/webhook", content=body, headers=signed(body)).status_code == 200
    assert [row[0] for row in rows(client)] == ["evt-1", "evt-2"]


def test_concurrent_redelivery_discards_the_losing_blob(client, monkeypatch):
    body = event(document={"content_base64": "aGVsbG8="})
    assert client.post("/webhook", content=body, headers=signed(body)).status_code == 200

    # Both deliveries pass the duplicate check before either commits; the unique
    # constraint then makes the second one lose.
    miss_next_lookup(client.app.state.database, monkeypatch)
    response = client.post("/webhook", content=body, headers=signed(body))

    assert response.status_code == 200
    assert response.json() == {"id": 1, "status": "received"}
    assert len(rows(client)) == 1
    assert len(blob_files(client)) == 1


def test_losing_blob_cleanup_failure_does_not_fail_the_request(client, monkeypatch):
    body = event(document={"content_base64": "aGVsbG8="})
    assert client.post("/webhook", content=body, headers=signed(body)).status_code == 200

    def fail(key):
        raise OSError("storage unavailable")

    miss_next_lookup(client.app.state.database, monkeypatch)
    monkeypatch.setattr(client.app.state.storage, "delete", fail)
    response = client.post("/webhook", content=body, headers=signed(body))

    assert response.status_code == 200
    assert response.json() == {"id": 1, "status": "received"}


def test_database_failure_returns_503_and_keeps_the_blob(client, monkeypatch):
    def fail(*args):
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(client.app.state.database, "insert_event", fail)
    body = event(document={"content_base64": "aGVsbG8="})
    response = client.post("/webhook", content=body, headers=signed(body))

    assert response.status_code == 503
    assert rows(client) == []
    # The insert may have committed before it failed, so deleting the blob could
    # destroy a document that is referenced; reconcile-blobs removes real orphans.
    assert len(blob_files(client)) == 1


def test_storage_failure_returns_503(client, monkeypatch):
    def fail(content):
        raise OSError("disk full")

    monkeypatch.setattr(client.app.state.storage, "put", fail)
    body = event(document={"content_base64": "aGVsbG8="})
    assert client.post("/webhook", content=body, headers=signed(body)).status_code == 503
    assert rows(client) == []


def test_previous_secret_is_accepted_during_rotation(make_settings):
    settings = make_settings(webhook_secret_previous="retired-secret")
    with TestClient(create_app(settings)) as client:
        body = event()
        assert client.post("/webhook", content=body, headers=signed(body, "retired-secret")).status_code == 200
        assert client.post("/webhook", content=body, headers=signed(body, "test-only-secret")).status_code == 200
        assert client.post("/webhook", content=body, headers=signed(body, "unknown")).status_code == 401


def test_retired_secret_is_rejected_after_rotation(client):
    body = event()
    assert client.post("/webhook", content=body, headers=signed(body, "retired-secret")).status_code == 401


@pytest.mark.parametrize("blank", ["", "   "])
def test_blank_previous_secret_does_not_accept_a_blank_key(make_settings, blank):
    settings = make_settings(webhook_secret_previous=blank)
    assert settings.webhook_secret_previous is None
    with TestClient(create_app(settings)) as client:
        body = event()
        assert client.post("/webhook", content=body, headers=signed(body, blank)).status_code == 401


def test_ready_reports_dependencies(client, monkeypatch):
    assert client.get("/ready").json() == {"status": "ready"}

    def fail():
        raise RuntimeError("down")

    monkeypatch.setattr(client.app.state.database, "healthcheck", fail)
    response = client.get("/ready")
    assert response.status_code == 503
    assert response.json() == {"status": "unavailable", "failed": ["database"]}
    assert client.get("/health").status_code == 200


def test_requests_are_logged_without_sensitive_data(client, caplog):
    caplog.set_level(logging.INFO)
    body = event(document={"content_base64": "c2VjcmV0LWRvY3VtZW50"})
    for _ in range(2):
        client.post("/webhook", content=body, headers=signed(body))
    client.post("/webhook", content=body, headers=signed(body, "wrong"))

    messages = [record.getMessage() for record in caplog.records if record.name == "webhook.server"]
    assert messages == ["webhook.accepted", "webhook.duplicate", "webhook.rejected"]
    accepted = next(record for record in caplog.records if record.getMessage() == "webhook.accepted")
    assert accepted.event_id == "evt-1"
    assert accepted.event_type == "ping"
    logged = "".join(f"{vars(record)}" for record in caplog.records)
    assert "c2VjcmV0LWRvY3VtZW50" not in logged
    assert "test-only-secret" not in logged
