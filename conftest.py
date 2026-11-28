import pytest
from fastapi.testclient import TestClient

from config import Settings
from database import build_event_store
from server import create_app
from storage import build_blob_store


@pytest.fixture
def make_settings(tmp_path):
    def make(**overrides):
        values = {
            "webhook_secret": "test-only-secret",
            "webhook_secret_previous": None,
            "event_handler": None,
            "database_path": tmp_path / "events.sqlite3",
            "storage_path": tmp_path / "blobs",
            "max_body_bytes": 1024,
        }
        return Settings(_env_file=None, **{**values, **overrides})

    return make


@pytest.fixture
def settings(make_settings):
    return make_settings()


@pytest.fixture
def client(settings):
    with TestClient(create_app(settings)) as client:
        yield client


@pytest.fixture
def store(settings):
    return build_event_store(settings)


@pytest.fixture
def blobs(settings):
    return build_blob_store(settings)
