import shutil
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

import storage


def test_blobs_round_trip_and_deleting_twice_is_harmless(blobs):
    key = blobs.put(b"content")
    assert blobs.get(key) == b"content"

    blobs.delete(key)
    blobs.delete(key)

    with pytest.raises(FileNotFoundError):
        blobs.get(key)


@pytest.mark.parametrize("key", ["", ".", "..", "../outside", "nested/key", "/etc/passwd"])
def test_keys_cannot_leave_the_blob_directory(blobs, key):
    with pytest.raises(ValueError, match="Invalid storage key"):
        blobs.get(key)
    with pytest.raises(ValueError, match="Invalid storage key"):
        blobs.delete(key)


def test_healthcheck_fails_when_the_directory_is_gone(blobs, settings):
    blobs.healthcheck()

    shutil.rmtree(settings.storage_path)

    with pytest.raises(OSError):
        blobs.healthcheck()


def test_listing_skips_a_blob_deleted_while_scanning(blobs, monkeypatch):
    class Vanished:
        name = "gone"

        def is_file(self, follow_symlinks=True):
            return True

        def stat(self):
            raise FileNotFoundError

    class Entries(list):
        def __enter__(self):
            return self

        def __exit__(self, *exc_info):
            return False

    fake_os = SimpleNamespace(scandir=lambda path: Entries([Vanished()]))
    monkeypatch.setattr(storage, "os", fake_os)

    assert list(blobs.list_keys_older_than(datetime.now(timezone.utc))) == []
