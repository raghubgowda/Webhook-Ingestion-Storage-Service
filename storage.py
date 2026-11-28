import os
import tempfile
from collections.abc import Callable, Iterator
from datetime import datetime
from pathlib import Path
from typing import Protocol
from uuid import uuid4

from config import Settings


class BlobStore(Protocol):
    """Where document bytes live. Keys are chosen by the store and are opaque."""

    def put(self, content: bytes) -> str: ...

    def get(self, key: str) -> bytes: ...

    def delete(self, key: str) -> None: ...

    def list_keys_older_than(self, cutoff: datetime) -> Iterator[str]: ...

    def healthcheck(self) -> None:
        """Raise if the store cannot currently be used."""


class LocalBlobStore:
    """Development adapter that keeps one file per blob in a local directory."""

    def __init__(self, path: Path):
        self.path = path
        self.path.mkdir(parents=True, exist_ok=True)

    def _path_for(self, key: str) -> Path:
        if not key or Path(key).name != key or key in {".", ".."}:
            raise ValueError(f"Invalid storage key: {key!r}")
        return self.path / key

    def put(self, content: bytes) -> str:
        key = uuid4().hex
        path = self.path / key
        with path.open("xb") as file:
            try:
                file.write(content)
            except Exception:
                path.unlink(missing_ok=True)
                raise
        return key

    def get(self, key: str) -> bytes:
        return self._path_for(key).read_bytes()

    def delete(self, key: str) -> None:
        self._path_for(key).unlink(missing_ok=True)

    def list_keys_older_than(self, cutoff: datetime) -> Iterator[str]:
        threshold = cutoff.timestamp()
        with os.scandir(self.path) as entries:
            for entry in entries:
                try:
                    old = entry.is_file(follow_symlinks=False) and entry.stat().st_mtime < threshold
                except FileNotFoundError:
                    continue  # deleted while listing, such as a duplicate delivery's own blob
                if old:
                    yield entry.name

    def healthcheck(self) -> None:
        with tempfile.TemporaryFile(dir=self.path):
            pass


# A cloud object-store adapter is added by implementing BlobStore and registering
# it here once a vendor is selected; nothing else in the application changes.
STORAGE_BACKENDS: dict[str, Callable[[Settings], BlobStore]] = {
    "local": lambda settings: LocalBlobStore(settings.storage_path),
}


def build_blob_store(settings: Settings) -> BlobStore:
    try:
        factory = STORAGE_BACKENDS[settings.storage_backend]
    except KeyError:
        available = ", ".join(sorted(STORAGE_BACKENDS))
        raise ValueError(
            f"Unsupported STORAGE_BACKEND {settings.storage_backend!r}; available: {available}"
        ) from None
    return factory(settings)
