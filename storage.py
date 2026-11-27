from pathlib import Path
from uuid import uuid4


class LocalStorage:
    def __init__(self, path: Path):
        self.path = path
        self.path.mkdir(parents=True, exist_ok=True)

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

    def delete(self, key: str) -> None:
        (self.path / key).unlink(missing_ok=True)
