import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from models import WebhookEvent


class Database:
    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS webhook_events (
                    id INTEGER PRIMARY KEY,
                    event_type TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    metadata TEXT NOT NULL,
                    storage_key TEXT
                )
                """
            )

    def save(self, event: WebhookEvent, storage_key: str | None) -> int:
        with sqlite3.connect(self.path) as connection:
            cursor = connection.execute(
                """
                INSERT INTO webhook_events
                    (event_type, received_at, status, metadata, storage_key)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    event.event_type,
                    datetime.now(timezone.utc).isoformat(),
                    "received",
                    json.dumps(event.metadata, allow_nan=False),
                    storage_key,
                ),
            )
            return cursor.lastrowid
