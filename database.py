import json
import sqlite3
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Protocol

from config import Settings
from models import WebhookEvent

# Lifecycle: received -> processing -> processed. A failed attempt puts the event
# back to received (delayed) until attempts run out; it is then parked as failed
# until an operator requeues it.
RECEIVED = "received"
PROCESSING = "processing"
PROCESSED = "processed"
FAILED = "failed"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class StoredEvent:
    id: int
    event_id: str
    event_type: str
    received_at: datetime
    metadata: dict[str, Any]
    storage_key: str | None
    attempts: int


class EventStore(Protocol):
    """Event metadata and the work queue, in one transactional store.

    An event and its queue entry are the same record, so accepting an event is
    atomic: it cannot be stored without also being scheduled for processing.
    """

    def healthcheck(self) -> None:
        """Raise if the store cannot currently be used."""

    def find_event(self, event_id: str) -> int | None:
        """Return the stored ID of a sender event ID that was already accepted."""

    def insert_event(self, event: WebhookEvent, storage_key: str | None) -> tuple[int, bool]:
        """Store an event; returns (id, created). created is False for a duplicate event_id."""

    def claim_next(self, now: datetime, lease_seconds: int) -> StoredEvent | None:
        """Lease the next due event; an event whose lease expired is claimable again."""

    def mark_processed(self, event: StoredEvent) -> bool:
        """Finish a claimed event. Returns False, changing nothing, if its lease was lost."""

    def mark_retry(self, event: StoredEvent, error: str, next_attempt_at: datetime) -> bool:
        """Release a claimed event for another attempt. Returns False if its lease was lost."""

    def mark_failed(self, event: StoredEvent, error: str) -> bool:
        """Park a claimed event as failed. Returns False if its lease was lost."""

    def requeue_failed(self, event_ids: Sequence[int] | None, now: datetime) -> int:
        """Make failed events (all, or the given IDs) due again with a fresh attempt budget."""

    def is_blob_referenced(self, storage_key: str) -> bool: ...


# Append-only: each entry is the list of statements that moves the schema to the
# next version, which is recorded in PRAGMA user_version.
MIGRATIONS: tuple[tuple[str, ...], ...] = (
    (
        """
        CREATE TABLE webhook_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT NOT NULL UNIQUE,
            event_type TEXT NOT NULL,
            received_at TEXT NOT NULL,
            status TEXT NOT NULL
                CHECK (status IN ('received', 'processing', 'processed', 'failed')),
            metadata TEXT NOT NULL,
            storage_key TEXT,
            attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at TEXT NOT NULL,
            locked_until TEXT,
            last_error TEXT
        )
        """,
        "CREATE INDEX ix_webhook_events_queue ON webhook_events (status, next_attempt_at)",
        "CREATE INDEX ix_webhook_events_storage_key ON webhook_events (storage_key)",
    ),
)


def _to_text(value: datetime) -> str:
    # Fixed-width UTC text, so comparing the strings in SQL orders chronologically.
    if value.tzinfo is None:
        raise ValueError("Datetimes must be timezone-aware")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _to_event(row: sqlite3.Row, attempts: int) -> StoredEvent:
    return StoredEvent(
        id=row["id"],
        event_id=row["event_id"],
        event_type=row["event_type"],
        received_at=datetime.fromisoformat(row["received_at"]),
        metadata=json.loads(row["metadata"]),
        storage_key=row["storage_key"],
        attempts=attempts,
    )


class SQLiteEventStore:
    """Development adapter. SQLite serializes writers, so it suits a single node only."""

    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._migrate()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        # Transactions are explicit (isolation_level=None), and the connection is
        # closed here because sqlite3's own context manager only ends transactions.
        connection = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        connection.row_factory = sqlite3.Row
        try:
            yield connection
        finally:
            connection.close()

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        # BEGIN IMMEDIATE takes the write lock up front, so read-then-write steps
        # such as claiming an event are atomic across threads and processes.
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise
            connection.execute("COMMIT")

    def _migrate(self) -> None:
        with self._transaction() as connection:
            current = connection.execute("PRAGMA user_version").fetchone()[0]
            if current > len(MIGRATIONS):
                raise RuntimeError(
                    f"Database schema version {current} is newer than this application supports"
                )
            if current == 0 and connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name = 'webhook_events'"
            ).fetchone():
                raise RuntimeError(
                    f"{self.path} was created by an earlier prototype without a schema version. "
                    "Delete it (development data only) so that it can be recreated."
                )
            for version, statements in enumerate(MIGRATIONS, start=1):
                if version > current:
                    for statement in statements:
                        connection.execute(statement)
                    connection.execute(f"PRAGMA user_version = {version}")

    def healthcheck(self) -> None:
        with self._connect() as connection:
            connection.execute("SELECT 1 FROM webhook_events LIMIT 1").fetchall()

    def find_event(self, event_id: str) -> int | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT id FROM webhook_events WHERE event_id = ?", (event_id,)
            ).fetchone()
        return None if row is None else row["id"]

    def insert_event(self, event: WebhookEvent, storage_key: str | None) -> tuple[int, bool]:
        now = _to_text(utcnow())
        try:
            with self._transaction() as connection:
                cursor = connection.execute(
                    """
                    INSERT INTO webhook_events
                        (event_id, event_type, received_at, status, metadata, storage_key,
                         next_attempt_at)
                    VALUES (?, ?, ?, 'received', ?, ?, ?)
                    """,
                    (
                        event.event_id,
                        event.event_type,
                        now,
                        json.dumps(event.metadata, allow_nan=False),
                        storage_key,
                        now,
                    ),
                )
                return cursor.lastrowid, True
        except sqlite3.IntegrityError:
            # A concurrent delivery of the same event won the unique constraint.
            existing = self.find_event(event.event_id)
            if existing is None:
                raise
            return existing, False

    def claim_next(self, now: datetime, lease_seconds: int) -> StoredEvent | None:
        now_text = _to_text(now)
        with self._transaction() as connection:
            row = connection.execute(
                """
                SELECT * FROM webhook_events
                WHERE (status = 'received' AND next_attempt_at <= ?)
                   OR (status = 'processing' AND locked_until <= ?)
                ORDER BY next_attempt_at, id
                LIMIT 1
                """,
                (now_text, now_text),
            ).fetchone()
            if row is None:
                return None
            attempts = row["attempts"] + 1
            connection.execute(
                """
                UPDATE webhook_events
                SET status = 'processing', attempts = ?, locked_until = ?
                WHERE id = ?
                """,
                (attempts, _to_text(now + timedelta(seconds=lease_seconds)), row["id"]),
            )
            return _to_event(row, attempts)

    def _finish(
        self,
        event: StoredEvent,
        status: str,
        error: str | None,
        next_attempt_at: datetime | None = None,
    ) -> bool:
        # The attempt number is a fencing token: a worker whose lease expired and
        # was reclaimed cannot overwrite the outcome of the newer attempt.
        with self._transaction() as connection:
            cursor = connection.execute(
                """
                UPDATE webhook_events
                SET status = ?, last_error = ?, locked_until = NULL,
                    next_attempt_at = COALESCE(?, next_attempt_at)
                WHERE id = ? AND status = 'processing' AND attempts = ?
                """,
                (
                    status,
                    error,
                    None if next_attempt_at is None else _to_text(next_attempt_at),
                    event.id,
                    event.attempts,
                ),
            )
            return cursor.rowcount == 1

    def mark_processed(self, event: StoredEvent) -> bool:
        return self._finish(event, PROCESSED, None)

    def mark_retry(self, event: StoredEvent, error: str, next_attempt_at: datetime) -> bool:
        return self._finish(event, RECEIVED, error, next_attempt_at)

    def mark_failed(self, event: StoredEvent, error: str) -> bool:
        return self._finish(event, FAILED, error)

    def requeue_failed(self, event_ids: Sequence[int] | None, now: datetime) -> int:
        query = """
            UPDATE webhook_events
            SET status = 'received', attempts = 0, next_attempt_at = ?, locked_until = NULL
            WHERE status = 'failed'
        """
        parameters: list[Any] = [_to_text(now)]
        if event_ids is not None:
            if not event_ids:
                return 0
            query += f" AND id IN ({', '.join('?' * len(event_ids))})"
            parameters.extend(event_ids)
        with self._transaction() as connection:
            return connection.execute(query, parameters).rowcount

    def is_blob_referenced(self, storage_key: str) -> bool:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT 1 FROM webhook_events WHERE storage_key = ? LIMIT 1", (storage_key,)
            ).fetchone()
        return row is not None


# A PostgreSQL adapter is added by implementing EventStore and registering it
# here once the managed database is selected; nothing else in the application
# changes.
DATABASE_BACKENDS: dict[str, Callable[[Settings], EventStore]] = {
    "sqlite": lambda settings: SQLiteEventStore(settings.database_path),
}


def build_event_store(settings: Settings) -> EventStore:
    try:
        factory = DATABASE_BACKENDS[settings.database_backend]
    except KeyError:
        available = ", ".join(sorted(DATABASE_BACKENDS))
        raise ValueError(
            f"Unsupported DATABASE_BACKEND {settings.database_backend!r}; available: {available}"
        ) from None
    return factory(settings)
