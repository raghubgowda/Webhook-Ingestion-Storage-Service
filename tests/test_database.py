import sqlite3
import threading
from contextlib import closing
from datetime import timedelta

import pytest

from database import MIGRATIONS, SQLiteEventStore, utcnow
from models import WebhookEvent


def make_event(event_id="evt-1", **fields):
    return WebhookEvent(event_id=event_id, event_type="ping", **fields)


def set_user_version(path, version):
    with closing(sqlite3.connect(path)) as connection:
        connection.execute(f"PRAGMA user_version = {version}")
        connection.commit()


def test_reopening_an_existing_database_keeps_its_data(settings):
    first = SQLiteEventStore(settings.database_path)
    first.insert_event(make_event(), "blob-key")

    second = SQLiteEventStore(settings.database_path)

    assert second.find_event("evt-1") == 1
    with closing(sqlite3.connect(settings.database_path)) as connection:
        assert connection.execute("PRAGMA user_version").fetchone()[0] == len(MIGRATIONS)


def test_database_from_a_newer_release_is_rejected(settings):
    SQLiteEventStore(settings.database_path)
    set_user_version(settings.database_path, len(MIGRATIONS) + 1)

    with pytest.raises(RuntimeError, match="newer"):
        SQLiteEventStore(settings.database_path)


def test_unversioned_prototype_database_is_rejected(settings):
    with closing(sqlite3.connect(settings.database_path)) as connection:
        connection.execute("CREATE TABLE webhook_events (id INTEGER PRIMARY KEY)")
        connection.commit()

    with pytest.raises(RuntimeError, match="prototype"):
        SQLiteEventStore(settings.database_path)


def test_insert_returns_the_original_id_for_a_repeated_event_id(store):
    assert store.insert_event(make_event(), "first-blob") == (1, True)
    assert store.insert_event(make_event(), "second-blob") == (1, False)
    assert store.insert_event(make_event("evt-2"), None) == (2, True)
    assert store.is_blob_referenced("first-blob")
    assert not store.is_blob_referenced("second-blob")


def test_concurrent_inserts_of_one_event_id_create_one_row(store):
    attempts = 8
    barrier = threading.Barrier(attempts)
    results = []

    def insert():
        barrier.wait()
        results.append(store.insert_event(make_event(), None))

    threads = [threading.Thread(target=insert) for _ in range(attempts)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sorted(created for _, created in results) == [False] * (attempts - 1) + [True]
    assert {event_pk for event_pk, _ in results} == {1}


def test_claimed_event_carries_the_stored_fields(store):
    store.insert_event(make_event(metadata={"source": "test", "nested": {"n": 1}}), "blob-key")

    event = store.claim_next(utcnow(), 60)

    assert event.id == 1
    assert event.event_id == "evt-1"
    assert event.event_type == "ping"
    assert event.metadata == {"source": "test", "nested": {"n": 1}}
    assert event.storage_key == "blob-key"
    assert event.attempts == 1
    assert event.received_at.utcoffset() == timedelta(0)


def test_events_are_claimed_oldest_first_and_only_once(store):
    for event_id in ("a", "b"):
        store.insert_event(make_event(event_id), None)

    claimed = [store.claim_next(utcnow(), 60) for _ in range(3)]

    assert [event.event_id for event in claimed[:2]] == ["a", "b"]
    assert claimed[2] is None


def test_event_is_claimable_again_only_after_its_lease_expires(store):
    store.insert_event(make_event(), None)
    start = utcnow()

    first = store.claim_next(start, 60)
    assert store.claim_next(start + timedelta(seconds=59), 60) is None
    second = store.claim_next(start + timedelta(seconds=61), 60)

    assert (first.attempts, second.attempts) == (1, 2)


def test_a_stale_attempt_cannot_overwrite_the_current_one(store):
    store.insert_event(make_event(), None)
    stale = store.claim_next(utcnow(), 1)
    current = store.claim_next(utcnow() + timedelta(seconds=2), 60)

    assert not store.mark_processed(stale)
    assert not store.mark_retry(stale, "late", utcnow())
    assert not store.mark_failed(stale, "late")
    assert store.mark_processed(current)
    assert not store.mark_processed(current)


def test_retry_delays_the_event_until_the_given_time(store):
    store.insert_event(make_event(), None)
    retry_at = utcnow() + timedelta(minutes=5)

    assert store.mark_retry(store.claim_next(utcnow(), 60), "boom", retry_at)

    assert store.claim_next(retry_at - timedelta(seconds=1), 60) is None
    assert store.claim_next(retry_at, 60).attempts == 2


def test_requeue_failed_restores_only_the_selected_failed_events(store):
    for event_id in ("a", "b", "c"):
        store.insert_event(make_event(event_id), None)
    a, b, c = (store.claim_next(utcnow(), 60) for _ in range(3))
    assert store.mark_failed(a, "boom") and store.mark_failed(b, "boom")
    assert store.mark_processed(c)

    now = utcnow()
    assert store.requeue_failed([], now) == 0
    assert store.requeue_failed([b.id, c.id, 999], now) == 1
    requeued = store.claim_next(now, 60)
    assert (requeued.id, requeued.attempts) == (b.id, 1)
    assert store.claim_next(now, 60) is None
    assert store.requeue_failed(None, now) == 1


def test_naive_datetimes_are_rejected(store):
    with pytest.raises(ValueError, match="timezone-aware"):
        store.claim_next(utcnow().replace(tzinfo=None), 60)
