import logging
import os
import sqlite3
import threading
from contextlib import closing
from datetime import timedelta

import pytest

from database import utcnow
from models import WebhookEvent
from worker import Worker, load_handler


class Clock:
    """Real time plus an adjustable offset, so it stays comparable with timestamps the store writes."""

    def __init__(self):
        self.offset = timedelta()

    def __call__(self):
        return utcnow() + self.offset

    def advance(self, seconds):
        self.offset += timedelta(seconds=seconds)


@pytest.fixture
def clock():
    return Clock()


def add_event(store, event_id="evt-1", key=None):
    return store.insert_event(WebhookEvent(event_id=event_id, event_type="ping"), key)[0]


def state(settings, event_pk):
    with closing(sqlite3.connect(settings.database_path)) as connection:
        return connection.execute(
            "SELECT status, attempts, last_error FROM webhook_events WHERE id = ?", (event_pk,)
        ).fetchone()


def test_handler_gets_the_event_and_the_blob_store(store, blobs, settings, clock):
    event_pk = add_event(store, key=blobs.put(b"document"))
    seen = []

    def handler(event, storage):
        seen.append((event.event_id, storage.get(event.storage_key)))

    worker = Worker(store, blobs, handler, settings, clock)

    assert worker.run_once() is True
    assert seen == [("evt-1", b"document")]
    assert state(settings, event_pk) == ("processed", 1, None)
    assert worker.run_once() is False


def test_failed_attempts_are_retried_with_exponential_backoff(store, blobs, make_settings, clock):
    settings = make_settings(
        worker_max_attempts=5, worker_retry_base_seconds=10, worker_retry_max_seconds=1000
    )
    event_pk = add_event(store)
    attempts = []

    def handler(event, storage):
        attempts.append(event.attempts)
        raise RuntimeError("boom")

    worker = Worker(store, blobs, handler, settings, clock)

    assert worker.run_once() is True
    assert state(settings, event_pk) == ("received", 1, "RuntimeError: boom")
    assert worker.run_once() is False
    clock.advance(5)
    assert worker.run_once() is False
    clock.advance(6)
    assert worker.run_once() is True

    clock.advance(10)
    assert worker.run_once() is False
    clock.advance(11)
    assert worker.run_once() is True
    assert attempts == [1, 2, 3]


def test_retry_delay_doubles_up_to_the_cap(store, blobs, make_settings, clock):
    settings = make_settings(worker_retry_base_seconds=10, worker_retry_max_seconds=100)
    worker = Worker(store, blobs, lambda event, storage: None, settings, clock)

    assert [worker.retry_delay(attempts) for attempts in (1, 2, 3, 4, 5)] == [10, 20, 40, 80, 100]
    assert worker.retry_delay(100_000) == 100


def test_event_fails_after_the_last_attempt_and_can_be_requeued(store, blobs, make_settings, clock):
    settings = make_settings(
        worker_max_attempts=2, worker_retry_base_seconds=1, worker_retry_max_seconds=1
    )
    event_pk = add_event(store)
    errors = iter([ValueError("bad"), ValueError("bad")])

    def handler(event, storage):
        error = next(errors, None)
        if error is not None:
            raise error

    worker = Worker(store, blobs, handler, settings, clock)
    worker.run_once()
    clock.advance(2)
    worker.run_once()

    assert state(settings, event_pk) == ("failed", 2, "ValueError: bad")
    clock.advance(1000)
    assert worker.run_once() is False

    assert store.requeue_failed(None, clock()) == 1
    assert worker.run_once() is True
    assert state(settings, event_pk) == ("processed", 1, None)


def test_event_that_keeps_killing_workers_is_failed_without_running_the_handler(
    store, blobs, make_settings, clock
):
    settings = make_settings(worker_max_attempts=2, worker_lease_seconds=60)
    event_pk = add_event(store)
    for _ in range(2):
        # A worker claims the event and dies before reporting a result.
        assert store.claim_next(clock(), 60) is not None
        clock.advance(61)
    handled = []
    worker = Worker(store, blobs, lambda event, storage: handled.append(event), settings, clock)

    assert worker.run_once() is True

    assert handled == []
    status, attempts, error = state(settings, event_pk)
    assert (status, attempts) == ("failed", 3)
    assert error


def test_worker_whose_lease_expired_does_not_overwrite_the_new_attempt(
    store, blobs, make_settings, clock, caplog
):
    settings = make_settings(worker_lease_seconds=60)
    event_pk = add_event(store)

    def slow_handler(event, storage):
        # The lease runs out while this attempt is still working and another worker claims the event.
        clock.advance(61)
        assert store.claim_next(clock(), 60).attempts == 2

    caplog.set_level(logging.WARNING)
    assert Worker(store, blobs, slow_handler, settings, clock).run_once() is True

    assert state(settings, event_pk) == ("processing", 2, None)
    assert "worker.lease_lost" in [record.getMessage() for record in caplog.records]


def test_run_forever_processes_events_until_stopped(store, blobs, make_settings, clock):
    settings = make_settings(worker_poll_seconds=0.01)
    add_event(store, "evt-1")
    add_event(store, "evt-2")
    stop = threading.Event()
    handled = []

    def handler(event, storage):
        handled.append(event.event_id)
        if len(handled) == 2:
            stop.set()

    Worker(store, blobs, handler, settings, clock).run_forever(stop)

    assert handled == ["evt-1", "evt-2"]


def test_run_forever_survives_an_unexpected_store_error(
    store, blobs, make_settings, clock, monkeypatch
):
    settings = make_settings(worker_poll_seconds=0.01)
    event_pk = add_event(store)
    stop = threading.Event()
    claim_next = store.claim_next
    failures = []

    def flaky_claim(now, lease_seconds):
        if not failures:
            failures.append(now)
            raise sqlite3.OperationalError("database is locked")
        return claim_next(now, lease_seconds)

    monkeypatch.setattr(store, "claim_next", flaky_claim)

    Worker(store, blobs, lambda event, storage: stop.set(), settings, clock).run_forever(stop)

    assert len(failures) == 1
    assert state(settings, event_pk) == ("processed", 1, None)


def test_load_handler_resolves_a_module_attribute():
    assert load_handler("os.path:join") is os.path.join


@pytest.mark.parametrize("spec", ["", "no_separator", ":function", "module:"])
def test_load_handler_rejects_malformed_specs(spec):
    with pytest.raises(ValueError, match="package.module:callable"):
        load_handler(spec)


def test_load_handler_rejects_missing_modules_and_non_callables():
    with pytest.raises(ImportError):
        load_handler("definitely_missing_module:handler")
    with pytest.raises(ValueError, match="callable"):
        load_handler("os:sep")
    with pytest.raises(ValueError, match="callable"):
        load_handler("os:missing_attribute")
