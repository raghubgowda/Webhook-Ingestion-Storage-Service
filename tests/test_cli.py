import os
import signal
import sqlite3
from contextlib import closing
from datetime import timedelta

import pytest

import cli
from database import utcnow
from models import WebhookEvent


@pytest.fixture
def cli_env(monkeypatch, tmp_path, settings):
    """Configure the CLI the way a deployment does, through environment variables."""
    monkeypatch.chdir(tmp_path)  # keeps any developer .env file out of the test
    monkeypatch.setenv("WEBHOOK_SECRET", "test-only-secret")
    monkeypatch.setenv("DATABASE_PATH", str(settings.database_path))
    monkeypatch.setenv("STORAGE_PATH", str(settings.storage_path))
    for name in ("EVENT_HANDLER", "DATABASE_BACKEND", "STORAGE_BACKEND", "LOG_LEVEL"):
        monkeypatch.delenv(name, raising=False)


def add_failed_event(store, event_id):
    store.insert_event(WebhookEvent(event_id=event_id, event_type="ping"), None)
    event = store.claim_next(utcnow(), 60)
    assert store.mark_failed(event, "boom")
    return event.id


def test_requeue_failed_by_id_and_all(cli_env, store, capsys):
    first = add_failed_event(store, "a")
    second = add_failed_event(store, "b")

    assert cli.main(["requeue-failed", "--id", str(first)]) == 0
    assert capsys.readouterr().out.strip() == "Requeued 1 failed event(s)"
    assert store.claim_next(utcnow(), 60).id == first
    assert store.claim_next(utcnow(), 60) is None

    assert cli.main(["requeue-failed", "--all"]) == 0
    assert capsys.readouterr().out.strip() == "Requeued 1 failed event(s)"
    assert store.claim_next(utcnow(), 60).id == second


def test_requeue_failed_needs_to_know_which_events():
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["requeue-failed"])
    assert exit_info.value.code == 2


def test_reconcile_blobs_removes_only_old_unreferenced_blobs(
    cli_env, settings, store, blobs, capsys
):
    referenced = blobs.put(b"kept")
    orphan = blobs.put(b"orphan")
    recent_orphan = blobs.put(b"recent")
    store.insert_event(WebhookEvent(event_id="evt-1", event_type="ping"), referenced)
    three_days_ago = (utcnow() - timedelta(days=3)).timestamp()
    for key in (referenced, orphan):
        os.utime(settings.storage_path / key, (three_days_ago, three_days_ago))

    assert cli.main(["reconcile-blobs"]) == 0
    captured = capsys.readouterr()
    assert captured.out.split() == [orphan]
    assert "Found 1 " in captured.err
    assert blobs.get(orphan) == b"orphan"

    assert cli.main(["reconcile-blobs", "--delete"]) == 0
    captured = capsys.readouterr()
    assert captured.out.split() == [orphan]
    assert "Deleted 1 " in captured.err
    with pytest.raises(FileNotFoundError):
        blobs.get(orphan)
    assert blobs.get(referenced) == b"kept"
    assert blobs.get(recent_orphan) == b"recent"


def test_worker_command_processes_events_until_terminated(cli_env, store, monkeypatch):
    store.insert_event(WebhookEvent(event_id="evt-1", event_type="ping"), None)
    handled = []

    def handler(event, storage):
        handled.append(event.event_id)
        os.kill(os.getpid(), signal.SIGTERM)  # what an orchestrator sends on shutdown

    monkeypatch.setenv("EVENT_HANDLER", "package.module:handler")
    monkeypatch.setattr(cli, "load_handler", lambda spec: handler)
    original = signal.getsignal(signal.SIGTERM)

    assert cli.main(["worker"]) == 0

    assert handled == ["evt-1"]
    assert signal.getsignal(signal.SIGTERM) is original
    # The event in progress was finished and recorded before the worker exited.
    assert store.claim_next(utcnow() + timedelta(days=1), 60) is None


def test_worker_command_requires_a_loadable_handler(cli_env, monkeypatch, capsys):
    assert cli.main(["worker"]) == 2
    assert "EVENT_HANDLER must be set" in capsys.readouterr().err

    monkeypatch.setenv("EVENT_HANDLER", "definitely_missing_module:handler")
    assert cli.main(["worker"]) == 2
    assert "Cannot load EVENT_HANDLER" in capsys.readouterr().err


@pytest.mark.parametrize("variable", ["DATABASE_BACKEND", "STORAGE_BACKEND"])
def test_unsupported_backend_is_reported(cli_env, monkeypatch, capsys, variable):
    monkeypatch.setenv(variable, "not-installed")

    assert cli.main(["reconcile-blobs"]) == 2
    assert variable in capsys.readouterr().err


def test_unusable_database_is_reported_without_a_traceback(cli_env, settings, capsys):
    # An earlier prototype created this table without recording a schema version.
    with closing(sqlite3.connect(settings.database_path)) as connection:
        connection.execute("CREATE TABLE webhook_events (id INTEGER)")
        connection.commit()

    assert cli.main(["requeue-failed", "--all"]) == 2
    assert "prototype" in capsys.readouterr().err
