import argparse
import signal
import sys
import threading
from collections.abc import Sequence
from datetime import timedelta

from config import Settings
from database import EventStore, build_event_store, utcnow
from logging_config import configure_logging
from storage import BlobStore, build_blob_store
from worker import Worker, load_handler


def reconcile_blobs(
    database: EventStore, storage: BlobStore, grace_seconds: float, delete: bool
) -> list[str]:
    """Find blobs that no event references, deleting them when delete is set.

    A blob is written moments before its event, so one that is still unreferenced
    after the grace period is the leftover of a failed or interrupted write.
    """
    cutoff = utcnow() - timedelta(seconds=grace_seconds)
    orphans = [
        key for key in storage.list_keys_older_than(cutoff) if not database.is_blob_referenced(key)
    ]
    if delete:
        for key in orphans:
            storage.delete(key)
    return orphans


def run_worker(settings: Settings, database: EventStore, storage: BlobStore) -> int:
    if settings.event_handler is None:
        print("EVENT_HANDLER must be set to 'package.module:callable'", file=sys.stderr)
        return 2
    try:
        handler = load_handler(settings.event_handler)
    except (ImportError, ValueError) as exc:
        print(f"Cannot load EVENT_HANDLER: {exc}", file=sys.stderr)
        return 2

    # Finish the event in progress, then exit, so a deploy does not abandon work.
    stop = threading.Event()
    original = {
        signum: signal.signal(signum, lambda *_: stop.set())
        for signum in (signal.SIGINT, signal.SIGTERM)
    }
    try:
        Worker(database, storage, handler, settings).run_forever(stop)
    finally:
        for signum, previous in original.items():
            signal.signal(signum, previous)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m cli",
        description="Operate the webhook service. Uses the same settings as the web server.",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("worker", help="process received events with EVENT_HANDLER until stopped")

    requeue = commands.add_parser("requeue-failed", help="make failed events due again")
    which = requeue.add_mutually_exclusive_group(required=True)
    which.add_argument("--all", action="store_true", help="requeue every failed event")
    which.add_argument("--id", type=int, nargs="+", dest="ids", metavar="ID", help="event IDs")

    reconcile = commands.add_parser(
        "reconcile-blobs", help="list blobs that no event references (a dry run by default)"
    )
    reconcile.add_argument(
        "--grace-seconds",
        type=float,
        default=24 * 3600,
        help="only consider blobs older than this (default: 86400)",
    )
    reconcile.add_argument("--delete", action="store_true", help="delete the blobs listed")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        settings = Settings()
        configure_logging(settings.log_level)
        database = build_event_store(settings)
        storage = build_blob_store(settings)
    except ValueError as exc:
        print(f"Invalid configuration: {exc}", file=sys.stderr)
        return 2
    except (RuntimeError, OSError) as exc:
        # For example a database from an incompatible version, or an unusable path.
        print(f"Cannot open the configured storage: {exc}", file=sys.stderr)
        return 2

    if args.command == "worker":
        return run_worker(settings, database, storage)

    if args.command == "requeue-failed":
        count = database.requeue_failed(None if args.all else args.ids, utcnow())
        print(f"Requeued {count} failed event(s)")
        return 0

    orphans = reconcile_blobs(database, storage, args.grace_seconds, args.delete)
    for key in orphans:
        print(key)
    action = "Deleted" if args.delete else "Found"
    print(f"{action} {len(orphans)} unreferenced blob(s)", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
