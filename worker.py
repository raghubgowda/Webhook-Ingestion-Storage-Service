import importlib
import logging
import threading
from collections.abc import Callable
from datetime import datetime, timedelta

from config import Settings
from database import EventStore, StoredEvent, utcnow
from storage import BlobStore

logger = logging.getLogger("webhook.worker")

# Delivery is at-least-once: a crash or an expired lease runs an event again, so
# a handler must be safe to repeat. Raise to fail an attempt; return to succeed.
EventHandler = Callable[[StoredEvent, BlobStore], None]

MAX_ERROR_LENGTH = 1000


def load_handler(spec: str) -> EventHandler:
    """Resolve 'package.module:callable' into the function that processes events."""
    module_name, separator, attribute = spec.partition(":")
    if not (module_name and separator and attribute):
        raise ValueError(f"Event handler must look like 'package.module:callable', got {spec!r}")
    handler = getattr(importlib.import_module(module_name), attribute, None)
    if not callable(handler):
        raise ValueError(f"Event handler {spec!r} does not refer to a callable")
    return handler


class Worker:
    def __init__(
        self,
        database: EventStore,
        storage: BlobStore,
        handler: EventHandler,
        settings: Settings,
        clock: Callable[[], datetime] = utcnow,
    ):
        self.database = database
        self.storage = storage
        self.handler = handler
        self.settings = settings
        self.clock = clock

    def retry_delay(self, attempts: int) -> float:
        """Exponential backoff after the given number of failed attempts, capped."""
        exponent = min(attempts - 1, 64)
        return min(
            self.settings.worker_retry_base_seconds * 2.0**exponent,
            self.settings.worker_retry_max_seconds,
        )

    def run_once(self) -> bool:
        """Process at most one due event. Returns False when nothing was due."""
        event = self.database.claim_next(self.clock(), self.settings.worker_lease_seconds)
        if event is None:
            return False

        context = {"id": event.id, "event_id": event.event_id, "attempt": event.attempts}
        if event.attempts > self.settings.worker_max_attempts:
            # Every earlier attempt claimed this event but never reported a result,
            # so the worker most likely dies while handling it.
            settled = self.database.mark_failed(
                event, "Worker stopped without reporting a result on every attempt"
            )
            self._log(settled, logging.ERROR, "worker.abandoned", context)
            return True

        try:
            self.handler(event, self.storage)
        except Exception as exc:
            self._fail_attempt(event, exc, context)
        else:
            settled = self.database.mark_processed(event)
            self._log(settled, logging.INFO, "worker.processed", context)
        return True

    def run_forever(self, stop: threading.Event) -> None:
        logger.info("worker.started")
        while not stop.is_set():
            try:
                if self.run_once():
                    continue
            except Exception:
                logger.exception("worker.loop_failed")
            stop.wait(self.settings.worker_poll_seconds)
        logger.info("worker.stopped")

    def _fail_attempt(self, event: StoredEvent, exc: Exception, context: dict) -> None:
        error = f"{type(exc).__name__}: {exc}"[:MAX_ERROR_LENGTH]
        if event.attempts >= self.settings.worker_max_attempts:
            settled = self.database.mark_failed(event, error)
            self._log(settled, logging.ERROR, "worker.failed", context, exc)
            return
        delay = self.retry_delay(event.attempts)
        settled = self.database.mark_retry(event, error, self.clock() + timedelta(seconds=delay))
        self._log(
            settled,
            logging.WARNING,
            "worker.retry_scheduled",
            {**context, "retry_in_seconds": delay},
            exc,
        )

    @staticmethod
    def _log(
        settled: bool,
        level: int,
        message: str,
        context: dict,
        exc: Exception | None = None,
    ) -> None:
        if settled:
            logger.log(level, message, extra=context, exc_info=exc)
        else:
            # Our lease expired and a newer attempt owns the event, so its outcome wins.
            logger.warning("worker.lease_lost", extra=context)
