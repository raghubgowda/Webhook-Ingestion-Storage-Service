import json
import logging
import sys
from pathlib import Path

from logging_config import JsonFormatter


def make_record(message="hello %s", args=("world",), exc_info=None):
    return logging.LogRecord("webhook.test", logging.WARNING, __file__, 1, message, args, exc_info)


def test_record_is_one_json_object_with_extra_fields():
    record = make_record()
    record.event_id = "evt-1"
    record.blob = Path("data/blob")

    line = JsonFormatter().format(record)
    entry = json.loads(line)

    assert "\n" not in line
    assert entry["message"] == "hello world"
    assert entry["level"] == "WARNING"
    assert entry["logger"] == "webhook.test"
    assert entry["event_id"] == "evt-1"
    assert entry["blob"] == "data/blob"
    assert entry["timestamp"].endswith("+00:00")


def test_extra_fields_cannot_overwrite_core_fields():
    record = make_record()
    record.level = "DEBUG"

    assert json.loads(JsonFormatter().format(record))["level"] == "WARNING"


def test_exception_is_included():
    try:
        raise ValueError("boom")
    except ValueError:
        record = make_record("failed", (), sys.exc_info())

    assert "ValueError: boom" in json.loads(JsonFormatter().format(record))["exception"]
