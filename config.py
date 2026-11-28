import logging
from pathlib import Path

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # A missing-field error would otherwise echo every other setting it was given,
    # which includes WEBHOOK_SECRET_PREVIOUS.
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", hide_input_in_errors=True
    )

    webhook_secret: SecretStr
    # Still accepted while a secret rotation is in progress.
    webhook_secret_previous: SecretStr | None = None

    # Infrastructure is selected per port. Only local adapters ship today; see
    # DATABASE_BACKENDS in database.py and STORAGE_BACKENDS in storage.py.
    database_backend: str = "sqlite"
    database_path: Path = Path("data/webhooks.sqlite3")
    storage_backend: str = "local"
    storage_path: Path = Path("data/blobs")

    max_body_bytes: int = Field(default=10 * 1024 * 1024, gt=0)
    log_level: str = "INFO"

    event_handler: str | None = None
    worker_poll_seconds: float = Field(default=1.0, gt=0)
    worker_lease_seconds: int = Field(default=300, gt=0)
    worker_max_attempts: int = Field(default=8, gt=0)
    worker_retry_base_seconds: float = Field(default=5.0, gt=0)
    worker_retry_max_seconds: float = Field(default=900.0, gt=0)

    def model_post_init(self, __context: object) -> None:
        if not self.webhook_secret.get_secret_value().strip():
            raise ValueError("WEBHOOK_SECRET must not be blank")

    @field_validator("webhook_secret_previous")
    @classmethod
    def blank_previous_secret_is_unset(cls, value: SecretStr | None) -> SecretStr | None:
        # A blank secret is a valid HMAC key, so it must never be accepted.
        return value if value is not None and value.get_secret_value().strip() else None

    @field_validator("event_handler")
    @classmethod
    def blank_handler_is_unset(cls, value: str | None) -> str | None:
        return value or None

    @field_validator("log_level")
    @classmethod
    def known_log_level(cls, value: str) -> str:
        level = value.upper()
        if level not in logging.getLevelNamesMapping():
            raise ValueError(f"Unknown log level {value!r}")
        return level
