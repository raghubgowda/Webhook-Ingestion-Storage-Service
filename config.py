from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    webhook_secret: SecretStr
    database_path: Path = Path("data/webhooks.sqlite3")
    storage_path: Path = Path("data/blobs")
    max_body_bytes: int = Field(default=10 * 1024 * 1024, gt=0)

    def model_post_init(self, __context: object) -> None:
        if not self.webhook_secret.get_secret_value():
            raise ValueError("WEBHOOK_SECRET must not be empty")
