from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class Document(BaseModel):
    model_config = ConfigDict(extra="forbid")

    content_base64: str


class WebhookEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # Assigned by the sender and reused on every redelivery; the idempotency key.
    event_id: str = Field(min_length=1, max_length=255)
    event_type: str = Field(min_length=1, max_length=255)
    metadata: dict[str, Any] = Field(default_factory=dict)
    document: Document | None = None
