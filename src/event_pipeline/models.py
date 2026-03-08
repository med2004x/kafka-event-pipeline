from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field


class EventPayload(BaseModel):
    lead_id: str | None = None
    fail_until_attempt: int = 0
    metadata: dict[str, Any] = Field(default_factory=dict)


class PublishedEvent(BaseModel):
    model_config = ConfigDict(use_enum_values=True)

    event_id: str = Field(default_factory=lambda: str(uuid4()))
    event_type: str
    tenant_id: str
    payload: EventPayload
    attempt: int = 0
    available_at: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))
    created_at: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))


class PublishEventRequest(BaseModel):
    event_type: str = Field(min_length=3, max_length=120)
    tenant_id: str = Field(min_length=3, max_length=120)
    payload: EventPayload


class PublishEventResponse(BaseModel):
    event_id: str
    topic: str
    status: str


class HealthResponse(BaseModel):
    service: str
    status: str
    broker_ready: bool


class PipelineSnapshot(BaseModel):
    pending_topics: list[str]
    processed_events: list[PublishedEvent]
    dead_events: list[PublishedEvent]
