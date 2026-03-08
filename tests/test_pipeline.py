from __future__ import annotations

from datetime import UTC, datetime

import pytest

from event_pipeline.models import EventPayload, PublishedEvent
from event_pipeline.processing import EventProcessor, PipelineCoordinator, PipelineTopics
from event_pipeline.state import PipelineState


class InMemoryBroker:
    def __init__(self) -> None:
        self.messages: list[tuple[str, PublishedEvent]] = []

    async def publish(self, topic_name: str, event: PublishedEvent) -> None:
        self.messages.append((topic_name, event))


@pytest.mark.asyncio
async def test_failed_event_is_sent_to_retry_topic() -> None:
    broker = InMemoryBroker()
    state = PipelineState(history_limit=10)
    coordinator = PipelineCoordinator(
        broker=broker,
        processor=EventProcessor(),
        state=state,
        topics=PipelineTopics("events.raw", "events.retry", "events.processed", "events.dead"),
        max_attempts=3,
        retry_backoff_seconds=2,
    )
    event = PublishedEvent(
        event_type="lead.enriched",
        tenant_id="tenant-acme",
        payload=EventPayload(lead_id="lead-1", fail_until_attempt=1),
        created_at=datetime.now(tz=UTC),
    )

    await coordinator.handle_event("events.raw", event)

    assert broker.messages[0][0] == "events.retry"
    assert broker.messages[0][1].attempt == 1


@pytest.mark.asyncio
async def test_exhausted_event_is_dead_lettered() -> None:
    broker = InMemoryBroker()
    state = PipelineState(history_limit=10)
    coordinator = PipelineCoordinator(
        broker=broker,
        processor=EventProcessor(),
        state=state,
        topics=PipelineTopics("events.raw", "events.retry", "events.processed", "events.dead"),
        max_attempts=2,
        retry_backoff_seconds=2,
    )
    event = PublishedEvent(
        event_type="lead.enriched",
        tenant_id="tenant-acme",
        payload=EventPayload(lead_id="lead-2", fail_until_attempt=2),
        attempt=1,
        created_at=datetime.now(tz=UTC),
    )

    await coordinator.handle_event("events.retry", event)
    snapshot = await state.snapshot()

    assert broker.messages[0][0] == "events.dead"
    assert snapshot.dead_events[0].event_id == event.event_id


@pytest.mark.asyncio
async def test_successful_event_is_recorded_as_processed() -> None:
    broker = InMemoryBroker()
    state = PipelineState(history_limit=10)
    coordinator = PipelineCoordinator(
        broker=broker,
        processor=EventProcessor(),
        state=state,
        topics=PipelineTopics("events.raw", "events.retry", "events.processed", "events.dead"),
        max_attempts=3,
        retry_backoff_seconds=2,
    )
    event = PublishedEvent(
        event_type="lead.enriched",
        tenant_id="tenant-acme",
        payload=EventPayload(lead_id="lead-3", fail_until_attempt=0),
        created_at=datetime.now(tz=UTC),
    )

    await coordinator.handle_event("events.raw", event)
    snapshot = await state.snapshot()

    assert broker.messages[0][0] == "events.processed"
    assert snapshot.processed_events[0].event_id == event.event_id
