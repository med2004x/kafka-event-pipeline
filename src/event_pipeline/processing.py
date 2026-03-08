from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

from event_pipeline.models import PublishedEvent
from event_pipeline.state import PipelineState


class EventBroker(Protocol):
    async def publish(self, topic_name: str, event: PublishedEvent) -> None: ...


@dataclass(frozen=True)
class PipelineTopics:
    input_topic: str
    retry_topic: str
    processed_topic: str
    dead_topic: str


class ProcessingError(Exception):
    pass


class EventProcessor:
    async def process(self, event: PublishedEvent) -> PublishedEvent:
        if event.payload.fail_until_attempt >= event.attempt + 1:
            raise ProcessingError(f"forced failure on attempt {event.attempt + 1}")
        return event


class PipelineCoordinator:
    def __init__(
        self,
        broker: EventBroker,
        processor: EventProcessor,
        state: PipelineState,
        topics: PipelineTopics,
        max_attempts: int,
        retry_backoff_seconds: int,
    ) -> None:
        self._broker = broker
        self._processor = processor
        self._state = state
        self._topics = topics
        self._max_attempts = max_attempts
        self._retry_backoff_seconds = retry_backoff_seconds

    async def handle_event(self, topic_name: str, event: PublishedEvent) -> None:
        await self._state.register_topic(topic_name)
        try:
            processed_event = await self._processor.process(event)
        except ProcessingError:
            if event.attempt + 1 >= self._max_attempts:
                dead_event = event.model_copy(update={"attempt": event.attempt + 1})
                await self._broker.publish(self._topics.dead_topic, dead_event)
                await self._state.record_dead(dead_event)
                return

            retry_event = event.model_copy(
                update={
                    "attempt": event.attempt + 1,
                    "available_at": datetime.now(tz=UTC)
                    + timedelta(seconds=self._retry_backoff_seconds * (2 ** event.attempt)),
                }
            )
            await self._broker.publish(self._topics.retry_topic, retry_event)
            return

        await self._broker.publish(self._topics.processed_topic, processed_event)
        await self._state.record_processed(processed_event)
