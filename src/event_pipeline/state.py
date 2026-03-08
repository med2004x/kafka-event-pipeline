from __future__ import annotations

import asyncio
from collections import deque

from event_pipeline.models import PipelineSnapshot, PublishedEvent


class PipelineState:
    def __init__(self, history_limit: int) -> None:
        self._processed: deque[PublishedEvent] = deque(maxlen=history_limit)
        self._dead: deque[PublishedEvent] = deque(maxlen=history_limit)
        self._lock = asyncio.Lock()
        self._broker_ready = False
        self._consumer_topics: set[str] = set()

    async def mark_broker_ready(self) -> None:
        async with self._lock:
            self._broker_ready = True

    async def register_topic(self, topic_name: str) -> None:
        async with self._lock:
            self._consumer_topics.add(topic_name)

    async def record_processed(self, event: PublishedEvent) -> None:
        async with self._lock:
            self._processed.appendleft(event)

    async def record_dead(self, event: PublishedEvent) -> None:
        async with self._lock:
            self._dead.appendleft(event)

    async def snapshot(self) -> PipelineSnapshot:
        async with self._lock:
            return PipelineSnapshot(
                pending_topics=sorted(self._consumer_topics),
                processed_events=list(self._processed),
                dead_events=list(self._dead),
            )

    async def broker_ready(self) -> bool:
        async with self._lock:
            return self._broker_ready
