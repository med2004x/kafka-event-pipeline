from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from concurrent.futures import Future
from contextlib import suppress
from datetime import UTC, datetime
from threading import Event, Thread
from time import sleep

from confluent_kafka import Consumer, Producer

from event_pipeline.models import PublishedEvent
from event_pipeline.processing import PipelineCoordinator


class KafkaEventBroker:
    def __init__(self, producer: Producer) -> None:
        self._producer = producer

    async def publish(self, topic_name: str, event: PublishedEvent) -> None:
        payload = json.dumps(event.model_dump(mode="json")).encode("utf-8")
        await asyncio.to_thread(self._producer.produce, topic_name, payload)
        await asyncio.to_thread(self._producer.flush, 5)


class EmbeddedTopicBroker:
    def __init__(self) -> None:
        self._subscriptions: dict[str, list[asyncio.Queue[PublishedEvent]]] = {}
        self._lock = asyncio.Lock()

    async def subscribe(self, topic_name: str) -> asyncio.Queue[PublishedEvent]:
        queue: asyncio.Queue[PublishedEvent] = asyncio.Queue()
        async with self._lock:
            self._subscriptions.setdefault(topic_name, []).append(queue)
        return queue

    async def unsubscribe(self, topic_name: str, queue: asyncio.Queue[PublishedEvent]) -> None:
        async with self._lock:
            subscribers = self._subscriptions.get(topic_name, [])
            if queue in subscribers:
                subscribers.remove(queue)
            if not subscribers and topic_name in self._subscriptions:
                self._subscriptions.pop(topic_name, None)

    async def publish(self, topic_name: str, event: PublishedEvent) -> None:
        async with self._lock:
            subscribers = list(self._subscriptions.get(topic_name, []))
        for subscriber in subscribers:
            await subscriber.put(event)


class EmbeddedConsumerWorker:
    def __init__(
        self,
        broker: EmbeddedTopicBroker,
        topic_name: str,
        coordinator: PipelineCoordinator,
    ) -> None:
        self._broker = broker
        self._topic_name = topic_name
        self._coordinator = coordinator
        self._task: asyncio.Task[None] | None = None
        self._ready = asyncio.Event()

    async def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name=f"embedded-consumer-{self._topic_name}")
        await self._ready.wait()

    async def stop(self) -> None:
        if self._task is None:
            return
        self._task.cancel()
        with suppress(asyncio.CancelledError):
            await self._task

    async def _run(self) -> None:
        queue = await self._broker.subscribe(self._topic_name)
        self._ready.set()
        try:
            while True:
                event = await queue.get()
                delay_seconds = (event.available_at - datetime.now(tz=UTC)).total_seconds()
                if delay_seconds > 0:
                    await asyncio.sleep(delay_seconds)
                await self._coordinator.handle_event(self._topic_name, event)
        finally:
            await self._broker.unsubscribe(self._topic_name, queue)


class KafkaConsumerWorker:
    def __init__(
        self,
        consumer_factory: Callable[[], Consumer],
        topic_name: str,
        coordinator: PipelineCoordinator,
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        self._consumer_factory = consumer_factory
        self._topic_name = topic_name
        self._coordinator = coordinator
        self._loop = loop
        self._stop_event = Event()
        self._thread: Thread | None = None

    def start(self) -> None:
        self._thread = Thread(target=self._run, name=f"consumer-{self._topic_name}", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=5)

    def _run(self) -> None:
        consumer = self._consumer_factory()
        consumer.subscribe([self._topic_name])
        try:
            while not self._stop_event.is_set():
                message = consumer.poll(1.0)
                if message is None or message.error():
                    continue
                event = PublishedEvent.model_validate_json(message.value())
                delay_seconds = (event.available_at - datetime.now(tz=UTC)).total_seconds()
                if delay_seconds > 0:
                    sleep(delay_seconds)
                future: Future[None] = asyncio.run_coroutine_threadsafe(
                    self._coordinator.handle_event(self._topic_name, event),
                    self._loop,
                )
                future.result(timeout=30)
        finally:
            consumer.close()
