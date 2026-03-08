from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from time import perf_counter
from typing import Awaitable, Callable
from uuid import uuid4

from confluent_kafka import Consumer, Producer
from fastapi import FastAPI, Request
import structlog

from event_pipeline.api import router
from event_pipeline.broker import EmbeddedConsumerWorker, EmbeddedTopicBroker, KafkaConsumerWorker, KafkaEventBroker
from event_pipeline.config import Settings, get_settings
from event_pipeline.processing import EventProcessor, PipelineCoordinator, PipelineTopics
from event_pipeline.state import PipelineState


def build_consumer(settings: Settings) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.kafka_group_id,
            "auto.offset.reset": "earliest",
        }
    )


@asynccontextmanager
async def lifespan(application: FastAPI):
    settings = get_settings()
    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.add_log_level,
            structlog.processors.JSONRenderer(),
        ]
    )
    logger = structlog.get_logger(settings.app_name)
    pipeline_state = PipelineState(history_limit=settings.history_limit)
    topics = PipelineTopics(
        input_topic=settings.kafka_input_topic,
        retry_topic=settings.kafka_retry_topic,
        processed_topic=settings.kafka_processed_topic,
        dead_topic=settings.kafka_dead_topic,
    )
    application.state.settings = settings
    application.state.logger = logger
    application.state.pipeline_state = pipeline_state
    application.state.topics = topics
    stop_workers: Callable[[], Awaitable[None]]

    if settings.pipeline_transport == "embedded":
        event_broker = EmbeddedTopicBroker()
        coordinator = PipelineCoordinator(
            broker=event_broker,
            processor=EventProcessor(),
            state=pipeline_state,
            topics=topics,
            max_attempts=settings.max_attempts,
            retry_backoff_seconds=settings.retry_backoff_seconds,
        )
        input_worker = EmbeddedConsumerWorker(event_broker, topics.input_topic, coordinator)
        retry_worker = EmbeddedConsumerWorker(event_broker, topics.retry_topic, coordinator)
        await input_worker.start()
        await retry_worker.start()

        async def stop_embedded_workers() -> None:
            await retry_worker.stop()
            await input_worker.stop()

        stop_workers = stop_embedded_workers
        await pipeline_state.mark_broker_ready()
    else:
        producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
        event_broker = KafkaEventBroker(producer)
        coordinator = PipelineCoordinator(
            broker=event_broker,
            processor=EventProcessor(),
            state=pipeline_state,
            topics=topics,
            max_attempts=settings.max_attempts,
            retry_backoff_seconds=settings.retry_backoff_seconds,
        )
        loop = asyncio.get_running_loop()
        input_worker = KafkaConsumerWorker(lambda: build_consumer(settings), topics.input_topic, coordinator, loop)
        retry_worker = KafkaConsumerWorker(lambda: build_consumer(settings), topics.retry_topic, coordinator, loop)
        input_worker.start()
        retry_worker.start()

        async def stop_kafka_workers() -> None:
            retry_worker.stop()
            input_worker.stop()

        stop_workers = stop_kafka_workers
        await pipeline_state.mark_broker_ready()

    application.state.event_broker = event_broker
    yield
    await stop_workers()


def build_application() -> FastAPI:
    application = FastAPI(title="Kafka Event Pipeline", lifespan=lifespan)

    @application.middleware("http")
    async def request_logging_middleware(request: Request, call_next):
        request_id = request.headers.get("x-request-id", str(uuid4()))
        started_at = perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            duration_ms = round((perf_counter() - started_at) * 1000, 2)
            logger = getattr(request.app.state, "logger", None)
            if logger is not None:
                logger.exception(
                    "request_failed",
                    request_id=request_id,
                    method=request.method,
                    path=request.url.path,
                    duration_ms=duration_ms,
                )
            raise

        duration_ms = round((perf_counter() - started_at) * 1000, 2)
        logger = getattr(request.app.state, "logger", None)
        if logger is not None:
            logger.info(
                "request_completed",
                request_id=request_id,
                method=request.method,
                path=request.url.path,
                status_code=response.status_code,
                duration_ms=duration_ms,
            )
        response.headers["x-request-id"] = request_id
        response.headers["x-response-time-ms"] = f"{duration_ms:.2f}"
        return response

    application.include_router(router)
    return application


app = build_application()
