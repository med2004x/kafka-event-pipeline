from __future__ import annotations

from fastapi import APIRouter, Request, status

from event_pipeline.models import HealthResponse, PipelineSnapshot, PublishEventRequest, PublishEventResponse, PublishedEvent


router = APIRouter()


@router.get("/healthz", response_model=HealthResponse)
async def healthz(request: Request) -> HealthResponse:
    pipeline_state = request.app.state.pipeline_state
    return HealthResponse(
        service=request.app.state.settings.app_name,
        status="ok",
        broker_ready=await pipeline_state.broker_ready(),
    )


@router.post("/events", response_model=PublishEventResponse, status_code=status.HTTP_202_ACCEPTED)
async def publish_event(command: PublishEventRequest, request: Request) -> PublishEventResponse:
    published_event = PublishedEvent(
        event_type=command.event_type,
        tenant_id=command.tenant_id,
        payload=command.payload,
    )
    await request.app.state.event_broker.publish(request.app.state.topics.input_topic, published_event)
    return PublishEventResponse(
        event_id=published_event.event_id,
        topic=request.app.state.topics.input_topic,
        status="accepted",
    )


@router.get("/events/processed", response_model=list[PublishedEvent])
async def processed_events(request: Request) -> list[PublishedEvent]:
    snapshot: PipelineSnapshot = await request.app.state.pipeline_state.snapshot()
    return snapshot.processed_events


@router.get("/events/dead", response_model=list[PublishedEvent])
async def dead_events(request: Request) -> list[PublishedEvent]:
    snapshot: PipelineSnapshot = await request.app.state.pipeline_state.snapshot()
    return snapshot.dead_events


@router.get("/events/stats", response_model=PipelineSnapshot)
async def pipeline_stats(request: Request) -> PipelineSnapshot:
    return await request.app.state.pipeline_state.snapshot()
