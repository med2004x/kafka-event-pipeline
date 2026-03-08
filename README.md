# Kafka Event Pipeline

Kafka Event Pipeline is an event ingestion service for teams that need deterministic retry behavior, dead-letter visibility, and a controlled local development path without giving up a real Kafka client adapter. The default compose stack runs with an embedded topic transport, and the same service can be switched to an external Kafka-compatible broker through configuration.

## Problem Statement
Event pipelines often fail in quiet ways: producers keep writing, consumers keep crashing, and operators only discover bad payloads after downstream state drifts. This repository solves that by pairing validated event intake with background consumers, explicit retry scheduling, and a dead-letter topic that can be inspected without attaching bespoke debugging tools.

## Architecture
See [`docs/diagrams/architecture.mmd`](docs/diagrams/architecture.mmd).

## Key Design Decisions
- The transport is configuration-driven: embedded mode is the deterministic local default, while Kafka mode keeps a real `confluent-kafka` adapter for external brokers.
- The HTTP API owns only ingestion and inspection; background workers own message progression through raw, retry, processed, and dead-letter topics.
- Retry timing is encoded in the message envelope so backoff state travels with the event and can be reasoned about from the topic history.
- Routing logic is isolated from the transport adapter so processing rules remain testable without a broker process.
- Topic initialization is handled by a startup script when Kafka transport is enabled, so the broker path can boot from an empty cluster.

## Tech Stack
- Python 3.12
- FastAPI 0.115.12
- confluent-kafka 2.8.2
- Pydantic 2.11.1
- Embedded asyncio transport for local mode
- Kafka-compatible external broker in `kafka` transport mode
- pytest 8.3.5

## How It Works
`POST /events` validates an inbound event envelope and writes it to the raw topic of the configured transport. A background raw-topic worker attempts to process it immediately. If the payload asks to fail a certain number of attempts, the worker schedules the next attempt by publishing to the retry topic with a future `available_at` timestamp. A retry worker waits until that timestamp is due, processes the event again, and either emits it to the processed topic or moves it to the dead-letter topic once the retry budget is exhausted.

## Scalability Model
The API is stateless and scales horizontally as long as workers share the same transport. In Kafka mode, throughput is primarily limited by partition count and processing latency. In embedded mode, the repo is optimized for deterministic local validation rather than horizontal scale. The inspection endpoints keep recent processed and dead-letter history in memory; that is intentional for local operations and would move to durable query storage in a larger deployment.

## Running Locally
```bash
docker compose up --build
```

To use an external Kafka-compatible broker instead of embedded transport, set `PIPELINE_TRANSPORT=kafka` and point `KAFKA_BOOTSTRAP_SERVERS` at the cluster before starting the service.

Health check:

```bash
curl http://localhost:8081/healthz
```

## Configuration
- `APP_NAME`: service label exposed by the health endpoint
- `APP_HOST`: bind host for non-container runs
- `APP_PORT`: bind port for the FastAPI server
- `LOG_LEVEL`: structured logging level
- `PIPELINE_TRANSPORT`: `embedded` for self-contained local runs, `kafka` for an external broker
- `KAFKA_BOOTSTRAP_SERVERS`: broker connection string
- `KAFKA_INPUT_TOPIC`: source topic for new events
- `KAFKA_RETRY_TOPIC`: topic for delayed retries
- `KAFKA_PROCESSED_TOPIC`: sink topic for successful processing
- `KAFKA_DEAD_TOPIC`: sink topic for exhausted failures
- `KAFKA_GROUP_ID`: consumer group identifier
- `MAX_ATTEMPTS`: retry budget before dead-lettering
- `RETRY_BACKOFF_SECONDS`: base delay used for exponential retry scheduling
- `HISTORY_LIMIT`: in-memory inspection window for processed and dead events

## API Reference or CLI Usage
Examples live in [`examples/requests.http`](examples/requests.http). Example publish call:

```bash
curl -X POST http://localhost:8081/events \
  -H "content-type: application/json" \
  -d '{"event_type":"lead.enriched","tenant_id":"tenant-acme","payload":{"lead_id":"lead-42","fail_until_attempt":1}}'
```

## Tests
```bash
docker compose run --rm api python -m pytest tests -q -o asyncio_default_fixture_loop_scope=function
```

The suite covers retry scheduling, successful routing, and dead-letter behavior.

## License
MIT
