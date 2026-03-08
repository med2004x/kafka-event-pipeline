# System Design

The service uses a message envelope that carries retry count and availability time directly in the payload. That means retry scheduling is transparent from topic contents and does not depend on hidden process memory.

Transport concerns are isolated behind broker adapters. The embedded adapter runs on asyncio queues and is the default local mode because it removes external broker drift from the feedback loop. The Kafka adapter uses `confluent-kafka` clients and preserves the same topic contract for environments that need a real cluster.

Kafka consumer workers run in background threads because `confluent-kafka` is poll-based; when a message arrives, the worker hands the event back into the FastAPI event loop using `run_coroutine_threadsafe` so routing stays in one concurrency model. Embedded workers stay on the event loop and use the same coordinator logic, which keeps behavior aligned between the two transport modes.

The API intentionally exposes processed and dead-letter histories for local operations. In production those inspection snapshots would typically live in a query store, but keeping them in memory keeps the local stack small while still making the flow inspectable.
