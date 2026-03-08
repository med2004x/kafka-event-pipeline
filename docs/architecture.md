# Architecture Overview

`kafka-event-pipeline` is built around a Python API service and a transport abstraction:

1. FastAPI validates inbound events and publishes them to the raw topic on the selected transport.
2. Embedded mode keeps topic delivery inside the process for deterministic local validation.
3. Kafka mode uses `confluent-kafka` producer and consumer clients against an external broker.
4. Retry and dead-letter handling use the same envelope fields in both modes, so the operational behavior stays consistent across environments.
