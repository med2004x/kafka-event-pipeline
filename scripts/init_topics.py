import os
import time

from confluent_kafka.admin import AdminClient, NewTopic


def wait_for_broker(bootstrap_servers: str) -> AdminClient:
    for _ in range(30):
        try:
            admin_client = AdminClient({"bootstrap.servers": bootstrap_servers})
            admin_client.list_topics(timeout=5)
            return admin_client
        except Exception:
            time.sleep(2)
    raise RuntimeError("broker did not become ready in time")


def main() -> None:
    if os.environ.get("PIPELINE_TRANSPORT", "embedded") != "kafka":
        return
    bootstrap_servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topics = [
        os.environ["KAFKA_INPUT_TOPIC"],
        os.environ["KAFKA_RETRY_TOPIC"],
        os.environ["KAFKA_PROCESSED_TOPIC"],
        os.environ["KAFKA_DEAD_TOPIC"],
    ]
    admin_client = wait_for_broker(bootstrap_servers)
    existing_topics = admin_client.list_topics(timeout=10).topics
    missing_topics = [topic_name for topic_name in topics if topic_name not in existing_topics]
    if not missing_topics:
        return
    creation_futures = admin_client.create_topics(
        [NewTopic(topic_name, num_partitions=1, replication_factor=1) for topic_name in missing_topics]
    )
    for future in creation_futures.values():
        future.result()


if __name__ == "__main__":
    main()
