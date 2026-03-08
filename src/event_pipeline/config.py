from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = Field(default="kafka-event-pipeline", alias="APP_NAME")
    app_host: str = Field(default="0.0.0.0", alias="APP_HOST")
    app_port: int = Field(default=8081, alias="APP_PORT")
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    pipeline_transport: Literal["embedded", "kafka"] = Field(default="embedded", alias="PIPELINE_TRANSPORT")
    kafka_bootstrap_servers: str = Field(default="localhost:9092", alias="KAFKA_BOOTSTRAP_SERVERS")
    kafka_input_topic: str = Field(default="events.raw", alias="KAFKA_INPUT_TOPIC")
    kafka_retry_topic: str = Field(default="events.retry", alias="KAFKA_RETRY_TOPIC")
    kafka_processed_topic: str = Field(default="events.processed", alias="KAFKA_PROCESSED_TOPIC")
    kafka_dead_topic: str = Field(default="events.dead", alias="KAFKA_DEAD_TOPIC")
    kafka_group_id: str = Field(default="kafka-event-pipeline", alias="KAFKA_GROUP_ID")
    max_attempts: int = Field(default=3, alias="MAX_ATTEMPTS")
    retry_backoff_seconds: int = Field(default=2, alias="RETRY_BACKOFF_SECONDS")
    history_limit: int = Field(default=50, alias="HISTORY_LIMIT")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
