from __future__ import annotations

from typing import List, Optional
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class KafkaSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="KAFKA_",
        env_file=".env",
        extra="ignore",
    )

    bootstrap_servers: str = "localhost:9092"
    group_id: str = "kafka-asb-bridge"
    # Stored as plain string — use .topic_list to get List[str]
    topics: str = "orders,payments,inventory"
    auto_offset_reset: str = "earliest"
    max_poll_records: int = 50
    session_timeout_ms: int = 30000
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: Optional[str] = None
    sasl_username: Optional[str] = None
    sasl_password: Optional[str] = None

    @property
    def topic_list(self) -> List[str]:
        """Split comma-separated topics string into a list."""
        return [t.strip() for t in self.topics.split(",") if t.strip()]


class RabbitMQSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="RABBITMQ_", env_file=".env", extra="ignore")

    host: str = "rabbitmq"
    port: int = 5672
    user: str = "guest"
    password: str = "guest"
    vhost: str = "/"
    default_queue: str = "default-queue"


class RetrySettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="RETRY_", env_file=".env", extra="ignore")

    max_attempts: int = 3
    initial_wait_seconds: float = 1.0
    max_wait_seconds: float = 60.0
    exponential_base: float = 2.0


class DLQSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="DLQ_", env_file=".env", extra="ignore")

    kafka_topic: str = "bridge-dlq"
    max_retry_count: int = 3


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    log_level: str = "INFO"

    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
    rabbitmq: RabbitMQSettings = Field(default_factory=RabbitMQSettings)
    retry: RetrySettings = Field(default_factory=RetrySettings)
    dlq: DLQSettings = Field(default_factory=DLQSettings)


# Singleton
settings = Settings()
