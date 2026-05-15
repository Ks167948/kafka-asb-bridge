from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import structlog
from kafka import KafkaProducer
from kafka.errors import KafkaError

from src.config import KafkaSettings, DLQSettings
from src.consumer.kafka_consumer import KafkaMessage

logger = structlog.get_logger(__name__)


class DeadLetterHandler:
    """
    Publishes un-processable messages to a dedicated Kafka DLQ topic.
    Each DLQ message wraps the original payload with failure metadata.
    """

    def __init__(self, kafka_settings: KafkaSettings, dlq_settings: DLQSettings) -> None:
        self._dlq_topic = dlq_settings.kafka_topic
        self._producer = KafkaProducer(
            bootstrap_servers=kafka_settings.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else b"",
            acks="all",
            retries=3,
        )
        logger.info("dlq_handler_ready", topic=self._dlq_topic)

    def send_to_dlq(
        self,
        message: KafkaMessage,
        reason: str,
        error: Optional[Exception] = None,
    ) -> None:
        envelope = {
            "dlq_version": "1.0",
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "reason": reason,
            "error": str(error) if error else None,
            "retry_count": message.retry_count,
            "original": {
                "topic": message.topic,
                "partition": message.partition,
                "offset": message.offset,
                "key": message.key,
                "headers": message.headers,
                "value": message.value,
            },
        }

        future = self._producer.send(
            topic=self._dlq_topic,
            key=message.key or "",
            value=envelope,
        )
        future.get(timeout=10)  # block until confirmed

        logger.warning(
            "message_dead_lettered",
            original_topic=message.topic,
            offset=message.offset,
            reason=reason,
        )

    def close(self) -> None:
        self._producer.flush()
        self._producer.close()
        logger.info("dlq_handler_closed")
