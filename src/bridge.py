from __future__ import annotations

import time
from typing import Any, Dict

import pika.exceptions
import structlog

from src.config import settings
from src.consumer.kafka_consumer import KafkaConsumer, KafkaMessage
from src.transformer.base import BaseTransformer
from src.transformer.default_transformer import DefaultTransformer
from src.router.message_router import MessageRouter
from src.producer.rabbitmq_producer import RabbitMQProducer
from src.retry.retry_policy import RetryPolicy, RetryExhaustedError
from src.dlq.dead_letter_handler import DeadLetterHandler
from src.health import HealthServer

logger = structlog.get_logger(__name__)

# ── Transformer Registry ──────────────────────────────────────────────────────
TRANSFORMER_REGISTRY: dict[str, BaseTransformer] = {
    "default": DefaultTransformer(),
}


class Bridge:
    """
    Orchestrates the full Kafka → Transform → Route → RabbitMQ pipeline.

    Flow per message:
        1. Poll batch from Kafka
        2. Resolve destination route
        3. Transform payload
        4. Publish to RabbitMQ (with retry + auto-reconnect)
        5. Commit Kafka offset on success
        6. On retry exhaustion → send to DLQ
    """

    def __init__(self) -> None:
        self._consumer      = KafkaConsumer(settings.kafka)
        self._router        = MessageRouter()
        self._producer      = RabbitMQProducer(settings.rabbitmq)
        self._retry         = RetryPolicy(settings.retry)
        self._dlq           = DeadLetterHandler(settings.kafka, settings.dlq)
        self._health_server = HealthServer(port=8080)
        self._started_at    = time.time()
        self._counters: Dict[str, int] = {
            "processed": 0,
            "failed": 0,
            "retried": 0,
        }

    # ── Status (for health endpoint) ──────────────────────────────────────────

    def _get_status(self) -> Dict[str, Any]:
        return {
            "healthy": self._producer.is_connected,
            "uptime_seconds": round(time.time() - self._started_at, 1),
            "counters": dict(self._counters),
        }

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    def start(self) -> None:
        logger.info("bridge_starting")
        self._producer.connect()
        self._consumer.start()
        self._health_server.start(self._get_status)
        logger.info("bridge_running", health="http://0.0.0.0:8080/health")

        try:
            self._run_loop()
        finally:
            self._shutdown()

    def _shutdown(self) -> None:
        logger.info("bridge_shutting_down")
        self._health_server.stop()
        self._consumer.stop()
        self._producer.close()
        self._dlq.close()
        logger.info("bridge_stopped", counters=self._counters)

    # ── Main Loop ─────────────────────────────────────────────────────────────

    def _run_loop(self) -> None:
        while self._consumer.is_running:
            batch = self._consumer.poll_messages(
                batch_size=settings.kafka.max_poll_records
            )
            if not batch:
                continue

            successfully_processed: list[KafkaMessage] = []
            for msg in batch:
                if self._process(msg):
                    successfully_processed.append(msg)

            if successfully_processed:
                self._consumer.commit_batch(successfully_processed)

    # ── Per-message Pipeline ──────────────────────────────────────────────────

    def _process(self, msg: KafkaMessage) -> bool:
        log = logger.bind(msg=msg.identity)

        try:
            route = self._router.resolve(msg.topic)
            transformer = TRANSFORMER_REGISTRY.get(route.transformer_name) \
                          or TRANSFORMER_REGISTRY["default"]

            transformed = transformer.transform(msg.topic, msg.value)
            message_id  = transformer.get_message_id(msg.value)
            corr_id     = transformer.get_correlation_id(msg.value)
            subject     = transformer.get_subject(msg.topic, msg.value)

            self._retry.execute(
                self._producer.send,
                route.destination_type,
                route.destination_name,
                transformed,
                message_id=message_id,
                correlation_id=corr_id,
                subject=subject,
                retryable_exceptions=(
                    pika.exceptions.AMQPError,
                    pika.exceptions.AMQPConnectionError,
                    ConnectionError,
                    TimeoutError,
                ),
            )

            self._counters["processed"] += 1
            log.info("message_processed", dest=route.destination_name)
            return True

        except RetryExhaustedError as exc:
            self._counters["failed"] += 1
            log.error("retry_exhausted_sending_to_dlq", error=str(exc))
            msg.retry_count = settings.retry.max_attempts
            self._dlq.send_to_dlq(msg, reason="retry_exhausted", error=exc)
            return False

        except Exception as exc:
            self._counters["failed"] += 1
            log.error("unexpected_error_sending_to_dlq", error=str(exc))
            self._dlq.send_to_dlq(msg, reason="unexpected_error", error=exc)
            return False
