from __future__ import annotations

import json
import signal
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import structlog
from kafka import KafkaConsumer as _KafkaConsumer
from kafka.errors import KafkaError

from src.config import KafkaSettings

logger = structlog.get_logger(__name__)


@dataclass
class KafkaMessage:
    """Normalised message passed through the bridge pipeline."""
    topic: str
    partition: int
    offset: int
    key: Optional[str]
    value: Dict[str, Any]
    headers: Dict[str, str] = field(default_factory=dict)
    retry_count: int = 0

    @property
    def identity(self) -> str:
        return f"{self.topic}[{self.partition}]@{self.offset}"


class KafkaConsumer:
    """
    kafka-python-ng consumer wrapper.
    - Manual offset commit (commit only after successful dispatch)
    - Graceful shutdown on SIGTERM / SIGINT
    """

    def __init__(self, settings: KafkaSettings) -> None:
        self._settings = settings
        self._consumer: Optional[_KafkaConsumer] = None
        self._running = False

    # ── Lifecycle ────────────────────────────────────────────────────────────

    def start(self) -> None:
        cfg: Dict[str, Any] = {
            "bootstrap_servers": self._settings.bootstrap_servers,
            "group_id": self._settings.group_id,
            "auto_offset_reset": self._settings.auto_offset_reset,
            "enable_auto_commit": False,
            "session_timeout_ms": self._settings.session_timeout_ms,
            "max_poll_records": self._settings.max_poll_records,
            "value_deserializer": lambda v: json.loads(v.decode("utf-8")) if v else {},
            "key_deserializer": lambda k: k.decode("utf-8") if k else None,
        }

        self._consumer = _KafkaConsumer(*self._settings.topic_list, **cfg)
        self._running = True

        signal.signal(signal.SIGTERM, self._handle_signal)
        signal.signal(signal.SIGINT, self._handle_signal)

        logger.info("kafka_subscribed", topics=self._settings.topic_list)

    def stop(self) -> None:
        self._running = False
        if self._consumer:
            self._consumer.close()
            logger.info("kafka_consumer_closed")

    def _handle_signal(self, signum, frame) -> None:
        logger.info("shutdown_signal_received", signal=signum)
        self._running = False

    # ── Polling ──────────────────────────────────────────────────────────────

    def poll_messages(self, batch_size: int = 10, timeout: float = 1.0) -> List[KafkaMessage]:
        """Return up to batch_size messages without committing."""
        if not self._consumer:
            return []

        raw_batch = self._consumer.poll(
            timeout_ms=int(timeout * 1000),
            max_records=batch_size,
        )

        messages: List[KafkaMessage] = []
        for tp, records in raw_batch.items():
            for record in records:
                msg = self._decode(record)
                if msg:
                    messages.append(msg)

        return messages

    def commit_batch(self, messages: List[KafkaMessage]) -> None:
        if messages and self._consumer:
            self._consumer.commit()
            logger.debug("batch_committed", count=len(messages))

    @property
    def is_running(self) -> bool:
        return self._running

    # ── Decoding ─────────────────────────────────────────────────────────────

    @staticmethod
    def _decode(record) -> Optional[KafkaMessage]:
        try:
            headers = {k: v.decode("utf-8") if isinstance(v, bytes) else v
                       for k, v in (record.headers or [])}
            return KafkaMessage(
                topic=record.topic,
                partition=record.partition,
                offset=record.offset,
                key=record.key,
                value=record.value if isinstance(record.value, dict) else {},
                headers=headers,
            )
        except Exception as exc:
            logger.warning("message_decode_failed", error=str(exc))
            return None
