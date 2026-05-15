from __future__ import annotations

import json
import time
from typing import Any, Dict, Optional

import pika
import pika.exceptions
import structlog

from src.config import RabbitMQSettings

logger = structlog.get_logger(__name__)

_RECONNECT_DELAYS = [2, 4, 8, 16, 32]  # seconds


class RabbitMQProducer:
    """
    Publishes messages to RabbitMQ exchanges/queues.

    - Queues  → default exchange, routing_key = destination_name
    - Topics  → fanout exchange named destination_name
    - Persistent delivery (survives broker restarts)
    - Auto-reconnect on connection drop (exponential backoff)
    """

    def __init__(self, settings: RabbitMQSettings) -> None:
        self._settings = settings
        self._connection: Optional[pika.BlockingConnection] = None
        self._channel: Optional[pika.channel.Channel] = None

    # ── Lifecycle ────────────────────────────────────────────────────────────

    def connect(self) -> None:
        """Connect with retry until successful."""
        for attempt, delay in enumerate(_RECONNECT_DELAYS, start=1):
            try:
                self._do_connect()
                return
            except pika.exceptions.AMQPConnectionError as exc:
                logger.warning(
                    "rabbitmq_connect_failed",
                    attempt=attempt,
                    retry_in=delay,
                    error=str(exc),
                )
                if attempt == len(_RECONNECT_DELAYS):
                    raise
                time.sleep(delay)

    def _do_connect(self) -> None:
        credentials = pika.PlainCredentials(self._settings.user, self._settings.password)
        params = pika.ConnectionParameters(
            host=self._settings.host,
            port=self._settings.port,
            virtual_host=self._settings.vhost,
            credentials=credentials,
            heartbeat=60,
            blocked_connection_timeout=30,
        )
        self._connection = pika.BlockingConnection(params)
        self._channel = self._connection.channel()
        logger.info("rabbitmq_connected", host=self._settings.host, port=self._settings.port)

    def _reconnect(self) -> None:
        """Called when a send fails due to a dropped connection."""
        logger.warning("rabbitmq_reconnecting")
        try:
            self.close()
        except Exception:
            pass
        self.connect()

    def close(self) -> None:
        try:
            if self._connection and not self._connection.is_closed:
                self._connection.close()
        except Exception:
            pass
        logger.info("rabbitmq_disconnected")

    @property
    def is_connected(self) -> bool:
        return (
            self._connection is not None
            and not self._connection.is_closed
            and self._channel is not None
            and self._channel.is_open
        )

    # ── Sending ──────────────────────────────────────────────────────────────

    def send(
        self,
        destination_type: str,
        destination_name: str,
        payload: Dict[str, Any],
        message_id: Optional[str] = None,
        correlation_id: Optional[str] = None,
        subject: Optional[str] = None,
    ) -> None:
        """
        Publish payload as JSON. Auto-reconnects once on connection errors.
        Raises pika.exceptions.AMQPError on failure (caller handles retry).
        """
        try:
            self._publish(destination_type, destination_name, payload, message_id, correlation_id, subject)
        except (pika.exceptions.AMQPConnectionError, pika.exceptions.StreamLostError) as exc:
            logger.warning("rabbitmq_connection_lost_reconnecting", error=str(exc))
            self._reconnect()
            # Retry once after reconnect
            self._publish(destination_type, destination_name, payload, message_id, correlation_id, subject)

    def _publish(
        self,
        destination_type: str,
        destination_name: str,
        payload: Dict[str, Any],
        message_id: Optional[str],
        correlation_id: Optional[str],
        subject: Optional[str],
    ) -> None:
        if not self._channel:
            raise RuntimeError("Not connected.")

        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        props = pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            message_id=message_id,
            correlation_id=correlation_id,
            type=subject,
        )

        if destination_type == "queue":
            self._channel.queue_declare(queue=destination_name, durable=True)
            self._channel.basic_publish(
                exchange="",
                routing_key=destination_name,
                body=body,
                properties=props,
            )
        elif destination_type == "topic":
            self._channel.exchange_declare(
                exchange=destination_name,
                exchange_type="fanout",
                durable=True,
            )
            self._channel.basic_publish(
                exchange=destination_name,
                routing_key="",
                body=body,
                properties=props,
            )
        else:
            raise ValueError(f"Unknown destination_type: {destination_type!r}")

        logger.info(
            "message_published",
            destination=destination_name,
            type=destination_type,
            message_id=message_id,
        )
