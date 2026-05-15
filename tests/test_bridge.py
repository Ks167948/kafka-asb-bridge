from __future__ import annotations

import pytest
from unittest.mock import MagicMock, patch
from src.consumer.kafka_consumer import KafkaMessage
from src.retry.retry_policy import RetryExhaustedError


def _make_message(topic="orders", value=None):
    return KafkaMessage(
        topic=topic,
        partition=0,
        offset=1,
        key="key-1",
        value=value or {"id": "evt-1", "event_type": "order.created"},
    )


@pytest.fixture
def bridge():
    with patch("src.bridge.KafkaConsumer")    as MockConsumer, \
         patch("src.bridge.RabbitMQProducer") as MockProducer, \
         patch("src.bridge.DeadLetterHandler") as MockDLQ, \
         patch("src.bridge.MessageRouter")    as MockRouter, \
         patch("src.bridge.HealthServer")     as MockHealth:

        from src.bridge import Bridge
        b = Bridge()
        b._consumer = MockConsumer.return_value
        b._producer = MockProducer.return_value
        b._dlq      = MockDLQ.return_value
        b._router   = MockRouter.return_value
        b._health_server = MockHealth.return_value
        yield b


def test_successful_message_is_sent_and_committed(bridge):
    msg = _make_message()
    bridge._consumer.poll_messages.return_value = [msg]
    bridge._consumer.is_running.__bool__ = MagicMock(side_effect=[True, False])

    from src.router.message_router import RouteDestination
    bridge._router.resolve.return_value = RouteDestination(
        destination_type="queue",
        destination_name="orders-queue",
        transformer_name="default",
    )

    bridge._run_loop()

    bridge._producer.send.assert_called_once()
    bridge._consumer.commit_batch.assert_called_once()
    bridge._dlq.send_to_dlq.assert_not_called()
    assert bridge._counters["processed"] == 1
    assert bridge._counters["failed"] == 0


def test_retry_exhausted_sends_to_dlq(bridge):
    msg = _make_message()
    bridge._consumer.poll_messages.return_value = [msg]
    bridge._consumer.is_running.__bool__ = MagicMock(side_effect=[True, False])

    from src.router.message_router import RouteDestination
    bridge._router.resolve.return_value = RouteDestination(
        destination_type="queue",
        destination_name="orders-queue",
        transformer_name="default",
    )
    bridge._retry.execute = MagicMock(side_effect=RetryExhaustedError("exhausted"))

    bridge._run_loop()

    bridge._dlq.send_to_dlq.assert_called_once()
    bridge._consumer.commit_batch.assert_not_called()
    assert bridge._counters["failed"] == 1


def test_unexpected_error_sends_to_dlq(bridge):
    msg = _make_message()
    bridge._consumer.poll_messages.return_value = [msg]
    bridge._consumer.is_running.__bool__ = MagicMock(side_effect=[True, False])

    from src.router.message_router import RouteDestination
    bridge._router.resolve.return_value = RouteDestination(
        destination_type="queue",
        destination_name="orders-queue",
        transformer_name="default",
    )
    bridge._retry.execute = MagicMock(side_effect=RuntimeError("unexpected"))

    bridge._run_loop()

    bridge._dlq.send_to_dlq.assert_called_once()
    assert bridge._counters["failed"] == 1


def test_counters_increment_correctly(bridge):
    from src.router.message_router import RouteDestination

    good_msg = _make_message(topic="orders")
    bad_msg  = _make_message(topic="payments")

    bridge._consumer.poll_messages.side_effect = [
        [good_msg, bad_msg], []
    ]
    bridge._consumer.is_running.__bool__ = MagicMock(side_effect=[True, True, False])

    bridge._router.resolve.return_value = RouteDestination("queue", "orders-queue", "default")

    call_count = 0
    original_execute = bridge._retry.__class__.execute

    def mock_execute(self, fn, *args, **kwargs):
        nonlocal call_count
        call_count += 1
        if call_count == 2:
            raise RetryExhaustedError("fail")
        return fn(*args, **kwargs)

    bridge._retry.execute = MagicMock(
        side_effect=[None, RetryExhaustedError("fail")]
    )

    bridge._run_loop()

    assert bridge._counters["processed"] == 1
    assert bridge._counters["failed"] == 1
