from __future__ import annotations

import pytest
from src.transformer.default_transformer import DefaultTransformer


@pytest.fixture
def transformer():
    return DefaultTransformer()


def test_transform_wraps_payload(transformer):
    payload = {"id": "abc-123", "event_type": "order.created", "amount": 99.9}
    result  = transformer.transform("orders", payload)

    assert result["envelopeVersion"] == "1.0"
    assert result["eventId"]         == "abc-123"
    assert result["eventType"]       == "order.created"
    assert result["source"]          == "kafka/orders"
    assert result["payload"]         == payload
    assert "timestamp" in result


def test_transform_generates_uuid_when_no_id(transformer):
    payload = {"amount": 50}
    result  = transformer.transform("orders", payload)

    assert result["eventId"] is not None
    assert len(result["eventId"]) == 36   # UUID4 format


def test_get_correlation_id(transformer):
    payload = {"correlationId": "corr-999"}
    assert transformer.get_correlation_id(payload) == "corr-999"


def test_get_subject_falls_back_to_topic(transformer):
    payload = {}
    assert transformer.get_subject("inventory", payload) == "inventory"
