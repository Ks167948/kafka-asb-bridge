from __future__ import annotations

import json
import pytest
from pathlib import Path
from src.router.message_router import MessageRouter


RULES = {
    "rules": [
        {
            "kafka_topic": "orders",
            "destination_type": "queue",
            "destination_name": "orders-queue",
            "transformer": "default",
            "filters": []
        }
    ],
    "default": {
        "destination_type": "queue",
        "destination_name": "default-queue",
        "transformer": "default"
    }
}


@pytest.fixture
def rules_file(tmp_path):
    path = tmp_path / "routing_rules.json"
    path.write_text(json.dumps(RULES))
    return str(path)


def test_resolves_known_topic(rules_file):
    router = MessageRouter(rules_file)
    dest   = router.resolve("orders")
    assert dest.destination_name == "orders-queue"
    assert dest.destination_type == "queue"


def test_resolves_unknown_topic_to_default(rules_file):
    router = MessageRouter(rules_file)
    dest   = router.resolve("unknown-topic")
    assert dest.destination_name == "default-queue"


def test_raises_when_no_default_and_unknown_topic(tmp_path):
    path = tmp_path / "rules.json"
    path.write_text(json.dumps({"rules": []}))
    router = MessageRouter(str(path))
    with pytest.raises(ValueError, match="No route found"):
        router.resolve("mystery-topic")
