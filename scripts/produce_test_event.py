#!/usr/bin/env python3
"""
Push test events to a Kafka topic.

Usage:
    python scripts/produce_test_event.py --topic orders --count 5
"""
from __future__ import annotations

import argparse
import json
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

SAMPLE_PAYLOADS = {
    "orders": {
        "event_type": "order.created",
        "amount": 149.99,
        "currency": "USD",
        "customer_id": "cust-001",
    },
    "payments": {
        "event_type": "payment.processed",
        "amount": 149.99,
        "status": "success",
        "payment_method": "card",
    },
    "inventory": {
        "event_type": "inventory.updated",
        "sku": "SKU-XYZ",
        "quantity_delta": -1,
        "warehouse": "WH-01",
    },
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic",   default="orders", choices=list(SAMPLE_PAYLOADS))
    parser.add_argument("--servers", default="localhost:29092")
    parser.add_argument("--count",   type=int, default=1)
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )

    for i in range(args.count):
        payload = {
            **SAMPLE_PAYLOADS[args.topic],
            "id": str(uuid.uuid4()),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "seq": i + 1,
        }
        producer.send(args.topic, key=payload["id"], value=payload)
        print(f"[{i+1}/{args.count}] Sent to '{args.topic}': {payload['id']}")

    producer.flush()
    producer.close()
    print("Done.")


if __name__ == "__main__":
    main()
