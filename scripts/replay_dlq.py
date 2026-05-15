#!/usr/bin/env python3
"""
Replay messages from the Kafka DLQ topic back to their original topics.

Usage:
    python scripts/replay_dlq.py                          # dry-run
    python scripts/replay_dlq.py --execute                # replay all
    python scripts/replay_dlq.py --execute --limit 5      # replay max 5
    python scripts/replay_dlq.py --execute --topic orders # only orders
"""
from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import datetime

from kafka import KafkaConsumer, KafkaProducer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--servers",   default="localhost:29092")
    parser.add_argument("--dlq-topic", default="bridge-dlq")
    parser.add_argument("--execute",   action="store_true")
    parser.add_argument("--limit",     type=int, default=0)
    parser.add_argument("--topic",     default="")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.dlq_topic,
        bootstrap_servers=args.servers,
        group_id=f"dlq-replayer-{uuid.uuid4().hex[:8]}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=3000,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    producer = KafkaProducer(
        bootstrap_servers=args.servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else b"",
    ) if args.execute else None

    mode = "EXECUTE" if args.execute else "DRY-RUN"
    print(f"\n{'─'*50}")
    print(f"  DLQ Replayer [{mode}]")
    print(f"  DLQ topic   : {args.dlq_topic}")
    print(f"  Filter topic: {args.topic or 'all'}")
    print(f"  Limit       : {args.limit or 'unlimited'}")
    print(f"{'─'*50}\n")

    replayed = skipped = 0

    try:
        for record in consumer:
            try:
                envelope   = record.value
                original   = envelope.get("original", {})
                orig_topic = original.get("topic", "unknown")
                orig_key   = original.get("key", "")
                orig_value = original.get("value", {})
                reason     = envelope.get("reason", "?")
                failed_at  = envelope.get("failed_at", "?")
                retry_count = envelope.get("retry_count", 0)
            except Exception as e:
                print(f"  ⚠ Could not parse message: {e}")
                skipped += 1
                continue

            if args.topic and orig_topic != args.topic:
                skipped += 1
                continue

            print(f"  [{replayed+1}] topic={orig_topic}  key={orig_key}")
            print(f"       reason={reason}  retries={retry_count}  failed_at={failed_at}")

            if args.execute and producer:
                producer.send(orig_topic, key=orig_key or "", value=orig_value)
                print(f"       ✅ Replayed to '{orig_topic}'")
            else:
                print(f"       ⏭  Dry-run (use --execute to replay)")

            replayed += 1
            if args.limit and replayed >= args.limit:
                print(f"\nLimit of {args.limit} reached.")
                break
    finally:
        if producer:
            producer.flush()
            producer.close()
        consumer.close()

    print(f"\n{'─'*50}")
    print(f"  Replayed : {replayed}")
    print(f"  Skipped  : {skipped}")
    print(f"{'─'*50}\n")


if __name__ == "__main__":
    main()
