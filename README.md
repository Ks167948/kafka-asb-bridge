# Kafka ↔ RabbitMQ Bridge (ESB Pattern)

An integration layer that consumes events from Apache Kafka, transforms and
routes them, then delivers to RabbitMQ — with exponential-backoff retry,
auto-reconnect, dead-letter handling, and a built-in health/metrics endpoint.

---

## Architecture

```
Kafka Topics
  │
  ▼
KafkaConsumer          ← confluent-kafka, manual offset commit, SASL/TLS support
  │
  ▼
MessageRouter          ← resolves topic → RabbitMQ destination (routing_rules.json)
  │
  ▼
Transformer            ← wraps payload in ESB envelope (pluggable)
  │
  ├─► RabbitMQProducer ──► RabbitMQ queue or fanout exchange
  │        │                  (auto-reconnect on connection drop)
  │     (failure)
  │        ▼
  │    RetryPolicy      ← exponential backoff, configurable max attempts
  │        │
  │    (exhausted)
  │        ▼
  └─► DeadLetterHandler ──► Kafka DLQ topic (bridge-dlq)

HealthServer           ← GET /health  GET /metrics  (port 8080)
```

---

## Project Structure

```
kafka-asb-bridge/
├── main.py
├── routing_rules.json
├── .env.example
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── src/
│   ├── bridge.py               # Main orchestrator + metrics counters
│   ├── config.py               # Pydantic settings
│   ├── health.py               # HTTP health + Prometheus metrics
│   ├── logging_setup.py        # Structured JSON logging
│   ├── consumer/
│   │   └── kafka_consumer.py
│   ├── transformer/
│   │   ├── base.py
│   │   └── default_transformer.py
│   ├── router/
│   │   └── message_router.py
│   ├── producer/
│   │   └── rabbitmq_producer.py  # Auto-reconnect on connection drop
│   ├── retry/
│   │   └── retry_policy.py
│   └── dlq/
│       └── dead_letter_handler.py
├── scripts/
│   ├── produce_test_event.py   # Push test events to Kafka
│   └── replay_dlq.py           # Replay failed messages from DLQ
└── tests/
    ├── test_transformer.py
    ├── test_router.py
    ├── test_retry.py
    └── test_bridge.py
```

---

## Quick Start

```bash
# 1. Configure
cp .env.example .env          # No changes needed for local dev

# 2. Start everything
docker compose up --build

# 3. Open UIs
#    RabbitMQ  → http://localhost:15672  (guest / guest)
#    Health    → http://localhost:8080/health
#    Metrics   → http://localhost:8080/metrics

# 4. Send test events
python scripts/produce_test_event.py --topic orders --count 5
python scripts/produce_test_event.py --topic payments --count 3
python scripts/produce_test_event.py --topic inventory --count 2
```

---

## Configuration (.env)

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka broker |
| `KAFKA_TOPICS` | `orders,payments,inventory` | Topics to consume |
| `KAFKA_GROUP_ID` | `kafka-asb-bridge` | Consumer group |
| `RABBITMQ_HOST` | `rabbitmq` | RabbitMQ hostname |
| `RABBITMQ_PORT` | `5672` | AMQP port |
| `RABBITMQ_USER` | `guest` | Username |
| `RABBITMQ_PASSWORD` | `guest` | Password |
| `RETRY_MAX_ATTEMPTS` | `3` | Attempts before DLQ |
| `RETRY_INITIAL_WAIT_SECONDS` | `1.0` | Initial backoff |
| `RETRY_MAX_WAIT_SECONDS` | `60.0` | Max backoff cap |
| `DLQ_KAFKA_TOPIC` | `bridge-dlq` | Dead-letter topic |
| `LOG_LEVEL` | `INFO` | Log verbosity |

---

## Routing Rules

Edit `routing_rules.json` to map Kafka topics to RabbitMQ destinations:

```json
{
  "rules": [
    {
      "kafka_topic": "orders",
      "destination_type": "queue",
      "destination_name": "orders-queue",
      "transformer": "default"
    },
    {
      "kafka_topic": "payments",
      "destination_type": "topic",
      "destination_name": "payments-topic",
      "transformer": "default"
    }
  ],
  "default": {
    "destination_type": "queue",
    "destination_name": "default-queue",
    "transformer": "default"
  }
}
```

`destination_type`: `"queue"` (point-to-point) or `"topic"` (fanout exchange).

---

## Health & Metrics

```bash
# Health check
curl http://localhost:8080/health
# {"healthy": true, "uptime_seconds": 42.3, "counters": {"processed": 10, "failed": 0, "retried": 0}}

# Prometheus metrics
curl http://localhost:8080/metrics
# bridge_messages_processed_total 10
# bridge_messages_failed_total 0
# bridge_messages_retried_total 0
```

---

## Dead Letter Queue

Messages land in `bridge-dlq` when all retries are exhausted.

### View DLQ messages (dry-run)
```bash
python scripts/replay_dlq.py
```

### Replay all DLQ messages
```bash
python scripts/replay_dlq.py --execute
```

### Replay only failed orders
```bash
python scripts/replay_dlq.py --execute --topic orders
```

---

## Adding a Custom Transformer

1. Create `src/transformer/my_transformer.py` extending `BaseTransformer`
2. Register in `src/bridge.py`:
```python
from src.transformer.my_transformer import MyTransformer
TRANSFORMER_REGISTRY = {
    "default": DefaultTransformer(),
    "my_custom": MyTransformer(),
}
```
3. Reference in `routing_rules.json`: `"transformer": "my_custom"`

---

## Running Tests

```bash
pip install -r requirements.txt
pytest tests/ -v
```
