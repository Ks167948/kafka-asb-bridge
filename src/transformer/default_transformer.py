from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Dict

from src.transformer.base import BaseTransformer


class DefaultTransformer(BaseTransformer):
    """
    Wraps the raw Kafka payload in a standard ESB envelope:

    {
        "envelopeVersion": "1.0",
        "eventId":         "<uuid>",
        "eventType":       "<topic or payload.type>",
        "source":          "kafka/<topic>",
        "timestamp":       "<ISO-8601>",
        "payload":         { ...original message... }
    }
    """

    def transform(self, topic: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        event_id = str(self.get_message_id(payload) or uuid.uuid4())
        return {
            "envelopeVersion": "1.0",
            "eventId": event_id,
            "eventType": self.get_subject(topic, payload),
            "source": f"kafka/{topic}",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "correlationId": self.get_correlation_id(payload),
            "payload": payload,
        }
