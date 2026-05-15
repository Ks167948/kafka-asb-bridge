from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Dict


class BaseTransformer(ABC):
    """
    All transformers must implement `transform`.

    Input  : raw Kafka message payload (dict)
    Output : dict that will be serialised and sent to Azure Service Bus
    """

    @abstractmethod
    def transform(self, topic: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        ...

    def get_message_id(self, payload: Dict[str, Any]) -> str | None:
        """Override to extract a stable idempotency key from the payload."""
        return payload.get("id") or payload.get("messageId") or payload.get("event_id")

    def get_correlation_id(self, payload: Dict[str, Any]) -> str | None:
        return payload.get("correlationId") or payload.get("correlation_id")

    def get_subject(self, topic: str, payload: Dict[str, Any]) -> str:
        return payload.get("event_type") or payload.get("type") or topic
