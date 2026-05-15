from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional

import structlog

logger = structlog.get_logger(__name__)


@dataclass
class RouteDestination:
    destination_type: str    # "queue" | "topic"
    destination_name: str
    transformer_name: str    # key used to look up transformer registry


class MessageRouter:
    """
    Resolves a Kafka topic to an Azure Service Bus destination.

    Rules are loaded from routing_rules.json at startup.
    If no rule matches, the default route is used.
    """

    def __init__(self, rules_path: str = "routing_rules.json") -> None:
        self._rules: Dict[str, RouteDestination] = {}
        self._default: Optional[RouteDestination] = None
        self._load(Path(rules_path))

    def _load(self, path: Path) -> None:
        if not path.exists():
            logger.warning("routing_rules_not_found", path=str(path))
            return

        data = json.loads(path.read_text())

        for rule in data.get("rules", []):
            dest = RouteDestination(
                destination_type=rule["destination_type"],
                destination_name=rule["destination_name"],
                transformer_name=rule.get("transformer", "default"),
            )
            self._rules[rule["kafka_topic"]] = dest
            logger.info("route_registered", topic=rule["kafka_topic"], dest=dest.destination_name)

        default = data.get("default")
        if default:
            self._default = RouteDestination(
                destination_type=default["destination_type"],
                destination_name=default["destination_name"],
                transformer_name=default.get("transformer", "default"),
            )

    def resolve(self, kafka_topic: str) -> RouteDestination:
        route = self._rules.get(kafka_topic) or self._default
        if route is None:
            raise ValueError(f"No route found for topic '{kafka_topic}' and no default defined.")
        logger.debug("route_resolved", topic=kafka_topic, dest=route.destination_name)
        return route
