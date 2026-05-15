from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Callable, Dict, Any

import structlog

logger = structlog.get_logger(__name__)


class HealthHandler(BaseHTTPRequestHandler):
    """Minimal HTTP handler for /health and /metrics endpoints."""

    get_status: Callable[[], Dict[str, Any]] = lambda: {}

    def do_GET(self):
        if self.path == "/health":
            self._handle_health()
        elif self.path == "/metrics":
            self._handle_metrics()
        else:
            self.send_response(404)
            self.end_headers()

    def _handle_health(self):
        status = self.__class__.get_status()
        is_healthy = status.get("healthy", False)
        code = 200 if is_healthy else 503
        body = json.dumps(status).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def _handle_metrics(self):
        status = self.__class__.get_status()
        counters = status.get("counters", {})
        lines = [
            "# HELP bridge_messages_processed_total Total messages processed",
            "# TYPE bridge_messages_processed_total counter",
            f"bridge_messages_processed_total {counters.get('processed', 0)}",
            "# HELP bridge_messages_failed_total Total messages sent to DLQ",
            "# TYPE bridge_messages_failed_total counter",
            f"bridge_messages_failed_total {counters.get('failed', 0)}",
            "# HELP bridge_messages_retried_total Total retry attempts",
            "# TYPE bridge_messages_retried_total counter",
            f"bridge_messages_retried_total {counters.get('retried', 0)}",
        ]
        body = "\n".join(lines).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass  # Suppress default access logs


class HealthServer:
    """
    Runs a lightweight HTTP server in a background thread.

    Exposes:
        GET /health   → JSON {healthy, uptime, counters}
        GET /metrics  → Prometheus-style counters
    """

    def __init__(self, port: int = 8080) -> None:
        self._port = port
        self._server: HTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._status: Dict[str, Any] = {"healthy": False, "counters": {}}

    def start(self, status_fn: Callable[[], Dict[str, Any]]) -> None:
        HealthHandler.get_status = staticmethod(status_fn)
        self._server = HTTPServer(("0.0.0.0", self._port), HealthHandler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        logger.info("health_server_started", port=self._port)

    def stop(self) -> None:
        if self._server:
            self._server.shutdown()
