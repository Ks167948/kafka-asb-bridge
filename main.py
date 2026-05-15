from __future__ import annotations

from src.config import settings
from src.logging_setup import configure_logging
from src.bridge import Bridge


def main() -> None:
    configure_logging(settings.log_level)
    bridge = Bridge()
    bridge.start()


if __name__ == "__main__":
    main()
