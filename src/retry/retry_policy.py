from __future__ import annotations

from typing import Callable, Any, Type, Tuple

import structlog
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    RetryError,
    before_sleep_log,
    after_log,
)
import logging

from src.config import RetrySettings

logger = structlog.get_logger(__name__)
_std_logger = logging.getLogger(__name__)


class RetryPolicy:
    """
    Wraps a callable with exponential-backoff retry logic.

    Usage:
        policy = RetryPolicy(settings)
        result = policy.execute(my_func, arg1, kwarg=val)
    """

    def __init__(self, settings: RetrySettings) -> None:
        self._settings = settings

    def execute(
        self,
        fn: Callable,
        *args,
        retryable_exceptions: Tuple[Type[Exception], ...] = (Exception,),
        **kwargs,
    ) -> Any:
        """
        Execute `fn(*args, **kwargs)` with retry.

        Raises RetryExhaustedError if all attempts fail.
        """
        s = self._settings

        @retry(
            stop=stop_after_attempt(s.max_attempts),
            wait=wait_exponential(
                multiplier=s.initial_wait_seconds,
                exp_base=s.exponential_base,
                max=s.max_wait_seconds,
            ),
            retry=retry_if_exception_type(retryable_exceptions),
            before_sleep=before_sleep_log(_std_logger, logging.WARNING),
            reraise=False,
        )
        def _inner():
            return fn(*args, **kwargs)

        try:
            return _inner()
        except RetryError as exc:
            logger.error(
                "retry_exhausted",
                attempts=s.max_attempts,
                last_error=str(exc.last_attempt.exception()),
            )
            raise RetryExhaustedError(
                f"All {s.max_attempts} attempts failed."
            ) from exc.last_attempt.exception()


class RetryExhaustedError(Exception):
    """Raised when all retry attempts have been exhausted."""
