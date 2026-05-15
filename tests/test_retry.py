from __future__ import annotations

import pytest
from unittest.mock import MagicMock
from src.retry.retry_policy import RetryPolicy, RetryExhaustedError
from src.config import RetrySettings


@pytest.fixture
def policy():
    return RetryPolicy(RetrySettings(
        max_attempts=3,
        initial_wait_seconds=0.01,
        max_wait_seconds=0.1,
        exponential_base=2.0,
    ))


def test_succeeds_on_first_try(policy):
    fn = MagicMock(return_value="ok")
    result = policy.execute(fn, retryable_exceptions=(ValueError,))
    assert result == "ok"
    assert fn.call_count == 1


def test_retries_and_succeeds(policy):
    fn = MagicMock(side_effect=[ValueError("fail"), ValueError("fail"), "ok"])
    result = policy.execute(fn, retryable_exceptions=(ValueError,))
    assert result == "ok"
    assert fn.call_count == 3


def test_raises_retry_exhausted_after_max_attempts(policy):
    fn = MagicMock(side_effect=ValueError("always fails"))
    with pytest.raises(RetryExhaustedError):
        policy.execute(fn, retryable_exceptions=(ValueError,))
    assert fn.call_count == 3


def test_does_not_retry_non_retryable_exception(policy):
    fn = MagicMock(side_effect=KeyError("not retryable"))
    with pytest.raises(KeyError):
        policy.execute(fn, retryable_exceptions=(ValueError,))
    assert fn.call_count == 1
