from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation.models import PropagationEnvelope
from notoryx_propagation.retry import RetryPolicy, RetryQueue


def make():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return PropagationEnvelope(
        "m", "a", "b", b"x", now, now + timedelta(minutes=1), 3, "unknown"
    )


def test_retry_backoff_is_bounded():
    policy = RetryPolicy(max_attempts=4, base_delay_seconds=5, max_delay_seconds=8)
    assert [policy.delay(attempt) for attempt in range(1, 5)] == [5, 8, 8, 8]


def test_queue_records_attempts_and_due_work():
    queue = RetryQueue(RetryPolicy(base_delay_seconds=5))
    now = make().created_at
    attempt = queue.record(make(), now, "timeout")
    assert attempt.attempt == 1
    assert queue.due(now) == []
    assert queue.due(attempt.next_attempt_at) == ["m"]


def test_delivery_does_not_retry_or_accept_later_attempts():
    queue = RetryQueue()
    now = make().created_at
    attempt = queue.record(make(), now, "delivered")
    assert attempt.next_attempt_at is None
    assert queue.due(now) == []
    with pytest.raises(ValueError, match="already been delivered"):
        queue.record(make(), now, "timeout")


def test_retry_policy_rejects_invalid_configuration():
    with pytest.raises(ValueError, match="at least one"):
        RetryPolicy(max_attempts=0)
    with pytest.raises(ValueError, match="negative"):
        RetryPolicy(base_delay_seconds=-1)
