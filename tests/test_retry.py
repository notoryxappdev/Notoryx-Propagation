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


@pytest.mark.parametrize("attempt", [None, True, False, 1.5, "2"])
def test_retry_delay_rejects_non_integer_attempt_types(attempt):
    with pytest.raises(TypeError, match="attempt must be an integer"):
        RetryPolicy().delay(attempt)


@pytest.mark.parametrize("attempt", [0, -1])
def test_retry_delay_rejects_non_positive_integer_attempts(attempt):
    with pytest.raises(ValueError, match="positive integer"):
        RetryPolicy().delay(attempt)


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
    with pytest.raises(ValueError, match="terminal outcome: delivered"):
        queue.record(make(), now, "timeout")


@pytest.mark.parametrize("outcome", ["failed", "expired"])
def test_terminal_failure_outcomes_do_not_schedule_or_accept_retries(outcome):
    envelope = make()
    queue = RetryQueue()
    attempt = queue.record(envelope, envelope.created_at, outcome)
    assert attempt.next_attempt_at is None
    assert queue.due(envelope.created_at + timedelta(hours=1)) == []
    with pytest.raises(ValueError, match=f"terminal outcome: {outcome}"):
        queue.record(envelope, envelope.created_at + timedelta(seconds=1), "timeout")


@pytest.mark.parametrize("outcome", [None, 7, [], {}])
def test_retry_record_rejects_non_string_outcomes(outcome):
    envelope = make()
    queue = RetryQueue()
    with pytest.raises(TypeError, match="outcome must be a string"):
        queue.record(envelope, envelope.created_at, outcome)
    assert queue.attempts == {}


@pytest.mark.parametrize("outcome", ["", "  "])
def test_retry_record_rejects_blank_outcomes(outcome):
    envelope = make()
    queue = RetryQueue()
    with pytest.raises(ValueError, match="non-empty string"):
        queue.record(envelope, envelope.created_at, outcome)
    assert queue.attempts == {}


def test_retry_policy_rejects_invalid_configuration():
    with pytest.raises(ValueError, match="at least one"):
        RetryPolicy(max_attempts=0)
    with pytest.raises(ValueError, match="negative"):
        RetryPolicy(base_delay_seconds=-1)


def test_retry_is_not_scheduled_after_message_expiry():
    envelope = make()
    queue = RetryQueue(RetryPolicy(base_delay_seconds=120))
    attempt = queue.record(envelope, envelope.created_at, "timeout")
    assert attempt.next_attempt_at is None
    assert queue.due(envelope.expires_at) == []


def test_expired_message_does_not_receive_another_retry():
    envelope = make()
    queue = RetryQueue()
    attempt = queue.record(envelope, envelope.expires_at, "timeout")
    assert attempt.next_attempt_at is None
    assert queue.due(envelope.expires_at) == []


def test_retry_attempt_limit_is_enforced():
    envelope = make()
    queue = RetryQueue(RetryPolicy(max_attempts=2, base_delay_seconds=1))
    queue.record(envelope, envelope.created_at, "timeout")
    queue.record(envelope, envelope.created_at + timedelta(seconds=1), "timeout")
    with pytest.raises(ValueError, match="maximum delivery attempts"):
        queue.record(envelope, envelope.created_at + timedelta(seconds=2), "timeout")


def test_retry_policy_rejects_non_finite_or_non_numeric_delays():
    with pytest.raises(ValueError, match="finite"):
        RetryPolicy(base_delay_seconds=float("inf"))
    with pytest.raises(ValueError, match="finite"):
        RetryPolicy(max_delay_seconds=float("nan"))
    with pytest.raises(TypeError, match="finite number"):
        RetryPolicy(base_delay_seconds="5")
