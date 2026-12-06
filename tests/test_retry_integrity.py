from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation.models import PropagationEnvelope
from notoryx_propagation.retry import RetryPolicy, RetryQueue


def make(message_id="stable", expires_minutes=5):
    created = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return PropagationEnvelope(
        message_id, "node-a", "node-b", b"x", created,
        created + timedelta(minutes=expires_minutes), 2, "opaque"
    )


def test_attempt_cannot_precede_message_creation():
    envelope = make()
    queue = RetryQueue()
    with pytest.raises(ValueError, match="precede message creation"):
        queue.record(envelope, envelope.created_at - timedelta(seconds=1), "timeout")
    assert queue.attempts == {}


def test_message_expiry_cannot_change_between_attempts():
    queue = RetryQueue(RetryPolicy(base_delay_seconds=1))
    original = make()
    changed = make(expires_minutes=10)
    queue.record(original, original.created_at, "timeout")

    with pytest.raises(ValueError, match="expiry cannot change"):
        queue.record(changed, original.created_at + timedelta(seconds=1), "timeout")

    assert len(queue.attempts["stable"]) == 1


def test_retry_recording_rejects_naive_time_for_aware_message():
    envelope = make()
    queue = RetryQueue()
    with pytest.raises(ValueError, match="compatible timezones"):
        queue.record(envelope, datetime(2026, 1, 1), "timeout")
    assert queue.attempts == {}


def test_due_rejects_naive_time_for_aware_retry_timestamp():
    envelope = make()
    queue = RetryQueue(RetryPolicy(base_delay_seconds=1))
    queue.record(envelope, envelope.created_at, "timeout")
    with pytest.raises(ValueError, match="compatible timezones"):
        queue.due(datetime(2026, 1, 1, 0, 0, 2))
