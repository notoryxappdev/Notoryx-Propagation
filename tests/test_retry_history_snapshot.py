from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation.models import PropagationEnvelope
from notoryx_propagation.retry import RetryPolicy, RetryQueue


def make():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return PropagationEnvelope(
        "history-message", "node-a", "node-b", b"x",
        now, now + timedelta(minutes=5), 2, "opaque"
    )


def test_history_returns_immutable_snapshot_of_attempts():
    envelope = make()
    queue = RetryQueue(RetryPolicy(base_delay_seconds=1))
    first = queue.record(envelope, envelope.created_at, "timeout")

    history = queue.history(envelope.message_id)

    assert history == (first,)
    assert isinstance(history, tuple)
    with pytest.raises(AttributeError):
        history.append(first)
    assert len(queue.history(envelope.message_id)) == 1


@pytest.mark.parametrize("message_id", [None, 7])
def test_history_rejects_non_string_message_ids(message_id):
    with pytest.raises(TypeError, match="message_id must be a string"):
        RetryQueue().history(message_id)


@pytest.mark.parametrize("message_id", ["", "  "])
def test_history_rejects_blank_message_ids(message_id):
    with pytest.raises(ValueError, match="non-empty string"):
        RetryQueue().history(message_id)


def test_history_returns_empty_tuple_for_unknown_message():
    assert RetryQueue().history("unknown") == ()
