from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation.engine import PropagationEngine
from notoryx_propagation.metrics import PropagationMetrics
from notoryx_propagation.models import PropagationEnvelope


def make(message_id):
    created = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return PropagationEnvelope(
        message_id, "origin", "destination", b"payload",
        created, created + timedelta(minutes=1), 2, "opaque"
    )


def test_preloaded_seen_ids_are_rejected_as_duplicates_without_mutation():
    engine = PropagationEngine(seen={"known-id"})
    envelope = make("known-id")

    assert engine.admit(envelope, envelope.created_at) == (False, "duplicate")
    assert engine.seen == {"known-id"}


def test_preloaded_seen_ids_record_duplicate_metrics():
    metrics = PropagationMetrics()
    engine = PropagationEngine(seen={"known-id"}, metrics=metrics)
    envelope = make("known-id")

    assert engine.admit(envelope, envelope.created_at) == (False, "duplicate")
    assert metrics.snapshot()["admission"] == {"duplicate": 1}


@pytest.mark.parametrize("seen", [None, [], {}, "message-id"])
def test_engine_requires_seen_to_be_a_set(seen):
    with pytest.raises(TypeError, match="seen must be a set"):
        PropagationEngine(seen=seen)
