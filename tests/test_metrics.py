from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation.engine import PropagationEngine
from notoryx_propagation.metrics import PropagationMetrics
from notoryx_propagation.models import PropagationEnvelope


def make(message_id="metric-1", hop_limit=2, payload=b"ok"):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return PropagationEnvelope(
        message_id,
        "origin",
        None,
        payload,
        now,
        now + timedelta(minutes=1),
        hop_limit,
        "opaque",
    )


def test_engine_records_admission_acceptance_and_rejection():
    metrics = PropagationMetrics()
    engine = PropagationEngine(metrics=metrics)
    envelope = make()
    assert engine.admit(envelope, envelope.created_at) == (True, "accepted")
    assert engine.admit(envelope, envelope.created_at) == (False, "duplicate")
    assert metrics.snapshot()["admission"] == {"accepted": 1, "duplicate": 1}


def test_metrics_records_delivery_outcomes_and_resets():
    metrics = PropagationMetrics()
    metrics.record_delivery("delivered")
    metrics.record_delivery("retry")
    assert metrics.snapshot()["delivery"] == {"delivered": 1, "retry": 1}
    metrics.reset()
    assert metrics.snapshot() == {"admission": {}, "delivery": {}}


def test_metrics_rejects_unknown_outcomes():
    metrics = PropagationMetrics()
    with pytest.raises(ValueError, match="unknown admission"):
        metrics.record_admission("mystery")
    with pytest.raises(ValueError, match="unknown delivery"):
        metrics.record_delivery("mystery")


@pytest.mark.parametrize("outcome", [None, 7, [], {}])
def test_metrics_rejects_non_string_outcome_types(outcome):
    metrics = PropagationMetrics()
    with pytest.raises(TypeError, match="outcome must be a string"):
        metrics.record_admission(outcome)
    with pytest.raises(TypeError, match="outcome must be a string"):
        metrics.record_delivery(outcome)


@pytest.mark.parametrize("outcome", ["", "  "])
def test_metrics_rejects_blank_outcomes(outcome):
    metrics = PropagationMetrics()
    with pytest.raises(ValueError, match="non-empty string"):
        metrics.record_admission(outcome)
    with pytest.raises(ValueError, match="non-empty string"):
        metrics.record_delivery(outcome)


def test_metrics_snapshot_is_detached():
    metrics = PropagationMetrics()
    metrics.record_admission("accepted")
    snapshot = metrics.snapshot()
    snapshot["admission"]["accepted"] = 999
    assert metrics.snapshot()["admission"]["accepted"] == 1


def test_concurrent_metrics_updates_are_not_lost():
    metrics = PropagationMetrics()
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda _: metrics.record_delivery("retry"), range(500)))
    assert metrics.snapshot()["delivery"]["retry"] == 500
