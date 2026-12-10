from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from notoryx_propagation.engine import PropagationEngine
from notoryx_propagation.metrics import PropagationMetrics
from notoryx_propagation.models import PropagationEnvelope


def test_concurrent_admission_claims_message_id_exactly_once():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    envelope = PropagationEnvelope(
        "shared-message",
        "node-a",
        "node-b",
        b"payload",
        now,
        now + timedelta(minutes=5),
        3,
        "opaque",
    )
    metrics = PropagationMetrics()
    engine = PropagationEngine(metrics=metrics)

    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(lambda _: engine.admit(envelope, now), range(64)))

    assert results.count((True, "accepted")) == 1
    assert results.count((False, "duplicate")) == 63
    snapshot = metrics.snapshot()
    assert snapshot["admission"] == {"accepted": 1, "duplicate": 63}
