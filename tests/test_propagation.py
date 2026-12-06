from datetime import datetime, timedelta, timezone
from notoryx_propagation.engine import PropagationEngine
from notoryx_propagation.models import PropagationEnvelope

def make(hop_limit=2, message_id="m1"):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return PropagationEnvelope(message_id, "a", "b", b"payload", now, now + timedelta(minutes=5), hop_limit, "unknown")

def test_admission_is_bounded_and_deduplicated():
    engine = PropagationEngine()
    now = make().created_at
    assert engine.admit(make(), now) == (True, "accepted")
    assert engine.admit(make(), now) == (False, "duplicate")
    assert engine.admit(make(message_id="m2"), now) == (True, "accepted")

def test_next_hop_decrements_budget():
    engine = PropagationEngine()
    envelope = make(2)
    assert engine.next_hop(envelope).hop_limit == 1

def test_exhausted_budget_is_rejected():
    assert PropagationEngine().admit(make(0), make().created_at) == (False, "hop-budget-exhausted")
