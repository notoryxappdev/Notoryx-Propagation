from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation.engine import PropagationEngine
from notoryx_propagation.models import PropagationEnvelope


def make(hop_limit=2, message_id="m1", payload=b"payload"):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return PropagationEnvelope(
        message_id, "a", "b", payload, now, now + timedelta(minutes=5), hop_limit, "unknown"
    )


def test_admission_is_bounded_and_deduplicated():
    engine = PropagationEngine()
    now = make().created_at
    assert engine.admit(make(), now) == (True, "accepted")
    assert engine.admit(make(), now) == (False, "duplicate")
    assert engine.admit(make(message_id="m2"), now) == (True, "accepted")


def test_next_hop_decrements_budget():
    envelope = make(2)
    assert PropagationEngine().next_hop(envelope).hop_limit == 1


def test_exhausted_budget_is_rejected():
    envelope = make(0)
    assert PropagationEngine().admit(envelope, envelope.created_at) == (
        False,
        "hop-budget-exhausted",
    )


def test_expired_and_oversized_envelopes_are_rejected():
    envelope = make(payload=b"x" * 166)
    engine = PropagationEngine()
    assert engine.admit(envelope, envelope.created_at) == (False, "payload-too-large")
    assert engine.admit(make(message_id="expired"), make().expires_at) == (False, "expired")


def test_envelope_rejects_invalid_metadata_and_mixed_timezone_awareness():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with pytest.raises(ValueError, match="message_id"):
        PropagationEnvelope("", "a", "b", b"x", now, now + timedelta(seconds=1), 1, "x")
    with pytest.raises(ValueError, match="compatible timezones"):
        PropagationEnvelope("m", "a", "b", b"x", now, now.replace(tzinfo=None), 1, "x")


def test_concurrent_admission_only_accepts_once():
    engine = PropagationEngine()
    envelope = make()
    with ThreadPoolExecutor(max_workers=12) as pool:
        results = list(
            pool.map(lambda _: engine.admit(envelope, envelope.created_at), range(40))
        )
    assert results.count((True, "accepted")) == 1
    assert results.count((False, "duplicate")) == 39


def test_sqlite_seen_store_survives_engine_restart(tmp_path):
    from notoryx_propagation.storage import SQLiteSeenStore

    database = tmp_path / "seen.sqlite3"
    envelope = make()
    with SQLiteSeenStore(database) as store:
        first_engine = PropagationEngine(seen_store=store)
        assert first_engine.admit(envelope, envelope.created_at) == (True, "accepted")
        assert store.count() == 1

    with SQLiteSeenStore(database) as reopened:
        second_engine = PropagationEngine(seen_store=reopened)
        assert second_engine.admit(envelope, envelope.created_at) == (False, "duplicate")
        assert reopened.contains(envelope.message_id)


def test_sqlite_seen_store_claim_is_atomic_across_threads(tmp_path):
    from notoryx_propagation.storage import SQLiteSeenStore

    with SQLiteSeenStore(tmp_path / "concurrent.sqlite3") as store:
        with ThreadPoolExecutor(max_workers=12) as pool:
            results = list(pool.map(lambda _: store.claim("same-id"), range(40)))
        assert results.count(True) == 1
        assert results.count(False) == 39


def test_sqlite_seen_store_rejects_use_after_close(tmp_path):
    from notoryx_propagation.storage import SQLiteSeenStore

    store = SQLiteSeenStore(tmp_path / "closed.sqlite3")
    store.close()
    with pytest.raises(RuntimeError, match="closed"):
        store.claim("message")
