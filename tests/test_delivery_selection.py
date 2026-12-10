from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation import (
    DeliverySelector,
    ForwardingLifecycle,
    ForwardingState,
    PropagationEnvelope,
    RetryPolicy,
    RetryQueue,
    SelectionResult,
    SQLiteForwardingJournal,
    SQLiteMessageSpool,
    SQLiteRetryQueue,
)
from notoryx_propagation.delivery_selection import SKIP_REASONS

S = ForwardingState
NOW = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
POLICY = RetryPolicy(max_attempts=3, base_delay_seconds=10, max_delay_seconds=60)

PATHS = {
    S.RECEIVED: [],
    S.VALIDATED: [S.VALIDATED],
    S.QUEUED: [S.VALIDATED, S.QUEUED],
    S.FORWARDING: [S.VALIDATED, S.QUEUED, S.FORWARDING],
    S.RETRY_WAIT: [S.VALIDATED, S.QUEUED, S.FORWARDING, S.RETRY_WAIT],
    S.DELIVERED: [S.VALIDATED, S.QUEUED, S.FORWARDING, S.DELIVERED],
    S.REJECTED: [S.REJECTED],
    S.FAILED: [S.VALIDATED, S.QUEUED, S.FAILED],
    S.EXPIRED: [S.EXPIRED],
}


def at(seconds):
    return NOW + timedelta(seconds=seconds)


def envelope(message_id, ttl=600):
    return PropagationEnvelope(
        message_id=message_id,
        origin="node-a",
        destination=None,
        payload=message_id.encode(),
        created_at=NOW,
        expires_at=at(ttl),
        hop_limit=2,
        protocol="test",
    )


@pytest.fixture
def node(tmp_path):
    database = tmp_path / "node.sqlite3"
    with SQLiteMessageSpool(database) as spool, SQLiteRetryQueue(
        database, POLICY
    ) as retries, SQLiteForwardingJournal(database) as journal:
        yield spool, retries, journal


def add(node, message_id, state, ttl=600):
    spool, _, journal = node
    spool.put(envelope(message_id, ttl))
    journal.start(message_id)
    for step in PATHS[state]:
        journal.transition(message_id, step)


def test_queued_messages_are_candidates_in_spool_order(node):
    spool, retries, journal = node
    for name in ("c", "a", "b"):
        add(node, name, S.QUEUED)
    result = DeliverySelector(spool, retries, journal).select(NOW)
    assert result.message_ids == ("c", "a", "b")
    assert all(c.attempt == 1 and c.state is S.QUEUED for c in result.candidates)
    assert result.candidates[0].envelope.payload == b"c"
    assert result.skipped == {}


@pytest.mark.parametrize(
    "state, reason",
    [
        (S.RECEIVED, "not_ready"),
        (S.VALIDATED, "not_ready"),
        (S.FORWARDING, "in_flight"),
        (S.DELIVERED, "final"),
        (S.REJECTED, "final"),
        (S.FAILED, "final"),
        (S.EXPIRED, "final"),
    ],
)
def test_states_that_are_not_ready_are_skipped(node, state, reason):
    spool, retries, journal = node
    add(node, "m", state)
    result = DeliverySelector(spool, retries, journal).select(NOW)
    assert result.candidates == ()
    assert result.skipped == {reason: ("m",)}


def test_untracked_messages_are_skipped(node):
    spool, retries, journal = node
    spool.put(envelope("stray"))
    result = DeliverySelector(spool, retries, journal).select(NOW)
    assert result.skipped == {"untracked": ("stray",)}


def test_retry_waits_until_due(node):
    spool, retries, journal = node
    add(node, "m", S.RETRY_WAIT)
    retries.record(envelope("m"), NOW, "timeout")
    selector = DeliverySelector(spool, retries, journal)
    early = selector.select(at(9))
    assert early.skipped == {"retry_not_due": ("m",)}
    due = selector.select(at(10))
    assert due.message_ids == ("m",)
    assert due.candidates[0].attempt == 2
    assert due.candidates[0].state is S.RETRY_WAIT


def test_used_up_retries_are_skipped(node):
    spool, retries, journal = node
    add(node, "m", S.RETRY_WAIT)
    for offset in (0, 10, 30):
        retries.record(envelope("m"), at(offset), "timeout")
    result = DeliverySelector(spool, retries, journal).select(at(500))
    assert result.skipped == {"retries_exhausted": ("m",)}


def test_terminal_retry_outcome_is_skipped(node):
    spool, retries, journal = node
    add(node, "m", S.QUEUED)
    retries.record(envelope("m"), NOW, "failed")
    result = DeliverySelector(spool, retries, journal).select(at(500))
    assert result.skipped == {"retries_exhausted": ("m",)}


def test_expired_messages_are_not_considered(node):
    spool, retries, journal = node
    add(node, "old", S.QUEUED, ttl=10)
    add(node, "new", S.QUEUED, ttl=600)
    assert DeliverySelector(spool, retries, journal).select(at(10)).message_ids == ("new",)


def test_limit_counts_candidates_not_skips(node):
    spool, retries, journal = node
    add(node, "busy", S.FORWARDING)
    for name in ("a", "b", "c"):
        add(node, name, S.QUEUED)
    result = DeliverySelector(spool, retries, journal).select(NOW, limit=2)
    assert result.message_ids == ("a", "b")
    assert result.skipped == {"in_flight": ("busy",)}


def test_mixed_queue_reports_every_reason(node):
    spool, retries, journal = node
    add(node, "ready", S.QUEUED)
    add(node, "early", S.VALIDATED)
    add(node, "waiting", S.RETRY_WAIT)
    retries.record(envelope("waiting"), at(5), "timeout")
    add(node, "due", S.RETRY_WAIT)
    retries.record(envelope("due"), NOW, "timeout")
    add(node, "sending", S.FORWARDING)
    result = DeliverySelector(spool, retries, journal).select(at(12))
    assert result.message_ids == ("ready", "due")
    assert result.skipped == {
        "not_ready": ("early",),
        "retry_not_due": ("waiting",),
        "in_flight": ("sending",),
    }
    assert set(result.skipped) <= set(SKIP_REASONS)


def test_spool_only_selects_every_pending_message(node):
    spool, _, _ = node
    spool.put(envelope("a"))
    spool.put(envelope("b"))
    result = DeliverySelector(spool).select(NOW)
    assert result.message_ids == ("a", "b")
    assert result.candidates[0].state is None


def test_works_with_in_memory_retry_queue_and_lifecycle(node):
    spool, _, _ = node
    lifecycle = ForwardingLifecycle()
    retries = RetryQueue(POLICY)
    for name in ("a", "b"):
        spool.put(envelope(name))
        lifecycle.start(name)
        for step in PATHS[S.RETRY_WAIT]:
            lifecycle.transition(name, step)
    retries.record(envelope("a"), NOW, "timeout")
    retries.record(envelope("b"), at(5), "timeout")
    result = DeliverySelector(spool, retries, lifecycle).select(at(10))
    assert result.message_ids == ("a",)
    assert result.candidates[0].attempt == 2
    assert result.skipped == {"retry_not_due": ("b",)}


def test_selection_does_not_change_anything(node):
    spool, retries, journal = node
    add(node, "m", S.QUEUED)
    selector = DeliverySelector(spool, retries, journal)
    first = selector.select(NOW)
    second = selector.select(NOW)
    assert first == second
    assert journal.state("m") is S.QUEUED
    assert retries.history("m") == ()
    assert spool.count() == 1
    assert isinstance(first, SelectionResult)


def test_input_validation(node):
    spool, retries, journal = node
    with pytest.raises(TypeError):
        DeliverySelector(object())
    with pytest.raises(TypeError):
        DeliverySelector(spool, retries=object())
    with pytest.raises(TypeError):
        DeliverySelector(spool, states=object())
    selector = DeliverySelector(spool, retries, journal)
    with pytest.raises(TypeError):
        selector.select("noon")
    with pytest.raises(ValueError):
        selector.select(NOW, limit=0)
    with pytest.raises(TypeError):
        selector.select(NOW, limit=True)


def test_claimed_messages_are_skipped_until_lease_runs_out(node, tmp_path):
    from notoryx_propagation import SQLiteDeliveryClaims

    spool, retries, journal = node
    add(node, "held", S.QUEUED)
    add(node, "free", S.QUEUED)
    with SQLiteDeliveryClaims(tmp_path / "node.sqlite3") as claims:
        claims.claim("held", "other-worker", NOW, timedelta(seconds=30))
        selector = DeliverySelector(spool, retries, journal, claims=claims)
        result = selector.select(at(10))
        assert result.message_ids == ("free",)
        assert result.skipped == {"claimed": ("held",)}
        assert selector.select(at(30)).message_ids == ("held", "free")


def test_claims_source_is_validated(node):
    spool, _, _ = node
    with pytest.raises(TypeError, match="holder"):
        DeliverySelector(spool, claims=object())
