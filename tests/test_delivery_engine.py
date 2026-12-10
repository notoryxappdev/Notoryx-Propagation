from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation import (
    DurableDeliveryEngine,
    ForwardingState,
    PropagationEnvelope,
    PropagationMetrics,
    RetryPolicy,
    SQLiteDeliveryClaims,
    SQLiteForwardingJournal,
    SQLiteMessageSpool,
    SQLiteRetryQueue,
)
from notoryx_propagation.adapters import AdapterCapabilities, AdapterRegistry, SendResult

S = ForwardingState
START = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
POLICY = RetryPolicy(max_attempts=3, base_delay_seconds=10, max_delay_seconds=60)
LEASE = timedelta(seconds=30)


class Clock:
    def __init__(self):
        self.now = START

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)


class ScriptedSender:
    def __init__(self, *results, during=None):
        self.results = list(results)
        self.sent = []
        self.during = during

    def send(self, envelope):
        self.sent.append(envelope.message_id)
        if self.during is not None:
            self.during(envelope)
        result = self.results.pop(0) if self.results else SendResult(True, "tx-1")
        if isinstance(result, Exception):
            raise result
        return result


def envelope(message_id, ttl=600, payload=b"x", destination="node-b", protocol="test"):
    return PropagationEnvelope(
        message_id=message_id,
        origin="node-a",
        destination=destination,
        payload=payload,
        created_at=START,
        expires_at=START + timedelta(seconds=ttl),
        hop_limit=2,
        protocol=protocol,
    )


class Node:
    def __init__(self, database, sender, worker_id="worker-1", clock=None, claims=None, metrics=None):
        self.database = database
        self.clock = clock or Clock()
        self.spool = SQLiteMessageSpool(database)
        self.retries = SQLiteRetryQueue(database, POLICY)
        self.journal = SQLiteForwardingJournal(database)
        self.claims = claims or SQLiteDeliveryClaims(database)
        self.sender = sender
        self.engine = DurableDeliveryEngine(
            spool=self.spool,
            retries=self.retries,
            journal=self.journal,
            claims=self.claims,
            sender=sender,
            worker_id=worker_id,
            lease=LEASE,
            clock=self.clock,
            metrics=metrics,
        )

    def close(self):
        for part in (self.spool, self.retries, self.journal, self.claims):
            part.close()


@pytest.fixture
def database(tmp_path):
    return tmp_path / "node.sqlite3"


def make(database, *results, **kw):
    return Node(database, ScriptedSender(*results), **kw)


def test_enqueue_spools_and_queues(database):
    node = make(database)
    assert node.engine.enqueue(envelope("m1")) is S.QUEUED
    assert node.spool.contains("m1")
    assert [t.current for t in node.journal.history("m1")] == [S.RECEIVED, S.VALIDATED, S.QUEUED]
    assert node.engine.enqueue(envelope("m1")) is S.QUEUED
    assert len(node.journal.history("m1")) == 3


def test_enqueue_finishes_a_partial_enqueue(database):
    node = make(database)
    node.journal.start("half")
    assert node.engine.enqueue(envelope("half")) is S.QUEUED
    assert node.spool.contains("half")
    node.spool.put(envelope("spooled-only"))
    assert node.engine.enqueue(envelope("spooled-only")) is S.QUEUED


def test_enqueue_leaves_finished_messages_alone(database):
    node = make(database)
    node.engine.enqueue(envelope("m1"))
    node.engine.run_once()
    assert node.engine.enqueue(envelope("m1")) is S.DELIVERED
    assert not node.spool.contains("m1")


def test_enqueue_refuses_naive_times_before_touching_journal(database):
    node = make(database)
    naive = PropagationEnvelope("n", "a", None, b"x", START.replace(tzinfo=None),
                                (START + timedelta(minutes=1)).replace(tzinfo=None), 1, "t")
    with pytest.raises(ValueError, match="timezone-aware"):
        node.engine.enqueue(naive)
    assert node.journal.state("n") is None


def test_successful_delivery(database):
    metrics = PropagationMetrics()
    node = make(database, SendResult(True, "tx-9"), metrics=metrics)
    node.engine.enqueue(envelope("m1"))
    report = node.engine.run_once()
    [outcome] = report.outcomes
    assert outcome.outcome == "delivered"
    assert outcome.attempt == 1
    assert outcome.transport_message_id == "tx-9"
    assert node.journal.state("m1") is S.DELIVERED
    assert not node.spool.contains("m1")
    assert node.claims.active(node.clock()) == ()
    assert node.retries.history("m1")[-1].outcome == "delivered"
    assert metrics.snapshot()["delivery"] == {"delivered": 1}
    assert [t.current for t in node.journal.history("m1")][-2:] == [S.FORWARDING, S.DELIVERED]


def test_retry_then_delivery(database):
    node = make(database, SendResult(False, reason="radio busy"), SendResult(True))
    node.engine.enqueue(envelope("m1"))
    first = node.engine.run_once()
    assert first.by_outcome("retry") == ("m1",)
    assert node.journal.state("m1") is S.RETRY_WAIT
    assert node.retries.history("m1")[0].outcome == "not-accepted: radio busy"
    node.clock.advance(9)
    waiting = node.engine.run_once()
    assert waiting.outcomes == ()
    assert waiting.skipped == {"retry_not_due": ("m1",)}
    node.clock.advance(1)
    second = node.engine.run_once()
    assert second.outcomes[0].outcome == "delivered"
    assert second.outcomes[0].attempt == 2
    assert node.sender.sent == ["m1", "m1"]


def test_permanent_refusal_fails_at_once(database):
    node = make(database, SendResult(False, reason="payload-too-large: 300 bytes"))
    node.engine.enqueue(envelope("m1"))
    assert node.engine.run_once().by_outcome("failed") == ("m1",)
    assert node.journal.state("m1") is S.FAILED
    assert not node.spool.contains("m1")


def test_attempts_used_up_fail(database):
    node = make(database, *[SendResult(False, reason="busy")] * 3)
    node.engine.enqueue(envelope("m1"))
    outcomes = []
    for wait in (0, 10, 20):
        node.clock.advance(wait)
        outcomes.extend(o.outcome for o in node.engine.run_once().outcomes)
    assert outcomes == ["retry", "retry", "failed"]
    assert node.journal.state("m1") is S.FAILED


def test_retry_past_expiry_expires(database):
    node = make(database, SendResult(False, reason="busy"))
    node.engine.enqueue(envelope("m1", ttl=5))
    assert node.engine.run_once().by_outcome("expired") == ("m1",)
    assert node.journal.state("m1") is S.EXPIRED
    assert not node.spool.contains("m1")


def test_sender_exception_is_a_retryable_attempt(database):
    node = make(database, OSError("serial port gone"))
    node.engine.enqueue(envelope("m1"))
    [outcome] = node.engine.run_once().outcomes
    assert outcome.outcome == "retry"
    assert outcome.reason == "sender-error: OSError: serial port gone"
    assert node.claims.active(node.clock()) == ()


def test_sender_returning_wrong_type_is_a_retryable_attempt(database):
    node = make(database, "ok")
    node.engine.enqueue(envelope("m1"))
    [outcome] = node.engine.run_once().outcomes
    assert outcome.outcome == "retry"
    assert "SendResult" in outcome.reason


def test_fifo_and_limit(database):
    node = make(database)
    for name in ("c", "a", "b"):
        node.engine.enqueue(envelope(name))
    assert [o.message_id for o in node.engine.run_once(limit=2).outcomes] == ["c", "a"]
    assert [o.message_id for o in node.engine.run_once(limit=2).outcomes] == ["b"]


def test_claim_lost_before_send_leaves_message_queued(database):
    clock = Clock()

    class SlowClaims(SQLiteDeliveryClaims):
        slow = True

        def claim_many(self, *args, **kwargs):
            result = super().claim_many(*args, **kwargs)
            if self.slow:
                self.slow = False
                clock.advance(31)
            return result

    node = make(database, clock=clock, claims=SlowClaims(database))
    node.engine.enqueue(envelope("m1"))
    [outcome] = node.engine.run_once().outcomes
    assert outcome.outcome == "lost_before_send"
    assert node.sender.sent == []
    assert node.journal.state("m1") is S.QUEUED
    assert node.engine.run_once().outcomes[0].outcome == "delivered"


def test_claim_lost_after_send_records_nothing(database):
    clock = Clock()
    node = None

    def slow_send(env):
        clock.advance(31)
        node.claims.claim(env.message_id, "worker-2", clock(), LEASE)

    node = Node(database, ScriptedSender(during=slow_send), clock=clock)
    node.engine.enqueue(envelope("m1"))
    [outcome] = node.engine.run_once().outcomes
    assert outcome.outcome == "lost_after_send"
    assert node.retries.history("m1") == ()
    assert node.journal.state("m1") is S.FORWARDING
    assert node.claims.holder("m1", clock()).worker_id == "worker-2"


def test_message_claimed_between_select_and_claim(database):
    class RacedClaims(SQLiteDeliveryClaims):
        def claim_many(self, message_ids, worker_id, now, lease):
            ids = list(message_ids)
            if ids:
                super().claim_many(ids[:1], "worker-2", now, lease)
            return super().claim_many(ids, worker_id, now, lease)

    node = make(database, claims=RacedClaims(database))
    node.engine.enqueue(envelope("a"))
    node.engine.enqueue(envelope("b"))
    report = node.engine.run_once()
    assert report.claimed_elsewhere == ("a",)
    assert report.by_outcome("delivered") == ("b",)
    assert node.sender.sent == ["b"]


def test_message_finished_between_select_and_claim_is_stale(database):
    node = None

    class FinishingClaims(SQLiteDeliveryClaims):
        def claim_many(self, message_ids, worker_id, now, lease):
            ids = list(message_ids)
            for state in (S.FORWARDING, S.DELIVERED):
                node.journal.transition(ids[0], state)
            return super().claim_many(ids, worker_id, now, lease)

    node = make(database, claims=FinishingClaims(database))
    node.engine.enqueue(envelope("m1"))
    [outcome] = node.engine.run_once().outcomes
    assert outcome.outcome == "stale"
    assert outcome.reason == "state is delivered"
    assert node.sender.sent == []
    assert node.claims.active(node.clock()) == ()


def test_second_worker_skips_message_in_flight(database):
    clock = Clock()
    second = None
    seen = {}

    def during(env):
        seen["report"] = second.engine.run_once()

    first = Node(database, ScriptedSender(during=during), clock=clock)
    second = Node(database, ScriptedSender(), worker_id="worker-2", clock=clock)
    first.engine.enqueue(envelope("m1"))
    first.engine.run_once()
    assert seen["report"].outcomes == ()
    assert seen["report"].skipped == {"in_flight": ("m1",)}
    assert second.sender.sent == []
    assert first.journal.state("m1") is S.DELIVERED


def test_queue_survives_restart(database):
    first = make(database)
    first.engine.enqueue(envelope("m1"))
    first.close()
    second = make(database)
    assert second.engine.run_once().by_outcome("delivered") == ("m1",)


def test_works_with_adapter_registry(database):
    class Radio:
        protocol_name = "test"
        capabilities = AdapterCapabilities(max_payload_bytes=4)

        def __init__(self):
            self.sent = []

        def send(self, env):
            self.sent.append(env.message_id)
            return SendResult(True, f"radio-{env.message_id}")

    radio = Radio()
    registry = AdapterRegistry()
    registry.register(radio)
    node = Node(database, registry)
    node.engine.enqueue(envelope("small"))
    node.engine.enqueue(envelope("big", payload=b"12345"))
    report = node.engine.run_once()
    assert report.by_outcome("delivered") == ("small",)
    assert report.by_outcome("failed") == ("big",)
    assert radio.sent == ["small"]


def test_validation(database):
    node = make(database)
    base = dict(spool=node.spool, retries=node.retries, journal=node.journal,
                claims=node.claims, sender=node.sender, worker_id="w")
    with pytest.raises(TypeError):
        DurableDeliveryEngine(**{**base, "spool": object()})
    with pytest.raises(TypeError):
        DurableDeliveryEngine(**{**base, "sender": object()})
    with pytest.raises(ValueError):
        DurableDeliveryEngine(**{**base, "worker_id": " "})
    with pytest.raises(ValueError):
        DurableDeliveryEngine(**{**base, "lease": timedelta(0)})
    with pytest.raises(TypeError):
        DurableDeliveryEngine(**{**base, "clock": "now"})
    naive = DurableDeliveryEngine(**{**base, "clock": lambda: START.replace(tzinfo=None)})
    with pytest.raises(ValueError, match="timezone-aware"):
        naive.run_once()
    with pytest.raises(TypeError):
        node.engine.enqueue("m1")
