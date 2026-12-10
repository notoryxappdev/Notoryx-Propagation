import sqlite3
import threading
from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation import (
    PropagationEnvelope,
    RetryPolicy,
    RetryQueue,
    SQLiteRetryQueue,
)
from notoryx_propagation.persistent_retry import RETRY_SCHEMA_VERSION

NOW = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
POLICY = RetryPolicy(max_attempts=3, base_delay_seconds=10, max_delay_seconds=60)


def envelope(message_id="m1", ttl=timedelta(minutes=10), **kw):
    fields = dict(
        message_id=message_id,
        origin="node-a",
        destination=None,
        payload=b"x",
        created_at=NOW,
        expires_at=NOW + ttl,
        hop_limit=2,
        protocol="test",
    )
    fields.update(kw)
    return PropagationEnvelope(**fields)


@pytest.fixture
def database(tmp_path):
    return tmp_path / "retry.sqlite3"


@pytest.fixture
def queue(database):
    with SQLiteRetryQueue(database, POLICY) as opened:
        yield opened


def at(seconds):
    return NOW + timedelta(seconds=seconds)


def test_retryable_outcome_schedules_backoff(queue):
    first = queue.record(envelope(), NOW, "timeout")
    assert first.attempt == 1
    assert first.next_attempt_at == at(10)
    second = queue.record(envelope(), at(10), "timeout")
    assert second.next_attempt_at == at(30)
    third = queue.record(envelope(), at(30), "timeout")
    assert third.next_attempt_at is None
    with pytest.raises(ValueError, match="maximum delivery attempts"):
        queue.record(envelope(), at(40), "timeout")


@pytest.mark.parametrize("outcome", ["delivered", "failed", "expired"])
def test_terminal_outcomes_stop_retries(queue, outcome):
    attempt = queue.record(envelope(), NOW, outcome)
    assert attempt.next_attempt_at is None
    assert queue.due(at(3600)) == []
    with pytest.raises(ValueError, match="terminal outcome"):
        queue.record(envelope(), at(5), "timeout")


def test_retry_is_not_scheduled_at_or_after_expiry(queue):
    attempt = queue.record(envelope(ttl=timedelta(seconds=10)), NOW, "timeout")
    assert attempt.next_attempt_at is None
    attempt = queue.record(envelope("m2", ttl=timedelta(seconds=11)), NOW, "timeout")
    assert attempt.next_attempt_at == at(10)


def test_attempt_after_expiry_is_recorded_without_retry(queue):
    queue.record(envelope(ttl=timedelta(seconds=30)), NOW, "timeout")
    late = queue.record(envelope(ttl=timedelta(seconds=30)), at(45), "timeout")
    assert late.next_attempt_at is None


def test_matches_in_memory_queue():
    scripts = [
        [(0, "timeout"), (10, "busy"), (30, "timeout")],
        [(0, "timeout"), (10, "delivered")],
        [(0, "failed")],
        [(0, "timeout"), (595, "timeout")],
        [(0, "timeout"), (12, "timeout"), (50, "expired")],
    ]
    for index, script in enumerate(scripts):
        memory = RetryQueue(POLICY)
        with SQLiteRetryQueue(":memory:", POLICY) as durable:
            for offset, outcome in script:
                expected = memory.record(envelope(), at(offset), outcome)
                actual = durable.record(envelope(), at(offset), outcome)
                assert actual == expected, (index, offset, outcome)
            assert durable.history("m1") == memory.history("m1")
            for probe in (0, 9, 10, 29, 30, 600, 601):
                assert durable.due(at(probe)) == memory.due(at(probe)), (index, probe)


def test_history_and_schedule_survive_reopen(database):
    with SQLiteRetryQueue(database, POLICY) as first:
        first.record(envelope(), NOW, "timeout")
    with SQLiteRetryQueue(database, POLICY) as reopened:
        history = reopened.history("m1")
        assert len(history) == 1
        assert history[0].next_attempt_at == at(10)
        assert reopened.due(at(10)) == ["m1"]
        second = reopened.record(envelope(), at(10), "timeout")
        assert second.attempt == 2


def test_history_keeps_original_offsets(queue):
    zone = timezone(timedelta(hours=-5))
    local = envelope(created_at=NOW.astimezone(zone), expires_at=at(600).astimezone(zone))
    queue.record(local, at(1).astimezone(zone), "timeout")
    stored = queue.history("m1")[0]
    assert stored.attempted_at.utcoffset() == timedelta(hours=-5)
    assert stored.attempted_at == at(1)
    assert stored.expires_at == at(600)


def test_due_orders_by_retry_time_and_skips_expired(queue):
    queue.record(envelope("late", ttl=timedelta(hours=1)), at(5), "timeout")
    queue.record(envelope("early", ttl=timedelta(hours=1)), NOW, "timeout")
    queue.record(envelope("gone", ttl=timedelta(seconds=12)), NOW, "timeout")
    assert queue.due(at(10)) == ["early", "gone"]
    assert queue.due(at(15)) == ["early", "late"]
    assert queue.due(at(15), limit=1) == ["early"]
    assert queue.due(at(9)) == []


def test_due_limit_validation(queue):
    with pytest.raises(ValueError):
        queue.due(NOW, limit=0)
    with pytest.raises(TypeError):
        queue.due(NOW, limit=True)


def test_next_due_at(queue):
    assert queue.next_due_at() is None
    queue.record(envelope("a"), at(5), "timeout")
    queue.record(envelope("b"), NOW, "timeout")
    queue.record(envelope("c"), NOW, "delivered")
    assert queue.next_due_at() == at(10)


def test_attempt_cannot_go_back_in_time(queue):
    queue.record(envelope(), at(20), "timeout")
    with pytest.raises(ValueError, match="previous attempt"):
        queue.record(envelope(), at(19), "timeout")
    assert len(queue.history("m1")) == 1


def test_attempt_cannot_precede_creation(queue):
    with pytest.raises(ValueError, match="message creation"):
        queue.record(envelope(), NOW - timedelta(seconds=1), "timeout")
    assert queue.count() == 0


def test_expiry_cannot_change(queue):
    queue.record(envelope(), NOW, "timeout")
    with pytest.raises(ValueError, match="expiry cannot change"):
        queue.record(envelope(ttl=timedelta(minutes=20)), at(10), "timeout")
    assert len(queue.history("m1")) == 1


def test_forget_removes_everything(queue):
    queue.record(envelope(), NOW, "timeout")
    queue.record(envelope(), at(10), "delivered")
    assert queue.forget("m1") is True
    assert queue.forget("m1") is False
    assert queue.history("m1") == ()
    assert queue.count() == 0
    assert queue.record(envelope(), at(20), "timeout").attempt == 1


def test_remove_expired_cleans_history(queue):
    queue.record(envelope("b", ttl=timedelta(seconds=30)), NOW, "timeout")
    queue.record(envelope("a", ttl=timedelta(seconds=20)), NOW, "delivered")
    queue.record(envelope("keep"), NOW, "timeout")
    assert queue.remove_expired(at(30)) == ("a", "b")
    assert queue.history("a") == ()
    assert queue.history("b") == ()
    assert queue.count() == 1
    assert queue.remove_expired(at(30)) == ()


def test_failed_write_rolls_back(queue):
    queue.record(envelope(), NOW, "timeout")
    queue._connection.execute(
        """
        CREATE TRIGGER fail_schedule BEFORE UPDATE ON retry_schedule
        BEGIN SELECT RAISE(ABORT, 'simulated crash'); END
        """
    )
    with pytest.raises(sqlite3.IntegrityError):
        queue.record(envelope(), at(10), "timeout")
    assert len(queue.history("m1")) == 1
    queue._connection.execute("DROP TRIGGER fail_schedule")
    assert queue.record(envelope(), at(10), "timeout").attempt == 2


def test_two_handles_number_attempts_once(database):
    with SQLiteRetryQueue(database, POLICY) as first, SQLiteRetryQueue(database, POLICY) as second:
        assert first.record(envelope(), NOW, "timeout").attempt == 1
        assert second.record(envelope(), at(10), "timeout").attempt == 2
        assert [a.attempt for a in first.history("m1")] == [1, 2]


def test_concurrent_threads_never_exceed_max_attempts(queue):
    outcomes = []
    lock = threading.Lock()

    def worker():
        try:
            queue.record(envelope(), at(1), "timeout")
            result = True
        except ValueError:
            result = False
        with lock:
            outcomes.append(result)

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert outcomes.count(True) == POLICY.max_attempts
    assert [a.attempt for a in queue.history("m1")] == [1, 2, 3]


def test_new_policy_applies_after_reopen(database):
    with SQLiteRetryQueue(database, POLICY) as first:
        first.record(envelope(), NOW, "timeout")
    strict = RetryPolicy(max_attempts=1)
    with SQLiteRetryQueue(database, strict) as reopened:
        with pytest.raises(ValueError, match="maximum delivery attempts"):
            reopened.record(envelope(), at(10), "timeout")


def test_newer_schema_version_is_refused(database):
    with SQLiteRetryQueue(database):
        pass
    connection = sqlite3.connect(database)
    connection.execute(
        "UPDATE retry_meta SET value = ? WHERE key = 'schema_version'",
        (RETRY_SCHEMA_VERSION + 1,),
    )
    connection.commit()
    connection.close()
    with pytest.raises(RuntimeError, match="schema version"):
        SQLiteRetryQueue(database)


def test_naive_times_are_rejected(queue):
    naive = envelope(created_at=NOW.replace(tzinfo=None), expires_at=at(600).replace(tzinfo=None))
    with pytest.raises(ValueError, match="timezone-aware"):
        queue.record(naive, NOW.replace(tzinfo=None), "timeout")
    with pytest.raises(ValueError, match="timezone-aware"):
        queue.record(envelope(), NOW.replace(tzinfo=None), "timeout")
    with pytest.raises(ValueError, match="timezone-aware"):
        queue.due(NOW.replace(tzinfo=None))
    assert queue.count() == 0


def test_input_validation(queue):
    with pytest.raises(TypeError):
        queue.record("m1", NOW, "timeout")
    with pytest.raises(TypeError):
        queue.record(envelope(), NOW, 5)
    with pytest.raises(ValueError):
        queue.record(envelope(), NOW, "  ")
    with pytest.raises(TypeError):
        queue.record(envelope(), "now", "timeout")
    for call in (queue.history, queue.forget):
        with pytest.raises(ValueError):
            call(" ")
        with pytest.raises(TypeError):
            call(3)
    with pytest.raises(TypeError):
        SQLiteRetryQueue(":memory:", policy={"max_attempts": 2})


def test_closed_queue_refuses_use(database):
    queue = SQLiteRetryQueue(database)
    queue.close()
    queue.close()
    for call in (
        lambda: queue.record(envelope(), NOW, "timeout"),
        lambda: queue.history("m1"),
        lambda: queue.due(NOW),
        queue.next_due_at,
        queue.count,
    ):
        with pytest.raises(RuntimeError, match="closed"):
            call()


def test_expired_ids_lists_without_removing(queue):
    queue.record(envelope("b", ttl=timedelta(seconds=30)), NOW, "timeout")
    queue.record(envelope("a", ttl=timedelta(seconds=20)), NOW, "delivered")
    queue.record(envelope("keep"), NOW, "timeout")
    assert queue.expired_ids(at(30)) == ("a", "b")
    assert queue.count() == 3
    assert len(queue.history("a")) == 1
    with pytest.raises(ValueError, match="timezone-aware"):
        queue.expired_ids(NOW.replace(tzinfo=None))
