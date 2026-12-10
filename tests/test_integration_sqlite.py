"""The SQLite spool, retry queue and journal used together on one database file."""

from datetime import datetime, timedelta, timezone

from notoryx_propagation import (
    ExpiryMaintenance,
    ForwardingState,
    PropagationEnvelope,
    RetryPolicy,
    SQLiteForwardingJournal,
    SQLiteMessageSpool,
    SQLiteRetryQueue,
)
from notoryx_propagation.maintenance import ExpiringStore, ForwardingStateMachine

S = ForwardingState
NOW = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)


def envelope(message_id, ttl_seconds):
    return PropagationEnvelope(
        message_id=message_id,
        origin="node-a",
        destination=None,
        payload=b"x",
        created_at=NOW,
        expires_at=NOW + timedelta(seconds=ttl_seconds),
        hop_limit=1,
        protocol="test",
    )


def queue_and_fail_once(spool, retries, journal, message_id, ttl_seconds):
    spool.put(envelope(message_id, ttl_seconds))
    journal.start(message_id)
    for state in (S.VALIDATED, S.QUEUED, S.FORWARDING):
        journal.transition(message_id, state)
    retries.record(envelope(message_id, ttl_seconds), NOW, "timeout")
    journal.transition(message_id, S.RETRY_WAIT)


def test_components_satisfy_maintenance_protocols(tmp_path):
    database = tmp_path / "node.sqlite3"
    with SQLiteMessageSpool(database) as spool, SQLiteRetryQueue(
        database
    ) as retries, SQLiteForwardingJournal(database) as journal:
        assert isinstance(spool, ExpiringStore)
        assert isinstance(retries, ExpiringStore)
        assert isinstance(journal, ForwardingStateMachine)


def test_expiry_pass_over_shared_database_survives_restart(tmp_path):
    database = tmp_path / "node.sqlite3"
    policy = RetryPolicy(max_attempts=3, base_delay_seconds=5, max_delay_seconds=60)
    with SQLiteMessageSpool(database) as spool, SQLiteRetryQueue(
        database, policy
    ) as retries, SQLiteForwardingJournal(database) as journal:
        queue_and_fail_once(spool, retries, journal, "old", 10)
        queue_and_fail_once(spool, retries, journal, "fresh", 600)

    # Restart: every component reopens the same file.
    with SQLiteMessageSpool(database) as spool, SQLiteRetryQueue(
        database, policy
    ) as retries, SQLiteForwardingJournal(database) as journal:
        assert journal.active() == (("old", S.RETRY_WAIT), ("fresh", S.RETRY_WAIT))
        report = ExpiryMaintenance({"spool": spool, "retries": retries}, journal).run(
            NOW + timedelta(seconds=10)
        )
        assert report.marked_expired == ("old",)
        assert report.removed == {"spool": ("old",), "retries": ("old",)}
        assert journal.state("old") is S.EXPIRED
        assert journal.active() == (("fresh", S.RETRY_WAIT),)
        assert spool.count() == 1
        assert retries.count() == 1
        assert retries.due(NOW + timedelta(seconds=10)) == ["fresh"]
