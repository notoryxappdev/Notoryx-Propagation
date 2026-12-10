from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation import (
    ExpiryMaintenance,
    ForwardingLifecycle,
    ForwardingState,
    MaintenanceReport,
)
from notoryx_propagation.maintenance import EXPIRY_REASON

S = ForwardingState
NOW = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)


class FakeStore:
    """Mirrors the spool / retry queue contract: expiry at now >= expires_at."""

    def __init__(self, **expiries):
        self.expiries = {name: NOW + timedelta(seconds=s) for name, s in expiries.items()}
        self.fail_on_remove = False
        self.add_before_remove = {}

    def expired_ids(self, now):
        return tuple(sorted(m for m, e in self.expiries.items() if e <= now))

    def remove_expired(self, now):
        if self.fail_on_remove:
            raise RuntimeError("simulated crash")
        for name, seconds in self.add_before_remove.items():
            self.expiries[name] = NOW + timedelta(seconds=seconds)
        self.add_before_remove = {}
        gone = self.expired_ids(now)
        for message_id in gone:
            del self.expiries[message_id]
        return gone


def lifecycle_with(**states):
    paths = {
        S.RECEIVED: [],
        S.QUEUED: [S.VALIDATED, S.QUEUED],
        S.FORWARDING: [S.VALIDATED, S.QUEUED, S.FORWARDING],
        S.RETRY_WAIT: [S.VALIDATED, S.QUEUED, S.FORWARDING, S.RETRY_WAIT],
        S.DELIVERED: [S.VALIDATED, S.QUEUED, S.FORWARDING, S.DELIVERED],
        S.REJECTED: [S.REJECTED],
    }
    lifecycle = ForwardingLifecycle()
    for message_id, state in states.items():
        lifecycle.start(message_id)
        for step in paths[state]:
            lifecycle.transition(message_id, step)
    return lifecycle


def test_expires_active_messages_and_removes_from_every_store():
    spool = FakeStore(a=10, b=10, keep=999)
    retries = FakeStore(b=5, c=20)
    lifecycle = lifecycle_with(a=S.QUEUED, b=S.RETRY_WAIT, c=S.FORWARDING, keep=S.QUEUED)
    report = ExpiryMaintenance({"spool": spool, "retries": retries}, lifecycle).run(
        NOW + timedelta(seconds=20)
    )
    assert report.expired == ("a", "b", "c")
    assert report.marked_expired == ("a", "b", "c")
    assert report.removed == {"spool": ("a", "b"), "retries": ("b", "c")}
    assert report.removed_count == 4
    for message_id in ("a", "b", "c"):
        assert lifecycle.state(message_id) is S.EXPIRED
        assert lifecycle.history(message_id)[-1].reason == EXPIRY_REASON
    assert lifecycle.state("keep") is S.QUEUED
    assert set(spool.expiries) == {"keep"}
    assert retries.expiries == {}


def test_final_and_untracked_messages_are_left_alone():
    spool = FakeStore(done=1, refused=1, stranger=1)
    lifecycle = lifecycle_with(done=S.DELIVERED, refused=S.REJECTED)
    report = ExpiryMaintenance({"spool": spool}, lifecycle).run(NOW + timedelta(seconds=1))
    assert report.marked_expired == ()
    assert report.already_final == ("done", "refused")
    assert report.untracked == ("stranger",)
    assert lifecycle.state("done") is S.DELIVERED
    assert spool.expiries == {}


def test_expiry_boundary_is_inclusive():
    spool = FakeStore(edge=10)
    lifecycle = lifecycle_with(edge=S.QUEUED)
    maintenance = ExpiryMaintenance({"spool": spool}, lifecycle)
    assert maintenance.run(NOW + timedelta(seconds=9)).expired == ()
    assert maintenance.run(NOW + timedelta(seconds=10)).marked_expired == ("edge",)


def test_crash_before_removal_is_finished_by_next_pass():
    spool = FakeStore(a=1)
    lifecycle = lifecycle_with(a=S.FORWARDING)
    maintenance = ExpiryMaintenance({"spool": spool}, lifecycle)
    spool.fail_on_remove = True
    with pytest.raises(RuntimeError, match="simulated crash"):
        maintenance.run(NOW + timedelta(seconds=5))
    assert lifecycle.state("a") is S.EXPIRED
    assert "a" in spool.expiries
    spool.fail_on_remove = False
    report = maintenance.run(NOW + timedelta(seconds=5))
    assert report.removed == {"spool": ("a",)}
    assert report.already_final == ("a",)
    assert report.marked_expired == ()


def test_second_pass_with_same_time_changes_nothing():
    spool = FakeStore(a=1)
    lifecycle = lifecycle_with(a=S.QUEUED)
    maintenance = ExpiryMaintenance({"spool": spool}, lifecycle)
    maintenance.run(NOW + timedelta(seconds=5))
    history = lifecycle.history("a")
    again = maintenance.run(NOW + timedelta(seconds=5))
    assert again.expired == ()
    assert lifecycle.history("a") == history


def test_message_expired_between_listing_and_removal_is_still_marked():
    spool = FakeStore(a=1)
    spool.add_before_remove = {"late": 2}
    lifecycle = lifecycle_with(a=S.QUEUED, late=S.RECEIVED)
    report = ExpiryMaintenance({"spool": spool}, lifecycle).run(NOW + timedelta(seconds=5))
    assert report.expired == ("a", "late")
    assert report.marked_expired == ("a", "late")
    assert lifecycle.state("late") is S.EXPIRED


def test_message_finished_by_another_worker_is_reported_final():
    class RacingLifecycle(ForwardingLifecycle):
        def transition(self, message_id, target, reason=None):
            if target is S.EXPIRED and message_id == "a":
                super().transition("a", S.DELIVERED)
            return super().transition(message_id, target, reason)

    lifecycle = RacingLifecycle()
    lifecycle.start("a")
    for step in (S.VALIDATED, S.QUEUED, S.FORWARDING):
        lifecycle.transition("a", step)
    report = ExpiryMaintenance({"spool": FakeStore(a=1)}, lifecycle).run(
        NOW + timedelta(seconds=5)
    )
    assert report.already_final == ("a",)
    assert lifecycle.state("a") is S.DELIVERED


def test_unexpected_lifecycle_errors_propagate():
    class BrokenLifecycle(ForwardingLifecycle):
        def transition(self, message_id, target, reason=None):
            raise ValueError("disk on fire")

    lifecycle = BrokenLifecycle()
    lifecycle.start("a")
    spool = FakeStore(a=1)
    with pytest.raises(ValueError, match="disk on fire"):
        ExpiryMaintenance({"spool": spool}, lifecycle).run(NOW + timedelta(seconds=5))
    assert "a" in spool.expiries


def test_works_without_a_lifecycle():
    spool = FakeStore(a=1, b=99)
    report = ExpiryMaintenance({"spool": spool}).run(NOW + timedelta(seconds=5))
    assert report.expired == ("a",)
    assert report.marked_expired == ()
    assert report.untracked == ()
    assert isinstance(report, MaintenanceReport)


def test_custom_reason():
    lifecycle = lifecycle_with(a=S.QUEUED)
    ExpiryMaintenance({"spool": FakeStore(a=1)}, lifecycle, reason="ttl sweep").run(
        NOW + timedelta(seconds=5)
    )
    assert lifecycle.history("a")[-1].reason == "ttl sweep"


def test_constructor_validation():
    with pytest.raises(TypeError):
        ExpiryMaintenance([FakeStore()])
    with pytest.raises(TypeError, match="expired_ids"):
        ExpiryMaintenance({"spool": object()})
    with pytest.raises(ValueError):
        ExpiryMaintenance({" ": FakeStore()})
    with pytest.raises(TypeError):
        ExpiryMaintenance({"spool": FakeStore()}, lifecycle=object())
    with pytest.raises(ValueError):
        ExpiryMaintenance({})
    with pytest.raises(ValueError):
        ExpiryMaintenance({"spool": FakeStore()}, reason=" ")


def test_now_must_be_datetime():
    with pytest.raises(TypeError):
        ExpiryMaintenance({"spool": FakeStore()}).run("noon")
