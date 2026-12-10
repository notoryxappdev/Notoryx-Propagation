import sqlite3
import threading

import pytest

from notoryx_propagation import ForwardingState, SQLiteForwardingJournal, StateTransition
from notoryx_propagation.journal import JOURNAL_SCHEMA_VERSION, TERMINAL_STATES
from notoryx_propagation.lifecycle import ForwardingLifecycle

S = ForwardingState


@pytest.fixture
def database(tmp_path):
    return tmp_path / "journal.sqlite3"


@pytest.fixture
def journal(database):
    with SQLiteForwardingJournal(database) as opened:
        yield opened


def walk(journal, message_id, *states):
    for state in states:
        journal.transition(message_id, state)


def test_start_records_received(journal):
    transition = journal.start("m1")
    assert transition == StateTransition("m1", S.RECEIVED, S.RECEIVED)
    assert journal.state("m1") is S.RECEIVED
    assert journal.history("m1") == (transition,)


def test_duplicate_start_is_rejected_without_history(journal):
    journal.start("m1")
    with pytest.raises(ValueError, match="already exists"):
        journal.start("m1")
    assert len(journal.history("m1")) == 1


def test_full_delivery_path(journal):
    journal.start("m1")
    walk(journal, "m1", S.VALIDATED, S.QUEUED, S.FORWARDING, S.RETRY_WAIT,
         S.QUEUED, S.FORWARDING)
    final = journal.transition("m1", S.DELIVERED, reason="acknowledged")
    assert final.reason == "acknowledged"
    assert journal.state("m1") is S.DELIVERED
    assert [t.current for t in journal.history("m1")] == [
        S.RECEIVED, S.VALIDATED, S.QUEUED, S.FORWARDING, S.RETRY_WAIT,
        S.QUEUED, S.FORWARDING, S.DELIVERED,
    ]


def test_invalid_transition_leaves_state_and_history_unchanged(journal):
    journal.start("m1")
    with pytest.raises(ValueError, match="received -> delivered"):
        journal.transition("m1", S.DELIVERED)
    assert journal.state("m1") is S.RECEIVED
    assert len(journal.history()) == 1


@pytest.mark.parametrize("terminal", sorted(TERMINAL_STATES, key=lambda s: s.value))
def test_terminal_states_allow_nothing(journal, terminal):
    paths = {
        S.REJECTED: [S.REJECTED],
        S.EXPIRED: [S.EXPIRED],
        S.FAILED: [S.VALIDATED, S.QUEUED, S.FAILED],
        S.DELIVERED: [S.VALIDATED, S.QUEUED, S.FORWARDING, S.DELIVERED],
    }
    journal.start("m1")
    walk(journal, "m1", *paths[terminal])
    for target in ForwardingState:
        with pytest.raises(ValueError):
            journal.transition("m1", target)


def test_terminal_states_match_lifecycle():
    assert TERMINAL_STATES == {S.DELIVERED, S.EXPIRED, S.REJECTED, S.FAILED}


def test_unknown_message_raises_key_error(journal):
    with pytest.raises(KeyError):
        journal.transition("missing", S.VALIDATED)
    assert journal.state("missing") is None
    assert journal.history("missing") == ()


def test_same_rules_as_in_memory_lifecycle(journal):
    for current in ForwardingState:
        for target in ForwardingState:
            memory = ForwardingLifecycle()
            memory._states["m"] = current
            durable_id = f"{current.value}-{target.value}"
            journal.start(durable_id)
            journal._connection.execute(
                "UPDATE forwarding_messages SET state = ? WHERE message_id = ?",
                (current.value, durable_id),
            )
            try:
                memory.transition("m", target)
                expected = True
            except ValueError:
                expected = False
            try:
                journal.transition(durable_id, target)
                actual = True
            except ValueError:
                actual = False
            assert actual == expected, (current, target)


def test_state_and_history_survive_reopen(database):
    with SQLiteForwardingJournal(database) as first:
        first.start("m1")
        walk(first, "m1", S.VALIDATED, S.QUEUED)
        first.transition("m1", S.FORWARDING, reason="adapter test")
    with SQLiteForwardingJournal(database) as reopened:
        assert reopened.state("m1") is S.FORWARDING
        history = reopened.history("m1")
        assert len(history) == 4
        assert history[-1].reason == "adapter test"
        reopened.transition("m1", S.DELIVERED)
        assert reopened.state("m1") is S.DELIVERED


def test_active_lists_unfinished_messages_in_start_order(database):
    with SQLiteForwardingJournal(database) as journal:
        for name in ("a", "b", "c", "d"):
            journal.start(name)
        walk(journal, "a", S.VALIDATED, S.QUEUED, S.FORWARDING)
        journal.transition("b", S.REJECTED)
        walk(journal, "c", S.VALIDATED, S.QUEUED, S.FORWARDING, S.DELIVERED)
    with SQLiteForwardingJournal(database) as reopened:
        assert reopened.active() == (("a", S.FORWARDING), ("d", S.RECEIVED))
        assert reopened.count() == 4


def test_history_without_filter_keeps_global_order(journal):
    journal.start("a")
    journal.start("b")
    journal.transition("a", S.VALIDATED)
    assert [(t.message_id, t.current) for t in journal.history()] == [
        ("a", S.RECEIVED), ("b", S.RECEIVED), ("a", S.VALIDATED),
    ]


def test_failed_write_rolls_back_state_and_history(journal):
    journal.start("m1")
    journal._connection.execute(
        """
        CREATE TRIGGER fail_update BEFORE UPDATE ON forwarding_messages
        BEGIN SELECT RAISE(ABORT, 'simulated crash'); END
        """
    )
    with pytest.raises(sqlite3.IntegrityError):
        journal.transition("m1", S.VALIDATED)
    assert journal.state("m1") is S.RECEIVED
    assert len(journal.history("m1")) == 1
    journal._connection.execute("DROP TRIGGER fail_update")
    journal.transition("m1", S.VALIDATED)
    assert journal.state("m1") is S.VALIDATED


def test_two_handles_cannot_both_take_one_transition(database):
    with SQLiteForwardingJournal(database) as first, SQLiteForwardingJournal(database) as second:
        first.start("m1")
        walk(first, "m1", S.VALIDATED, S.QUEUED)
        first.transition("m1", S.FORWARDING)
        with pytest.raises(ValueError, match="forwarding -> forwarding"):
            second.transition("m1", S.FORWARDING)
        assert second.state("m1") is S.FORWARDING


def test_concurrent_threads_apply_each_transition_once(journal):
    journal.start("m1")
    walk(journal, "m1", S.VALIDATED, S.QUEUED)
    outcomes = []
    lock = threading.Lock()

    def worker():
        try:
            journal.transition("m1", S.FORWARDING)
            result = True
        except ValueError:
            result = False
        with lock:
            outcomes.append(result)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert outcomes.count(True) == 1
    assert len(journal.history("m1")) == 4


def test_newer_schema_version_is_refused(database):
    with SQLiteForwardingJournal(database):
        pass
    connection = sqlite3.connect(database)
    connection.execute(
        "UPDATE journal_meta SET value = ? WHERE key = 'schema_version'",
        (JOURNAL_SCHEMA_VERSION + 1,),
    )
    connection.commit()
    connection.close()
    with pytest.raises(RuntimeError, match="schema version"):
        SQLiteForwardingJournal(database)


def test_database_rejects_unknown_state_values(journal):
    journal.start("m1")
    with pytest.raises(sqlite3.IntegrityError):
        journal._connection.execute(
            "UPDATE forwarding_messages SET state = 'teleported' WHERE message_id = 'm1'"
        )


@pytest.mark.parametrize("bad", ["", "   "])
def test_blank_message_ids_are_rejected(journal, bad):
    for call in (journal.start, journal.state, journal.history,
                 lambda m: journal.transition(m, S.VALIDATED)):
        with pytest.raises(ValueError, match="non-empty string"):
            call(bad)


@pytest.mark.parametrize("bad", [42, b"m1"])
def test_non_string_message_ids_are_rejected(journal, bad):
    for call in (journal.start, journal.state, journal.history,
                 lambda m: journal.transition(m, S.VALIDATED)):
        with pytest.raises(TypeError, match="message_id must be a string"):
            call(bad)


def test_target_and_reason_are_validated(journal):
    journal.start("m1")
    with pytest.raises(TypeError):
        journal.transition("m1", "validated")
    with pytest.raises(ValueError):
        journal.transition("m1", S.VALIDATED, reason="  ")
    with pytest.raises(TypeError):
        journal.transition("m1", S.VALIDATED, reason=5)
    assert journal.state("m1") is S.RECEIVED


def test_closed_journal_refuses_use(database):
    journal = SQLiteForwardingJournal(database)
    journal.close()
    journal.close()
    for call in (lambda: journal.start("m1"), lambda: journal.state("m1"),
                 journal.history, journal.active, journal.count):
        with pytest.raises(RuntimeError, match="closed"):
            call()
