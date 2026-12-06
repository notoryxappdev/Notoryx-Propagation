import pytest

from notoryx_propagation.lifecycle import (
    ForwardingLifecycle,
    ForwardingState,
)


def test_happy_path_and_retry_transition_history():
    lifecycle = ForwardingLifecycle()
    lifecycle.start("msg-1")
    lifecycle.transition("msg-1", ForwardingState.VALIDATED)
    lifecycle.transition("msg-1", ForwardingState.QUEUED)
    lifecycle.transition("msg-1", ForwardingState.FORWARDING)
    lifecycle.transition("msg-1", ForwardingState.RETRY_WAIT, "temporary link failure")
    lifecycle.transition("msg-1", ForwardingState.QUEUED)
    lifecycle.transition("msg-1", ForwardingState.FORWARDING)
    lifecycle.transition("msg-1", ForwardingState.DELIVERED)

    assert lifecycle.state("msg-1") is ForwardingState.DELIVERED
    assert len(lifecycle.history("msg-1")) == 8


def test_terminal_states_cannot_transition():
    lifecycle = ForwardingLifecycle()
    lifecycle.start("msg-2")
    lifecycle.transition("msg-2", ForwardingState.REJECTED)
    with pytest.raises(ValueError, match="invalid forwarding transition"):
        lifecycle.transition("msg-2", ForwardingState.QUEUED)


def test_invalid_transition_is_rejected_without_mutating_state():
    lifecycle = ForwardingLifecycle()
    lifecycle.start("msg-3")
    with pytest.raises(ValueError, match="invalid forwarding transition"):
        lifecycle.transition("msg-3", ForwardingState.DELIVERED)
    assert lifecycle.state("msg-3") is ForwardingState.RECEIVED


def test_unknown_and_duplicate_messages_are_rejected():
    lifecycle = ForwardingLifecycle()
    with pytest.raises(KeyError, match="unknown message"):
        lifecycle.transition("missing", ForwardingState.QUEUED)
    lifecycle.start("known")
    with pytest.raises(ValueError, match="already exists"):
        lifecycle.start("known")


def test_history_can_be_filtered_by_message():
    lifecycle = ForwardingLifecycle()
    lifecycle.start("a")
    lifecycle.start("b")
    assert [event.message_id for event in lifecycle.history("a")] == ["a"]
    assert len(lifecycle.history()) == 2
