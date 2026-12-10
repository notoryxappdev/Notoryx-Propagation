import pytest

from notoryx_propagation.lifecycle import (
    ForwardingLifecycle,
    ForwardingState,
    StateTransition,
)


def test_transition_accepts_optional_reason_and_preserves_valid_reason():
    lifecycle = ForwardingLifecycle()
    lifecycle.start("message-1")
    lifecycle.transition("message-1", ForwardingState.VALIDATED)
    event = lifecycle.transition(
        "message-1", ForwardingState.QUEUED, "validated by policy"
    )
    assert event.reason == "validated by policy"


@pytest.mark.parametrize("reason", ["", "   "])
def test_transition_rejects_blank_reason_without_mutating_history(reason):
    lifecycle = ForwardingLifecycle()
    lifecycle.start("message-2")
    before = lifecycle.history()
    with pytest.raises(ValueError, match="non-empty string"):
        lifecycle.transition("message-2", ForwardingState.VALIDATED, reason)
    assert lifecycle.state("message-2") is ForwardingState.RECEIVED
    assert lifecycle.history() == before


def test_transition_rejects_non_string_reason_without_mutating_history():
    lifecycle = ForwardingLifecycle()
    lifecycle.start("message-3")
    before = lifecycle.history()
    with pytest.raises(TypeError, match="reason must be a string"):
        lifecycle.transition("message-3", ForwardingState.VALIDATED, 123)
    assert lifecycle.state("message-3") is ForwardingState.RECEIVED
    assert lifecycle.history() == before


@pytest.mark.parametrize("message_id", [None, 7])
def test_state_transition_rejects_non_string_message_ids(message_id):
    with pytest.raises(TypeError, match="message_id must be a string"):
        StateTransition(message_id, ForwardingState.RECEIVED, ForwardingState.RECEIVED)


@pytest.mark.parametrize("message_id", ["", "  "])
def test_state_transition_rejects_blank_message_ids(message_id):
    with pytest.raises(ValueError, match="non-empty string"):
        StateTransition(message_id, ForwardingState.RECEIVED, ForwardingState.RECEIVED)


@pytest.mark.parametrize("state_field", ["previous", "current"])
def test_state_transition_rejects_invalid_state_types(state_field):
    values = {"previous": ForwardingState.RECEIVED, "current": ForwardingState.RECEIVED}
    values[state_field] = "received"
    with pytest.raises(TypeError, match=f"{state_field} must be a ForwardingState"):
        StateTransition("message-4", **values)


def test_state_transition_rejects_invalid_reason_types_and_blank_values():
    with pytest.raises(TypeError, match="reason must be a string or None"):
        StateTransition("message-5", ForwardingState.RECEIVED, ForwardingState.RECEIVED, 42)
    with pytest.raises(ValueError, match="non-empty string"):
        StateTransition("message-5", ForwardingState.RECEIVED, ForwardingState.RECEIVED, "  ")
