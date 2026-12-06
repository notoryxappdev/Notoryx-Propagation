import pytest

from notoryx_propagation.lifecycle import ForwardingLifecycle, ForwardingState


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
