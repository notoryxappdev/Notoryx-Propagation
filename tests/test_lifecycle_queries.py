import pytest

from notoryx_propagation.lifecycle import ForwardingLifecycle


@pytest.mark.parametrize("message_id", ["", "   "])
def test_state_rejects_blank_message_ids(message_id):
    lifecycle = ForwardingLifecycle()
    with pytest.raises(ValueError, match="non-empty string"):
        lifecycle.state(message_id)


@pytest.mark.parametrize("message_id", [None, 42, b"message"])
def test_state_rejects_non_string_message_ids(message_id):
    lifecycle = ForwardingLifecycle()
    with pytest.raises(TypeError, match="message_id must be a string"):
        lifecycle.state(message_id)


@pytest.mark.parametrize("message_id", ["", "   "])
def test_filtered_history_rejects_blank_message_ids(message_id):
    lifecycle = ForwardingLifecycle()
    with pytest.raises(ValueError, match="non-empty string"):
        lifecycle.history(message_id)


@pytest.mark.parametrize("message_id", [42, b"message"])
def test_filtered_history_rejects_non_string_message_ids(message_id):
    lifecycle = ForwardingLifecycle()
    with pytest.raises(TypeError, match="message_id must be a string"):
        lifecycle.history(message_id)


def test_unfiltered_history_remains_available():
    lifecycle = ForwardingLifecycle()
    lifecycle.start("message-1")
    assert len(lifecycle.history()) == 1
