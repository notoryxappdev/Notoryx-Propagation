from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation.models import PropagationEnvelope


def make(**overrides):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    values = {
        "message_id": "message-1",
        "origin": "node-a",
        "destination": "node-b",
        "payload": b"payload",
        "created_at": now,
        "expires_at": now + timedelta(minutes=1),
        "hop_limit": 2,
        "protocol": "opaque",
    }
    values.update(overrides)
    return PropagationEnvelope(**values)


@pytest.mark.parametrize("field", ["message_id", "origin", "protocol"])
@pytest.mark.parametrize("value", [None, 42, b"node"])
def test_required_text_fields_reject_non_string_values(field, value):
    with pytest.raises(TypeError, match=f"{field} must be a string"):
        make(**{field: value})


@pytest.mark.parametrize("field", ["message_id", "origin", "protocol"])
def test_required_text_fields_reject_blank_strings(field):
    with pytest.raises(ValueError, match=f"{field} must be a non-empty string"):
        make(**{field: "  "})


@pytest.mark.parametrize("value", [42, b"node", False])
def test_destination_rejects_non_string_values(value):
    with pytest.raises(TypeError, match="destination must be a string or None"):
        make(destination=value)


def test_destination_allows_none_and_non_blank_strings():
    assert make(destination=None).destination is None
    assert make(destination="node-c").destination == "node-c"
