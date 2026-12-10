import json

import pytest

from notoryx_propagation.serialization import decode_envelope

from test_serialization_strict import encoded


@pytest.mark.parametrize("field", ["created_at", "expires_at"])
@pytest.mark.parametrize("value", ["not-a-timestamp", "", "2026-99-99T00:00:00"])
def test_decoder_rejects_malformed_timestamp_values(field, value):
    document = json.loads(encoded())
    document[field] = value

    with pytest.raises(ValueError):
        decode_envelope(json.dumps(document))
