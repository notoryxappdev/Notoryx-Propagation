import json
from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation.models import PropagationEnvelope
from notoryx_propagation.serialization import decode_envelope, encode_envelope


def make():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return PropagationEnvelope(
        "message-1", "node-a", "node-b", b"a", now,
        now + timedelta(minutes=1), 2, "opaque"
    )


def test_decoder_rejects_noncanonical_base64_padding():
    document = json.loads(encode_envelope(make()))
    document["payload_b64"] = "YR=="
    with pytest.raises(ValueError, match="canonical Base64"):
        decode_envelope(json.dumps(document))


@pytest.mark.parametrize("field", ["created_at", "expires_at"])
@pytest.mark.parametrize("value", [None, 123, []])
def test_decoder_requires_timestamp_strings(field, value):
    document = json.loads(encode_envelope(make()))
    document[field] = value
    with pytest.raises(ValueError, match="must be strings"):
        decode_envelope(json.dumps(document))
