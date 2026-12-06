import json
from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation.models import PropagationEnvelope
from notoryx_propagation.serialization import (
    SCHEMA_VERSION,
    decode_envelope,
    encode_envelope,
)


def make(payload=b"binary\x00payload"):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return PropagationEnvelope(
        "msg-1", "node-a", "node-b", payload, now,
        now + timedelta(minutes=3), 4, "opaque-protocol"
    )


def test_envelope_round_trip_preserves_all_fields():
    original = make()
    decoded = decode_envelope(encode_envelope(original))
    assert decoded == original


def test_serialization_is_deterministic_and_versioned():
    encoded = encode_envelope(make())
    assert encoded == encode_envelope(make())
    assert json.loads(encoded)["schema_version"] == SCHEMA_VERSION


def test_decoder_rejects_unsupported_schema_version():
    document = json.loads(encode_envelope(make()))
    document["schema_version"] = 999
    with pytest.raises(ValueError, match="unsupported"):
        decode_envelope(json.dumps(document))


def test_decoder_rejects_invalid_base64():
    document = json.loads(encode_envelope(make()))
    document["payload_b64"] = "not base64!"
    with pytest.raises(ValueError, match="invalid serialized envelope"):
        decode_envelope(json.dumps(document))


def test_decoder_rejects_invalid_envelope_metadata():
    document = json.loads(encode_envelope(make()))
    document["hop_limit"] = -1
    with pytest.raises(ValueError, match="hop_limit"):
        decode_envelope(json.dumps(document))


def test_decoder_requires_json_object():
    with pytest.raises(ValueError, match="JSON object"):
        decode_envelope("[]")
