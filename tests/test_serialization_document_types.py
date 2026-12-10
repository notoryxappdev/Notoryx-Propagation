import json

import pytest

from notoryx_propagation.serialization import decode_envelope


@pytest.mark.parametrize("serialized", ["null", "[]", "42", '"text"'])
def test_decoder_rejects_non_object_json_documents(serialized):
    with pytest.raises(ValueError, match="JSON object"):
        decode_envelope(serialized)


@pytest.mark.parametrize("payload", [None, 7, [], {}])
def test_decoder_rejects_non_string_payload_base64(payload):
    document = {
        "schema_version": 1,
        "message_id": "message-1",
        "origin": "node-a",
        "destination": None,
        "payload_b64": payload,
        "created_at": "2026-01-01T00:00:00+00:00",
        "expires_at": "2026-01-01T00:01:00+00:00",
        "hop_limit": 1,
        "protocol": "opaque",
    }
    with pytest.raises(ValueError, match="payload_b64 must be a string"):
        decode_envelope(json.dumps(document))
