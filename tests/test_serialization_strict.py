import json
from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation.models import PropagationEnvelope
from notoryx_propagation.serialization import decode_envelope, encode_envelope


def encoded():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return encode_envelope(
        PropagationEnvelope(
            "strict-1", "node-a", "node-b", b"x", now,
            now + timedelta(minutes=1), 2, "opaque"
        )
    )


def test_decoder_rejects_duplicate_json_fields():
    valid = encoded()
    duplicate = valid[:-1] + ',"hop_limit":99}'
    with pytest.raises(ValueError, match="duplicate JSON field"):
        decode_envelope(duplicate)


def test_decoder_rejects_unknown_fields_in_current_schema():
    document = json.loads(encoded())
    document["unexpected"] = "silently ignored before"
    with pytest.raises(ValueError, match="unknown envelope fields"):
        decode_envelope(json.dumps(document))


def test_decoder_rejects_missing_fields():
    document = json.loads(encoded())
    del document["origin"]
    with pytest.raises(ValueError, match="missing envelope fields"):
        decode_envelope(json.dumps(document))


@pytest.mark.parametrize("version", [True, 1.0, "1"])
def test_decoder_requires_integer_schema_version(version):
    document = json.loads(encoded())
    document["schema_version"] = version
    with pytest.raises(ValueError, match="unsupported envelope schema version"):
        decode_envelope(json.dumps(document))
