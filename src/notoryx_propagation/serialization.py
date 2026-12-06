import base64
import binascii
import json
from datetime import datetime

from .models import PropagationEnvelope


SCHEMA_VERSION = 1


def encode_envelope(envelope: PropagationEnvelope) -> str:
    """Encode an envelope as deterministic, versioned JSON."""
    if not isinstance(envelope, PropagationEnvelope):
        raise TypeError("envelope must be a PropagationEnvelope")
    document = {
        "schema_version": SCHEMA_VERSION,
        "message_id": envelope.message_id,
        "origin": envelope.origin,
        "destination": envelope.destination,
        "payload_b64": base64.b64encode(envelope.payload).decode("ascii"),
        "created_at": envelope.created_at.isoformat(),
        "expires_at": envelope.expires_at.isoformat(),
        "hop_limit": envelope.hop_limit,
        "protocol": envelope.protocol,
    }
    return json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    document: dict[str, object] = {}
    for key, value in pairs:
        if key in document:
            raise ValueError(f"duplicate JSON field: {key}")
        document[key] = value
    return document


def decode_envelope(serialized: str) -> PropagationEnvelope:
    """Decode supported schema versions; malformed input raises ValueError."""
    if not isinstance(serialized, str):
        raise TypeError("serialized envelope must be a string")
    try:
        document = json.loads(serialized, object_pairs_hook=_unique_object)
        if not isinstance(document, dict):
            raise ValueError("envelope document must be a JSON object")
        expected_fields = {
            "schema_version", "message_id", "origin", "destination",
            "payload_b64", "created_at", "expires_at", "hop_limit", "protocol",
        }
        missing = expected_fields - document.keys()
        unknown = document.keys() - expected_fields
        if missing:
            raise ValueError(f"missing envelope fields: {', '.join(sorted(missing))}")
        if unknown:
            raise ValueError(f"unknown envelope fields: {', '.join(sorted(unknown))}")
        version = document.get("schema_version")
        if type(version) is not int or version != SCHEMA_VERSION:
            raise ValueError(f"unsupported envelope schema version: {version!r}")
        payload_text = document["payload_b64"]
        if not isinstance(payload_text, str):
            raise ValueError("payload_b64 must be a string")
        payload = base64.b64decode(payload_text.encode("ascii"), validate=True)
        created_at = datetime.fromisoformat(document["created_at"])
        expires_at = datetime.fromisoformat(document["expires_at"])
        return PropagationEnvelope(
            message_id=document["message_id"],
            origin=document["origin"],
            destination=document.get("destination"),
            payload=payload,
            created_at=created_at,
            expires_at=expires_at,
            hop_limit=document["hop_limit"],
            protocol=document["protocol"],
        )
    except (KeyError, TypeError, UnicodeEncodeError, UnicodeDecodeError,
            binascii.Error, json.JSONDecodeError) as exc:
        raise ValueError(f"invalid serialized envelope: {exc}") from exc
