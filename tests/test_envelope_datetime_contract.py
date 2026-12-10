from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation.models import PropagationEnvelope


def make(**overrides):
    created = datetime(2026, 1, 1, tzinfo=timezone.utc)
    values = {
        "message_id": "time-1",
        "origin": "node-a",
        "destination": None,
        "payload": b"x",
        "created_at": created,
        "expires_at": created + timedelta(minutes=1),
        "hop_limit": 1,
        "protocol": "opaque",
    }
    values.update(overrides)
    return PropagationEnvelope(**values)


def test_envelope_rejects_mixed_naive_and_aware_timestamps():
    with pytest.raises(ValueError, match="compatible timezones"):
        make(created_at=datetime(2026, 1, 1), expires_at=datetime(2026, 1, 1, 0, 1, tzinfo=timezone.utc))


def test_envelope_rejects_expiration_equal_to_or_before_creation():
    created = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for expiry in (created, created - timedelta(seconds=1)):
        with pytest.raises(ValueError, match="later than created_at"):
            make(created_at=created, expires_at=expiry)


def test_expired_requires_datetime_and_matching_timezone_awareness():
    envelope = make()
    with pytest.raises(TypeError, match="now must be a datetime"):
        envelope.expired("2026-01-01")
    with pytest.raises(ValueError, match="compatible timezones"):
        envelope.expired(datetime(2026, 1, 1))
