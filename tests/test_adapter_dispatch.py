from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation.adapters import (
    AdapterCapabilities,
    AdapterRegistry,
    SendResult,
)
from notoryx_propagation.models import PropagationEnvelope


class RecordingAdapter:
    protocol_name = "radio-x"

    def __init__(self, capabilities):
        self.capabilities = capabilities
        self.sent = []

    def send(self, envelope):
        self.sent.append(envelope)
        return SendResult(True, "transport-1")


def envelope(payload=b"hello", destination="node-b", protocol="radio-x"):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return PropagationEnvelope(
        "dispatch-1", "node-a", destination, payload, now,
        now + timedelta(minutes=1), 3, protocol
    )


def test_dispatch_uses_registered_adapter():
    registry = AdapterRegistry()
    adapter = RecordingAdapter(AdapterCapabilities(10))
    registry.register(adapter)

    result = registry.send(envelope())

    assert result.accepted
    assert adapter.sent == [envelope()]


def test_dispatch_rejects_payload_over_adapter_limit_without_sending():
    registry = AdapterRegistry()
    adapter = RecordingAdapter(AdapterCapabilities(4))
    registry.register(adapter)

    result = registry.send(envelope(payload=b"12345"))

    assert not result.accepted
    assert "payload-too-large" in result.reason
    assert adapter.sent == []


def test_dispatch_rejects_unsupported_broadcast_without_sending():
    registry = AdapterRegistry()
    adapter = RecordingAdapter(AdapterCapabilities(10))
    registry.register(adapter)

    result = registry.send(envelope(destination=None))

    assert not result.accepted
    assert result.reason == "broadcast-not-supported"
    assert adapter.sent == []


def test_dispatch_requires_registered_protocol():
    registry = AdapterRegistry()
    with pytest.raises(LookupError, match="no adapter"):
        registry.send(envelope(protocol="missing"))


def test_dispatch_requires_envelope():
    registry = AdapterRegistry()
    with pytest.raises(TypeError, match="PropagationEnvelope"):
        registry.send(object())
