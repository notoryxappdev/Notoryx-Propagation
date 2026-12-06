import pytest

from notoryx_propagation.adapters import (
    AdapterCapabilities,
    AdapterRegistry,
    SendResult,
)
from notoryx_propagation.models import PropagationEnvelope
from datetime import datetime, timedelta, timezone


class FakeAdapter:
    protocol_name = "example"
    capabilities = AdapterCapabilities(120, supports_broadcast=True)

    def send(self, envelope):
        return SendResult(True, "wire-123")


def test_registry_registers_and_resolves_adapter_case_insensitively():
    registry = AdapterRegistry()
    adapter = FakeAdapter()
    registry.register(adapter)
    assert registry.get("EXAMPLE") is adapter
    assert registry.names() == ("example",)


def test_registry_rejects_duplicate_and_unknown_adapters():
    registry = AdapterRegistry()
    registry.register(FakeAdapter())
    with pytest.raises(ValueError, match="already registered"):
        registry.register(FakeAdapter())
    with pytest.raises(LookupError, match="no adapter"):
        registry.get("missing")


def test_adapter_can_send_protocol_neutral_envelope():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    envelope = PropagationEnvelope(
        "m1", "origin", None, b"payload", now, now + timedelta(minutes=1), 2, "example"
    )
    result = FakeAdapter().send(envelope)
    assert result.accepted is True
    assert result.transport_message_id == "wire-123"


def test_capabilities_validate_payload_limit():
    with pytest.raises(ValueError, match="cannot be negative"):
        AdapterCapabilities(-1)
    with pytest.raises(TypeError, match="integer"):
        AdapterCapabilities(True)


def test_send_result_rejects_empty_transport_id():
    with pytest.raises(ValueError, match="cannot be empty"):
        SendResult(True, " ")
