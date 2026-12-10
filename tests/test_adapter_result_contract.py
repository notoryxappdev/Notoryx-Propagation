import pytest

from notoryx_propagation.adapters import AdapterCapabilities, AdapterRegistry
from notoryx_propagation.models import PropagationEnvelope
from datetime import datetime, timedelta, timezone


class InvalidResultAdapter:
    protocol_name = "invalid-result"
    capabilities = AdapterCapabilities(100)

    def send(self, envelope):
        return {"accepted": True}


def make_envelope():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return PropagationEnvelope(
        "contract-1", "node-a", "node-b", b"x", now,
        now + timedelta(minutes=1), 2, "invalid-result"
    )


def test_dispatch_rejects_adapter_that_returns_non_send_result():
    registry = AdapterRegistry()
    registry.register(InvalidResultAdapter())

    with pytest.raises(TypeError, match="must return a SendResult"):
        registry.send(make_envelope())


def test_dispatch_revalidates_adapter_capabilities_at_send_time():
    adapter = InvalidResultAdapter()
    registry = AdapterRegistry()
    registry.register(adapter)
    adapter.capabilities = object()

    with pytest.raises(TypeError, match="capabilities must be AdapterCapabilities"):
        registry.send(make_envelope())
