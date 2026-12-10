import pytest

from notoryx_propagation.adapters import AdapterCapabilities, AdapterRegistry


class FakeAdapter:
    capabilities = AdapterCapabilities(120, supports_broadcast=True)

    def __init__(self, protocol_name="example"):
        self.protocol_name = protocol_name

    def send(self, envelope):
        raise AssertionError("send is not used in registry normalization tests")


def test_registry_trims_protocol_names_for_storage_and_lookup():
    registry = AdapterRegistry()
    adapter = FakeAdapter("  Example  ")
    registry.register(adapter)

    assert registry.get("example") is adapter
    assert registry.get(" EXAMPLE ") is adapter
    assert registry.names() == ("example",)


def test_registry_rejects_names_that_collide_after_normalization():
    registry = AdapterRegistry()
    registry.register(FakeAdapter())
    with pytest.raises(ValueError, match="already registered"):
        registry.register(FakeAdapter(" EXAMPLE "))
