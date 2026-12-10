from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from notoryx_propagation.adapters import AdapterCapabilities, AdapterRegistry, SendResult


class ConcurrentAdapter:
    protocol_name = "concurrent"
    capabilities = AdapterCapabilities(100)

    def send(self, envelope):
        return SendResult(True)


def test_concurrent_registration_allows_only_one_protocol_owner():
    registry = AdapterRegistry()
    barrier = Barrier(16)

    def register_one(_):
        barrier.wait()
        try:
            registry.register(ConcurrentAdapter())
            return "registered"
        except ValueError:
            return "duplicate"

    with ThreadPoolExecutor(max_workers=16) as pool:
        outcomes = list(pool.map(register_one, range(16)))

    assert outcomes.count("registered") == 1
    assert outcomes.count("duplicate") == 15
    assert registry.names() == ("concurrent",)
    assert registry.get(" CONCURRENT ") is not None
