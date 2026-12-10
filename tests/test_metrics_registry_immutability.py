import pytest

from notoryx_propagation.metrics import PropagationMetrics


def test_admission_outcome_registry_is_immutable():
    assert isinstance(PropagationMetrics._ADMISSION_OUTCOMES, frozenset)
    with pytest.raises(AttributeError):
        PropagationMetrics._ADMISSION_OUTCOMES.add("unexpected")


def test_delivery_outcome_registry_is_immutable():
    assert isinstance(PropagationMetrics._DELIVERY_OUTCOMES, frozenset)
    with pytest.raises(AttributeError):
        PropagationMetrics._DELIVERY_OUTCOMES.add("unexpected")
