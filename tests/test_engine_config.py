import pytest

from notoryx_propagation.engine import PropagationEngine
from notoryx_propagation.metrics import PropagationMetrics
from notoryx_propagation.storage import SQLiteSeenStore


def test_engine_rejects_non_set_seen_collection():
    with pytest.raises(TypeError, match="seen must be a set"):
        PropagationEngine(seen=[])


@pytest.mark.parametrize("seen", [{1}, {None}, {b"message"}])
def test_engine_rejects_non_string_initial_seen_ids(seen):
    with pytest.raises(TypeError, match="only string message IDs"):
        PropagationEngine(seen=seen)


@pytest.mark.parametrize("seen", [{"", "valid"}, {"   "}])
def test_engine_rejects_blank_initial_seen_ids(seen):
    with pytest.raises(ValueError, match="non-empty string"):
        PropagationEngine(seen=seen)


def test_engine_accepts_valid_preloaded_seen_ids():
    engine = PropagationEngine(seen={"already-seen"})
    assert engine.seen == {"already-seen"}


def test_engine_rejects_wrong_seen_store_dependency():
    with pytest.raises(TypeError, match="SQLiteSeenStore"):
        PropagationEngine(seen_store=object())


def test_engine_rejects_wrong_metrics_dependency():
    with pytest.raises(TypeError, match="PropagationMetrics"):
        PropagationEngine(metrics=object())


def test_engine_accepts_real_storage_and_metrics_dependencies(tmp_path):
    with SQLiteSeenStore(tmp_path / "seen.sqlite3") as store:
        metrics = PropagationMetrics()
        engine = PropagationEngine(seen_store=store, metrics=metrics)
        assert engine.seen_store is store
        assert engine.metrics is metrics
