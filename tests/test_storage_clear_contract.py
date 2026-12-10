import pytest

from notoryx_propagation.storage import SQLiteSeenStore


def test_clear_removes_all_ids_and_allows_claiming_them_again(tmp_path):
    database = tmp_path / "clear.sqlite3"
    with SQLiteSeenStore(database) as store:
        assert store.claim("first") is True
        assert store.claim("second") is True
        assert store.count() == 2

        store.clear()

        assert store.count() == 0
        assert store.contains("first") is False
        assert store.contains("second") is False
        assert store.claim("first") is True


def test_clear_is_persistent_across_reopen(tmp_path):
    database = tmp_path / "clear-persist.sqlite3"
    with SQLiteSeenStore(database) as store:
        store.claim("message-1")
        store.clear()

    with SQLiteSeenStore(database) as reopened:
        assert reopened.count() == 0
        assert reopened.claim("message-1") is True


def test_count_and_clear_reject_use_after_close(tmp_path):
    store = SQLiteSeenStore(tmp_path / "closed-count.sqlite3")
    store.close()

    with pytest.raises(RuntimeError, match="closed"):
        store.count()
    with pytest.raises(RuntimeError, match="closed"):
        store.clear()
