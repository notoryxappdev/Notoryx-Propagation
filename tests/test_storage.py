import pytest

from notoryx_propagation.storage import SQLiteSeenStore


@pytest.mark.parametrize("message_id", [None, 7, [], {}])
def test_claim_and_contains_reject_non_string_message_ids(tmp_path, message_id):
    with SQLiteSeenStore(tmp_path / "seen.sqlite3") as store:
        with pytest.raises(TypeError, match="message_id must be a string"):
            store.claim(message_id)
        with pytest.raises(TypeError, match="message_id must be a string"):
            store.contains(message_id)


@pytest.mark.parametrize("message_id", ["", "  "])
def test_claim_and_contains_reject_blank_message_ids(tmp_path, message_id):
    with SQLiteSeenStore(tmp_path / "seen.sqlite3") as store:
        with pytest.raises(ValueError, match="non-empty string"):
            store.claim(message_id)
        with pytest.raises(ValueError, match="non-empty string"):
            store.contains(message_id)


def test_contains_reports_claimed_and_unclaimed_ids(tmp_path):
    with SQLiteSeenStore(tmp_path / "seen.sqlite3") as store:
        assert store.contains("not-yet-seen") is False
        assert store.claim("message-1") is True
        assert store.contains("message-1") is True
        assert store.count() == 1


def test_contains_rejects_use_after_close(tmp_path):
    store = SQLiteSeenStore(tmp_path / "seen.sqlite3")
    store.close()
    with pytest.raises(RuntimeError, match="closed"):
        store.contains("message-1")
