from notoryx_propagation.storage import SQLiteSeenStore


def test_claimed_message_id_survives_store_reopen(tmp_path):
    database = tmp_path / "persistent-seen.sqlite3"
    with SQLiteSeenStore(database) as store:
        assert store.claim("persisted-message") is True
        assert store.count() == 1

    with SQLiteSeenStore(database) as reopened:
        assert reopened.contains("persisted-message") is True
        assert reopened.claim("persisted-message") is False
        assert reopened.count() == 1
