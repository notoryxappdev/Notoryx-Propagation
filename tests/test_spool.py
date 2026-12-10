import threading
from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation import PropagationEnvelope, SQLiteMessageSpool

NOW = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)


def envelope(message_id="m1", ttl=timedelta(minutes=5), payload=b"\x00hello", **kw):
    fields = dict(
        message_id=message_id,
        origin="node-a",
        destination="node-b",
        payload=payload,
        created_at=NOW,
        expires_at=NOW + ttl,
        hop_limit=3,
        protocol="test",
    )
    fields.update(kw)
    return PropagationEnvelope(**fields)


@pytest.fixture
def spool(tmp_path):
    with SQLiteMessageSpool(tmp_path / "spool.sqlite3") as opened:
        yield opened


def test_put_and_get_round_trip(spool):
    original = envelope(destination=None)
    assert spool.put(original) is True
    assert spool.get("m1") == original
    assert spool.contains("m1") is True
    assert spool.count() == 1


def test_duplicate_put_is_rejected_and_keeps_first_copy(spool):
    assert spool.put(envelope(payload=b"first")) is True
    assert spool.put(envelope(payload=b"second")) is False
    assert spool.get("m1").payload == b"first"
    assert spool.count() == 1


def test_get_unknown_returns_none(spool):
    assert spool.get("missing") is None
    assert spool.contains("missing") is False


def test_envelopes_survive_reopen(tmp_path):
    database = tmp_path / "spool.sqlite3"
    with SQLiteMessageSpool(database) as first:
        first.put(envelope("a"))
        first.put(envelope("b"))
    with SQLiteMessageSpool(database) as reopened:
        assert reopened.count() == 2
        assert [e.message_id for e in reopened.pending(NOW)] == ["a", "b"]
        assert reopened.put(envelope("a")) is False


def test_pending_keeps_spool_order_and_skips_expired(spool):
    spool.put(envelope("late", ttl=timedelta(hours=1)))
    spool.put(envelope("soon", ttl=timedelta(seconds=30)))
    spool.put(envelope("third", ttl=timedelta(hours=2)))
    assert [e.message_id for e in spool.pending(NOW)] == ["late", "soon", "third"]
    later = NOW + timedelta(seconds=30)
    assert [e.message_id for e in spool.pending(later)] == ["late", "third"]


def test_pending_limit(spool):
    for name in ("a", "b", "c"):
        spool.put(envelope(name))
    assert [e.message_id for e in spool.pending(NOW, limit=2)] == ["a", "b"]


@pytest.mark.parametrize("limit", [0, -1])
def test_pending_rejects_non_positive_limit(spool, limit):
    with pytest.raises(ValueError):
        spool.pending(NOW, limit=limit)


@pytest.mark.parametrize("limit", [True, 1.5, "2"])
def test_pending_rejects_non_integer_limit(spool, limit):
    with pytest.raises(TypeError):
        spool.pending(NOW, limit=limit)


def test_acknowledge_removes_once(spool):
    spool.put(envelope())
    assert spool.acknowledge("m1") is True
    assert spool.acknowledge("m1") is False
    assert spool.count() == 0


def test_acknowledged_message_can_be_spooled_again(spool):
    spool.put(envelope())
    spool.acknowledge("m1")
    assert spool.put(envelope()) is True


def test_remove_expired_returns_ids_in_spool_order(spool):
    spool.put(envelope("b", ttl=timedelta(seconds=10)))
    spool.put(envelope("keep", ttl=timedelta(hours=1)))
    spool.put(envelope("a", ttl=timedelta(seconds=20)))
    removed = spool.remove_expired(NOW + timedelta(seconds=20))
    assert removed == ("b", "a")
    assert spool.count() == 1
    assert spool.contains("keep") is True
    assert spool.remove_expired(NOW + timedelta(seconds=20)) == ()


def test_expiry_boundary_is_inclusive(spool):
    spool.put(envelope(ttl=timedelta(seconds=5)))
    boundary = NOW + timedelta(seconds=5)
    assert spool.pending(boundary) == ()
    assert spool.remove_expired(boundary) == ("m1",)


def test_expiry_compares_across_timezones(spool):
    other_zone = timezone(timedelta(hours=-5))
    spool.put(envelope(ttl=timedelta(minutes=10)))
    local_now = (NOW + timedelta(minutes=9)).astimezone(other_zone)
    assert [e.message_id for e in spool.pending(local_now)] == ["m1"]
    assert spool.remove_expired(local_now) == ()


def test_naive_envelope_is_rejected(spool):
    naive = envelope(
        created_at=NOW.replace(tzinfo=None),
        expires_at=(NOW + timedelta(minutes=5)).replace(tzinfo=None),
    )
    with pytest.raises(ValueError, match="timezone-aware"):
        spool.put(naive)
    assert spool.count() == 0


def test_naive_now_is_rejected(spool):
    with pytest.raises(ValueError, match="timezone-aware"):
        spool.pending(NOW.replace(tzinfo=None))
    with pytest.raises(ValueError, match="timezone-aware"):
        spool.remove_expired(NOW.replace(tzinfo=None))


def test_non_datetime_now_is_rejected(spool):
    with pytest.raises(TypeError):
        spool.pending("2026-12-09T12:00:00+00:00")


def test_put_rejects_non_envelope(spool):
    with pytest.raises(TypeError):
        spool.put({"message_id": "m1"})


@pytest.mark.parametrize("bad", ["", "   "])
def test_blank_message_ids_are_rejected(spool, bad):
    for method in (spool.get, spool.contains, spool.acknowledge):
        with pytest.raises(ValueError):
            method(bad)


def test_non_string_message_ids_are_rejected(spool):
    for method in (spool.get, spool.contains, spool.acknowledge):
        with pytest.raises(TypeError):
            method(7)


def test_closed_spool_refuses_use(tmp_path):
    spool = SQLiteMessageSpool(tmp_path / "spool.sqlite3")
    spool.close()
    spool.close()
    with pytest.raises(RuntimeError):
        spool.put(envelope())
    with pytest.raises(RuntimeError):
        spool.count()
    with pytest.raises(RuntimeError):
        with spool:
            pass


def test_corrupt_stored_envelope_raises_value_error(spool):
    spool.put(envelope())
    spool._connection.execute("UPDATE spooled_messages SET envelope_json = '{}'")
    spool._connection.commit()
    with pytest.raises(ValueError):
        spool.get("m1")


def test_concurrent_puts_store_each_message_once(spool):
    results = []
    lock = threading.Lock()

    def worker():
        for index in range(20):
            accepted = spool.put(envelope(f"m{index}"))
            with lock:
                results.append(accepted)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert results.count(True) == 20
    assert spool.count() == 20


def test_two_handles_share_one_database(tmp_path):
    database = tmp_path / "spool.sqlite3"
    with SQLiteMessageSpool(database) as first, SQLiteMessageSpool(database) as second:
        assert first.put(envelope()) is True
        assert second.put(envelope()) is False
        assert second.acknowledge("m1") is True
        assert first.contains("m1") is False


def test_expired_ids_lists_without_removing(spool):
    spool.put(envelope("b", ttl=timedelta(seconds=10)))
    spool.put(envelope("keep", ttl=timedelta(hours=1)))
    spool.put(envelope("a", ttl=timedelta(seconds=20)))
    cutoff = NOW + timedelta(seconds=20)
    assert spool.expired_ids(cutoff) == ("b", "a")
    assert spool.count() == 3
    assert spool.remove_expired(cutoff) == ("b", "a")
    assert spool.expired_ids(cutoff) == ()


def test_expired_ids_rejects_naive_now(spool):
    with pytest.raises(ValueError, match="timezone-aware"):
        spool.expired_ids(NOW.replace(tzinfo=None))
