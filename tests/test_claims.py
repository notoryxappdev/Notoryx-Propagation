import multiprocessing
import sqlite3
import threading
from datetime import datetime, timedelta, timezone

import pytest

from notoryx_propagation import ClaimLostError, DeliveryClaim, SQLiteDeliveryClaims
from notoryx_propagation.claims import CLAIMS_SCHEMA_VERSION

NOW = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)
LEASE = timedelta(seconds=30)


def at(seconds):
    return NOW + timedelta(seconds=seconds)


@pytest.fixture
def database(tmp_path):
    return tmp_path / "claims.sqlite3"


@pytest.fixture
def claims(database):
    with SQLiteDeliveryClaims(database) as opened:
        yield opened


def test_claim_grants_lease(claims):
    claim = claims.claim("m1", "worker-a", NOW, LEASE)
    assert claim == DeliveryClaim("m1", "worker-a", 1, NOW, at(30))
    assert claims.holder("m1", at(29)) == claim
    assert claims.holder("m1", at(30)) is None


def test_second_claim_is_refused_while_lease_runs(claims):
    claims.claim("m1", "worker-a", NOW, LEASE)
    assert claims.claim("m1", "worker-b", at(10), LEASE) is None
    assert claims.claim("m1", "worker-a", at(10), LEASE) is None


def test_expired_lease_can_be_taken_over(claims):
    first = claims.claim("m1", "worker-a", NOW, LEASE)
    second = claims.claim("m1", "worker-b", at(30), LEASE)
    assert second.worker_id == "worker-b"
    assert second.token > first.token
    with pytest.raises(ClaimLostError):
        claims.verify(first, at(31))
    assert claims.release(first) is False
    assert claims.holder("m1", at(31)) == second


def test_tokens_never_repeat_after_release(claims):
    first = claims.claim("m1", "worker-a", NOW, LEASE)
    assert claims.release(first) is True
    again = claims.claim("m1", "worker-a", at(1), LEASE)
    assert again.token > first.token
    assert claims.release(first) is False
    assert claims.holder("m1", at(2)) == again


def test_tokens_survive_reopen(database):
    with SQLiteDeliveryClaims(database) as first:
        old = first.claim("m1", "w", NOW, LEASE)
        first.release(old)
    with SQLiteDeliveryClaims(database) as reopened:
        assert reopened.claim("m1", "w", NOW, LEASE).token == old.token + 1


def test_claim_survives_restart(database):
    with SQLiteDeliveryClaims(database) as first:
        claim = first.claim("m1", "worker-a", NOW, LEASE)
    with SQLiteDeliveryClaims(database) as reopened:
        assert reopened.holder("m1", at(5)) == claim
        assert reopened.claim("m1", "worker-b", at(5), LEASE) is None


def test_renew_extends_held_claim(claims):
    claim = claims.claim("m1", "worker-a", NOW, LEASE)
    renewed = claims.renew(claim, at(20), LEASE)
    assert renewed.lease_expires_at == at(50)
    assert renewed.token == claim.token
    assert renewed.claimed_at == NOW
    assert claims.claim("m1", "worker-b", at(40), LEASE) is None
    assert claims.holder("m1", at(40)) == renewed


def test_renew_after_lease_ran_out_fails(claims):
    claim = claims.claim("m1", "worker-a", NOW, LEASE)
    with pytest.raises(ClaimLostError, match="run out"):
        claims.renew(claim, at(30), LEASE)


def test_renew_after_takeover_fails(claims):
    claim = claims.claim("m1", "worker-a", NOW, LEASE)
    claims.claim("m1", "worker-b", at(31), LEASE)
    with pytest.raises(ClaimLostError, match="no longer held"):
        claims.renew(claim, at(32), LEASE)


def test_release_after_lease_ran_out_still_clears(claims):
    claim = claims.claim("m1", "worker-a", NOW, LEASE)
    assert claims.abandoned(at(60)) == (claim,)
    assert claims.release(claim) is True
    assert claims.abandoned(at(60)) == ()


def test_claim_many_is_one_transaction_in_order(claims):
    claims.claim("b", "worker-a", NOW, LEASE)
    results = claims.claim_many(["a", "b", "c"], "worker-b", at(1), LEASE)
    assert [r.message_id if r else None for r in results] == ["a", None, "c"]
    assert results[0].token < results[2].token
    assert claims.claim_many([], "worker-b", at(1), LEASE) == ()


def test_claim_many_rolls_back_on_error(claims):
    claims._connection.execute(
        """
        CREATE TRIGGER fail_c BEFORE INSERT ON delivery_claims
        WHEN NEW.message_id = 'c'
        BEGIN SELECT RAISE(ABORT, 'simulated crash'); END
        """
    )
    with pytest.raises(sqlite3.IntegrityError):
        claims.claim_many(["a", "b", "c"], "worker-a", NOW, LEASE)
    assert claims.active(NOW) == ()
    claims._connection.execute("DROP TRIGGER fail_c")
    assert claims.claim("a", "worker-a", NOW, LEASE).token == 1


def test_claim_many_rejects_repeats(claims):
    with pytest.raises(ValueError, match="repeat"):
        claims.claim_many(["a", "a"], "w", NOW, LEASE)


def test_active_and_abandoned(claims):
    a = claims.claim("a", "w1", NOW, timedelta(seconds=10))
    b = claims.claim("b", "w2", NOW, timedelta(seconds=60))
    assert claims.active(at(5)) == (a, b)
    assert claims.active(at(10)) == (b,)
    assert claims.abandoned(at(10)) == (a,)
    assert claims.abandoned(at(5)) == ()


def test_claim_expired_helper(claims):
    claim = claims.claim("m1", "w", NOW, LEASE)
    assert claim.expired(at(29)) is False
    assert claim.expired(at(30)) is True


def test_times_compare_across_timezones(claims):
    zone = timezone(timedelta(hours=9))
    claim = claims.claim("m1", "w", NOW.astimezone(zone), LEASE)
    assert claim.lease_expires_at == at(30)
    assert claims.holder("m1", at(29).astimezone(timezone(timedelta(hours=-7)))) == claim


def test_racing_threads_get_one_claim(claims):
    winners = []
    lock = threading.Lock()

    def worker(name):
        result = claims.claim("m1", name, NOW, LEASE)
        with lock:
            winners.append(result)

    threads = [threading.Thread(target=worker, args=(f"w{i}",)) for i in range(10)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sum(1 for w in winners if w is not None) == 1


def _claim_in_process(database, name, queue):
    with SQLiteDeliveryClaims(database) as store:
        won = [m for m in store.claim_many([f"m{i}" for i in range(20)], name, NOW, LEASE) if m]
        queue.put([claim.message_id for claim in won])


def test_racing_processes_never_share_a_message(database):
    SQLiteDeliveryClaims(database).close()
    context = multiprocessing.get_context("spawn")
    queue = context.Queue()
    processes = [
        context.Process(target=_claim_in_process, args=(str(database), f"p{i}", queue))
        for i in range(4)
    ]
    for process in processes:
        process.start()
    won = [queue.get(timeout=30) for _ in processes]
    for process in processes:
        process.join(timeout=30)
        assert process.exitcode == 0
    flat = [message_id for batch in won for message_id in batch]
    assert sorted(flat) == sorted(f"m{i}" for i in range(20))


def test_newer_schema_version_is_refused(database):
    SQLiteDeliveryClaims(database).close()
    connection = sqlite3.connect(database)
    connection.execute(
        "UPDATE claims_meta SET value = ? WHERE key = 'schema_version'",
        (CLAIMS_SCHEMA_VERSION + 1,),
    )
    connection.commit()
    connection.close()
    with pytest.raises(RuntimeError, match="schema version"):
        SQLiteDeliveryClaims(database)


def test_input_validation(claims):
    with pytest.raises(ValueError):
        claims.claim(" ", "w", NOW, LEASE)
    with pytest.raises(TypeError):
        claims.claim("m1", 5, NOW, LEASE)
    with pytest.raises(ValueError, match="timezone-aware"):
        claims.claim("m1", "w", NOW.replace(tzinfo=None), LEASE)
    with pytest.raises(TypeError):
        claims.claim("m1", "w", NOW, 30)
    with pytest.raises(ValueError):
        claims.claim("m1", "w", NOW, timedelta(0))
    for call in (
        lambda: claims.renew("m1", NOW, LEASE),
        lambda: claims.verify("m1", NOW),
        lambda: claims.release("m1"),
    ):
        with pytest.raises(TypeError):
            call()
    assert claims.active(NOW) == ()


def test_closed_store_refuses_use(database):
    store = SQLiteDeliveryClaims(database)
    store.close()
    store.close()
    with pytest.raises(RuntimeError, match="closed"):
        store.claim("m1", "w", NOW, LEASE)
    with pytest.raises(RuntimeError, match="closed"):
        store.active(NOW)
