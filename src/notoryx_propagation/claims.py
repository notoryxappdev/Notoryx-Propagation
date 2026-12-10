import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import RLock
from typing import Iterable


CLAIMS_SCHEMA_VERSION = 1

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class ClaimLostError(RuntimeError):
    """The claim was released, replaced by a newer claim, or its lease ran out."""


def _utc_microseconds(value: datetime, name: str) -> int:
    if not isinstance(value, datetime):
        raise TypeError(f"{name} must be a datetime value")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    delta = value - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _from_microseconds(value: int) -> datetime:
    return _EPOCH + timedelta(microseconds=value)


def _lease_microseconds(lease: timedelta) -> int:
    if not isinstance(lease, timedelta):
        raise TypeError("lease must be a timedelta")
    if lease <= timedelta(0):
        raise ValueError("lease must be positive")
    return (lease.days * 86_400 + lease.seconds) * 1_000_000 + lease.microseconds


def _validate_text(value: str, name: str) -> None:
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a string")
    if not value.strip():
        raise ValueError(f"{name} must be a non-empty string")


@dataclass(frozen=True)
class DeliveryClaim:
    """One worker's time-limited right to attempt delivery of one message.

    `token` comes from a counter that only increases, across all messages, so a
    stale holder's token never matches a newer claim. Transports can pass it
    along as a fencing token. Times are UTC.
    """

    message_id: str
    worker_id: str
    token: int
    claimed_at: datetime
    lease_expires_at: datetime

    def expired(self, now: datetime) -> bool:
        return _utc_microseconds(now, "now") >= _utc_microseconds(
            self.lease_expires_at, "lease_expires_at"
        )


class SQLiteDeliveryClaims:
    """Transactional delivery claims with expiring leases, backed by SQLite.

    At most one unexpired claim exists per message. A worker that stops
    without releasing its claim blocks the message only until the lease runs
    out; after that any worker can claim it again. Every change runs in one
    BEGIN IMMEDIATE transaction, so threads and processes sharing the file
    cannot both win the same message.

    A lease counts as expired once `now >= lease_expires_at`.
    """

    def __init__(self, database: str | Path) -> None:
        self.database = str(database)
        self._lock = RLock()
        self._connection = sqlite3.connect(
            self.database, timeout=5.0, check_same_thread=False, isolation_level=None
        )
        self._closed = False
        try:
            self._connection.execute("PRAGMA busy_timeout = 5000")
            self._initialize_schema()
        except BaseException:
            self._connection.close()
            self._closed = True
            raise

    def _initialize_schema(self) -> None:
        connection = self._connection
        connection.execute("BEGIN IMMEDIATE")
        try:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS claims_meta (
                    key TEXT PRIMARY KEY,
                    value INTEGER NOT NULL
                )
                """
            )
            row = connection.execute(
                "SELECT value FROM claims_meta WHERE key = 'schema_version'"
            ).fetchone()
            if row is None:
                connection.execute(
                    "INSERT INTO claims_meta (key, value) VALUES ('schema_version', ?)",
                    (CLAIMS_SCHEMA_VERSION,),
                )
                connection.execute(
                    "INSERT INTO claims_meta (key, value) VALUES ('last_token', 0)"
                )
            elif row[0] != CLAIMS_SCHEMA_VERSION:
                raise RuntimeError(f"unsupported delivery claims schema version: {row[0]!r}")
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS delivery_claims (
                    message_id TEXT PRIMARY KEY,
                    worker_id TEXT NOT NULL,
                    token INTEGER NOT NULL UNIQUE,
                    claimed_at_us INTEGER NOT NULL,
                    lease_expires_at_us INTEGER NOT NULL,
                    CHECK (lease_expires_at_us > claimed_at_us)
                )
                """
            )
            connection.execute(
                """
                CREATE INDEX IF NOT EXISTS delivery_claims_lease
                ON delivery_claims (lease_expires_at_us)
                """
            )
            connection.execute("COMMIT")
        except BaseException:
            connection.execute("ROLLBACK")
            raise

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("delivery claims store is closed")

    def _next_token(self) -> int:
        row = self._connection.execute(
            """
            UPDATE claims_meta SET value = value + 1 WHERE key = 'last_token'
            RETURNING value
            """
        ).fetchone()
        return int(row[0])

    @staticmethod
    def _row_to_claim(row) -> DeliveryClaim:
        message_id, worker_id, token, claimed_at_us, lease_us = row
        return DeliveryClaim(
            message_id,
            worker_id,
            token,
            _from_microseconds(claimed_at_us),
            _from_microseconds(lease_us),
        )

    def _try_claim(
        self, message_id: str, worker_id: str, now_us: int, lease_us: int
    ) -> DeliveryClaim | None:
        row = self._connection.execute(
            "SELECT lease_expires_at_us FROM delivery_claims WHERE message_id = ?",
            (message_id,),
        ).fetchone()
        if row is not None and row[0] > now_us:
            return None
        token = self._next_token()
        self._connection.execute(
            """
            INSERT INTO delivery_claims
                (message_id, worker_id, token, claimed_at_us, lease_expires_at_us)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (message_id) DO UPDATE SET
                worker_id = excluded.worker_id,
                token = excluded.token,
                claimed_at_us = excluded.claimed_at_us,
                lease_expires_at_us = excluded.lease_expires_at_us
            """,
            (message_id, worker_id, token, now_us, now_us + lease_us),
        )
        return DeliveryClaim(
            message_id,
            worker_id,
            token,
            _from_microseconds(now_us),
            _from_microseconds(now_us + lease_us),
        )

    def claim(
        self, message_id: str, worker_id: str, now: datetime, lease: timedelta
    ) -> DeliveryClaim | None:
        """Claim a message; return None while another unexpired claim holds it.

        A worker that already holds the message gets None too: use renew().
        """
        return self.claim_many((message_id,), worker_id, now, lease)[0]

    def claim_many(
        self,
        message_ids: Iterable[str],
        worker_id: str,
        now: datetime,
        lease: timedelta,
    ) -> tuple[DeliveryClaim | None, ...]:
        """Claim several messages in one transaction, one result per ID in order."""
        ids = tuple(message_ids)
        for message_id in ids:
            _validate_text(message_id, "message_id")
        if len(set(ids)) != len(ids):
            raise ValueError("message_ids must not repeat")
        _validate_text(worker_id, "worker_id")
        now_us = _utc_microseconds(now, "now")
        lease_us = _lease_microseconds(lease)
        with self._lock:
            self._ensure_open()
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                results = tuple(
                    self._try_claim(message_id, worker_id, now_us, lease_us)
                    for message_id in ids
                )
                connection.execute("COMMIT")
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            return results

    def _current(self, claim: DeliveryClaim, now_us: int):
        row = self._connection.execute(
            """
            SELECT token, lease_expires_at_us FROM delivery_claims
            WHERE message_id = ?
            """,
            (claim.message_id,),
        ).fetchone()
        if row is None or row[0] != claim.token:
            raise ClaimLostError(f"claim on {claim.message_id} is no longer held")
        if row[1] <= now_us:
            raise ClaimLostError(f"lease on {claim.message_id} has run out")

    def renew(self, claim: DeliveryClaim, now: datetime, lease: timedelta) -> DeliveryClaim:
        """Extend a held claim to `now + lease`; raise ClaimLostError if not held."""
        if not isinstance(claim, DeliveryClaim):
            raise TypeError("claim must be a DeliveryClaim")
        now_us = _utc_microseconds(now, "now")
        lease_us = _lease_microseconds(lease)
        with self._lock:
            self._ensure_open()
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                self._current(claim, now_us)
                connection.execute(
                    "UPDATE delivery_claims SET lease_expires_at_us = ? WHERE token = ?",
                    (now_us + lease_us, claim.token),
                )
                connection.execute("COMMIT")
            except BaseException:
                connection.execute("ROLLBACK")
                raise
        return DeliveryClaim(
            claim.message_id,
            claim.worker_id,
            claim.token,
            claim.claimed_at,
            _from_microseconds(now_us + lease_us),
        )

    def verify(self, claim: DeliveryClaim, now: datetime) -> None:
        """Raise ClaimLostError unless `claim` is still held and unexpired."""
        if not isinstance(claim, DeliveryClaim):
            raise TypeError("claim must be a DeliveryClaim")
        now_us = _utc_microseconds(now, "now")
        with self._lock:
            self._ensure_open()
            self._current(claim, now_us)

    def release(self, claim: DeliveryClaim) -> bool:
        """Give up a claim; return False if it was already lost or released.

        Releasing works even after the lease ran out, as long as nobody has
        claimed the message since.
        """
        if not isinstance(claim, DeliveryClaim):
            raise TypeError("claim must be a DeliveryClaim")
        with self._lock:
            self._ensure_open()
            cursor = self._connection.execute(
                "DELETE FROM delivery_claims WHERE token = ?", (claim.token,)
            )
            return cursor.rowcount == 1

    def holder(self, message_id: str, now: datetime) -> DeliveryClaim | None:
        """Return the unexpired claim on a message, if any."""
        _validate_text(message_id, "message_id")
        now_us = _utc_microseconds(now, "now")
        with self._lock:
            self._ensure_open()
            row = self._connection.execute(
                """
                SELECT message_id, worker_id, token, claimed_at_us, lease_expires_at_us
                FROM delivery_claims
                WHERE message_id = ? AND lease_expires_at_us > ?
                """,
                (message_id, now_us),
            ).fetchone()
        return None if row is None else self._row_to_claim(row)

    def active(self, now: datetime) -> tuple[DeliveryClaim, ...]:
        """Unexpired claims, oldest claim first."""
        now_us = _utc_microseconds(now, "now")
        with self._lock:
            self._ensure_open()
            rows = self._connection.execute(
                """
                SELECT message_id, worker_id, token, claimed_at_us, lease_expires_at_us
                FROM delivery_claims WHERE lease_expires_at_us > ?
                ORDER BY token
                """,
                (now_us,),
            ).fetchall()
        return tuple(self._row_to_claim(row) for row in rows)

    def abandoned(self, now: datetime) -> tuple[DeliveryClaim, ...]:
        """Claims whose lease ran out without a release, oldest claim first.

        These usually belong to a worker that stopped mid-delivery.
        """
        now_us = _utc_microseconds(now, "now")
        with self._lock:
            self._ensure_open()
            rows = self._connection.execute(
                """
                SELECT message_id, worker_id, token, claimed_at_us, lease_expires_at_us
                FROM delivery_claims WHERE lease_expires_at_us <= ?
                ORDER BY token
                """,
                (now_us,),
            ).fetchall()
        return tuple(self._row_to_claim(row) for row in rows)

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._connection.close()
                self._closed = True

    def __enter__(self) -> "SQLiteDeliveryClaims":
        self._ensure_open()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
