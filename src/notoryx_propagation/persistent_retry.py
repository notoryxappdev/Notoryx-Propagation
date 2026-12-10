import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import RLock

from .models import PropagationEnvelope
from .retry import DeliveryAttempt, RetryPolicy


RETRY_SCHEMA_VERSION = 1

TERMINAL_OUTCOMES = frozenset({"delivered", "failed", "expired"})

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _utc_microseconds(value: datetime, name: str) -> int:
    if not isinstance(value, datetime):
        raise TypeError(f"{name} must be a datetime value")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    delta = value - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _validate_message_id(message_id: str) -> None:
    if not isinstance(message_id, str):
        raise TypeError("message_id must be a string")
    if not message_id.strip():
        raise ValueError("message_id must be a non-empty string")


class SQLiteRetryQueue:
    """Durable retry scheduling backed by SQLite.

    Follows the same rules as RetryQueue: bounded exponential backoff, a
    maximum attempt count, terminal outcomes, and no retry at or after message
    expiry. Attempts and the next scheduled retry survive process restarts.

    Differences from the in-memory queue:

    - Only timezone-aware times are accepted, because naive times have no fixed
      meaning once stored.
    - An attempt may not be recorded earlier than the previous attempt for the
      same message.

    The retry policy is not stored: reopening with a different policy applies
    the new policy to attempts recorded from then on.
    """

    def __init__(self, database: str | Path, policy: RetryPolicy | None = None) -> None:
        if policy is None:
            policy = RetryPolicy()
        if not isinstance(policy, RetryPolicy):
            raise TypeError("policy must be a RetryPolicy")
        self.policy = policy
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
                CREATE TABLE IF NOT EXISTS retry_meta (
                    key TEXT PRIMARY KEY,
                    value INTEGER NOT NULL
                )
                """
            )
            row = connection.execute(
                "SELECT value FROM retry_meta WHERE key = 'schema_version'"
            ).fetchone()
            if row is None:
                connection.execute(
                    "INSERT INTO retry_meta (key, value) VALUES ('schema_version', ?)",
                    (RETRY_SCHEMA_VERSION,),
                )
            elif row[0] != RETRY_SCHEMA_VERSION:
                raise RuntimeError(f"unsupported retry queue schema version: {row[0]!r}")
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS retry_attempts (
                    message_id TEXT NOT NULL,
                    attempt INTEGER NOT NULL CHECK (attempt >= 1),
                    attempted_at TEXT NOT NULL,
                    attempted_at_us INTEGER NOT NULL,
                    next_attempt_at TEXT,
                    outcome TEXT NOT NULL,
                    expires_at TEXT NOT NULL,
                    PRIMARY KEY (message_id, attempt)
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS retry_schedule (
                    message_id TEXT PRIMARY KEY,
                    attempts INTEGER NOT NULL CHECK (attempts >= 1),
                    last_attempted_at_us INTEGER NOT NULL,
                    last_outcome TEXT NOT NULL,
                    next_attempt_at_us INTEGER,
                    expires_at_us INTEGER NOT NULL
                )
                """
            )
            connection.execute(
                """
                CREATE INDEX IF NOT EXISTS retry_schedule_due
                ON retry_schedule (next_attempt_at_us)
                """
            )
            connection.execute(
                """
                CREATE INDEX IF NOT EXISTS retry_schedule_expiry
                ON retry_schedule (expires_at_us)
                """
            )
            connection.execute("COMMIT")
        except BaseException:
            connection.execute("ROLLBACK")
            raise

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("retry queue is closed")

    def record(
        self, envelope: PropagationEnvelope, now: datetime, outcome: str
    ) -> DeliveryAttempt:
        """Record one delivery attempt and schedule the next retry if allowed."""
        if not isinstance(envelope, PropagationEnvelope):
            raise TypeError("envelope must be a PropagationEnvelope")
        if not isinstance(outcome, str):
            raise TypeError("outcome must be a string")
        if not outcome.strip():
            raise ValueError("outcome must be a non-empty string")
        now_us = _utc_microseconds(now, "now")
        created_us = _utc_microseconds(envelope.created_at, "created_at")
        expires_us = _utc_microseconds(envelope.expires_at, "expires_at")
        if now_us < created_us:
            raise ValueError("attempt time cannot precede message creation")

        with self._lock:
            self._ensure_open()
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    """
                    SELECT attempts, last_attempted_at_us, last_outcome, expires_at_us
                    FROM retry_schedule WHERE message_id = ?
                    """,
                    (envelope.message_id,),
                ).fetchone()
                previous_attempts = 0
                if row is not None:
                    previous_attempts, last_at_us, last_outcome, stored_expiry = row
                    if stored_expiry != expires_us:
                        raise ValueError("message expiry cannot change between attempts")
                    if last_outcome in TERMINAL_OUTCOMES:
                        raise ValueError(
                            f"message has already reached terminal outcome: {last_outcome}"
                        )
                    if previous_attempts >= self.policy.max_attempts:
                        raise ValueError("maximum delivery attempts reached")
                    if now_us < last_at_us:
                        raise ValueError("attempt time cannot precede the previous attempt")

                attempt_number = previous_attempts + 1
                retry_at = None
                if (
                    outcome not in TERMINAL_OUTCOMES
                    and attempt_number < self.policy.max_attempts
                    and now_us < expires_us
                ):
                    candidate = now + timedelta(seconds=self.policy.delay(attempt_number))
                    if candidate < envelope.expires_at:
                        retry_at = candidate

                attempt = DeliveryAttempt(
                    envelope.message_id,
                    attempt_number,
                    now,
                    retry_at,
                    outcome,
                    envelope.expires_at,
                )
                connection.execute(
                    """
                    INSERT INTO retry_attempts (
                        message_id, attempt, attempted_at, attempted_at_us,
                        next_attempt_at, outcome, expires_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        envelope.message_id,
                        attempt_number,
                        now.isoformat(),
                        now_us,
                        None if retry_at is None else retry_at.isoformat(),
                        outcome,
                        envelope.expires_at.isoformat(),
                    ),
                )
                connection.execute(
                    """
                    INSERT INTO retry_schedule (
                        message_id, attempts, last_attempted_at_us, last_outcome,
                        next_attempt_at_us, expires_at_us
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT (message_id) DO UPDATE SET
                        attempts = excluded.attempts,
                        last_attempted_at_us = excluded.last_attempted_at_us,
                        last_outcome = excluded.last_outcome,
                        next_attempt_at_us = excluded.next_attempt_at_us
                    """,
                    (
                        envelope.message_id,
                        attempt_number,
                        now_us,
                        outcome,
                        None if retry_at is None else _utc_microseconds(retry_at, "retry_at"),
                        expires_us,
                    ),
                )
                connection.execute("COMMIT")
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            return attempt

    def history(self, message_id: str) -> tuple[DeliveryAttempt, ...]:
        """Return one message's attempts in order, as stored."""
        _validate_message_id(message_id)
        with self._lock:
            self._ensure_open()
            rows = self._connection.execute(
                """
                SELECT attempt, attempted_at, next_attempt_at, outcome, expires_at
                FROM retry_attempts WHERE message_id = ? ORDER BY attempt
                """,
                (message_id,),
            ).fetchall()
        return tuple(
            DeliveryAttempt(
                message_id,
                attempt,
                datetime.fromisoformat(attempted_at),
                None if next_at is None else datetime.fromisoformat(next_at),
                outcome,
                datetime.fromisoformat(expires_at),
            )
            for attempt, attempted_at, next_at, outcome, expires_at in rows
        )

    def due(self, now: datetime, limit: int | None = None) -> list[str]:
        """Return message IDs whose retry time has come, earliest first.

        Messages that expired by `now` are never due.
        """
        now_us = _utc_microseconds(now, "now")
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int):
                raise TypeError("limit must be an integer or None")
            if limit < 1:
                raise ValueError("limit must be at least 1")
        with self._lock:
            self._ensure_open()
            rows = self._connection.execute(
                """
                SELECT message_id FROM retry_schedule
                WHERE next_attempt_at_us IS NOT NULL
                  AND next_attempt_at_us <= ?
                  AND expires_at_us > ?
                ORDER BY next_attempt_at_us, message_id
                LIMIT ?
                """,
                (now_us, now_us, -1 if limit is None else limit),
            ).fetchall()
        return [row[0] for row in rows]

    def next_due_at(self) -> datetime | None:
        """Return the earliest scheduled retry time in UTC, or None."""
        with self._lock:
            self._ensure_open()
            row = self._connection.execute(
                """
                SELECT MIN(next_attempt_at_us) FROM retry_schedule
                WHERE next_attempt_at_us IS NOT NULL
                  AND next_attempt_at_us < expires_at_us
                """
            ).fetchone()
        if row[0] is None:
            return None
        return _EPOCH + timedelta(microseconds=row[0])

    def forget(self, message_id: str) -> bool:
        """Delete a message's attempts and schedule; return False if unknown."""
        _validate_message_id(message_id)
        with self._lock:
            self._ensure_open()
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute(
                    "DELETE FROM retry_attempts WHERE message_id = ?", (message_id,)
                )
                cursor = connection.execute(
                    "DELETE FROM retry_schedule WHERE message_id = ?", (message_id,)
                )
                connection.execute("COMMIT")
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            return cursor.rowcount == 1

    def expired_ids(self, now: datetime) -> tuple[str, ...]:
        """Return IDs of expired messages, sorted, without removing them."""
        now_us = _utc_microseconds(now, "now")
        with self._lock:
            self._ensure_open()
            rows = self._connection.execute(
                """
                SELECT message_id FROM retry_schedule
                WHERE expires_at_us <= ?
                ORDER BY message_id
                """,
                (now_us,),
            ).fetchall()
        return tuple(row[0] for row in rows)

    def remove_expired(self, now: datetime) -> tuple[str, ...]:
        """Delete attempts and schedules of expired messages; return their IDs."""
        now_us = _utc_microseconds(now, "now")
        with self._lock:
            self._ensure_open()
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                rows = connection.execute(
                    """
                    DELETE FROM retry_schedule WHERE expires_at_us <= ?
                    RETURNING message_id
                    """,
                    (now_us,),
                ).fetchall()
                removed = tuple(sorted(row[0] for row in rows))
                connection.executemany(
                    "DELETE FROM retry_attempts WHERE message_id = ?",
                    [(message_id,) for message_id in removed],
                )
                connection.execute("COMMIT")
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            return removed

    def count(self) -> int:
        """Number of messages with at least one recorded attempt."""
        with self._lock:
            self._ensure_open()
            row = self._connection.execute("SELECT COUNT(*) FROM retry_schedule").fetchone()
            return int(row[0])

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._connection.close()
                self._closed = True

    def __enter__(self) -> "SQLiteRetryQueue":
        self._ensure_open()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
