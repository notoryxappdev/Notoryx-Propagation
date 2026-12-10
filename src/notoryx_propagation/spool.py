import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock

from .models import PropagationEnvelope
from .serialization import decode_envelope, encode_envelope


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _utc_microseconds(value: datetime, name: str) -> int:
    if not isinstance(value, datetime):
        raise TypeError(f"{name} must be a datetime value")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    delta = value - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


class SQLiteMessageSpool:
    """Durable store of envelopes waiting to be forwarded.

    Envelopes survive process restarts until they are acknowledged or removed
    as expired. Only timezone-aware envelopes are accepted: a naive timestamp
    has no fixed meaning once it is written to disk and read back later.
    Envelopes are returned in the order they were first spooled.
    """

    def __init__(self, database: str | Path) -> None:
        self.database = str(database)
        self._lock = RLock()
        self._connection = sqlite3.connect(
            self.database, timeout=5.0, check_same_thread=False
        )
        self._connection.execute("PRAGMA busy_timeout = 5000")
        self._connection.execute(
            """
            CREATE TABLE IF NOT EXISTS spooled_messages (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id TEXT NOT NULL UNIQUE,
                expires_at_us INTEGER NOT NULL,
                envelope_json TEXT NOT NULL
            )
            """
        )
        self._connection.execute(
            """
            CREATE INDEX IF NOT EXISTS spooled_messages_expiry
            ON spooled_messages (expires_at_us)
            """
        )
        self._connection.commit()
        self._closed = False

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("message spool is closed")

    @staticmethod
    def _validate_message_id(message_id: str) -> None:
        if not isinstance(message_id, str):
            raise TypeError("message_id must be a string")
        if not message_id.strip():
            raise ValueError("message_id must be a non-empty string")

    @staticmethod
    def _validate_limit(limit: int | None) -> None:
        if limit is None:
            return
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise TypeError("limit must be an integer or None")
        if limit < 1:
            raise ValueError("limit must be at least 1")

    def put(self, envelope: PropagationEnvelope) -> bool:
        """Spool an envelope; return False when its message ID is already spooled."""
        if not isinstance(envelope, PropagationEnvelope):
            raise TypeError("envelope must be a PropagationEnvelope")
        _utc_microseconds(envelope.created_at, "created_at")
        expires_at_us = _utc_microseconds(envelope.expires_at, "expires_at")
        serialized = encode_envelope(envelope)
        with self._lock:
            self._ensure_open()
            cursor = self._connection.execute(
                """
                INSERT OR IGNORE INTO spooled_messages
                    (message_id, expires_at_us, envelope_json)
                VALUES (?, ?, ?)
                """,
                (envelope.message_id, expires_at_us, serialized),
            )
            self._connection.commit()
            return cursor.rowcount == 1

    def get(self, message_id: str) -> PropagationEnvelope | None:
        self._validate_message_id(message_id)
        with self._lock:
            self._ensure_open()
            row = self._connection.execute(
                "SELECT envelope_json FROM spooled_messages WHERE message_id = ?",
                (message_id,),
            ).fetchone()
        return None if row is None else decode_envelope(row[0])

    def contains(self, message_id: str) -> bool:
        self._validate_message_id(message_id)
        with self._lock:
            self._ensure_open()
            row = self._connection.execute(
                "SELECT 1 FROM spooled_messages WHERE message_id = ?", (message_id,)
            ).fetchone()
            return row is not None

    def count(self) -> int:
        with self._lock:
            self._ensure_open()
            row = self._connection.execute(
                "SELECT COUNT(*) FROM spooled_messages"
            ).fetchone()
            return int(row[0])

    def pending(
        self, now: datetime, limit: int | None = None
    ) -> tuple[PropagationEnvelope, ...]:
        """Return unexpired envelopes in spool order, oldest first."""
        now_us = _utc_microseconds(now, "now")
        self._validate_limit(limit)
        with self._lock:
            self._ensure_open()
            rows = self._connection.execute(
                """
                SELECT envelope_json FROM spooled_messages
                WHERE expires_at_us > ?
                ORDER BY sequence
                LIMIT ?
                """,
                (now_us, -1 if limit is None else limit),
            ).fetchall()
        return tuple(decode_envelope(row[0]) for row in rows)

    def acknowledge(self, message_id: str) -> bool:
        """Remove a delivered envelope; return False when it was not spooled."""
        self._validate_message_id(message_id)
        with self._lock:
            self._ensure_open()
            cursor = self._connection.execute(
                "DELETE FROM spooled_messages WHERE message_id = ?", (message_id,)
            )
            self._connection.commit()
            return cursor.rowcount == 1

    def expired_ids(self, now: datetime) -> tuple[str, ...]:
        """Return IDs of expired envelopes in spool order, without removing them."""
        now_us = _utc_microseconds(now, "now")
        with self._lock:
            self._ensure_open()
            rows = self._connection.execute(
                """
                SELECT message_id FROM spooled_messages
                WHERE expires_at_us <= ?
                ORDER BY sequence
                """,
                (now_us,),
            ).fetchall()
        return tuple(row[0] for row in rows)

    def remove_expired(self, now: datetime) -> tuple[str, ...]:
        """Atomically remove expired envelopes and return their message IDs."""
        now_us = _utc_microseconds(now, "now")
        with self._lock:
            self._ensure_open()
            try:
                rows = self._connection.execute(
                    """
                    DELETE FROM spooled_messages WHERE expires_at_us <= ?
                    RETURNING sequence, message_id
                    """,
                    (now_us,),
                ).fetchall()
                self._connection.commit()
            except BaseException:
                self._connection.rollback()
                raise
            return tuple(message_id for _, message_id in sorted(rows))

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._connection.close()
                self._closed = True

    def __enter__(self) -> "SQLiteMessageSpool":
        self._ensure_open()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
