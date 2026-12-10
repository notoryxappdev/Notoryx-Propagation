import sqlite3
from pathlib import Path
from threading import RLock


class SQLiteSeenStore:
    """Durable, atomic message-ID claims backed by SQLite.

    The store intentionally retains IDs until explicitly cleared. This avoids
    re-admitting old messages after restart; deployments should size and rotate
    the database according to their message-retention policy.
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
            CREATE TABLE IF NOT EXISTS seen_messages (
                message_id TEXT PRIMARY KEY,
                first_seen_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        self._connection.commit()
        self._closed = False

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("seen store is closed")

    @staticmethod
    def _validate_message_id(message_id: str) -> None:
        if not isinstance(message_id, str):
            raise TypeError("message_id must be a string")
        if not message_id.strip():
            raise ValueError("message_id must be a non-empty string")

    def claim(self, message_id: str) -> bool:
        """Atomically claim an ID; return False when it was already present."""
        self._validate_message_id(message_id)
        with self._lock:
            self._ensure_open()
            cursor = self._connection.execute(
                "INSERT OR IGNORE INTO seen_messages (message_id) VALUES (?)",
                (message_id,),
            )
            self._connection.commit()
            return cursor.rowcount == 1

    def contains(self, message_id: str) -> bool:
        """Check for a previously claimed ID using the same input contract."""
        self._validate_message_id(message_id)
        with self._lock:
            self._ensure_open()
            row = self._connection.execute(
                "SELECT 1 FROM seen_messages WHERE message_id = ?", (message_id,)
            ).fetchone()
            return row is not None

    def count(self) -> int:
        with self._lock:
            self._ensure_open()
            row = self._connection.execute(
                "SELECT COUNT(*) FROM seen_messages"
            ).fetchone()
            return int(row[0])

    def clear(self) -> None:
        """Remove all remembered IDs. Use only during an intentional reset."""
        with self._lock:
            self._ensure_open()
            self._connection.execute("DELETE FROM seen_messages")
            self._connection.commit()

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._connection.close()
                self._closed = True

    def __enter__(self) -> "SQLiteSeenStore":
        self._ensure_open()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
