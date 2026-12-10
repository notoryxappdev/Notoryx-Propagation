import sqlite3
from pathlib import Path
from threading import RLock

from .lifecycle import _ALLOWED_TRANSITIONS, ForwardingState, StateTransition


JOURNAL_SCHEMA_VERSION = 1

TERMINAL_STATES = frozenset(
    state for state, targets in _ALLOWED_TRANSITIONS.items() if not targets
)

_STATE_VALUES = ", ".join(f"'{state.value}'" for state in ForwardingState)


class SQLiteForwardingJournal:
    """Durable forwarding state machine backed by SQLite.

    Follows the same transition rules as ForwardingLifecycle, but every state
    change is written to disk in one transaction with its history entry, so the
    current state and the history cannot disagree after a crash. Each change
    takes SQLite's write lock before reading the current state, so two
    processes sharing the file cannot both apply a transition from the same
    state.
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
                CREATE TABLE IF NOT EXISTS journal_meta (
                    key TEXT PRIMARY KEY,
                    value INTEGER NOT NULL
                )
                """
            )
            row = connection.execute(
                "SELECT value FROM journal_meta WHERE key = 'schema_version'"
            ).fetchone()
            if row is None:
                connection.execute(
                    "INSERT INTO journal_meta (key, value) VALUES ('schema_version', ?)",
                    (JOURNAL_SCHEMA_VERSION,),
                )
            elif row[0] != JOURNAL_SCHEMA_VERSION:
                raise RuntimeError(
                    f"unsupported forwarding journal schema version: {row[0]!r}"
                )
            connection.execute(
                f"""
                CREATE TABLE IF NOT EXISTS forwarding_messages (
                    message_id TEXT PRIMARY KEY,
                    state TEXT NOT NULL CHECK (state IN ({_STATE_VALUES})),
                    started_sequence INTEGER NOT NULL
                )
                """
            )
            connection.execute(
                f"""
                CREATE TABLE IF NOT EXISTS forwarding_transitions (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    message_id TEXT NOT NULL,
                    previous TEXT NOT NULL CHECK (previous IN ({_STATE_VALUES})),
                    current TEXT NOT NULL CHECK (current IN ({_STATE_VALUES})),
                    reason TEXT,
                    recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            connection.execute(
                """
                CREATE INDEX IF NOT EXISTS forwarding_transitions_message
                ON forwarding_transitions (message_id, sequence)
                """
            )
            connection.execute("COMMIT")
        except BaseException:
            connection.execute("ROLLBACK")
            raise

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("forwarding journal is closed")

    @staticmethod
    def _validate_message_id(message_id: str) -> None:
        if not isinstance(message_id, str):
            raise TypeError("message_id must be a string")
        if not message_id.strip():
            raise ValueError("message_id must be a non-empty string")

    @staticmethod
    def _validate_reason(reason: str | None) -> None:
        if reason is not None:
            if not isinstance(reason, str):
                raise TypeError("reason must be a string or None")
            if not reason.strip():
                raise ValueError("reason must be a non-empty string when provided")

    def _append(self, transition: StateTransition) -> int:
        cursor = self._connection.execute(
            """
            INSERT INTO forwarding_transitions (message_id, previous, current, reason)
            VALUES (?, ?, ?, ?)
            """,
            (
                transition.message_id,
                transition.previous.value,
                transition.current.value,
                transition.reason,
            ),
        )
        return int(cursor.lastrowid)

    def start(self, message_id: str) -> StateTransition:
        self._validate_message_id(message_id)
        with self._lock:
            self._ensure_open()
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                exists = connection.execute(
                    "SELECT 1 FROM forwarding_messages WHERE message_id = ?",
                    (message_id,),
                ).fetchone()
                if exists is not None:
                    raise ValueError(f"message already exists: {message_id}")
                transition = StateTransition(
                    message_id, ForwardingState.RECEIVED, ForwardingState.RECEIVED
                )
                sequence = self._append(transition)
                connection.execute(
                    """
                    INSERT INTO forwarding_messages (message_id, state, started_sequence)
                    VALUES (?, ?, ?)
                    """,
                    (message_id, ForwardingState.RECEIVED.value, sequence),
                )
                connection.execute("COMMIT")
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            return transition

    def transition(
        self,
        message_id: str,
        target: ForwardingState,
        reason: str | None = None,
    ) -> StateTransition:
        self._validate_message_id(message_id)
        if not isinstance(target, ForwardingState):
            raise TypeError("target must be a ForwardingState")
        self._validate_reason(reason)

        with self._lock:
            self._ensure_open()
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT state FROM forwarding_messages WHERE message_id = ?",
                    (message_id,),
                ).fetchone()
                if row is None:
                    raise KeyError(f"unknown message: {message_id}")
                current = ForwardingState(row[0])
                if target not in _ALLOWED_TRANSITIONS[current]:
                    raise ValueError(
                        f"invalid forwarding transition: {current.value} -> {target.value}"
                    )
                transition = StateTransition(message_id, current, target, reason)
                self._append(transition)
                connection.execute(
                    "UPDATE forwarding_messages SET state = ? WHERE message_id = ?",
                    (target.value, message_id),
                )
                connection.execute("COMMIT")
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            return transition

    def state(self, message_id: str) -> ForwardingState | None:
        self._validate_message_id(message_id)
        with self._lock:
            self._ensure_open()
            row = self._connection.execute(
                "SELECT state FROM forwarding_messages WHERE message_id = ?",
                (message_id,),
            ).fetchone()
        return None if row is None else ForwardingState(row[0])

    def history(self, message_id: str | None = None) -> tuple[StateTransition, ...]:
        if message_id is not None:
            self._validate_message_id(message_id)
        with self._lock:
            self._ensure_open()
            if message_id is None:
                rows = self._connection.execute(
                    """
                    SELECT message_id, previous, current, reason
                    FROM forwarding_transitions ORDER BY sequence
                    """
                ).fetchall()
            else:
                rows = self._connection.execute(
                    """
                    SELECT message_id, previous, current, reason
                    FROM forwarding_transitions WHERE message_id = ?
                    ORDER BY sequence
                    """,
                    (message_id,),
                ).fetchall()
        return tuple(
            StateTransition(row[0], ForwardingState(row[1]), ForwardingState(row[2]), row[3])
            for row in rows
        )

    def active(self) -> tuple[tuple[str, ForwardingState], ...]:
        """Return messages not yet in a terminal state, oldest start first.

        After a restart, these are the messages whose processing was cut off.
        """
        terminal = tuple(state.value for state in TERMINAL_STATES)
        placeholders = ", ".join("?" for _ in terminal)
        with self._lock:
            self._ensure_open()
            rows = self._connection.execute(
                f"""
                SELECT message_id, state FROM forwarding_messages
                WHERE state NOT IN ({placeholders})
                ORDER BY started_sequence
                """,
                terminal,
            ).fetchall()
        return tuple((row[0], ForwardingState(row[1])) for row in rows)

    def count(self) -> int:
        with self._lock:
            self._ensure_open()
            row = self._connection.execute(
                "SELECT COUNT(*) FROM forwarding_messages"
            ).fetchone()
            return int(row[0])

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._connection.close()
                self._closed = True

    def __enter__(self) -> "SQLiteForwardingJournal":
        self._ensure_open()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
