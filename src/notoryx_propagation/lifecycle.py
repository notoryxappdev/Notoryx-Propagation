from dataclasses import dataclass
from enum import Enum
from threading import RLock


class ForwardingState(str, Enum):
    RECEIVED = "received"
    VALIDATED = "validated"
    QUEUED = "queued"
    FORWARDING = "forwarding"
    RETRY_WAIT = "retry_wait"
    DELIVERED = "delivered"
    EXPIRED = "expired"
    REJECTED = "rejected"
    FAILED = "failed"


@dataclass(frozen=True)
class StateTransition:
    message_id: str
    previous: ForwardingState
    current: ForwardingState
    reason: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.message_id, str):
            raise TypeError("message_id must be a string")
        if not self.message_id.strip():
            raise ValueError("message_id must be a non-empty string")
        if not isinstance(self.previous, ForwardingState):
            raise TypeError("previous must be a ForwardingState")
        if not isinstance(self.current, ForwardingState):
            raise TypeError("current must be a ForwardingState")
        if self.reason is not None:
            if not isinstance(self.reason, str):
                raise TypeError("reason must be a string or None")
            if not self.reason.strip():
                raise ValueError("reason must be a non-empty string when provided")


_ALLOWED_TRANSITIONS = {
    ForwardingState.RECEIVED: {
        ForwardingState.VALIDATED,
        ForwardingState.REJECTED,
        ForwardingState.EXPIRED,
    },
    ForwardingState.VALIDATED: {
        ForwardingState.QUEUED,
        ForwardingState.REJECTED,
        ForwardingState.EXPIRED,
    },
    ForwardingState.QUEUED: {
        ForwardingState.FORWARDING,
        ForwardingState.EXPIRED,
        ForwardingState.FAILED,
    },
    ForwardingState.FORWARDING: {
        ForwardingState.DELIVERED,
        ForwardingState.RETRY_WAIT,
        ForwardingState.FAILED,
        ForwardingState.EXPIRED,
    },
    ForwardingState.RETRY_WAIT: {
        ForwardingState.QUEUED,
        ForwardingState.EXPIRED,
        ForwardingState.FAILED,
    },
    ForwardingState.DELIVERED: set(),
    ForwardingState.EXPIRED: set(),
    ForwardingState.REJECTED: set(),
    ForwardingState.FAILED: set(),
}


class ForwardingLifecycle:
    """Thread-safe in-memory state machine for one forwarding process."""

    def __init__(self) -> None:
        self._states: dict[str, ForwardingState] = {}
        self._history: list[StateTransition] = []
        self._lock = RLock()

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

    def start(self, message_id: str) -> StateTransition:
        self._validate_message_id(message_id)
        with self._lock:
            if message_id in self._states:
                raise ValueError(f"message already exists: {message_id}")
            transition = StateTransition(
                message_id, ForwardingState.RECEIVED, ForwardingState.RECEIVED
            )
            self._states[message_id] = ForwardingState.RECEIVED
            self._history.append(transition)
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
            if message_id not in self._states:
                raise KeyError(f"unknown message: {message_id}")
            current = self._states[message_id]
            if target not in _ALLOWED_TRANSITIONS[current]:
                raise ValueError(
                    f"invalid forwarding transition: {current.value} -> {target.value}"
                )
            transition = StateTransition(message_id, current, target, reason)
            self._states[message_id] = target
            self._history.append(transition)
            return transition

    def state(self, message_id: str) -> ForwardingState | None:
        self._validate_message_id(message_id)
        with self._lock:
            return self._states.get(message_id)

    def history(self, message_id: str | None = None) -> tuple[StateTransition, ...]:
        if message_id is not None:
            self._validate_message_id(message_id)
        with self._lock:
            if message_id is None:
                return tuple(self._history)
            return tuple(event for event in self._history if event.message_id == message_id)
