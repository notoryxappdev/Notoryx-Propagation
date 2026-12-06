from dataclasses import dataclass, field
from datetime import datetime, timedelta
from threading import Lock

from .models import PropagationEnvelope


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 3
    base_delay_seconds: float = 5.0
    max_delay_seconds: float = 300.0

    def __post_init__(self) -> None:
        if isinstance(self.max_attempts, bool) or not isinstance(self.max_attempts, int):
            raise TypeError("max_attempts must be an integer")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least one")
        if self.base_delay_seconds < 0 or self.max_delay_seconds < 0:
            raise ValueError("retry delays cannot be negative")

    def delay(self, attempt: int) -> float:
        if isinstance(attempt, bool) or not isinstance(attempt, int) or attempt < 1:
            raise ValueError("attempt must be a positive integer")
        return min(self.max_delay_seconds, self.base_delay_seconds * (2 ** (attempt - 1)))


@dataclass(frozen=True)
class DeliveryAttempt:
    message_id: str
    attempt: int
    attempted_at: datetime
    next_attempt_at: datetime | None
    outcome: str


@dataclass
class RetryQueue:
    policy: RetryPolicy = field(default_factory=RetryPolicy)
    attempts: dict[str, list[DeliveryAttempt]] = field(default_factory=dict)
    _lock: Lock = field(default_factory=Lock, init=False, repr=False, compare=False)

    def record(self, envelope: PropagationEnvelope, now: datetime, outcome: str) -> DeliveryAttempt:
        if not isinstance(envelope, PropagationEnvelope):
            raise TypeError("envelope must be a PropagationEnvelope")
        if not isinstance(outcome, str) or not outcome.strip():
            raise ValueError("outcome must be a non-empty string")
        if not isinstance(now, datetime):
            raise TypeError("now must be a datetime value")

        with self._lock:
            history = self.attempts.setdefault(envelope.message_id, [])
            if history and history[-1].outcome == "delivered":
                raise ValueError("message has already been delivered")
            attempt_number = len(history) + 1
            retry_at = None
            if outcome != "delivered" and attempt_number < self.policy.max_attempts:
                retry_at = now + timedelta(seconds=self.policy.delay(attempt_number))
            attempt = DeliveryAttempt(
                envelope.message_id, attempt_number, now, retry_at, outcome
            )
            history.append(attempt)
            return attempt

    def due(self, now: datetime) -> list[str]:
        if not isinstance(now, datetime):
            raise TypeError("now must be a datetime value")
        with self._lock:
            result = []
            for message_id, history in self.attempts.items():
                latest = history[-1]
                if latest.next_attempt_at is not None:
                    if (latest.next_attempt_at.tzinfo is None) != (now.tzinfo is None):
                        raise ValueError(
                            "now and retry timestamps must use compatible timezones"
                        )
                    if latest.next_attempt_at <= now:
                        result.append(message_id)
            return result
