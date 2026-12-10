from dataclasses import dataclass, field
from datetime import datetime, timedelta
from math import isfinite, log2
from threading import Lock

from .models import PropagationEnvelope


def _is_aware(value: datetime) -> bool:
    return value.tzinfo is not None and value.utcoffset() is not None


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
        for name, value in (
            ("base_delay_seconds", self.base_delay_seconds),
            ("max_delay_seconds", self.max_delay_seconds),
        ):
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise TypeError(f"{name} must be a finite number")
            if not isfinite(value):
                raise ValueError(f"{name} must be finite")
            if value < 0:
                raise ValueError("retry delays cannot be negative")

    def delay(self, attempt: int) -> float:
        if isinstance(attempt, bool) or not isinstance(attempt, int):
            raise TypeError("attempt must be an integer")
        if attempt < 1:
            raise ValueError("attempt must be a positive integer")
        if self.max_delay_seconds == 0 or self.base_delay_seconds == 0:
            return 0.0
        if self.base_delay_seconds >= self.max_delay_seconds:
            return float(self.max_delay_seconds)
        exponent = attempt - 1
        saturation_exponent = (
            log2(self.max_delay_seconds) - log2(self.base_delay_seconds)
        )
        if exponent >= saturation_exponent:
            return float(self.max_delay_seconds)
        return min(
            float(self.max_delay_seconds),
            float(self.base_delay_seconds) * (2.0 ** exponent),
        )


@dataclass(frozen=True)
class DeliveryAttempt:
    message_id: str
    attempt: int
    attempted_at: datetime
    next_attempt_at: datetime | None
    outcome: str
    expires_at: datetime | None = None


@dataclass
class RetryQueue:
    policy: RetryPolicy = field(default_factory=RetryPolicy)
    attempts: dict[str, list[DeliveryAttempt]] = field(default_factory=dict)
    _lock: Lock = field(default_factory=Lock, init=False, repr=False, compare=False)

    _TERMINAL_OUTCOMES = frozenset({"delivered", "failed", "expired"})

    def record(self, envelope: PropagationEnvelope, now: datetime, outcome: str) -> DeliveryAttempt:
        if not isinstance(envelope, PropagationEnvelope):
            raise TypeError("envelope must be a PropagationEnvelope")
        if not isinstance(outcome, str):
            raise TypeError("outcome must be a string")
        if not outcome.strip():
            raise ValueError("outcome must be a non-empty string")
        if not isinstance(now, datetime):
            raise TypeError("now must be a datetime value")
        # Validate timezone compatibility and chronology before mutating history.
        envelope.expired(now)
        if _is_aware(now) != _is_aware(envelope.created_at):
            raise ValueError("now and created_at must use compatible timezones")
        if now < envelope.created_at:
            raise ValueError("attempt time cannot precede message creation")

        with self._lock:
            history = self.attempts.setdefault(envelope.message_id, [])
            if history and history[-1].expires_at != envelope.expires_at:
                raise ValueError("message expiry cannot change between attempts")
            if history and history[-1].outcome in self._TERMINAL_OUTCOMES:
                raise ValueError(
                    f"message has already reached terminal outcome: {history[-1].outcome}"
                )
            if len(history) >= self.policy.max_attempts:
                raise ValueError("maximum delivery attempts reached")

            attempt_number = len(history) + 1
            retry_at = None
            if (
                outcome not in self._TERMINAL_OUTCOMES
                and attempt_number < self.policy.max_attempts
                and not envelope.expired(now)
            ):
                candidate = now + timedelta(
                    seconds=self.policy.delay(attempt_number)
                )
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
            history.append(attempt)
            return attempt

    def history(self, message_id: str) -> tuple[DeliveryAttempt, ...]:
        """Return an immutable snapshot of one message's delivery attempts."""
        if not isinstance(message_id, str):
            raise TypeError("message_id must be a string")
        if not message_id.strip():
            raise ValueError("message_id must be a non-empty string")
        with self._lock:
            return tuple(self.attempts.get(message_id, ()))

    def due(self, now: datetime) -> list[str]:
        if not isinstance(now, datetime):
            raise TypeError("now must be a datetime value")
        with self._lock:
            result = []
            for message_id, history in self.attempts.items():
                latest = history[-1]
                if latest.next_attempt_at is None:
                    continue
                if _is_aware(latest.next_attempt_at) != _is_aware(now):
                    raise ValueError(
                        "now and retry timestamps must use compatible timezones"
                    )
                if latest.expires_at is not None:
                    if _is_aware(latest.expires_at) != _is_aware(now):
                        raise ValueError(
                            "now and expiry timestamps must use compatible timezones"
                        )
                    if now >= latest.expires_at:
                        continue
                if latest.next_attempt_at <= now:
                    result.append(message_id)
            return result
