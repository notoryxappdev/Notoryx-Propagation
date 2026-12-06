from dataclasses import dataclass, field
from datetime import datetime, timedelta
from .models import PropagationEnvelope

@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 3
    base_delay_seconds: float = 5.0
    max_delay_seconds: float = 300.0

    def delay(self, attempt: int) -> float:
        if attempt < 1:
            raise ValueError("attempt must be positive")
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

    def record(self, envelope: PropagationEnvelope, now: datetime, outcome: str) -> DeliveryAttempt:
        history = self.attempts.setdefault(envelope.message_id, [])
        attempt_number = len(history) + 1
        retry_at = None
        if outcome != "delivered" and attempt_number < self.policy.max_attempts:
            retry_at = now + timedelta(seconds=self.policy.delay(attempt_number))
        attempt = DeliveryAttempt(envelope.message_id, attempt_number, now, retry_at, outcome)
        history.append(attempt)
        return attempt

    def due(self, now: datetime) -> list[str]:
        result = []
        for message_id, history in self.attempts.items():
            latest = history[-1]
            if latest.next_attempt_at is not None and latest.next_attempt_at <= now:
                result.append(message_id)
        return result
