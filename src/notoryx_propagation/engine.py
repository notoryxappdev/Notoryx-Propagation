from dataclasses import dataclass, field
from datetime import datetime
from threading import Lock

from .metrics import PropagationMetrics
from .models import PropagationEnvelope
from .storage import SQLiteSeenStore


@dataclass
class PropagationEngine:
    seen: set[str] = field(default_factory=set)
    max_payload_bytes: int = 165
    seen_store: SQLiteSeenStore | None = None
    metrics: PropagationMetrics | None = None
    _lock: Lock = field(default_factory=Lock, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if isinstance(self.max_payload_bytes, bool) or not isinstance(
            self.max_payload_bytes, int
        ):
            raise TypeError("max_payload_bytes must be an integer")
        if self.max_payload_bytes < 0:
            raise ValueError("max_payload_bytes cannot be negative")
        if not isinstance(self.seen, set):
            raise TypeError("seen must be a set of message IDs")
        if any(not isinstance(item, str) for item in self.seen):
            raise TypeError("seen must contain only string message IDs")
        if any(not item.strip() for item in self.seen):
            raise ValueError("seen must contain only non-empty string message IDs")
        if self.seen_store is not None and not isinstance(
            self.seen_store, SQLiteSeenStore
        ):
            raise TypeError("seen_store must be a SQLiteSeenStore instance or None")
        if self.metrics is not None and not isinstance(
            self.metrics, PropagationMetrics
        ):
            raise TypeError("metrics must be a PropagationMetrics instance or None")

    def _result(self, accepted: bool, reason: str) -> tuple[bool, str]:
        if self.metrics is not None:
            self.metrics.record_admission(reason)
        return accepted, reason

    def admit(self, envelope: PropagationEnvelope, now: datetime) -> tuple[bool, str]:
        if not isinstance(envelope, PropagationEnvelope):
            return self._result(False, "invalid-envelope")
        if envelope.expired(now):
            return self._result(False, "expired")
        if envelope.hop_limit <= 0:
            return self._result(False, "hop-budget-exhausted")
        if len(envelope.payload) > self.max_payload_bytes:
            return self._result(False, "payload-too-large")

        if self.seen_store is not None:
            if not self.seen_store.claim(envelope.message_id):
                return self._result(False, "duplicate")
        else:
            # Membership and insertion are atomic for in-memory deployments.
            with self._lock:
                if envelope.message_id in self.seen:
                    return self._result(False, "duplicate")
                self.seen.add(envelope.message_id)
        return self._result(True, "accepted")

    def next_hop(self, envelope: PropagationEnvelope) -> PropagationEnvelope:
        if not isinstance(envelope, PropagationEnvelope):
            raise TypeError("envelope must be a PropagationEnvelope")
        if envelope.hop_limit <= 0:
            raise ValueError("hop budget exhausted")
        return PropagationEnvelope(
            envelope.message_id,
            envelope.origin,
            envelope.destination,
            envelope.payload,
            envelope.created_at,
            envelope.expires_at,
            envelope.hop_limit - 1,
            envelope.protocol,
        )
