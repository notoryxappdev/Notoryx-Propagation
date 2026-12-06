from dataclasses import dataclass, field
from datetime import datetime
from .models import PropagationEnvelope

@dataclass
class PropagationEngine:
    seen: set[str] = field(default_factory=set)
    max_payload_bytes: int = 165

    def admit(self, envelope: PropagationEnvelope, now: datetime) -> tuple[bool, str]:
        if not envelope.message_id.strip():
            return False, "missing-message-id"
        if envelope.expired(now):
            return False, "expired"
        if envelope.hop_limit <= 0:
            return False, "hop-budget-exhausted"
        if len(envelope.payload) > self.max_payload_bytes:
            return False, "payload-too-large"
        if envelope.message_id in self.seen:
            return False, "duplicate"
        self.seen.add(envelope.message_id)
        return True, "accepted"

    def next_hop(self, envelope: PropagationEnvelope) -> PropagationEnvelope:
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
