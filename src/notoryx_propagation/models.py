from dataclasses import dataclass
from datetime import datetime

@dataclass(frozen=True)
class PropagationEnvelope:
    message_id: str
    origin: str
    destination: str | None
    payload: bytes
    created_at: datetime
    expires_at: datetime
    hop_limit: int
    protocol: str

    def expired(self, now: datetime) -> bool:
        return now >= self.expires_at
