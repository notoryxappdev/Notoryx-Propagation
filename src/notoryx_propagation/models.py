from dataclasses import dataclass
from datetime import datetime


def _is_aware(value: datetime) -> bool:
    return value.tzinfo is not None and value.utcoffset() is not None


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

    def __post_init__(self) -> None:
        for name in ("message_id", "origin", "protocol"):
            value = getattr(self, name)
            if not isinstance(value, str):
                raise TypeError(f"{name} must be a string")
            if not value.strip():
                raise ValueError(f"{name} must be a non-empty string")
        if self.destination is not None:
            if not isinstance(self.destination, str):
                raise TypeError("destination must be a string or None")
            if not self.destination.strip():
                raise ValueError("destination must be None or a non-empty string")
        if not isinstance(self.payload, bytes):
            raise TypeError("payload must be bytes")
        if not isinstance(self.created_at, datetime) or not isinstance(
            self.expires_at, datetime
        ):
            raise TypeError("created_at and expires_at must be datetime values")
        if _is_aware(self.created_at) != _is_aware(self.expires_at):
            raise ValueError("created_at and expires_at must use compatible timezones")
        if self.expires_at <= self.created_at:
            raise ValueError("expires_at must be later than created_at")
        if isinstance(self.hop_limit, bool) or not isinstance(self.hop_limit, int):
            raise TypeError("hop_limit must be an integer")
        if self.hop_limit < 0:
            raise ValueError("hop_limit cannot be negative")

    def expired(self, now: datetime) -> bool:
        if not isinstance(now, datetime):
            raise TypeError("now must be a datetime value")
        if _is_aware(now) != _is_aware(self.expires_at):
            raise ValueError("now and expires_at must use compatible timezones")
        return now >= self.expires_at
