from dataclasses import dataclass
from threading import RLock
from typing import Protocol, runtime_checkable

from .models import PropagationEnvelope


@dataclass(frozen=True)
class AdapterCapabilities:
    """Declared limits and features; values must be supplied by each adapter."""

    max_payload_bytes: int
    supports_broadcast: bool = False
    supports_acknowledgements: bool = False

    def __post_init__(self) -> None:
        if isinstance(self.max_payload_bytes, bool) or not isinstance(
            self.max_payload_bytes, int
        ):
            raise TypeError("max_payload_bytes must be an integer")
        if self.max_payload_bytes < 0:
            raise ValueError("max_payload_bytes cannot be negative")
        if not isinstance(self.supports_broadcast, bool) or not isinstance(
            self.supports_acknowledgements, bool
        ):
            raise TypeError("capability flags must be booleans")


@dataclass(frozen=True)
class SendResult:
    accepted: bool
    transport_message_id: str | None = None
    reason: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.accepted, bool):
            raise TypeError("accepted must be a boolean")
        if self.transport_message_id is not None:
            if not isinstance(self.transport_message_id, str):
                raise TypeError("transport_message_id must be a string or None")
            if not self.transport_message_id.strip():
                raise ValueError("transport_message_id cannot be empty")
        if self.reason is not None:
            if not isinstance(self.reason, str):
                raise TypeError("reason must be a string or None")
            if not self.reason.strip():
                raise ValueError("reason cannot be empty")


@runtime_checkable
class TransportAdapter(Protocol):
    """Contract for a protocol-specific transport implementation.

    Implementations must document their own wire format and delivery semantics.
    Registering an adapter does not imply interoperability or certification.
    """

    @property
    def protocol_name(self) -> str: ...

    @property
    def capabilities(self) -> AdapterCapabilities: ...

    def send(self, envelope: PropagationEnvelope) -> SendResult: ...


class AdapterRegistry:
    """Explicit registry; no protocol is enabled until an adapter is registered."""

    def __init__(self) -> None:
        self._adapters: dict[str, TransportAdapter] = {}
        self._lock = RLock()

    def register(self, adapter: TransportAdapter) -> None:
        name = getattr(adapter, "protocol_name", None)
        if not isinstance(name, str):
            raise TypeError("adapter protocol_name must be a string")
        if not name.strip():
            raise ValueError("adapter protocol_name must be a non-empty string")
        capabilities = getattr(adapter, "capabilities", None)
        if not isinstance(capabilities, AdapterCapabilities):
            raise TypeError("adapter capabilities must be AdapterCapabilities")
        if not callable(getattr(adapter, "send", None)):
            raise TypeError("adapter must implement send(envelope)")
        key = name.strip().lower()
        with self._lock:
            if key in self._adapters:
                raise ValueError(f"adapter already registered: {key}")
            self._adapters[key] = adapter

    def get(self, protocol_name: str) -> TransportAdapter:
        if not isinstance(protocol_name, str):
            raise TypeError("protocol_name must be a string")
        if not protocol_name.strip():
            raise ValueError("protocol_name must be a non-empty string")
        key = protocol_name.strip().lower()
        with self._lock:
            try:
                return self._adapters[key]
            except KeyError as exc:
                raise LookupError(f"no adapter registered for {protocol_name}") from exc

    def send(self, envelope: PropagationEnvelope) -> SendResult:
        """Dispatch through the explicitly registered adapter for the envelope.

        Policy rejections are returned as unsuccessful results; unknown protocols
        remain configuration errors and raise LookupError.
        """
        if not isinstance(envelope, PropagationEnvelope):
            raise TypeError("envelope must be a PropagationEnvelope")
        adapter = self.get(envelope.protocol)
        capabilities = adapter.capabilities
        if not isinstance(capabilities, AdapterCapabilities):
            raise TypeError("adapter capabilities must be AdapterCapabilities")
        if len(envelope.payload) > capabilities.max_payload_bytes:
            return SendResult(
                False,
                reason=(
                    f"payload-too-large: {len(envelope.payload)} bytes exceeds "
                    f"{capabilities.max_payload_bytes}-byte adapter limit"
                ),
            )
        if envelope.destination is None and not capabilities.supports_broadcast:
            return SendResult(False, reason="broadcast-not-supported")
        result = adapter.send(envelope)
        if not isinstance(result, SendResult):
            raise TypeError("adapter send() must return a SendResult")
        return result

    def names(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._adapters))
