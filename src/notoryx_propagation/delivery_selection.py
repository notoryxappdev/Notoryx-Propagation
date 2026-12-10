from dataclasses import dataclass
from datetime import datetime
from typing import Protocol, Sequence, runtime_checkable

from .lifecycle import ForwardingState
from .models import PropagationEnvelope
from .retry import DeliveryAttempt


SKIP_NOT_READY = "not_ready"
SKIP_IN_FLIGHT = "in_flight"
SKIP_FINAL = "final"
SKIP_UNTRACKED = "untracked"
SKIP_RETRY_NOT_DUE = "retry_not_due"
SKIP_RETRIES_EXHAUSTED = "retries_exhausted"
SKIP_CLAIMED = "claimed"

SKIP_REASONS = (
    SKIP_NOT_READY,
    SKIP_IN_FLIGHT,
    SKIP_FINAL,
    SKIP_UNTRACKED,
    SKIP_CLAIMED,
    SKIP_RETRY_NOT_DUE,
    SKIP_RETRIES_EXHAUSTED,
)

_READY_STATES = frozenset({ForwardingState.QUEUED, ForwardingState.RETRY_WAIT})
_EARLY_STATES = frozenset({ForwardingState.RECEIVED, ForwardingState.VALIDATED})
_FINAL_STATES = frozenset(
    {
        ForwardingState.DELIVERED,
        ForwardingState.EXPIRED,
        ForwardingState.REJECTED,
        ForwardingState.FAILED,
    }
)


@runtime_checkable
class PendingSource(Protocol):
    """Where unexpired envelopes come from, oldest first (the message spool)."""

    def pending(self, now: datetime) -> Sequence[PropagationEnvelope]: ...


@runtime_checkable
class RetrySchedule(Protocol):
    """Retry history and timing (the in-memory or SQLite retry queue)."""

    def history(self, message_id: str) -> tuple[DeliveryAttempt, ...]: ...

    def due(self, now: datetime) -> list[str]: ...


@runtime_checkable
class StateSource(Protocol):
    """Forwarding state lookups (the in-memory lifecycle or the journal)."""

    def state(self, message_id: str) -> ForwardingState | None: ...


@runtime_checkable
class ClaimSource(Protocol):
    """Unexpired delivery claims (the SQLite delivery claims store)."""

    def holder(self, message_id: str, now: datetime) -> object | None: ...


@dataclass(frozen=True)
class DeliveryCandidate:
    """A message that may be handed to a transport now."""

    envelope: PropagationEnvelope
    attempt: int
    state: ForwardingState | None

    @property
    def message_id(self) -> str:
        return self.envelope.message_id


@dataclass(frozen=True)
class SelectionResult:
    """Candidates in spool order, and skipped message IDs grouped by reason."""

    now: datetime
    candidates: tuple[DeliveryCandidate, ...]
    skipped: dict[str, tuple[str, ...]]

    @property
    def message_ids(self) -> tuple[str, ...]:
        return tuple(candidate.message_id for candidate in self.candidates)


class DeliverySelector:
    """Chooses which spooled messages are ready for a delivery attempt.

    A spooled, unexpired message is a candidate when:

    - the forwarding state (if a state source is given) is QUEUED or
      RETRY_WAIT. RECEIVED and VALIDATED messages are not ready yet,
      FORWARDING ones are already in flight, final ones are done, and messages
      the state source has never seen are skipped as untracked;
    - no worker holds an unexpired claim on it (if a claim source is given);
    - the retry schedule (if given) has no attempts for it yet, or its next
      retry is due. A message with attempts but no retry scheduled (terminal
      outcome or attempts used up) is skipped.

    Candidates keep spool order. Selection only reads: skipping claimed
    messages narrows the race, but a worker must still claim each candidate
    (for example with SQLiteDeliveryClaims.claim_many) before sending.
    """

    def __init__(
        self,
        spool: PendingSource,
        retries: RetrySchedule | None = None,
        states: StateSource | None = None,
        claims: ClaimSource | None = None,
    ) -> None:
        if not isinstance(spool, PendingSource):
            raise TypeError("spool must provide pending(now)")
        if retries is not None and not isinstance(retries, RetrySchedule):
            raise TypeError("retries must provide history(message_id) and due(now)")
        if states is not None and not isinstance(states, StateSource):
            raise TypeError("states must provide state(message_id)")
        if claims is not None and not isinstance(claims, ClaimSource):
            raise TypeError("claims must provide holder(message_id, now)")
        self._spool = spool
        self._retries = retries
        self._states = states
        self._claims = claims

    def select(self, now: datetime, limit: int | None = None) -> SelectionResult:
        if not isinstance(now, datetime):
            raise TypeError("now must be a datetime value")
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int):
                raise TypeError("limit must be an integer or None")
            if limit < 1:
                raise ValueError("limit must be at least 1")

        pending = self._spool.pending(now)
        due = set(self._retries.due(now)) if self._retries is not None else set()
        candidates: list[DeliveryCandidate] = []
        skipped: dict[str, list[str]] = {reason: [] for reason in SKIP_REASONS}

        for envelope in pending:
            if limit is not None and len(candidates) >= limit:
                break
            message_id = envelope.message_id

            state = None
            if self._states is not None:
                state = self._states.state(message_id)
                reason = _state_skip_reason(state)
                if reason is not None:
                    skipped[reason].append(message_id)
                    continue

            if self._claims is not None and self._claims.holder(message_id, now) is not None:
                skipped[SKIP_CLAIMED].append(message_id)
                continue

            attempt = 1
            if self._retries is not None:
                history = self._retries.history(message_id)
                if history:
                    if message_id not in due:
                        latest = history[-1]
                        reason = (
                            SKIP_RETRY_NOT_DUE
                            if latest.next_attempt_at is not None
                            else SKIP_RETRIES_EXHAUSTED
                        )
                        skipped[reason].append(message_id)
                        continue
                    attempt = len(history) + 1

            candidates.append(DeliveryCandidate(envelope, attempt, state))

        return SelectionResult(
            now=now,
            candidates=tuple(candidates),
            skipped={reason: tuple(ids) for reason, ids in skipped.items() if ids},
        )


def _state_skip_reason(state: ForwardingState | None) -> str | None:
    if state is None:
        return SKIP_UNTRACKED
    if state in _READY_STATES:
        return None
    if state in _EARLY_STATES:
        return SKIP_NOT_READY
    if state is ForwardingState.FORWARDING:
        return SKIP_IN_FLIGHT
    if state in _FINAL_STATES:
        return SKIP_FINAL
    raise ValueError(f"unknown forwarding state: {state!r}")
