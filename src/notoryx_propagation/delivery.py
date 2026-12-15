from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable, Protocol, runtime_checkable

from .adapters import SendResult
from .claims import ClaimLostError, DeliveryClaim, SQLiteDeliveryClaims
from .delivery_selection import DeliverySelector
from .journal import SQLiteForwardingJournal
from .lifecycle import ForwardingState
from .metrics import PropagationMetrics
from .models import PropagationEnvelope
from .persistent_retry import SQLiteRetryQueue
from .spool import SQLiteMessageSpool


S = ForwardingState

OUTCOME_DELIVERED = "delivered"
OUTCOME_RETRY = "retry"
OUTCOME_FAILED = "failed"
OUTCOME_EXPIRED = "expired"
OUTCOME_LOST_BEFORE_SEND = "lost_before_send"
OUTCOME_LOST_AFTER_SEND = "lost_after_send"
OUTCOME_STALE = "stale"

PERMANENT_REASON_PREFIXES = ("payload-too-large", "broadcast-not-supported")


@runtime_checkable
class Sender(Protocol):
    """Anything that sends an envelope, such as AdapterRegistry."""

    def send(self, envelope: PropagationEnvelope) -> SendResult: ...


def default_is_permanent(result: SendResult) -> bool:
    """Registry policy refusals cannot succeed on retry; anything else might."""
    reason = result.reason or ""
    return reason.startswith(PERMANENT_REASON_PREFIXES)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class DeliveryOutcome:
    """What happened to one claimed message during a run."""

    message_id: str
    outcome: str
    attempt: int | None = None
    claim_token: int | None = None
    reason: str | None = None
    transport_message_id: str | None = None


@dataclass(frozen=True)
class DeliveryRunReport:
    started_at: datetime
    outcomes: tuple[DeliveryOutcome, ...]
    claimed_elsewhere: tuple[str, ...]
    skipped: dict[str, tuple[str, ...]]

    def by_outcome(self, outcome: str) -> tuple[str, ...]:
        return tuple(o.message_id for o in self.outcomes if o.outcome == outcome)


class DurableDeliveryEngine:
    """Delivers spooled messages with claims, retries and a durable journal.

    One `run_once` call:

    1. selects ready messages (queued, or retry due; not claimed elsewhere),
    2. claims them in one transaction,
    3. for each won claim: checks the claim is still held, moves the message
       to FORWARDING, and sends it,
    4. checks the claim again, records the attempt in the retry queue, moves
       the message to DELIVERED, RETRY_WAIT, FAILED or EXPIRED, removes
       finished messages from the spool, and releases the claim.

    The lease must be longer than one send. If a claim is lost before the send
    the message is left alone; if it is lost after the send nothing is
    recorded, because another worker now owns the message (the claim token can
    be used by transports to reject the stale send).

    A storage error stops the run with the claim still held; the lease runs
    out and the message can be recovered later. An exception from the sender
    counts as a failed, retryable attempt.
    """

    def __init__(
        self,
        *,
        spool: SQLiteMessageSpool,
        retries: SQLiteRetryQueue,
        journal: SQLiteForwardingJournal,
        claims: SQLiteDeliveryClaims,
        sender: Sender,
        worker_id: str,
        lease: timedelta = timedelta(seconds=30),
        clock: Callable[[], datetime] = _utc_now,
        is_permanent: Callable[[SendResult], bool] = default_is_permanent,
        metrics: PropagationMetrics | None = None,
    ) -> None:
        checks = (
            (spool, SQLiteMessageSpool, "spool"),
            (retries, SQLiteRetryQueue, "retries"),
            (journal, SQLiteForwardingJournal, "journal"),
            (claims, SQLiteDeliveryClaims, "claims"),
        )
        for value, kind, name in checks:
            if not isinstance(value, kind):
                raise TypeError(f"{name} must be a {kind.__name__}")
        if not isinstance(sender, Sender):
            raise TypeError("sender must provide send(envelope)")
        if not isinstance(worker_id, str) or not worker_id.strip():
            raise ValueError("worker_id must be a non-empty string")
        if not isinstance(lease, timedelta):
            raise TypeError("lease must be a timedelta")
        if lease <= timedelta(0):
            raise ValueError("lease must be positive")
        if not callable(clock) or not callable(is_permanent):
            raise TypeError("clock and is_permanent must be callable")
        if metrics is not None and not isinstance(metrics, PropagationMetrics):
            raise TypeError("metrics must be a PropagationMetrics instance or None")
        self.spool = spool
        self.retries = retries
        self.journal = journal
        self.claims = claims
        self.sender = sender
        self.worker_id = worker_id
        self.lease = lease
        self._clock = clock
        self._is_permanent = is_permanent
        self._metrics = metrics
        self._selector = DeliverySelector(spool, retries, journal, claims=claims)

    def _now(self) -> datetime:
        now = self._clock()
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("clock must return timezone-aware datetimes")
        return now

    def enqueue(self, envelope: PropagationEnvelope) -> ForwardingState:
        """Spool an admitted envelope and move it to QUEUED.

        Safe to call again after a crash part way: each step is skipped if it
        already happened. Returns the message's state afterwards (a message
        already past QUEUED is left as it is).
        """
        if not isinstance(envelope, PropagationEnvelope):
            raise TypeError("envelope must be a PropagationEnvelope")
        message_id = envelope.message_id
        state = self.journal.state(message_id)
        if state in (None, S.RECEIVED, S.VALIDATED):
            self.spool.put(envelope)
        if state is None:
            self.journal.start(message_id)
            state = S.RECEIVED
        if state is S.RECEIVED:
            self.journal.transition(message_id, S.VALIDATED)
            state = S.VALIDATED
        if state is S.VALIDATED:
            self.journal.transition(message_id, S.QUEUED)
            state = S.QUEUED
        return state

    def run_once(self, limit: int = 10) -> DeliveryRunReport:
        started = self._now()
        selection = self._selector.select(started, limit=limit)
        candidates = selection.candidates
        won = self.claims.claim_many(
            [c.message_id for c in candidates], self.worker_id, started, self.lease
        )
        outcomes = []
        elsewhere = []
        for candidate, claim in zip(candidates, won):
            if claim is None:
                elsewhere.append(candidate.message_id)
                continue
            outcomes.append(self._deliver(candidate.envelope, claim))
        return DeliveryRunReport(
            started_at=started,
            outcomes=tuple(outcomes),
            claimed_elsewhere=tuple(elsewhere),
            skipped=selection.skipped,
        )

    def _deliver(self, envelope: PropagationEnvelope, claim: DeliveryClaim) -> DeliveryOutcome:
        message_id = envelope.message_id
        try:
            self.claims.verify(claim, self._now())
        except ClaimLostError as exc:
            return DeliveryOutcome(
                message_id, OUTCOME_LOST_BEFORE_SEND, claim_token=claim.token, reason=str(exc)
            )

        state = self.journal.state(message_id)
        if state not in (S.QUEUED, S.RETRY_WAIT):
            # Changed between selection and claim (for example finished by
            # another worker whose claim was released in between).
            self.claims.release(claim)
            return DeliveryOutcome(
                message_id,
                OUTCOME_STALE,
                claim_token=claim.token,
                reason=f"state is {state.value if state else 'untracked'}",
            )
        if state is S.RETRY_WAIT:
            self.journal.transition(message_id, S.QUEUED, "retry due")
        self.journal.transition(message_id, S.FORWARDING, f"claim {claim.token}")

        try:
            result = self.sender.send(envelope)
            if not isinstance(result, SendResult):
                raise TypeError("sender must return a SendResult")
        except Exception as exc:  # the transport failed, not our bookkeeping
            result = SendResult(False, reason=f"sender-error: {type(exc).__name__}: {exc}")

        finished_at = self._now()
        try:
            self.claims.verify(claim, finished_at)
        except ClaimLostError as exc:
            return DeliveryOutcome(
                message_id,
                OUTCOME_LOST_AFTER_SEND,
                claim_token=claim.token,
                reason=str(exc),
                transport_message_id=result.transport_message_id,
            )

        if result.accepted:
            attempt = self.retries.record(envelope, finished_at, "delivered")
            self.journal.transition(message_id, S.DELIVERED, result.reason)
            self.spool.acknowledge(message_id)
            outcome = OUTCOME_DELIVERED
        else:
            reason = result.reason or "not accepted"
            if self._is_permanent(result):
                attempt = self.retries.record(envelope, finished_at, "failed")
            else:
                attempt = self.retries.record(envelope, finished_at, f"not-accepted: {reason}")
            if attempt.next_attempt_at is not None:
                self.journal.transition(message_id, S.RETRY_WAIT, reason)
                outcome = OUTCOME_RETRY
            elif attempt.outcome == "failed" or attempt.attempt >= self.retries.policy.max_attempts:
                self.journal.transition(message_id, S.FAILED, reason)
                self.spool.acknowledge(message_id)
                outcome = OUTCOME_FAILED
            else:
                # Retryable, but the next try would land at or after expiry.
                self.journal.transition(message_id, S.EXPIRED, reason)
                self.spool.acknowledge(message_id)
                outcome = OUTCOME_EXPIRED

        self.claims.release(claim)
        if self._metrics is not None:
            self._metrics.record_delivery(outcome)
        return DeliveryOutcome(
            message_id,
            outcome,
            attempt=attempt.attempt,
            claim_token=claim.token,
            reason=result.reason,
            transport_message_id=result.transport_message_id,
        )
