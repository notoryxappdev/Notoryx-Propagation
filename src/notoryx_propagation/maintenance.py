from dataclasses import dataclass
from datetime import datetime
from typing import Protocol, runtime_checkable

from .lifecycle import ForwardingState, StateTransition


EXPIRY_REASON = "expired during maintenance"


@runtime_checkable
class ExpiringStore(Protocol):
    """A store that can list and remove messages that expired by a given time."""

    def expired_ids(self, now: datetime) -> tuple[str, ...]: ...

    def remove_expired(self, now: datetime) -> tuple[str, ...]: ...


@runtime_checkable
class ForwardingStateMachine(Protocol):
    """The parts of a forwarding lifecycle or journal that maintenance uses."""

    def state(self, message_id: str) -> ForwardingState | None: ...

    def transition(
        self, message_id: str, target: ForwardingState, reason: str | None = None
    ) -> StateTransition: ...


@dataclass(frozen=True)
class MaintenanceReport:
    """What one maintenance pass did. All IDs are sorted."""

    now: datetime
    expired: tuple[str, ...]
    marked_expired: tuple[str, ...]
    already_final: tuple[str, ...]
    untracked: tuple[str, ...]
    removed: dict[str, tuple[str, ...]]

    @property
    def removed_count(self) -> int:
        return sum(len(ids) for ids in self.removed.values())


class ExpiryMaintenance:
    """Expires messages across the spool, retry queue and forwarding journal.

    One pass, for a given time `now`:

    1. Ask every store which messages expired by `now`, without removing them.
    2. Move each of those messages to EXPIRED in the forwarding state machine,
       unless it is already in a final state or was never tracked there.
    3. Remove the expired messages from every store.
    4. Mark any message removed in step 3 but missing from step 1 (for example
       one spooled after step 1 that was already expired).

    The journal is updated before anything is deleted, so a crash part way
    through leaves the expired messages in the stores, and the next pass
    finishes the job. Running a pass twice with the same `now` is harmless.

    Stores are given by name, e.g. {"spool": spool, "retries": retry_queue}.
    """

    def __init__(
        self,
        stores: dict[str, ExpiringStore],
        lifecycle: ForwardingStateMachine | None = None,
        reason: str = EXPIRY_REASON,
    ) -> None:
        if not isinstance(stores, dict):
            raise TypeError("stores must be a dict of name to store")
        for name, store in stores.items():
            if not isinstance(name, str) or not name.strip():
                raise ValueError("store names must be non-empty strings")
            if not isinstance(store, ExpiringStore):
                raise TypeError(
                    f"store {name!r} must provide expired_ids(now) and remove_expired(now)"
                )
        if lifecycle is not None and not isinstance(lifecycle, ForwardingStateMachine):
            raise TypeError("lifecycle must provide state() and transition()")
        if not stores and lifecycle is None:
            raise ValueError("maintenance needs at least one store or a lifecycle")
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError("reason must be a non-empty string")
        self._stores = dict(stores)
        self._lifecycle = lifecycle
        self._reason = reason

    def run(self, now: datetime) -> MaintenanceReport:
        if not isinstance(now, datetime):
            raise TypeError("now must be a datetime value")

        found: set[str] = set()
        for store in self._stores.values():
            found.update(store.expired_ids(now))

        marked: set[str] = set()
        final: set[str] = set()
        untracked: set[str] = set()
        self._mark(found, marked, final, untracked)

        removed: dict[str, tuple[str, ...]] = {}
        for name, store in self._stores.items():
            removed[name] = tuple(sorted(store.remove_expired(now)))

        late = set().union(*removed.values()) - found
        self._mark(late, marked, final, untracked)

        return MaintenanceReport(
            now=now,
            expired=tuple(sorted(found | late)),
            marked_expired=tuple(sorted(marked)),
            already_final=tuple(sorted(final)),
            untracked=tuple(sorted(untracked)),
            removed=removed,
        )

    def _mark(
        self,
        message_ids: set[str],
        marked: set[str],
        final: set[str],
        untracked: set[str],
    ) -> None:
        if self._lifecycle is None:
            return
        for message_id in sorted(message_ids):
            state = self._lifecycle.state(message_id)
            if state is None:
                untracked.add(message_id)
                continue
            if _is_final(state):
                final.add(message_id)
                continue
            try:
                self._lifecycle.transition(
                    message_id, ForwardingState.EXPIRED, self._reason
                )
            except ValueError:
                # Another worker may have finished the message since we read its
                # state. Anything else is a real error.
                if _is_final(self._lifecycle.state(message_id)):
                    final.add(message_id)
                    continue
                raise
            marked.add(message_id)


_FINAL_STATES = frozenset(
    {
        ForwardingState.DELIVERED,
        ForwardingState.EXPIRED,
        ForwardingState.REJECTED,
        ForwardingState.FAILED,
    }
)


def _is_final(state: ForwardingState | None) -> bool:
    return state in _FINAL_STATES
