from collections import Counter
from threading import Lock


class PropagationMetrics:
    """Thread-safe, dependency-free counters for propagation outcomes."""

    _ADMISSION_OUTCOMES = frozenset({
        "accepted",
        "invalid-envelope",
        "expired",
        "hop-budget-exhausted",
        "payload-too-large",
        "duplicate",
    })
    _DELIVERY_OUTCOMES = frozenset({"delivered", "retry", "failed", "expired"})

    def __init__(self) -> None:
        self._lock = Lock()
        self._admission: Counter[str] = Counter()
        self._delivery: Counter[str] = Counter()

    @staticmethod
    def _validate_outcome(outcome: str) -> None:
        if not isinstance(outcome, str):
            raise TypeError("outcome must be a string")
        if not outcome.strip():
            raise ValueError("outcome must be a non-empty string")

    def record_admission(self, outcome: str) -> None:
        self._validate_outcome(outcome)
        if outcome not in self._ADMISSION_OUTCOMES:
            raise ValueError(f"unknown admission outcome: {outcome}")
        with self._lock:
            self._admission[outcome] += 1

    def record_delivery(self, outcome: str) -> None:
        self._validate_outcome(outcome)
        if outcome not in self._DELIVERY_OUTCOMES:
            raise ValueError(f"unknown delivery outcome: {outcome}")
        with self._lock:
            self._delivery[outcome] += 1

    def snapshot(self) -> dict[str, dict[str, int]]:
        """Return detached dictionaries; callers cannot mutate internal counters."""
        with self._lock:
            return {
                "admission": dict(self._admission),
                "delivery": dict(self._delivery),
            }

    def reset(self) -> None:
        with self._lock:
            self._admission.clear()
            self._delivery.clear()
