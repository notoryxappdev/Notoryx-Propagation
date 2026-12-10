# Delivery candidate selection

`DeliverySelector` decides which spooled messages are ready for a delivery attempt
right now. It only reads; it does not send, claim or change anything.

```python
from datetime import datetime, timezone
from notoryx_propagation import DeliverySelector

selector = DeliverySelector(spool, retries=retry_queue, states=journal)
result = selector.select(datetime.now(timezone.utc), limit=10)
for candidate in result.candidates:
    send(candidate.envelope, attempt=candidate.attempt)
print(result.skipped)   # {"in_flight": ("m7",), "retry_not_due": ("m3",)}
```

## Rules

A message is a candidate when it is in the spool and not expired, and:

| Check | Candidate | Skipped as |
| --- | --- | --- |
| Forwarding state | `queued` or `retry_wait` | `not_ready` (`received`, `validated`), `in_flight` (`forwarding`), `final` (`delivered`, `expired`, `rejected`, `failed`), `untracked` (never started) |
| Claims | nobody holds an unexpired claim | `claimed` |
| Retry schedule | no attempts yet, or next retry is due | `retry_not_due`, `retries_exhausted` (terminal outcome or attempts used up) |

The state, claim and retry checks are each optional: leave out `states`, `claims` or
`retries` to skip that check. `candidate.attempt` is the number the next attempt will have (1 for a first
attempt).

Candidates keep spool order (oldest first). `limit` caps the number of candidates;
skipped messages do not count toward it. Each `select` reads the whole pending part of
the spool, which is fine for alpha-sized queues.

## Works with

The spool needs `pending(now)`, the retry schedule `history(message_id)` and `due(now)`,
the state source `state(message_id)`, and the claim source `holder(message_id, now)`. The SQLite spool, retry queue and journal fit,
and so do the in-memory `RetryQueue` and `ForwardingLifecycle`.

## Claims

Selection does not reserve a message. Skipping claimed messages narrows the race, but
two workers can still pick the same unclaimed message at the same moment, so claim each
candidate before sending. See `docs/claims.md`.
