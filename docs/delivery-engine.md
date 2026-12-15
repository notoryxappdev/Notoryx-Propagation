# Durable delivery engine

`DurableDeliveryEngine` ties the spool, retry queue, forwarding journal and delivery
claims together into one delivery loop. All four can share one SQLite file.

```python
from datetime import timedelta
from notoryx_propagation import (
    AdapterRegistry, DurableDeliveryEngine, RetryPolicy, SQLiteDeliveryClaims,
    SQLiteForwardingJournal, SQLiteMessageSpool, SQLiteRetryQueue,
)

db = "node.sqlite3"
engine = DurableDeliveryEngine(
    spool=SQLiteMessageSpool(db),
    retries=SQLiteRetryQueue(db, RetryPolicy(max_attempts=5)),
    journal=SQLiteForwardingJournal(db),
    claims=SQLiteDeliveryClaims(db),
    sender=registry,            # AdapterRegistry, or anything with send(envelope)
    worker_id="worker-1",
    lease=timedelta(seconds=30),
)
engine.enqueue(envelope)        # after PropagationEngine.admit() accepted it
report = engine.run_once(limit=10)
```

`enqueue` spools the envelope as it will be sent (apply `next_hop` first if the hop
count should drop) and moves it to `queued`. It is safe to call again after a crash part
way: steps that already happened are skipped.

## One run

1. Select ready messages: queued, or a due retry, and not claimed by another worker.
2. Claim them in one transaction. Messages another worker claimed first are listed in
   `report.claimed_elsewhere`.
3. For each claim: check it is still held, move the message to `forwarding`, send.
4. Check the claim again, record the attempt, move the message on, and release the claim.

| Send result | Retry queue records | Journal | Spool |
| --- | --- | --- | --- |
| accepted | `delivered` | `delivered` | removed |
| refused, retry scheduled | `not-accepted: <reason>` | `retry_wait` | kept |
| refused permanently | `failed` | `failed` | removed |
| refused, attempts used up | `not-accepted: <reason>` | `failed` | removed |
| refused, next retry would be after expiry | `not-accepted: <reason>` | `expired` | removed |

Permanent refusals are the registry's policy refusals (`payload-too-large`,
`broadcast-not-supported`). Pass `is_permanent=` to use your own rule. An exception
raised by the sender, or a return value that is not a `SendResult`, counts as a
retryable refusal with reason `sender-error: ...`.

Other outcomes in the report:

- `lost_before_send`: the lease ran out before sending; nothing changed and the message
  is picked up again later.
- `lost_after_send`: the lease ran out during the send and another worker may own the
  message now, so nothing is recorded. The message may be sent twice; transports can use
  `claim_token` as a fencing token to drop the stale copy.
- `stale`: the message changed state between selection and claiming; the claim is
  released without sending.

## Leases and clocks

The lease must be longer than one send, including the adapter's own timeout. `clock`
must return timezone-aware times; tests pass a fake clock.

## Crashes

A storage error stops the run and leaves the claim in place; it runs out with the lease.
A crash can leave:

- a message in `forwarding` with an abandoned claim (crash during or right after a send),
- an abandoned claim whose retry history already shows the final attempt (crash between
  recording the attempt and updating the journal).

Neither blocks other messages. Finding and finishing them is the job of the
abandoned-claim recovery in the maintenance worker, the next planned step.

`PropagationMetrics.record_delivery` is called with `delivered`, `retry`, `failed` or
`expired` when a metrics object is passed.
