# Delivery claims and leases

`SQLiteDeliveryClaims` stops two workers from sending the same message at the same
time. A worker claims a message for a lease period, sends, then releases the claim.
If the worker stops without releasing, the message is blocked only until the lease runs
out; after that any worker can claim it again.

```python
from datetime import datetime, timedelta, timezone
from notoryx_propagation import ClaimLostError, DeliverySelector, SQLiteDeliveryClaims

lease = timedelta(seconds=30)
with SQLiteDeliveryClaims("node.sqlite3") as claims:
    now = datetime.now(timezone.utc)
    selector = DeliverySelector(spool, retries, journal, claims=claims)
    candidates = selector.select(now, limit=10).candidates
    won = claims.claim_many([c.message_id for c in candidates], "worker-1", now, lease)
    for candidate, claim in zip(candidates, won):
        if claim is None:
            continue                      # another worker got it first
        try:
            claims.verify(claim, datetime.now(timezone.utc))
            send(candidate.envelope, fencing_token=claim.token)
        finally:
            claims.release(claim)
```

## Rules

- At most one unexpired claim per message. `claim` returns `None` while one exists,
  even for the worker that holds it; that worker uses `renew`.
- A lease counts as expired once `now >= lease_expires_at`. An expired claim can be
  taken over by anyone.
- Each claim gets a `token` from a counter that only increases, across all messages and
  restarts. A stale holder's token never matches a newer claim, so `renew`, `verify` and
  `release` with an old claim fail (`ClaimLostError`, or `False` from `release`). The
  token can be passed to a transport as a fencing token.
- `release` still works after the lease ran out, as long as nobody has claimed the
  message since.
- `claim_many` claims several messages in one transaction and returns one result per ID,
  in order. If anything fails, none are claimed.
- Every change runs in one `BEGIN IMMEDIATE` transaction, so threads and processes
  sharing the file cannot both win a message.
- Times must be timezone-aware; stored and returned times are UTC.

## Finding stuck work

- `active(now)`: unexpired claims, oldest first.
- `abandoned(now)`: claims whose lease ran out without a release, usually from a worker
  that stopped mid-delivery. Recovering them (and the journal state they left behind) is
  the job of the maintenance worker.

## With selection

Passing `claims=` to `DeliverySelector` skips messages someone currently holds (reason
`claimed`). Selection still only reads, so a worker must claim candidates before sending.
