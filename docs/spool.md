# Message spool

`SQLiteMessageSpool` keeps envelopes on disk until they are delivered or expire, so
a restart does not lose messages that were accepted but not yet forwarded.

```python
from datetime import datetime, timezone
from notoryx_propagation import SQLiteMessageSpool

with SQLiteMessageSpool("spool.sqlite3") as spool:
    spool.put(envelope)                 # False if the message ID is already spooled
    now = datetime.now(timezone.utc)
    for queued in spool.pending(now, limit=10):
        ...                             # hand to a transport adapter
        spool.acknowledge(queued.message_id)
    spool.remove_expired(now)           # returns the IDs it removed
```

## Rules

- One row per message ID. A second `put` with the same ID is ignored and the first
  copy is kept. After `acknowledge`, the ID can be spooled again; use the seen store
  to stop re-admission.
- `pending` returns unexpired envelopes in the order they were first spooled.
- An envelope counts as expired once `now >= expires_at`, the same rule as
  `PropagationEnvelope.expired`.
- Envelope times and `now` must be timezone-aware. Expiry is compared in UTC, so
  different offsets work. Naive times are refused because they have no fixed meaning
  after a restart.
- Envelopes are stored in the versioned JSON format from `serialization.py`. A row
  that no longer decodes raises `ValueError` rather than being skipped.
- `expired_ids(now)` lists expired envelopes without removing them, so a caller
  can record the expiry elsewhere before deleting.
- `remove_expired` deletes and reports in one statement (`DELETE ... RETURNING`,
  SQLite 3.35 or newer), so another handle on the same file cannot slip a row
  between the two.

## Limits

The spool does not track forwarding state or retry timing; those belong to the
forwarding journal and retry scheduler. Several handles may share one database
file. There is no size cap; run `remove_expired` regularly.
