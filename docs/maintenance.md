# Expiry maintenance

`ExpiryMaintenance` runs one expiry pass across the places a message can live:
stores that hold it (the spool, the retry queue) and the forwarding state machine
that tracks it.

```python
from datetime import datetime, timezone
from notoryx_propagation import ExpiryMaintenance

maintenance = ExpiryMaintenance({"spool": spool, "retries": retry_queue}, journal)
report = maintenance.run(datetime.now(timezone.utc))
print(report.marked_expired, report.removed)
```

## One pass

1. Ask every store which messages expired by `now` (`expired_ids`), without removing them.
2. Move each of those messages to `expired` in the state machine. Messages already in
   a final state (`delivered`, `expired`, `rejected`, `failed`) and messages the state
   machine never saw are left alone and listed in the report.
3. Remove the expired messages from every store (`remove_expired`).
4. Mark any message that step 3 removed but step 1 did not list, for example one
   spooled after step 1 that was already expired.

Marking comes before deleting. If the process stops part way, the expired messages are
still in the stores and the next pass finishes the job. Running a pass twice with the
same `now` changes nothing the second time.

If another worker finishes a message between the state read and the transition, the
message is reported as already final. Any other error from the state machine or a
store stops the pass and is raised.

## What it works with

Stores need `expired_ids(now)` and `remove_expired(now)`. The state machine needs
`state(message_id)` and `transition(message_id, target, reason)`. `ForwardingLifecycle`
and the SQLite spool, retry queue and forwarding journal all fit. The state machine is
optional.

The seen store is not touched: it must keep message IDs so expired messages are not
admitted again.

## Report

`MaintenanceReport` lists, sorted: `expired` (everything found), `marked_expired`,
`already_final`, `untracked`, and `removed` per store name, plus `removed_count`.

Running passes on a schedule is left to the delivery worker.
