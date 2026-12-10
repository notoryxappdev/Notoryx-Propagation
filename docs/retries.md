# Propagation retries

Retries use bounded exponential backoff. The queue records every attempt and schedules
retryable outcomes before the configured maximum and message expiry.

The outcomes `delivered`, `failed`, and `expired` are terminal for the local
queue: they do not schedule another attempt, and a later attempt for that message
is rejected. Other non-empty outcome labels are treated as retryable failures.
A delivered result does not imply end-to-end delivery unless the transport adapter
supplies that evidence.

## Durable retry queue

`SQLiteRetryQueue` follows the same rules on disk, so scheduled retries and attempt
history survive a restart. It has the same `record`, `history` and `due` calls, plus:

- `due(now, limit=None)`: message IDs whose retry time has come, earliest first.
  Messages that have expired are never due.
- `next_due_at()`: the earliest scheduled retry (in UTC), so a worker can sleep until then.
- `forget(message_id)`: delete a message's attempts and schedule, for example after
  delivery is acknowledged.
- `expired_ids(now)`: list expired messages without deleting them.
- `remove_expired(now)`: delete attempts and schedules of expired messages and return
  their IDs.

```python
from datetime import datetime, timezone
from notoryx_propagation import RetryPolicy, SQLiteRetryQueue

with SQLiteRetryQueue("retries.sqlite3", RetryPolicy(max_attempts=5)) as retries:
    attempt = retries.record(envelope, datetime.now(timezone.utc), "timeout")
    for message_id in retries.due(datetime.now(timezone.utc)):
        ...
```

Differences from the in-memory `RetryQueue`:

- Only timezone-aware times are accepted.
- An attempt cannot be recorded earlier than the previous attempt for the same message.
- Each `record` reads and writes in one `BEGIN IMMEDIATE` transaction, so threads or
  processes sharing the file cannot assign the same attempt number or go past
  `max_attempts`.

The retry policy is not stored in the file: reopening with a different policy applies
it to attempts recorded from then on. A file with a newer schema version is refused.
