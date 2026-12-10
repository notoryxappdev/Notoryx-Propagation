# Forwarding lifecycle

The `ForwardingLifecycle` class provides a thread-safe, in-memory state machine
for tracking one message through admission and forwarding.

## States

- `received`: message has entered the local process.
- `validated`: envelope checks passed.
- `queued`: ready for a forwarding attempt.
- `forwarding`: a transport adapter is attempting delivery.
- `retry_wait`: a retryable delivery failure occurred.
- `delivered`: delivery completed successfully.
- `expired`: the message's useful lifetime ended.
- `rejected`: admission or policy checks rejected the message.
- `failed`: processing stopped after a non-retryable failure or exhausted policy.

## Supported transitions

```text
received -> validated | rejected | expired
validated -> queued | rejected | expired
queued -> forwarding | expired | failed
forwarding -> delivered | retry_wait | failed | expired
retry_wait -> queued | expired | failed
```

Delivered, expired, rejected, and failed are terminal states. Invalid transitions
raise `ValueError` and do not mutate the current state. Unknown message IDs raise
`KeyError`.

## Durable journal

`SQLiteForwardingJournal` applies the same states and transitions, but keeps them
on disk. It has the same `start`, `transition`, `state` and `history` calls, plus:

- `active()`: messages not yet in a terminal state, oldest start first. After a
  restart these are the messages whose processing was cut off; the caller decides
  whether to requeue, expire or fail each one.
- `count()`: number of messages in the journal.

```python
from notoryx_propagation import ForwardingState, SQLiteForwardingJournal

with SQLiteForwardingJournal("journal.sqlite3") as journal:
    journal.start("message-1")
    journal.transition("message-1", ForwardingState.VALIDATED)
    for message_id, state in journal.active():
        ...
```

Guarantees:

- A state change and its history entry are written in one transaction. A failure
  part way leaves both unchanged.
- Each change takes the SQLite write lock (`BEGIN IMMEDIATE`) before it reads the
  current state, so two threads or processes sharing the file cannot both apply a
  transition from the same state.
- The database rejects state values outside `ForwardingState`.
- The file records a schema version. A journal written by a newer version is
  refused with `RuntimeError` instead of being misread.

History is kept until the file is removed; pruning delivered or expired messages
is left to the maintenance work.
