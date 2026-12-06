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

## Scope

This state machine is currently in-memory. It is deliberately separate from the
SQLite duplicate store; durable lifecycle event storage is a follow-up so the
persistence format can be designed with schema versioning and recovery semantics.
