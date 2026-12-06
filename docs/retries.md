# Propagation retries

Retries use bounded exponential backoff. The queue records every attempt and schedules
retryable outcomes before the configured maximum and message expiry.

The outcomes `delivered`, `failed`, and `expired` are terminal for the local
queue: they do not schedule another attempt, and a later attempt for that message
is rejected. Other non-empty outcome labels are treated as retryable failures.
A delivered result does not imply end-to-end delivery unless the transport adapter
supplies that evidence.
