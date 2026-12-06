# Propagation retries

Retries use bounded exponential backoff. The queue records every attempt and schedules only failures before the configured maximum. A delivered result is terminal for the local queue; it does not imply end-to-end delivery unless the transport adapter supplies that evidence.
