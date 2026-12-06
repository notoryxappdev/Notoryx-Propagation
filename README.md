# NOTORYX PROPAGATION

**Status:** Initial implementation foundation  
**Role:** Safe, observable propagation state for messages moving through constrained networks.

## Scope

PROPAGATION models protocol-neutral forwarding state: message identity, origin, destination, hop budget, expiry, and delivery attempts. It provides deterministic admission and deduplication rules for future transport adapters.

This repository does not implement a radio protocol or claim interoperability with MeshCore, Meshtastic, Reticulum, or any hardware.

## Initial architecture

- **Envelope:** protocol-neutral metadata around an opaque payload.
- **Admission:** reject expired, over-budget, or duplicate envelopes.
- **State:** record accepted message IDs and forwarding attempts.
- **Adapters:** future protocol-specific transport implementations.

## Safety principles

Forwarding is explicit, bounded, and observable. Unknown protocol semantics remain opaque. A successful admission means only that local propagation policy accepted the envelope.
