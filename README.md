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

## Recovery status

This repository was restored on 2026-12-09 after the original host account was lost.

- Git history is intact up to pull request 16.
- The latest commit restores the `v0.1.0-alpha.1` source (191 tests). The individual commits between pull request 16 and alpha.1 were not recoverable, so that work arrives as one commit.
- Rebuilt: persistent message spool (`docs/spool.md`), forwarding journal (`docs/lifecycle.md`), persistent retry scheduling (`docs/retries.md`), expiry maintenance (`docs/maintenance.md`) and delivery candidate selection (`docs/delivery-selection.md`). Every module lost with the original account is back.
- New since the restore: delivery claims with expiring leases (`docs/claims.md`) and the durable delivery engine (`docs/delivery-engine.md`).

Nothing here has been tested on radio hardware.
