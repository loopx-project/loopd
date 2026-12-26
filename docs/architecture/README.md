# Architecture

These documents describe the canonical LoopX control-plane boundaries, failure
containment, and recovery architecture. Start with the stable
[architecture overview](../architecture.md).

## Core Specifications

- [Architecture overview](../architecture.md): six durable control-plane layers and the effect interpreter model.
- [Core control-plane state machine](../product/core-control-plane/state-machine.md): bounded contexts, state definitions, and legal transitions.
- [State interaction model](../state-interaction-model.md): user, agent, and state channels.
- [Agent failure containment and recovery](agent-failure-containment-and-recovery.md): failure isolation and recovery invariants.
- [Todo archive and delivery recovery](todo-archive-delivery-recovery.md): durable archival and delivery recovery rules.
- [SQLite authority store](../reference/sqlite-authority-store.md): canonical local authority persistence contract.

## Historical RFCs & Ledgers

Superseded and historical design RFCs (`docs/architecture/rfcs/`) and dated
checkpoint ledgers (`docs/architecture/rfcs/ledger/`) have been archived into
the companion `loopx-docs-archive` export (from commit `0970689464`) to keep
core repository documentation concise and authoritative.
