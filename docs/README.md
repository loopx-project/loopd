# LoopX Documentation

LoopX is a stateful control plane for long-running agent work. This directory
holds the canonical English architecture, contracts, and operator references for
the core control plane.

Historical RFCs, dated ledgers, showcases, the developer book, MkDocs site
configuration, multi-language mirrors (`*.zh-CN.*`, `*.ja.*`), and binary media
assets were archived out of the core repository into the companion
`loopx-docs-archive` export (from commit `0970689464`).

## Core Architecture & Contracts

- [Architecture](architecture.md): control-plane layers, effect interpreter lens, and ownership.
- [Architecture index](architecture/README.md): failure containment and delivery recovery specs.
- [Core control-plane state machine](product/core-control-plane/state-machine.md): legal transitions and ownership ([overview](product/core-control-plane/README.md), [bounded contexts](product/core-control-plane/bounded-context-layout.md), [state definitions](product/core-control-plane/state-definitions.md)).
- [State interaction model](state-interaction-model.md): user, agent, and state channel flow.
- [Project agent todo contract](project-agent-todo-contract.md): work items, ownership, gates, and continuation.
- [Quota allocation](quota-allocation.md): `should-run` admission and spend semantics.
- [Heartbeat automation prompt](heartbeat-automation-prompt.md): scheduled continuation contract.
- [Status data contract](status-data-contract.md): status and attention-queue payloads.
- [Integration guide](integration.md): connecting runtimes and adapters to the control plane.
- [Public/private boundary](public-private-boundary.md): what may be retained or published.

## Guides, Operations & Reference

- [Guides](guides/README.md): [Getting started](guides/getting-started.md) and [Installing LoopX](guides/installing-loopx.md).
- [Operations](operations/README.md): [Attention queue](operations/attention-queue.md), [Authority source registration](operations/authority-source-registration.md), and [Long-task cadence policy](operations/long-task-cadence-policy.md).
- [Interaction pattern catalog](concepts/interaction-pattern-catalog.md): canonical interaction patterns and canary profiles.
- [Reference & protocols](reference/README.md): SQLite authority store, lease renewal, todo completion, effect interpreter packet, interface budgets, and core wire/durability protocols.
- [Licensing](project/licensing.md): Apache-2.0 and historical v0.4.7 MIT license notice.
- [CLI manual](../man/loopx.1) and [Project README](../README.md).
