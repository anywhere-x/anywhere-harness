---
title: Service interface: how a product integrates with the engine
artifact: design
carrier: markdown
---

# Service interface: how a product integrates with the engine

English | [中文](README.zh.md)

This spec is the authoritative specification of the interface layer. It governs how a product uses the engine: creating a session, passing the main agent id, delivering configuration, sending user messages, reading views, receiving notifications, stopping and archiving. The capabilities of the orchestration layer and the facts layer are all exposed to the product through here; the SDKs of the ecosystem layer depend only on the service interface contracts this spec defines and see nothing of the engine's internals.

Constraint ids and their writing follow the foundation: uniformly written "MUST / MUST NOT", ids are never reused, and an abolished constraint keeps its id and is marked "Abolished". A reference to a constraint of another spec writes the id directly (for example CF-01).

## Layers

This spec belongs to the **interface layer** (the "spec layering" of the repository `README.md`). The interface layer consists of this spec alone.

## Chapters

| File | Content |
|---|---|
| [`admin.md`](./admin.md) | Standalone admin sessions, product management, one-time private key delivery and audit |
| [`deployment-identity.md`](./deployment-identity.md) | The Store singleton identity without deployment identity, product auth/key versions, purpose-bound JWT and accepted-origin verification |
| [`sdk.md`](./sdk.md) | Sessions and the message entry |
| [`views.md`](./views.md) | Reading views and receiving notifications |
| [`design.md`](./design.md) | The current model context: Provider transforms, card and model-entry ownership, XML content isolation |
| [`devices.md`](./devices.md) | Device operation entry: a product directly reads and writes files, executes commands, watches background-process logs and stops them, by device id |
| [`device-endpoints.md`](./device-endpoints.md) | Dedicated reverse-WS access, the stable endpoint, database routing and the connection generation |
| [`errors.md`](./errors.md) | Error code catalogue |
| [`runtime.md`](./runtime.md) | Runtime distribution: the SDK manages a Rust engine process supplied by the host |

The machine contract of the interface is [`contracts/openapi.json`](./contracts/openapi.json): every route, request and response field, and the error code catalogue; route implementations correspond to it one to one (one more or one less is a failure), guarded by the extension check `semantic/checks/openapi.mjs`.

Each chapter carries its own edge and boundary scenarios, key trade-offs and glossary. Constraint ids are unique across the whole spec; cross-chapter references write the id directly.

## Problems and goals

The engine kernel and facilities know nothing of products. Without this spec, every product would have to assemble its own way: how to create a session, where the configuration goes, how to know an agent has finished, how to stop. Once there are many ways, every internal convention of the engine becomes an external promise that cannot be changed.

Goals:

1. **A narrow and complete entry**: every capability a product needs has exactly one entry, with explicit parameters and errors.
2. **The product touches no internals**: the product sees only session ids, agent ids, views and notifications; the journal, leases and delivery tables are invisible.
3. **Workable from multiple languages**: the entry is a protocol (HTTP + JSON), not a code binding; the SDK is a convenience wrapper over the protocol.

## Scope and non-goals

Covers creating a session (create, fork), sending user messages (with configuration), withdrawal, reading views, subscribing to notifications, stopping, abandoning background processes, archiving and unarchiving, and a product operating a device directly (files, commands, logs and stopping of background processes). The host delivers or designates the Rust engine executable, and the SDK manages the local engine process.

Not covered:

- The product's own authentication, multi-tenancy and rate limiting (the product's own integration layer).
- The engine's internal table structures and journal format (the first four layers).
- Front-end rendering (the views give structured data; how to display is decided by the front end, DC-06).

## Reuse and implementation constraints

1. The entry layer only translates: a request → an inbox write + the wake decision (W-02); a view query → reading tables. It holds no state.
2. Request deduplication follows facilities RQ-01..04: the session id is derived from "caller + request id", and a repeated request is idempotent.
3. Notifications go through the facilities' out-of-band notification (H-01, H-05): the product supplies a hook, and after a successful commit the engine notifies that row. Notifications may be lost, duplicated or reordered; the reliable state is the timeline.

## Acceptance criteria

1. Every constraint id maps to a test, a gate or a manual check item (see the invariant list [`contracts/invariants.json`](./contracts/invariants.json)).
2. Idempotence test: resending the same request id takes effect exactly once.
3. View test: the agent status and subagent list a product reads are consistent with the engine's internals.
4. Notification test: after a commit the hook receives it; failures are dropped per H-06; notifications may be lost, duplicated or reordered, and the reliable state is the timeline.

## Candidate deliverables

| Deliverable | Depends on |
|---|---|
| HTTP entry (sessions, messages, views, stop, archive) | All engine facilities |
| Notification sender (out-of-band notification) | Runtime facilities |
| TypeScript SDK (a protocol wrapper, part of the ecosystem layer, outside the engine) | HTTP entry |

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| product | The upper-layer application that uses the engine | The service target of this spec |
| entry | An operation the engine exposes to a product (HTTP + JSON) | The only boundary between product and engine |
| request id | The idempotency key a product gives each request | Deduplication, session id derivation |
