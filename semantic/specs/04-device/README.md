---
title: Execution device environment: devices, tool execution, background processes and the sandbox
artifact: design
carrier: markdown
---

# Execution device environment: devices, tool execution, background processes and the sandbox

English | [中文](README.zh.md)

This spec is the authoritative specification of the "execution device environment" (orchestration layer). It governs on which machine a tool really runs, how an execution request is sent there, how the result comes back, and how the engine itself waits out the outcome of a background process. The [tools and permissions spec](../03-tools/README.md) ("the tools spec" below) governs manifests, adjudication and interfaces; this spec governs what happens after adjudication lets a call through: where execution happens and how it is delivered.

The engine's background-process registry (BP-01..11) belongs to this layer and is explained together with process execution on the device side.

Constraint ids and wording follow the foundation: uniformly "MUST / MUST NOT", ids are never reused, and when a constraint is abolished its id is kept and marked "Abolished". A constraint of another spec is referenced by writing its id directly (for example TS-01).

## Chapters

| File | Content |
|---|---|
| [`unified-device.md`](./unified-device.md) | Unified v11 operations, authorisation, fingerprints, the acceptance clock, recovery and runtime delivery |
| [`devices.md`](./devices.md) | Devices and capabilities |
| [`design.md`](./design.md) | Unified device, hidden resources and on-demand STDIO instances |
| [`copy-paths.md`](./copy-paths.md) | CopyFile's device path declaration, approval resumption and bounded complete copies of at most 16 MiB |
| [`execution.md`](./execution.md) | Tool execution |
| [`processes.md`](./processes.md) | Background processes |
| [`sandbox.md`](./sandbox.md) | Sandbox |
| [`https-listener.md`](./https-listener.md) | The device executor's HTTPS listener: plaintext on loopback, TLS required on external addresses, certificate material reading, handshake resources and certificate replacement |

Each chapter carries its own edge and boundary scenarios, key trade-offs and glossary. Constraint ids are unique across the whole spec; cross-chapter references write the id directly.

## Layers

The chapters of this spec belong to the **orchestration layer** (the "spec layering" of the repository `README.md`); the device adapter protocol belongs to the **ports**.

## Problems and goals

The tools spec hands execution to the tool source, but the tool source is not the executor: running commands and reading and writing files happen on a **device** — the user's laptop, a server, a container. Without this spec four problems arise:

- The engine does not know on which device a tool runs; each tool source goes its own way, and within one session a file is written on machine A while a command runs on machine B, neither seeing the other.
- Execution requests and results have no unified delivery semantics: when the device disconnects the tool call hangs, and on retry the same command runs twice.
- The outcome notification of a background process has no owner: the process finished on the device and the engine got the outcome, yet no registration says whom to hand it to.
- What a command can read and write once it runs is decided by the operating system alone — the permission criteria cannot see writes made after a `cd` away, and cannot block every way of reading credentials.

Goals:

1. **The workspace is a first-class unit of execution**: the workspace is given by the current workspace of the agent making the call (the product chooses the location through the request configuration, one per agent), and the arguments of file and command tools no longer repeat the declaration; the current device is given implicitly by the current workspace. Device capabilities are self-reported by the device; the engine does not guess.
2. **Execution requests can be paired, and a resend can be decided**: a request carries the call id; whether deduplication is by id is declared by the device in its capability report (`request_dedupe`), results are paired by id, and late ones are dropped. The engine does not depend on deduplication: a duplicate submission is blocked by the execution right and source-key uniqueness.
3. **Background processes have a start and an end**: registration happens at start, and the outcome is decided by a waiter or abandoned by a person; the device does not proactively write agent facts. The reverse-WS host's proactive connection only establishes a delivery channel; the connection life cycle is governed by the service interface DE-01..DE-06.
4. **Command processes have an operating-system-enforced boundary**: the device truthfully reports whether it has a sandbox, but this report only takes part when the request carries a sandbox policy — with a sandbox the device executes strictly per the original policy and out-of-bounds writes are rejected by the system; without one it explicitly refuses, never converting to approval and never re-dispatching. When the request carries no sandbox policy (there is no boundary, or the sandbox escape has been approved this time) the device executes as usual and does not look at whether it has a sandbox; the outer host authorisation, explicit rule denials and the command red-line approval remain in effect.

## Scope and non-goals

Covers: device declaration and capabilities, delivery of execution requests and results, registration and outcome of background processes, the boundary and declaration of the command sandbox.

Not covered:

- Tool manifests, adjudication and the orchestration tool interfaces (the tools spec).
- Device authentication, registration and quotas (the service interface chapter of the interface layer).
- The concrete configuration of transport security (TLS, tunnels); for the boundary of the device executor's own TLS listener see [device HTTPS listener](./https-listener.md), and for the caller verifying the device certificate see DV-39.
- Adaptation of concrete tool protocols such as MCP (the tool source module's business, TS-04).

## Layer ownership

Per the spec layering of the repository `README.md` (issue register Q-0001), background processes as a whole belong to this layer — the engine registry (BP-01..08) and the device side's process execution, with the outcome waited out by the engine (BP-09..BP-11), are explained together.

## Reuse and implementation constraints

1. The device client depends only on the infrastructure port (N-07); HTTP transport is the first implementation.
2. The Local/HTTP and WS executors of protocol 11 are both controlled executors: they keep no request ledger and explicitly declare `request_dedupe: false` (EX-02, DV-30); duplicate submissions inside the engine are still constrained by the execution right L-06 and source-key uniqueness C-04.
3. The background-process table follows the facilities table list; the outcome notification goes through the inbox (message kind = background-process notification).

## Acceptance criteria

1. Every constraint id maps to a test, gate or manual review item (see the invariant list [`contracts/invariants.json`](./contracts/invariants.json)); ids correspond one to one with the list, checked by `.agents/skills/develop-harness/scripts/check.mjs`.
2. Execution tests: Local/HTTP parameterised verification of the current authorisation, real paths, resource ownership and request-response pairing; the device keeps no request ledger, an explicit second delivery may execute again, and a missing result is not automatically resent. Tool commits are still protected against duplicate outcomes by the source key and the execution right.
3. Disconnection tests: when the device is unreachable the call ends with a failure and an error code, and does not hang.
4. Background-process tests: registration at start, the row deleted once the outcome is decided, the notification dropped after abandonment, processes listed when archiving is refused.
5. Sandbox tests are verified in three cases per the policy finally issued: (1) no sandbox policy — there is no boundary, or the sandbox escape has been approved this time — `apply_sandbox: false` and `outside_sandbox: false` are issued without `sandbox_paths`, and a device executes as usual whether or not it has a sandbox, while a host refusal still refuses; (2) a sandbox policy and a device without a sandbox (capability report `sandbox` is `none`) — the device explicitly refuses with a reason, the engine relays it per the tools and permissions spec PM-23, MUST NOT convert it to approval and MUST NOT re-dispatch; (3) a sandbox policy and a device with a sandbox — the wrapper really runs on platforms that have a sandbox mechanism: it executes strictly per the original policy, out-of-bounds writes are rejected by the system, directories configured by an explicit `paths.read.deny` are forbidden to read and write, paths expanded from `paths.write.allow` (including `{workspace}` and `{tmp}`) read and write normally, and background processes are restricted the same way. A sandbox escape request (non-empty `sandbox_escape_reason`) with a boundary is adjudicated as unsure, and whether the device has a sandbox takes no part in the approval precondition; once approved it executes per (1), without any path sandbox.

## Candidate deliverables

| Result | Depends on |
|---|---|
| Device client (capability query, execution, output reading and stop) | Infrastructure port |
| Device tool source (sends the execution request to the device) | The tools spec's tool source interface |
| Background-process module (registration, outcome, abandonment, archive precondition) | Commit port, inbox |

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| device | Where a tool really runs: a machine or container with its own file system and process table | The unit of execution location |
| device capability | What the device self-reports it can do (shell, file read and write, …) | The engine routes tool calls by it |
| execution request | The engine's "run this tool" request to a device, carrying the call id | The carrier of exactly-once semantics |
| outcome | The terminal state of a background process: normal exit, failure, stopped, lost; decided by the engine's waiter from the exit facts handed back by the device (BP-10) | Deleting the registration, notifying the agent |
