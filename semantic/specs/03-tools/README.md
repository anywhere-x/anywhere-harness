---
title: Tools and permissions: manifest, orchestration tools, permissions, hooks and the AI reviewer
artifact: design
carrier: markdown
---

# Tools and permissions: manifest, orchestration tools, permissions, hooks and the AI reviewer

English | [中文](README.zh.md)

This spec is the authoritative specification of "tools and permissions" (part of the orchestration layer): which tools agents have, who may use which, and how a call is adjudicated before dispatch. The [engine foundation spec](../01-foundation/README.md) (below, "the foundation") fixes how a tool call is recorded in the journal from adjudication to the end (R-03) and how a tool source is prepared and executed (TS-01); this spec fixes what tools are actually in the manifest, how permissions are decided and disposed, and how product hooks and the AI reviewer intervene.

Constraint ids and wording follow the foundation: uniformly "MUST / MUST NOT", ids are never reused, and an abolished constraint keeps its id and is marked "Abolished". A reference to a foundation constraint writes the id directly (such as A-01).

## Chapters

| File | Content |
|---|---|
| [`inventory.md`](./inventory.md) | Tools and manifest |
| [`mcp-pool.md`](./mcp-pool.md) | MCP stateful configuration, connection pool matching and shared resource lifecycle |
| [`fixed-device-http-mcp.md`](./fixed-device-http-mcp.md) | Execution point, authorisation isolation and approval resumption of fixed-device HTTP MCP |
| [`tool-results.md`](./tool-results.md) | Text limits configured by the product, keeping the full text and reading back on demand |
| [`orchestration.md`](./orchestration.md) | Orchestration tools |
| [`subagent-observation.md`](./subagent-observation.md) | Subagent overview, summary, work record paging and single-item expansion |
| [`skills.md`](./skills.md) | Skills |
| [`permissions.md`](./permissions.md) | Permissions: decision, disposition, rules, subagents, permission preset reference and permission display name |
| [`file-paths.md`](./file-paths.md) | Real path decision and approval resumption of FileTool |
| [`hooks.md`](./hooks.md) | Hooks: the five synchronous timings (step boundary injection, pre-call hook, approval hook, pre-compaction injection, ending gate veto) and the grouping of asynchronous notifications |
| [`reviewer.md`](./reviewer.md) | The AI reviewer |

Each chapter carries its own edge and boundary scenarios, key trade-offs and glossary. Constraint ids are unique across the whole spec; cross-chapter references write the id directly.

## Layer

This spec belongs to the **orchestration layer** (the "spec layering" of the repository `README.md`).

## Problems and goals

The foundation made the tool source a generic extension point but fixed only the outer format (TS-04): which tools are actually in the manifest, and what each tool's arguments and result look like, have no authoritative definition. Without this spec three problems arise:

- The tools the engine itself provides — dispatch, follow-up, stopping a subagent, the inbox wait, sending messages — are scattered through the narrative of several chapters, with no one complete definition of the interface; at implementation time every field has to be pieced together by going back through five chapters of spec.
- Permissions get only one sentence in foundation A-01, "adjudicate before dispatch"; how dangerous the operation itself is, whether a person is present, and how much the person is willing to let go — how these combine into one conclusion is not defined.
- By what mechanism a subagent "MUST NOT have dispatch tools" (SA-11) is guaranteed has not been grounded.

Goals:

1. **One definition per orchestration tool**: arguments, result, errors, journal behaviour and permissions, all written completely in one chapter; the foundation's chapters keep only the mechanism constraints and no longer restate the interface.
2. **Executable permissions**: the sources of the decision and taking the strictest, the switches of the disposition and the tightening for subagents are all clearly defined, and two implementations reach the same conclusion from the same configuration.
3. **The manifest is trimmed by agent role**: the main agent and subagents each see the correct tool set; the trimming happens at manifest construction and does not rely on runtime interception as a backstop.

## Scope and non-goals

Covers: the composition of tools and the tool manifest, the external interface of the orchestration tool source and the seven orchestration tools, the decision and disposition of permissions, the calling contract of synchronous hooks, and the AI reviewer.

Not covered:

- The journal behaviour of a tool call, the recording from adjudication to the end (foundation R-03, T-11).
- The preparation, execution and tool state of a tool source (foundation TS-01..11).
- The suspension and resumption mechanism of approval and wait (foundation A-02..06).
- How tools run on the device and how background processes are registered ([execution device environment spec](../04-device/README.md), also part of the orchestration layer).
- How the product sends the configuration in (the service interface chapter of the interface layer; the format validation of the configuration is in foundation CF-01..11).

## Layer assignment

Per the spec layering of the repository `README.md` (issue registration Q-0001): the suspension and resumption mechanism of approval belongs to the orchestration layer (foundation "approval and wait"), and the approval policy and permission rules are in this spec; the format validation of the configuration belongs to the facts layer (foundation "configuration"), and the meaning of configuration items such as permission rules and the subagent definition list is in this spec.

## Reuse and implementation constraints

1. The orchestration tool source is one tool source module implementing the two methods of foundation TS-01; it adds no journal type and no table.
2. The permission decision, disposition, synchronous hooks and the AI reviewer call happen in the various sockets of the Runtime (foundation R-03) and do not enter the kernel: `pre_tool` and `approval` are in the tool socket (the corresponding positions before / within the decision and disposition), `step_boundary` is before the intake point (the first segment of the injection chain of foundation R-10), `pre_compact` is at compaction (after the Runtime decides to compact and before the summary call), and `stop` is at the ending gate (foundation K-13).
3. The cross-agent actions of each orchestration tool all go through the cross-agent delivery module (facilities spec) and do not write another agent directly.

## Acceptance criteria

1. Every constraint id corresponds to a test, gate or manual check item (see the invariant list [`contracts/invariants.json`](./contracts/invariants.json)); ids and list correspond one to one, checked by `.agents/skills/develop-harness/scripts/check.mjs`.
2. Manifest test: under the same configuration, the tool sets the main agent and subagents each obtain are consistent with this chapter's definition.
3. Permission test: for the same permissions and the same batch of calls, the conclusion is identical however the rules are arranged; a subagent's decision uses the merged permissions and its disposition uses the main agent's switches.
4. Orchestration tool test: each orchestration tool is driven by this chapter's argument / result / error tables, and an illegal argument is rejected before dispatch.

## Candidate deliverables

| Result | Depends on |
|---|---|
| Orchestration tool source (manifest construction, execution of the seven tools) | Foundation tool source interface, cross-agent delivery, blocking module |
| Permission decision and disposition (sources, strictest, switches, subagent merging, presets) | Foundation configuration, device capability report |
| Synchronous hook client (pre-call, approval, step boundary injection, pre-compaction injection, ending gate veto; idempotent) | Foundation Runtime |
| AI reviewer (single model call, reusing approval) | Foundation blocking module, model adapter |

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| orchestration tools | Tools the engine itself provides that come from no external tool source, seven in all | Dispatch, follow-up, stop subagent, view subagent list, view subagent progress, inbox wait, send message to the main agent |
| orchestration tool source | The tool source providing all orchestration tools, implementing the foundation TS-01 interface | Lets orchestration tools take the same manifest and adjudication path as external tools |
| tool manifest | All the tools the model can use in one run, merged from each tool source's manifest | The kernel takes only the merged manifest (foundation K-04) |
| permission | The configuration `permission`: the paths and rules for the decision, the presence and attitude for the disposition | The basis of adjudication before dispatch |
| hook | The product endpoint grouped by timing in the configuration `hooks` | The product intervening in advancing or receiving notifications |
| AI reviewer | The model call that disposes unsure and ask-by-name calls on a person's behalf when the attitude is `ai_review` | When the person does not want to keep watching but is not willing to let everything go |
