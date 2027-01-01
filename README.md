# Anywhere Harness

English | [中文](README.zh.md)

**Anywhere Harness is an open-source, general-purpose execution engine for agents. You define the product. We provide the execution layer.**

The same API works for a standalone desktop app, a self-hosted business system or a SaaS product that runs agents on behalf of customers. You decide whom the agent serves, what it does and which resources it may use. The engine calls models and tools, waits for external input, records each step and resumes work after a crash.

**We keep only the parts that are hardest to get right and change least across products in the engine.** Who can take over after a crash? Is it safe to retry a command that was already sent? The engine handles those questions. Your product decides when to start a task and what counts as success. [What belongs in the engine?](docs/engine-design.md)

**The caller can be another system.** A build service can request a diagnosis when tests fail, and a ticketing system can consume the result. Even with nobody watching a chat window, callers can check the execution record and resume reading progress after a disconnect. [Why does reliability come first?](docs/engine-design.md#enterprise-agents-often-run-without-anyone-watching)

**The same execution rules apply locally and in the cloud. Stateless engine nodes scale out in the cloud. One session can span multiple devices.**

“It works on my machine. Why does it fail on the build server?” In one session, an agent can read the source on a laptop, rerun tests on the build server and compare the results. Even if both checkouts live at `/work/app`, the file locators make it clear which one the agent is using:

| Device | File locator | Operation |
|---|---|---|
| Developer’s MacBook Pro | `file://macbook-pro/work/app` | Read source files and inspect local changes. |
| Internal Linux server | `file://linux-server/work/app` | Run tests in the build environment and read failure logs. |

**The cloud engine's host is not the agent's workspace.** On a personal computer, the agent can use a local Device to access files and run commands. In a cloud cluster, the same tools act on a Device authorised by the product, never directly on the engine host. [Why separate reasoning from execution?](docs/engine-design.md#the-engine-coordinates-the-device-acts) · [Cross-device examples](docs/engine-design.md#one-session-multiple-devices)

## Deployment shapes

| Shape | Storage | Message bus | For |
|---|---|---|---|
| `single` | SQLite | In-process | Embedded in a desktop app or local tool; one engine process |
| `cluster` | PostgreSQL or MySQL | Redis | Stateless nodes share concurrent work and take over after a failure |

Both deployments run the same Rust engine and share an HTTP + JSON + SSE API and a TypeScript SDK. Products use the same calls to submit tasks, follow progress, answer approval requests and stop runs.

**Engine nodes are stateless. Sessions are not.** The shared database stores journals and leases. Redis carries real-time notifications. New nodes can claim pending work without copying local files from existing nodes. See [how the cluster scales out](docs/engine-design.md#scaling-out-with-stateless-engine-nodes) and [the costs of failures and upgrades in a shared service](docs/engine-design.md#why-share-an-engine-and-at-what-cost).

<a id="quick-start"></a>

## Quick start

Start an engine on your own machine and send it one message, with nothing but two npm packages:

```sh
npm install @anywhere-x/engine-runtime @anywhere-x/engine-sdk
```

```ts
import { startEngine } from "@anywhere-x/engine-runtime";
import { AnywhereClient, jwtAuth, noAuth, probeProductIdentity } from "@anywhere-x/engine-sdk";
const engine = await startEngine({ config: { server: { deployment_mode: "single", local_devices: "deny" }, auth: { allow_product_registration: true },
  components: { store: { type: "sqlite", config: { path: "engine.db" } }, message_bus: { type: "in_process" } } } });
const base = engine.baseUrl, anonymous = new AnywhereClient({ baseUrl: base, auth: noAuth() });
const product = await anonymous.registerProduct({ name: "My product" });
const { identity } = await probeProductIdentity({ baseUrl: base, privateKeyPem: product.private_key_pem, productId: product.product_id });
const client = new AnywhereClient({ baseUrl: base, auth: jwtAuth(product.private_key_pem, product.product_id,
  { productAuthVersion: identity.product_auth_version, productKeyVersion: identity.product_key_version }) });
const session = await client.createSessionNext({ request_id: crypto.randomUUID() });
await client.submitSessionInput({ session_id: session.session_id, request_id: crypto.randomUUID(), input: { kind: "message", text: "Say hello" },
  config: { agent: { model_policy: { model_id: "demo" } }, permission: { preset: "readonly_deny" },
    models: [{ id: "demo", name: "demo-model", provider: "openai-responses", base_url: "http://127.0.0.1:PORT/v1" }] } });
let page; const deadline = Date.now() + 30_000;
do { page = await client.readSessionTimeline(session.session_id); } while (!page.items.some(i => i.kind === "run" && i.outcome) && Date.now() < deadline);
console.log(page.items.find(item => item.kind === "assistant_message")?.text);
await engine.stop();
```

Every request is signed by a product (CF-16), which is why the example registers one first. `startEngine` reads the listen address from the engine's ready line, so `baseUrl` is never guessed. Give `components` (`store` and `message_bus`) explicitly: without them the engine exits at startup. The last lines poll the timeline until the run ends, giving up after 30 seconds. The model needs `id`, `name` and `base_url`, and the permission needs its `preset`.

The example names a local endpoint that answers the OpenAI Responses protocol, so it runs with no account and no key. For a real provider, see [request configuration](docs/integration/references/request-config.md) (Chinese) and the [engine-runtime README](packages/engine-runtime/README.md) and [SDK README](packages/engine-sdk/README.md). Two things to know before you point `base_url` at one: the SDK refuses a plaintext `api_key` locally, and a model that carries an `api_key` at all — sealed with `sealValue` or not — is currently refused by the engine with `INVALID_CONFIG`.

```mermaid
flowchart LR
  product[Your product<br/>Node, Java or HTTP] -->|HTTP + JSON + SSE| interface
  subgraph engine[Anywhere Harness]
    interface[Interface<br/>HTTP routes, public read surface] --> orchestration
    orchestration[Orchestration<br/>runs, tools, permissions, subagents] --> kernel[Kernel<br/>one step: call the model, call tools]
    kernel --> facts[Facts<br/>journal, views, leases]
  end
  orchestration -->|device protocol| device[Device<br/>files, commands, working directory]
  facts --> store[(SQLite or PostgreSQL / MySQL)]
  orchestration -. notifications .-> redis[(Redis, cluster only)]
```

The engine has three layers — interface, orchestration, facts — plus the kernel and ports, and a dependency may point downward only. The product talks to the interface over HTTP and never sees inside: [specification layers](#specification-layers).

## What it does

Once a model is connected, the engine handles every part of "letting an agent do work" that is not your business logic:

| Capability | Concretely |
|---|---|
| **Driving a run** | Every step of a session — calling the model, calling tools, waiting for results, handling failures — is advanced by the engine under fixed rules. Model errors retry on one shared budget, a full context is compacted automatically, and the user can stop at any time. |
| **Calling tools** | Built-in core tools (read, write, edit, find and search files, run commands, copy files across devices), background-process management, and a full set of subagent orchestration (dispatch, follow up, inspect progress, stop, send and receive messages). Skills load on demand. Your product can add its own. |
| **Operating devices** | Files, commands and Git all go through a "device" layer. Local and remote devices share one interface; one session can run part of its work on your laptop and part on a build machine. |
| **Permissions and approval** | Every tool call passes through the permission rules first. Configure read-only, ask-every-time or AI review, or compose your own. A subagent's permissions can never exceed those of the agent that dispatched it. |
| **Orchestrating several agents** | A main agent can dispatch subagents to work in parallel, send follow-up messages to running ones and wait for their replies. Each subagent has its own model, tools and permissions. |
| **Recovery and backtracking** | Every step is written to a journal. When a process crashes or a node goes missing, another node takes over and continues; the user can rewind to an earlier step and start again, or fork a new session from any step. |
| **Connecting external capabilities** | MCP servers (bring third-party tools in), hooks (run your code before and after tool calls) and skills (instructions loaded for the model on demand). |
| **Observing the run** | Execution progress is pushed live, with reconnect, history paging and search. The product only has to draw it. |

On the model side it speaks the Anthropic Messages protocol and the OpenAI family (Chat Completions, Responses).

## What we are not

This is the easiest thing to get wrong, so it comes early.

**The engine owns how a piece of work is executed, recorded and recovered. The product owns who may start which work, which resources may be used and who may see the results.**

The engine has **none** of the following, deliberately:

- **No user system.** The engine knows "which product is calling", not "which person is using it". Your product has its own accounts, teams and roles and need not sync them into the engine. Two records always drift — the product has removed someone from a project while the engine still lets them read the history.
- **No session directory.** What a session is called, which project it belongs to, who pinned it — the engine knows none of that. One session can be viewed by several people at once, each with their own ordering and read position; that is the product's business. The engine only guarantees that everyone sees **the same execution**.
- **No model configuration.** The engine keeps no model catalogue and stores no API key in the clear. Each request brings "which model this time, how to reach it"; the engine uses what it is given.
- **No resource management.** Devices, skills, MCP servers and hooks are all defined by the request. The engine scans no directories, discovers nothing and does not pre-probe "is this machine here right now". Otherwise "this machine is not in the server configuration" blocks a perfectly legitimate session, and adding anything means a configuration change and a restart.

The price of this split: **the product must send the full configuration with every request and do its own authorisation.** The engine still enforces product isolation and tool permissions, but "may B still speak in this project today" is a question only the product can answer.

## Why it is designed this way

Three principles decide the engine's design. Each one exists because without it a specific class of accident happens.

### What a thing is, is only what its producer wrote down

"Does this tool have side effects", "what kind of message is this", "is this failure temporary or fatal" — the party that **produces** each of these declares it in an explicit field. The party that consumes it acts on the field and does not guess.

Not guessing means: not by name, not by body text, not by error text, not by "the field is missing".

**Why:** let every consumer guess for itself and the behaviour changes quietly whenever a guess changes. Swap in another consumer and it may read a different meaning. Error text from model vendors is especially unreliable — a version bump and the parsing is dead.

### Facts live only in the database; the bus only says "come and look"

Message queues and caches are fast, but they lose, duplicate and reorder. So **facts live only in the database**: the journal, views, leases, deduplication records. The message bus only carries hints like "there is work, come back and check", and whoever receives a hint must re-read the database before acting.

**Why:** keep facts somewhere that can lose them and one loss is a wrong answer. Use the bus only as a hint and a loss costs a few seconds; the next patrol catches up. Use a cache as a lock or a counter and a network partition will inevitably produce "two nodes each believe they hold the lock".

### One run keeps one view in memory

When the engine is granted a run, it reads one snapshot from the database into memory. Every step after that advances on that in-memory view and updates it incrementally only after the step commits. During normal progress it **does not read the database again**.

**Why:** a session runs tens or hundreds of steps; re-reading the whole history on every step makes the database read the same data over and over for one session. With an in-memory view the database only writes facts and recovers after failures, and its read load is decoupled from session length.

### The engine–product boundary

The "What we are not" section above is itself the fourth trade-off: **no resource catalogue on the deployment side, no business authorisation on the engine's behalf.** The alternative — the engine owns users, the session directory and model configuration — looks "batteries included" but in fact treats one product's business rules as every product's rules.

## Trade-offs at a glance

| We chose | Not | Cost |
|---|---|---|
| Resource definitions travel with the request; the engine neither stores nor discovers them | A model / device / skill catalogue maintained server-side | Every request carries the full configuration; the engine keeps no allowlist for the product |
| Facts only in the database; the bus only notifies | Redis for locks, deduplication and counts | One more database round trip; what it buys is not being wrong under failure |
| The producer declares; the consumer does not guess | The consumer infers from names, bodies and error text | A new kind of thing needs its field defined first — no "run it and see" |
| The product owns business authorisation; the engine owns execution | Users, teams and roles built into the engine | The product authorises for itself and cannot use the engine as its permission centre |
| One filtered public read surface | The product reads the engine's internal tables | The product sees only the fields the engine declares public |
| One Rust process, multi-threaded scheduling | One separate process per kind of work | A simple deployment topology; in-flight work of each kind must be bounded inside the process |

## Going deeper

The specification under `semantic/specs/` is maintained in English and Chinese as paired documents. The product integration handbook under `docs/integration/` is written in Chinese only. Where a link opens a Chinese document it says so.

| To know | Read |
|---|---|
| How to connect a product, how to use the SDK | [Product integration handbook](docs/integration/README.md) (Chinese) |
| The full argument for every boundary — users, sessions, models | [Design decisions: what is left to the product and why](docs/integration/references/design-decisions.md) (Chinese) |
| The constraints behind the three principles | [Global principles](semantic/specs/01-foundation/principles.md) |
| The interface contract | [Service interface specification](semantic/specs/05-sdk/README.md) and its [machine contract](semantic/specs/05-sdk/contracts/openapi.json) |
| How to configure permissions | [Permission specification](semantic/specs/03-tools/permissions.md) |
| Devices and tool execution | [Execution device environment](semantic/specs/04-device/README.md) |
| Deploying in the cloud | [Deployment](deploy/README.md), [release configuration reference](deploy/configuration.md) |

Enter the whole body of specification, constraints and scenarios through the [specification overview](semantic/specs/README.md) (Chinese); every constraint has a unique number and hangs on evidence that runs automatically.

## Taking part

Development in this repository follows one fixed line: **specification → scenario → test → implementation → verification**. Every constraint has a unique number, every change first works out which constraints it touches, every test declares which constraint it proves, and the gate blocks anything inconsistent.

- **For agents:** start with [AGENTS.md](AGENTS.md). It sets the development rules, the test order and the delivery gates, and points to the `develop-harness` skill — aligning a request, changing the specification, writing scenarios and running verification all live there.
- **For people:** read the [contributing guide](CONTRIBUTING.md) first, then set up as it describes.
- **To see the whole picture:** `node .agents/skills/develop-harness/scripts/serve.mjs` opens the semantic map — each constraint's status and every open issue.

```sh
npm ci
npm run setup      # installs the toolchain and dependencies
npm run doctor     # confirms the machine is ready
npm run check -- --defer-windows   # specification–scenario consistency (on a Windows host: --defer-posix)
```

## Layout

```
AGENTS.md                         development rules: the constraints for people and agents
semantic/                         semantic material: specification, constraints, scenarios, issue register
  specs/                          the specification: one directory per spec, one file per chapter, a unique number per constraint
    01-foundation/                kernel, runtime, journal, views, principles
    02-facilities/                leases, patrol, cross-agent delivery, nodes, notification
    03-tools/                     tool manifest, permissions, hooks, MCP, orchestration
    04-device/                    device, tool execution, background processes, sandbox
    05-sdk/                       HTTP interface, read views, machine contract
    06-conversation/              conversation display: data and optional views from token streaming to final entries
  scenarios/                      scenario stories: given, when, then
  issues/                         issue register
  wording.md                      wording alignment table
  checks/                         consistency checks specific to this project
.agents/skills/
  develop-harness/                development workflow tools: align, change the specification, write scenarios, verify, semantic map
  bilingual-docs/                 pairing rules and checks for bilingual documentation
packages/
  engine/                         the Rust engine and device executor (Cargo workspace); also holds the npm entry package @anywhere-x/engine
  device-protocol/                Device protocol types, validation and client
  engine-sdk/                     @anywhere-x/engine-sdk: API client and browser data layer
  engine-runtime/                 Node launcher for a designated engine executable
  mock-model/                     JSON scenarios for model tests
deploy/                           cloud image build, Compose and the configuration reference
```

## Packages

Seven npm packages are published from this repository, and twelve more are built from it rather than
kept in a directory: the platform packages. Install the one that matches what you are building;
each pulls in what it needs.

| You are | Install | It brings |
|---|---|---|
| connecting a product to an engine that runs elsewhere | `@anywhere-x/engine-sdk` | `@anywhere-x/device-protocol` |
| starting an engine on the same machine as your code | `@anywhere-x/engine-runtime` | the SDK, the entry package `@anywhere-x/engine`, and `@anywhere-x/engine-<os>-<cpu>` for the machine it runs on |
| running a Device without the desktop app, from Node or the command line | `@anywhere-x/device` | the SDK, and `@anywhere-x/device-<os>-<cpu>` for the machine it runs on |
| showing a conversation | `@anywhere-x/conversation-skeleton` | `@anywhere-x/conversation-data`, then the SDK |

The platform packages carry one executable each and nothing else: the Rust engine for the
engine, the Rust Device for the device. `@anywhere-x/engine` and `@anywhere-x/device` are entry
packages that read the manifest of the platform package matching `process.platform` and
`process.arch` and name that executable; they are not installed on their own, and a machine that
has no package for its platform is told so by name. They have no directory here: `npm run
pack:engine` and `npm run pack:device` build them from binaries that were built first, and
[CONTRIBUTING](CONTRIBUTING.md) says how.

The packages under `packages/` that are not in the table are not published: `admin-console` is
bundled into the engine, `mock-model` and `sdk-java` are used from the repository.

This repository keeps no changelog. Public members that were removed are noted here instead, by the package they belonged to:

- `@anywhere-x/engine-sdk`: `AgentTodo`, the `todos` field of `AgentSnapshot` and `TimelineResponse` no longer exist. The product repository's `projection.ts` still picks `"todos"` out of `AgentSnapshot`; after upgrading the SDK its `vue-tsc` fails on that one line, and dropping `"todos"` from the pick fixes it. There is no runtime effect: the engine never emitted that field.
- `@anywhere-x/conversation-data`: `ingestPage`, `ingestRun`, `docs`, `setLive` and `setInbox` of `TimelineSync` no longer exist. 10 files under the product repository's `frontend/tests` still call them; they move to `setSessionState`, `reset` or `reproject`.

## Specification layers

The engine has only three layers — interface, orchestration, facts — plus the kernel and ports. Dependencies point downward only, and the dependency-direction gate catches reverse references.

| Layer | What it owns |
|---|---|
| Interface | Outward HTTP: create sessions, send messages, read views, receive notifications, stop, archive |
| Orchestration | Advancing agents: tools and permissions, runtime facilities, device environment, fork and rewind, subagents |
| Facts | Storing facts and keeping them consistent: journal and commit, views, delivery, inbox, config validation |
| Kernel | Calls the model and the tools step by step; touches no database, imports no project module |
| Ports | Replaceable interfaces to the outside: storage, bus, model vendors, devices |

The SDK and front-end packages sit outside the engine, depend only on the interface contract and see nothing of its internals.

## Glossary

- **Specification (spec):** the wording of the constraints; each carries a unique number. The implementation answers to it.
- **Constraint number:** a unique identifier such as `L-09`; never reused.
- **Scenario:** a story a person can read (given, when, then) that declares which constraints it proves; tests attach to it.
- **Machine contract:** a JSON file beside the specification listing how each constraint is checked and its status, and the field definitions of the interfaces.
- **Semantic material:** everything under `semantic/` — specification, contracts, scenarios, issues and the wording table.
- **Semantic map:** each constraint's status computed from the semantic material, test markers and code paths, plus the issue register.
- **Run:** one execution, from accepting an input to reaching a terminal state.
- **Journal:** the durable record of what happened at each step, in order; rewind, fork, archive and recovery all answer to it.
- **Device:** where files, commands and the working directory actually live; local or remote.
- **Permission preset reference:** `permission.preset`, expanded by the engine from its own table and kept for display.
- **Permission display name:** `permission.name`, a product's mode marker passed through for display only; it never takes part in permission computation.
- **Effective permissions:** the permissions actually used to decide, after expansion, explicit merging and validation against the parent permission ceiling.
