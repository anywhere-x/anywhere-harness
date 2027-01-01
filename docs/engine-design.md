# What belongs in the engine?

English | [中文](engine-design.zh.md)

**The engine owns the execution problems that are hardest to get right and change least across products.**

Suppose a node sends a command to write a file and crashes before the receipt arrives. What gives another node the right to take over? How can it tell whether the file changed? If it cannot tell, how does it avoid writing twice? A chat app, a build service and a ticketing system all face these questions. Each product should not have to solve them from scratch.

Complexity alone does not justify putting a feature in the engine. Approval workflows can be complex, but each organisation decides who may approve a request and how many signatures it needs. The engine remembers which reply the run is waiting for, even after a crash. The product can replace its entire approval workflow without changing how runs recover.

## Enterprise agents often run without anyone watching

Many open-source coding agents come as ready-to-use products. Local tools have an enviably short feedback loop: developers can use the agent to build the agent. A tool annoys you in the morning, you ask it to help fix itself in the afternoon, and tomorrow's work doubles as a regression test.

In an enterprise, the immediate caller is often another system. A build service detects failing tests, submits a diagnostic task and adds the findings to a ticket. The developer may see only a paragraph in the ticket the next morning, with no idea an agent worked on it overnight.

**Reliability comes first.** Imagine the connection drops after the build service sends its request but before it receives a receipt. A timeout does not mean the task never started. Nobody is waiting to scroll through a chat and click Retry. The caller needs to check acceptance, resume reading progress after reconnecting and distinguish a failed run from a pending reply or an operation with an unknown outcome. Repeating a command that may already have changed a file could change it twice.

This gives each side a clear job. The engine records facts the caller can verify. The build service decides when to submit work, whether to attempt a fix and how to avoid duplicate tickets. These questions matter even when everything runs on one machine.

## Two loops with different stopping conditions

Suppose the build service checks the build at nine each morning. If it fails, the service asks an agent to diagnose the failure and keep working until the tests pass. There are two different stopping conditions here.

**The inner loop is one run.** The model asks to read the build logs. The engine checks permissions, calls the tool and returns the result to the model. The model can request more tools or ask a person for input, in which case the engine suspends the run. The product need not start a new task at every step. The [kernel](../semantic/specs/01-foundation/kernel.md) drives this loop. The Runtime records execution facts in the [journal](../semantic/specs/01-foundation/journal.md).

**The outer loop is the product's task.** Once the model explains the failure, the run can finish normally even though the tests still fail. A read-only diagnostic tool should deliver its report. A repair tool with write access might try again within its budget. Both decisions make sense given the same result. Neither requires an “automatic repair mode” in the engine.

The distinction matters most when work stops. After a crash, another node acquires the lease and continues the same run. When a user explicitly stops the run, it ends. An unmet goal does not turn a user stop into a crash. Conversely, a crash should not count against the product's retry budget. See [stop and takeover](../semantic/specs/01-foundation/stop.md).

## The same run locally and in the cloud

Suppose the diagnostic agent has read the build logs and is waiting for someone to approve a repair command. The engine process crashes. Whether you use a desktop app or a cloud service, the original approval request should still be there after recovery. You need not resubmit the diagnostic task, and restarting the process does not approve the command.

The deployments differ in **when takeover is safe**. On restart, a local `single` process can speed up recovery if it holds the exclusive storage lock and has permission to reclaim old leases early. In a `cluster`, losing contact with a node does not prove it has exited. Another node must wait for the old lease to expire before taking over after a crash. The lease determines who may write. Once acquired, the same committed facts guide recovery in either deployment.

Deployment configuration can therefore select storage and a message bus, but the execution core cannot interpret approvals, stops or tool results differently based on `single` or `cluster`. This is what [the deployment rule (N-13)](../semantic/specs/02-facilities/nodes.md) keeps consistent.

## Scaling out with stateless engine nodes

Suppose a hosted service runs two engine nodes and receives a burst of build checks at nine. The operator can start a third replica connected to the same PostgreSQL or MySQL database and Redis deployment. Once ready, the new node can claim pending agent work alongside the other two. Runs already in progress need not stop for redistribution.

**Stateless means that recovering a session does not depend on a particular node's disk or memory.** Cloud nodes can run with read-only file systems. Live context and connections still use memory, but the shared database stores journals, pending inputs and leases. Redis notifies nodes of available work. A database [lease](../semantic/specs/02-facilities/lease.md) determines which node may advance a given agent. After a failure, another node follows the [takeover rules](#the-same-run-locally-and-in-the-cloud) to continue the same run.

Adding nodes lets more independent tasks run concurrently. It does not let two nodes advance the same agent at once or increase database connection limits or Device capacity. Check [database capacity](../deploy/configuration.md#capacity-planning) before scaling out.

## The engine coordinates; the Device acts

When an agent runs `npm test`, which machine should run the command?

On a personal computer, the natural answer is usually the machine where you opened the project. The source, dependencies and terminal are all there. In the cloud, the engine node accepting the request may serve many customers. **Accepting a task must not give the agent access to that node's file system, processes or network privileges.**

### Two cloud designs differ in where the agent loop runs

| Design | Where the agent loop runs | Where tools access files and run commands |
|---|---|---|
| Run the agent inside a sandbox | The loop and tools run together in an isolated environment. | In the workspace provided by the sandbox. |
| Separate reasoning from execution | The engine service maintains the session, orchestrates model calls and drives the loop. | On the authorised Device selected for each tool call. |

The first design gives the agent and its tools a shared environment. Supply the code and dependencies and the agent can work much as it would locally. This suits tasks where you can create an environment for the job and discard it afterwards. If progress and files live only in a temporary sandbox, decide what to persist elsewhere before recycling it.

Anywhere Harness uses the second design. **The engine keeps track of the work. The Device acts in the target environment.** The engine records execution facts, orchestrates model calls and checks tool permissions. The [Device](../semantic/specs/04-device/unified-device.md) operates with the target machine's software and system permissions and returns results to the engine. Orchestrating reasoning does not require hosting the model on the engine node.

### A session can outlive its workspace

Suppose the tests have finished and the agent is waiting for approval. Even if you release the temporary build environment, the product can still read the recorded test results and pending request without starting that machine. If the next step needs the original files, they must be available in an authorised environment when work resumes. **Recovering a session does not restore discarded files or processes.**

Separation still leaves room for sandboxes. A disposable test can run in an isolated environment, while a task requiring specialised software can run on a workstation that has it installed. The [cluster configuration](../deploy/configuration.md) requires an explicit `server.local_devices: deny`. If the target device is unavailable, the engine cannot fall back to running the command on its own host.

The agent still uses familiar file and terminal tools: choose a directory, run tests, read the output and edit files. It needs to know which checkout it is working on, but not which engine node accepted the request, how to connect to the device or which node took over the session after a crash.

## One session, multiple devices

Suppose two machines have a checkout at `/work/app`. The agent needs to inspect local changes on a MacBook Pro and rerun tests on a Linux server. How can a path alone tell the two checkouts apart?

A `file://` locator names the device and the path together. Once the product has declared and authorised `macbook-pro` and `linux-server`, it can configure both workspaces in one session:

```json
{
  "workspaces": {
    "active": "source",
    "list": [
      { "id": "source", "root_uri": "file://macbook-pro/work/app" },
      { "id": "ci", "root_uri": "file://linux-server/work/app" }
    ]
  }
}
```

The active workspace stays on the laptop (`source`). Here are the arguments for two tool calls in the same session, without switching workspaces.

**Run tests on the Linux server with `Bash.cwd`.** The `cwd` field selects the device and working directory. The `command` is an ordinary shell command:

```json
{
  "cwd": "file://linux-server/work/app",
  "command": "npm test"
}
```

**Save a diagnostic note on the MacBook Pro with `Write.path`.** If the tests report that `DATABASE_URL` is missing, the agent can write the finding to the local project:

```json
{
  "path": "file://macbook-pro/work/app/build-notes.md",
  "content": "Build server: npm test failed because DATABASE_URL was not set.\n"
}
```

In `file://linux-server/work/app`, `linux-server` refers to a device in this configuration. It is neither a host address nor the workspace name `ci`. The target device interprets `/work/app`. **The session shares task context, not a file system or permissions.** A locator grants no access, and the checkouts do not synchronise automatically. The product decides which resources are available. The engine checks tool permissions and the Device checks authorisation. See the [workspace configuration example](integration/references/configuration-examples.md) (Chinese) and [cross-device copying](../semantic/specs/04-device/copy-paths.md).

## Why share an engine, and at what cost?

**Separating the engine from the workspace does not require sharing one engine across tasks.** The first choice determines where files and commands are handled. The second determines which tasks a failure or an upgrade can affect.

We support a shared engine because a task can outlive any one of its work environments. The build check above can start on a laptop, run tests on a server and resume after approval. The product uses the same session to check progress and submit replies throughout. When several products share a service, operators maintain scheduling, execution records and recovery in one place. A single fix to takeover logic benefits every caller.

### Shared services can fail together

When each task runs its own engine in an isolated sandbox, an engine process crash usually affects just that task. A shared cluster can recover from a single node failure, but if the shared database is unavailable, multiple nodes lose the ability to commit progress reliably. Adding engine replicas cannot fix that. Operators need to verify that the service can accept work, commit progress and resume after failure, not just that nodes are online.

### What happens to yesterday's tasks when you upgrade today?

Suppose a task started yesterday is still waiting for approval when a new engine version ships today. **With a separate engine per task, the very next task can use the new version.** A fresh sandbox starts from the new image while the old task finishes in its original environment. Provided the versions do not depend on incompatible shared state, trying the new release does not require migrating yesterday's task.

Upgrading a shared service can affect work it has already accepted. When the approval arrives tomorrow, a node running the new version may process it. Can it interpret the pending request written by the old version? Can it tell which tools were already dispatched so it does not repeat them? If it writes a new format, can an older node take over? The answers determine whether versions can coexist, how to roll back and whether to schedule downtime. Stateless nodes do not make upgrades stateless. Under the current [deployment procedure](../deploy/README.md), **a database upgrade requires a backup, a stop of all engine nodes and an explicit `db upgrade`**.

For short, independent tasks that frequently try different versions, starting an engine per task is often simpler. For work that spans devices, waits for long periods or involves several systems, we value keeping the session independent of the workspace enough to take on the reliability and compatibility costs of a shared service.

## Where plugins help

[DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness) shows the value of making every component a plugin. It uses Cordis to make model adapters, the tool registry, the session log and even the agent loop replaceable. Developers can assemble different agents through configuration and experiment with another execution loop without patching a shared kernel. For someone comparing agent designs, **a replaceable loop is a feature in its own right**.

Anywhere Harness keeps a common set of execution rules. A product can replace its diagnostic tools, its collaboration model or its entire strategy for evaluating goals and still interpret a stop, a takeover and a tool receipt the same way. There is a cost: changing what counts as a run means revising and verifying the engine specification, not just installing a plugin.

We encourage products to use plugins for the parts that change often. A scheduling plugin can submit input, a goal plugin can evaluate the result and a notification plugin can send the report. They can all run on the same machine as the engine. What matters is who keeps the state. If the notification plugin must avoid sending the same report twice after a restart, the product needs to track which reports it has sent. A completed run is no evidence that an email reached its recipient.

The engine has extension points too. For example, a [tool source](../semantic/specs/01-foundation/tool-sources.md) supplies a list of tools and executes calls. The engine records the list the run actually received and reuses the recorded discovery result on takeover. Tools can connect in different ways without each deciding which facts to trust after a crash.

## The engine neither manages nor scans for resources

**The product decides which resources are available. The engine assembles and uses only the resources declared in the effective configuration.** The product maintains the catalogue of models, Devices, skills, MCP servers and HTTP hooks. The engine does not scan the host or workspace to fill gaps in that list. Local visibility alone never makes a resource available to the agent.

If a workspace contains ten skills and the product declares two, the engine lists only those two in the skill index. A node taking over the run cannot substitute a locally installed skill with the same name for the declared source. Recording the effective configuration for recovery does not create a resource catalogue for other sessions to choose from.

**Discovering resources** differs from **using a declared resource**. The engine does not search for MCP servers. If the product names a server without supplying its tool list, the engine can ask that server which tools it offers. Likewise, reading a named skill on demand does not entail scanning directories for more skills. See [tool sources](../semantic/specs/01-foundation/tool-sources.md) and [skill lists](../semantic/specs/03-tools/skills.md).

## Products adapt plugins; the engine assembles capabilities

**The product understands plugin packages. The engine understands execution configuration.** A product that supports Claude Code or Codex plugins handles discovery, installation, versioning, manifest parsing and authorisation. It translates selected capabilities into declarations the engine understands. The engine uses the configuration in effect for the run to assemble those capabilities without having to identify the plugin ecosystem they came from.

Consider a build diagnostics plugin. Its configuration might describe four capabilities:

| Capability | The product declares | How the engine assembles and uses it |
|---|---|---|
| [HTTP hooks](../semantic/specs/03-tools/hooks.md) | When to call back, the endpoint and the mode. | Call the product's HTTP endpoint at the specified time, waiting for a synchronous reply or notifying it asynchronously after state commits. |
| [Subagents](../semantic/specs/01-foundation/subagent.md) | The diagnostic agent's purpose, tools and permissions. | Dispatch the subagent, keep its permissions within the parent's and deliver its result. |
| [MCP](../semantic/specs/01-foundation/tool-sources.md) | The build services and tools the agent may access. | Resolve the available tools, check permissions before calling them and return build logs to the model. |
| [Skills](../semantic/specs/03-tools/skills.md) | A build troubleshooting guide available to the agent. | Expose the configured skill list and load the guide on demand. |

The same four capabilities could come from separate plugins or directly from the product. **A plugin package is a unit of distribution, not a unit of execution.** For example, running a local script at a specified time is not equivalent to making an HTTP callback. The product needs an adapter that respects execution and authorisation requirements. If it cannot preserve the original behaviour, it should report the feature as unsupported. This division of responsibilities does not imply that the engine can install those packages directly or supports every feature of either ecosystem.

## Six examples that are easy to mix up

These examples illustrate who does what, not a list of built-in features. Shipping a capability with the engine does not make its product rules part of the kernel.

| Request | Product or extension | Engine and execution facilities |
|---|---|---|
| Schedule | Choose the time zone for nine o'clock and whether to catch up on missed checks. | Accept input and schedule pending work. Lease renewal needs a timer too, but not the user's calendar. |
| Goal | Define what counts as passing and how many attempts remain. | Drive the current model and tool loop, record why it ended and accept further input. |
| Team | Decide who diagnoses, who reviews and whose opinion prevails. | Dispatch subagents, limit permissions, deliver results and wait for replies. |
| Computer use | Select a desktop tool that captures the screen, locates controls and clicks them. | Apply permission rules to the call and record its result without interpreting screen coordinates. |
| Workflow | Define nodes, branches and compensation rules, and save workflow progress. | Execute the agent tasks within the workflow. A run ending and a workflow finishing are separate events. |
| Sandbox | Specify the resources the tool may access and the restrictions it needs. | The engine checks permissions. The Device reports and enforces isolation. If a required sandbox is unavailable, execution is refused. |

The last row matters particularly. A product can allow a repair tool to write to a directory, but approving a command does not in itself restrict which files the command can access. The [command sandbox](../semantic/specs/04-device/sandbox.md) relies on operating system facilities on the Device. Approval and isolation solve different problems.

## How to place a change

Before proposing a capability, describe a normal case and a crash halfway through it. Then ask three questions:

1. **Could two products reasonably make opposite choices?** If one catches up on missed weekend checks and another skips them, leave that decision to the product.
2. **What must another node know to continue the same run?** If a missing fact could cause a duplicate tool call or a lost reply, check how the engine records and recovers it. The product keeps its business calendar and report recipients.
3. **What exactly can the current interfaces not express?** For a new tool, start with tool sources. If every caller needs to distinguish an outcome the engine cannot represent, discuss the execution rules.

For example, a Device receives a command that modifies files, but the connection drops before the receipt arrives. “No success receipt” and “the command did not run” are different outcomes. The engine preserves that distinction by reporting result unknown (`RESULT_UNKNOWN`). An unmet goal is no reason to replay the command automatically. The product can inspect the files before deciding whether to explicitly issue a new operation. See [Device outcomes](../semantic/specs/04-device/unified-device.md).

Our test for the design is simple: **a product can introduce a new way of working, and another node can still take over the run without knowing what that new way of working is.** This article explains the trade-offs. The [semantic specifications](../semantic/specs/README.md) define the behaviour.

## Glossary

| Term | Meaning |
|---|---|
| Product | The application or service calling the engine, including its plugins and orchestration logic. |
| Run | One execution of an agent from start to finish. It can span many steps. Takeover continues the same run. |
| Journal | The durable, ordered record of an agent's execution facts. |
| Device | The environment that accesses files, runs commands and reports available isolation facilities. |
