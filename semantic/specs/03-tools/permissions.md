# Permissions

English | [中文](permissions.zh.md)

This chapter belongs to the [tools and permissions spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Permissions split into two stages: decision first, then disposition

Without this split, the same question "should a person be asked" depends both on how dangerous the operation itself is and on whether a person is present right now and how much they are willing to let go. Mixing the two in one table doubles the table with every switch added, and subagents have to compute it all over again.

So one tool call is handled in two stages:

1. **Decision**: look only at this operation itself and mechanically reach one of four conclusions — **trusted** (it can be done directly), **deny**, **ask by name** (a rule or a red line explicitly requires a person's confirmation), **unsure** (nobody vouches for it). The decision is computed from the agent's own merged permissions (a subagent uses the merged copy, PM-25).
2. **Disposition**: look only at the person's two switches — **presence** (`presence`) and **attitude** (`attitude`) — and decide what happens to "unsure" and "ask by name". The disposition always uses the main agent's switches (a subagent copies them from the main agent at dispatch, PM-25).

- **PM-20** Before every tool call is dispatched (foundation A-01), the `pre_tool` hook runs before the decision (HK-03): it may deny this call, and it may rewrite the arguments (HK-04). The input to the decision and the disposition is the result after that rewrite — the decision reads only this call, its arguments, the merged permissions of the agent it belongs to and the capability report of the device referenced by the current workspace, and reaches one of trusted / deny / ask by name / unsure; the disposition reads only the decision and the two switches `presence` and `attitude`. The decision MUST NOT read the switches, and the disposition MUST NOT look at the call content again. `pre_tool` has no right to allow: after its rewrite the call still goes through the full decision and disposition.
- **PM-21** File-write rules uniformly use `Write` to match `Write`, `Edit` and `apply_patch`, patch deletion included. The decision is stated by several sources, each speaking for itself, and the conclusion takes the **strictest**: deny > ask by name > unsure > trusted. The only exception: an `allow` written in a permission rule can turn "unsure" into "trusted" (it is a guarantee a person wrote down), but it does not override deny or ask by name. When no source speaks, the conclusion is unsure. For the same permissions and the same call, two implementations MUST reach the same conclusion; there is no order among sources, and "first match wins" does not exist.
- **PM-22** The sources of the decision and what each says (one source speaks only one way):

  | Source | What it says |
  |---|---|
  | Denials built into the tool (dangerous command, undeclared device) and the engine's floor rules (such as `rm -rf /*`) | Deny |
  | Write to a sensitive path (red line, PM-13) | Ask by name (red line) |
  | Permission rule hit (PM-01) | `deny` → deny; `ask` → ask by name; `allow` → trusted (by the exception in PM-21) |
  | Approval opinion built into the tool (the tool declares that this call needs confirmation) | Unsure |
  | Read-only tool (declared read-only in the manifest, foundation DC-04) | Trusted |
  | Path of a file tool: in the `deny` of `paths` / in `allow` / in neither | Deny / trusted / unsure |
  | Command tools and the sandbox (PM-23) | Trusted / deny / unsure |

  Sources are recognised only by the attributes a tool declares (read-only, edits files, command kind, path argument), not by branching on the tool name: a new tool that declares the right attributes falls into the corresponding source automatically.

  The engine writes no "approval exemption list" for any tool: a read-only tool is allowed because of this declaration itself (DC-04), not because of a separate table. For the product to require approval on a read-only tool, one rule `{"tools": "List", "decision": "ask"}` suffices — the rule speaks more strictly than read-only (PM-21 takes the strictest), so the two do not conflict and the engine does not need to change the declaration.

  The source read, packing, asset landing and body read of `Skill` belong to skill loading (SW-03, SW-08), independent of the agent's `permission.paths`, `permission.device_paths` and command sandbox (PM-23). `Skill`'s read-only declaration and the explicit `allow`, `deny` and `ask` rules it hits are adjudicated per PM-21 and PM-24. Product device authorisation, the device operating system's permissions, asset landing isolation and ownership are checked as usual (SW-03, SW-05). Later ordinary tool calls that read, modify or execute skill files are each decided per this chapter.

### Command tools can only be backstopped by the sandbox

Device directory selection uses `permission.device_paths`: the key is the device id in `devices.list`, and the value is that device's complete `paths`, including `write.allow`, `write.deny` and `read.deny`. When there is no entry for that device, the default `permission.paths` is used; paths of different devices MUST NOT be merged into a global permission. A single file selects by the target device, and a cross-device copy is checked as a read on the source device and a write on the target device separately; command decision and sandbox execution use the same device path. `{desktop}`, `{downloads}`, `{documents}`, `{home}`, `{tmp}` are expanded only with the directory facts declared by the executing device. When no extra writable directory has been obtained, no permission is added; when a forbidden directory cannot be expanded, the call is denied, and host paths are not used to fill the value. Reads and scans of file tools are decided only by the explicit `paths.read.deny`. The directory facts and the device path ownership of each call are saved with the complete action when the approval starts, and go into the dispatch row unchanged once approved; approval resumption reuses the original facts and the configuration from before the approval started.

Real directories declared by a device are handled as literal paths: a `*` or `?` inside them MUST NOT become a glob written by the configuration author; only wildcards written in the configuration text are resolved. A tool that declares that it reads or discovers child paths (`scans_children`, such as Grep, Glob, List) MUST NOT validate only the starting directory: when the scan range from the starting point intersects a read-denied subtree, it is denied before any actual read, and the caller is asked to narrow the scan directory; an ancestor `.gitignore` that the scan would implicitly read is subject to the read denial as well. When the device has not explicitly reported `scan_no_follow_symlinks: true` and this call's explicit read-denial list is non-empty, the engine denies the scan. The effective list contains only the explicit read-denial rules of the configuration. Write denials take no part in the decision for reads and scans.

The rules above belong to the path semantics of PM-25 and PM-26: when a subagent has not rewritten the scope, it inherits the device paths in full; the explicit `write.allow` is checked as a parent-scope subset against the default paths and against each device's paths separately, then replaces each write scope; the denial lists are unioned. Device directory permissions MUST NOT be re-added after a subagent narrows. The subagent definition does not open an independent `device_paths` input.

Which path a file tool writes is written plainly in the arguments, so the decision can check it; `Bash` cannot — a `cd` out, a path assembled from variables, a script that writes files: where it will touch cannot be seen in advance. So the boundary of a command is not guessed at decision time but handed to the sandbox, where the operating system intercepts it at execution time (execution device environment spec DV-09..DV-13).

- **PM-23** Command tools (`Bash`) assemble an execution policy by the permission boundary and do not analyse the command content to infer paths. The sandbox policy comes only from the explicit `paths.write.allow`, `paths.write.deny` and `paths.read.deny`. The engine judges only whether this call has a sandbox policy to execute; whether the device has a sandbox takes part only when **a sandbox policy is to be executed**. Whether the policy can be executed is decided by the device (DV-10). A process that moves to the background when the budget runs out is still the same process, and the sandbox and the sandbox escape are not re-decided (DV-11, DV-12, DV-18). There are exactly three cases:
  - **No sandbox policy** (no boundary, or the sandbox escape for this call has been approved): no sandbox is applied, and the statement is **trusted**. The engine sends down `apply_sandbox: false`, `outside_sandbox: false` and no `sandbox_paths`; the device executes as usual and does not look at whether it has a sandbox. The execution result is returned per the Shell, the existing authorisations and the actual command result. Explicit rule `deny`, the PM-13 red line, host authorisation and product authorisation remain independent authorisation boundaries and still take effect; a sandbox path policy MUST NOT be put back onto this call. The no-sandbox statement is not itself an execution authorisation: it says only "this call has no sandbox policy to execute", and the right to execute still comes from the approval or the rule.
  - **A sandbox policy, and the device has no sandbox**: the device explicitly refuses, and the engine MUST hand the model the error code and the specific reason for refusal from the verified receipt, without dispatching a retry. This is a trusted device result (a deterministic `not_executed`); it MUST NOT be turned into asking a person, and MUST NOT fall back to re-dispatching. A rule `allow` does not override it.
  - **A sandbox policy, and the device has a sandbox**: run strictly in the sandbox under the original policy, and the statement is **trusted**; the sandbox generates its boundary from this permission's `paths` (DV-10). Windows multiple write roots promise only the partial write restriction explicitly declared by DV-41, and boundaries such as hard-link aliases are not described as complete isolation; the call basis MUST keep the capability declaration and the restriction note.
  - **Bounded** means: `paths.write.allow` does not contain `*`, or any effective command `deny` is non-empty. Bounded without an approved sandbox escape means there is a sandbox policy. The `paths.write.deny` and `paths.read.deny` in the original permission are sandbox policy inputs: they are sent with the request when a sandbox policy is carried, and are not sent when this call is approved without a sandbox. The Windows write-restriction sandbox follows the device's explicitly declared `sandbox_features` per DV-41: the command does not execute read denials, and read denials do not constitute a command boundary on that backend; when the restricted policy actually received carries `write_denied`, the device denies the command, neither silently ignoring it nor automatically degrading to no sandbox or to re-dispatch. This refusal targets the restricted policy received, and is the other face of the same decision standard as "a call approved without a sandbox carries no `write_denied`". File tools still use the complete read and write denial lists.
  - A sandbox escape request (argument `sandbox_escape_reason` non-empty, DV-12) that is bounded: the statement is **unsure**, and the escape reason is shown with the approval. **Whether the device has a sandbox takes no part in the approval precondition**: on devices with a sandbox and on devices without one, an escape request enters the same approval. Without a boundary the escape is meaningless, and the call is handled as an ordinary command. Once the approval passes, this call is approved without sandbox restriction, is dispatched per "no sandbox policy" above at execution time, is not re-decided, and carries no sandbox paths; if the approval is denied, it is disposed per PM-24 and the command is not executed.
  - The engine system prompt MUST briefly describe when an ordinary command carries a sandbox policy, when an approved sandbox escape carries no policy, and how to tell a sandbox refusal from the reason the device reports.
  - Rules matched by command text (`command_contains`) still speak, but they express intent only and are not a security boundary: a different spelling gets around them, and what really backstops is the sandbox.

### Disposition: is the person present, and what is the person's attitude

- **PM-24** The disposition follows the table below, looking only at the decision, `presence` and `attitude`:

  | Decision | `cautious` | `proceed` | `ai_review` |
  |---|---|---|---|
  | Trusted | Do it directly | Do it directly | Do it directly |
  | Deny | Deny | Deny | Deny |
  | Unsure | Ask the person if present, deny if absent | Do it directly | Hand to the AI reviewer (RV-02) |
  | Ask by name | Ask the person if present, deny if absent | Same as left | Hand to the AI reviewer (RV-02) |

  `presence` takes `attended` (present) / `unattended` (absent). `ai_review` is intelligent unattended operation: what would be denied when unattended is handed to the AI reviewer instead; it does not ask a person and does not look at `presence`. When the disposition is neither "do it directly" nor a decision of deny, the approval hook is asked first (HK-05), and only when the hook does not speak does the table above apply. A red line (PM-13) asks neither the approval hook nor the AI: under `cautious` and `proceed` only a person can release it, and when the person is absent it is denied; under `ai_review` it is denied directly as if the person were absent. "Asking the person" goes through the approval suspension of foundation A-02; "denied because absent" opens no approval and goes directly to `tool.ended(denied)`.

### Subagents: only tightening, disposition follows the main agent

- **PM-25** The `permission` of a subagent definition supports the permission preset reference `preset`, the permission display name `name`, `paths`, explicit rules whose `decision` is `deny` or `ask`, and `description`. First the declared preset is fully expanded, then the explicit fragments are merged per PM-26; the expanded result is checked against the existing parent ceiling and merged, and MUST NOT be rejected merely because a `preset` field is present. `write.allow` MUST be a subset of the parent scope, and the denial lists MUST only grow and MUST NOT shrink; the subset is judged per directory — a child entry is the same as a parent entry or lies under the parent directory, and when the parent contains `*` any child entry is covered. Comparison uses placeholder form, and each agent still expands all the workspace roots of the target device in its own effective configuration (DV-08); `{workspace}/src` is a sub-scope of `{workspace}`, and `{workspace}-old` is not. If the expanded and merged explicit fragments still violate the parent ceiling, a specific widening-field error SHOULD be given, it is not misreported as an illegal preset reference, and the parent permissions are not relaxed automatically (foundation CF-11). A subagent that explicitly rewrites `presence`, `attitude`, `reviewer`, or that writes a `decision = allow` rule directly, is still rejected as a configuration error.

  Every dispatch and follow-up is merged into a complete configuration snapshot when sent: the rules are the current parent rule array followed by the current subagent definition rule array, `paths` takes the legal scope the subagent declares (the current parent scope when it is not written), and the denial lists are unioned; `presence`, `attitude` and `reviewer` always inherit from the parent configuration at send time, and the corresponding values in a subagent preset do not override the parent state. A parent configuration change after sending does not rewrite that delivery; retries, delayed delivery and restarts all reuse the snapshot taken at send time, the subagent takes effect at the intake point of CF-03, and the open step still uses the original configuration per CF-04. Every later send re-runs the parent ceiling check; the first effective permissions MUST NOT be reused, and an old merged result MUST NOT be merged again as a subagent declaration. The producer declares `permission_policy: inherit|custom` together with the raw `permission_fragment: null|object`, updated as the user message is intaken; when the definition is removed, the last declared fragment is re-merged with the current parent permissions. When an old fact lacks the fragment, only an explicit inherit MAY be treated as null; custom or an unknown origin MUST refuse the follow-up and require the definition to be restored, and MUST NOT infer effective permissions backwards. Normalisation, persistence and configuration echo keep the declared `preset` and `name`; the decision reads only the effective switches, paths and rules, and MUST NOT infer permission strength from the reference name, the display name or the description text.

  When a subagent goes beyond its own trusted scope it still gets unsure per PM-22, and the disposition uses the inherited parent switches (PM-24); the parent's denials and red lines cannot be voided by this. The narrowing constraint acts on the expanded result; it is not a prohibition on the permission preset reference.

### Permission presets and the permission description

- **PM-26** `permission.preset` is a permission preset reference; it is looked up in the engine's declared presets only at configuration resolution and fully expanded into `presence`, `attitude`, `paths`, `rules` and `description`. Under the current engine the eight presets in the table below are declared, and no in-request custom preset registration entry is offered. When the reference does not exist, it MUST be reported per `INVALID_CONFIG` pointing at `permission.preset`; even when every other field is written out, an unknown reference MUST NOT be silently treated as a product label or skipped. A pattern assembled by the product and not defined by the engine uses `name` plus a complete permission structure, and does not fill in a `preset` that does not exist (PM-28).

  An explicit key of the main agent overrides the preset's corresponding value, and explicit `rules` are appended after the preset rules without replacing or discarding them; a subagent also completes this step first, then is validated and merged with the parent permissions per PM-25, and does not override the parent switches with the preset's switches. When there is only a reference and no explicit change, the preset's description MAY be reused, and the product is not required to copy default values. A complete main agent permission without `preset` MUST explicitly provide `presence`, `attitude`, `paths.write.allow` and `description`; fragments a subagent leaves unwritten inherit the parent permissions. A preset reference provided by the product is kept through normalisation, persistence, reload and the public configuration read surface, and the state snapshot echoes it per SV-09; expansion is used to obtain the effective fields and MUST NOT erase the reference. The preset name does not directly take part in decision, disposition or AI approval, and permission level MUST NOT be guessed from the name. Adding, removing or renaming is a protocol change. The current eight presets are:

  | Group name | `presence` | `attitude` | `paths.write.allow` | Extra rules | `description` |
  |---|---|---|---|---|---|
  | `readonly` | attended | cautious | `{tmp}` | — | Reading is allowed. The temporary directory reported by the target device is writable; writes elsewhere need confirmation |
  | `readonly_deny` | unattended | cautious | `{tmp}` | — | Reading is allowed. The temporary directory reported by the target device is writable; writes elsewhere are denied directly |
  | `workspace_default` | attended | cautious | `{workspace}`, `{tmp}` | Outgoing operations `ask` | Runs directly inside the workspace; going out of bounds needs confirmation |
  | `workspace_auto` | unattended | cautious | `{workspace}`, `{tmp}` | Outgoing operations `ask` | Runs directly inside the workspace; going out of bounds is denied directly |
  | `full_ask` | attended | cautious | `*` | Dangerous operations `ask` | Runs directly across the whole disk; dangerous operations need confirmation |
  | `full_auto` | unattended | cautious | `*` | Dangerous operations `ask` | Runs directly across the whole disk; dangerous operations are denied directly |
  | `full_access` | attended | proceed | `*` | — | Full access: runs directly across the whole disk; only red-line operations ask |
  | `full_access_auto` | unattended | proceed | `*` | — | Full access, unattended: runs directly across the whole disk; red-line operations are denied directly |

  The `{tmp}` of both read-only presets refers to the actual directory `directories.tmp` reported by the target device of this operation. A macOS device takes the running account's system temporary directory, a Linux device takes the Device process's temporary directory (for example the path named by `TMPDIR`, usually `/tmp` by default), and the private temporary directory convention of a Windows runtime device is in DV-41. When the device lacks usable directory facts, the `{tmp}` entry grants no write permission.

  The extra rules are all locked `Bash` rules with `agents` as `*` and `decision` as `ask`, distinguished by `match.command_contains`:

  - The three "dangerous operations `ask`": `sudo`, `git push --force`, `git push -f`.
  - The five "outgoing operations `ask`": `git push`, `git commit`, `sudo`, `| sh`, `| bash`. The sandbox only manages file reads and writes, not the network (DV-10); pushing code and piping a downloaded script into execution are things it cannot stop, so the two workspace tiers ask by name.

  On the read side there is only a denial list: `paths.read` has only the one item `deny` and no `allow` — when the engine decides a file tool's read it checks only the explicit `paths.read.deny`. The source read of `CopyFile` is decided by the explicit `paths.read.deny` selected for the source device. The command sandbox also uses only the explicit `paths` per PM-23 and DV-10. Writing `paths.read.allow` is rejected as an unknown field at load time. `paths.read.deny` defaults to `[]`, `paths.write.deny` defaults to `[]`, and `rules` defaults to `[]`; default values are defined only once, here. The placeholders `{workspace}`, `{tmp}`, `{home}` keep their placeholder form into the journal. `{workspace}` expands at every path decision to all the declared roots `path` in that agent's effective configuration `workspaces.list` that reference the device of this operation, and each allow or deny rule containing a placeholder expands separately against these roots. The current active workspace and the remembered `cwd` decide only the default device and the base of relative paths (DV-08). When no root matches, an allow entry grants no permission, and a deny entry that cannot be verified fails the operation. Device directory facts are still obtained from the target device. There is no network axis: the engine does not manage the network.

- **PM-27** `permission.description` is a one-sentence permission description the configuration author gives the model; it does not replace the structured effective permissions. When a preset is chosen and its meaning is not explicitly changed, the preset description is used; when `presence`, `attitude` or `paths` is explicitly changed (main agent or subagent alike), `description` MUST be written yourself, otherwise loading is rejected. Only appending `rules`, only changing the display name `name`, and the derived narrowing produced by the parent ceiling do not require copying the default description again. The engine hands the description to the model as is (environment reminder, foundation CF-19) and does not assemble a replacement description itself; the parent's disposition switches and the actual effective paths and rules are always the basis of the permission, and the description text cannot grant permission.
- **PM-28** `permission.name` is an optional string-form permission display name, declared by the product and passed through, persisted and echoed as is as configuration metadata. It is not a preset reference, is not required to hit the engine preset table, generates no switch, path or rule automatically, and takes no part in preset lookup, permission merging, parent-child narrowing, decision, disposition or AI approval input. `name` and `preset` may exist at the same time and are each kept; when no display name is provided, the engine does not fill in the subagent definition from the preset, the description, the current permission or the parent display name. Modifying only `name` MUST yield the same effective permissions and the same decision. The product may use it to recognise and echo its own patterns, but a permission change MUST be submitted explicitly as the corresponding structure. This field carries an outward echo contract, and MUST NOT be deleted as redundant because it takes no part in the permission computation (SDK spec SV-09).

### Configuration and echo examples

Below is a subagent's permission fragment. For a commonly used pattern, writing the reference alone suffices, and the display name can be used for the product's own pattern recognition; after the preset is expanded it MUST still pass the parent ceiling check:

```json
{"permission": {"preset": "readonly", "name": "product_review"}}
```

A pattern the product assembles itself and the engine does not define fills in no false reference. The fragment below only narrows the trusted write scope to the source directory; everything else inherits the parent permissions:

```json
{"permission": {"name": "product_source_scope", "paths": {"write": {"allow": ["{workspace}/src"]}}, "description": "只在各工作区的源码范围内直接写入，处置仍继承父配置"}}
```

These two fields both belong to the source configuration. When the product reads the configuration or a snapshot it keeps them; permission decisions use only the effective permissions and MUST NOT treat the `product_review` or `readonly` strings themselves as the basis of a decision.

## Rules

Permission rules are an array under `permission.rules`: which calls are denied directly, which must ask a person by name, which a person has vouched for as trusted.

| Field | Meaning |
|---|---|
| `tools` | Pattern matching the full tool name (TL-02); `*` matches all tools |
| `agents` | Agent role pattern: `main`, `subagent`, `*` |
| `match` | Optional: the pattern the **arguments** of this call must satisfy, written as `matcher name → string`; the semantics are declared by the tool itself (PM-02) |
| `decision` | `allow` / `deny` / `ask` |
| `reason` | A one-sentence explanation, shown to the model when denying or asking approval |

```json
{"tools": "Bash", "match": {"command_contains": "git push"}, "decision": "ask",
 "reason": "推送代码要人确认"}
{"tools": "Write", "match": {"path_matches": "**/*.env"}, "decision": "deny",
 "reason": "不许改环境变量文件"}
```

- **PM-01** A permission rule is an array under the configuration `permission.rules`, each rule with five fields: `tools`, `agents`, `match`, `decision`, `reason`. A missing field, an unknown field or an illegal value rejects the whole configuration at the format validation stage (foundation DC-02); the array may be empty. The order of the array does not affect the conclusion (PM-21).
- **PM-02** Matching has two layers; do not mix them:
  - **Tool name** (`tools`, `agents`) allows only a whole-segment wildcard (`*`) and exact full names (such as `DispatchSubagent`); prefix, regex or a wildcard in the middle of a name are not supported, and exact matching is judged by string equality.
  - **Tool arguments** (`match`) are judged by the matcher the tool declares for itself: each matcher is answered by the tool that declares it — "do the arguments of this call hit?". When a rule carries a matcher this tool has not declared, the rule as a whole **does not hit** this call (no guessing, not treated as hitting everything). The semantics of a matcher has only the one implementation on the tool side: command tools declare `command_contains` (command substring), path tools declare `path_matches` (path glob, `*` does not cross directories, `**/` matches zero or more directory levels, case-sensitive).
- **PM-03** Abolished.
- **PM-04** When the disposition is "ask the person", the call is suspended per foundation A-02 and waits for approval; both a denial and a timeout are recorded as `approval.ended(rejected | timed_out)` → `tool.ended(denied)`. The suspension and resumption mechanism of an approval belongs to the orchestration layer (foundation "approval and wait"); this chapter only fixes which cases reach "ask the person" (PM-24).
- **PM-05** Orchestration tools are subject to permissions in the same way: a rule may release or tighten any orchestration tool by full name (for example declaring `ask` for `StopSubagent` turns it from "do it directly" into "ask by name"). The engine builds in no exemption for orchestration tools — the seven pass through the same decision, speaking by their own declaration: what they write are this session's own deliveries or views, they cannot change the external world, and all declare read-only (DC-04), so the decision is trusted (PM-22).
- **PM-06** Permissions take effect at step boundaries (foundation CF-03, CF-04): within one step the permissions at the start of this step apply; an approval already initiated is not voided by a permission change.
- **PM-07** Abolished.
- **PM-08** Abolished.
- **PM-09** Abolished.
- **PM-10** Abolished.
- **PM-11** The decision and the disposition must be explainable: the basis of a release is written into `allow_basis` of `tool.dispatched`, and the basis of a denial into `deny_basis` of `tool.ended`, both with the same shape — the decision, the sources that spoke (a rule writes its rule number), which switch the disposition used, who gave the answer (policy / hook / person / AI reviewer), the **handler id** (recorded when the answer comes from a hook; the same slot in `allow_basis` and `deny_basis`), and the reason. The reason for a denial is at the same time the body the model sees, written as one plain sentence according to who denied:

  | Who denied | Body |
  |---|---|
  | Decision (rule, red line, path, sandbox, tool) | "Permission denied: " + reason; when the rule has no `reason`, one plain sentence is given (such as "A rule forbids this call"), and an internal identifier is not used as the body |
  | Person | Without a reason, `The user denied this operation.` With a reason, `The user denied this operation: ` + the original reason |
  | AI reviewer | "AI review denied this operation: " + the reason given by the reviewer |
  | AI reviewer unavailable | "AI review is unavailable, and this operation was denied: " + the failure reason |
  | Person absent | "Unattended: this operation needs approval but nobody can approve it: " + the reason approval was originally needed |
  | Hook | "A product hook denied this operation: " + the reason given by the hook |
  | Hook call failed (denied per `on_failure`, HK-06) | "Hook handling failed (" + failure reason + "), denied by default"; the failure reason is timeout, cannot connect or invalid response |
  | Approval timeout | "Approval timed out, and this operation was denied" + the reason approval was originally needed |

  The model must be able to tell apart "denied by a rule", "denied by a person" and "denied by the AI".
- **PM-12** Abolished.

### A write to a sensitive path is a red line

Why there is a separate tier: files like `.env`, `.ssh/*`, `.gitconfig` are both where credentials live and a code execution channel (editing `.bashrc`, writing `authorized_keys` amounts to getting the next login). Their writes cannot be left to "remembering to write a rule in the configuration": a rule left out, the attitude set to proceed, handed to the AI — any one of these turns writing a credential into one "allowed".

- **PM-13** A write to a sensitive path is a **red line**: when the tool decision finds that this call would write a sensitive path, it states ask by name and carries `redline: true` (PM-22). Per PM-21 the strictest is taken, and a rule `allow` does not override it; a rule `deny` is stricter than it and can forbid this class of writes outright. In the disposition only a person can release it (PM-24): the attitude being `proceed` still asks the person, the approval hook is not asked, and when the person is absent it is denied; `ai_review` does not hand it to the AI, there is nobody to ask, and it is denied directly.

  The criterion is the combination "**sensitive path + write form**", not a path string appearing in a command or argument:

  - Sensitive path: credential files such as `.env`, credential directories such as `.ssh` / `.gnupg` / `.aws` / `.kube`, system directories such as `/etc` (the list is given only by the one definition on the tool side; reads and writes share the same one decision);
  - Write form: for file tools it is the path the tool itself writes (`write_file` / `edit_file`); for command tools it is a closed set of write forms — redirection (`>` `>>` `>|` `&>`, including `2>>`), the file argument of `tee`, the file argument of `sed -i`, the target argument of `cp` / `mv` / `install` / `ln` / `rsync`, the path argument of `truncate`, `of=` of `dd`, one more level judged inside `sh -c "…"`;
  - **Reads are not blocked**: `cat .env`, `grep foo ~/.bashrc` have no write form and are not a red line;
  - A form that cannot be judged (the path comes from a variable, command substitution, deeper nesting) is not treated as a red line: rather leave it to the sandbox to backstop than pretend it was judged.

  The path decision, the actual operation and approval resumption of file tools use the same real object declared by the device; they MUST NOT be judged merely by the lexical name of a symbolic link. For FileTool's single-path producer, the original read-write mode and the on-demand working directory facts, see [`file-paths.md`](./file-paths.md); the rules of PM-02 still match the effective arguments, and the real path declaration does not change the meaning of the match.

- **PM-14** Abolished.
- **PM-16** Abolished.
- **PM-17** Abolished.
- **PM-18** Abolished.
- **PM-19** Abolished.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| 规则数组为空、写操作在 `write.allow` 之外 | 拿不准，按处置表走 | PM-21、PM-24 |
| 两条规则都命中同一次调用，一条 `allow` 一条 `ask` | 点名要问：取最严，与顺序无关 | PM-21 |
| 规则里写了拼在名字中间的通配符 | 格式校验阶段拒绝整份配置 | PM-02 |
| 规则带了工具不认识的匹配式（如给 `Bash` 写 `path_matches`） | 这条规则对这次调用不命中；不会变成"全命中" | PM-02 |
| `match` 里的路径是相对路径、模式写成绝对路径 | 不命中：匹配按参数原样，不做相对/绝对转换 | PM-02 |
| 规则 `allow` 了敏感路径写入 | 仍点名要问：`allow` 压不过红线 | PM-13、PM-21 |
| 规则 `deny` 了敏感路径写入 | 拒绝：规则 `deny` 比红线严 | PM-13、PM-21 |
| 危险命令同时有一条 `allow` 规则 | 仍拒绝：工具自带的拒绝最严 | PM-21、PM-22 |
| 产品对只读工具（如 `List`）声明 `ask` | 点名要问：规则比只读声明严，引擎不用改声明 | PM-21、PM-22 |
| 读取或扫描未被显式拒绝的目录 | 文件工具读取、扫描及 `CopyFile` 来源读取的路径判定只检查显式 `paths.read.deny`。未命中时按其他适用来源判定 | PM-21、PM-22 |
| 只读工具不改开关、只被默认权限用着 | 直接做：可信来自工具自己的只读声明，不是引擎里的免审批名单 | DC-04、PM-22 |
| `proceed` 下写 `.env` | 仍问人：红线只有人能放行 | PM-13、PM-24 |
| `ai_review` 下写 `.env` | 直接拒绝：不交 AI，也不问人 | PM-13、PM-24 |
| `Bash` 里 `echo X >> .env` | 红线：命令类工具的写形态同样算 | PM-13 |
| `Bash` 里 `cat .env` | 不是红线；有沙箱策略时在沙箱里跑，命令的读取只受显式 `paths.read.deny` 约束 | PM-13、PM-23 |
| 有边界、有沙箱的设备上跑普通命令 | 可信，严格按原策略在沙箱里跑 | PM-23 |
| 有边界、没有沙箱的设备上跑命令 | 设备明确拒绝，模型收到设备的错误码和具体原因。确定性 `not_executed`，不回退重派 | PM-23 |
| 有边界、没有沙箱，命令命中规则 `allow` | 仍拒绝：`allow` 压不过拒绝 | PM-21、PM-23 |
| 完全访问且没写 `deny`，设备没有沙箱 | 可信，不套沙箱，照常执行 | PM-23 |
| 有边界的设备上 `Bash` 申请脱箱，设备有沙箱 | 拿不准，脱箱理由随审批展示；设备有没有沙箱不参与审批前提 | PM-23 |
| 有边界的设备上 `Bash` 申请脱箱，设备没有沙箱 | 同样拿不准，进同一道审批，不因设备没有沙箱而拒绝 | PM-23、DV-12 |
| 脱箱申请获批后的执行 | 无沙箱策略：不套沙箱、不带 `sandbox_paths`，按 Shell、既有授权和实际命令结果交回；规则 `deny`、宿主授权、产品授权照常生效 | PM-23、PM-24 |
| 只读子代理要写文件，主代理是 `proceed` | 直接做：判定拿不准，处置用主代理的放手 | PM-25、PM-24 |
| 只读子代理要写文件，主代理是 `cautious` 且在场 | 问人 | PM-25、PM-24 |
| 子代理定义里写了 `attitude` 或 `allow` 规则 | 装载时拒绝 | PM-25 |
| 选了 `workspace_default` 又把 `attitude` 改成 `ai_review`，没写 `description` | 装载时拒绝：改了含义必须自己写说明 | PM-27 |
| 产品自组权限以 `name: team_safe` 标记并写全开关、写入范围与说明，没有 `preset` | 按显式结构生效，回显 `name`，不查预设或认领同名权限 | PM-28、SV-09 |
| `preset` 引用未知名字，即使写全显式权限 | `INVALID_CONFIG` 指向预设引用，不将它当显示名 | PM-26 |
| 子代理引用已定义预设，展开并合并显式片段后的范围超出父权限 | 预设引用本身合法，按具体扩权字段拒绝，不改成不支持 preset；显式片段收窄至父范围后可接受并回显 | PM-25、PM-26 |
| 同一权限同时带 `preset: readonly` 与产品显示名 | 完整展开预设，两个字段各自保留；显示名不改变有效权限 | PM-26、PM-28 |
| 只更换 `name`、不更换预设或规则 | 有效权限、判定、处置和 AI 审批输入不变 | PM-28 |
| 权限配置持久化后重载或经公开读面返回 | 保留声明的 `preset` 与 `name`，不因只用于解析或显示而抹掉字段 | PM-25、PM-28、SV-09 |
| 主代理没有 `preset` 且完整权限缺少开关、写范围或说明 | 装载时拒绝并指出缺少字段；`name` 不能补足权限 | PM-26、PM-28 |
| 执行中途收紧了某个工具的规则或换了开关 | 下一步起生效；已发起的审批不作废 | PM-06 |
| 审批被拒 | `tool.ended(denied)`，正文说明用户拒绝并保留其理由 | PM-11、PM-04 |
| 规则 `deny` 没写 `reason` | 正文给一句人话，结构化依据里仍是规则序号 | PM-11 |
| 对 `StopSubagent` 声明 `ask` | 停止子代理也要先过审批 | PM-05 |

## Key trade-offs

- **Decision and disposition separated**: chosen — "what the operation itself is like" and "what the person wants" are computed separately, and the disposition recognises only two switches. Rejected: one big "mode × decision tier" matrix — every switch added doubles the matrix, and subagents have to apply it once more; also rejected: subagents having their own attitude — "is anybody there, how is approval handled" is the person's attitude towards the whole session, and each subagent having its own set produces the split of "the main agent lets go while the subagent keeps asking".
- **Strictest, not by order**: chosen — every source speaks for itself and the strictest is taken. Rejected: the first hit is the conclusion — rule authors would have to express intent through ordering, and when a subagent appends its rules after the main agent's, one wrong order widens by accident; with the strictest taken, merging is just concatenating the arrays. The cost is that "use one `allow` to override one `ask`" cannot be done; to release, delete that `ask`.
- **`allow` overrides only unsure**: an `allow` a person wrote is a guarantee; it can vouch for an operation "nobody spoke for", but it cannot overturn a red line, a tool denial or another explicit `deny` / `ask`. Rejected: `allow` always releases — one broad `{"tools": "*", "decision": "allow"}` would make the red line meaningless.
- **Read-only is about whether the outside world can be changed, not whether state is written**: tools like the to-do list and the inbox wait write this agent's own records, touching nothing in the user's workspace, the device or other agents; handling them as "has side effects" would only make the normal workflow ask a person every time. Rejected: treating every "wrote state" as having side effects — then the model would need approval even to note down a to-do or wait once for the inbox, and the person looking at that approval has nothing to judge. The cost is that the word "read-only" is broader than its literal meaning: it says the external world cannot be changed, not that there is no write operation at all.
- **No approval exemption list for tools**: a read-only tool is allowed because of the tool's own declaration (DC-04), not because of a separate table in the engine. Rejected: maintaining a list of "these tools need not be asked" — the list and the tools' behaviour would each drift, a new tool not in the list would default to asking, and the product cannot see why it asks. The cost is that when a declaration is wrong (a tool with side effects marked read-only) nobody stops it, and only the defect record on the consistency of manifest declaration and actual behaviour can catch it.
- **Commands rely on the sandbox, not on guessing**: chosen — command tools look only at "does this call have a sandbox policy to execute", and whether the device has a sandbox takes part only when a sandbox policy is to be executed. Rejected: parsing the command to infer paths — shell spellings can never be enumerated, the cell that cannot be judged can only fall back to approval, and once approval releases there is no defence left; also rejected: changing "device has no sandbox" into asking a person and still dispatching with the original sandbox policy — the person cannot see the boundary from the command text either, and the device cannot execute that policy, which turns a deterministic device refusal into an approval that will fail. The cost is that on a device without a sandbox, an ordinary bounded command can only run by explicitly requesting a sandbox escape and being approved.
- **A sandbox escape request does not look at whether the device has a sandbox**: chosen — a bounded escape request always enters the same approval, and once approved this call carries no sandbox restriction. Rejected "only let an escape be requested when the device has a sandbox": then on devices without a sandbox, a bounded permission could never run any command, and the user could only get work done by changing the permission to full access, losing this per-call approval gate. After approval no sandbox paths are carried, because what was approved is precisely "this call without sandbox restriction"; putting the path policy back would mean the approval did not approve the thing it showed the person.
- **Full access applies no sandbox**: with no boundary there is nothing to stop, and applying a sandbox is only one more failure point. The cost is that under full access without a written `deny`, a command can read any path; to protect somewhere, write an explicit `deny`, which creates a boundary, and the sandbox then takes effect.
- **Reference, display name and effective permissions have distinct duties**: the preset reference looks up and expands, the permission display name is for product recognition and echo, and only the effective permissions take part in decision and disposition. Rejected treating an unknown `preset` as a product label: a misspelled reference would be mistaken for custom too; also rejected deleting the reference because it does not directly take part in the decision, or forbidding it because a subagent can only narrow — both would lose the user's choice and the common patterns. A product-assembled pattern uses `name` and explicit permissions, and the engine does not need to guess what a name means.
- **The parent ceiling checks the result, it does not forbid by name**: a subagent candidate is first fully expanded and merged, then checked by the existing mechanism for whether it narrows. Rejected judging wider or stricter by preset name, and also rejected copying only the write scope while dropping the preset's `ask` / `deny` rules; that would lose the actual restrictions. A widening error should point at the actual expanded field; forbidding preset MUST NOT replace validation; this contract adds no general path-intersection or widening-tolerance algorithm.
- **The description is declared by whoever writes the meaning**: chosen — `description` follows the preset or the product, and changing the meaning means rewriting it. Rejected: the engine assembles a sentence from the switches and paths — that is the consumer inferring the meaning, and the assembled sentence cannot express the product's real intent either.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| decision | The stage before disposition: looks only at this call itself and reaches trusted / deny / ask by name / unsure | PM-20..PM-23 |
| disposition | The stage after decision: decides by presence and attitude what happens to unsure and ask by name | PM-24 |
| trusted | Decision: can be done directly | Read-only tools, writes within scope, commands in the sandbox, rule `allow` |
| read-only | Tool declaration: this call cannot change the external world (writes no device file, runs no command, changes no other agent); writing this agent's own records counts too | A trusted source of the decision, concurrency grouping (DC-04) |
| unsure | Decision: nobody vouches for this operation | Writes out of scope, the tool's own approval opinion, sandbox escape |
| ask by name | Decision: a rule `ask` or a red line explicitly requires a person's confirmation | Rule `ask`, write to a sensitive path |
| presence (`presence`) | Main agent switch: `attended` present / `unattended` absent | Whether a person can be asked at disposition |
| attitude (`attitude`) | Main agent switch: `cautious` cautious / `proceed` let go / `ai_review` AI review (intelligent unattended operation) | How unsure and ask by name are disposed |
| bounded | The permission writes a scope that is not the whole disk, or writes any `deny` | Whether a command tool applies the sandbox |
| no sandbox policy | This call has no sandbox policy to execute: no boundary, or the sandbox escape for this call has been approved. Sends down `apply_sandbox: false`, `outside_sandbox: false` and no `sandbox_paths` | Whether the device has a sandbox takes no part; returned per the Shell, the existing authorisations and the actual command result |
| red line | A write to a sensitive path: ask by name, and only a person can release it | PM-13 |
| permission preset reference | `permission.preset`: the configuration reference that looks up an engine-declared preset, kept after expansion for echo | PM-26 |
| permission display name | `permission.name`: product label, passed through and echoed as is, takes no part in the permission computation | PM-28 |
| effective permissions | The structure actually used for decision and disposition after the preset is expanded, the explicit configuration is merged and the parent ceiling narrows | PM-20, PM-25 |
| parent ceiling | The limit imposed by the parent agent's effective structure at dispatch; a subagent candidate cannot widen it through a preset or rules | PM-25 |
| permission description | `permission.description`: one sentence for the model | PM-27, foundation CF-19 |
| permission rule | The array under `permission.rules`; each rule carries a tool pattern, a role pattern, an optional argument pattern, a decision and a reason | One of the sources of the decision |
| content matcher | The "matcher name → string" in a rule's `match`, declared and judged by the tool | Refining rules by tool argument |
| sensitive path | Credential files, credential directories, system directories (`.env`, `.ssh/*`, `.gitconfig`, `/etc`…) | Writing it is a red line; reading it is not blocked |
| write form | The way a call really writes content into some path (writing a file, redirection, `tee`, `sed -i`, the target of `cp`/`mv`…) | Combined with the sensitive path into the red-line criterion |
| decision basis | `allow_basis` / `deny_basis`: the decision, the sources, the switch, who answered, the reason | Into the journal, answering "why" |
| hit | A rule's tool name, role name and content matcher all match the current call | The precondition for a rule to speak |

### Industry terms

| Term | Definition | Used in this chapter for |
|---|---|---|
| glob | A matching notation describing path shape with `*`, `?`, `**` | The semantics of `path_matches` |
| substring match | Judging whether a string contains another piece of text | The semantics of `command_contains` |
