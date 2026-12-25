---
id: config-change-hints
title: Environment reminders - snapshot comparison, injected at step boundaries
proves: [CF-19]
edge: []
---

# Environment reminders - snapshot comparison, injected at step boundaries

English | [中文](config-change-hints.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. Two requests switch the model and add names to the devices; there is also one successful workspace switch.

## When

1. The first step boundary (no `environment` key in tool state yet): inject the **baseline** — the current model, the current permissions, and the current workspace and the list of all available workspaces in Markdown format. The current workspace carries a stable ID, the device description, the declared system and shell, and the actual working directory; a single workspace, several workspaces on one device, and workspaces across devices are used separately, including the case where the current directory differs from the configured work root. Undeclared environment fields are not inferred. The current device and working directory are computed by `facts.device_state.resolve`. This environment snapshot is written into the tool-state `environment` key at the same time.
2. The next user message switches the model identity and changes the names in the workspace list: after the intake takes effect, the next step boundary compares snapshots — one entry for the model domain (`model_switch`), one for the workspace list (`workspace_list_change`, grouped by device) — injecting only the items with differences, and writing the new snapshot back.
3. The product submits a configuration selecting another workspace. After the configuration is intaken, the snapshot comparison at the step boundary finds that the current active workspace has changed, and injects a Markdown-format `workspace_switch` stating the workspace ID, name, device description, declared system and shell, and the current working directory that have taken effect. The complete workspace list is not repeated; the position is after all tool results.
4. Only `temperature` is changed, keeping the model identity, permissions and position unchanged.

## Then

- The reminders are all `input.received` (kind=system_notice, source=environment), landing in the journal and entering the context, and takeover rebuild does not repeat them (source-key idempotency).
- The kind sequence: `model_init/permission_init/workspace_init` → `model_switch/workspace_list_change` → `workspace_switch`.
- Changing only `temperature` produces no environment reminder. The committed baseline is restored when a run is taken over, and not injected again.
- The model and permission reminders use Markdown headings; a model switch keeps the original model, the current model and the input capabilities, and the permission description keeps the product's original text.
- The baseline and list changes are grouped by device id, the same device's information appears only once, and each workspace still has its own name, id and root directory. A single workspace does not repeat the list; when the work root and the current directory are the same they are merged, and when different both can be told apart.
- Both initialisation and switching state that relative paths are based on the actual current working directory and that commands execute in that directory; the configured work root is not treated as the current directory after a tool adjusted it, and the reminder body is not treated as a new machine protocol.

## Glossary

- **Environment snapshot**: the set of environment fields the model needs to know, assembled by the environment-reminder producer from the read-only view, with a format version; comparing the previous and the next one yields the baseline or the differences.
