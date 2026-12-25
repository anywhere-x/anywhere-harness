---
id: subagent-agent-name
title: The agent name is fixed with the creation fact - use what was given, otherwise take the template display name
proves: [BL-30, SA-02, SA-06, BL-01, BL-03]
edge: [地基：派遣时给了代理名称, 地基：派遣时没有给代理名称, 工具与权限：派遣的代理名称只含空白, 工具与权限：派遣的代理名称超长或含控制字符]
---

# The agent name is fixed with the creation fact - use what was given, otherwise take the template display name

English | [中文](subagent-agent-name.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The main agent `m`'s effective configuration has two subagent definitions:
`explore` (label "探索者") and `reviewer` (label "审查员", with the label omitted). The permission rules release `DispatchSubagent`.
The product has subscribed to the main agent's observation stream.

## When

1. The model dispatches the first subagent: `template=explore`, `name="日志侦探"`. After the subagent is created, the main agent calls `ListSubagents`,
   the product reads the subagent directory from the public directory read surface, and receives the subagent directory in the main agent snapshot from the observation stream.
2. The product changes the `explore` label from "探索者" to "探路者" and makes the new configuration take effect, then reads the list, the directory read surface and the observation stream once more.
3. The model dispatches another subagent by `explore`, this time without `name`; and dispatches another by `reviewer`, likewise without `name`. Read the list and the directory.
4. The model dispatches three more times: once with `name` as an empty string, once with `name` as pure whitespace, and once with `name` as " 排查员 " with leading and trailing spaces.
5. The model dispatches two subagents by `explore`, both with `name` written as "日志侦探".
6. The model dispatches with `name` written as "🛠️ 修复-①", and reads back its agent name.
7. The model tries three more non-compliant `name`s: one of 65 characters, one of 22 Chinese characters (66 bytes), and one with a line break in the middle.

## Then

- Step 1: the list, the directory read surface and the subagent directory in the observation stream all show "日志侦探", consistent in all three places; its template name is still `explore`,
  and the template's display name is still "探索者" — agent name and template display name are two fields, and neither overrides the other.
- Step 2: the created subagent's agent name is still "日志侦探", and it is not written back when the template label changes; subagents newly dispatched from then on without a name
  get the new label "探路者".
- Step 3: the two subagents dispatched without a name have the agent names "探索者" and "审查员" respectively — the former takes the template's label at that time,
  and the latter's template omits a label, so it takes the template name. These two names are likewise fixed with the creation fact.
- Step 4: an empty string and pure whitespace are both handled as "no agent name given", the dispatch goes through as usual without an error, and the agent name takes the template display name; the one
  with leading and trailing spaces is dispatched as usual, and its agent name, with the leading and trailing spaces removed, is "排查员".
- Step 5: both dispatches succeed, and both subagents' agent names are "日志侦探", told apart by their own subagent ids; neither is rejected nor renamed.
- Step 6: the agent name is as is "🛠️ 修复-①", not translated, transliterated or replaced with question marks.
- Step 7: all three are rejected before dispatch with the error code `invalid_params`; no subagent is created, no delivery is written, and the list and the directory
  gain no extra row.

## Glossary

- **Agent name**: the name given to this subagent at dispatch; it is fixed with the creation fact and used only for display.
- **Template name**: the subagent definition's `name`, used at dispatch to choose by which definition a new subagent is created.
