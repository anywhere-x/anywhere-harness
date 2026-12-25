---
id: tool-param-order
title: Tool arguments are generated in declaration order, and the command card sees the intent first
proves: [TL-15]
edge: [工具与权限：发往模型的参数模式按键名重排, 工具与权限：Bash 调用不带 intent, 工具与权限：intent 里有会命中规则的文字而 command 里没有]
---

# Tool arguments are generated in declaration order, and the command card sees the intent first

English | [中文](tool-param-order.zh.md)

## Given

The model can call `Bash`, `Write` and `Edit`. The product wants, while the arguments are still being generated, to show on the command card what this command is for, and on the file card which path is being changed. The permission decision looks only at the command itself (PM-23).

## When

1. When the manifest is handed to the model, the arguments of `Bash` appear in the order `intent`, `command`, then the remaining fields; `intent` is the intent shown on the command card, and may be left unfilled. The tool description requires it to be filled in every time, and to be written before `command`.
2. The request body sent to the model keeps this order, with no reordering by key name. The path of `Write` comes before the content, and the path of `Edit` before the original text and the new content; the tool description requires outputting the path first and then the content. The field names are unchanged.
3. One `Bash` call carries no `intent`: the command executes as usual. Another carries `intent`: the permission decision is the same as the same command without it.
4. `intent` carries text that would hit a rule, and `command` does not: the decision still looks only at `command`. The arguments of this dispatch in the journal keep `intent` as is; the execution request sent to the device has no argument named `intent`, and the command body does not contain this text either.

## Then

- The model sees the intent first and then the command; the file tools see the path first and then the content.
- A command without an intent can still execute, and the permission decision does not change because an intent was added.
- The intent does not enter the device execution request as an argument named `intent`, nor is it in the command body; the dispatch row still keeps it.

## Glossary

- **Intent** means the `Bash` argument `intent`, shown on the command card, saying what this command is for.
