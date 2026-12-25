---
id: readonly-default-permission
title: A read-only declaration executes directly under the unmodified default permissions
proves: [DC-04, PM-22]
edge: [工具与权限：只读工具不改开关、只被默认权限用着, 工具与权限：产品对只读工具（如 `List`）声明 `ask`]
---

# A read-only declaration executes directly under the unmodified default permissions

English | [中文](readonly-default-permission.zh.md)

## Given

The agent uses the default permissions; the read-only tool explicitly declares read-only, because it does not change the external world.

## When

1. Call the read-only tool (such as `List`) through the real tool socket, and read the dispatch basis and the approval journal.
2. Compare the permission switches before and after the call, and contrast with a rule by which the product explicitly tightens the read-only tool.

## Then

- The default permissions have not been changed to proceed; the call completes directly with no approval suspension; the trusted basis comes explicitly from the `readonly` declaration (DC-04, PM-22).
- An explicitly tightened rule may still require approval, without modifying the tool declaration or an engine-internal list (PM-22).

## Glossary

- **Read-only declaration**: the `read_only` field by which a tool's producer states that it does not change the external world.
