---
id: bash-sandbox-diagnostics
title: The model sees the command sandbox policy and the device's reason for refusal
proves: [PM-23, DV-09]
---

English | [中文](bash-sandbox-diagnostics.zh.md)

## Given

The workspace's default permissions restrict the command's write scope. The running device can execute Shell but
lacks the sandbox this command needs.

## When

The model issues an ordinary Bash call after receiving the system prompt. The device receives the restricted
policy and refuses before launch, and the receipt carries the specific reason.

## Then

- The system prompt says to send a sandbox policy when the command has path boundaries, and not to send one when
  there are no boundaries or the sandbox escape for this call has been approved. The model recognises a sandbox
  refusal by the reason the device reports.
- On the next round the model receives the device's error code and specific reason. The device receives the
  command only once, and does not launch or retry with a no-sandbox policy.
