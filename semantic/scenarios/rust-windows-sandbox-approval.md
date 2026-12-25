---
id: rust-windows-sandbox-approval
title: An approved Windows model command executes under the frozen write scope
proves: [DV-09, DV-10, DV-41, PM-23, PM-24]
---

English | [中文](rust-windows-sandbox-approval.zh.md)

## Given

On Windows, a real Rust Engine and the built-in Local Device; a synthetic model proposes a command through the
public interface. The configuration allows writing directory A and the device's private temporary directory,
explicitly denies reading B; the rules require the user to approve this command.

## When

1. Wait for the approval record to be committed; check the capability fields and the frozen write roots obtained
   from the device probe.
2. Confirm nothing was dispatched early, then approve the original command.
3. Wait for the real device execution, the model result being sent back and the Run completing.

## Then

- The approval basis keeps the complete partial-write-restriction capability the device declares, and does not
  fill values in from the operating-system type.
- Writing A succeeds, reading B succeeds, and an attempt to write B is refused. Approving the same command does
  not loosen the original write scope, and the model receives the execution result.
