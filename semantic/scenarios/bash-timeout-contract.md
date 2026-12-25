---
id: bash-timeout-contract
title: Bash's foreground wait budget follows the device contract
proves: [TL-04, DV-18, DV-26]
edge: [执行设备环境：`Bash` 的前台等待预算达到或超出范围]
---

# Bash's foreground wait budget follows the device contract

English | [中文](bash-timeout-contract.zh.md)

## Given

The agent uses `Bash` in the running device's workspace. The tool manifest has been provided to the model.

## When

1. The model omits `timeout_ms` and executes a command that completes immediately.
2. The model executes this command with the tool range's lower bound and upper bound respectively.
3. The model requests execution with a value one millisecond below the lower bound and one millisecond above the
   upper bound respectively.

## Then

- The tool manifest publishes `Bash`'s actual range. The lower bound is 1000 milliseconds, and the upper bound
  comes from Device v11's `exec.timeout_ms` parameter contract. The default value comes from the same contract's
  client default.
- The default request hands the default value to the device. The lower-bound and upper-bound requests hand the
  explicitly given values to the device unchanged. All three requests explicitly allow a budget move to the
  background.
- Both out-of-range calls end with `invalid_params` before tool dispatch, and the device receives no corresponding
  request.
- The error body the model receives writes out the `timeout_ms` argument and the millisecond unit, states
  explicitly that the argument is below the lower bound or above the upper bound and gives the corresponding
  bound. The body gives the valid integer range inclusive of both ends, explains the default value when the field
  is omitted, and states explicitly that the command has not been launched.

## Glossary

- **Foreground wait budget**: the duration `Bash` waits in the foreground for the command to exit, in
  milliseconds. A process still running when the budget is reached moves to the background.
