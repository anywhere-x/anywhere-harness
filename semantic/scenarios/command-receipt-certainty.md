---
id: command-receipt-certainty
title: Only a consistent command receipt can determine the execution result
proves: [EX-04]
edge: [执行设备环境：启动命令的回执状态与结果确定性矛盾]
---

English | [中文](command-receipt-certainty.zh.md)

## Given

The engine has sent a device request and can check the receipt's request, device and Runtime identities. The calls cover `exec` and `terminal.open`.

## When

1. The device reports completion, a rejection before execution, or a failure after actually running. The command may end with a non-zero exit code.
2. An old remote receipt is received that omits the failure certainty.
3. Receipts are received that complete but lack certainty, reject yet declare a known result, or report failure contradictorily.

## Then

- Completion MUST declare `known`, and a rejection before execution declares `not_executed`. When the actual result cannot be confirmed, declare `unknown`; a non-zero exit code can still serve as a known command result.
- A missing failure certainty is handled as unknown.
- A contradictory receipt is rejected. The sent request is still result unknown.
