---
id: private-ipc-capacity-recovery
title: The local private channel delivers requests concurrently and keeps the real execution result
proves: [EW-04, EW-05, N-14]
edge: [运行设施：本机私有通道多路观察并发后反复归还与关闭, 运行设施：本机私有通道长命令执行期间有独立操作, 运行设施：本机私有通道帧超限或回帧丢失]
---

English | [中文](private-ipc-capacity-recovery.zh.md)

## Given

The engine holds the local Device subprocess of each local profile exclusively through one private stdio channel. The product SDK holds its own independent channel. The Device executes on request and gives a receipt.

## When

1. Start a foreground command, wait until it writes the startup marker, then let it keep waiting. At the same time start another session's command, a directory listing and file reads and writes.
2. Start several independent observations concurrently. Cancel one caller's wait while keeping the other observations and commands. Deliver the receipt frames in an order different from the sending order.
3. Close the channel, covering expiry before writing, a missing receipt frame after writing, an oversized frame, and the subprocess not exiting within the shutdown budget.

## Then

- Independent commands and file operations complete before the first command exits. Receipts are paired by the original request, device and Runtime instance. Before writing, an unauthorised operation is still refused by the current authorisation.
- Cancelling a single wait affects no other independent request. Closing reclaims the device-owned resources, and when the exit cannot be confirmed it is explicitly reported. The frame size and the cumulative request budget each take effect.
- A sent side effect lacking a trusted receipt is closed as RESULT_UNKNOWN. A delivered side effect executes at most once, and afterwards it is up to the caller whether to explicitly initiate a new operation.

## Glossary

- **The local private channel** is the stdio pipe between the host and the local device subprocess.
- **RESULT_UNKNOWN** means a sent side effect lacks a trusted receipt.
