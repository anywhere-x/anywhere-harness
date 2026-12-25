---
id: device-endpoint-cross-node-reconnect
title: A cross-node reconnect of a device endpoint
proves: [DE-03, DE-04, DE-05]
edge: [服务接口：跨节点调用遇到不同 Runtime 的合法重连, 服务接口：旧 close、续期或到期清理晚于新连接]
---

English | [中文](device-endpoint-cross-node-reconnect.zh.md)

## Given

The product host first establishes a connection through node A; afterwards an executor on node B issues a device file write. The endpoint binding exists stably in the database, and records the node currently holding the socket, the random connection_id and the Runtime. The product host also keeps its original physical jobs, not treating connection establishment as a job-cleanup command.

## When

1. During the write the device reconnects from a new Runtime to node C with a normal product JWT, still declaring the same stable device and the bound endpoint.
2. After the database commits the new connection_id and Runtime, node B's next new operation is forwarded to C by the database's current route; requests received by the old connection are not automatically resent.
3. Node A's old socket belatedly sends close and renew; afterwards an expiry cleanup runs.

## Then

- The binding and the current connection are persisted separately; the new connection atomically replaces the current route in the database, and the new Runtime needs no manual takeover approval (DE-03, DE-04).
- A new dispatch uses only the current route; the RPC uses an explicit address and an independent routing credential, and file bytes return through the bounded channel, not through the message hint bus (DE-05).
- An old close, renew and cleanup cannot delete or overwrite the new connection_id; node_id is not used as a fence (DE-03, DE-04).
- The new Runtime's connection neither takes over nor kills the original Runtime's jobs, and a pending result in the old connection is handled by the original delivery facts (DE-04).
