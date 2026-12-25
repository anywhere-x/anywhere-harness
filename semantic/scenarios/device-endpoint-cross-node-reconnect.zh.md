---
id: device-endpoint-cross-node-reconnect
title: 新 Runtime 重连后跨节点写入走新代次，旧关闭不删路由
proves: [DE-03, DE-04, DE-05]
edge: [服务接口：跨节点调用遇到不同 Runtime 的合法重连, 服务接口：旧 close、续期或到期清理晚于新连接]
---

[English](device-endpoint-cross-node-reconnect.md) | 中文

<a id="given"></a>

## 前提

产品宿主先通过节点 A 建立连接，之后一个执行者在节点 B 发出设备文件写入。数据库中 endpoint 绑定稳定存在，并记录当前 socket 所在节点、随机 connection_id 与 Runtime。产品宿主同时保留原有物理 job，不把建连看作 job 清理命令。

<a id="when"></a>

## 经过

1. 写入期间设备以正常产品 JWT 从新的 Runtime 重连到节点 C，仍声明相同稳定设备和已绑定 endpoint。
2. 数据库提交新 connection_id 与 Runtime 后，节点 B 的下一条新操作按数据库当前路由转给 C；被旧连接接收的请求不作自动重发。
3. 节点 A 的旧 socket 迟到发送 close 与 renew；随后执行到期清理。

<a id="then"></a>

## 应该看到

- binding 与当前连接分别持久化；新连接以数据库原子替换当前 route，新的 Runtime 无需人工接管批准（DE-03、DE-04）。
- 新派发只使用当前 route；RPC 使用显式地址和独立路由凭证，文件字节经有界通道返回，不经消息提示总线（DE-05）。
- 旧 close、renew 和 cleanup 不能删除或覆盖新 connection_id；node_id 不作为 fence（DE-03、DE-04）。
- 新 Runtime 的连接不会接管或 kill 原 Runtime 的 job，旧连接中的未决结果按原有送达事实处理（DE-04）。
