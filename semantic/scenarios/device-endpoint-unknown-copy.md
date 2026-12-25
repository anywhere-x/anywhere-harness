---
id: device-endpoint-unknown-copy
title: A lost write receipt in a cross-node copy keeps the result unknown
proves: [DE-05, DE-06, DV-30, DV-36, EX-04]
edge: [服务接口：跨节点复制已写入但确认丢失, 执行设备环境：两个空间之间 CopyFile 跨节点传输字节]
---

English | [中文](device-endpoint-unknown-copy.zh.md)

## Given

CopyFile has already pinned both ends' real paths, and the source file is no larger than 16 MiB. The file reaches
the target through the cross-node authenticated RPC channel. The write may already have completed at the target,
and the caller has not received a matching completion receipt.

## When

1. The caller checks the source `stat`'s length and SHA-256, and verifies the bounded `read`'s actual length, EOF
   and content digest.
2. The target end receives one complete `write`. The connection is lost on the way back for the receipt, and the
   execution is taken over by another node.
3. The caller reads the target again for the user to check, and observes the original tool outcome.

## Then

- The complete file content is delivered by the authenticated device channel; the hint MessageBus only carries
  hints. In total it is dispatched once before and after the takeover (DE-05).
- The original operation settles as `sent/unknown`. Reading the target only reports the current content, and
  writing again MUST have an explicit new request (DE-06, DV-30, EX-04).
- Only when the source content is complete and the digest checks out does CopyFile issue the atomic write to the
  pinned target (DV-36).
