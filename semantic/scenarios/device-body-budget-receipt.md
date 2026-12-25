---
id: device-body-budget-receipt
title: After the request headers are read, a body that approaches the body deadline can still hand back the published write
proves: [DV-45]
edge: [执行设备环境：请求头读完后正文慢到接近 body 期限，回执在回执期限内写完, 执行设备环境：请求头读完后正文超过 body 期限, 执行设备环境：请求头读完后调用方不读回执]
---

English | [中文](device-body-budget-receipt.zh.md)

## Given

A device is accepting HTTP calls. The handshake time limit and the request-header read time limit keep their original values. The body deadline and receipt deadline of this write are held by the device itself; a production run still uses the original deadlines, and in a test these two spans may be replaced with shorter values. The caller has already obtained an admission that is still valid.

## When

1. The caller sends the request headers at once, then sends the body at a controlled pace up to close to the body deadline but not beyond it.
2. The device finishes writing within the receipt deadline and hands back the receipt.
3. Another call likewise sends the request headers first, but the body is slow to beyond the body deadline.
4. Another call finishes sending the request but never reads the receipt.

## Then

- The first call's HTTP receipt is complete: the write has completed, the result certainty is known, and the file has been published to the target path.
- The second call is refused or the connection is closed, and there is no write of this call at the target path.
- The fourth call's waiting slot is released when the request headers have been read. That connection is kept until the request's body deadline plus receipt deadline, and closed at that point.
