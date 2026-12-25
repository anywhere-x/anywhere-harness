---
id: http-device-expected-id
title: Even with a correct HTTPS certificate, the user-confirmed device id is still checked
proves: [DV-40]
edge: [执行设备环境：HTTP 设备 TLS 有效但稳定设备编号不符]
---

English | [中文](http-device-expected-id.zh.md)

## Given

The user has confirmed the remote device's stable id for the product. The HTTPS server holds a valid certificate the engine trusts.

## When

1. Submit this stable id in a direct device call and in an Agent session. The HTTPS server's anonymous discovery returns another device id.
2. Keeping the same device address, certificate and credential, switch to a declaration that matches the anonymous discovery.

## Then

- When the ids disagree, only anonymous identity probing is received. The device token, the capability query and the actual operation are none of them sent, and the actual operation stays `not_sent/not_executed`.
- When the ids agree, run facts are obtained through the authenticated capability query, and the actual operation is then sent. When a change of the stable device id takes effect, the old identity facts are not reused.
