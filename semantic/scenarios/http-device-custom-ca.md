---
id: http-device-custom-ca
title: An HTTP device connects by its own CA certificate
proves: [DV-39]
edge: [执行设备环境：HTTP 设备的 CA、握手或重定向不符合声明]
---

English | [中文](http-device-custom-ca.zh.md)

## Given

The product has a standalone HTTPS device. The device's issuing CA is not in the caller's system root pool. Another HTTPS device uses a certificate verifiable by the caller's system root pool.

## When

1. The product requests identity probing, a capability query and a file operation using the first device's public CA bundle.
2. Switch in turn to the other device's certificate, a wrong host name, an expired server certificate and a missing CA bundle.
3. Request a wrong type, an empty value, a private key mixed in, and an over-long CA bundle, each in turn. The device also tries to use a redirect to make the caller access other addresses.

## Then

- Only the specified CA can verify the first device's TLS connection. Its root pool affects no other device. When the CA field is omitted, a system-trusted HTTPS device and an explicitly configured HTTP device are still accessible.
- No request is sent when the first TLS handshake fails. No actual operation is sent when identity probing or the capability query is redirected. When a redirect is received after an actual operation has been sent, result unknown is kept and nothing is resent.
- A wrong configuration is refused before any network request is initiated. There is no redirect request, plaintext retry or credential echo.
