---
id: device-https-listener
title: The device listens on an external address with a validly paired certificate, and authentication and receipts are the same as loopback plaintext
proves: [DV-42, DV-43, DV-44, DV-47]
edge: [执行设备环境：监听地址是回环地址，未给证书与私钥, 执行设备环境：回环地址带齐配对有效的证书与私钥, 执行设备环境：通过 TLS 发起身份探测、能力查询与操作，或用错误令牌发起操作, 执行设备环境：TLS 请求携带 `Forwarded` 或 `X-Forwarded-For` 等转发头, 执行设备环境：证书文件是其他账户可读的普通公开文件, 执行设备环境：运行中磁盘上的证书或私钥文件被替换]
---

English | [中文](device-https-listener.zh.md)

## Given

The Rust Device executor runs on a Linux machine. Operations holds a certificate and private key pair issued by a private issuing authority: the certificate file is an ordinary public file readable by other accounts too, and the private-key file is readable and writable only by the account running the device. An engine on another machine has configured that authority's CA as this device's dedicated root pool (DV-39). On the same device there is also a loopback plaintext listener started as things stand, serving as the control.

## When

1. Start the device on a loopback address, giving neither certificate nor private key.
2. Start the device on a non-loopback address, giving a validly paired certificate and private key.
3. The engine requests, over HTTPS in turn, identity probing, a capability query and one file operation; then requests the same operation once more with a wrong device token.
4. Attach the `Forwarded` and `X-Forwarded-For` request headers to one request over TLS, claiming to come from another caller.
5. Connect to the same external port with plaintext HTTP.
6. While the device is running, replace the certificate and private-key files on disk with another pair; the engine makes the same operation over HTTPS again. Then stop the device normally, restart it with the new pair, and the engine makes the same operation a third time.

## Then

- A loopback address without TLS material listens as plaintext HTTP, and identity probing, capability query, operations and receipts are item by item the same as the control's loopback plaintext.
- A non-loopback address with a validly paired certificate and private key both present listens as TLS, emitting a ready line carrying the actual listen address; the certificate file being an ordinary public file readable by other accounts does not affect loading.
- Identity probing, capability query and operations over TLS obtain exactly the same authentication results and receipts as loopback plaintext; a wrong token is refused with the same error code, and the receipt shape is the same.
- A request carrying forwarding headers derives no caller identity from those headers: the authentication result is the same as without forwarding headers, and the device token is still verified.
- A plaintext HTTP connection to that port obtains no device operation.
- After the on-disk files are replaced while running, the current process keeps using the certificate loaded at this start, and the engine's second operation succeeds as usual; after a normal stop and a restart with the new pair, the engine passes verification with the new certificate and completes the third operation.
- Throughout, the output of start and running contains no private-key content, file path or PEM fragment.
