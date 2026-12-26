---
title: Device HTTPS listener
artifact: design
carrier: markdown
---

# Device HTTPS listener

English | [中文](https-listener.zh.md)

This chapter belongs to the [execution device environment spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Listen address and transport

By default the device executor offers a plaintext HTTP listener on the local loopback address only, for the engine or an SDK on the same machine to connect directly. Without this chapter, an engine on another machine that wants to connect directly to this device has only two routes: open the plaintext listener on an external address (anyone who can reach that port can read the device token), or put another reverse proxy doing TLS in front of the device (one more process to configure, upgrade and manage certificates for). Both routes hand "whether the device can be called safely from outside" to something outside the device.

This chapter governs the boundary of the device executor's own TLS listener: when it may listen on an external address, how the certificate material is read, how the handshake counts as a resource, and how authentication and receipts differ from loopback plaintext. The rule for the caller verifying the device certificate is on the other side, see DV-39; checking the anonymous identity probe against the stable device id is in DV-40.

### Listen address and transport

- **DV-42** The listen addresses of the device executor fall into two classes. A local loopback address MUST listen as plaintext HTTP when there is no TLS material, behaving the same as when there is a loopback listener only. A non-loopback address MUST be given both the certificate file and the private-key file, pairing validly at start, and only then may it listen; when only one is given, neither is given, or the pairing is invalid, it MUST refuse to start, MUST NOT bind that address, and MUST NOT fall back to plaintext. A loopback address with a validly paired certificate and private key both present MUST listen as TLS.

- **DV-43** The TLS listener and the loopback plaintext listener MUST go through the same device authentication, the same set of routes and the same set of receipts: identity probing, capability query and every operation check the current credential, the authorised identity and resource ownership per DV-28, and operation results are handed back in the one device request envelope of DV-26. The TLS layer MUST NOT introduce identity forwarding: the caller's identity MUST NOT be derived from request headers such as `Forwarded` or `X-Forwarded-For` or from the connection origin, and device authentication MUST NOT be skipped or relaxed because of them.

### Certificate material

- **DV-44** The private-key file MUST be read the same way as the device credential-digest file: it does not follow symbolic links when opened; the read, owner, permission and link-count checks are made against the same already-open file; the file MUST belong to the device process's effective account, be an ordinary file, be readable and writable by that account only and have a link count of one, and it is read up to a fixed size cap. The certificate file is public material: it MUST be opened and read in a single bounded pass, not follow symbolic links, and reject a file writable by other accounts or the owning group. When either file does not exist, does not meet the conditions above, or its content is not parsable PEM, it MUST refuse to start per DV-46. The output of a failed start MUST NOT echo the file path, the file content, a PEM fragment or the raw error text of the TLS library; the private-key content MUST NOT enter logs, ordinary responses or any file created by the device (DV-30).

- **DV-46** The TLS configuration MUST be loaded and validated completely once at start, and only afterwards are the listen addresses bound and the ready line emitted. Validation includes that both materials are readable per DV-44, the certificate chain is parsable, and the private key pairs with the public key in the certificate. A failure at any step MUST explicitly fail and exit with fixed wording, MUST NOT listen, MUST NOT emit the ready line, and MUST NOT degrade to plaintext or loopback. Arguments that are themselves illegal (an unparseable address, an unknown argument, a repeated argument) are likewise rejected before binding.

### Handshake and resources

- **DV-45** The stage from accepting a connection to reading the complete HTTP request headers is governed by connection protection and the header-read time limit. The TLS handshake counts into that stage and additionally has an independent handshake time limit. If not completed within the limit, the connection is closed and that stage's resources are released. The handshake and the request headers still use the original time limits. Once the request headers have been read, the whole connection does not exceed that request's body deadline plus the receipt deadline; this deadline wraps until the JSON receipt or the timeout error is written into the socket, and when the peer does not read those bytes away, at the deadline the connection MUST be closed and the slot released. Once the request has been parsed, the upper bound is that request's own body deadline plus the receipt deadline; before parsing completes, the upper bound is the body deadline plus the longest receipt deadline this listener can give. A follow stream that is already open does not go through this deadline and follows that observation's own closing rule. After the request headers have been read, each request is handled independently per its current authorisation, single-frame size and its own deadlines. An operation in progress takes up no slot waiting for a handshake or headers.

### Certificate replacement

- **DV-47** A running Device process MUST keep using the certificate and private key loaded at this start, MUST NOT hot-reload, and MUST NOT re-read the files to replace the certificate. A new certificate and private key take effect after being reloaded and validated per DV-46 at the next normal start; files replaced on disk while running do not affect the copy the current process has loaded.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| 监听地址是回环地址，未给证书与私钥 | 明文 HTTP 监听，行为与只有回环监听时相同 | DV-42 |
| 监听地址是非回环地址，只给证书、只给私钥或两者都不给 | 拒绝启动，不绑定地址，不退回明文，失败输出不回显路径与内容 | DV-42、DV-46 |
| 证书与私钥都可读但配对无效 | 拒绝启动，不绑定地址，不输出就绪行 | DV-46 |
| 证书文件可被其他账户或所属组写入、是符号链接、不是普通文件或内容不是可解析的 PEM | 拒绝启动，不绑定地址，失败输出不回显路径与内容 | DV-44、DV-46 |
| 私钥文件允许其他账户读写、属于其他账户、是符号链接或硬链接、不是普通文件，或内容不是可解析的 PEM | 拒绝启动，不绑定地址，失败输出不含 PEM 片段或 TLS 库原始错误 | DV-44、DV-46 |
| 证书文件是其他账户可读的普通公开文件 | 照常加载；证书是公开材料，不要求仅当前账户可读 | DV-44 |
| 监听地址是非回环地址，参数无法解析或含未知参数 | 在绑定之前拒绝，不监听 | DV-46 |
| 回环地址带齐配对有效的证书与私钥 | 按 TLS 监听；明文连接到同一端口不能取得设备操作 | DV-42、DV-43 |
| 通过 TLS 发起身份探测、能力查询与操作，或用错误令牌发起操作 | 与回环明文完全相同的认证结果与回执 | DV-43、DV-28 |
| TLS 请求携带 `Forwarded` 或 `X-Forwarded-For` 等转发头 | 不从这些头推导身份，设备认证照常 | DV-43 |
| 握手停滞或过慢 | 到握手时限即关闭该连接并释放名额，其他连接不受影响 | DV-45 |
| 握手完成后请求头迟迟不发或连接超时 | 沿用与回环明文相同的头部读取时限与连接时限 | DV-45 |
| 请求头读完后正文慢到接近 body 期限，回执在回执期限内写完 | 回执完整交回，写入已发布 | DV-45 |
| 请求头读完后正文超过 body 期限 | 拒绝或关闭连接，不发布这次写入 | DV-45 |
| 请求头读完后调用方不读回执 | 到该请求的 body 期限加回执期限即关闭连接并释放名额 | DV-45 |
| 运行中磁盘上的证书或私钥文件被替换 | 当前进程继续使用此次启动加载的那一份，不受影响；下次正常启动时按 DV-46 重新校验后生效 | DV-47 |
| 磁盘上的证书被替换为配对无效的一对 | 当前进程不受影响；下次正常启动拒绝启动，不监听 | DV-46、DV-47 |

## Key trade-offs

- **Without TLS material, loopback only**: chosen — "a non-loopback address may listen only when the pairing is valid; missing one refuses to start". Rejected: "non-loopback addresses may also use plaintext" — the device token would pass over the network in plaintext, and anyone who can capture packets on that route could take it and execute commands as the device; also rejected: "automatically fall back to loopback when material is missing" — operations believes the device is reachable from outside while it is actually reachable only locally, and this silent misalignment is far harder to diagnose than a start failure. The cost is that the device cannot start on a configuration error, so the failure MUST be explicit (DV-46).
- **TLS changes only the transport, not the authentication**: chosen — TLS and plaintext share the same device authentication, routes and receipts, and the TLS layer produces no identity. Rejected: "trusting forwarding headers from a reverse proxy" and "identifying by connection origin" — the device's caller identity is declared by the device authorisation envelope and verified per request (DV-28); one more identity derived from the connection creates a second identity source, and when the two disagree nobody can say which prevails. The cost is that TLS protects only the transport and does not reduce the device's token check on every request.
- **The private key is read as the current account's private file; the certificate as a trusted public file**: chosen — the private key follows the secure read of the device credential-digest file (not following symbolic links, checking owner, permissions and link count on the same descriptor, a fixed size cap), and the certificate, as public material, may be readable by other accounts but must be opened in a single bounded pass, not follow symbolic links and reject being writable by other accounts or the owning group. Rejected: "reading the private key as an ordinary file" — once another account can read the private key it can impersonate the device; also rejected: "checking the path's permissions and then opening" — the file may be replaced between the check and the open, and what the check saw and what is actually read are not the same file. Also rejected: "requiring the certificate to be readable by the current account only" — the certificate is itself public material, and forcing this tighter only keeps certificates distributed by convention as `0644` from loading; but someone else writing the certificate equals being able to replace the device identity, so the "must not be writable by others" condition is kept.
- **Loaded once at start, no hot reload**: chosen — the running Device process keeps using the certificate and private key loaded at this start, and a new certificate takes effect at the next normal start. Rejected: "watching the files and reloading while running" — that would require keeping one more file-watch and reload state machine in the device process, and a mid-reload failure, rollback and concurrent handshakes would each need separate rules, while the device's own running keeps no state (DV-30); also rejected: "the device offering a reload interface" — that is a new entry on the device, and who may call it and how it is authenticated would need separate rules again. The cost is that after a certificate is renewed the Device process MUST be restarted to take effect; certificate renewal and replacement follow the product's existing rotation capability, and this spec adds no entry for it.
- **Connection protection covers the handshake and header reading**: an idle or stalled connection occupies waiting resources only for a limited time. The handshake and the request headers still use the original time limits. After the request headers are read, the deadline wraps until the receipt is written into the socket; even if the peer does not read, the connection MUST be closed on time and the slot released; already-open follow streams are the exception and follow that observation's own closing rule. After parsing, the cap is that request's own receipt deadline, not lifting a short request to the listener's longest tier. Rejected: "wrapping body and receipt in one budget from accepting the connection" — waiting for the request headers would eat into the body's and the receipt's time. Also rejected: "the deadline wrapping only until the receipt is computed, with writing the socket counted separately" — if the peer stops before reading, the connection and the slot have no upper bound. After the headers have been read, the Device advances operations at each request's boundary.

## Glossary

| Term | Definition |
|---|---|
| listen address | The IP address and port at which the device executor accepts connections; divided by whether the address is the local loopback address into a loopback address and a non-loopback address |
| loopback address | A listen address that can be connected to only from the same machine (such as `127.0.0.1`, `::1`) |
| TLS material | The certificate file and private-key file the device executor needs to listen with TLS; the certificate file contains the certificate chain, the private-key file the private key pairing with the certificate's public key |
| valid pairing | The certificate chain is parsable, and the private key corresponds to the public key in the certificate; validated by the device at start |
| handshake | The process by which the two sides exchange information and confirm keys when a TLS connection is established; before the handshake completes, the request content is unreadable to the device |
| connection slot | The cap on the number of connections waiting for a TLS handshake or HTTP request headers. Loopback plaintext and TLS share this cap |
| ready line | The line the device executor writes to stdout when it has finished starting, carrying the actual listen address |
