---
id: device-https-listener-reject
title: With TLS material missing, insecure or invalidly paired the device explicitly refuses to start, and a slow handshake takes no slot
proves: [DV-42, DV-44, DV-45, DV-46]
edge: [执行设备环境：监听地址是非回环地址，只给证书、只给私钥或两者都不给, 执行设备环境：证书与私钥都可读但配对无效, 执行设备环境：证书文件可被其他账户或所属组写入、是符号链接、不是普通文件或内容不是可解析的 PEM, 执行设备环境：私钥文件允许其他账户读写、属于其他账户、是符号链接或硬链接、不是普通文件，或内容不是可解析的 PEM, 执行设备环境：监听地址是非回环地址，参数无法解析或含未知参数, 执行设备环境：握手停滞或过慢, 执行设备环境：握手完成后请求头迟迟不发或连接超时, 执行设备环境：磁盘上的证书被替换为配对无效的一对]
---

English | [中文](device-https-listener-reject.zh.md)

## Given

The same Linux device; operations intends to have it listen on a non-loopback address. The test certificate and private key are all placed in an isolated temporary directory; a validly paired, normally started TLS listener is also running, and the connection slots are known.

## When

1. Start on a non-loopback address, giving only the certificate, only the private key, and neither, in turn.
2. Give a readable but unpaired certificate and private key.
3. Give material failing permissions or type: the certificate file writable by other accounts or the owning group, the certificate a symbolic link, the certificate not an ordinary file; the private key readable and writable by other accounts, the private key owned by another account, the private key a symbolic link or hard link, the private-key content not parsable PEM.
4. Start on a non-loopback address, but with an unparseable address, or smuggling in an unknown argument.
5. Against the normally running TLS listener, first initiate as many handshakes as there are connection slots, each stalling and not continuing; then initiate a normal HTTPS request from another machine. Then have a connection that has completed its handshake be slow to send its request headers.
6. Replace the certificate on disk with one not pairing with the current private key, then stop the device normally and restart it.

## Then

- Every start in steps 1 to 4 explicitly fails and exits with fixed wording: it binds no address, emits no ready line, falls back to neither plaintext nor loopback. The failure output echoes no file path, file content, PEM fragment or raw error text of the TLS library, and the private-key content appears in no output.
- Once the stalled handshakes have filled the slots, they are closed at the handshake time limit and the slots released; a normal HTTPS request from another machine can then complete its handshake and receive the same receipt as usual. A connection that has completed its handshake but does not send request headers is closed by the same header-read time limit and connection time limit as loopback plaintext.
- When restarting in step 6, the new certificate does not pair with the current private key, so the device refuses to start and does not listen; the one running before that is unaffected by the on-disk replacement.
