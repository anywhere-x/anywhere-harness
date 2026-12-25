---
id: config-no-keyring
title: Without a master key ring the transport public key is still delivered, and a closed-list transport envelope cannot be sealed
proves: [CF-13, CF-17]
edge: [地基：部署配置不写主密钥环, 地基：封闭清单位置收到 `$enc` 但部署没有主密钥环]
---

# Without a master key ring the transport public key is still delivered, and a closed-list transport envelope cannot be sealed

English | [中文](config-no-keyring.zh.md)

## Given

The deployment configuration has no master key ring. The process is already up. The product can obtain the transport public key anonymously.

## When

1. The product reads the transport public key.
2. The product wraps the model key into a transport envelope and delivers it with the create-session request.
3. Another request carries no key at all, declaring only the model name.

## Then

- The transport public key is returned as usual (no master key ring does not cancel the transport public key).
- The request carrying a transport envelope is rejected: 400, stating that this deployment cannot seal; the response does not describe this as "must be a sealed envelope", and carries no key plaintext. The journal has no record of this configuration.
- The request without a key can create a session: no master key ring does not mean the process cannot start.

## Glossary

- **Master key ring**: the multi-version key set in the deployment configuration; if not written, there is none.
- **Transport public key**: the public key the product uses to wrap transport envelopes; assembled separately from the master key ring.
- **Transport envelope**: `{"$enc": "<ciphertext>"}`.
- **Sealed envelope**: `{"$secret": {kid, nonce, ct}}`, which appears only after the boundary.
