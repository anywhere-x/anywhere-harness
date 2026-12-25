---
id: config-secrets
title: Sealing configuration secrets - transport envelope in, master-key sealing, the closed list, decryption on the way out
proves: [CF-07, CF-17]
edge: [地基：封闭清单位置（api_key/token/auth）出现明文, 地基：`$enc` 解密失败或解出的明文里再嵌 `$enc`/`$secret`]
---

# Sealing configuration secrets - transport envelope in, master-key sealing, the closed list, decryption on the way out

English | [中文](config-secrets.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. The master key ring has two versions (k1 old, k2 active), and transport encryption and decryption are injected by callback (the test verifies only the engine-side logic).

## When

1. The product delivers a configuration: the values of the four closed-list positions (`model.api_key`, `devices.list[].token`, `hooks[].auth_secret`) are wrapped as `{"$enc": "…"}` transport envelopes; any position outside the list can also be wrapped in `$enc` (declarative encryption, CF-17).
2. The engine takes it in (`receive_config`): it unwraps the transport envelopes — a value unwrapped at a closed-list position is at once sealed with the active master key into `{"$secret": {kid, nonce, ct}}`; a value unwrapped outside the list keeps its plaintext (transport protection is not sealing).
3. **Bare plaintext** appears at a closed-list position (not wrapped in `$enc`): the write boundary rejects it directly — preventing a product code bug from leaking a plaintext key into the journal.
4. The unwrapped plaintext nests `$enc`/`$secret` again: rejected (preventing nested injection).
5. Before an outbound call (calling a model, connecting a device, sending a hook) `open_for_outbound`: `$secret` is unsealed into a temporary plaintext copy, discarded after use; in the journal, logs and API responses it is always in ciphertext form.

## Then

- No plaintext key exists in the processed configuration (a full-text search of the JSON serialisation finds none).
- The sealed envelope's kid is the active version; after rotation the ciphertext under the old kid can still be decrypted (rewind recovery is complete by nature: restoring an `input.received` row is restoring the configuration together with its secrets, CF-07).
- Replaying an already sealed configuration into the boundary is idempotent (`$secret` is kept as-is).
- The error of a failed transport decryption does not carry the plaintext out.

## Glossary

- **Transport envelope**: `{"$enc": "<ciphertext>"}`, encrypted by the product with the engine's transport public key; may appear at any position.
- **Sealed envelope**: `{"$secret": {"kid", "nonce", "ct"}}`, inline ciphertext encrypted by the master key.
- **Master key ring**: the multi-version key set in the deployment configuration; `active` marks which one new encryption uses.
- **Closed list**: the four configuration positions that must arrive in `$enc` form; registered by contract, not a heuristic.
