---
id: config-secret-delta
title: Re-encrypting the same key produces no spurious configuration change
proves: [CF-07, CF-17, CF-21, IB-03]
edge: []
---

English | [中文](config-secret-delta.zh.md)

## Given

The model API key and the callback authentication key are sent by the product through transport envelopes. Encryption uses a random nonce, so the ciphertext of the same key can differ on each submission.

## When

1. The user submits an input carrying a model API key and a callback authentication header. While it is still pending, an input with a different API key is submitted under the original request id.
2. After the original input is intaken, the user submits a new input under the same id, re-encrypting the originally identical credentials.
3. The user then submits an input changing only the model API key, and an input changing only the callback authentication header.

## Then

- During the pending period, re-submitting under the same id returns the receipt of the first acceptance, keeping the configuration of the first submission.
- After the first input is intaken, submitting under the same id obtains a new acceptance position. At intake the sealed envelope of the equal-valued credential in the effective configuration is reused, and the journal confirms the input intake with no configuration change.
- Changing the API key records only a change in the model catalogue; changing the callback credential records only a change in Hooks.
- The inbox and the journal keep only sealed values. Neither the inbound transport envelopes nor the credential plaintext enter either place.

## Glossary

- **Sealed envelope**: ciphertext the engine keeps in the configuration and can unseal when the corresponding product request goes out.
