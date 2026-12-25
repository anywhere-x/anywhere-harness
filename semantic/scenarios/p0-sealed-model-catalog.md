---
id: p0-sealed-model-catalog
title: The first input uses encrypted catalogue-model credentials
proves: [CF-07, CF-17]
---

# The first input uses encrypted catalogue-model credentials

English | [中文](p0-sealed-model-catalog.zh.md)

## Given

Two isolated engines each start from an empty database, both have a transport key, and only one is configured with a master key ring. The product submits the model catalogue using transport envelopes, and the model service can verify the synthetic credentials in the call.

## When

1. The product creates a session on the engine with the master key ring and submits a message using the catalogue model. The model credential is delivered with the configuration as `$enc`.
2. After the model service confirms receipt of the credential, it delivers a plain-text answer. Once the Run is formally closed, the persistent facts, state and timeline are verified independently.
3. On the engine without a master key ring, the first input is submitted with the same-shaped configuration, and the write-boundary receipt and persistent facts are checked.

## Then

- With a master key ring configured, the input is accepted, the model service receives the correct credential, and the Run closes normally.
- The persistent journal saves the re-sealed `$secret`. The journal has neither the original transport envelope nor the credential plaintext. The public state, timeline, principal list and journal read surface deliver neither the original transport envelope nor the credential plaintext.
- Without a master key ring, the entry returns `400 INVALID_CONFIG`, the error response contains no credential or envelope, and this submission writes no persistent fact.

## Glossary

| Term | Meaning |
|---|---|
| Transport envelope | An `$enc` value the product wraps with the engine's transport public key |
| Master key ring | The deployment key configuration the engine uses to seal credentials persistently |
| Sealed envelope | The `$secret` value the engine uses to persist credentials after verifying them at the boundary |
