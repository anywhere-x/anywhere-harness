---
id: config-withdrawn-delta-chain
title: After a configuration message is withdrawn, the delta chain is recomputed by the messages that actually survive
proves: [CF-02, CF-03, CF-21, IB-04, IB-08]
---

English | [中文](config-withdrawn-delta-chain.zh.md)

## Given

The agent already has an effective configuration. Two complete configuration messages are queued in the inbox, the latter inheriting the former's system prompt, permissions or device settings and changing only the model; the intaking party has already obtained a candidate snapshot.

## When

1. The earlier message is withdrawn using another connection, then the actual intake is committed.
2. As a control, the intake is made to take the session lock first, and then another connection withdraws.
3. In another case a third configuration is committed after the candidate snapshot, advancing the current authoritative baseline, then the surviving message in the original candidate is intaken.
4. The derived views are cleared and rebuilt from the journal.

## Then

- A successfully withdrawn message enters neither the journal nor the configuration contribution for surviving messages; the surviving message's complete system prompt, model, permissions, devices and deletion fields take effect correctly.
- Deltas are computed against the authoritative configuration within the transaction and the actual intake order; a same-plaintext key keeps reusing the sealed envelope in the correct baseline.
- The configuration source and request id advance to the last configuration actually consumed; the rebuild yields the same configuration and context.
- When the intake completes first, the withdrawal explicitly reports consumed, and the original complete batch takes effect correctly.

## Glossary

- **Delta chain**: the changes each configuration records relative to the actually previous effective complete configuration.
