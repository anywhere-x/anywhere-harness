---
id: hook-node-reachability
title: The node taking over calls the same hook address, and an unreachable one is handled by the original failure policy
proves: [HK-01, HK-06, HK-08, CF-08]
edge: [工具与权限：钩子 URL 只有发起节点可达]
---

# The node taking over calls the same hook address, and an unreachable one is handled by the original failure policy

English | [中文](hook-node-reachability.zh.md)

## Given

Node A intakes a configuration carrying a hook address and a failure policy, and the address is callable from A.
Node B reads the effective configuration in the same database, but B's network cannot reach the address.

## When

1. A calls the hook successfully, and B then rebuilds the same configuration.
2. B calls the original address, using the deny and the pass failure policy respectively.

## Then

- The address and the policy are restored from the intaken configuration; the address is not swapped and no other default endpoint is guessed (CF-08, HK-01).
- B records that it cannot connect and denies or continues per the handler's original declaration; a single call is not retried automatically (HK-06, HK-08).
- A hook address MUST be reachable by every node that may advance or take over (HK-01).

## Glossary

- **Node taking over**: the other node that restores the agent's effective configuration from the same database and continues the execution.
