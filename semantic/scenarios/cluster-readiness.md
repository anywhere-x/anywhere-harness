---
id: cluster-readiness
title: Cluster readiness
proves: [SK-13]
edge: [服务接口：节点缺少集群密钥、实时通道故障或进入排空]
---

English | [中文](cluster-readiness.zh.md)

## Given

The load balancer needs to judge whether a node can receive new requests. The node may still be able to answer the liveness check but lack the cluster key, have an unavailable real-time channel, have patrol failed, or have entered draining.

## When

1. The node is fully configured and patrol has completed a round; request the readiness entry anonymously.
2. Make the real-time channel unavailable or stop patrol, and check again.
3. Let the node enter draining, and check whether it is still declared able to receive new traffic.
4. Create a pending delivery record, then read the aggregate diagnostics.

## Then

- A normal node returns 200, and a node lacking a required cluster item or with a dependency fault returns 503.
- A real-time channel fault does not change the existing database-check meaning of the liveness entry.
- A draining node immediately no longer declares itself ready.
- The diagnostics show the delivery backlog and the patrol and advancing statistics, containing no session identifiers, message bodies, address configurations or credentials.

## Glossary

- **ready**: the node currently meets the conditions for receiving new traffic.
- **draining**: first leaving the new-traffic allocation, then completing the exit by the existing execution-right rules.
