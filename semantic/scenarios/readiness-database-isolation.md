---
id: readiness-database-isolation
title: The readiness probe is isolated from the business database connections
proves: [SK-13]
edge: [服务接口：数据库探针遇到表锁、无响应连接或挂起 DNS]
---

English | [中文](readiness-database-isolation.zh.md)

## Given

The node needs to query the database's aggregate runtime metrics. The business connections may all already be occupied, and the database may also be blocked by a table lock or not answer after a connection is established.

## When

1. Check readiness while the business connections are all occupied.
2. Lock the table the probe needs to read, or make the connection end not answer, while launching several probes.
3. Check readiness again after the fault is cleared.

## Then

- The probe is independent of the business connections, and a normal database can still give the aggregate result.
- At most one probe per storage instance is in flight, a blocked check fails within a fixed budget, and it neither occupies a connection indefinitely nor leaves a background query behind.
- During the fault the readiness entry returns 503, and after the fault is cleared it recovers, changing no execution facts or message data.

## Glossary

- **business connection**: a database connection used for committing facts, renewing and ordinary reading and writing.
- **probe**: a read-only check used only to judge whether the node meets the conditions for receiving new traffic.
