---
id: postgres-business-resource-deadlines
title: PostgreSQL business waits expiring, and own resources reclaimed on shutdown
proves: [N-08, N-13, N-14]
edge: [运行设施：PostgreSQL 业务 SQL 或锁等待不返回]
---

English | [中文](postgres-business-resource-deadlines.zh.md)

## Given

The node uses a PostgreSQL business connection pool with a capacity cap. The business total budget is the smaller of the connection-timeout configuration and ten seconds, covering an outer transaction or one standalone read; nested transactions share the outer budget. A legitimate large query exceeding the budget cannot wait for ever either. The database readiness probe uses independent resources.

## When

1. Other calls fill the connection pool, and the waiter repeatedly receives pool-state changes; another connection goes through name resolution, multi-address connection and handshake waits in turn.
2. A business connection waits on a long query, a database lock, packet loss after having connected, or the transaction body pauses for now outside a database call.
3. A nested transaction keeps executing, or exits a transaction body that already has an exception after the deadline has passed.
4. The database has committed, but the client cannot receive the commit response; another path closes its own connection pool during a query or connection.

## Then

- Queueing, resolution, each connection attempt, execution and the outer transaction share a monotonic total deadline; notifications, the next statement and nested transactions reset the deadline none of them. The resolver subprocess is actually terminated on timeout or shutdown and waited to exit, leaving no resolution thread behind.
- A timeout closes its own underlying connection; a lock wait, a network wait and an idle transaction can none of them occupy the connection pool for ever. The server-side statement, lock and idle-transaction timeouts keep limiting the transaction resources left behind after a broken connection.
- Shutdown first wakes the waiting operations, and the task holding the connection reclaims the underlying connection. When the shutdown completes, own connections idle, lent out and being established have all been reclaimed, the related resolution tasks have exited, and the connection slots have been returned. Other connection pools can keep working.
- The native business exception and the transaction body's existing exception stay as they are; a connection that cannot be safely recovered is discarded. A lost commit response means only that the result is unknown; it is not claimed to be rolled back, not retried automatically, and no commit-success notification is sent; a standalone read may still see the facts that have already been committed.
- Unix sockets, numeric addresses and explicit addresses connect directly. Declared hosts are tried in configuration order, the next one is tried only on a continuable connection error, and all attempts share the remaining budget. Connection reuse does not resolve again. An unsupported service-file configuration is explicitly refused at construction.

## Glossary

- Monotonic total deadline: the remaining time counted from the start of one outer database operation, unaffected by system wall-clock adjustment or by staged retries.
- Result unknown: the client cannot confirm the commit result; the database may have committed, or may not.
- Discard: after the connection is closed it cannot be returned as a reusable connection.
