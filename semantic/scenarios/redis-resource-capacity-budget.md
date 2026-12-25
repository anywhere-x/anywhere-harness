---
id: redis-resource-capacity-budget
title: Redis bounded connection reuse, the total budget and DNS subprocess cleanup
proves: [MB-08, N-13, SK-13]
---

English | [中文](redis-resource-capacity-budget.zh.md)

## Given

The same engine process has message bus, event pipe and live document clients; name resolution or a network read may not return for a while.

## When

1. Several clients fill the connection capacity, then new Redis requests are made.
2. Release one lent-out connection, let the original client's request go on, then have another client request a connection.
3. Make resolution fail, time out or be cancelled, and go on making subsequent requests.
4. Have the response to one ordinary command arrive in batches and exhaust the total budget. Another client keeps an observation subscription, and publishes a document delta after the ordinary command's two-second budget has passed.
5. Provide the resolver subprocess with an environment containing a sensitive marker, then start it through the engine.
6. Close the client while name resolution is unfinished, while the TCP connection is established but not yet handshaken, and while waiting for the Redis handshake response, respectively, then make new requests.

## Then

- Redis physical connections per process are at most eight; when all are busy, unavailable is reported immediately, and existing requests are not cancelled.
- An ordinary command reuses an idle connection, and under capacity pressure borrows only idle connections of other observation requests. When observation requests fill their own quota, existing requests, run hints and readiness probes can still proceed.
- A closed client reclaims idle connections, and an in-progress connection establishment keeps its slot until cleanup ends. A late TCP connection MUST actually be closed, a lapsed handshake sends no subsequent command and establishes no new connection, and the original request ends within the budget. A closed client rejects new requests.
- DNS resolver subprocesses are at most eight; a cancellation or timeout MUST terminate and reclaim the subprocess, then release the resolution and connection slots, leaving no unkillable resolver thread.
- The DNS, connection establishment, sending and reading of an ordinary request share a two-second cumulative budget, and each read can only use the remaining time. A subscription can still receive new document deltas after the ordinary command's budget expires. Idle observation periods release the ordinary connection for new commands to reuse.
- The native system resolver receives the hostname to resolve, and the engine appends the port. The resolver subprocess's environment is empty, and the sensitive marker enters neither the subprocess environment nor the logs.

## Glossary

- Cumulative budget. The upper time limit for one ordinary command from the start of the request to obtaining the complete response.
- Observation subscription. A reader that keeps waiting for document deltas. It does not hold an ordinary Redis connection while idling.
