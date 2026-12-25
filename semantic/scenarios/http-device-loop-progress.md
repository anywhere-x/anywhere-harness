---
id: http-device-loop-progress
title: The execution loop keeps renewing the lease and can stop while an HTTP device request is slow
proves: [EX-01, EX-02, EX-06, L-02, L-09, CP-19]
---

English | [中文](http-device-loop-progress.zh.md)

## Given

The agent uses an HTTP device; the first capability query or a file, command, search, asset or process request
may wait for a network response.

## When

1. Execute each kind of device primitive separately, letting the synchronous transport wait for the event loop to
   confirm the request is still progressing.
2. Use a real isolated HTTP service that returns the response headers and delays the body; keep renewing the
   lease and committing with the original execution right during this time.
3. Stop the execution while the body has not yet returned; on another occasion cancel the call during the first
   capability query.
4. Using one product configuration's device data root, complete the compressed-source archiving for two sessions
   separately through the HTTP device, and read the checksum file.

## Then

- The first capability query, request sending and body reading do not hold up the execution loop; renewal and
  stop keep taking effect.
- The call id, data root and request context reach the transport as is; the thread boundary loses no execution
  identity or original request headers in the context.
- A stopped call does not keep writing facts after a late response; when cancelled during the capability query
  stage, no further device operation is dispatched.
- The compressed archiving's capability query and reads and writes likewise allow the loop to progress, and the
  success fact gives the verified device file location.
- Each session's file is under `sessions/<session_id>/compaction/` in the product-configured data root, and the
  two sessions each have their own directory.

## Glossary

- **Execution loop**: the event loop on which the advancing coroutine, renewal and stop hints run together.
