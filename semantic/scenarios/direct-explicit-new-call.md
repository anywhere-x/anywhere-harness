---
id: direct-explicit-new-call
title: Every explicit Direct call is a brand-new operation
proves: [DO-11, DV-31]
---

English | [中文](direct-explicit-new-call.zh.md)

## Given

A Direct call has the current product authentication, an explicit device definition and an authorised scope. The
engine keeps no cross-request execution identity for Direct, provides no reconnect or automatic-resend path, and
the device provides no execution idempotence.

## When

1. The caller explicitly calls the device's file write, directory creation, deletion, move or command execution,
   carrying no extra execution-intent field.
2. The caller calls explicitly again with the same request id and modifies the operation arguments.
3. The caller hands the same request id to another independent Engine and explicitly initiates a new operation.
4. The SDK receives a connection error where it may have executed but lacks a trustworthy result; a caller whose
   permission has been revoked requests a device operation again.

## Then

- Every explicit Direct call is a brand-new operation and may execute again; the engine MUST NOT replay an old
  result, refuse a changed argument or promise execution deduplication because of the same request id.
- Every operation obtains this device sample again and prepares a new ticket and a new deadline; it MUST NOT use
  Engine memory to recognise the original call or share tickets across nodes.
- The SDK MUST NOT produce an extra execution-intent field; it keeps the explicit authorised scope and MUST NOT
  bypass the current authentication because Direct has no session business identity.
- When it may have executed but the result is missing, it honestly reports unknown and the SDK does not recommend
  a blind resend; the engine will not resend automatically, and the caller must explicitly initiate another new
  operation. A revoked permission still refuses execution.
