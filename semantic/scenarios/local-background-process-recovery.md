---
id: local-background-process-recovery
title: The local device's exit winds down in-flight commands and registered background processes
proves: [BP-03, BP-07, BP-08, EW-05, EX-04]
---

English | [中文](local-background-process-recovery.zh.md)

## Given

Two independent local device executions have started, simulating a missing launch receipt and a registered
background process respectively.

## When

1. The first time, terminate the device process when the command has started but the trustworthy receipt has not
   yet returned.
2. The second time, terminate the device process after the background-process registration has been committed.
3. Both times the same engine confirms the old device's exit and pairs the replacement instance.

## Then

- The first time closes out as sent with the result unknown, and registers no background process.
- The second time closes out as lost in the persistent directory, deletes the active registration, and leaves
  only one notice saying the exit status is unknown; the notice's `reason` is `runtime_ended` and `wake=false`.
- Each of the two commands launches only once.

## Glossary

- **Trustworthy receipt**: a response verified by device identity and request pairing that can be used to
  determine this operation's outcome.
