---
id: process-callback-loss
title: A temporary disconnect keeps the registration, and the execution environment ending delivers one quiet notification only
proves: [BP-03, BP-05, BP-07]
edge: [执行设备环境：设备重启后进程不见了]
---

# A temporary disconnect keeps the registration, and the execution environment ending delivers one quiet notification only

English | [中文](process-callback-loss.zh.md)

## Given

Because the foreground budget expired or the inbox yielded, a tool explicitly moved the same command to the background. The registration keeps the stable device identity declared by the start response, the original Runtime identity, the process id and the call id. The device only answers requests and proactively calls no engine.

## When

1. The network is temporarily down, the current authentication is refused, or the device list temporarily has no usable connection; the waiter backs off and keeps the registration, not guessing lost.
2. The engine restarts and the remote device's Runtime is unchanged: the waiter is rebuilt by the original registration, the original command goes on running, and nothing is re-executed or taken over into another Runtime.
3. The original Runtime shuts down normally or its private worker receives the host pipe EOF: through the same shutdown entry, stop the background process group this round's tool explicitly managed and its ordinary descendants.
4. A new Runtime, for the original registration's stable device/Runtime identity, explicitly returns `runtime_ended` and `wake=false` after the current authorisation passes. That the execution environment has ended does not claim that all physical processes were cleaned up successfully.
5. Repeated waiting, concurrent settlement, or user abandonment meeting settlement: along the original same-transaction settlement entry, write one notification and delete the registration only while the original call identity still matches.
6. An old registration has no complete Runtime identity evidence: the current Runtime is not filled in and runtime_ended is not generated; the original query continues, and normal completion or explicit non-existence can still close it out; when ownership cannot be confirmed it stays unresolved, handed to offline disposal or the user's explicit abandonment.

## Then

- The network, an arbitrary `PERMISSION_DENIED` and `RUNTIME_INSTANCE_MISMATCH` are none of them guessed as the Runtime having ended; only the structural fact after authentication with the current same stable device can close out.
- The `runtime_ended` notification is lost, the reason being "execution environment ended"; it is written only once and the registration deleted, producing no new `run.started`, proactively waking nothing and not lifting an existing run's inbox wait. A normal step boundary can still take in the real notification, and ordinary silent progress and normal command outcomes keep their original wake rules.
- Closing the software closes only the Local Runtime / embedded engine it owns, and a standalone remote Device goes on running. A service an ordinary foreground success started on its own with `&`/`nohup` does not become managed because it has descendants. The unmanaged get no proactive cleanup signal, the output-observation FD still closes with the host, and the writer may meet EPIPE/SIGPIPE under ordinary PIPE semantics; liveness is not promised, the output is not taken over, and no spool is added; a standalone service redirects by itself or is handed to a service manager. cleanup complete describes only the scope of the managed cleanup.
- The managed basis is only the tool's explicit foreground-to-background branch; a shutdown concurrent with registration leaves no process that is already managed yet not cleaned up.
- On POSIX, for the original managed child not yet reaped, check and terminate the original group within the same owner lock; the host MUST NOT additionally waitpid(-1) / auto-reap. A historical PGID whose leader is already reaped is no longer pursued, and descendants that cannot be confirmed are given the fixed non-secret cleanup_unverified diagnosis. The cleanup guarantee for a deliberate new session / leaving the group, or for the engine process that owns the registration being hit by SIGKILL, is still subject to platform limits, and the exit callback is not passed off as a force-kill guarantee; whole-tree cleanup on Windows is not implemented or accepted.

## Glossary

- **Managed background process**: after the tool budget expires or the inbox yields, the same process explicitly declared `backgrounded=true` by the device.
- **Runtime end**: the original execution environment no longer holds the execution right; a different fact from a temporary disconnect or from physical processes having been cleaned up successfully.
- **unresolved**: insufficient evidence of the original execution environment's ownership, so the outcome cannot be decided automatically.
