---
id: live-execution-lifecycle
title: Live progress is kept through silence and uniformly cleaned up at run end or takeover
proves: [SV-13, MB-06]
edge: [服务接口：活动执行长时间没有新输出, 服务接口：执行结束或被接手后旧事件仍能续读]
---

# Live progress is kept through silence and uniformly cleaned up at run end or takeover

English | [中文](live-execution-lifecycle.zh.md)

## Given

The same live progress is kept by the in-memory and the Redis component separately, with model body, tool output and tool input arguments already present. The run has not ended, and a tool or the model may go a long time without producing new output.

## When

1. Write a live entry and go silent, with no read or write operation keeping the content alive in the meantime; check that the component has scheduled no deletion expiring by time.
2. After the silence reopen the whole snapshot, and go on appending body to the original entry.
3. Remove the remaining entries of a run that has already ended, confirming that other runs' entries are unaffected; write new run progress again.
4. On takeover clean up the old progress, then write and continue reading events again.

## Then

- During the silence the entries' metadata, body and input arguments stay complete; survival cannot depend on timed renewal, polling or new output.
- The snapshot after the silence is identical to the one before, and appending goes on using the original entry and the correct position; the version increments only with an actual change.
- A run's end deletes only that run's remaining entries, and takeover cleans up old progress; the two components give the same result.
- Cleanup produces an event through an explicit operation, and the version is not zeroed; an old position still retained in the pipe can still see the cleanup and the new progress after it.
- When a single entry is superseded by a persistent document or explicitly ended by the producer, the existing remove rule still applies, and the whole round's progress is not cleared.

## Glossary

- Silence: the model or a tool is still executing and no new progress is written for the time being.
- Uniform cleanup: the cleanup of remaining progress explicitly initiated by the run-end or takeover path, not a lifetime guessed from a cache clock.
