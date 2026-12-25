---
id: model-live-retirement-recovery
title: A failed draft cleanup after a model call ends leaves no duplicate progress
proves: [SV-03, SV-13, MB-02, MB-06, N-13, V-26]
edge: [服务接口：模型调用已提交但构思条目删除失败，执行继续下一步]
---

English | [中文](model-live-retirement-recovery.zh.md)

## Given

One of the agent's runs contains consecutive model calls. The first call has committed its fact — success, failure or interrupted — but the communication deleting its live draft failed, and the empty draft entry is still there; this run has not ended yet and may be waiting for a tool result.

## When

1. The next model call begins, and the new empty draft and the old draft briefly exist together; the running tool output and the live progress of other agents or runs are kept at the same time.
2. An ordinary document publication or background maintenance re-reads the current live entries and the corresponding model-call completion fact; let the first read, the document publication and the deletion fail respectively, then restore communication.
3. When the model call has committed a failure but the current step is still open, try cleaning up first. After takeover, commit that step's failure outcome, then clean up again. Keep the live progress produced by attempts whose model result is uncommitted.
4. Switch producers between document publication and live deletion, and let the new producer write its own progress under the same entry key.
5. Discard the original observation hint and replace the observation publisher, then maintain again; also add more than one hundred ended model steps and a new step with no completion fact.

## Then

- The old call's body, thinking, tool arguments, draft and retry hints are all cleaned up eventually; the new call with no completion fact, the still-running tool output and other runs' progress are kept, without waiting for the whole run to end.
- Once a successful model result commits, the model preview of the same step can be cleaned up, even while the tool is still executing. A failed open step can be cleaned up only after the step outcome commits. Attempts whose model result is uncommitted are kept. Cleanup matches committed facts by product, session, agent, run and step number, and applies during suspension as well.
- Nothing is deleted until the document hint publishes successfully; a failed read, publication or deletion breaks no model execution, and later maintenance rediscovers and compensates from the directory that still has live entries, relying on neither the original process's hints nor its retry list.
- A late cleanup keeps the new producer's entry under the same key. One compensation reads the committed step range of the same run and cleans up at most one hundred confirmed step numbers from the live snapshot per batch, leaving the remaining entries for the next round. The number of journal reads is zero when confirming the step range. When a projection cannot be verified, the corresponding entry is kept.
- An ordinary public read gains no journal-query capability; the in-memory and Redis live stores follow the same order, and when the client reconnects it carries no old draft any more.

## Glossary

- Model-call completion fact: the committed model-call record, whatever the outcome — success, failure or interrupted.
- Compensation: re-reading the persistent facts and redoing the live-entry cleanup that failed before.
- Producer: the executor holding the live-write qualification of the moment.
