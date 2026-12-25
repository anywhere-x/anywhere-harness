---
id: fork-inherited-subagents
title: Chained forks keep static subagent references to the final source
proves: [F-01, F-07, V-03, SV-09]
---

English | [中文](fork-inherited-subagents.zh.md)

## Given

The main agent of A dispatches X; B forks from A and then dispatches Y. Every dispatch has explicit call arguments and a child receipt, and the main-agent ids of the sessions may differ.

## When

1. Fork C from B, then fork D from an old run boundary of B earlier than its fork marker.
2. Rewind B to the old run boundary, then fork E; rebuild and cold-read B, C, D and E.
3. Delete the source A and keep reading C's agent observation; also fork with no child receipt, with a duplicate child receipt, and with an empty history reference.
4. In the new session, try to send a follow-up to X; record the queries and the ordinary status updates during the read-only observation.

## Then

- X in C is fixed to point to A, and Y to B; D and E keep only the X involved in the actually copied prefix, and do not bring in Y.
- Each item is exactly the source session, the original agent id, the first dispatch's definition name and the first task title; the default title is the first 50 characters of the task. Items are deduplicated by final source session and agent, no reference is generated without an explicit receipt, and the array is [] when there is none.
- A rewind hiding the marker, rebuilding, cold reads and deleting the source do not change the saved references; an import source not declared by an old fork is neither guessed nor backfilled.
- The main agent's history sequence numbers, run ids, call ids and child ids are copied as-is; the child is not copied and the task is not delivered, so the follow-up is still rejected as agent does not exist.
- Ordinary observation reads the projection, scanning no journal and chasing no ancestors; the list is read by the agent primary key, the number of queries does not grow item by item with the history rows or the number of references, and ordinary status updates do not rewrite the list.

## Glossary

- **Static history reference**: the final source and the first dispatch description declared when the fork is created; it is not a currently executable subagent.
