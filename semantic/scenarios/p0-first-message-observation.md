---
id: p0-first-message-observation
title: Sending the first message from an empty store, and still observing the formal closing after a disconnect
proves: [IB-05, C-01, C-03, T-10, L-05, MB-02]
---


# Sending the first message from an empty store, and still observing the formal closing after a disconnect

English | [中文](p0-first-message-observation.zh.md)

## Given

The product store and the engine store are both initialised on this generation's schema. The first round uses a separate SQLite file and an in-memory MessageBus. The authenticated product has one minimal legitimate complete configuration, `models[]` has only one model, and `agent.model_policy` selects it. A local HTTP Mock can output a preview and a plain-text completed answer on signal. Tools, the stop Hook and manual compaction all take no part in this run.

## When

1. The product calls `/sessions/create`, reads the timeline opening screen, establishes an SSE connection with the opening screen's `observation_cursor`, and disconnects before submitting the first message.
2. The product submits the first message with `request_id`, a body and the complete `config` to `/sessions/inputs/submit`. Hold back the intake, retry that submission as-is, then reconnect with the last cursor confirmed before the disconnect. Once the queue is seen, let the engine intake, and obtain the active `run_id` through observation.
3. The Mock delivers a preview. After seeing the preview the product saves the last fully applied `update` cursor and disconnects. The Mock completes the answer; after the closing commits, the product reconnects with that cursor and reads the opening screen again.
4. Rerun the same path with an independent session, making the increments after the old cursor impossible to catch up continuously during the offline period. Read the opening screen again per the `reset` indication and subscribe with the new cursor.
5. In an independent rerun, after the first input has been intaken and the Run has closed, submit the same message and complete configuration again with the original `request_id`. Confirm the new arrival first, then let it be intaken.

## Then

- The creation receipt and the opening screen point to the same session. The opening screen is `active`, `idle`, the queue and `items` are both empty, `before` is `null`, and there is no Run. The opening screen's snapshot, entries and observation cursor come from the same commit position.
- When `accepted` is issued the input is already persistently in the inbox. During the pending period a retry under the same number still shows only one original input, the queue change can be caught up from the original cursor, and the session is still `idle`. After the intake the queue no longer has that input, the session becomes `running`, and the input entry is linked to the original `request_id` and that Run. The configuration takes effect with the intake, the Mock receives a request with the first body and the selected model, and the snapshot echoes the effective `model_id` and `config_request_id`.
- A preview does not advance the confirmed cursor. The closing `update` of a continuous catch-up delivers in one frame the formal reply, the closing of the same `item_id`'s Run and the new `idle` snapshot, and the idle agent no longer carries an active `run_id`. Reading the opening screen back yields the same formal entries and session state. Old frames and late previews do not make the formal result go backwards or display twice.
- The persistent facts of the normal path are only one start and one `completed` closing of the original Run. The formal reply, the step closing, the Run's final state, the snapshot update and the release of the execution right take effect at the same commit position.
- In step 4, when continuous catch-up is impossible, the SSE sends `reset` and then ends the connection. Re-reading the opening screen restores the same committed result, and the client rebuilds its observation state from that opening screen and continues subscribing with its cursor.
- In step 5, after the original input leaves the queue, the submission under the same number produces a new queued input, and after the intake it starts a different `run_id`.

## Glossary

| Term | Meaning |
|---|---|
| inbox arrival | The input has been persistently received and awaits intake |
| observation cursor | The session update position the engine issues and the client returns as-is |
| formal entry | An entry that is committed and can be read again on the timeline |
