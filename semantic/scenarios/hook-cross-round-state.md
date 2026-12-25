---
id: hook-cross-round-state
title: Cross-round state of synchronous hooks - the answer is the commit, the next callback reads it back, takeover and rebuild follow the same facts
proves: [HK-02, HK-08, HK-15, HK-10, V-19, C-09]
edge: [工具与权限：同步答复的状态更新超出 `state_writes` 声明, 工具与权限：同步答复返回 `null` 清除状态, 工具与权限：配置更新移除某个钩子, 工具与权限：崩在"答复已返回、`hook.applied` 未提交", 工具与权限：分叉或回退后同一钩子再被调用, 工具与权限：`step_boundary` 钩子想唤醒或写工具状态]
---

# Cross-round state of synchronous hooks - the answer is the commit, the next callback reads it back, takeover and rebuild follow the same facts

English | [中文](hook-cross-round-state.zh.md)

## Given

Session `s-77` is set up, with main agent `m`. The effective configuration declares two stateful handlers:

- `tracker` (synchronous `step_boundary`, `state_reads: {"tracker": ["project_revision", "seen_notes"]}`,
  `state_writes: ["project_revision", "seen_notes"]`). The product endpoint remembers what it answered each time.
- `guard` (synchronous `pre_tool`, `state_writes: ["denied_count"]`), which counts only in passing when it rewrites arguments.

There is also an MCP state write by a tool of the same name `tracker` for contrast — a tool and a hook with the same name each have their own state, and neither overrides the other.
The model advances two rounds by script, one step per round. The database is a real SQLite engine.

## When

1. The first round's run starts (intake point `exec_start`), and the engine calls `tracker`: the request top level has no `state`
   (no committed field yet). `tracker` answers
   `{"action":"pass","state":{"project_revision":"rev-12","seen_notes":1}}`.
2. The engine validates: the returned object's keys `project_revision` and `seen_notes` are both declared in `state_writes`,
   and at this moment no old key is to be deleted — adopted. A `pass` carrying a state update writes one `hook.applied`
   (`hook_event: step_boundary`, `action: pass`, `state` being that object), committed in the same transaction as this intake's
   `input.received`, and projected to the `hook:tracker` key of the tool state view.
3. In the same step the model proposes one `Read`, and `guard` answers
   `{"action":"rewrite","arguments":{...},"state":{"denied_count":0}}`. The rewrite row is committed per HK-04,
   `state` travels with the same row, and it is projected to `hook:guard`.
4. The second round's run (intake point `exec_start`, a new run number): the engine calls `tracker` again, and this time the request top level carries
   `state: {"tracker": {"project_revision": "rev-12", "seen_notes": 1}}` — selected from the committed view per
   `state_reads`. `tracker` compares the project revision and answers
   `{"action":"inject","title":"Project note","text":"The project has been updated to rev-13.","state":{"project_revision":"rev-13","seen_notes":2}}`.
   The injection row goes through the inbox (HK-10 unchanged); the state row is committed in the same transaction as the injection, in handler order after
   `input.received`.
5. Contrasts and edges:
   - The product sends another configuration, and `tracker`'s answer carries an undeclared key `rogue`: the engine handles it per `on_failure`
     (this handler declares `pass`), the original state is kept, and `rogue` lands nowhere.
   - In some round `tracker` answers `{"action":"pass","state":null}`: its whole own state is cleared, and one
     `hook.applied` is still written (`state: null`); the next callback request no longer carries `state`.
   - Crash injection: kill the engine in the window "the answer has returned, `hook.applied` not yet committed". The node taking over calls
     the hook again (HK-07); the product recognises the duplicate by `event_id` and answers the same content; after the commit the state is
     consistent with normal operation, and there is only one row for the same source key in `run_source_identity`.
   - The session is archived and then restored: after the restore, `view_tool_state` is replayed from the journal, and the value of `hook:tracker`
     is consistent with what was committed before the archive.
   - Fork from a checkpoint: the new session reads the same hook state as the source at the checkpoint; after rewinding to an earlier checkpoint,
     the state returns to the value at the end of the effective history.
   - A configuration update removes `tracker`: intake points after the removal takes effect no longer call it, and the old state of `hook:tracker` is kept in place;
     when the same `id` is declared again, its next callback reads this state back.

## Then

- The second callback request's top level carries `state`, whose outer key is `tracker` and whose value contains only committed fields; when there is no matching field the
  whole `state` is omitted (HK-02, HK-15).
- The `state` of every `hook.applied` is committed in the same transaction as the action; a `pass` with no state update has no such row.
  The three databases (SQLite, PostgreSQL, MySQL) replay the same input, and the values of `view_tool_state.hook:tracker`
  and `hook:guard`, `updated_run` and `updated_step` are consistent.
- The write validation is completed before adoption: an out-of-scope answer changes no state and writes no row, and failure follows `on_failure`; an already-invalid answer
  (a timeout, or an answer arriving after the original run stage has ended) likewise keeps the original state. A configuration update that removes a hook
  takes effect from the intake point at which it is intaken: answers before that are adopted per the effective configuration at the time, intake points after that no longer
  call that hook, and its committed state is neither cleared nor rewritten.
- Takeover, archive restore, rewind and fork all rebuild state only from the committed journal and do not call the hook again (on replay
  `hook.applied` is a fact, not a reason to call again).
- The MCP state of the same-named tool `tracker` (key `anywhere-mcp:tracker`) and the hook state (key
  `hook:tracker`) do not affect each other.
- Reading state while the Runtime is advancing goes through the committed in-memory view, without re-reading the database each time (MB-05).
