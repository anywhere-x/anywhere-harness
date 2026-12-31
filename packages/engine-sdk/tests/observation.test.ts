/* Tests of the session observation merger: the consumption rules of the next-generation timeline and subscription
 * (semantic/specs/05-sdk/contracts/next-design-schemas/sessions/observation.schema.json).
 *
 * @proves SV-03 SV-13
 * @scenario live-incremental-frames@8a6246f9ed87b1ce
 * @scenario sdk-live-snapshot-lifecycle@f60de485ee20e416
 *
 * Run against the build output (npm run build first):
 *   node --test tests/observation.test.ts
 *
 * Fixtures follow the examples in observation.md and the P0 story
 * semantic/scenarios/p0-first-message-observation.md. */
import { describe, test } from "node:test";
// @scenario p0-first-message-observation@6e8064a90a9012f0
// @scenario p1-agent-observation@8418366e218f1bbe
import assert from "node:assert/strict";

import {
  applyObservationFrame,
  applyObservationHistoryPage,
  applyObservationOpening,
  emptyObservation,
  observationCursor,
  observationHistoryRequest,
  observationPreviews,
  observationTimeline,
} from "../dist/observation.js";
import type {
  ObservationFrame,
  ObservationHistoryPage,
  ObservationItem,
  ObservationOpening,
  ObservationPreview,
  ObservationState,
} from "../dist/observation.js";

const SESSION = "s_123";

type Draft<T> = { -readonly [K in keyof T]: T[K] extends readonly (infer U)[] ? U[] : T[K] };

const agentFields = { rev: 1, suspended: false, stage: null, tool_sources: [], inherited_subagents: [], context_usage: null };

function snapshot(overrides: Partial<ObservationOpening["snapshot"]> = {}): ObservationOpening["snapshot"] {
  return {
    session_id: SESSION,
    rev: 1,
    lifecycle: "active",
    activity: "idle",
    main_agent_id: "m",
    metadata: { source: "new-chat" },
    agents: [{ ...agentFields, agent_id: "m", status: "idle", model_id: "deep", thinking_level: "medium", config_request_id: "msg-001", context_usage: null }],
    queued_inputs: [],
    subagents: [],
    subagents_rev: 0,
    pending_blocks: [],
    ...overrides,
  };
}

/** A formal item; `replaces` is absent unless given, as the contract declares it optional. */
function item(item_id: string, rev: number, fields: Record<string, unknown> = {}): ObservationItem {
  return { item_id, rev, kind: "assistant_message", ...fields };
}

/** The opening screen from observation.md: snapshot, items and cursor at one commit position. */
function opening(overrides: Partial<Draft<ObservationOpening>> = {}): ObservationOpening {
  return {
    snapshot: snapshot(),
    items: [
      item("i_01", 42, { kind: "input", agent_id: "m", run_id: "r_01", request_id: "msg-001",
        input: { kind: "message", text: "梳理项目结构。" } }),
      item("i_run_01", 42, { kind: "run", run_id: "r_01" }),
    ],
    before: null,
    observation_cursor: "obs_42",
    ...overrides,
  };
}

const preview = (item_id: string, text: string): ObservationPreview =>
  ({ item_id, agent_id: "m", kind: "assistant-text", text, run_id: "run", step: 1, started_at: 1 }) as ObservationPreview;

/** One incremental `live` frame: a put of the full entry at the given revision. */
const livePut = (item: ObservationPreview, rev: number): unknown =>
  ({ agent_id: item.agent_id, rev, op: { put: { item: { ...item, key: item.item_id } } } });

/** One incremental `live` frame: an append onto the entry held in hand. */
const liveAppend = (item_id: string, offset: number, text: string, rev: number): unknown =>
  ({ agent_id: "m", rev, op: { append: { key: item_id, field: "text", offset, text } } });

function frame(event: string, data: unknown, id?: string): ObservationFrame {
  return { event, data, ...(id === undefined ? {} : { id }) };
}

/** Apply one frame and fail the test unless it applied. */
function applied(state: ObservationState, input: ObservationFrame): ObservationState {
  const result = applyObservationFrame(state, input);
  assert.equal(result.applied, true, `${input.event} should apply: ${JSON.stringify(input.data)}`);
  return result.state;
}

const ids = (state: ObservationState) => observationTimeline(state).map(({ item_id }) => item_id);

/** The state after the opening screen, i.e. the usual starting point of a subscription. Fails loudly if it is refused. */
function opened(): ObservationState {
  const result = applyObservationOpening(emptyObservation(SESSION), opening());
  assert.equal(result.applied, true, `the fixture opening screen must apply: ${result.reason ?? ""}`);
  return result.state;
}

describe("the opening screen", () => {
  test("replaces everything: timeline, snapshot, cursor, and an empty preview", () => {
    const before: ObservationState = { ...opened(), preview: new Map([["live_x", preview("live_x", "旧")]]), cursor: "obs_99" };
    const next = applyObservationOpening(before, opening()).state;
    assert.deepEqual(ids(next), ["i_01", "i_run_01"]);
    assert.deepEqual(next.preview, { rev: 0, items: {} });
    assert.equal(next.cursor, "obs_42");
    assert.equal(next.before, null);
    assert.equal(next.epoch, before.epoch + 1, "every opening screen starts a new epoch");
  });

  test("keeps the newest rev when the same item_id appears twice at one position", () => {
    const next = applyObservationOpening(emptyObservation(SESSION), opening({
      items: [item("i_01", 42), item("i_01", 45)],
    })).state;
    assert.deepEqual(observationTimeline(next).map(({ rev }) => rev), [45]);
  });

  test("refuses a screen of another session", () => {
    const state = emptyObservation(SESSION);
    const result = applyObservationOpening(state, opening({ snapshot: snapshot({ session_id: "s_other" }) }));
    assert.equal(result.applied, false);
    assert.equal(result.reason, "malformed");
    assert.equal(result.state, state);
  });

  test("a screen that is not well formed is refused and never throws", () => {
    // Regression: a missing `items` used to pass the shape check and then throw while iterating it.
    const state = emptyObservation(SESSION);
    const base = opening();
    for (const screen of [
      { ...base, items: undefined },
      { ...base, items: "not an array" },
      { ...base, before: undefined },
      { ...base, before: 7 },
      { ...base, observation_cursor: "" },
      { ...base, snapshot: { ...base.snapshot, agents: [{}] } },
      { ...base, snapshot: { ...base.snapshot, agents: [{ ...agentFields, agent_id: "m", status: "sleeping" }] } },
      { ...base, snapshot: { ...base.snapshot, agents: [{ ...agentFields, agent_id: "m", status: "running" }] } },
      { ...base, snapshot: { ...base.snapshot, agents: [{ ...base.snapshot.agents[0], last_title: 7 }] } },
      { ...base, snapshot: { ...base.snapshot, lifecycle: "paused" } },
      { ...base, snapshot: { ...base.snapshot, pending_blocks: undefined } },
      { ...base, snapshot: { ...base.snapshot, subagents_rev: undefined } },
      { ...base, snapshot: { ...base.snapshot, rev: undefined } },
      { ...base, snapshot: { ...base.snapshot, agents: [{ ...base.snapshot.agents[0], suspended: undefined }] } },
      { ...base, snapshot: undefined },
      null,
      42,
      "opening",
    ]) {
      let result;
      try { result = applyObservationOpening(state, screen as unknown as ObservationOpening); }
      catch (error) { assert.fail(`threw for ${JSON.stringify(screen) ?? String(screen)}: ${String(error)}`); }
      assert.equal(result.applied, false, JSON.stringify(screen));
      assert.equal(result.reason, "malformed");
      assert.equal(result.state, state);
      assert.equal(state.epoch, 0, "a refused screen never starts a new epoch");
    }
  });

  // @proves CF-23 PM-25 PM-26 PM-28
  test("the effective model and permission summaries are shape-checked and passed through unchanged", () => {
    const state = emptyObservation(SESSION);
    const base = opening();
    const agent = (patch: Record<string, unknown>) => ({ ...base.snapshot.agents[0], ...patch });
    for (const patch of [
      { model: "deep" },
      { model: { id: "deep" } },
      { model: { id: 7, name: "Deep", provider: "openai-chat" } },
      { model: { id: null, name: "Deep", provider: "openai-chat", thinking_level: 3 } },
      { model: { id: null, name: "Deep", provider: "openai-chat", unexpected: true } },
      { permission: "readonly" },
      { permission: { preset: "readonly", name: "Review", presence: "attended" } },
      { permission: { preset: "readonly", name: "Review", presence: "alone", attitude: "cautious" } },
      { permission: { preset: "readonly", name: "Review", presence: "attended", attitude: "reckless" } },
      { permission: { preset: 1, name: "Review", presence: "attended", attitude: "cautious" } },
      { permission: { preset: "readonly", name: "Review", presence: "attended", attitude: "cautious", rules: [] } },
    ]) {
      const screen = { ...base, snapshot: { ...base.snapshot, agents: [agent(patch)] } };
      const result = applyObservationOpening(state, screen as unknown as ObservationOpening);
      assert.equal(result.applied, false, JSON.stringify(patch));
      assert.equal(result.reason, "malformed", JSON.stringify(patch));
      assert.equal(state.epoch, 0);
    }
    // Null is a declared value (an automatic model selection, an undeclared preset), not a missing one.
    const model = { id: "deep", name: "Deep", provider: "openai-responses", thinking_level: "high" };
    const permission = { preset: "product-selected-preset", name: "Product mode", presence: "unattended", attitude: "ai_review" };
    const applied = applyObservationOpening(state, opening({
      snapshot: snapshot({ agents: [{ ...agentFields, agent_id: "m", status: "idle", model, permission, context_usage: null }] }),
    }));
    assert.equal(applied.applied, true);
    const observed = applied.state.snapshot!.agents[0];
    assert.deepEqual(observed.model, model);
    assert.equal(observed.model!.id, "deep");
    assert.deepEqual(observed.permission, permission);
    assert.equal(observed.permission!.name, "Product mode");
    const nullable = applyObservationOpening(emptyObservation(SESSION), opening({
      snapshot: snapshot({ agents: [{ ...agentFields, agent_id: "m", status: "idle",
        model: { id: null, name: "Auto", provider: "openai-chat" },
        permission: { preset: null, name: null, presence: "attended", attitude: "cautious" }, context_usage: null }] }),
    }));
    assert.equal(nullable.applied, true);
    assert.equal(nullable.state.snapshot!.agents[0].model!.id, null);
    assert.equal(nullable.state.snapshot!.agents[0].permission!.preset, null);
  });

  test("an agent that is running must carry a run_id; an idle one must not be required to", () => {
    const running = applyObservationOpening(emptyObservation(SESSION), opening({
      snapshot: snapshot({ activity: "running", agents: [{ ...agentFields, agent_id: "m", status: "running", run_id: "r_01", context_usage: null }] }),
    }));
    assert.equal(running.applied, true);
    const agent = running.state.snapshot?.agents[0];
    assert.equal(agent?.status === "running" ? agent.run_id : undefined, "r_01", "the union narrows by status: run_id is readable only on a running agent");
    assert.equal(applyObservationOpening(emptyObservation(SESSION), opening()).applied, true, "idle without run_id is valid");
  });
});

describe("committed items merge by item_id and rev", () => {
  // `data` is unknown on purpose: most frames here are well formed, a few are deliberately malformed.
  const update = (data: unknown, id?: string) => frame("update", data, id);

  test("a new item is added and an item in hand only accepts a higher rev", () => {
    let state = opened();
    state = applied(state, update({
      upsert_items: [
        item("i_02", 43, { kind: "assistant_message", agent_id: "m", text: "项目分为四个模块。", replaces: ["live_01"] }),
        item("i_run_01", 45, { kind: "run", run_id: "r_01", outcome: "completed" }),
      ],
    }, "obs_45"));
    assert.deepEqual(ids(state), ["i_01", "i_run_01", "i_02"], "an updated item keeps its place");
    assert.equal(state.items.get("i_run_01")?.outcome, "completed");
    assert.equal(state.cursor, "obs_45");
  });

  test("an equal rev is a duplicate and a lower one is stale: neither replaces the item in hand", () => {
    const state = applied(opened(), update({ upsert_items: [item("i_run_01", 45, { kind: "run", outcome: "completed" })] }));
    const before = state.items.get("i_run_01");
    for (const rev of [45, 44, 42]) {
      const result = applyObservationFrame(state, update({ upsert_items: [item("i_run_01", rev, { kind: "run", outcome: "failed" })] }));
      assert.equal(result.applied, true, `rev=${rev}: the frame itself is valid`);
      assert.equal(result.state.items.get("i_run_01"), before, `rev=${rev} must not replace the completed Run`);
      assert.equal(result.state.items.get("i_run_01")?.outcome, "completed");
    }
  });

  test("a frame that carries both a stale item and a new one applies the new one only", () => {
    const state = applied(opened(), update({
      snapshot: snapshot({ activity: "running" }),
      upsert_items: [item("i_01", 41, { kind: "input" }), item("i_03", 46)],
    }));
    assert.deepEqual(ids(state), ["i_01", "i_run_01", "i_03"]);
    assert.equal(state.items.get("i_01")?.input && typeof state.items.get("i_01")?.input === "object", true, "the input keeps its original content");
    assert.equal(state.snapshot?.activity, "running");
  });

  test("within one frame the same item_id applies in order, so the last one wins", () => {
    const state = applied(opened(), update({ upsert_items: [item("i_02", 43, { text: "a" }), item("i_02", 47, { text: "b" })] }));
    assert.deepEqual(observationTimeline(state).filter(({ item_id }) => item_id === "i_02").map(({ rev, text }) => [rev, text]), [[47, "b"]]);
  });

  test("the snapshot in an update replaces the session snapshot whole", () => {
    const state = applied(opened(), update({ snapshot: snapshot({
      activity: "running",
      rev: 2,
      agents: [{ ...agentFields, agent_id: "m", status: "running", run_id: "r_02", model_id: "deep", context_usage: null }],
      queued_inputs: [{ request_id: "msg-002" }],
    }) }));
    assert.deepEqual(state.snapshot?.agents, [{ ...agentFields, agent_id: "m", status: "running", run_id: "r_02", model_id: "deep", context_usage: null }]);
    assert.deepEqual(state.snapshot?.queued_inputs, [{ request_id: "msg-002" }]);
    assert.deepEqual(state.snapshot?.pending_blocks, [], "fields of the previous snapshot do not survive");
    assert.equal(state.snapshot?.rev, 2);
  });

  test("a snapshot-only update is applied and saves its cursor", () => {
    const previous = opened();
    const state = applied(previous, update({ snapshot: snapshot({ activity: "running" }) }, "obs_44"));
    assert.equal(state.snapshot?.activity, "running");
    assert.equal(state.cursor, "obs_44");
    assert.deepEqual(ids(state), ["i_01", "i_run_01"]);
    assert.equal(state.items, previous.items);
    assert.equal(state.replaced, previous.replaced);
  });

  test("subagent updates replace only named rows and malformed changes do not advance the cursor", () => {
    const child = (agent_id: string): ObservationOpening["snapshot"]["subagents"][number] => ({
      agent_id, name: "reader", label: "Reader", status: "idle", run_id: null,
      last_title: null, last_outcome: null, suspended: false, parent_call_id: agent_id,
      started_at: null, finished_at: null, dispatch_run: null, last_reason: null, result_preview: "",
    });
    const retained = child("retained");
    const result = applyObservationOpening(emptyObservation(SESSION), opening({
      snapshot: snapshot({ agent_id: "m", subagents: [child("changed"), child("removed"), retained], subagents_rev: 1 }),
    }));
    assert.equal(result.applied, true);
    const changed = { ...child("changed"), result_preview: "Completed" };
    const updateSnapshot = snapshot({ agent_id: "m", rev: 2, subagents_rev: 2 });
    const state = applied(result.state, update({
      snapshot: updateSnapshot, subagent_changes: { upsert: [changed], remove: ["removed"] },
    }, "obs_43"));
    assert.deepEqual(state.snapshot?.subagents, [changed, retained]);
    assert.equal(state.cursor, "obs_43");
    const invalid = applyObservationFrame(result.state, update({
      snapshot: updateSnapshot, subagent_changes: { upsert: [changed], remove: ["changed"] },
    }, "obs_invalid"));
    assert.equal(invalid.applied, false);
    assert.equal(invalid.state.cursor, "obs_42");
  });

  test("a subagent row carries its own agent_name, and a wrong type refuses the whole frame", () => {
    // @scenario subagent-agent-name@a589833aba8352e3
    // @proves BL-30 SA-06
    const child = (fields: Record<string, unknown>): ObservationOpening["snapshot"]["subagents"][number] => ({
      agent_id: "c-named", name: "explore", label: "Explorer", status: "idle", run_id: null,
      last_title: null, last_outcome: null, suspended: false, parent_call_id: "call-77",
      started_at: null, finished_at: null, dispatch_run: null, last_reason: null, result_preview: "",
      ...fields,
    });
    const base = applyObservationOpening(emptyObservation(SESSION), opening({
      snapshot: snapshot({ agent_id: "m", subagents: [child({})], subagents_rev: 1 }),
    })).state;
    const updateSnapshot = snapshot({ agent_id: "m", rev: 2, subagents_rev: 2 });
    // BL-30: the name is passed through verbatim, untranslated (Chinese and an emoji survive).
    const named = child({ agent_name: "日志侦探 🛠️" });
    const state = applied(base, update({ snapshot: updateSnapshot, subagent_changes: { upsert: [named], remove: [] } }, "obs_50"));
    assert.deepEqual(state.snapshot?.subagents, [named]);
    // Absent and null are both valid: a row may have no name yet. `applied` itself
    // asserts the frame applied, so a refusal here fails the test.
    for (const agent_name of [undefined, null]) {
      const unnamed = applied(base, update({ snapshot: updateSnapshot, subagent_changes: { upsert: [child({ agent_name })], remove: [] } }, "obs_50"));
      assert.equal(unnamed.snapshot?.subagents[0]?.agent_name ?? null, agent_name ?? null);
    }
    // A name of another type is malformed: nothing is applied and the cursor does not move.
    const before = state.cursor;
    for (const agent_name of [7, {}, true]) {
      const refused = applyObservationFrame(state, update({
        snapshot: updateSnapshot, subagent_changes: { upsert: [child({ agent_name })], remove: [] },
      }, "obs_bad"));
      assert.equal(refused.applied, false, String(agent_name));
      assert.equal(refused.reason, "malformed");
      assert.equal(refused.state.cursor, before);
    }
  });

  test("a malformed item rejects the whole frame: no half-applied snapshot, no cursor", () => {
    const state = opened();
    const original = state.items.get("i_run_01");
    // Deliberately malformed frames; typed as unknown because they violate the declared shapes on purpose.
    const frames: unknown[] = [
      { snapshot: snapshot({ activity: "running" }), upsert_items: [item("i_02", 43), { item_id: "i_03", rev: 0, kind: "run" }] },
      { snapshot: snapshot({ activity: "running" }), upsert_items: [item("i_02", 43), { rev: 43, kind: "run" }] },
      { snapshot: snapshot({ activity: "running" }), upsert_items: "not an array" },
      { snapshot: { session_id: SESSION }, upsert_items: [item("i_02", 43)] },
      {},
    ];
    for (const data of frames) {
      const result = applyObservationFrame(state, update(data, "obs_99"));
      assert.equal(result.applied, false, JSON.stringify(data));
      assert.equal(result.reason, "malformed");
      assert.equal(result.state, state);
      assert.equal(state.snapshot?.activity, "idle");
      assert.equal(state.items.has("i_02"), false);
      assert.equal(state.items.get("i_run_01"), original);
      assert.equal(state.cursor, "obs_42", "a frame that did not apply never advances the cursor");
    }
  });
});

describe("the cursor is saved only after a whole update is applied", () => {
  test("preview frames never advance the cursor", () => {
    let state = opened();
    state = applied(state, frame("live_snapshot", { items: [preview("live_01", "项目分为")] }));
    state = applied(state, frame("live", liveAppend("live_01", 4, "四个", 2), "obs_43"));
    state = applied(state, frame("live_remove", { item_ids: ["live_01"] }, "obs_44"));
    assert.equal(state.cursor, "obs_42", "the cursor is still the opening screen's");
    assert.equal(observationCursor(state), "obs_42");
  });

  test("an update without an id line keeps the previous cursor", () => {
    const state = applied(opened(), frame("update", { upsert_items: [item("i_02", 43)] }));
    assert.equal(state.cursor, "obs_42");
  });

  test("the confirmed cursor is what the next connection carries", () => {
    const state = applied(opened(), frame("update", { upsert_items: [item("i_02", 43)] }, "obs_43"));
    assert.equal(observationCursor(state), "obs_43");
  });
});

describe("previews", () => {
  test("live_snapshot replaces the preview document whole", () => {
    let state = applied(opened(), frame("live", livePut(preview("live_01", "旧"), 1)));
    state = applied(state, frame("live_snapshot", { items: [preview("live_02", "项目分为")] }));
    assert.deepEqual(observationPreviews(state).map(({ item_id }) => item_id), ["live_02"]);
  });

  test("live replaces one preview whole", () => {
    let state = applied(opened(), frame("live_snapshot", { items: [preview("live_01", "项目"), preview("live_02", "思考")] }));
    state = applied(state, frame("live", livePut(preview("live_01", "项目分为四个模块。"), 2)));
    assert.deepEqual(observationPreviews(state).map(({ item_id, text }) => [item_id, text]),
      [["live_01", "项目分为四个模块。"], ["live_02", "思考"]]);
  });

  test("live_remove deletes the named previews and leaves the others", () => {
    let state = applied(opened(), frame("live_snapshot", { items: [preview("live_01", "a"), preview("live_02", "b"), preview("live_03", "c")] }));
    state = applied(state, frame("live_remove", { item_ids: ["live_01", "live_03", "live_missing"] }));
    assert.deepEqual(observationPreviews(state).map(({ item_id }) => item_id), ["live_02"]);
  });

  test("a formal item's replaces filters previews at display time", () => {
    let state = applied(opened(), frame("live_snapshot", { items: [preview("live_01", "项目分为"), preview("live_02", "思考")] }));
    state = applied(state, frame("update", {
      upsert_items: [item("i_02", 43, { kind: "assistant_message", text: "项目分为四个模块。", replaces: ["live_01"] })],
    }, "obs_43"));
    assert.deepEqual(observationPreviews(state).map(({ item_id }) => item_id), ["live_02"]);
    assert.equal(Object.hasOwn(state.preview.items, "live_01"), true, "the preview document itself is not rewritten by a formal item");
  });

  test("a live frame that arrives late for a replaced preview is dropped by the same rule", () => {
    let state = applied(opened(), frame("update", {
      upsert_items: [item("i_02", 43, { kind: "assistant_message", text: "项目分为四个模块。", replaces: ["live_01"] })],
    }, "obs_43"));
    const before = state;
    const result = applyObservationFrame(state, frame("live", livePut(preview("live_01", "项目分为四个模块。"), 2)));
    assert.equal(result.applied, false);
    assert.equal(result.reason, "superseded");
    assert.equal(result.state, before);
    assert.deepEqual(observationPreviews(state), []);
  });

  test("a live_snapshot after the formal item filters the replaced preview too", () => {
    let state = applied(opened(), frame("update", {
      upsert_items: [item("i_02", 43, { kind: "assistant_message", replaces: ["live_01"] })],
    }));
    state = applied(state, frame("live_snapshot", { items: [preview("live_01", "迟到"), preview("live_02", "下一段")] }));
    assert.deepEqual(observationPreviews(state).map(({ item_id }) => item_id), ["live_02"]);
  });

  test("a formal item that supersedes nothing leaves previews alone", () => {
    let state = applied(opened(), frame("live_snapshot", { items: [preview("live_01", "项目分为")] }));
    state = applied(state, frame("update", { upsert_items: [item("i_03", 44, { kind: "checkpoint" })] }));
    assert.deepEqual(observationPreviews(state).map(({ item_id }) => item_id), ["live_01"]);
  });

  test("malformed preview frames are not applied and never throw", () => {
    const state = opened();
    for (const input of [
      frame("live", { text: "no id" }),
      frame("live", "not an object"),
      frame("live_snapshot", { items: [preview("live_01", "ok"), { text: "no id" }] }),
      frame("live_snapshot", { items: "not an array" }),
      frame("live_remove", { item_ids: "live_01" }),
      frame("live_remove", { item_ids: [1] }),
      frame("live_remove", {}),
    ]) {
      const result = applyObservationFrame(state, input);
      assert.equal(result.applied, false, JSON.stringify(input));
      assert.equal(result.reason, "malformed");
      assert.equal(result.state, state);
      assert.deepEqual(observationPreviews(state), []);
    }
  });
});

describe("reset rebuilds from a new opening screen", () => {
  test("reset drops the cursor, the timeline and the previews, and records its reason", () => {
    let state = applied(opened(), frame("update", { upsert_items: [item("i_02", 43)] }, "obs_43"));
    state = applied(state, frame("live", livePut(preview("live_01", "预览"), 1)));
    const epoch = state.epoch;
    const next = applied(state, frame("reset", { reason: "history_changed" }));
    assert.deepEqual(next.reset, { reason: "history_changed" });
    assert.equal(observationCursor(next), undefined, "there is no cursor to resume from");
    assert.equal(observationHistoryRequest(next), undefined);
    assert.deepEqual(observationTimeline(next), []);
    assert.deepEqual(observationPreviews(next), []);
    assert.equal(next.epoch, epoch + 1);
  });

  test("frames between reset and the new opening screen are refused: they describe the screen that is gone", () => {
    const state = applied(applied(opened(), frame("update", { upsert_items: [item("i_02", 43)] }, "obs_43")), frame("reset", { reason: "history_changed" }));
    for (const input of [
      frame("update", { upsert_items: [item("i_09", 99)] }, "obs_99"),
      frame("update", { snapshot: snapshot({ activity: "running" }) }, "obs_99"),
      frame("live", livePut(preview("live_01", "预览"), 1)),
      frame("live_snapshot", { items: [preview("live_01", "预览")] }),
      frame("live_remove", { item_ids: ["live_01"] }),
    ]) {
      const result = applyObservationFrame(state, input);
      assert.equal(result.applied, false, input.event);
      assert.equal(result.reason, "no_baseline");
      assert.equal(result.state, state);
    }
    assert.equal(state.cursor, undefined, "refused updates do not bring a cursor back");
  });

  test("the new opening screen rebuilds the timeline from the server, not from what was in hand", () => {
    let state = applied(applied(opened(), frame("update", { upsert_items: [item("i_02", 43)] }, "obs_43")), frame("reset", { reason: "history_changed" }));
    state = applyObservationOpening(state, opening({
      snapshot: snapshot({ activity: "idle", agents: [{ ...agentFields, agent_id: "m", status: "idle", model_id: "deep", context_usage: null }] }),
      items: [item("i_01", 42, { kind: "input" }), item("i_run_01", 42, { kind: "run" }), item("i_02", 50, { kind: "assistant_message" })],
      observation_cursor: "obs_50",
    })).state;
    assert.equal(state.reset, undefined);
    assert.deepEqual(ids(state), ["i_01", "i_run_01", "i_02"]);
    assert.equal(state.items.get("i_02")?.rev, 50);
    assert.equal(observationCursor(state), "obs_50", "the new screen's cursor is what the new subscription carries");
    assert.equal(observationHistoryRequest(state), undefined, "before is null: there is no older page");
  });

  test("an update from before the reset cannot re-enter the rebuilt screen", () => {
    let state = applied(applied(opened(), frame("update", { upsert_items: [item("i_02", 43)] }, "obs_43")), frame("reset", { reason: "history_changed" }));
    state = applyObservationOpening(state, opening({ items: [], observation_cursor: "obs_50" })).state;
    const result = applyObservationFrame(state, frame("update", { upsert_items: [item("i_02", 43)] }, "obs_43"));
    assert.equal(result.applied, true, "the frame is well formed; the merger does not parse cursors");
    assert.deepEqual(ids(result.state), ["i_02"], "a new item_id is added: ordering across connections is the transport's job");
    assert.equal(result.state.cursor, "obs_43", "the transport must not feed frames of a superseded connection");
  });
});

describe("history pages", () => {
  const openedWithMore = () => applyObservationOpening(emptyObservation(SESSION), opening({ before: "page-2" })).state;

  test("new items go to the front: a page only holds items older than everything in hand", () => {
    const state = openedWithMore();
    const request = observationHistoryRequest(state);
    assert.deepEqual(request, { session_id: SESSION, before: "page-2", epoch: state.epoch });
    const next = applyObservationHistoryPage(state, { items: [item("i_old_1", 10), item("i_old_2", 11)], before: null }, request!.epoch);
    assert.equal(next.applied, true);
    assert.deepEqual(ids(next.state), ["i_old_1", "i_old_2", "i_01", "i_run_01"]);
    assert.equal(next.state.before, null);
    assert.equal(observationHistoryRequest(next.state), undefined, "null means there is nothing older");
    assert.equal(next.state.cursor, "obs_42", "reading history never touches the cursor");
  });

  test("an item already in hand keeps the newer rev and its place", () => {
    const state = applied(openedWithMore(), frame("update", { upsert_items: [item("i_run_01", 45, { kind: "run", outcome: "completed" })] }));
    const next = applyObservationHistoryPage(state, { items: [item("i_run_01", 42, { kind: "run" }), item("i_old_1", 10)], before: null }, state.epoch).state;
    assert.deepEqual(ids(next), ["i_old_1", "i_01", "i_run_01"]);
    assert.equal(next.items.get("i_run_01")?.outcome, "completed");
  });

  test("a page requested before reset cannot pollute the new screen", () => {
    let state = openedWithMore();
    const request = observationHistoryRequest(state)!;
    state = applied(state, frame("reset", { reason: "history_changed" }));
    state = applyObservationOpening(state, opening({ items: [item("i_new", 50)], before: "new-page-2", observation_cursor: "obs_50" })).state;
    const result = applyObservationHistoryPage(state, { items: [item("i_old_1", 10)], before: null }, request.epoch);
    assert.equal(result.applied, false);
    assert.equal(result.reason, "stale_page");
    assert.equal(result.state, state);
    assert.deepEqual(ids(state), ["i_new"]);
    assert.equal(state.before, "new-page-2", "the stale page's `before` must not redirect the new screen's paging");
  });

  test("a page requested before reset is discarded even while reset is pending", () => {
    const state = openedWithMore();
    const request = observationHistoryRequest(state)!;
    const afterReset = applied(state, frame("reset", { reason: "history_changed" }));
    const result = applyObservationHistoryPage(afterReset, { items: [item("i_old_1", 10)], before: null }, request.epoch);
    assert.equal(result.applied, false);
    assert.equal(result.reason, "stale_page");
    assert.deepEqual(observationTimeline(result.state), []);
  });

  test("a page that returns after a second opening screen of the same session is discarded too", () => {
    const state = openedWithMore();
    const request = observationHistoryRequest(state)!;
    const reopened = applyObservationOpening(state, opening({ items: [item("i_other", 1)], before: "x" })).state;
    const result = applyObservationHistoryPage(reopened, { items: [item("i_old_1", 10)], before: null }, request.epoch);
    assert.equal(result.applied, false);
    assert.equal(result.reason, "stale_page");
    assert.deepEqual(ids(result.state), ["i_other"]);
  });

  test("a page with no request in flight, or without a baseline, is stale", () => {
    for (const state of [emptyObservation(SESSION), opened(), applied(opened(), frame("reset", { reason: "history_changed" }))]) {
      const result = applyObservationHistoryPage(state, { items: [item("i_old_1", 10)], before: null }, state.epoch);
      assert.equal(result.applied, false);
      assert.equal(result.reason, "stale_page");
    }
  });

  test("a malformed page is not applied", () => {
    const state = openedWithMore();
    // Deliberately malformed pages; typed as unknown because they violate the declared shapes on purpose.
    const pages: unknown[] = [
      { items: [item("i_old_1", 10)], before: 7 },
      { items: [{ item_id: "i_old_1", rev: 10 }], before: null },
      { items: "nope", before: null },
      null,
    ];
    for (const page of pages) {
      const result = applyObservationHistoryPage(state, page as ObservationHistoryPage, state.epoch);
      assert.equal(result.applied, false, JSON.stringify(page));
      assert.equal(result.reason, "malformed");
      assert.equal(result.state, state);
    }
  });
});

describe("frames without a baseline, unknown events and malformed input", () => {
  test("an update before any opening screen is refused", () => {
    const state = emptyObservation(SESSION);
    const result = applyObservationFrame(state, frame("update", { upsert_items: [item("i_02", 43)] }, "obs_43"));
    assert.equal(result.applied, false);
    assert.equal(result.reason, "no_baseline");
    assert.equal(result.state, state);
  });

  test("an event name outside the contract is not applied", () => {
    const state = opened();
    const result = applyObservationFrame(state, frame("docs", { rev: 1 }));
    assert.equal(result.applied, false);
    assert.equal(result.reason, "unknown_event");
    assert.equal(result.state, state);
  });

  test("a malformed reset is not applied", () => {
    const state = opened();
    for (const data of [{}, { reason: "" }, { reason: 7 }, "history_changed", null]) {
      const result = applyObservationFrame(state, frame("reset", data));
      assert.equal(result.applied, false, JSON.stringify(data));
      assert.equal(result.reason, "malformed");
      assert.equal(result.state, state);
    }
  });

  test("nothing throws on arbitrary input; the original state is handed back", () => {
    const state = opened();
    for (const input of [null, undefined, 42, "update", [], {}, { event: 7, data: {} }, { event: "update" }]) {
      let result;
      try { result = applyObservationFrame(state, input as ObservationFrame); }
      catch (error) { assert.fail(`threw for ${JSON.stringify(input) ?? String(input)}: ${String(error)}`); }
      assert.equal(result.applied, false);
      assert.equal(result.state, state);
    }
  });
});

describe("the merger never mutates its input", () => {
  test("after a full pass the opening screen and every earlier state are unchanged", () => {
    const screen = opening({ before: "page-2" });
    const screenCopy = structuredClone(screen);
    const start = emptyObservation(SESSION);
    const first = applyObservationOpening(start, screen).state;
    const firstCopy = structuredClone({ items: [...first.items], preview: [first.preview] });
    let state = applyObservationHistoryPage(first, { items: [item("i_old", 10, { text: "旧" })], before: null }, first.epoch).state;
    const late = preview("live_01", "预览");
    state = applyObservationFrame(state, frame("live", livePut(late, 1))).state;
    state = applyObservationFrame(state, frame("update", {
      snapshot: snapshot({ activity: "idle" }),
      upsert_items: [item("i_02", 43, { text: "正式", replaces: ["live_01"] })],
    }, "obs_43")).state;
    state = applyObservationFrame(state, frame("reset", { reason: "history_changed" })).state;
    state = applyObservationOpening(state, screen).state;

    assert.deepEqual(screen, screenCopy, "the opening screen object is not rewritten");
    assert.deepEqual({ items: [...first.items], preview: [first.preview] }, firstCopy, "an earlier state is not rewritten by later steps");
    assert.equal(first.cursor, "obs_42");
    assert.equal(Object.keys(first.preview.items).length, 0);
    assert.equal(start.items.size, 0);
    assert.deepEqual(late, preview("live_01", "预览"), "a preview handed over by the caller is not rewritten");
    assert.deepEqual(ids(state), ["i_01", "i_run_01"]);
    assert.deepEqual(observationPreviews(state), []);
  });

  test("an item object handed over by the caller can be changed afterwards without affecting the state", () => {
    const mine = { ...item("i_02", 43), text: "正式" };
    const state = applied(opened(), frame("update", { upsert_items: [mine] }));
    mine.text = "changed by the caller";
    mine.rev = 99;
    assert.equal(state.items.get("i_02")?.rev, 43);
    assert.equal(state.items.get("i_02")?.text, "正式");
  });

  test("the snapshot is kept by reference: a caller's later edit is visible, but never changes the merge state", () => {
    // The snapshot is replaced whole and never merged, so it is not copied. This pins what that does and does not affect.
    const mine = snapshot({ activity: "running", agents: [{ ...agentFields, agent_id: "m", status: "running", run_id: "r_01", context_usage: null }] });
    const state = applyObservationOpening(emptyObservation(SESSION), opening({ snapshot: mine })).state;
    assert.equal(state.snapshot, mine, "by reference, deliberately");
    (mine as { activity: string }).activity = "idle";
    assert.equal(state.snapshot?.activity, "idle", "the caller's edit shows through: do not mutate a snapshot you handed over");
    // What is actually protected: identity, ordering, the cursor and the previews are independent of that object.
    assert.deepEqual(ids(state), ["i_01", "i_run_01"]);
    assert.equal(state.cursor, "obs_42");
    assert.deepEqual(observationPreviews(state), []);
    const next = applied(state, frame("update", { upsert_items: [item("i_02", 43)] }, "obs_43"));
    assert.equal(next.snapshot?.activity, "idle", "an update without a snapshot keeps the object as is");
    assert.notEqual(applied(next, frame("update", { snapshot: snapshot({ activity: "idle" }) })).snapshot, mine, "a new snapshot replaces the object");
  });
});

describe("the P0 story: preview, disconnect, formal reply and terminal state in one frame", () => {
  test("the preview never becomes the formal result, and the update that closes the Run applies as a whole", () => {
    // Step 1: the opening screen is active/idle with an empty queue; subscribe with its cursor.
    let state = applyObservationOpening(emptyObservation(SESSION), opening({
      snapshot: snapshot({ activity: "idle", agents: [{ ...agentFields, agent_id: "m", status: "idle", model_id: "deep", context_usage: null }] }),
      items: [], observation_cursor: "obs_42",
    })).state;
    // Step 2: the input is queued, then read: the queue change and the running state arrive as updates.
    state = applied(state, frame("update", {
      snapshot: snapshot({ activity: "idle", agents: [{ ...agentFields, agent_id: "m", status: "idle", context_usage: null }], queued_inputs: [{ request_id: "msg-001" }] }),
    }, "obs_43"));
    state = applied(state, frame("update", {
      snapshot: snapshot({ activity: "running", agents: [{ ...agentFields, agent_id: "m", status: "running", run_id: "r_01", model_id: "deep", config_request_id: "msg-001", context_usage: null }] }),
      upsert_items: [
        item("i_01", 42, { kind: "input", agent_id: "m", run_id: "r_01", request_id: "msg-001" }),
        item("i_run_01", 42, { kind: "run", run_id: "r_01" }),
      ],
    }, "obs_44"));
    // Step 3: a preview streams in, then the connection drops. The confirmed cursor is the last update's.
    state = applied(state, frame("live_snapshot", { items: [preview("live_01", "项目分为")] }));
    state = applied(state, frame("live", livePut(preview("live_01", "项目分为四个"), 1)));
    const confirmed = observationCursor(state);
    assert.equal(confirmed, "obs_44", "the preview did not advance the confirmed cursor");

    // Step 3 continued: resumed from obs_44, the committed reply, the Run's terminal state and the idle snapshot
    // arrive in one update (the example frame in observation.md).
    const closing = frame("update", {
      snapshot: snapshot({ activity: "idle", agents: [{ ...agentFields, agent_id: "m", status: "idle", model_id: "deep", config_request_id: "msg-001", context_usage: null }] }),
      upsert_items: [
        item("i_02", 43, { kind: "assistant_message", agent_id: "m", text: "项目分为四个模块。", replaces: ["live_01"] }),
        item("i_run_01", 45, { kind: "run", run_id: "r_01", outcome: "completed", ended_at: 1795766510,
          stop_reason: { kind: "model_completed", text: "运行完成。" } }),
        item("i_checkpoint_01", 45, { kind: "checkpoint", checkpoint_id: "cp_01", checkpoint_actions: ["fork", "rewind"] }),
      ],
    }, "obs_45");
    const next = applied(state, closing);
    assert.deepEqual(observationPreviews(next), [], "the formal reply replaces the streamed preview");
    assert.equal(next.items.get("i_run_01")?.outcome, "completed");
    assert.equal(next.snapshot?.activity, "idle");
    assert.deepEqual(next.snapshot?.agents, [{ ...agentFields, agent_id: "m", status: "idle", model_id: "deep", config_request_id: "msg-001", context_usage: null }],
      "the idle agent no longer carries an active run_id");
    assert.equal(observationCursor(next), "obs_45");
    assert.deepEqual(ids(next), ["i_01", "i_run_01", "i_02", "i_checkpoint_01"]);

    // A late preview and a replayed older frame do not turn the formal result back or show it twice.
    const late = applyObservationFrame(next, frame("live", livePut(preview("live_01", "项目分为四个模块。"), 1)));
    assert.equal(late.applied, false);
    assert.equal(late.reason, "superseded");
    const replay = applyObservationFrame(next, frame("update", {
      snapshot: snapshot({ activity: "running", agents: [{ ...agentFields, agent_id: "m", status: "running", run_id: "r_01", context_usage: null }] }),
      upsert_items: [item("i_run_01", 44, { kind: "run", run_id: "r_01" })],
    }, "obs_44"));
    assert.equal(replay.state.items.get("i_run_01")?.outcome, "completed", "a lower rev cannot reopen the Run");
    assert.equal(observationPreviews(replay.state).length, 0);
    assert.equal(confirmed, "obs_44");
  });
});
