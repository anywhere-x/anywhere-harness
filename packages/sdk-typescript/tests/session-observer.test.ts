import assert from "node:assert/strict";
import { test } from "node:test";
import { AnywhereClient, ProtocolError, TransportError, observationPreviews, observationTimeline } from "../dist/index.js";

const session = "session-a";
const snapshot = {
  session_id: session, main_agent_id: "m", lifecycle: "active", activity: "idle",
  agents: [{ agent_id: "m", rev: 1, status: "idle", suspended: false, stage: null, tool_sources: [], inherited_subagents: [], context_usage: null }], rev: 1, subagents: [], subagents_rev: 0, queued_inputs: [], pending_blocks: [],
};
const opening = (cursor: string, items: object[] = []) => ({
  snapshot, items, before: null, observation_cursor: cursor,
});
const event = (name: string, data: object, id?: string) =>
  `${id === undefined ? "" : `id: ${id}\n`}event: ${name}\ndata: ${JSON.stringify(data)}\n\n`;
/** One incremental `live` frame: a put of the full entry with the revision after applying it. */
const livePut = (item: Record<string, unknown>, rev: number) =>
  event("live", { agent_id: item.agent_id, rev, op: { put: { item: { ...item, key: item.item_id } } } });
/** The full preview item shape a put carries (the same fields the snapshot items have). */
const fullPreview = (item: Record<string, unknown>) =>
  ({ ...item, step: 1, started_at: 1, attempt: 1, stats: { output_tokens: 1, estimated: true } });
const sse = (...frames: string[]) => new Response(frames.join(""), {
  headers: { "Content-Type": "text/event-stream" },
});

function fixture(...replies: Array<Response | (() => Response)>) {
  const requests: { path: string; body: unknown; headers: Headers }[] = [];
  const fetcher: typeof fetch = async (url, init) => {
    assert.equal(init?.method, "POST");
    requests.push({
      path: new URL(String(url)).pathname,
      body: JSON.parse(String(init.body)),
      headers: new Headers(init.headers),
    });
    const reply = replies.shift();
    assert.ok(reply, "unexpected request");
    return typeof reply === "function" ? reply() : reply;
  };
  return { requests, client: new AnywhereClient({ baseUrl: "http://fixture", auth: () => ({}), fetch: fetcher }) };
}

test("reads session-scoped status without translating lifecycle into a result", async () => {
  const response = { items: [
    { session_id: session, result: "ok", lifecycle: "archived", activity: "idle", main_agent_id: "m", pending_block_count: 0 },
    { session_id: "working", result: "ok", lifecycle: "active", activity: "running", main_agent_id: "m", pending_block_count: 1,
      summary: { rev: 9, working: true, agent_rev: 4, last_completed: null, last_outcome: null,
        last_activity_at: 100, attention: [{ agent_id: "child", block_id: "ask", kind: "question" }] } },
    { session_id: "unavailable", result: "not_found" },
  ] };
  const { client, requests } = fixture(Response.json(response));
  assert.deepEqual(await client.readSessionStatuses([session, "working", "unavailable"]), response);
  assert.equal(requests[0]?.path, "/sessions/status/read");
  assert.deepEqual(requests[0]?.body, { session_ids: [session, "working", "unavailable"] });
});

test("reads synchronous Hook diagnostics for the specified agent", async () => {
  const response = {
    session_id: session,
    agent_id: "child",
    hook_diagnostics: [{
      timing: "step_boundary", id: "notice", call_count: 2,
      failure_count: 1, last_failure_reason: "invalid response",
    }],
  };
  const { client, requests } = fixture(Response.json(response));
  assert.deepEqual(await client.readHookDiagnostics(session, "child"), response);
  assert.deepEqual(requests.map(request => [request.path, request.body]), [
    ["/sessions/hooks/diagnostics/read", { session_id: session, agent_id: "child" }],
  ]);
});

test("reads an opening and an older page with their distinct response shapes", async () => {
  const { client, requests } = fixture(Response.json(opening("one")), Response.json({ items: [], before: null }),
    Response.json(opening("foreign")));
  assert.equal((await client.readSessionTimeline(session)).observation_cursor, "one");
  assert.deepEqual(await client.readSessionTimeline(session, { before: "older", limit: 5 }), { items: [], before: null });
  assert.deepEqual(requests.map(request => [request.path, request.body]), [
    ["/sessions/timeline/read", { session_id: session }],
    ["/sessions/timeline/read", { session_id: session, limit: 5, before: "older" }],
  ]);
  await assert.rejects(client.readSessionTimeline("another-session"), ProtocolError);
});

test("reads a complete Run using the same item shape as the timeline", async () => {
  const run = { item_id: "r1", kind: "run", rev: 4, run_id: "r1", agent_id: "m" };
  const item = { item_id: "i1", kind: "assistant_message", rev: 3, run_id: "r1", agent_id: "m", text: "result" };
  const detail = { run, items: [item] };
  const { client, requests } = fixture(Response.json(detail));
  assert.deepEqual(await client.readSessionTimeline(session, { run_id: "r1" }), detail);
  assert.equal(requests[0]?.path, "/sessions/timeline/read");
  assert.deepEqual(requests[0]?.body, { session_id: session, run_id: "r1" });
});

test("keeps the selected agent in history and subscriptions and reports a stale page", async () => {
  const agent_id = "child";
  const child = { ...snapshot, agent_id, agents: [{ ...snapshot.agents[0], agent_id }] };
  const reset = { reset: { reason: "history_changed" } };
  const { client, requests } = fixture(
    Response.json({ ...opening("child-position"), snapshot: child }),
    Response.json(reset),
    sse(event("live_snapshot", { items: [] })),
    Response.json({ ...opening("wrong-position"), snapshot: { ...snapshot, agent_id: "m" } }),
  );
  assert.equal((await client.readSessionTimeline(session, { agent_id })).snapshot.agent_id, agent_id);
  assert.deepEqual(await client.readSessionTimeline(session, { agent_id, before: "older" }), reset);
  const stream = await client.streamSessionUpdates(session, "child-position", { agent_id });
  await stream.close();
  await assert.rejects(client.readSessionTimeline(session, { agent_id }), ProtocolError);
  assert.deepEqual(requests.slice(0, 3).map(request => request.body), [
    { session_id: session, agent_id },
    { session_id: session, agent_id, before: "older" },
    { session_id: session, agent_id, observation_cursor: "child-position" },
  ]);
});

test("keeps session checkpoints in explicit main history while rejecting foreign agent items", async () => {
  const page = {
    items: [{ item_id: "checkpoint:0", rev: 1, kind: "checkpoint" }],
    before: null,
  };
  const { client } = fixture(
    Response.json(page),
    Response.json({ ...page, items: [{ item_id: "child-item", rev: 2, kind: "input", agent_id: "child" }] }),
  );
  const request = { agent_id: "m", before: "older" };
  assert.deepEqual(await client.readSessionTimeline(session, request), page);
  await assert.rejects(client.readSessionTimeline(session, request), ProtocolError);
});

test("rejects invalid Run selections before dispatch", async () => {
  const { client, requests } = fixture();
  for (const options of [{ run_id: " " }, { run_id: null }, { run_id: "r1", before: "cursor" }, { run_id: "r1", limit: 20 }]) {
    // JavaScript callers can bypass the TypeScript overloads.
    await assert.rejects(client.readSessionTimeline(session, options as { run_id: string }), TypeError);
  }
  assert.equal(requests.length, 0);
});

test("rejects malformed, mixed-mode, and cross-Run detail responses", async () => {
  const run = { item_id: "r1", kind: "run", rev: 4, run_id: "r1", agent_id: "m" };
  const item = { item_id: "i1", kind: "assistant_message", rev: 3, run_id: "r1", agent_id: "m" };
  const badResponses = [
    { run: { ...run, kind: "checkpoint" }, items: [] },
    { run: { ...run, run_id: "r2" }, items: [] },
    { run: { ...run, agent_id: " " }, items: [] },
    { run, items: [{ ...item, rev: 0 }] },
    { run, items: [{ ...item, run_id: "r2" }] },
    { run, items: [{ ...item, agent_id: "child" }] },
    { run, items: [], before: null },
    opening("first"),
  ];
  const { client } = fixture(...badResponses.map(response => Response.json(response)));
  for (const _ of badResponses) {
    await assert.rejects(client.readSessionTimeline(session, { run_id: "r1" }), ProtocolError);
  }
});

test("preserves RUN_NOT_FOUND for a missing Run", async () => {
  const { client, requests } = fixture(Response.json({ error: "RUN_NOT_FOUND", detail: "Run not found" }, { status: 404 }));
  await assert.rejects(client.readSessionTimeline(session, { run_id: "missing" }), {
    name: "EngineError", status: 404, code: "RUN_NOT_FOUND",
  });
  assert.equal(requests.length, 1);
});

// @scenario sdk-stream-history-gap@c43677f255dc358f
// @scenario sdk-client@e18b1fd8aadd7c70
// @scenario stream-control-recovery-boundaries@8a89287f804cffc1
test("fills the opening gap, resumes from the last committed update, and rebuilds on reset", async () => {
  const history = { item_id: "history", rev: 1, kind: "input" };
  const first = { item_id: "run", rev: 2, kind: "run", outcome: "completed" };
  const resumed = { item_id: "resumed", rev: 3, kind: "input" };
  const current = { item_id: "kept", rev: 5, kind: "input" };
  const { client, requests } = fixture(
    Response.json(opening("first", [history])),
    sse(event("live_snapshot", { items: [] }), event("update", { upsert_items: [first] }, "terminal"),
      livePut({ item_id: "preview", agent_id: "m", run_id: "run", step: 1, started_at: 1, attempt: 1, kind: "assistant_text", text: "preview", stats: { output_tokens: 1, estimated: true } }, 1)),
    sse(event("live_snapshot", { items: [] }), event("update", { upsert_items: [resumed] }, "resumed"),
      event("reset", { reason: "history_changed" }),
      event("update", { upsert_items: [{ item_id: "old", rev: 99, kind: "run" }] }, "old-connection")),
    Response.json(opening("rebuilt", [current])),
    sse(event("live_snapshot", { items: [] })),
  );
  let reconnects = 0;
  const states = client.subscribeSessionUpdates(session, { onReconnect: () => reconnects++ });
  const baseline = (await states.next()).value!;
  assert.equal(baseline.cursor, "first");
  assert.deepEqual(observationTimeline(baseline), [history]);
  assert.equal((await states.next()).value?.cursor, "first");
  assert.deepEqual(observationTimeline((await states.next()).value!), [history, first]);
  const preview = (await states.next()).value!;
  assert.equal(preview.cursor, "terminal");
  assert.equal(observationPreviews(preview).length, 1);
  assert.equal(reconnects, 0);
  const reconnected = (await states.next()).value!;
  assert.equal(reconnected.cursor, "terminal");
  assert.equal(observationPreviews(reconnected).length, 0);
  assert.deepEqual(observationTimeline((await states.next()).value!), [history, first, resumed]);
  assert.equal(reconnects, 1);
  assert.equal((await states.next()).value?.reset?.reason, "history_changed");
  assert.deepEqual(observationTimeline((await states.next()).value!), [current]);
  assert.equal(reconnects, 2);
  assert.equal((await states.next()).value?.cursor, "rebuilt");
  await states.return(undefined);
  assert.deepEqual(requests.map(request => request.body), [
    { session_id: session },
    { session_id: session, observation_cursor: "first" },
    { session_id: session, observation_cursor: "terminal" },
    { session_id: session },
    { session_id: session, observation_cursor: "rebuilt" },
  ]);
  assert.ok(requests.every(request => !request.headers.has("Last-Event-ID")));
});

// @scenario p1-agent-observation@c1fb44534ff36b35
test("resumes a child from its committed cursor and skips a preview superseded by backfill", async () => {
  const agent_id = "child";
  const child = { ...snapshot, agent_id, agents: [{ ...snapshot.agents[0], agent_id }] };
  const run = { item_id: "child-run", agent_id, run_id: "child-run", kind: "run", rev: 2 };
  const firstPreview = {
    item_id: "child-live-answer", agent_id, run_id: run.run_id, kind: "assistant_text", text: "Partial",
  };
  const committed = {
    item_id: "child-answer", agent_id, run_id: run.run_id, kind: "assistant_message", rev: 3,
    text: "Completed answer", replaces: [firstPreview.item_id],
  };
  const nextPreview = {
    item_id: "child-next-answer", agent_id, run_id: "child-next-run", kind: "assistant_text", text: "New preview",
  };
  const { client, requests } = fixture(
    Response.json({ ...opening("child-opening"), snapshot: child }),
    sse(
      event("live_snapshot", { items: [] }),
      event("update", { upsert_items: [run] }, "child-started"),
      livePut(fullPreview(firstPreview), 1),
    ),
    sse(
      event("live_snapshot", { items: [] }),
      event("update", { upsert_items: [committed] }, "child-caught-up"),
      livePut(fullPreview({ ...firstPreview, text: "Late preview" }), 2),
      livePut(fullPreview(nextPreview), 3),
    ),
    sse(event("live_snapshot", { items: [nextPreview] })),
  );
  const states = client.subscribeSessionUpdates(session, { agent_id });
  try {
    const initial = (await states.next()).value!;
    assert.equal(initial.snapshot?.agent_id, agent_id);
    assert.equal(initial.cursor, "child-opening");
    assert.deepEqual(observationPreviews((await states.next()).value!), []);
    assert.deepEqual(observationTimeline((await states.next()).value!), [run]);
    const streaming = (await states.next()).value!;
    assert.deepEqual(observationPreviews(streaming), [fullPreview(firstPreview)]);
    assert.equal(streaming.cursor, "child-started");

    const reconnected = (await states.next()).value!;
    assert.deepEqual(observationPreviews(reconnected), []);
    assert.equal(reconnected.cursor, "child-started");
    const caughtUp = (await states.next()).value!;
    assert.deepEqual(observationTimeline(caughtUp), [run, committed]);
    assert.deepEqual(observationPreviews(caughtUp), []);
    assert.equal(caughtUp.cursor, "child-caught-up");

    // A superseded frame does not yield another state before the next preview.
    const current = (await states.next()).value!;
    assert.deepEqual(observationPreviews(current), [{ ...fullPreview(nextPreview) }]);
    assert.deepEqual(observationTimeline(current), [run, committed]);
    assert.equal(current.cursor, "child-caught-up");
    const nextConnection = (await states.next()).value!;
    assert.deepEqual(observationPreviews(nextConnection), [nextPreview]);
    assert.equal(nextConnection.cursor, "child-caught-up");
    assert.deepEqual(requests.map(({ path, body }) => [path, body]), [
      ["/sessions/timeline/read", { session_id: session, agent_id }],
      ["/sessions/updates/subscribe", { session_id: session, agent_id, observation_cursor: "child-opening" }],
      ["/sessions/updates/subscribe", { session_id: session, agent_id, observation_cursor: "child-started" }],
      ["/sessions/updates/subscribe", { session_id: session, agent_id, observation_cursor: "child-caught-up" }],
    ]);
  } finally {
    await states.return(undefined);
  }
});

test("a frame violating the cursor contract stops the subscription", async () => {
  const { client, requests } = fixture(Response.json(opening("start")),
    sse(event("update", { upsert_items: [] }), event("update", { upsert_items: [] }, "later")));
  const states = client.subscribeSessionUpdates(session);
  assert.equal((await states.next()).value?.cursor, "start");
  await assert.rejects(states.next(), ProtocolError);
  assert.equal(requests.length, 2);
});

const livePreview = fullPreview({
  item_id: "preview", agent_id: "m", run_id: "run",
  kind: "assistant_text", text: "中😀",
});
const liveAppend = (key: string, offset: number, rev: number) =>
  event("live", { agent_id: "m", rev, op: { append: { key, field: "text", offset, text: "尾" } } });

// @scenario live-incremental-frames@0b5e63499ef4339a
test("discards a repeated live revision and applies the next committed update", async () => {
  const preview = livePut(livePreview, 5);
  const { client, requests } = fixture(Response.json(opening("start")),
    sse(event("live_snapshot", { items: [] }), preview, preview,
      event("update", { upsert_items: [] }, "next")));
  const states = client.subscribeSessionUpdates(session);
  try {
    await states.next(); // opening
    await states.next(); // live snapshot
    assert.deepEqual(observationPreviews((await states.next()).value!), [livePreview]);
    const committed = (await states.next()).value!;
    assert.equal(committed.cursor, "next");
    assert.deepEqual(observationPreviews(committed), [livePreview]);
    assert.equal(requests.length, 2);
  } finally {
    await states.return(undefined);
  }
});

for (const [reason, gap] of [
  ["incorrect offset", liveAppend("preview", 3, 7)],
  ["already-covered text at an incorrect offset", event("live", {
    agent_id: "m", rev: 7, op: { append: { key: "preview", field: "text", offset: 0, text: "中" } },
  })],
  ["missing append entry", liveAppend("missing", 0, 7)],
  ["missing patch entry", event("live", {
    agent_id: "m", rev: 7, op: { patch: { key: "missing", set: { ended_at: 2 } } },
  })],
] as const) {
  test(`reopens live previews from the applied cursor after an ${reason}`, async () => {
    const recovered = { ...livePreview, text: "中😀完整" };
    const reconnects: number[] = [];
    const { client, requests } = fixture(
      Response.json(opening("start")),
      sse(event("live_snapshot", { items: [] }), event("update", { upsert_items: [] }, "confirmed"),
        livePut(livePreview, 5), gap, event("update", { upsert_items: [] }, "discard")),
      sse(event("live_snapshot", { items: [recovered] }),
        liveAppend("preview", 4, 2), event("update", { upsert_items: [] }, "next")),
    );
    const states = client.subscribeSessionUpdates(session, { onReconnect: () => reconnects.push(requests.length) });
    try {
      await states.next(); // opening
      await states.next(); // live snapshot
      assert.equal((await states.next()).value?.cursor, "confirmed");
      assert.deepEqual(observationPreviews((await states.next()).value!), [livePreview]);
      const rebuilt = (await states.next()).value!;
      assert.equal(rebuilt.cursor, "confirmed");
      assert.deepEqual(observationPreviews(rebuilt), [recovered]);
      const appended = (await states.next()).value!;
      assert.equal(appended.cursor, "confirmed");
      assert.deepEqual(observationPreviews(appended), [{ ...recovered, text: "中😀完整尾" }]);
      assert.equal((await states.next()).value?.cursor, "next");
      assert.deepEqual(reconnects, [2]);
      assert.deepEqual(requests[2]?.body, { session_id: session, observation_cursor: "confirmed" });
    } finally {
      await states.return(undefined);
    }
  });
}

test("a malformed incremental frame fails without reopening the preview", async () => {
  const { client, requests } = fixture(Response.json(opening("start")),
    sse(event("live_snapshot", { items: [] }), livePut(livePreview, 5),
      liveAppend("preview", -1, 5),
      event("update", { upsert_items: [] }, "discard")));
  const states = client.subscribeSessionUpdates(session);
  try {
    await states.next(); // opening
    await states.next(); // live snapshot
    await states.next(); // preview
    await assert.rejects(states.next(), ProtocolError);
    assert.equal(requests.length, 2);
  } finally {
    await states.return(undefined);
  }
});

test("forwards the closing reason and releases the connection without reading buffered frames", async () => {
  const closed = { reason: "access_revoked" };
  const { client } = fixture(sse(event("closed", closed),
    event("update", { upsert_items: [] }, "after-close")));
  const stream = await client.streamSessionUpdates(session, "start");
  const frame = await stream.events.next();
  assert.deepEqual(frame, { done: false, value: { event: "closed", data: closed } });
  assert.equal(frame.done, false);
  stream.acknowledge(frame.value);
  assert.equal((await stream.events.next()).done, true);
  assert.equal(stream.lastEventId(), "");
});

test("a permanent close before the live snapshot never marks the subscription ready", async () => {
  for (const reason of ["access_revoked", "protocol_error", "storage_corrupted", "journal_format_unsupported"]) {
    const { client, requests } = fixture(Response.json(opening("start")), sse(event("closed", { reason })));
    const lifecycle: string[] = [];
    const states = client.subscribeSessionUpdates(session, {
      onReady: () => lifecycle.push("ready"),
      onReconnect: () => lifecycle.push("reconnect"),
    });
    assert.equal((await states.next()).value?.cursor, "start");
    await assert.rejects(states.next(), { name: "SessionObservationClosedError", reason, retryable: false });
    assert.deepEqual(lifecycle, []);
    assert.equal(requests.length, 2);
  }
});

test("validates the closing reason and rejects extra fields or an SSE id", async () => {
  for (const frame of [
    event("closed", { reason: "unknown" }),
    event("closed", { reason: "access_revoked", extra: true }),
    event("closed", { reason: "access_revoked" }, "forbidden"),
    event("closed", { reason: "access_revoked" }, ""),
  ]) {
    const { client } = fixture(sse(frame));
    const stream = await client.streamSessionUpdates(session, "start");
    await assert.rejects(stream.events.next(), ProtocolError);
  }
});

test("becomes ready only on a valid live snapshot and resumes a temporary close from the last applied update", async () => {
  const { client, requests } = fixture(
    Response.json(opening("start")),
    sse(event("live_snapshot", { items: [] }), event("update", { upsert_items: [] }, "applied"),
      livePut({ item_id: "preview", agent_id: "m", run_id: "run", step: 1, started_at: 1, attempt: 1, kind: "assistant_text", text: "preview", stats: { output_tokens: 1, estimated: true } }, 1),
      event("closed", { reason: "stream_unavailable" }),
      event("update", { upsert_items: [] }, "after-close")),
    sse(event("live_snapshot", { items: [] })),
  );
  const lifecycle: string[] = [];
  const states = client.subscribeSessionUpdates(session, {
    onReady: () => lifecycle.push("ready"),
    onReconnect: () => lifecycle.push("reconnect"),
  });
  assert.equal((await states.next()).value?.cursor, "start");
  assert.deepEqual(lifecycle, []);
  assert.equal((await states.next()).value?.cursor, "start");
  assert.deepEqual(lifecycle, ["ready"]);
  assert.equal((await states.next()).value?.cursor, "applied");
  assert.equal(observationPreviews((await states.next()).value!).length, 1);
  const resumed = (await states.next()).value!;
  assert.equal(resumed.cursor, "applied");
  assert.equal(observationPreviews(resumed).length, 0);
  assert.deepEqual(lifecycle, ["ready", "reconnect", "ready"]);
  await states.return(undefined);
  assert.deepEqual(requests.map(request => request.body), [
    { session_id: session },
    { session_id: session, observation_cursor: "start" },
    { session_id: session, observation_cursor: "applied" },
  ]);
});

test("a malformed live snapshot never marks the subscription ready", async () => {
  const { client } = fixture(Response.json(opening("start")), sse(event("live_snapshot", { items: [{}] })));
  let ready = 0;
  const states = client.subscribeSessionUpdates(session, { onReady: () => ready++ });
  await states.next();
  await assert.rejects(states.next(), ProtocolError);
  assert.equal(ready, 0);
});

test("rejects an update for a different session before applying its cursor", async () => {
  const { client, requests } = fixture(Response.json(opening("start")),
    sse(event("update", { snapshot: { ...snapshot, session_id: "other" } }, "foreign")));
  const states = client.subscribeSessionUpdates(session);
  assert.equal((await states.next()).value?.cursor, "start");
  await assert.rejects(states.next(), ProtocolError);
  assert.equal(requests.length, 2);
});

test("rejects an invalid page limit before dispatch", async () => {
  const { client, requests } = fixture();
  for (const limit of [0, 101, 1.5]) {
    await assert.rejects(client.readSessionTimeline(session, { limit }), TypeError);
  }
  assert.equal(requests.length, 0);
});

test("passes the engine's subscription admission rejection on without retrying", async () => {
  const { client, requests } = fixture(Response.json(opening("start")),
    Response.json({ error: "ENGINE_UNAVAILABLE", detail: "Session observation is unavailable" }, { status: 503 }));
  const states = client.subscribeSessionUpdates(session);
  assert.equal((await states.next()).value?.cursor, "start");
  await assert.rejects(states.next(), { name: "EngineError", status: 503, code: "ENGINE_UNAVAILABLE" });
  assert.equal(requests.length, 2);
});

test("a disconnected observer eventually reports a transport error", async () => {
  const { client, requests } = fixture(Response.json(opening("start")), sse(), sse(), sse(), sse());
  const attempts: number[] = [];
  const states = client.subscribeSessionUpdates(session, { onReconnect: () => attempts.push(requests.length) });
  assert.equal((await states.next()).value?.cursor, "start");
  await assert.rejects(states.next(), TransportError);
  assert.deepEqual(attempts, [2, 3, 4]);
  assert.equal(requests.length, 5);
});

test("abort cancels the active reader and ends observation", async () => {
  const controller = new AbortController();
  const { client, requests } = fixture(Response.json(opening("start")), new Response(new ReadableStream<Uint8Array>({
    start(stream) { stream.enqueue(new TextEncoder().encode(event("live_snapshot", { items: [] }))); },
  }), { headers: { "Content-Type": "text/event-stream" } }));
  let reconnects = 0;
  const states = client.subscribeSessionUpdates(session, {
    signal: controller.signal,
    onReconnect: () => reconnects++,
  });
  await states.next();
  await states.next();
  const pending = states.next();
  controller.abort();
  assert.equal((await pending).done, true);
  assert.equal(reconnects, 0);
  assert.equal(requests.length, 2);
});

test("searches only the supplied sessions and rejects out-of-scope hits", async () => {
  const hit = { session_id: session, item_id: "i1", run_id: "r1", kind: "input", snippet: "🙂文本", snippet_offset: 1, offset: 1, length: 2 };
  const { client, requests } = fixture(Response.json({ hits: [hit] }), Response.json({ hits: [{ ...hit, session_id: "foreign" }] }));
  assert.deepEqual(await client.searchSessions([session], "文本"), { hits: [hit] });
  assert.equal(requests[0]?.path, "/sessions/search");
  assert.deepEqual(requests[0]?.body, { session_ids: [session], query: "文本" });
  await assert.rejects(client.searchSessions([session], "文本"), ProtocolError);
  await assert.rejects(client.searchSessions([], "文本"), TypeError);
});
