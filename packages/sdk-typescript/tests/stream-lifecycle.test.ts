/* @proves SV-03 SV-13 MB-06
 * @scenario sdk-live-snapshot-lifecycle@cd53c41e79f257ae
 */
import test from "node:test";
import assert from "node:assert/strict";
import { AnywhereClient, noAuth, observationPreviews } from "../dist/index.js";

const sessionId = "session";
const opening = () => Response.json({
  snapshot: {
    session_id: sessionId, agent_id: "main", main_agent_id: "main",
    lifecycle: "active", activity: "idle",
    agents: [{
      agent_id: "main", rev: 1, status: "idle", suspended: false, stage: null,
      tool_sources: [], inherited_subagents: [], context_usage: null,
    }],
    rev: 1, subagents: [], subagents_rev: 0, queued_inputs: [], pending_blocks: [],
  },
  items: [], before: null, observation_cursor: "opening",
});
const frame = (name: string, data: unknown, cursor?: string) =>
  (cursor ? `id: ${cursor}\n` : "") + `event: ${name}\ndata: ${JSON.stringify(data)}\n\n`;
const headers = { "Content-Type": "text/event-stream" };
const preview = (id: string) => ({ item_id: id, agent_id: "main", kind: "assistant_text", text: id });
/** One incremental `live` frame: a put of the full entry with the revision after applying it. */
const putItem = (item: Record<string, unknown>) =>
  ({ ...item, run_id: "run", step: 1, started_at: 1, attempt: 1, stats: { output_tokens: 1, estimated: true } });
const put = (item: Record<string, unknown>, rev: number) =>
  frame("live", { agent_id: "main", rev, op: { put: { item: putItem(item) } } });

function observer(subscribe: () => Response | Promise<Response>) {
  return new AnywhereClient({
    baseUrl: "http://fixture",
    auth: noAuth(),
    fetch: async url => new URL(String(url)).pathname === "/sessions/timeline/read" ? opening() : subscribe(),
  });
}

test("reconnection replaces the preview snapshot and later commits preserve unrelated previews", async () => {
  const replies = [
    frame("live_snapshot", { items: [preview("old"), preview("removed")] })
      + frame("live_remove", { item_ids: ["removed"] }),
    frame("live_snapshot", { items: [] })
      + put(preview("new"), 1)
      + frame("update", { upsert_items: [{ item_id: "committed", kind: "input", rev: 2 }] }, "updated"),
  ];
  const states = observer(() => new Response(replies.shift(), { headers })).subscribeSessionUpdates(sessionId);
  try {
    assert.equal((await states.next()).value?.cursor, "opening");
    assert.deepEqual(observationPreviews((await states.next()).value!), [preview("old"), preview("removed")]);
    assert.deepEqual(observationPreviews((await states.next()).value!), [preview("old")]);
    const replacement = (await states.next()).value!;
    assert.deepEqual(observationPreviews(replacement), []);
    assert.equal(replacement.cursor, "opening");
    const live = (await states.next()).value!;
    assert.deepEqual(observationPreviews(live), [putItem(preview("new"))]);
    assert.equal(live.cursor, "opening");
    const committed = (await states.next()).value!;
    assert.equal(committed.cursor, "updated");
    assert.deepEqual(observationPreviews(committed), [putItem(preview("new"))]);
    assert.ok(committed.items.has("committed"));
  } finally { await states.return(undefined); }
});

test("an aborted subscription releases its late response while the new subscription continues", { timeout: 5000 }, async () => {
  const requestStarted = Promise.withResolvers<void>();
  const oldResponse = Promise.withResolvers<Response>();
  const abort = new AbortController();
  let connections = 0;
  let oldReaderCancelled = false;
  const client = observer(() => {
    if (++connections === 1) {
      requestStarted.resolve();
      return oldResponse.promise;
    }
    return new Response(frame("live_snapshot", { items: [preview("current")] })
      + put(preview("next"), 1), { headers });
  });
  const old = client.subscribeSessionUpdates(sessionId, { signal: abort.signal });
  const current = client.subscribeSessionUpdates(sessionId);
  const releaseOld = () => oldResponse.resolve(new Response(new ReadableStream({
    start(reader) { reader.enqueue(new TextEncoder().encode(frame("live_snapshot", { items: [preview("stale")] }))); },
    cancel() { oldReaderCancelled = true; },
  }), { headers }));

  try {
    await old.next();
    const pending = old.next();
    await requestStarted.promise;
    abort.abort();

    await current.next();
    assert.deepEqual(observationPreviews((await current.next()).value!), [preview("current")]);
    releaseOld();
    assert.equal((await pending).done, true);
    assert.equal(oldReaderCancelled, true);
    assert.deepEqual(observationPreviews((await current.next()).value!), [preview("current"), putItem(preview("next"))]);
    assert.equal(connections, 2);
  } finally {
    abort.abort();
    releaseOld();
    await old.return(undefined);
    await current.return(undefined);
  }
});

test("cancelling from the ready callback prevents publication of that snapshot and buffered frames", async () => {
  const abort = new AbortController();
  const client = observer(() => new Response(frame("live_snapshot", { items: [preview("cancelled")] })
    + frame("update", { upsert_items: [] }, "buffered"), { headers }));
  const states = client.subscribeSessionUpdates(sessionId, { signal: abort.signal, onReady: () => abort.abort() });
  assert.equal((await states.next()).value?.cursor, "opening");
  assert.equal((await states.next()).done, true);
  assert.equal((await states.next()).done, true);
});
