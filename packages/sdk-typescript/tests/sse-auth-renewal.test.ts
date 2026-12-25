/* @proves SV-03 SK-09 DI-04
 * @scenario stream-auth-expiry-renewal@01248657ed6def00
 */
import test from "node:test";
import assert from "node:assert/strict";
import { AnywhereClient, noAuth, observationPreviews, TransportError } from "../dist/index.js";

test("observation transport failures explicitly declare safe reconnection without changing ordinary request defaults", async () => {
  assert.equal(new TransportError("ordinary write outcome unknown").retryable, false);
  const failingFetch = new AnywhereClient({ baseUrl: "http://fixture", auth: noAuth(),
    fetch: (async () => { throw new Error("network unavailable"); }) as typeof fetch });
  await assert.rejects(failingFetch.streamSessionUpdates("s", "previous", { agent_id: "a" }), error => {
    assert.ok(error instanceof TransportError);
    assert.equal(error.resendSafety, "safe");
    assert.equal(error.retryable, true);
    return true;
  });
  const interrupted = new AnywhereClient({ baseUrl: "http://fixture", auth: noAuth(), fetch: (async () =>
    new Response(new ReadableStream({ start(reader) { reader.error(new Error("read interrupted")); } }),
      { headers: { "Content-Type": "text/event-stream" } })) as typeof fetch });
  const connection = await interrupted.streamSessionUpdates("s", "previous", { agent_id: "a" });
  try {
    await assert.rejects(connection.events.next(), error => {
      assert.ok(error instanceof TransportError);
      assert.equal(error.resendSafety, "safe");
      assert.equal(error.retryable, true);
      return true;
    });
  } finally { await connection.close(); }
});

const frame = (type: string, data: unknown, id?: string) =>
  `${id ? `id: ${id}\n` : ""}event: ${type}\ndata: ${JSON.stringify(data)}\n\n`;

test("an admitted observation keeps its connection until EOF and resumes with freshly supplied credentials", { timeout: 3000 }, async () => {
  const requests: Array<{ path: string; cursor?: string; authorization: string | null }> = [];
  const lifecycle: string[] = [];
  const preview = { item_id: "output", agent_id: "m", kind: "assistant_text", text: "first" };
  const encode = new TextEncoder();
  let credential = "original";
  let authorizations = 0;
  let firstStream!: ReadableStreamDefaultController<Uint8Array>;
  const client = new AnywhereClient({
    baseUrl: "http://fixture",
    auth: () => {
      authorizations += 1;
      return { Authorization: `Bearer ${credential}` };
    },
    fetch: async (url, init) => {
      const path = new URL(String(url)).pathname;
      requests.push({
        path,
        cursor: JSON.parse(String(init?.body)).observation_cursor,
        authorization: new Headers(init?.headers).get("Authorization"),
      });
      if (path === "/sessions/timeline/read") {
        return Response.json({
          snapshot: {
            session_id: "s", main_agent_id: "m", lifecycle: "active", activity: "idle",
            agents: [{
              agent_id: "m", rev: 1, status: "idle", suspended: false, stage: null,
              tool_sources: [], inherited_subagents: [], context_usage: null,
            }],
            rev: 1, subagents: [], subagents_rev: 0, queued_inputs: [], pending_blocks: [],
          },
          items: [], before: null, observation_cursor: "opening",
        });
      }
      const headers = { "Content-Type": "text/event-stream" };
      if (requests.length === 2) {
        return new Response(new ReadableStream<Uint8Array>({
          start(controller) {
            firstStream = controller;
            controller.enqueue(encode.encode(frame("live_snapshot", { items: [preview] })
              + frame("update", { upsert_items: [] }, "applied")));
          },
        }), { headers });
      }
      return new Response(
        frame("live_snapshot", { items: [{ ...preview, text: "first++ resumed" }] })
        + frame("closed", { reason: "access_revoked" }), { headers },
      );
    },
  });
  const states = client.subscribeSessionUpdates("s", {
    onReady: () => lifecycle.push("ready"),
    onReconnect: () => lifecycle.push("reconnect"),
  });
  try {
    assert.equal((await states.next()).value?.cursor, "opening");
    assert.equal(observationPreviews((await states.next()).value!)[0]?.text, "first");
    assert.equal((await states.next()).value?.cursor, "applied");
    credential = "fresh";
    firstStream.enqueue(encode.encode(": ping\n\n" + frame("live", {
      agent_id: "m", rev: 2, op: { append: { key: "output", field: "text", offset: 5, text: "++" } },
    })));
    const live = (await states.next()).value!;
    assert.equal(observationPreviews(live)[0]?.text, "first++");
    assert.equal(live.cursor, "applied");
    assert.equal(authorizations, 2);
    assert.deepEqual(lifecycle, ["ready"]);

    firstStream.close();
    const resumed = (await states.next()).value!;
    assert.equal(observationPreviews(resumed)[0]?.text, "first++ resumed");
    await assert.rejects(states.next(), { name: "SessionObservationClosedError", reason: "access_revoked" });
    assert.equal(authorizations, 3);
    assert.deepEqual(lifecycle, ["ready", "reconnect", "ready"]);
    assert.deepEqual(requests, [
      { path: "/sessions/timeline/read", cursor: undefined, authorization: "Bearer original" },
      { path: "/sessions/updates/subscribe", cursor: "opening", authorization: "Bearer original" },
      { path: "/sessions/updates/subscribe", cursor: "applied", authorization: "Bearer fresh" },
    ]);
  } finally {
    await states.return(undefined);
  }
});
