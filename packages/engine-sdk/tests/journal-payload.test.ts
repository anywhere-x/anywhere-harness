import { test } from "node:test";
import assert from "node:assert/strict";
import { bearerAuth, EngineError, AnywhereClient, noAuth, type JournalResponse, type JournalRow } from "../dist/index.js";

// The ordinary journal read is the only surface that carries the dynamic MCP tool list (SV-15): the SDK must hand
// each committed row's payload back unchanged, so `payload.sources[].tools[].input_schema` reaches the product as
// the engine committed it. There is no dedicated tool-manifest operation any more.

const coordinates = { session_id: "s", agent_id: "child" };

/** One committed `tools.resolved` row exactly as the engine returns it: public declarations only. */
const toolsRow: JournalRow = {
  seq: 41, type: "tools.resolved", run_id: "r", step: 3, source_key: null, occurred_at: 1,
  payload: {
    sources: [
      { name: "search", kind: "mcp", status: "ok", tools: [
        { name: "search.query", title: "<Search>", description: "a **description**", read_only: true,
          input_schema: { type: "object", properties: { query: { type: "string" } }, required: ["query"] } },
      ] },
      { name: "offline", kind: "mcp", status: "failed", tools: [] },
    ],
  },
};

/** One committed `input.received` row: the request config comes back from the same row, already redacted by the engine. */
const inputRow: JournalRow = {
  seq: 40, type: "input.received", run_id: "r", step: null, source_key: null, occurred_at: 1,
  payload: {
    messages: [{ role: "user", content: "hello" }],
    config: { model: { name: "fixture-model" }, mcps: [{ name: "search", transport: "stdio", command: "search" }] },
  },
};

function response(items: JournalRow[], next_before_seq: number | null = null): JournalResponse {
  return { ...coordinates, items, page: { has_more: next_before_seq !== null, next_before_seq } };
}

// @proves SV-15
test("the ordinary journal read hands back each committed row unchanged, including tool declarations and input schema", async () => {
  const pages = [response([toolsRow], inputRow.seq), response([inputRow])];
  const bodies: unknown[] = [];
  const client = new AnywhereClient({ baseUrl: "https://engine.invalid", auth: bearerAuth("fixture"),
    fetch: async (url, init) => {
      assert.equal(String(url), "https://engine.invalid/v1/journal");
      assert.equal(init?.method, "POST");
      assert.equal(new Headers(init?.headers).get("Authorization"), "Bearer fixture");
      bodies.push(JSON.parse(String(init?.body)));
      return Response.json(pages[bodies.length - 1]);
    },
  });
  const first = await client.journal(coordinates.session_id, coordinates.agent_id, { limit: 1 });
  assert.deepEqual(bodies[0], { session_id: "s", agent_id: "child", limit: 1 });
  // The tool row is the whole dynamic MCP list, schema included: nothing is projected away or re-shaped by the SDK.
  assert.deepEqual(first.items, [toolsRow]);
  assert.deepEqual(first.items[0]!.payload.sources, [
    { name: "search", kind: "mcp", status: "ok", tools: [
      { name: "search.query", title: "<Search>", description: "a **description**", read_only: true,
        input_schema: { type: "object", properties: { query: { type: "string" } }, required: ["query"] } },
    ] },
    { name: "offline", kind: "mcp", status: "failed", tools: [] },
  ]);
  assert.deepEqual(first.page, { has_more: true, next_before_seq: inputRow.seq });

  // Page on with the cursor: the request config is read from its own `input.received` row, verbatim.
  const second = await client.journal(coordinates.session_id, coordinates.agent_id,
    { before_seq: first.page.next_before_seq! });
  assert.deepEqual(bodies[1], { session_id: "s", agent_id: "child", before_seq: inputRow.seq });
  assert.deepEqual(second.items, [inputRow]);
  assert.deepEqual(second.page, { has_more: false, next_before_seq: null });
});

test("the journal read surfaces the engine's authorization failure instead of fabricating rows", async () => {
  const client = new AnywhereClient({ baseUrl: "https://engine.invalid", auth: bearerAuth("fixture"),
    fetch: async () => Response.json({ error: "UNAUTHORIZED", detail: "Access revoked" }, { status: 401 }),
  });
  await assert.rejects(client.journal(coordinates.session_id, coordinates.agent_id),
    (error) => error instanceof EngineError && error.code === "UNAUTHORIZED");
});

test("no dedicated tool-manifest operation remains on the client", () => {
  const client = new AnywhereClient({ baseUrl: "https://engine.invalid", auth: noAuth() });
  assert.equal("toolSourceManifest" in AnywhereClient.prototype, false);
  assert.equal("toolSourceManifest" in client, false);
});
