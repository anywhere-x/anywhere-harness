import { test } from "node:test";
import assert from "node:assert/strict";
import { AnywhereClient, noAuth, type JournalResponse } from "../dist/index.js";

// @proves SV-15
test("ordinary journal preserves the coordinate and size outcome of an oversized assembly row", async () => {
  const page = {
    session_id: "s", agent_id: "child",
    items: [{ seq: 9, type: "tools.resolved", run_id: "r", step: 0, source_key: null,
      occurred_at: 1, payload: { status: "too_large" } }],
    page: { has_more: true, next_before_seq: 9 },
  } satisfies JournalResponse;
  const client = new AnywhereClient({ baseUrl: "https://engine.invalid", auth: noAuth(),
    fetch: async () => Response.json(page),
  });
  assert.deepEqual(await client.journal("s", "child", { limit: 1 }), page);
});
