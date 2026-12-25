import { test } from "node:test";
import assert from "node:assert/strict";
import { AnywhereClient, noAuth } from "../dist/index.js";

// @proves DO-14
test("stopProcess preserves the exact startup call ID and legacy body", async () => {
  const requests: unknown[] = [];
  const client = new AnywhereClient({ baseUrl: "https://engine.invalid", auth: noAuth(),
    fetch: async (url, init) => {
      assert.equal(String(url), "https://engine.invalid/v1/sessions/processes/stop");
      requests.push(JSON.parse(String(init?.body)));
      return new Response(JSON.stringify({ status: "stopped" }), { status: 200 });
    },
  });
  assert.deepEqual(await client.stopProcess("s", "child", "p", " old-call "), { status: "stopped" });
  await client.stopProcess("s", "child", "p");
  assert.deepEqual(requests, [
    { session_id: "s", agent_id: "child", process_id: "p", call_id: " old-call " },
    { session_id: "s", agent_id: "child", process_id: "p" },
  ]);
});
