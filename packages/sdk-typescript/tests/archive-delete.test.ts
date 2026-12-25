import { test } from "node:test";
import assert from "node:assert/strict";
import { AnywhereClient, EngineError, noAuth } from "../dist/index.js";

// @proves SK-07 AR-04 AR-13 AR-15
const request = { session_id: "session-private", request_id: "lifecycle-fixture" };

function fixture(response: unknown, status = 200) {
  const calls: Array<{ url: string; body: Record<string, unknown> }> = [];
  const client = new AnywhereClient({ baseUrl: "https://engine.invalid", auth: noAuth(),
    fetch: async (url, init) => {
      assert.equal(init?.method, "POST");
      calls.push({ url: String(url), body: JSON.parse(String(init?.body)) });
      return Response.json(response, { status });
    },
  });
  return { client, calls };
}

test("deletion errors retain the declared code", async () => {
  for (const [code, status] of [["ARCHIVE_DELETE_DISABLED", 403], ["SESSION_NOT_ARCHIVED", 400],
    ["SESSION_NOT_FOUND", 400]] as const) {
    const { client, calls } = fixture({ error: { code, message: "Deletion refused" } }, status);
    await assert.rejects(client.deleteSession(request), (error: unknown) => {
      assert.ok(error instanceof EngineError);
      assert.equal(error.code, code);
      assert.equal(error.status, status);
      assert.equal(error.retryable, false);
      return true;
    });
    assert.deepEqual(calls, [{ url: "https://engine.invalid/sessions/delete", body: request }]);
  }
});
