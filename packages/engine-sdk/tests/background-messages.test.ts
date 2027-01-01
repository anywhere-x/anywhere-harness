import { test } from "node:test";
import assert from "node:assert/strict";
import { AnywhereClient, noAuth } from "../dist/index.js";
import type { BackgroundMessage } from "../dist/index.js";

// @proves F-09 SK-01 SV-14
function fixture() {
  const requests: Record<string, unknown>[] = [];
  const client = new AnywhereClient({ baseUrl: "https://engine.invalid", auth: noAuth(),
    fetch: async (_url, init) => {
      requests.push(JSON.parse(String(init?.body)));
      return new Response(JSON.stringify({ session_id: "new", status: "created" }), { status: 200 });
    },
  });
  return { client, requests };
}

test("createSession preserves ordered background messages and complete tool pairs in the creation request", async () => {
  const { client, requests } = fixture();
  const background: BackgroundMessage[] = [
    { role: "user", content: "existing question" },
    { role: "assistant", content: "checking", tool_calls: [{ id: "read-1", name: "Read", arguments: { path: "a.txt" } }] },
    { role: "tool", content: "existing result", tool_call_id: "read-1", tool_name: "Read" },
  ];
  await client.createSessionNext({ request_id: "create", background_messages: background });
  assert.deepEqual(requests[0].background_messages, background);
  assert.equal(requests[0].request_id, "create");
  assert.equal(Object.hasOwn(requests[0], "message"), false);
  assert.equal(Object.hasOwn(requests[0], "config"), false);
});

test("createSession rejects non-JSON background values before serialization changes them", async () => {
  for (const value of [NaN, undefined, new Date(), () => "hidden"]) {
    const { client, requests } = fixture();
    const background = [{ role: "user", content: "question", metadata: { value } }] as never;
    await assert.rejects(async () => client.createSessionNext({ request_id: "fixture-create", background_messages: background }), TypeError);
    assert.equal(requests.length, 0);
  }
});

test("createSessionNext passes portable background with the original request ID", async () => {
  const requests: unknown[] = [];
  const receipt = { request_id: "side-create", session_id: "side", main_agent_id: "m", status: "created" };
  const client = new AnywhereClient({
    baseUrl: "https://engine.invalid",
    auth: noAuth(),
    fetch: async (url, init) => {
      assert.equal(url, "https://engine.invalid/sessions/create");
      requests.push(JSON.parse(String(init?.body)));
      return Response.json(receipt);
    },
  });
  const background: BackgroundMessage[] = [
    { role: "summary-info", content: "Prior work" },
    { role: "user", content: "Open the report", attachments: [{ device_id: "files", path: "/report.txt" }] },
    { role: "assistant", content: "", tool_calls: [{ id: "read", name: "Read" }] },
    { role: "tool", content: "Report excerpt", tool_call_id: "read", tool_name: "Read" },
    { role: "system-reminder", content: "End of background", kind: "injection_footer" },
  ];
  const request = { request_id: receipt.request_id, main_agent_id: "m", background_messages: background };

  assert.deepEqual(await client.createSessionNext(request), receipt);
  assert.deepEqual(await client.createSessionNext(request), receipt);
  await assert.rejects(client.createSessionNext({
    ...request, background_messages: [{ role: "user", content: "question", metadata: { value: NaN } }],
  }), TypeError);
  assert.deepEqual(requests, [request, request]);
});

test("semantic input and native context inheritance are distinct, JSON-only creation paths", async () => {
  const {client, requests} = fixture();
  const messages = [{ role: "tool" as const, content: "Historical output" }];
  const inherit_context = { session_id: "source", agent_id: "m", reference_id: "external", note: "Independent task" };
  await client.createSessionNext({ request_id: "text", messages });
  await client.createSessionNext({ request_id: "copy", inherit_context });
  assert.deepEqual(requests, [{ request_id: "text", messages }, { request_id: "copy", inherit_context }]);
  await assert.rejects(client.createSessionNext({ request_id: "both", messages, inherit_context }), TypeError);
  await assert.rejects(client.createSessionNext({ request_id: "bad", messages: [{ role: "user", content: NaN } as never] }), TypeError);
  assert.equal(requests.length, 2);
});

test("exportBackground requests only background data and validates incomplete tool policy before I/O", async () => {
  const requests: unknown[] = [];
  const target = { session_id: "source", agent_id: "m" };
  const result = { ...target, rev: 42, background_messages: [{ role: "user", content: "unchanged" }] };
  const client = new AnywhereClient({ baseUrl: "https://engine.invalid", auth: noAuth(), fetch: async (url, init) => {
    assert.equal(url, "https://engine.invalid/v1/sessions/context");
    requests.push(JSON.parse(String(init?.body)));
    return Response.json(result);
  } });
  assert.deepEqual(await client.exportBackground(target), result);
  for (const policy of ["complete", "omit", "preserve"] as const) {
    assert.deepEqual(await client.exportBackground({ ...target, incomplete_tools: policy }), result);
  }
  await assert.rejects(client.exportBackground({ ...target, incomplete_tools: "guess" as never }), TypeError);
  await assert.rejects(client.createSessionNext({ request_id: "bad", inherit_context: { ...target, incomplete_tools: "guess" as never } }), TypeError);
  assert.deepEqual(requests, ["complete","complete","omit","preserve"].map(incomplete_tools => ({
    ...target, incomplete_tools, background_only: true,
  })));
});
