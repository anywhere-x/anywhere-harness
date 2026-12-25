import { test } from "node:test";
import assert from "node:assert/strict";
import { AnywhereClient, noAuth, RequestConfigValidationError } from "../dist/index.js";

// @proves IB-12 SK-03 V-25 SK-01
function fixture() {
  const requests: Record<string, unknown>[] = [];
  const client = new AnywhereClient({ baseUrl: "https://engine.invalid", auth: noAuth(),
    fetch: async (url, init) => {
      const body = JSON.parse(String(init?.body));
      requests.push(body);
      if (String(url).endsWith("/sessions/inputs/submit")) {
        return Response.json({ status: "accepted", request_id: body.request_id });
      }
      return new Response(JSON.stringify({ status: "delivered" }), { status: 200 });
    },
  });
  return { client, requests };
}

test("createSession metadata preserves JSON/null/empty objects and rejects lossy inputs before HTTP", async () => {
  const { client, requests } = fixture();
  const metadata = { from: "产品", data: [{ active: false, empty: null, value: 1.5 }] };
  await client.createSessionNext({ request_id: "fixture-create", metadata });
  assert.deepEqual(requests[0].metadata, metadata);
  await client.createSessionNext({ request_id: "fixture-create", metadata: {} });
  assert.deepEqual(requests[1].metadata, {});
  await client.createSessionNext({ request_id: "fixture-create", metadata: null });
  assert.equal(requests[2].metadata, null);
  await client.createSessionNext({ request_id: "fixture-create" });
  assert.equal(Object.hasOwn(requests[3], "metadata"), false);
  for (const value of [[], 42, { x: undefined }, { x: NaN }, { x: new Date() }]) {
    await assert.rejects(() => client.createSessionNext({ request_id: "fixture-create", metadata: value as never }), TypeError);
  }
  assert.equal(requests.length, 4);
});

test("metadata rejects non-JSON values before sending rather than silently rewriting them", async () => {
  const circular: Record<string, unknown> = {};
  circular.self = circular;
  const sparse = new Array(1);
  for (const metadata of [[], 1, "source", true, { a: undefined }, { a: NaN }, { a: Infinity },
    { a: new Date("2020-01-01") }, { a: new Map() }, { a: () => "hidden" },
    { a: Symbol("hidden") }, { a: 1n }, { a: sparse }, circular]) {
    const { client, requests } = fixture();
    await assert.rejects(() => client.submitSessionInput({
      session_id: "session",
      request_id: "metadata-invalid",
      input: { kind: "message", text: "body", metadata: metadata as never },
    }), TypeError);
    assert.equal(requests.length, 0, "invalid metadata must not issue a request");
  }
});

test("metadata preserves product-defined JSON, empty objects and explicit absence", async () => {
  const { client, requests } = fixture();
  const metadata = { from: "产品", data: [{ active: false, empty: null, value: 1.5 }], nested: {} };
  for (const [index, value] of [metadata, {}, undefined].entries()) {
    await client.submitSessionInput({
      session_id: "session", request_id: `metadata-${index}`,
      input: { kind: "message", text: "body", metadata: value },
    });
    const input = requests[index].input as Record<string, unknown>;
    assert.deepEqual(input.metadata, value);
    assert.equal(Object.hasOwn(input, "metadata"), value !== undefined);
  }
});

test("submission rejects invalid full and partial configurations before HTTP", async () => {
  const { client, requests } = fixture();
  const input = { kind: "message" as const, text: "hello" };
  const request = { session_id: "session", request_id: "config-check", input };
  const invalid = [
    { config: { permission: { preset: "readonly" }, models: [{ id: "m", name: "m", base_url: "https://model.invalid", api_key: "fixture-plaintext" }] } },
    { config_patch: { permission: { reviewer: { model: { api_key: "fixture-plaintext" } } } } },
    { config_patch: { agent: { context: { reserve_ratio: undefined } } } },
  ];
  for (const config of invalid) {
    await assert.rejects(client.submitSessionInput({ ...request, ...config }), (error: unknown) =>
      error instanceof RequestConfigValidationError && !error.message.includes("fixture-plaintext"));
  }
  assert.equal(requests.length, 0);
  const config_patch = { agent: { context: { reserve_ratio: 0.2 } } };
  await client.submitSessionInput({ ...request, config_patch });
  assert.deepEqual(requests, [{ ...request, config_patch }]);
});

test("submission sends the validated snapshot and correlates its original request number", async () => {
  const request = {
    session_id: "session", request_id: "original",
    input: { kind: "message" as const, text: "hello", metadata: { label: "original" } },
    config: { permission: { preset: "readonly" } },
  };
  const expected = structuredClone(request);
  let transmitted: unknown;
  const client = new AnywhereClient({
    baseUrl: "https://engine.invalid",
    auth: () => {
      request.request_id = "changed";
      request.input.metadata.label = "changed";
      request.config.permission.preset = "changed";
      return {};
    },
    fetch: async (_url, init) => {
      transmitted = JSON.parse(String(init?.body));
      return Response.json({ status: "accepted", request_id: "original" });
    },
  });
  await client.submitSessionInput(request);
  assert.deepEqual(transmitted, expected);
});

// @scenario session-resource-locators@9db37d6ac9109ddb
test("session resource locations use kind-specific URI fields", async () => {
  const { client, requests } = fixture();
  const request = {
    session_id: "session", request_id: "resource-locators",
    input: { kind: "message" as const, text: "Review the workspace." },
  };
  const config = {
    permission: { preset: "readonly" },
    devices: { list: [{ id: "build", type: "local", root: "/data" }] },
    workspaces: { active: "project", list: [{ id: "project", root_uri: "file://build/work" }] },
    agent: { skills: [{ name: "review", description: "Review the project", source_uri: "file://build/skills/review" }] },
    mcps: [
      { name: "docs", transport: "http", url: "http://localhost/mcp", connect_from_device: "build" },
      { name: "direct", transport: "http", url: "https://mcp.example.test/mcp" },
      { name: "index", transport: "stdio", source_uri: "https://assets.example.test/index.zip", version: "v2", command: ["node", "server.mjs"] },
    ],
  };
  await client.submitSessionInput({ ...request, config });
  assert.deepEqual(requests[0].config, config);
  for (const invalid of [
    { ...config, workspaces: { list: [{ id: "project", device: "build", path: "/work" }] } },
    { ...config, agent: { skills: [{ name: "review", description: "Review", source_uri: "ftp://example.test/skill.zip" }] } },
    { ...config, mcps: [{ ...config.mcps[2], cwd: "/work" }] },
    { ...config, mcps: [{ ...config.mcps[0], source_uri: config.mcps[2].source_uri }] },
  ]) {
    await assert.rejects(client.submitSessionInput({ ...request, config: invalid }), RequestConfigValidationError);
  }
  assert.equal(requests.length, 1);
});
