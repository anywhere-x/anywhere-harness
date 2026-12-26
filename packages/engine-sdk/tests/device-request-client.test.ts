/* SDK consumer assertions only; Runtime auth/ledger/readiness require their own integration evidence.
 * @proves DV-26 DV-29 DV-31
 */
import test from "node:test";
import assert from "node:assert/strict";
import { DEVICE_PROTOCOL_VERSION, requestFingerprint, type DeviceFacts } from "@anywhere-x/device-protocol";
import { DeviceRequestClient, deviceHttpDispatch } from "../dist/device-request-client.js";
import { context, fixture, reply, params, hasCode } from "./device-fixture.ts";

test("request builder preserves explicit direct identity, authority clock and original request fingerprint", async () => {
  const { client, sent } = fixture();
  const prepared = await client.prepare("exec", params(), { requestId: "fixture-operation" });
  assert.equal(sent.length, 1);
  assert.equal(sent[0].operation, "capabilities");
  assert.equal(prepared.request.protocol_version, DEVICE_PROTOCOL_VERSION);
  assert.equal(prepared.request.runtime_instance_id, "fixture-instance");
  assert.equal(prepared.request.admission_deadline_at, "2030-01-01T00:00:30.000Z");
  assert.deepEqual(prepared.request.authorization.auth_context, context());
  assert.equal("session_id" in prepared.request.authorization.auth_context, false);
  assert.equal(prepared.fingerprint, requestFingerprint(prepared.request));
  await client.send(prepared);
  await client.send(prepared);
  assert.deepEqual(sent[1], sent[2], "resend changed deadline, params, sample or request identity");
  assert.equal(Object.isFrozen(prepared.request.params), true);
  // Pairing is by version alone: no digest of the contract travels on a request or its identity.
  for (const digest of ["contract_digest", "local_frame_digest"]) {
    assert.equal(Object.hasOwn(prepared.request, digest), false, `${digest} must not be sent on a request`);
    assert.equal(Object.hasOwn(prepared.request.authorization, digest), false, `${digest} must not be sent in the authorization envelope`);
  }
});

test("verified capabilities carry the protocol version and no contract digest", async () => {
  const { client } = fixture();
  const verified = await client.capabilities();
  assert.equal(verified.protocol_version, DEVICE_PROTOCOL_VERSION);
  for (const digest of ["contract_digest", "local_frame_digest"]) {
    assert.equal(Object.hasOwn(verified, digest), false, `capabilities must not carry ${digest}`);
  }
});

test("expired or uncertain admission never extends the original deadline or reboots the operation", async () => {
  const value = fixture();
  const prepared = await value.client.prepare("exec", params(), { requestId: "fixed", horizonMs: 10 });
  value.advance(10);
  await assert.rejects(value.client.send(prepared), hasCode("ADMISSION_TIME_UNCERTAIN"));
  value.advance(5);
  await assert.rejects(value.client.send(prepared), hasCode("REQUEST_EXPIRED"));
  assert.equal(value.sent.length, 1, "expired operation was sent or a new capabilities sample silently extended it");
});

for (const field of ["request_id", "operation", "device_id", "runtime_instance_id", "request_fingerprint"]) {
  test(`response with another ${field} is never returned as this operation`, async () => {
    const value = fixture((request, response) => request.operation === "capabilities" ? response
      : { ...response, [field]: field === "operation" ? "file.list" : field === "request_fingerprint" ? "0".repeat(64) : "other" });
    const prepared = await value.client.prepare("exec", params(), { requestId: "request" });
    await assert.rejects(value.client.send(prepared), hasCode("DEVICE_PROTOCOL_VIOLATION"));
  });
}
for (const broken of ["old-protocol", "newer-protocol", "wrong-probe", "wrong-instance"]) {
  test(`capabilities ${broken} refuses preparation with no fallback`, async () => {
    const value = fixture((_request, response) => {
      const result = structuredClone(response.result) as DeviceFacts;
      // Pairing is by version alone, so both sides of the current version are refused: a peer that
      // speaks an older protocol is too old, and one that speaks a newer protocol is incompatible.
      if (broken === "old-protocol") (result as { protocol_version: number }).protocol_version = DEVICE_PROTOCOL_VERSION - 1;
      if (broken === "newer-protocol") (result as { protocol_version: number }).protocol_version = DEVICE_PROTOCOL_VERSION + 1;
      if (broken === "wrong-probe") result.admission_clock.probe_request_id = "other-probe";
      if (broken === "wrong-instance") result.admission_clock.runtime_instance_id = "other-instance";
      return { ...response, result };
    });
    await assert.rejects(value.client.prepare("exec", params(), { requestId: "request" }));
    assert.equal(value.sent.length, 1);
  });
}

test("Device preparation captures params and authorization before its asynchronous clock probe", async () => {
  let release!: () => void;
  const gated = new Promise<void>(resolve => { release = resolve; });
  const auth = context();
  const original = params();
  const client = new DeviceRequestClient({ stableDeviceId: "fixture-device", credential: "fixture-token", authorizationContext: auth,
    dispatch: async request => { await gated; return reply(request); } });
  const preparing = client.prepare("exec", original, { requestId: "immutable" });
  original.file_mutation.to = "changed-after-intent";
  auth.authorization_context_id = "different-choice";
  release();
  const prepared = await preparing;
  assert.equal((prepared.request.params as ReturnType<typeof params>).file_mutation.to, "target");
  assert.equal(prepared.request.authorization.auth_context.authorization_context_id, "fixture-explicit-choice");
});

test("terminal operations share only a recent verified sample and still use fresh immutable request IDs", async () => {
  const { client, sent, advance } = fixture((request, response) => request.operation === "capabilities"
    ? response : { ...response, result: { terminal_id: "pty", input_id: "input", accepted: true, duplicate: false } });
  const input = { terminal_id: "pty", input_id: "input", data_b64: "YQ==" };
  const verified = await client.capabilities();
  assert.equal(client.verifiedCapabilities, verified);
  assert.ok(Object.isFrozen(verified.admission_clock));
  const first = await client.prepare("terminal.input", input, { requestId: "first" });
  await client.send(first);
  advance(1_000);
  const second = await client.prepare("terminal.input", input, { requestId: "second" });
  await client.send(second);
  assert.deepEqual(sent.map(request => request.operation), ["capabilities", "terminal.input", "terminal.input"]);
  assert.equal(first.request.admission_sample_id, second.request.admission_sample_id);
  assert.equal(first.request.admission_deadline_at, second.request.admission_deadline_at);
  assert.notEqual(first.fingerprint, second.fingerprint);
  advance(10_000);
  const [third, fourth] = await Promise.all(["third", "fourth"].map(requestId => client.prepare("terminal.input", input, { requestId })));
  assert.equal(sent.filter(request => request.operation === "capabilities").length, 2, "an expired binding sample is refreshed once");
  assert.notEqual(third.fingerprint, fourth.fingerprint);
  await client.prepare("terminal.input", input, { requestId: "short-budget", horizonMs: 1 });
  assert.equal(sent.filter(request => request.operation === "capabilities").length, 3, "a too-short horizon cannot reuse the prior sample");
  await client.prepare("exec", params(), { requestId: "move" });
  assert.equal(sent.filter(request => request.operation === "capabilities").length, 4, "unrelated operations still perform their own probe");
});

test("a settings change between preparation and send dispatches no terminal bytes", async () => {
  let current = true;
  const seen: string[] = [];
  const client = new DeviceRequestClient({ stableDeviceId: "fixture-device", credential: "fixture", authorizationContext: context(),
    assertCurrent: () => { if (!current) throw Object.assign(new Error("binding changed"), { code: "DEVICE_SETTINGS_CHANGED" }); },
    dispatch: async request => { seen.push(request.operation); return reply(request); } });
  const prepared = await client.prepare("terminal.input", { terminal_id: "pty", input_id: "input", data_b64: "YQ==" }, { requestId: "before-edit" });
  current = false;
  await assert.rejects(client.send(prepared), {
    code: "DEVICE_SETTINGS_CHANGED", dispatch_stage: "not_sent", result_certainty: "not_executed",
  });
  assert.deepEqual(seen, ["capabilities"]);
});

test("a paired Runtime mismatch rejects terminal input without replay or rebinding", async () => {
  const { client, sent } = fixture((request, response) => {
    if (request.operation === "capabilities") return response;
    const { result: _result, ...paired } = response;
    return { ...paired, runtime_instance_id: "replacement", state: "rejected", error: { code: "RUNTIME_INSTANCE_MISMATCH", detail: "Runtime changed" } };
  });
  await client.capabilities();
  const prepared = await client.prepare("terminal.input", { terminal_id: "pty", input_id: "input", data_b64: "YQ==" }, { requestId: "old-tab" });
  await assert.rejects(client.send(prepared), hasCode("RUNTIME_INSTANCE_MISMATCH"));
  assert.equal(client.verifiedCapabilities, undefined);
  assert.equal(client.pinnedRuntimeInstanceId, "fixture-instance");
  assert.deepEqual(sent.map(request => request.operation), ["capabilities", "terminal.input"]);
});

test("a prepared operation cannot be sent using another Device credential/context", async () => {
  const first = fixture();
  const second = fixture();
  const prepared = await first.client.prepare("exec", params(), { requestId: "request" });
  await assert.rejects(second.client.send(prepared), hasCode("INVALID_ARGUMENT"));
  assert.equal(second.sent.length, 0);
});

test("HTTP thin dispatch uses only the canonical device URL and rejects duplicate JSON rather than guessing error states", async () => {
  let target = "";
  let body = "";
  const dispatch = deviceHttpDispatch({ endpoint: "https://fixture.invalid", fetch: (async (url, init) => {
    target = String(url); body = String(init?.body);
    return new Response('{"state":"completed","state":"failed"}', { status: 200, headers: { "Content-Type": "application/json" } });
  }) as typeof fetch });
  const value = fixture();
  const prepared = await value.client.prepare("exec", params(), { requestId: "request" });
  await assert.rejects(dispatch(prepared.request), hasCode("DEVICE_PROTOCOL_VIOLATION"));
  assert.equal(target, "https://fixture.invalid/v1/device");
  assert.deepEqual(JSON.parse(body), prepared.request);
});
