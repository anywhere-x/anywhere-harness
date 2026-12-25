/* HTTP binding/SDK consumer fixture, not a running Device Runtime capability claim.
 * @proves DV-26 DV-29 DV-31
 */
import test from "node:test";
import assert from "node:assert/strict";
import { DEVICE_CONTRACT_DIGEST, type DeviceRequestV11, type V11Facts } from "@anywhere-x/device-protocol/v11";
import { DeviceV11Client, deviceV11HttpDispatch, connectDeviceV11, DeviceV11HttpError } from "../dist/device-v11-client.js";
import { context, fixture, reply, params, hasCode } from "./device-v11-fixture.ts";

for (const mismatch of [false, true]) {
  test(`anonymous identity is only pinned after authenticated capabilities ${mismatch ? "rejects a different instance" : "matches the candidate"}`, async () => {
    const calls: Array<{ url: string; method: string; body?: DeviceRequestV11 }> = [];
    const fetcher = (async (url, init) => {
      const request = init?.body === undefined ? undefined : JSON.parse(String(init.body)) as DeviceRequestV11;
      calls.push({ url: String(url), method: init?.method ?? "GET", body: request });
      let value: unknown;
      if (!request) value = { protocol_version: 11, device_id: "fixture-device", runtime_instance_id: mismatch ? "other-instance" : "fixture-instance", contract_digest: DEVICE_CONTRACT_DIGEST };
      else value = reply(request);
      return new Response(JSON.stringify(value), { headers: { "Content-Type": "application/json" } });
    }) as typeof fetch;
    const connecting = connectDeviceV11({ endpoint: "https://fixture.invalid", credential: "fixture-token",
                                         authorizationContext: context(), fetch: fetcher });
    if (mismatch) await assert.rejects(connecting, hasCode("DEVICE_PROTOCOL_VIOLATION"));
    else assert.ok(await connecting instanceof DeviceV11Client);
    assert.equal(calls.length, 2);
    assert.equal(calls[0].method, "GET");
    assert.equal(calls[0].url, "https://fixture.invalid/v1/device/identity");
    assert.equal(calls[0].body, undefined, "discovery leaked a credential or fake session");
    assert.equal(calls[1].method, "POST");
    assert.equal(calls[1].url, "https://fixture.invalid/v1/device");
    assert.deepEqual(calls[1].body?.authorization.auth_context, context());
    assert.equal(calls[1].body?.device_id, "fixture-device");
  });
}

test("connect captures user/device credential selection before anonymous discovery awaits", async () => {
  let release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  const auth = context();
  let captured: DeviceRequestV11 | undefined;
  const options = { endpoint: "https://fixture.invalid", authorizationContext: auth, credential: "original-fixture-token",
    fetch: (async (_url, init) => {
      if (init?.method === "GET") {
        await gate;
        return new Response(JSON.stringify({ protocol_version: 11, device_id: "fixture-device", runtime_instance_id: "fixture-instance", contract_digest: DEVICE_CONTRACT_DIGEST }),
          { headers: { "Content-Type": "application/json" } });
      }
      captured = JSON.parse(String(init?.body)) as DeviceRequestV11;
      return new Response(JSON.stringify(reply(captured)), { headers: { "Content-Type": "application/json" } });
    }) as typeof fetch };
  const connecting = connectDeviceV11(options);
  options.credential = "replacement-fixture-token";
  auth.authorization_context_id = "different-choice";
  release();
  await connecting;
  assert.equal(captured?.authorization.auth_context.authorization_context_id, "fixture-explicit-choice");
  const deviceAuth = captured?.authorization.device_auth;
  assert.equal(deviceAuth?.scheme, "bearer");
  if (deviceAuth?.scheme === "bearer") assert.ok(deviceAuth.credential === "original-fixture-token", "credential selection changed during discovery");
});

for (const status of [400, 413, 415, 503]) {
  test(`HTTP ${status} is an HTTP-layer rejection, never a Device acceptance/completion`, async () => {
    const dispatch = deviceV11HttpDispatch({ endpoint: "https://fixture.invalid", fetch: (async () =>
      new Response(JSON.stringify({ error: { code: "fixture-error", detail: "fixture" } }), { status,
                                    headers: { "Content-Type": "application/json" } })) as typeof fetch });
    const client = fixture();
    const prepared = await client.client.prepare("exec", params(), { requestId: "request" });
    await assert.rejects(dispatch(prepared.request), (error: unknown) => error instanceof DeviceV11HttpError && error.status === status);
  });
}

test("Device rejection remains a typed complete HTTP200 response, not a guessed transport error", async () => {
  const client = fixture((request, response) => request.operation === "capabilities" ? response : {
    device_id: response.device_id, runtime_instance_id: response.runtime_instance_id, request_id: response.request_id,
    operation: response.operation, request_fingerprint: response.request_fingerprint, state: "rejected",
    error: { code: "PERMISSION_DENIED", detail: "fixture refusal" },
  });
  const prepared = await client.client.prepare("exec", params(), { requestId: "request" });
  const response = await client.client.send(prepared);
  assert.equal(response.state, "rejected");
  assert.equal(response.error?.code, "PERMISSION_DENIED");
});

test("new Runtime facts cannot silently rebind the client's old resource handles", async () => {
  let calls = 0;
  const client = fixture((_request, response) => {
    calls++;
    if (calls === 1) return response;
    const result = structuredClone(response.result) as V11Facts;
    result.runtime_instance_id = "restarted-instance";
    result.admission_clock.runtime_instance_id = "restarted-instance";
    return { ...response, runtime_instance_id: "restarted-instance", result };
  });
  await client.client.capabilities();
  await assert.rejects(client.client.capabilities(), hasCode("RUNTIME_INSTANCE_MISMATCH"));
});
