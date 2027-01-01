import { test } from "node:test";
import assert from "node:assert/strict";
import { EngineError, ERROR_CODES, AnywhereClient, ProtocolError, TransportError, noAuth } from "../dist/index.js";

test("session fork sends the chosen checkpoint and validates its receipt", async () => {
  const request = { session_id: "source", checkpoint_id: "cp-17", request_id: "fork-1" };
  const receipt = { session_id: "target", request_id: "fork-1", main_agent_id: "m", status: "created" };
  let servedRequestId = receipt.request_id;
  const client = new AnywhereClient({
    baseUrl: "http://engine.test",
    auth: noAuth(),
    fetch: async (url, options) => {
      assert.equal(url, "http://engine.test/sessions/fork");
      assert.equal(options?.method, "POST");
      assert.deepEqual(JSON.parse(String(options?.body)), request);
      return Response.json({ ...receipt, request_id: servedRequestId });
    },
  });
  assert.deepEqual(await client.forkSessionFromCheckpoint(request), receipt);
  servedRequestId = "unrelated";
  await assert.rejects(client.forkSessionFromCheckpoint(request), ProtocolError);
});

// @scenario rewind-completion-receipt@4948e4c1fd02f7fa
test("session rewind uses the original request and validates the completion receipt", async () => {
  const request = { session_id: "source", checkpoint_id: "checkpoint:17", request_id: "rewind-1" };
  const receipt = { session_id: "source", request_id: "rewind-1", status: "rewound" };
  const responses = [
    receipt,
    receipt,
    { ...receipt, session_id: "other" },
    { ...receipt, request_id: "other" },
    { ...receipt, status: "accepted" },
    { ...receipt, seq: 18 },
    null,
  ];
  let attempts = 0;
  const client = new AnywhereClient({
    baseUrl: "http://engine.test",
    auth: noAuth(),
    fetch: async (url, init) => {
      assert.equal(url, "http://engine.test/sessions/rewind");
      assert.equal(init?.method, "POST");
      assert.deepEqual(JSON.parse(String(init?.body)), request);
      return Response.json(responses[attempts++]);
    },
  });

  assert.deepEqual(await client.rewindSessionFromCheckpoint(request), receipt);
  assert.deepEqual(await client.rewindSessionFromCheckpoint(request), receipt);
  for (const _ of responses.slice(2)) {
    await assert.rejects(client.rewindSessionFromCheckpoint(request), ProtocolError);
  }
  assert.equal(attempts, responses.length);
});

for (const [method, action, status] of [
  ["archiveSessionNext", "archive", "archived"],
  ["restoreSession", "restore", "restored"],
  ["deleteSession", "delete", "deleted"],
] as const) {
  test(`session ${action} sends the original request and validates its receipt`, async () => {
    const request = { session_id: "session-1", request_id: `${action}-1` };
    const receipt = { ...request, status };
    const responses = [
      Response.json(receipt),
      action === "delete"
        ? Response.json({ error: { code: "SESSION_NOT_FOUND", message: "Session not found" } }, { status: 400 })
        : Response.json(receipt),
      Response.json({ ...receipt, session_id: "other" }),
      Response.json({ ...receipt, request_id: "other" }),
      Response.json({ ...receipt, status: "accepted" }),
      Response.json({ ...receipt, extra: true }),
      Response.json(null),
    ];
    let attempts = 0;
    const client = new AnywhereClient({
      baseUrl: "http://engine.test",
      auth: noAuth(),
      fetch: async (url, init) => {
        assert.equal(url, `http://engine.test/sessions/${action}`);
        assert.equal(init?.method, "POST");
        assert.deepEqual(JSON.parse(String(init?.body)), request);
        return responses[attempts++];
      },
    });
    assert.deepEqual(await client[method](request), receipt);
    if (action === "delete") {
      await assert.rejects(client[method](request), (error: unknown) =>
        error instanceof EngineError && error.code === "SESSION_NOT_FOUND" && error.status === 400);
    } else {
      assert.deepEqual(await client[method](request), receipt);
    }
    for (const _ of responses.slice(2)) {
      await assert.rejects(client[method](request), ProtocolError);
    }
    assert.equal(attempts, responses.length);
  });
}

test("session archive preserves the explicit close mode and original request number", async () => {
  const expected = [
    { session_id: "session-1", request_id: "archive-1" },
    { session_id: "session-1", request_id: "archive-1", close_active: false },
    { session_id: "session-1", request_id: "archive-2", close_active: true },
    { session_id: "session-1", request_id: "archive-2", close_active: true },
  ];
  const sent: unknown[] = [];
  const client = new AnywhereClient({
    baseUrl: "http://engine.test",
    auth: noAuth(),
    fetch: async (url, init) => {
      assert.equal(url, "http://engine.test/sessions/archive");
      const request = JSON.parse(String(init?.body));
      sent.push(request);
      return Response.json({ session_id: request.session_id, request_id: request.request_id, status: "archived" });
    },
  });
  for (const request of expected) {
    await client.archiveSessionNext(request);
  }
  await assert.rejects(client.archiveSessionNext({
    ...expected[0],
    close_active: "true" as unknown as boolean,
  }), TypeError);
  assert.deepEqual(sent, expected);
});

test("session archive exposes the engine's structured blockers", async () => {
  const request = { session_id: "session-1", request_id: "archive-1" };
  const details = { activity: "running", pending_block_count: 2, queued_input_count: 0 };
  const message = "The session still has work";
  const client = new AnywhereClient({
    baseUrl: "http://engine.test", auth: noAuth(),
    fetch: async () => Response.json({ error: { code: "ARCHIVE_BLOCKED", message, details } }, { status: 400 }),
  });
  await assert.rejects(client.archiveSessionNext(request), (error: unknown) => {
    assert.ok(error instanceof EngineError);
    assert.equal(error.code, "ARCHIVE_BLOCKED");
    assert.equal(error.detail, message);
    assert.equal(error.status, 400);
    assert.equal(error.retryable, false);
    assert.deepEqual(error.archiveDetails, details);
    return true;
  });
});

test("session archive rejects invalid structured blockers", async () => {
  const request = { session_id: "session-1", request_id: "archive-1" };
  const valid = { activity: "idle", pending_block_count: 0, queued_input_count: 1 };
  for (const details of [undefined, null, [], { activity: "idle", pending_block_count: 0 },
    { ...valid, activity: "archived" }, { ...valid, pending_block_count: -1 }, { ...valid, pending_block_count: "0" },
    { ...valid, queued_input_count: 1.5 }, { ...valid, queued_input_count: 2 ** 53 }, { ...valid, extra: true }]) {
    const client = new AnywhereClient({
      baseUrl: "http://engine.test", auth: noAuth(),
      fetch: async () => Response.json({
        error: { code: "ARCHIVE_BLOCKED", message: "The session still has work", details },
      }, { status: 400 }),
    });
    await assert.rejects(client.archiveSessionNext(request), ProtocolError);
  }
});

// @scenario context-response-budget@d501143a7f771982
// @scenario sdk-client@b267230c703a849d
test("context response budget rejection keeps its HTTP status and state error", async () => {
  const detail = "Current context exceeds the read limit";
  const client = new AnywhereClient({
    baseUrl: "http://context.test",
    auth: noAuth(),
    fetch: async (url, request) => {
      assert.equal(url, "http://context.test/v1/sessions/context");
      assert.equal(request?.method, "POST");
      return Response.json({ error: "CONTEXT_TOO_LARGE", detail }, { status: 400 });
    },
  });
  assert.ok(ERROR_CODES.includes("CONTEXT_TOO_LARGE"));
  await assert.rejects(client.context("fixture", "m"), (error: unknown) =>
    error instanceof EngineError && error.code === "CONTEXT_TOO_LARGE" && error.status === 400 &&
    error.detail === detail && error.category === "state" && error.recovery === "none" && !error.retryable);
});

test("context transport failure rejects instead of fabricating a current view", async () => {
  const disconnected = new AnywhereClient({
    baseUrl: "http://context.test",
    auth: noAuth(),
    fetch: async () => { throw new TypeError("offline fixture"); },
  });
  await assert.rejects(disconnected.context("fixture", "m"), TransportError);
});

test("session rewind propagates a request conflict without treating it as a receipt", async () => {
  const request = { session_id: "session", checkpoint_id: "another-checkpoint", request_id: "request" };
  const message = "The rewind request identifier already has different content";
  const client = new AnywhereClient({
    baseUrl: "http://engine.test",
    auth: noAuth(),
    fetch: async () => Response.json({ error: { code: "REQUEST_CONFLICT", message } }, { status: 409 }),
  });
  await assert.rejects(client.rewindSessionFromCheckpoint(request), (error: unknown) =>
    error instanceof EngineError && error.code === "REQUEST_CONFLICT" &&
    error.status === 409 && error.detail === message && !error.retryable);
});

test("next-generation creation preserves the request and structured rejection", async () => {
  const request = { request_id: "create-1", main_agent_id: "m" };
  const details = { path: "/background_messages/0/tool_calls", reason: "unclosed_tool_calls",
    missing_tool_call_ids: ["call-1"] };
  const client = new AnywhereClient({
    baseUrl: "http://engine.test", auth: noAuth(),
    fetch: async (url, init) => {
      assert.equal(url, "http://engine.test/sessions/create");
      assert.equal(init?.method, "POST");
      assert.deepEqual(JSON.parse(String(init?.body)), request);
      return Response.json({ error: { code: "INVALID_BACKGROUND", message: "Invalid background", details } }, { status: 400 });
    },
  });
  await assert.rejects(client.createSessionNext(request), (error: unknown) =>
    error instanceof EngineError && error.code === "INVALID_BACKGROUND" && error.status === 400 &&
    !error.retryable && assert.deepEqual(error.backgroundDetails, details) === undefined);
});

test("session input submission makes one attempt and retains an unknown resend outcome", async () => {
  let attempts = 0;
  const request = { session_id: "session-1", request_id: "input-1",
    input: { kind: "message" as const, text: "hello" }, config: { permission: { preset: "readonly" } } };
  const client = new AnywhereClient({
    baseUrl: "http://engine.test", auth: noAuth(), timeoutMs: 100,
    fetch: async (url, init) => {
      attempts++;
      assert.equal(url, "http://engine.test/sessions/inputs/submit");
      assert.equal(init?.method, "POST");
      assert.deepEqual(JSON.parse(String(init?.body)), request);
      throw new DOMException("fixture timeout", "TimeoutError");
    },
  });
  await assert.rejects(client.submitSessionInput(request), (error: unknown) =>
    error instanceof TransportError && error.resendSafety === "unknown" && !error.retryable &&
    error.cause instanceof DOMException && error.cause.name === "TimeoutError");
  assert.equal(attempts, 1);
});

test("session input submission uses the request ID in the committed receipt", async () => {
  for (const receipt of [
    { request_id: "generated", status: "accepted" },
    { request_id: "other", status: "accepted" },
    { request_id: "input-1", status: "delivered" },
  ]) {
    const client = new AnywhereClient({ baseUrl: "http://engine.test", auth: noAuth(),
      fetch: async () => Response.json(receipt) });
    const input = { kind: "message" as const, text: "hello" };
    const request = { session_id: "session-1", input, config: { permission: { preset: "readonly" } } };
    if (receipt.request_id === "generated") {
      assert.deepEqual(await client.submitSessionInput(request), receipt);
    } else {
      await assert.rejects(client.submitSessionInput({ ...request, request_id: "input-1" }), ProtocolError);
    }
  }
});

test("session stop preserves the original Run identity on every attempt", async () => {
  const request = { session_id: "session-1", run_id: "run-1" };
  const accepted = { run_id: request.run_id, status: "accepted" };
  const notActive = { ...accepted, status: "not_active" };
  const receipts = [
    accepted,
    notActive,
    { ...accepted, run_id: "run-2" },
    { ...accepted, status: "idle" },
    { ...accepted, agent_id: "m" },
  ];
  let attempts = 0;
  const client = new AnywhereClient({
    baseUrl: "http://engine.test",
    auth: noAuth(),
    fetch: async (url, init) => {
      assert.equal(url, "http://engine.test/sessions/stop");
      assert.equal(init?.method, "POST");
      assert.deepEqual(JSON.parse(String(init?.body)), request);
      return Response.json(receipts[attempts++]);
    },
  });

  assert.deepEqual(await client.stopSessionRun(request), accepted);
  assert.deepEqual(await client.stopSessionRun(request), notActive);
  for (const _ of receipts.slice(2)) {
    await assert.rejects(client.stopSessionRun(request), ProtocolError);
  }
  assert.equal(attempts, receipts.length);
});

test("session block answers preserve the exact receipt and a closed block stays an error", async () => {
  const request = {
    session_id: "session-1",
    block_id: "block-1",
    response: { kind: "tool_result" as const, outcome: "resolved" as const, content: "answer" },
  };
  const receipt = { block_id: request.block_id, status: "recorded" };
  const replies = [
    Response.json(receipt),
    Response.json({ error: { code: "BLOCK_NOT_FOUND", message: "Open block not found" } }, { status: 400 }),
    Response.json({ ...receipt, block_id: "other-block" }),
    Response.json({ ...receipt, agent_id: "m" }),
  ];
  let attempts = 0;
  const client = new AnywhereClient({
    baseUrl: "http://engine.test",
    auth: noAuth(),
    fetch: async (url, options) => {
      assert.equal(url, "http://engine.test/sessions/blocks/respond");
      assert.equal(options?.method, "POST");
      assert.deepEqual(JSON.parse(String(options?.body)), request);
      return replies[attempts++]!;
    },
  });
  assert.deepEqual(await client.respondToSessionBlock(request), receipt);
  await assert.rejects(client.respondToSessionBlock(request), (error: unknown) =>
    error instanceof EngineError && error.code === "BLOCK_NOT_FOUND" && error.status === 400 && !error.retryable);
  await assert.rejects(client.respondToSessionBlock(request), ProtocolError);
  await assert.rejects(client.respondToSessionBlock(request), ProtocolError);
  assert.equal(attempts, replies.length);
});

test("session input withdrawal requires the committed receipt for the original ID", async () => {
  const request = { session_id: "session-1", input_request_id: "请求-一 ", expected_arrival: 42 };
  const withdrawn = { input_request_id: request.input_request_id, status: "withdrawn" };
  const cases = [
    { body: withdrawn, status: 200, outcome: "confirmed" },
    { body: { ...withdrawn, input_request_id: "请求-一" }, status: 200, outcome: "invalid" },
    { body: { ...withdrawn, status: "accepted" }, status: 200, outcome: "invalid" },
    { body: { ...withdrawn, agent_id: "m" }, status: 200, outcome: "invalid" },
    { body: { error: { code: "INPUT_NOT_FOUND", message: "Input not found" } }, status: 400, outcome: "absent" },
    { body: null, status: 200, outcome: "lost" },
  ];
  for (const item of cases) {
    let attempts = 0;
    const client = new AnywhereClient({ baseUrl: "http://engine.test", auth: noAuth(),
      fetch: async (url, init) => {
        attempts++;
        assert.equal(url, "http://engine.test/sessions/inputs/withdraw");
        assert.equal(init?.method, "POST");
        assert.deepEqual(JSON.parse(String(init?.body)), request);
        if (item.outcome === "lost") throw new DOMException("fixture timeout", "TimeoutError");
        return Response.json(item.body, { status: item.status });
      } });
    if (item.outcome === "confirmed") {
      assert.deepEqual(await client.withdrawSessionInput(request), withdrawn);
    } else if (item.outcome === "absent") {
      await assert.rejects(client.withdrawSessionInput(request), (error: unknown) =>
        error instanceof EngineError && error.code === "INPUT_NOT_FOUND" && error.status === 400 && !error.retryable);
    } else if (item.outcome === "lost") {
      await assert.rejects(client.withdrawSessionInput(request), (error: unknown) =>
        error instanceof TransportError && error.resendSafety === "unknown" && !error.retryable);
    } else {
      await assert.rejects(client.withdrawSessionInput(request), ProtocolError);
    }
    assert.equal(attempts, 1);
  }
});

test("an unreachable engine preserves TransportError without promising safe resend", async () => {
  const dead = new AnywhereClient({
    baseUrl: "http://engine.test",
    auth: noAuth(),
    fetch: async () => { throw new TypeError("offline fixture"); },
  });
  await assert.rejects(
    () => dead.health(),
    (error: unknown) => error instanceof TransportError && !error.retryable && error.resendSafety === "unknown",
  );
});

// @proves SV-01
// @scenario sdk-client@b267230c703a849d
/* The engine's Device operation entries (/v1/devices/*) forward the Device
 * producer's own code, which the machine contract declares as an open pattern
 * (result-certainty.schema.json, device_mutation_failure.error). The catalogue
 * (ERROR_CODES) stays closed; the SDK must carry such a code through unchanged
 * instead of asserting it is a catalogue code, and must not file it under a
 * category the code does not have. These run through the real client HTTP
 * path: the injected fetch answers the wire shape the engine sends
 * (product_device/mod.rs `status` / `into_response`). */
const OPEN_DEVICE_CODES = [
  { code: "PERMISSION_DENIED", status: 403, category: "auth", recovery: "none",
    evidence: { dispatch_stage: "not_sent", result_certainty: "not_executed" } },
  { code: "DEVICE_PROTOCOL_VIOLATION", status: 502, category: "device", recovery: "check_device",
    evidence: { dispatch_stage: "sent", result_certainty: "unknown" } },
] as const;

const deviceWorkspace = () => ({ id: "ws", path: "/tmp", device: { id: "d", type: "local" as const, root: "/tmp" } });

/* One client whose fetch answers `body` with `status` for the Device mutation route `path`. */
function deviceRouteClient(path: string, body: unknown, status: number, seen: { url: string; init?: RequestInit }[]) {
  return new AnywhereClient({ baseUrl: "http://engine.test", auth: noAuth(), authorizationContextId: "choice",
    fetch: (async (url, init) => {
      seen.push({ url: String(url), init });
      assert.equal(String(url), `http://engine.test${path}`);
      return Response.json(body, { status });
    }) as typeof fetch });
}

for (const { code, status, category, recovery, evidence } of OPEN_DEVICE_CODES) {
  test(`a Device producer code reaches the product unchanged and keeps its own category: ${code}`, async () => {
    // Negative control on the fixture itself: none of these is a catalogue code,
    // so a passing run cannot be explained by the catalogue having been widened.
    assert.equal(ERROR_CODES.includes(code as (typeof ERROR_CODES)[number]), false);
    const detail = `engine detail for ${code}`;
    const body = { error: code, detail, ...evidence };
    const seen: { url: string; init?: RequestInit }[] = [];
    const client = deviceRouteClient("/v1/devices/files/mkdir", body, status, seen);
    await assert.rejects(client.filesMkdir(deviceWorkspace(), "dir"), (error: unknown) => {
      assert.ok(error instanceof EngineError);
      assert.equal(error.code, code, "the code is the string the engine sent");
      assert.equal(error.detail, detail);
      assert.equal(error.status, status);
      assert.equal(error.dispatch_stage, evidence.dispatch_stage);
      assert.equal(error.result_certainty, evidence.result_certainty);
      assert.equal(error.retryable, false, "an open code never declares safe resend");
      assert.equal(error.category, category);
      assert.equal(error.recovery, recovery);
      return true;
    });
    assert.equal(seen.length, 1, "a Device mutation is sent exactly once");

    // The same code on a read entry (flat envelope, no execution evidence).
    const read = deviceRouteClient("/v1/devices/files/list", { error: code, detail }, status, []);
    await assert.rejects(read.filesList(deviceWorkspace(), ["."]), (error: unknown) =>
      error instanceof EngineError && error.code === code && error.status === status &&
      error.category === category && error.recovery === recovery);
  });
}

// RESOURCE_EXHAUSTED is a catalogue code (05-sdk/errors.md, 503): the engine itself answers it
// when its upload slots are full, so it may not stay an open Device code. Moving it into the
// catalogue must not change what the product reads off it: still `transient`, still `retry`.
// Pinned through the real client path so the wire shape, not a helper, is what is asserted.
test("RESOURCE_EXHAUSTED is a catalogue code and keeps its transient recovery", async () => {
  assert.equal(ERROR_CODES.includes("RESOURCE_EXHAUSTED"), true);
  const seen: { url: string; init?: RequestInit }[] = [];
  const client = deviceRouteClient("/v1/devices/files/write",
    { error: "RESOURCE_EXHAUSTED", detail: "Device upload capacity is temporarily busy",
      dispatch_stage: "not_sent", result_certainty: "not_executed" }, 503, seen);
  await assert.rejects(client.filesWrite(deviceWorkspace(), "a.txt", new Uint8Array([1]), { requestId: "req-1" }), (error: unknown) => {
    assert.ok(error instanceof EngineError);
    assert.equal(error.code, "RESOURCE_EXHAUSTED");
    assert.equal(error.status, 503);
    assert.equal(error.dispatch_stage, "not_sent");
    assert.equal(error.result_certainty, "not_executed");
    assert.equal(error.retryable, false, "the catalogue declares no safe resend");
    assert.equal(error.category, "transient");
    assert.equal(error.recovery, "retry");
    return true;
  });
  assert.equal(seen.length, 1);
});

test("a Device producer code the SDK has never seen is not filed under a wrong category", async () => {
  const seen: { url: string; init?: RequestInit }[] = [];
  const client = deviceRouteClient("/v1/devices/exec",
    { error: "FIXTURE_PRODUCER_CODE", detail: "producer detail", dispatch_stage: "sent", result_certainty: "unknown" },
    400, seen);
  await assert.rejects(client.exec(deviceWorkspace(), { command: "fixture" }), (error: unknown) =>
    error instanceof EngineError && error.code === "FIXTURE_PRODUCER_CODE" && error.status === 400 &&
    error.category === "unknown" && error.recovery === "unknown" && !error.retryable);
  assert.equal(seen.length, 1);
});

test("the nested envelope still refuses a code outside the catalogue", async () => {
  // /sessions/* use {"error":{"code","message"}}; that envelope is closed and
  // an unknown code there is a protocol violation, not an open producer code.
  const client = new AnywhereClient({ baseUrl: "http://engine.test", auth: noAuth(),
    fetch: async () => Response.json({ error: { code: "PERMISSION_DENIED", message: "not a session code" } }, { status: 403 }) });
  await assert.rejects(client.archiveSessionNext({ session_id: "session-1", request_id: "archive-open" }), ProtocolError);
});

test("catalogue codes keep the category and recovery they had before the code type opened", () => {
  const expectations: Array<[string, string, string]> = [
    ["UNAUTHORIZED", "auth", "none"], ["FORBIDDEN", "auth", "none"],
    ["INVALID_ARGUMENT", "input", "fix_input"], ["PAYLOAD_TOO_LARGE", "input", "fix_input"],
    ["DEVICE_UNAVAILABLE", "device", "check_device"], ["DEVICE_TLS_VERIFICATION_FAILED", "device", "check_device"],
    ["RESULT_UNKNOWN", "state", "check_device"], ["PATH_EXISTS", "device", "none"],
    ["ENGINE_UNAVAILABLE", "state", "none"], ["SESSION_NOT_FOUND", "state", "none"],
    ["CONTEXT_TOO_LARGE", "state", "none"], ["NOT_FOUND", "state", "none"],
  ];
  for (const [code, category, recovery] of expectations) {
    assert.ok(ERROR_CODES.includes(code as (typeof ERROR_CODES)[number]), code);
    const error = new EngineError(code, "fixture", 400);
    assert.equal(error.category, category, code);
    assert.equal(error.recovery, recovery, code);
  }
});
