import { test } from "node:test";
import assert from "node:assert/strict";
import { startEngine } from "../dist/index.js";
import { AnywhereClient, deviceFileUri, EngineError, registerProduct, jwtAuth, probeProductIdentity } from "@anywhere-x/engine-sdk";
import { createServer } from "node:http";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
/** The engine binary the runner built and handed to this test. */
const testEngineExecutable = () => {
  const path = process.env.ANYWHERE_TEST_ENGINE_BIN;
  if (!path) throw new Error("Set ANYWHERE_TEST_ENGINE_BIN to the built anywhere-engine executable for this test");
  return require("node:path").resolve(path);
};
/**
 * The Device executor the runner built beside that engine (RT-02). The Engine no longer looks for it
 * beside itself; a host that wants a local device names the executable in the deployment config, and
 * this test is that host.
 */
const testDeviceExecutable = () => {
  const path = process.env.ANYWHERE_TEST_DEVICE_BIN;
  if (!path) throw new Error("Set ANYWHERE_TEST_DEVICE_BIN to the built anywhere-device executable for this test");
  return require("node:path").resolve(path);
};

// The real engine under test arrives through ANYWHERE_TEST_ENGINE_BIN (a test-fixture variable
// the runner sets; product code never reads it), passed as StartEngineOptions.executablePath on
// every start (RT-03).
// @scenario archive-close-active@331eb0ca38137d13
// @proves AR-15 AR-01 AR-03 AR-08 AR-13 SK-07 SK-09 RT-08

test("real Runtime SDK closes busy parent and child atomically, preserving HTTP blockers and quiet queued tasks", async t => {
  let markBusy!: () => void;
  const busy = new Promise<void>(resolve => { markBusy = resolve; });
  let parentCalls = 0;
  let childCalls = 0;
  const model = createServer(async (request, response) => {
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(Buffer.from(chunk));
    const body = JSON.parse(Buffer.concat(chunks).toString());
    if (body.model === "archive-parent") parentCalls++;
    if (body.model === "archive-child") childCalls++;
    if (body.model === "archive-parent" && parentCalls === 1) {
      const dispatch = body.tools.find((tool: { function: { name: string } }) => tool.function.name === "DispatchSubagent");
      assert.ok(dispatch, "the real parent receives its dispatch tool");
      response.writeHead(200, { "Content-Type": "text/event-stream" });
      response.write(`data: ${JSON.stringify({ choices: [{ index: 0, delta: { role: "assistant", tool_calls: [{
        index: 0, id: "dispatch-runtime", type: "function", function: { name: dispatch.function.name,
          arguments: JSON.stringify({ template: "worker", task_title: "accepted child task", task: "work" }) },
      }] }, finish_reason: null }] })}\n\n`);
      response.write(`data: ${JSON.stringify({ choices: [{ index: 0, delta: {}, finish_reason: "tool_calls" }] })}\n\n`);
      response.end("data: [DONE]\n\n");
    }
    // All later calls intentionally remain in flight until archive revokes their rights.
    if (parentCalls >= 2 && childCalls >= 1) markBusy();
  });
  // Before the port is opened: the fixture below can throw before the `try`
  // (no executable, a failed launch), and the server's handle would then keep
  // this process alive after the test had already failed.
  const roots: string[] = [];
  t.after(() => {
    model.closeAllConnections();
    model.close();
    for (const root of roots) rmSync(root, { recursive: true, force: true });
  });
  model.listen(0, "127.0.0.1");
  await once(model, "listening");
  const address = model.address();
  assert.ok(address && typeof address !== "string");
  const modelUrl = `http://127.0.0.1:${address.port}`;
  const deviceRoot = mkdtempSync(join(tmpdir(), "archive-runtime-device-"));
  roots.push(deviceRoot);
  const engine = await startEngine({ executablePath: testEngineExecutable(), config: {
    server: { deployment_mode: "single", local_devices: "allow", local_runtime: {
      device_executable: testDeviceExecutable(),
      profile_dir: join(deviceRoot, "runtime-profile"), scope: {
        operations: ["capabilities", "file.stat", "file.list"],
        read_roots: [deviceRoot], write_roots: [], deny_roots: [], allow_unsandboxed: false,
      },
    } }, auth: { allow_product_registration: true },
    components: { store: { type: "sqlite", config: { path: "engine.db" } }, message_bus: { type: "in_process", config: {} } },
  } });
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const registration = await registerProduct({ baseUrl: engine.baseUrl, name: "archive-busy-runtime" });
    const { identity } = await probeProductIdentity({ baseUrl: engine.baseUrl,
      productId: registration.product_id, privateKeyPem: registration.private_key_pem });
    const client = new AnywhereClient({ baseUrl: engine.baseUrl,
      auth: jwtAuth(registration.private_key_pem, registration.product_id, {
        productAuthVersion: identity.product_auth_version, productKeyVersion: identity.product_key_version,
      }) });
    const session = await client.createSessionNext({ request_id: "fixture-create" });
    await client.submitSessionInput({
      session_id: session.session_id,
      input: { kind: "message", text: "dispatch work" },
      config: {
        agent: { name: "assistant", model_policy: { model_id: "parent" }, tools: ["DispatchSubagent"] },
        models: [
          { id: "parent", name: "archive-parent", provider: "openai-chat", base_url: modelUrl, max_retries: 0 },
          { id: "child", name: "archive-child", provider: "openai-chat", base_url: modelUrl, max_retries: 0 },
        ],
        permission: { preset: "full_access" },
        devices: { list: [{ id: "local", type: "local", root: deviceRoot }] },
        workspaces: { active: "ws", list: [{ id: "ws", root_uri: deviceFileUri("local", deviceRoot) }] },
        subagents: [{ name: "worker", description: "runtime archive fixture", model_policy: { model_id: "child" } }],
      },
    });
    try {
      await Promise.race([busy, new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error("real parent/child did not reach in-flight model calls")), 20_000);
      })]);
    } catch (error) {
      const { snapshot } = await client.readSessionTimeline(session.session_id);
      const states = [...snapshot.agents, ...snapshot.subagents].map(agent => ({
        agent_id: agent.agent_id, status: agent.status, last_outcome: agent.last_outcome,
      }));
      const journal = await client.journal(session.session_id, "m");
      throw new Error(`in-flight fixture failed: parentCalls=${parentCalls}, childCalls=${childCalls}, states=${JSON.stringify(states)}, rows=${JSON.stringify(journal.items.map(row => ({ type: row.type, stop_reason: row.payload.stop_reason })))}`, { cause: error });
    }
    clearTimeout(timer);
    const { snapshot: { subagents } } = await client.readSessionTimeline(session.session_id);
    assert.equal(subagents.length, 1);
    const child = subagents[0].agent_id;
    const queued = {
      session_id: session.session_id,
      request_id: "queued-runtime",
      input: { kind: "message" as const, text: "queued task must remain quiet" },
    };
    const accepted = { status: "accepted", request_id: queued.request_id };
    assert.deepEqual(await client.submitSessionInput(queued), accepted);
    const opening = await client.readSessionTimeline(session.session_id);
    assert.deepEqual(opening.snapshot.queued_inputs.map(item => [item.request_id, item.content]), [
      [queued.request_id, queued.input.text],
    ]);
    assert.deepEqual(await client.submitSessionInput({
      ...queued, input: { kind: "message", text: "same number with different text" },
    }), accepted);
    assert.deepEqual((await client.readSessionTimeline(session.session_id)).snapshot.queued_inputs,
      opening.snapshot.queued_inputs);
    await assert.rejects(client.archiveSessionNext({
      session_id: session.session_id, request_id: "check-archive-runtime",
    }), (error: unknown) => {
      assert.ok(error instanceof EngineError);
      assert.equal(error.code, "ARCHIVE_BLOCKED");
      assert.deepEqual(error.archiveDetails, {
        activity: "running", pending_block_count: 0, queued_input_count: 1,
      });
      return true;
    });
    const archive = { session_id: session.session_id, request_id: "archive-runtime" };
    const archived = { ...archive, status: "archived" };
    assert.deepEqual(await client.archiveSessionNext({ ...archive, close_active: true }), archived);
    assert.deepEqual(await client.archiveSessionNext({ ...archive, close_active: true }), archived);
    const restore = { session_id: session.session_id, request_id: "restore-runtime" };
    const restored = { ...restore, status: "restored" };
    assert.deepEqual(await client.restoreSession(restore), restored);
    assert.deepEqual(await client.restoreSession(restore), restored);
    const { snapshot: main } = await client.readSessionTimeline(session.session_id);
    assert.equal(main.main_agent_id, "m");
    assert.deepEqual(main.subagents.map(agent => agent.agent_id), [child]);
    const { snapshot: childSnapshot } = await client.readSessionTimeline(session.session_id, { agent_id: child });
    for (const [id, snapshot] of [["m", main], [child, childSnapshot]] as const) {
      const [agent] = snapshot.agents;
      assert.equal(snapshot.agents.length, 1);
      assert.equal(agent.agent_id, id);
      assert.equal(agent.status, "idle");
      assert.equal(agent.last_outcome, "interrupted");
    }
    for (const agent of ["m", child]) {
      const journal = await client.journal(session.session_id, agent);
      assert.equal(journal.items.filter(row => row.type === "run.started").length, 1);
      assert.equal(journal.items.filter(row => row.type === "run.ended").length, 1);
    }
    assert.equal(parentCalls, 2);
    assert.equal(childCalls, 1);
  } finally {
    clearTimeout(timer);
    assert.equal((await engine.stop()).how, "terminated");
  }
});

// @proves AR-04 SK-07 RT-08
for (const allow of [false, true]) {
  test(`launcher forwards archive retention and allow_archive_delete=${allow}`, async () => {
    const dataDir = mkdtempSync(join(tmpdir(), "archive-retention-runtime-"));
    // The start is inside the `try`: without the executable it throws before
    // the engine exists, and the data directory must still go.
    let engine: Awaited<ReturnType<typeof startEngine>> | undefined;
    try {
      engine = await startEngine({ executablePath: testEngineExecutable(), dataDir, config: {
        server: { deployment_mode: "single", archive_retention_s: 321.5, allow_archive_delete: allow },
        auth: { allow_product_registration: true },
        components: { store: { type: "sqlite", config: { path: "engine.db" } }, message_bus: { type: "in_process", config: {} } },
      } });
      const registration = await registerProduct({ baseUrl: engine.baseUrl, name: "archive-runtime" });
      const { identity } = await probeProductIdentity({ baseUrl: engine.baseUrl,
        productId: registration.product_id, privateKeyPem: registration.private_key_pem });
      const client = new AnywhereClient({ baseUrl: engine.baseUrl,
        auth: jwtAuth(registration.private_key_pem, registration.product_id, {
          productAuthVersion: identity.product_auth_version, productKeyVersion: identity.product_key_version,
        }) });
      const session = await client.createSessionNext({ request_id: "fixture-create" });
      const before = Date.now() / 1000;
      const archive = { session_id: session.session_id, request_id: "fixture-archive" };
      const deletion = { session_id: session.session_id, request_id: "fixture-delete" };
      const archived = { ...archive, status: "archived" };
      const retention = () => {
        const db = new DatabaseSync(join(dataDir, "engine.db"), { readOnly: true });
        try {
          return db.prepare("SELECT retention_until FROM archive_block WHERE session_id = ? AND agent_id = 'm'")
            .get(session.session_id)?.retention_until;
        } finally {
          db.close();
        }
      };
      assert.deepEqual(await client.archiveSessionNext(archive), archived);
      const deadline = retention();
      assert.ok(typeof deadline === "number" && deadline >= before + 320.5);
      assert.ok(deadline <= Date.now() / 1000 + 322.5);
      assert.deepEqual(await client.archiveSessionNext(archive), archived);
      assert.equal(retention(), deadline);
      if (allow) {
        assert.deepEqual(await client.deleteSession(deletion), { ...deletion, status: "deleted" });
        assert.equal(retention(), null);
        await assert.rejects(client.deleteSession(deletion), (error: unknown) =>
          error instanceof EngineError && error.code === "SESSION_NOT_FOUND");
      } else {
        await assert.rejects(client.deleteSession(deletion), (error: unknown) => {
          assert.ok(error instanceof EngineError);
          assert.equal(error.code, "ARCHIVE_DELETE_DISABLED");
          return true;
        });
        assert.equal((await client.restoreSession({
          session_id: session.session_id, request_id: "restore-delete-disabled",
        })).status, "restored");
      }
    } finally {
      if (engine) assert.equal((await engine.stop()).how, "terminated");
      rmSync(dataDir, { recursive: true, force: true });
    }
  });
}
