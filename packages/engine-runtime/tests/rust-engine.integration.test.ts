/* @scenario session-create-dedup@1b59362b60a776dc */
/* @proves RT-05 RT-06 RT-07 SK-01 SK-03 SK-09 SK-13 DI-03 SV-01 */
/* The real engine under test reaches this file only through ANYWHERE_TEST_ENGINE_BIN, which the
 * suite driver (scripts/test-engine.mjs) sets to the executable Cargo just built. It is a
 * test-fixture variable: the product never reads it, and no environment variable names an engine
 * executable (RT-03). Every engine start below passes the path as StartEngineOptions.executablePath. */
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { once } from "node:events";
import { access, chmod, copyFile, mkdir, mkdtemp, readFile, readdir, realpath, rm, stat } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import test, { type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { pathToFileURL } from "node:url";

import {
  bearerAuth, createProductIdentityProbe, EngineError, fetchProductIdentity, generateKeyPair,
  jwtAuth, AnywhereClient, noAuth, probeProductIdentity,
  type SubmitSessionInputRequest,
} from "@anywhere-x/engine-sdk";
import { startEngine, type EngineProcess, type StartEngineOptions } from "@anywhere-x/engine-runtime";
import { startMockModel } from "../../mock-model/src/server.mjs";
import { digestTree, extractRuntime, packRuntime } from "./package-install-fixture.ts";

const agentId = "m";
const productId = "engine-runtime-integration";
const modelName = "engine-runtime-fixture-model";
const scenario = "one-run-basic";
const prompt = "Hello from the SDK runtime integration test.";
const persona = "Use concise language in this fixture.";
const answer = "Hello, how can I help you?";
const httpTimeoutMs = 20_000;

async function eventually<T>(description: string, signal: AbortSignal, read: () => Promise<T | undefined>): Promise<T> {
  const deadline = performance.now() + 30_000;
  while (performance.now() < deadline) {
    signal.throwIfAborted();
    const value = await read();
    if (value !== undefined) return value;
    await delay(Math.min(50, Math.max(0, deadline - performance.now())), undefined, { signal });
  }
  assert.fail(`Timed out waiting for ${description}`);
}

function loopbackPort(baseUrl: string, pathname: string): number {
  const url = new URL(baseUrl);
  assert.equal(url.protocol, "http:");
  assert.equal(url.hostname, "127.0.0.1");
  assert.ok(Number(url.port) > 0, "expected a bound loopback port");
  assert.equal(url.pathname, pathname);
  return Number(url.port);
}

async function waitForReady(baseUrl: string, signal: AbortSignal) {
  loopbackPort(baseUrl, "/");
  await eventually("HTTP /readyz to report ready", signal, async () => {
    const response = await fetch(`${baseUrl}/readyz`, {
      redirect: "error",
      signal: AbortSignal.any([signal, AbortSignal.timeout(5_000)]),
    });
    const body = await response.json();
    if (response.status === 503) {
      assert.equal(body.ok, false);
      return undefined;
    }
    assert.equal(response.status, 200);
    assert.equal(body.ok, true);
    return true;
  });
}

function assertEngineError(status: number, code: string) {
  return (error: unknown) => {
    assert.ok(error instanceof EngineError);
    assert.equal(error.status, status);
    assert.equal(error.code, code);
    return true;
  };
}

interface ModelRequest {
  method: string | undefined;
  path: string | undefined;
  scenario: string | string[] | undefined;
  hasAuthorization: boolean;
  chunks: Buffer[];
  status?: number;
}

function observeModelHttp(baseUrl: string) {
  const port = loopbackPort(baseUrl, "/v1");
  const requests: ModelRequest[] = [];
  const starts = channel("http.server.request.start");
  const observe = (event: unknown) => {
    const { request, response } = event as { request: IncomingMessage; response: ServerResponse };
    if (request.socket.localPort !== port) return;
    const call: ModelRequest = {
      method: request.method,
      path: request.url,
      scenario: request.headers["x-mock-scenario"],
      hasAuthorization: request.headers.authorization !== undefined,
      chunks: [],
    };
    requests.push(call);
    // Observe the bytes the real Mock reads and the response it finishes writing.
    request.on("data", (chunk: Buffer) => call.chunks.push(chunk));
    response.once("finish", () => { call.status = response.statusCode; });
  };
  starts.subscribe(observe);
  return { requests, close: () => starts.unsubscribe(observe) };
}

function assertOneModelRequest(requests: ModelRequest[]) {
  assert.equal(requests.length, 1, "submission, read-only recovery and restart must result in one model HTTP request");
  const [{ method, path, scenario: sentScenario, hasAuthorization, status, chunks }] = requests;
  assert.deepEqual({ method, path, sentScenario, hasAuthorization, status }, {
    method: "POST", path: "/v1/responses", sentScenario: scenario, hasAuthorization: false, status: 200,
  });
  const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as {
    model: string;
    stream: boolean;
    input: Array<{ role?: string; content?: unknown }>;
    tools: Array<{ name: string }>;
  };
  assert.equal(body.model, modelName);
  assert.equal(body.stream, true);
  assert.deepEqual(body.input.map(item => item.role), ["system", "system", "system", "user", "user", "user", "user"]);
  const [engine, configuredPersona, identity, user, modelNotice, permissionNotice, workspaceNotice] = body.input.map(item => item.content);
  assert.ok(typeof user === "string" && user.includes(prompt), "Responses input contains the SDK message");
  for (const [notice, kind] of [
    [modelNotice, "model_init"], [permissionNotice, "permission_init"], [workspaceNotice, "workspace_init"],
  ]) {
    assert.ok(typeof notice === "string" && notice.startsWith(`<system-reminder kind="${kind}"`),
      `Responses input contains the ${kind} baseline after the user message`);
  }
  assert.ok(typeof engine === "string" && engine.startsWith("# Working instructions\n"));
  assert.ok(engine.includes("## Message boundaries") && engine.includes("<system-reminder>"));
  assert.ok(engine.includes("# Main agent") && engine.includes("DispatchSubagent"));
  assert.equal(configuredPersona, `<\\user-defined-system-prompt>\n${persona}\n<\\/user-defined-system-prompt>`);
  // CF-22: the identity chapter closes the system slot for the addressed agent.
  assert.ok(typeof identity === "string" && identity.startsWith("# Current identity\n"), "identity chapter closes the system slot");
  assert.ok(body.tools.some(tool => tool.name === "ListSubagents"));
  return { contents: [engine, configuredPersona, identity], tools: body.tools };
}

test("the Node SDK completes one Rust engine run and reads it back after restarting the same profile", { timeout: 180_000 }, async t => {
  const executablePath = process.env.ANYWHERE_TEST_ENGINE_BIN;
  assert.ok(executablePath, "Set ANYWHERE_TEST_ENGINE_BIN to the built anywhere-engine executable for this test");
  const dataDir = await mkdtemp(join(tmpdir(), "engine-runtime-rust-integration-"));
  t.after(() => rm(dataDir, { recursive: true, force: true }));
  const mock = await startMockModel();
  t.after(async () => { await mock.close(); });
  const observed = observeModelHttp(mock.baseUrl);
  t.after(() => { observed.close(); });

  const transportKey = generateKeyPair();
  const engineOptions: StartEngineOptions = {
    executablePath, dataDir, host: "127.0.0.1", port: 0,
    config: {
      server: { deployment_mode: "single", transport_key: transportKey.privatePem, local_devices: "deny" },
      components: { store: { type: "sqlite", config: { path: "isolated.db" } }, message_bus: { type: "in_process" } },
      auth: { allow_product_registration: true },
    },
  };
  const clientAt = (baseUrl: string, auth = noAuth()) => new AnywhereClient({ baseUrl, auth, timeoutMs: httpTimeoutMs });
  const create = { request_id: "fixture-create", main_agent_id: agentId };
  const requestId = "fixture-send";
  const config = {
    agent: { name: "assistant", system_prompt: persona, model_policy: { model_id: modelName }, tools: ["ListSubagents"] },
    models: [{
      id: modelName, name: modelName, provider: "openai-responses", base_url: mock.baseUrl,
      extra_headers: { "x-mock-scenario": scenario }, max_retries: 0,
    }],
    permission: { preset: "workspace_default" },
  } satisfies SubmitSessionInputRequest["config"];

  let engine: EngineProcess | undefined;
  try {
    engine = await startEngine(engineOptions);
    const { baseUrl } = engine;
    assert.ok(engine.pid > 0);
    await waitForReady(baseUrl, t.signal);
    const anonymous = clientAt(baseUrl);
    const health = await anonymous.health();
    assert.equal(health.ok, true);
    assert.equal(health.store, "ok");
    const discovery = await anonymous.transportKey();
    assert.equal(discovery.public_key_pem, transportKey.publicPem);

    const registration = await anonymous.registerProduct({ name: "Node SDK integration", product_id: productId });
    assert.equal(registration.product_id, productId);
    assert.equal(registration.transport_public_key_pem, discovery.public_key_pem);
    const privateKeyPem = registration.private_key_pem;
    const probe = createProductIdentityProbe({ privateKeyPem, productId });
    const { probe_nonce, ...identity } = await fetchProductIdentity({
      baseUrl, purpose: "probe", expectedProductId: productId, expectedProbeNonce: probe.nonce,
      authorization: `Bearer ${probe.token}`, timeoutMs: httpTimeoutMs,
    });
    assert.equal(probe_nonce, probe.nonce);
    assert.equal(identity.product_id, productId);
    assert.equal(identity.engine_api_version, discovery.engine_api_version);
    await assert.rejects(clientAt(baseUrl, bearerAuth(probe.token)).createSessionNext(create), assertEngineError(401, "UNAUTHORIZED"));

    const auth = jwtAuth(privateKeyPem, productId, {
      productAuthVersion: identity.product_auth_version,
      productKeyVersion: identity.product_key_version,
    });
    const client = clientAt(baseUrl, auth);
    assert.deepEqual(await client.productIdentity({ productId }), identity);
    const created = await client.createSessionNext(create);
    assert.equal(created.status, "created");
    assert.equal(created.main_agent_id, agentId);
    const sessionId = created.session_id;
    assert.ok(sessionId);

    const input = { kind: "message" as const, text: prompt };
    assert.deepEqual(await client.submitSessionInput({ session_id: sessionId, request_id: requestId, input, config }),
      { status: "accepted", request_id: requestId });
    const openingOptions = { expand_recent: 1, signal: t.signal };
    const opening = await eventually("the committed run to end", t.signal, async () => {
      const page = await client.readSessionTimeline(sessionId, openingOptions);
      return page.items.some(item => item.kind === "run" && item.outcome != null) ? page : undefined;
    });
    const runs = opening.items.filter(item => item.kind === "run");
    assert.equal(runs.length, 1);
    const [run] = runs;
    assert.ok(run.run_id);
    assert.equal(run.agent_id, agentId);
    assert.equal(run.outcome, "completed");
    assert.equal((run.stop_reason as { kind?: string } | undefined)?.kind, "model_completed");
    assert.ok(typeof run.ended_at === "number");
    assert.deepEqual(run.trigger, { kind: "user_message", request_id: requestId });
    assert.equal(opening.snapshot.activity, "idle");
    assert.deepEqual(opening.snapshot.queued_inputs, []);

    const runQuery = { run_id: run.run_id, signal: t.signal };
    const detail = await client.readSessionTimeline(sessionId, runQuery);
    assert.deepEqual(detail, { run, items: opening.items.filter(item => item.run_id === run.run_id && item.kind !== "run") });
    const intake = detail.items.filter(item => item.kind === "input");
    assert.deepEqual(intake.map(item => [item.run_id, item.request_id, item.input]),
      [[run.run_id, requestId, { ...input, attachments: [] }]]);
    const replies = detail.items.filter(item => item.kind === "assistant_message");
    assert.deepEqual(replies.map(item => [item.run_id, item.text]), [[run.run_id, answer]]);

    const context = await client.context(sessionId, agentId);
    assert.equal(context.session_id, sessionId);
    assert.equal(context.agent_id, agentId);
    assert.deepEqual(context.entries.filter(item => item.role === "user" || item.role === "assistant")
      .map(item => [item.role, item.content]), [["user", prompt], ["assistant", answer]]);
    const assistant = context.entries.find(item => item.role === "assistant");
    const usage = assistant?.usage as Record<string, unknown> | undefined;
    assert.deepEqual([usage?.prompt_tokens, usage?.completion_tokens, usage?.total_tokens], [8, 6, 14]);
    const { contents, tools } = assertOneModelRequest(observed.requests);
    const sections = ["engine", "persona", "identity"].map((source, index) => ({
      source, id: `system:${source}:0`, content: contents[index],
    }));
    assert.deepEqual(context.system_messages?.map(({ source, id, content }) => ({ source, id, content })), sections);
    assert.deepEqual(context.wire?.system_sections.map(({ source, id, content }) => ({ source, id, content })), sections);
    assert.ok(contents[2].includes(`session "${sessionId}" and agent "${agentId}"`), "identity chapter names the observed agent");
    assert.deepEqual(context.wire?.request.tools, tools);

    assert.deepEqual(await client.readSessionTimeline(sessionId, openingOptions), opening);
    assert.deepEqual(await engine.stop(), { how: "terminated", code: 0 });
    engine = undefined;

    engine = await startEngine(engineOptions);
    await waitForReady(engine.baseUrl, t.signal);
    const restarted = clientAt(engine.baseUrl, auth);
    const reopened = await probeProductIdentity({ baseUrl: engine.baseUrl, privateKeyPem, productId, timeoutMs: httpTimeoutMs });
    const { probe_nonce: reopenedNonce, ...reopenedIdentity } = reopened.identity;
    assert.notEqual(reopenedNonce, probe_nonce);
    assert.deepEqual(reopenedIdentity, identity);
    assert.deepEqual(reopened.discovery, discovery);
    assert.deepEqual(await restarted.productIdentity({ productId }), identity);
    assert.deepEqual(await restarted.readSessionTimeline(sessionId, openingOptions), opening);
    assert.deepEqual(await restarted.readSessionTimeline(sessionId, runQuery), detail);
    assert.deepEqual(await restarted.context(sessionId, agentId), context);
    assert.deepEqual(await restarted.createSessionNext(create), created);
    assert.deepEqual(await engine.stop(), { how: "terminated", code: 0 });
    engine = undefined;
    assertOneModelRequest(observed.requests);
  } finally {
    await engine?.stop();
  }
});

function isolatedEngineBinary(): string {
  const executablePath = process.env.ANYWHERE_TEST_ENGINE_BIN;
  assert.ok(executablePath, "Set ANYWHERE_TEST_ENGINE_BIN to the built anywhere-engine executable for this test");
  // node:test isolates this file in its own process. Only the runner's binary
  // selector is needed, and no developer deployment settings reach the engine.
  for (const key of Object.keys(process.env)) {
    const name = key.toUpperCase();
    if (name !== "ANYWHERE_TEST_ENGINE_BIN" && /^(ANYWHERE_|PG|MYSQL_)/u.test(name)) delete process.env[key];
  }
  return resolve(executablePath);
}

async function assertSingleHealth(baseUrl: string) {
  loopbackPort(baseUrl, "/");
  const health = await fetch(`${baseUrl}/healthz`, { redirect: "error", signal: AbortSignal.timeout(5_000) });
  assert.equal(health.status, 200);
  assert.deepEqual(await health.json(), { ok: true, store: "ok", components: { store: "sqlite" } });
}

// @scenario runtime-installed-path@812822cb4e84f407
test("the packed runtime starts and stops the real engine from an installation path with spaces", { timeout: 120_000 }, async () => {
  const binary = isolatedEngineBinary();
  const root = await mkdtemp(join(await realpath(tmpdir()), "sdk runtime installation "));
  let engine: EngineProcess | undefined;
  try {
    const archive = packRuntime(root);
    const installed = extractRuntime(root, archive.filename);
    const installedBefore = digestTree(installed);
    const delivery = join(root, "host engine");
    await mkdir(delivery);
    const executablePath = join(delivery, basename(binary));
    await copyFile(binary, executablePath);
    if (process.platform !== "win32") await chmod(executablePath, 0o700);
    const deliveredBefore = await stat(executablePath);
    const { privatePem, publicPem } = generateKeyPair();
    const launcher = await import(pathToFileURL(join(installed, "dist", "index.js")).href) as typeof import("../dist/index.js");
    const database = "installed-runtime.db";
    engine = await launcher.startEngine({
      executablePath,
      config: {
        server: { deployment_mode: "single", host: "127.0.0.1", local_devices: "deny", transport_key: privatePem },
        components: { store: { type: "sqlite", config: { path: database } }, message_bus: { type: "in_process" } },
        auth: { allow_product_registration: false },
      },
    });
    assert.equal(engine.child.spawnfile, executablePath);
    const configArg = engine.child.spawnargs.indexOf("--config");
    assert.ok(configArg > 0, "the child must receive the private deployment config path");
    const dataDir = dirname(engine.child.spawnargs[configArg + 1]);
    assert.notEqual(await realpath(dataDir), await realpath(delivery));
    assert.notEqual(await realpath(dataDir), await realpath(installed));
    assert.ok((await stat(join(dataDir, database))).isFile(), "SQLite is in the automatic data root");
    await assertSingleHealth(engine.baseUrl);
    const client = new AnywhereClient({ baseUrl: engine.baseUrl, auth: noAuth(), timeoutMs: 5_000 });
    assert.equal((await client.transportKey()).public_key_pem, publicPem);
    assert.deepEqual(await engine.stop(), { how: "terminated", code: 0 });
    engine = undefined;
    await assert.rejects(access(dataDir), { code: "ENOENT" });
    assert.deepEqual(digestTree(installed), installedBefore);
    assert.deepEqual(await readdir(delivery), [basename(binary)]);
    const deliveredAfter = await stat(executablePath);
    assert.equal(deliveredAfter.size, deliveredBefore.size);
    assert.equal(deliveredAfter.mtimeMs, deliveredBefore.mtimeMs);
    assert.equal(deliveredAfter.mode, deliveredBefore.mode);
  } finally {
    try { await engine?.stop(); } finally { await rm(root, { recursive: true, force: true }); }
  }
});

async function unavailableService(t: TestContext) {
  let connections = 0;
  const server = createServer(socket => {
    connections += 1;
    socket.destroy();
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => new Promise<void>((done, fail) => server.close(error => error ? fail(error) : done())));
  const address = server.address();
  assert.ok(address && typeof address === "object");
  return { port: address.port, connections: () => connections };
}

// @scenario engine-runtime-cluster-deps@4272d6a6181a2806
test("unavailable cluster dependencies leave the SDK single deployment healthy and fail both cluster modes", { timeout: 120_000 }, async t => {
  const executablePath = isolatedEngineBinary();
  const root = await mkdtemp(join(tmpdir(), "engine-runtime-cluster-deps-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const databases = {
    postgres: await unavailableService(t),
    mysql: await unavailableService(t),
  };
  const redis = await unavailableService(t);
  const single = await startEngine({
    executablePath,
    dataDir: join(root, "single"),
    env: { ANYWHERE_REDIS_HOST: "127.0.0.1", ANYWHERE_REDIS_PORT: String(redis.port) },
  });
  try {
    await assertSingleHealth(single.baseUrl);
    assert.ok((await stat(join(root, "single", "engine.db"))).isFile());
    assert.deepEqual(await single.stop(), { how: "terminated", code: 0 });
  } finally {
    await single.stop();
  }
  assert.equal(databases.postgres.connections(), 0);
  assert.equal(databases.mysql.connections(), 0);
  assert.equal(redis.connections(), 0, "single deployment contacted the configured Redis address");

  const { privatePem } = generateKeyPair();
  const masterKey = randomBytes(32).toString("base64");
  for (const [type, database] of Object.entries(databases)) {
    const dataDir = join(root, type);
    const dsn = `${type}://fixture@127.0.0.1:${database.port}/fixture`;
    const components = {
      store: { type, config: { dsn: type === "postgres" ? `${dsn}?sslmode=disable` : dsn } },
      message_bus: { type: "redis", config: { host: "127.0.0.1", port: redis.port } },
    };
    let started: EngineProcess | undefined;
    try {
      await assert.rejects(async () => {
        started = await startEngine({
          executablePath, dataDir,
          env: { PGPASSFILE: join(root, "fixture.pgpass") },
          config: {
            server: {
              deployment_mode: "cluster", host: "127.0.0.1", local_devices: "deny", transport_key: privatePem,
              master_keys: { active: "fixture", keys: [{ kid: "fixture", key: masterKey }] },
            },
            auth: { allow_product_registration: false },
            components,
          },
        });
      }, { message: "引擎启动即退（退出码 2）。" }, `${type} startup must report the real engine's exit`);
    } finally {
      await started?.stop();
    }
    assert.ok(database.connections() > 0, `${type} never tried the configured database address`);
    const handedOff = JSON.parse(await readFile(join(dataDir, "engine-config.json"), "utf8"));
    assert.equal(handedOff.server.deployment_mode, "cluster");
    assert.deepEqual(handedOff.components, components);
    assert.deepEqual(await readdir(dataDir), ["engine-config.json"], "failed cluster startup wrote fallback runtime data");
  }
});
