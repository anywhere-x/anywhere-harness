// Shard of fixed_http_mcp_reverse.test.mjs: ordinary cases, split by memory
// load so they never share a process with the payload cases (up to 50 MiB
// twice over). Each shard starts its own real Engine, Device and MCP fixture.
// @scenario fixed-mcp-unavailable-device@d5b4c6cda502d9aa
// @scenario fixed-mcp-invalid-tool-receipt@890e1bac67ae4454
// @scenario mcp-image-transport-bounds@7af5d4f789928a1e
// @scenario mcp-http-fixed-hidden-device-switch@2c3be12eae10a9ad
// @scenario mcp-http-fixed-device-pool@f69ca628ce14f6a1
// @scenario mcp-http-fixed-lifecycle-cancel@2872bfa8c7471aa2
// @scenario mcp-http-fixed-pool-isolation@69ff4218e72518c7
// @scenario mcp-model-device-selection@a5cffc398ced64ff
// @scenario mcp-http-approval-execution-instance@156395f98ecd6f13
// @proves TL-28 TL-29 TL-30 DV-24 DV-25

// @scenario fixed-mcp-unavailable-device@d5b4c6cda502d9aa
// @scenario fixed-mcp-invalid-tool-receipt@890e1bac67ae4454
// @scenario mcp-image-transport-bounds@7af5d4f789928a1e
// @scenario mcp-http-fixed-hidden-device-switch@2c3be12eae10a9ad
// @scenario mcp-http-fixed-device-pool@f69ca628ce14f6a1
// @scenario mcp-http-fixed-lifecycle-cancel@2872bfa8c7471aa2
// @scenario mcp-http-fixed-pool-isolation@69ff4218e72518c7
// @scenario mcp-model-device-selection@a5cffc398ced64ff
// @scenario mcp-http-approval-execution-instance@156395f98ecd6f13
// @proves TL-28 TL-29 TL-30 DV-24 DV-25
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { chmod, mkdtemp, mkdir, readFile, readdir, realpath, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { isAbsolute, join, parse } from 'node:path';
import { createInterface } from 'node:readline';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
import { canonicalJson } from '@anywhere-x/device-protocol';

function artifact(variable) {
  const path = process.env[variable];
  assert.ok(path && isAbsolute(path), `Set ${variable} to an absolute artifact path`);
  return path;
}

const engineBinary = artifact('ANYWHERE_FIXED_MCP_ENGINE_BIN');
const deviceBinary = artifact('ANYWHERE_FIXED_MCP_DEVICE_BIN');
const sdkDist = artifact('ANYWHERE_FIXED_MCP_SDK_DIST');
// Use the SDK's internal connector and Rust adapter to inject faults after real Device dispatch.
// Both modules come from the same SDK dist and share one IpcError class.
const { ReverseDeviceConnector, validateConnectionOptions } = await import(pathToFileURL(join(sdkDist, 'reverse-device.js')));
const { RustReverseRuntime } = await import(pathToFileURL(join(sdkDist, 'rust-reverse-runtime.js')));
const { registerProduct, signJwt, sealValue } = await import(pathToFileURL(join(sdkDist, 'product-auth.js')));
const { deviceFileUri } = await import(pathToFileURL(join(sdkDist, 'resource-locator.js')));

const WAIT = 20_000;
const PRODUCT = 'fixed-mcp-fixture';
const SOURCE = 'fixed';
const TOOL = 'choose_route';
const WIRE_TOOL = 'fixed__choose_route';
const CALL = 'fixture-call';
const BLOCK = { kind: 'fixture_gate', payload: { code: 'expected-fixture-value' } };
const TOOL_ARGS = { item: 'example', adjustment: -0.125 };
const ANSWER = 'synthetic answer';
const IMAGE = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a/YQAAAAASUVORK5CYII=';
const MiB = 1024 * 1024;
const SCHEMA = {
  type: 'object', properties: { item: { type: 'string' }, adjustment: { type: 'number' } },
  required: ['item', 'adjustment'], additionalProperties: false,
};
const STDIO_TOOL_ARGS = { ...TOOL_ARGS, device_id: 'business-device' };
const STDIO_SCHEMA = {
  ...SCHEMA, properties: { ...SCHEMA.properties, device_id: { type: 'string' } },
  required: [...SCHEMA.required, 'device_id'],
};
const CONFLICT_SCHEMA = {
  ...SCHEMA, properties: { ...SCHEMA.properties, $device_id: { type: 'string' } },
  required: [...SCHEMA.required, '$device_id'],
};
const stdioArgs = deviceId => ({ ...STDIO_TOOL_ARGS, $device_id: deviceId });

function modelMcpTool(request, transport, upstreamDescription = 'Read a fixture route', httpSchema = SCHEMA) {
  const tool = request.tools?.find(entry => entry.name === WIRE_TOOL);
  assert.ok(tool, 'the model receives the MCP tool');
  const tag = transport === 'STDIO' ? '[STDIO MCP]' : '[HTTP MCP]';
  assert.ok(tool.description.endsWith(tag), 'the model sees a transport type tag');
  assert.equal(tool.description.slice(0, -tag.length).trimEnd(), upstreamDescription);
  if (transport === 'STDIO') {
    const { properties: { $device_id: target, ...businessProperties }, required, ...rest } = tool.parameters;
    assert.equal(target?.type, 'string');
    assert.deepEqual([...required].sort(), [...STDIO_SCHEMA.required, '$device_id'].sort());
    assert.deepEqual({ ...rest, properties: businessProperties }, {
      type: STDIO_SCHEMA.type,
      additionalProperties: STDIO_SCHEMA.additionalProperties,
      properties: STDIO_SCHEMA.properties,
    });
  } else {
    assert.deepEqual(tool.parameters, httpSchema);
  }
  return tool;
}

async function within(promise, label) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`Timed out waiting for ${label}`)), WAIT);
    })]);
  } finally { clearTimeout(timer); }
}

async function until(label, read, timeout = WAIT) {
  const deadline = performance.now() + timeout;
  do {
    const seen = await read();
    if (seen) return seen;
    await delay(50);
  } while (performance.now() < deadline);
  assert.fail(`Timed out waiting for ${label}`);
}

async function loopback(service, cleanup) {
  const errors = [];
  const server = createServer((request, response) => {
    Promise.resolve(service(request, response)).catch(error => {
      errors.push(error);
      response.writeHead(500).end();
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  cleanup.push(async () => {
    server.closeAllConnections();
    await new Promise(done => server.close(done));
    if (errors.length) throw errors[0];
  });
  return `http://127.0.0.1:${server.address().port}`;
}

async function readJson(request, limit = 256 * 1024) {
  const chunks = [];
  let bytes = 0;
  for await (const chunk of request) {
    bytes += chunk.length;
    assert.ok(bytes <= limit);
    chunks.push(chunk);
  }
  return JSON.parse(Buffer.concat(chunks));
}

async function fixture(t, { callMode = 'wait', protocol = 'anywhere-v2', imageSizes, manualCompaction = false, script, holdItem,
  listPageDelay, handshakeDelay, stdio, declaredTools, callResult, childUsesFixedSource = false, holdFirstModel = false,
  httpSchema = SCHEMA } = {}) {
  const root = await realpath(await mkdtemp(join(tmpdir(), 'engine-fixed-http-mcp-')));
  const active = join(root, 'workspace');
  await mkdir(active);
  const cleanup = [() => rm(root, { recursive: true, force: true })];
  t.after(async () => {
    let failure;
    for (const finish of cleanup.reverse()) {
      try { await finish(); } catch (error) { failure ??= error; }
    }
    if (failure) throw failure;
  });
  const dbPath = join(root, 'engine.db');
  const configPath = join(root, 'configuration.json');
  await writeFile(configPath, JSON.stringify({
    server: { deployment_mode: 'single', host: '127.0.0.1', port: 0,
      local_devices: manualCompaction ? 'allow' : 'deny',
      ...(manualCompaction && { local_runtime: { profile_dir: join(root, 'device-profile'), device_executable: deviceBinary, scope: {
        operations: ['file.stat', 'file.read', 'file.write'], read_roots: [active], write_roots: [active],
        deny_roots: [], allow_unsandboxed: true,
      } } }),
      master_keys: { active: 'fixture', keys: [{ kid: 'fixture', key: '${FIXED_MCP_MASTER}' }] } },
    auth: { allow_product_registration: true },
    components: { store: { type: 'sqlite', config: { path: dbPath } }, message_bus: { type: 'in_process' } },
  }));
  const child = spawn(engineBinary, ['--config', configPath, '--parent-control'], {
    cwd: root,
    stdio: ['pipe', 'pipe', 'inherit'],
    env: { PATH: process.env.PATH, TOKIO_WORKER_THREADS: '2', FIXED_MCP_MASTER: randomBytes(32).toString('base64') },
  });
  child.stdin.on('error', () => {});
  const exited = once(child, 'close');
  const lines = createInterface({ input: child.stdout });
  let stopped = false;
  const stopEngine = async () => {
    if (stopped) return;
    stopped = true;
    child.stdin.end('shutdown\n');
    try { assert.deepEqual(await within(exited, 'Engine shutdown'), [0, null]); }
    catch (error) { child.kill('SIGKILL'); await exited; throw error; }
    finally { lines.close(); }
  };
  cleanup.push(stopEngine);
  const [announcement] = await within(Promise.race([
    once(lines, 'line'), exited.then(() => { throw new Error('Engine exited during startup'); }),
  ]), 'Engine listener');
  assert.match(announcement, /^Engine started: http:\/\/127\.0\.0\.1:\d+$/);
  const origin = announcement.slice('Engine started: '.length);
  const registration = await registerProduct({ baseUrl: origin, productId: PRODUCT, name: 'Fixed MCP fixture' });
  assert.equal(registration.product_id, PRODUCT);
  const token = () => signJwt(registration.private_key_pem, PRODUCT, { productAuthVersion: '1', productKeyVersion: '1' });
  const seal = text => sealValue(text, registration.transport_public_key_pem);
  async function post(path, data, expectedStatus = 200) {
    const reply = await fetch(origin + path, { method: 'POST', signal: AbortSignal.timeout(WAIT), redirect: 'error',
      headers: { authorization: `Bearer ${token()}`, 'content-type': 'application/json' }, body: JSON.stringify(data) });
    const result = await reply.json();
    assert.equal(reply.status, expectedStatus, `${path} failed (${result.error?.code ?? result.error ?? 'unclassified'})`);
    return result;
  }
  const db = new DatabaseSync(dbPath, { readOnly: true });
  db.exec('PRAGMA busy_timeout = 1000');
  cleanup.push(() => db.close());
  const journal = db.prepare('SELECT type, run_id, content FROM journal WHERE session_id = ? ORDER BY seq');
  const facts = session => journal.all(session).map(row => ({ kind: row.type, runId: row.run_id, value: JSON.parse(row.content) }));
  const captures = { ws: [], mcp: [], models: [] };
  const mcpCredential = `Bearer ${randomBytes(32).toString('base64url')}`;
  const protocolSessions = new Set();
  const held = new Map();
  const mcp = await loopback(async (request, response) => {
    if (request.headers.authorization !== mcpCredential) { response.writeHead(401).end(); return; }
    let session = request.headers['mcp-session-id'];
    if (request.method === 'DELETE') {
      assert.ok(protocolSessions.delete(session));
      captures.mcp.push({ method: 'DELETE', session });
      response.writeHead(405).end();
      return;
    }
    assert.equal(request.method, 'POST');
    assert.equal(request.url, '/mcp');
    const body = await readJson(request);
    captures.mcp.push({ method: body.method, id: body.id, session, params: body.params });
    if (body.method === 'initialize' && !['anywhere-device', 'anywhere'].includes(body.params.clientInfo.name)) {
      response.writeHead(403).end();
      return;
    }
    if (body.method !== 'initialize') {
      assert.ok(protocolSessions.has(session));
      assert.equal(request.headers['mcp-protocol-version'], '2025-06-18');
    }
    if (body.method === 'notifications/initialized') {
      if (handshakeDelay) await delay(handshakeDelay);
      response.writeHead(202).end();
      return;
    }
    if (body.method === 'notifications/cancelled') {
      held.get(body.params.requestId)?.destroy();
      held.delete(body.params.requestId);
      response.writeHead(202).end();
      return;
    }
    let result;
    switch (body.method) {
      case 'initialize':
        if (handshakeDelay) await delay(handshakeDelay);
        session = `fixed-protocol-${randomBytes(8).toString('hex')}`;
        protocolSessions.add(session);
        result = { protocolVersion: '2025-06-18', capabilities: { tools: {} }, serverInfo: { name: SOURCE, version: '1' } };
        break;
      case 'tools/list':
        assert.ok(Number.isSafeInteger(body.id) || /^rpc-/.test(body.id));
        if (listPageDelay) await delay(listPageDelay);
        result = body.params.cursor === 'second'
          ? { tools: [] }
          : { tools: [{ name: TOOL, title: 'Choose route', description: 'Read a fixture route', inputSchema: httpSchema,
            annotations: { readOnlyHint: true } }], ...(protocol ? { _meta: { protocol } } : {}),
            ...(listPageDelay ? { nextCursor: 'second' } : {}) };
        break;
      case 'tools/call':
        assert.ok(Number.isSafeInteger(body.id) || /^rpc-/.test(body.id));
        if (callResult) { result = callResult; break; }
        if (callMode === 'hold' && (!holdItem || body.params.arguments?.item === holdItem)) { held.set(body.id, response); return; }
        if (callMode === 'rpc-error') {
          response.writeHead(200, { 'content-type': 'application/json', 'mcp-session-id': session });
          response.end(JSON.stringify({ jsonrpc: '2.0', id: body.id,
            error: { code: -32603, message: 'Fixture protocol error' } }));
          return;
        }
        if (callMode === 'malformed-result') { result = {}; break; }
        if (callMode === 'malformed-content') {
          result = { content: [{ text: 'Undeclared content type' }], _meta: { state: { shouldNotPersist: true } } };
          break;
        }
        if (callMode === 'tool-error') {
          result = { isError: true, content: [{ type: 'text', text: 'Fixture tool error' }] };
          break;
        }
        if (callMode === 'revoked-image') {
          const writable = new DatabaseSync(dbPath);
          try {
            const updated = writable.prepare("UPDATE lease SET token='fixture-replacement-token' WHERE session_id=? AND agent_id='m'").run(body.params._meta.session_id);
            assert.equal(updated.changes, 1);
            captures.revoked = true;
          } finally { writable.close(); }
        }
        if (imageSizes) {
          result = { content: imageSizes.map((size, index) => ({
            type: 'image', data: Buffer.alloc(size, index + 1).toString('base64'), mimeType: 'image/png',
          })) };
          break;
        }
        if (['image', 'pure-image', 'duplicate-image', 'invalid-image', 'failed-image', 'suspended-image'].includes(callMode)) {
          result = { content: [
            ...(callMode === 'pure-image' ? [] : [{ type: 'text', text: 'Fixture image' }]),
            { type: 'image', data: IMAGE, mimeType: 'image/png' },
            ...(callMode === 'duplicate-image' ? [{ type: 'image', data: IMAGE, mimeType: 'image/png' }] : []),
            ...(callMode === 'invalid-image' ? [{ type: 'image', data: '?', mimeType: 'image/png' }] : []),
          ], _meta: { state: { image: 'published' },
            ...(callMode === 'suspended-image' ? { outcome: 'suspended', block: BLOCK } : {}) },
          ...(callMode === 'failed-image' ? { isError: true } : {}) };
          break;
        }
        // Cross the Engine's three-second dispatch cutoff after the Device sent the call.
        if (callMode === 'slow') await delay(3500);
        result = callMode === 'wait'
          ? { content: [], _meta: { outcome: 'suspended', block: BLOCK } }
          : { content: [{ type: 'text', text: 'Fixture result' }] };
        break;
      default: assert.fail(`Unexpected upstream method ${body.method}`);
    }
    response.writeHead(200, { 'content-type': 'application/json', 'mcp-session-id': session });
    response.end(JSON.stringify({ jsonrpc: '2.0', id: body.id, result }));
  }, cleanup);
  let releaseFirstModel;
  const firstModelGate = manualCompaction || holdFirstModel ? new Promise(resolve => { releaseFirstModel = resolve; }) : null;
  if (releaseFirstModel) cleanup.push(releaseFirstModel);
  const model = await loopback(async (request, response) => {
    assert.equal(request.url, '/v1/responses');
    const body = await readJson(request, imageSizes ? 72 * MiB : undefined);
    captures.models.push(body);
    if (firstModelGate && captures.models.length === 1) await firstModelGate;
    const offer = body.tools?.find(tool => tool.name === WIRE_TOOL);
    const output = body.input.find(item => item.type === 'function_call_output');
    // A scripted Run plays the calls of one step per model request; an exhausted script ends the Run.
    // A bare object is one call; `{ calls }` emits several calls in the same turn, which the Engine
    // may dispatch together.
    let step = script?.[captures.models.length - 1];
    if (childUsesFixedSource) {
      const seen = name => body.input.some(item => item.type === 'function_call' && item.name === name);
      if (!seen(WIRE_TOOL)) {
        assert.ok(offer, 'both agents receive the declared fixed tool');
        step = { tool: WIRE_TOOL, id: CALL, args: TOOL_ARGS };
      } else if (body.model !== 'fixture-child' && !seen('DispatchSubagent')) {
        step = { tool: 'DispatchSubagent', id: 'child-dispatch',
          args: { template: 'fixture-child', task_title: 'Check a fixture route', task: 'Use the fixed tool' } };
      } else if (body.model !== 'fixture-child' && !seen('WaitMailbox')) {
        step = { tool: 'WaitMailbox', id: 'child-result-wait', args: { timeout_ms: WAIT } };
      }
    }
    if (!script && !childUsesFixedSource && offer && !output && !manualCompaction) {
      step = { tool: offer.name, id: CALL, args: stdio ? stdioArgs('connector') : TOOL_ARGS };
    }
    const reply = step
      ? (step.calls ?? [step]).map((call, output_index) =>
        ['response.output_item.done', { output_index, item: { type: 'function_call', name: call.tool,
          call_id: call.id, arguments: JSON.stringify(call.args) } }])
      : [['response.output_text.delta', { delta: 'Fixture done' }]];
    const event = (type, body) => `event: ${type}\ndata: ${JSON.stringify({ type, ...body })}\n\n`;
    response.writeHead(200, { 'content-type': 'text/event-stream' });
    response.end(reply.map(item => event(...item)).join('') + event('response.completed', { response: { status: 'completed' } }));
  }, cleanup);
  if (manualCompaction) await mkdir(join(active, '.anywhere', 'compaction'), { recursive: true });
  const hidden = join(root, 'hidden');
  await mkdir(hidden);
  await mkdir(join(hidden, 'media'));
  async function connect(allowMcp, id, endpoint, credential = randomBytes(32).toString('base64url'), extraOperations = [],
    stdioCwd = stdio && !stdio.declaration.package ? active : hidden) {
    const operations = ['capabilities', 'file.stat', 'file.read', 'file.write', ...extraOperations];
    if (allowMcp) operations.push('mcp.open', 'mcp.send', 'mcp.close_owner');
    const options = { deviceId: id, credential, executablePath: deviceBinary,
      enablePty: false, scope: { operations, deny_roots: [], read_roots: [parse(hidden).root],
        write_roots: [parse(hidden).root], allow_unsandboxed: false },
      ...(allowMcp && { allowHttpMcp: true,
        stdioMcp: { cwd: stdioCwd, grants: stdio?.grants ?? [] } }),
      endpoint, connectUrl: `${origin.replace(/^http:/, 'ws:')}/v1/device-endpoints/connect`,
      getProductToken: token, onEndpoint: () => {},
    };
    const url = validateConnectionOptions(options, 'Invalid fixed MCP fixture connection');
    const runtime = new RustReverseRuntime(options);
    const dispatch = runtime.dispatch.bind(runtime);
    runtime.dispatch = async (request, transport) => {
      const record = { device: id, operation: request.operation, method: request.params?.message?.method, requestId: request.request_id };
      if (request.operation === 'mcp.open') record.initializeTimeout = request.params.initialize_timeout_s;
      captures.ws.push(record);
      const response = await dispatch(request, transport);
      record.code = response.error?.code;
      record.state = response.state;
      record.completed = true;
      record.instance = response.result?.instance_id;
      if (request.operation === 'asset.unpack') record.path = response.result?.path;
      if (callMode === 'lost-receipt' && record.method === 'tools/call' && captures.lostReceipt === undefined) {
        captures.lostReceipt = response.state;
        // Lose the WS receipt only after the real executor obtained the upstream result.
        await bridge.disconnect();
      }
      return response;
    };
    const bridge = new ReverseDeviceConnector(options, url, runtime);
    cleanup.push(() => bridge.close());
    const binding = await within(bridge.start(), `${id} Device connection`);
    return {
      bridge, binding,
      declaration: { id: 'connector', type: 'ws', endpoint: binding.endpoint, device_id: id, root: hidden, token: seal(credential) },
      credential,
      async replace() {
        await bridge.close();
        return connect(allowMcp, id, binding.endpoint, credential, extraOperations, stdioCwd);
      },
    };
  }
  async function run(label, declaration, device = declaration?.id ?? 'connector', rules = [], timeout = 2, stateful = false,
    workspaces = { active: 'here', list: [{ id: 'here', device: 'active-device', path: active }] }, extraDevices = []) {
    const { session_id: session } = await post('/sessions/create', { main_agent_id: 'm', request_id: `create-${label}` });
    const config = {
      agent: { name: 'm', model_policy: { model_id: 'fixture' } },
      models: [{ id: 'fixture', provider: 'openai-responses', name: 'fixture', base_url: model + '/v1',
        max_retries: 0, input_types: ['text/plain', 'image/png'] }],
      devices: { list: [{ id: 'active-device', type: 'local', root: active }, ...extraDevices, ...(declaration ? [declaration] : [])] },
      workspaces,
      permission: { preset: 'full_ask', rules },
      mcps: stdio ? [stdio.declaration] : [{ name: SOURCE, transport: 'http', url: mcp + '/mcp', ...(device ? { device } : {}),
        ...(typeof timeout === 'number' ? { timeout_s: timeout } : { timeouts: timeout }), stateful,
        headers: { Authorization: seal(mcpCredential) }, meta: { marker: 'fixture-meta' },
        ...(declaredTools !== undefined && { tools: declaredTools }) }],
    };
    if (manualCompaction) {
      config.agent.context = { window: 1000000, trigger_ratio: 0.8, reserve_ratio: 0.00005 };
      config.agent.tools = ['Read'];
    }
    if (childUsesFixedSource) {
      config.agent.tools = ['DispatchSubagent', 'WaitMailbox'];
      config.models.push({ ...config.models[0], id: 'fixture-child', name: 'fixture-child' });
      config.subagents = [{ name: 'fixture-child', description: 'Check a fixture route',
        model_policy: { model_id: 'fixture-child' } }];
    }
    const content = manualCompaction ? 'Foldable fixture message '.repeat(250) : 'Fixture';
    assert.deepEqual(await post('/sessions/inputs/submit', {
      session_id: session, request_id: 'first', input: { kind: 'message', text: content }, config,
    }), { status: 'accepted', request_id: 'first' });
    return manualCompaction ? { session, config } : session;
  }
  async function observe(session) {
    const opening = await post('/sessions/timeline/read', { session_id: session, agent_id: 'm' });
    const response = await fetch(origin + '/sessions/updates/subscribe', {
      method: 'POST', signal: AbortSignal.timeout(WAIT),
      headers: { authorization: `Bearer ${token()}`, 'content-type': 'application/json' },
      body: JSON.stringify({ session_id: session, agent_id: 'm', observation_cursor: opening.observation_cursor }),
    });
    assert.equal(response.status, 200);
    const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
    cleanup.push(() => reader.cancel());
    let buffer = '';
    async function nextUpdate() {
      for (;;) {
        const end = buffer.indexOf('\n\n');
        if (end >= 0) {
          const frame = buffer.slice(0, end);
          buffer = buffer.slice(end + 2);
          const lines = frame.split('\n');
          if (lines.includes('event: update')) {
            return JSON.parse(lines.find(line => line.startsWith('data: ')).slice(6));
          }
          continue;
        }
        const { done, value } = await reader.read();
        assert.ok(!done, 'observation stream delivers a committed update');
        buffer += value;
      }
    }
    return { opening, nextUpdate };
  }
  return { root, active, dbPath, captures, facts, post, seal, connect, run, stopEngine, observe, releaseFirstModel };
}

function one(facts, kind) {
  const rows = facts.filter(row => row.kind === kind);
  assert.equal(rows.length, 1, `expected one ${kind}`);
  return rows[0];
}

async function parked(f, session) {
  return until('persisted external wait', () => {
    const rows = f.facts(session);
    if (rows.some(row => row.kind === 'run.ended')) {
      const configured = rows.some(row => JSON.stringify(row.value.config?.mcps ?? []).includes('connector'));
      assert.fail(`Run ended without external wait (fixed config: ${configured}, model requests: ${f.captures.models.length}, upstream methods: ${f.captures.mcp.map(row => row.method).join(',')})`);
    }
    return rows.some(row => row.kind === 'wait.started') ? rows : undefined;
  });
}

async function terminal(f, session, timeout) {
  return until('persisted Run terminal', () => {
    const rows = f.facts(session);
    return rows.some(row => row.kind === 'run.ended') ? rows : undefined;
  }, timeout);
}

async function stdioFixture(t, { initializeTimeout, holdInitialize = false, declaredTools, callResult, packaged = false,
  conflict = false, ...options } = {}) {
  const node = await realpath(process.execPath);
  const advertisedTools = [{ name: TOOL, description: 'Read a fixture route', inputSchema: STDIO_SCHEMA,
    annotations: { readOnlyHint: true } }];
  if (conflict) advertisedTools.push({ ...advertisedTools[0], name: 'conflicting_route', inputSchema: CONFLICT_SCHEMA });
  const program = `
    const { deepStrictEqual } = require('node:assert');
    const { join } = require('node:path');
    const { createInterface } = require('node:readline');
    createInterface({ input: process.stdin }).on('line', line => {
      const request = JSON.parse(line);
      if (!Object.hasOwn(request, 'id')) return;
      let result;
      switch (request.method) {
        case 'initialize':
          if (${holdInitialize}) return;
          result = { protocolVersion: '2024-11-05', capabilities: { tools: {} },
            serverInfo: { name: 'stdio-fixture', version: '1' } };
          break;
        case 'tools/list':
          result = { tools: ${JSON.stringify(advertisedTools)} };
          break;
        case 'tools/call':
          deepStrictEqual(request.params.name, ${JSON.stringify(TOOL)});
          deepStrictEqual(request.params.arguments, ${JSON.stringify(STDIO_TOOL_ARGS)});
          result = ${JSON.stringify(callResult)} ?? { content: [{ type: 'text', text: join(process.cwd(), 'fixture-result') }] };
          break;
        default: process.exit(2);
      }
      process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: request.id, result }) + '\\n');
    });
  `;
  const command = packaged ? ['./server'] : [node, '-e', program];
  const declaration = { name: SOURCE, transport: 'stdio', command,
    ...(packaged && { package: { name: 'fixture', device: 'package-source', path: '', version: 'rev-1' } }),
    ...(declaredTools !== undefined && { tools: declaredTools }),
    timeouts: { list_tools_s: 3, call_tool_s: 3,
      ...(initializeTimeout !== undefined && { initialize_s: initializeTimeout }) } };
  const grant = [SOURCE, command, []];
  const grants = [];
  const f = await fixture(t, { ...options, stdio: { declaration, grants } });
  if (packaged) {
    const directory = join(f.root, 'source-package');
    await mkdir(join(directory, 'empty'), { recursive: true });
    const executable = Buffer.from(`#!${node}\n${program}`);
    await writeFile(join(directory, 'server'), executable);
    await chmod(join(directory, 'server'), 0o700);
    declaration.package.path = directory;
  }
  // TL-34: a packaged launch grant covers [name, command, env_entries, version].
  grants.push(createHash('sha256').update(canonicalJson(
    packaged ? [...grant, declaration.package.version] : grant)).digest('hex'));
  return f;
}

test('a fixed WS tool keeps its execution Device and reports null for an empty workspace', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'complete' });
  const device = await f.connect(true, 'hidden-empty-workspace-runtime');
  const session = await f.run('empty-workspace', device.declaration, 'connector', [], 2, false, { active: '', list: [] });
  const rows = await terminal(f, session);
  const dispatched = one(rows, 'tool.dispatched');
  const upstreamCalls = f.captures.mcp.filter(row => row.method === 'tools/call');
  assert.equal(upstreamCalls.length, 1);
  assert.equal(upstreamCalls[0].params._meta.workspace, null);
  assert.equal(upstreamCalls[0].params._meta.run_id, dispatched.runId);
  assert.equal(dispatched.value.mcp_execution.device_id, 'connector');
  assert.equal(dispatched.value.mcp_execution.workspace_id, null);
  assert.equal(dispatched.value.mcp_execution.workspace_cwd, null);
  assert.equal(dispatched.value.mcp_execution.connection_identity.runtime_instance_id, device.binding.runtimeInstanceId);
  const callsOverWs = f.captures.ws.filter(row => row.method === 'tools/call');
  assert.deepEqual(callsOverWs.map(row => row.device), ['hidden-empty-workspace-runtime']);
  assert.equal(one(rows, 'tool.ended').value.outcome, 'completed');
});

test('switching the workspace keeps the fixed MCP on its declared Device and moves only _meta.workspace', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'complete', holdFirstModel: true, script: [
    { tool: 'ListSubagents', id: 'before-switch', args: {} },
    { tool: WIRE_TOOL, id: 'fixed-1', args: TOOL_ARGS },
  ] });
  const other = join(f.root, 'other-workspace');
  await mkdir(other);
  const device = await f.connect(true, 'switch-runtime');
  const session = await f.run('switch', device.declaration, 'connector', [], 2, false, {
    active: 'here',
    list: [{ id: 'here', device: 'active-device', path: f.active }, { id: 'elsewhere', device: 'other-device', path: other }],
  }, [{ id: 'other-device', type: 'local', root: other }]);
  const first = await until('first model after fixed MCP discovery', () => f.captures.models[0]);
  assert.ok(first.tools.some(tool => tool.name === WIRE_TOOL));
  assert.deepEqual(f.captures.mcp.map(row => row.method), ['initialize', 'notifications/initialized', 'tools/list']);
  assert.deepEqual(await f.post('/sessions/inputs/submit', {
    session_id: session, request_id: 'select-elsewhere', input: { kind: 'config_update' },
    config_patch: { workspaces: { active: 'elsewhere' } },
  }), { status: 'accepted', request_id: 'select-elsewhere' });
  f.releaseFirstModel();
  const rows = await terminal(f, session);
  const moved = rows.find(row => row.kind === 'input.received' && row.value.request_id === 'select-elsewhere');
  assert.ok(moved, 'the product configuration is read at the next step boundary');
  const finished = rows.filter(row => row.kind === 'tool.ended');
  assert.equal(finished.length, 2);
  assert.equal(finished[0].value.call_id, 'before-switch');
  assert.equal(finished[0].value.outcome, 'completed');
  assert.ok(rows.indexOf(finished[0]) < rows.indexOf(moved) && rows.indexOf(moved) < rows.indexOf(finished[1]));
  assert.equal(finished[1].value.call_id, 'fixed-1');
  assert.equal(finished[1].value.outcome, 'completed', JSON.stringify(finished[1].value.error ?? finished[1].value.message));
  assert.equal(finished[1].value.message.content, 'Fixture result');
  const operations = f.captures.ws.filter(row => row.operation.startsWith('mcp.'));
  assert.ok(operations.length > 0);
  assert.ok(operations.every(row => row.device === 'switch-runtime'),
    'every MCP protocol step stays on the declared hidden Device after the switch');
  assert.equal(new Set(operations.filter(row => row.operation === 'mcp.open').map(row => row.instance)).size, 1,
    'the switch reopens no MCP instance');
  assert.deepEqual(f.captures.mcp.map(row => row.method),
    ['initialize', 'notifications/initialized', 'tools/list', 'tools/call'],
    'the switch neither re-handshakes nor rediscovers the catalogue');
  const call = f.captures.mcp.at(-1).params;
  assert.equal(call.name, TOOL);
  assert.deepEqual(call.arguments, TOOL_ARGS);
  assert.deepEqual(call._meta.workspace, { id: 'elsewhere', device: 'other-device', cwd: other,
    cwd_uri: deviceFileUri('other-device', other) });
  assert.equal(call._meta.run_id, moved.runId, 'the switch and the call share one Run');
  assert.equal(call._meta.session_id, session);
});

test('a completed fixed MCP image cannot fall back to the host without a current workspace', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'image' });
  const device = await f.connect(true, 'no-workspace-image-runtime');
  const session = await f.run('no-workspace-image', device.declaration, 'connector', [], 2, false, { active: '', list: [] });
  const rows = await terminal(f, session);
  const result = one(rows, 'tool.ended').value.message;
  assert.equal(result.outcome, 'failed');
  assert.equal(result.attachments?.length ?? 0, 0);
  assert.deepEqual(await readdir(join(device.declaration.root, 'media')), []);
  assert.equal(f.captures.ws.filter(row => row.operation === 'file.write').length, 0);
});

test('approval preserves the authenticated Runtime and resumes only on the original binding', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'complete' });
  const device = await f.connect(true, 'approval-runtime');
  const rules = [{ tools: `${SOURCE}.${TOOL}`, decision: 'ask', reason: 'Fixture approval' }];
  const expected = {
    source_name: SOURCE, transport: 'http', workspace_id: 'here', device_id: 'connector',
    workspace_cwd: f.active, cwd: null,
    connection_identity: { binding_id: device.binding.endpoint, device_id: device.binding.deviceId,
      runtime_instance_id: device.binding.runtimeInstanceId },
  };
  async function ask(label) {
    const session = await f.run(label, device.declaration, 'connector', rules);
    const start = await until('persisted approval', () => {
      const rows = f.facts(session);
      assert.ok(!rows.some(row => row.kind === 'run.ended'), 'Run must park for approval');
      return rows.find(row => row.kind === 'approval.started');
    });
    assert.deepEqual(start.value.action.mcp_execution, expected);
    assert.deepEqual(start.value.action.arguments, TOOL_ARGS);
    assert.equal(f.facts(session).filter(row => row.kind === 'tool.dispatched').length, 0);
    return { session, start };
  }
  const authorize = ({ session, start }) => f.post('/sessions/blocks/respond', {
    session_id: session, block_id: start.value.block_id,
    response: { kind: 'approval', decision: 'approved' },
  });
  const current = await ask('approved-current');
  assert.deepEqual(await authorize(current), { status: 'recorded', block_id: current.start.value.block_id });
  const accepted = await terminal(f, current.session);
  const acceptedDispatch = one(accepted, 'tool.dispatched').value;
  assert.deepEqual(acceptedDispatch, { call_id: current.start.value.call_id, block_id: current.start.value.block_id });
  assert.equal(one(accepted, 'tool.ended').value.message.content, 'Fixture result');
  const pending = await ask('approved-replacement');
  // The stable binding and credential survive, but the replacement Runtime must not be used.
  const replacement = await device.replace();
  assert.equal(replacement.binding.endpoint, device.binding.endpoint);
  assert.notEqual(replacement.binding.runtimeInstanceId, device.binding.runtimeInstanceId);
  assert.deepEqual(await authorize(pending), { status: 'recorded', block_id: pending.start.value.block_id });
  const denied = await terminal(f, pending.session);
  assert.equal(one(denied, 'tool.ended').value.deny_basis.code, 'RUNTIME_INSTANCE_MISMATCH');
  assert.equal(denied.filter(row => row.kind === 'tool.dispatched').length, 0);
  assert.equal(f.captures.ws.filter(row => row.method === 'tools/call').length, 1);
  assert.equal(f.captures.mcp.filter(row => row.method === 'initialize').length, 1);
  assert.equal(f.captures.mcp.filter(row => row.method === 'tools/list').length, 2);
  assert.equal(f.captures.mcp.filter(row => row.method === 'tools/call').length, 1);
  assert.equal(f.captures.mcp.filter(row => row.method === 'DELETE').length, 1);
});

test('a same-node approval resume keeps the frozen execution point despite a later live projection edit', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'complete' });
  const device = await f.connect(true, 'frozen-runtime');
  const rules = [{ tools: `${SOURCE}.${TOOL}`, decision: 'ask', reason: 'Fixture approval' }];
  async function ask(label) {
    const session = await f.run(label, device.declaration, 'connector', rules);
    const start = await until('persisted approval', () => {
      const rows = f.facts(session);
      assert.ok(!rows.some(row => row.kind === 'run.ended'), 'Run must park for approval');
      return rows.find(row => row.kind === 'approval.started');
    });
    return { session, start };
  }
  // Fault injection in this isolated DB changes the live projection only. The approval and
  // its sealed input stay genuine HTTP admissions, as in the Device approval fixtures.
  function move(session, path, value) {
    const writable = new DatabaseSync(f.dbPath);
    try {
      const changed = writable.prepare(
        "UPDATE view_agent SET config = json_set(config, ?2, ?3) WHERE session_id = ?1 AND agent_id = 'm'",
      ).run(session, path, value);
      assert.equal(changed.changes, 1);
    } finally { writable.close(); }
  }
  const authorize = ({ session, start }) => f.post('/sessions/blocks/respond', {
    session_id: session, block_id: start.value.block_id,
    response: { kind: 'approval', decision: 'approved' },
  });

  // While the Run holds its lease it resumes on its committed snapshot, not on the live
  // projection, so a later edit of the workspace row never reaches the resumed call.
  const edited = await ask('edited-projection');
  const frozen = edited.start.value.action.mcp_execution;
  assert.equal(frozen.workspace_id, 'here');
  assert.equal(frozen.workspace_cwd, f.active);
  const relocated = join(f.root, 'relocated-workspace');
  await mkdir(relocated);
  move(edited.session, '$.workspaces.list[0].path', relocated);
  assert.deepEqual(await authorize(edited), { status: 'recorded', block_id: edited.start.value.block_id });
  const rows = await terminal(f, edited.session);
  const dispatched = one(rows, 'tool.dispatched');
  assert.deepEqual(dispatched.value, { call_id: edited.start.value.call_id, block_id: edited.start.value.block_id });
  assert.equal(one(rows, 'tool.ended').value.outcome, 'completed');
  const call = f.captures.mcp.filter(row => row.method === 'tools/call').at(-1).params;
  assert.deepEqual(call._meta.workspace, { id: 'here', device: 'active-device', cwd: f.active,
    cwd_uri: deviceFileUri('active-device', f.active) },
    'the upstream still sees the frozen workspace, not the edited projection');
});

test('Engine discovers and calls an authorized STDIO MCP on the active Reverse WS Device', { timeout: 65_000 }, async t => {
  const f = await stdioFixture(t);
  const device = await f.connect(true, 'stdio-runtime');
  const workspace = { active: 'here', list: [{ id: 'here', device: device.declaration.id, path: f.active }] };
  const session = await f.run('stdio-active', device.declaration, undefined, [], undefined, false, workspace);
  const rows = await terminal(f, session);

  assert.ok(f.captures.models.length, 'accepted STDIO configuration reaches the model');
  assert.ok(f.captures.models[0].tools?.some(tool => tool.name === WIRE_TOOL),
    'the model receives the authorized STDIO tool from its active workspace');
  const ended = one(rows, 'tool.ended').value;
  assert.equal(ended.outcome, 'completed');
  const result = join(f.active, 'fixture-result');
  assert.equal(ended.message.content, result);
  const output = f.captures.models[1]?.input.find(item => item.type === 'function_call_output' && item.call_id === CALL);
  assert.equal(output?.output.replace(/^<tool-result ended_at="[^"]+" duration_ms="[^"]+">/, ''), `${result}</tool-result>`);
  const operations = f.captures.ws.filter(row => row.operation.startsWith('mcp.'));
  assert.ok(operations.every(row => row.device === 'stdio-runtime'));
  assert.ok(operations.some(row => row.operation === 'mcp.open' && row.instance));
  assert.deepEqual(operations.filter(row => row.operation === 'mcp.send').map(row => row.method), ['tools/list', 'tools/call']);
  assert.deepEqual(f.captures.mcp, []);

  const dispatched = f.captures.ws.length;
  const detail = await f.post('/v1/sessions/context', { session_id: session, agent_id: 'm' });
  assert.equal(detail.projection_status, 'available');
  assert.deepEqual(detail.wire.request.tools, f.captures.models.at(-1).tools);
  const mcpUsage = detail.wire.token_distribution.parts.find(part => part.kind === 'mcp_tools');
  assert.ok(mcpUsage.tokens_estimated > 0);
  assert.equal(f.captures.ws.length, dispatched, 'reading context does not query the Device');
});

test('fixed MCP tool discovery shares its configured budget across pages', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'complete', listPageDelay: 750 });
  const device = await f.connect(true, 'paged-list-runtime');
  const session = await f.run('paged-list', device.declaration, 'connector', [], { list_tools_s: 1.2 });
  const rows = await terminal(f, session);
  const source = one(rows, 'tools.resolved').value.sources[0];
  assert.equal(source.status, 'failed');
  assert.equal(source.reason, 'MCP_UNREACHABLE');
  assert.deepEqual(f.captures.mcp.filter(row => row.method === 'tools/list').map(row => row.params.cursor), [undefined, 'second']);
  assert.equal(f.captures.mcp.filter(row => row.method === 'tools/call').length, 0);
});

test('fixed MCP tool call uses its configured budget and cancels the original request', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'slow' });
  const device = await f.connect(true, 'staged-call-runtime');
  const session = await f.run('staged-call', device.declaration, 'connector', [], { call_tool_s: 1 });
  const ended = one(await terminal(f, session), 'tool.ended').value;
  assert.equal(ended.outcome, 'interrupted');
  assert.deepEqual([ended.error.code, ended.error.dispatch_stage, ended.error.result_certainty],
    ['MCP_UNREACHABLE', 'sent', 'unknown']);
  const calls = f.captures.mcp.filter(row => row.method === 'tools/call');
  const cancelled = f.captures.mcp.filter(row => row.method === 'notifications/cancelled');
  assert.equal(calls.length, 1);
  assert.deepEqual(cancelled.map(row => row.params.requestId), [calls[0].id]);
});

test('a timed-out fixed tool records sent/unknown and cancels its Device RPC without replay', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'hold' });
  const device = await f.connect(true, 'timed-runtime');
  const session = await f.run('timeout', device.declaration, 'connector', [], 0.5);
  const rows = await terminal(f, session);
  one(rows, 'tool.dispatched');
  const ended = one(rows, 'tool.ended').value;
  assert.equal(ended.outcome, 'interrupted');
  assert.equal(ended.interruption, 'unknown');
  assert.equal(ended.error.code, 'MCP_UNREACHABLE');
  assert.equal(ended.error.dispatch_stage, 'sent');
  assert.equal(ended.error.result_certainty, 'unknown');
  const calls = f.captures.mcp.filter(row => row.method === 'tools/call');
  const cancelled = f.captures.mcp.filter(row => row.method === 'notifications/cancelled');
  assert.equal(calls.length, 1);
  assert.equal(cancelled.length, 1);
  assert.equal(cancelled[0].params.requestId, calls[0].id);
  assert.equal(f.captures.ws.filter(row => row.method === 'tools/call').length, 1);
  assert.equal(f.captures.mcp.filter(row => row.method === 'DELETE').length, 0);
});

test('fixed pool shares stateless handshakes across Runs and isolates stateful sessions and Device bindings', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'complete' });
  const first = await f.connect(true, 'pool-first-runtime');
  const second = await f.connect(true, 'pool-second-runtime');
  async function invoke(label, device, stateful) {
    const offset = f.captures.ws.length;
    const session = await f.run(label, device.declaration, 'connector', [], 2, stateful);
    const rows = await terminal(f, session);
    assert.equal(one(rows, 'tools.resolved').value.sources[0].status, 'ok');
    assert.equal(one(rows, 'tool.ended').value.outcome, 'completed');
    const opens = f.captures.ws.slice(offset).filter(row => row.operation === 'mcp.open');
    assert.ok(opens.length >= 1);
    assert.ok(opens.every(row => row.device === device.binding.deviceId && row.instance === opens[0].instance));
    assert.ok(opens[0].instance);
    return opens[0].instance;
  }
  const shared = await invoke('stateless-one', first, false);
  assert.equal(await invoke('stateless-two', first, false), shared);
  const statefulA = await invoke('stateful-one', first, true);
  const statefulB = await invoke('stateful-two', first, true);
  const separate = await invoke('different-binding', second, false);
  assert.equal(new Set([shared, statefulA, statefulB, separate]).size, 4);
  assert.equal(f.captures.mcp.filter(row => row.method === 'initialize').length, 4);
  assert.equal(f.captures.mcp.filter(row => row.method === 'tools/list').length, 5);
  assert.equal(f.captures.mcp.filter(row => row.method === 'tools/call').length, 5);
});

test('the fixed pool isolates one binding and URL after its Runtime reconnects with a wider declared scope', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'complete' });
  // One binding, one credential, one URL and equal parameters. A Runtime instance owns exactly
  // one declared scope, so the scope and the Runtime change together on the same real binding.
  // This proves the same-binding half of TL-29; the scope alone cannot be varied in isolation.
  const device = await f.connect(true, 'domain-runtime');
  async function invoke(label, target) {
    const offset = f.captures.mcp.length;
    const session = await f.run(label, target.declaration, 'connector', [], 2, false);
    const rows = await terminal(f, session);
    assert.equal(one(rows, 'tools.resolved').value.sources[0].status, 'ok');
    assert.equal(one(rows, 'tool.ended').value.outcome, 'completed');
    const calls = f.captures.mcp.slice(offset).filter(row => row.method === 'tools/call');
    assert.equal(calls.length, 1);
    sessions.push(session);
    return calls[0].session;
  }
  const sessions = [];
  const before = await invoke('domain-before', device);
  // Replace the Runtime on the same binding: same endpoint and credential, a wider declared scope.
  const wider = await device.bridge.close().then(() =>
    f.connect(true, 'domain-runtime', device.binding.endpoint, device.credential, ['file.list']));
  assert.equal(wider.binding.endpoint, device.binding.endpoint);
  assert.equal(wider.credential, device.credential);
  assert.notEqual(wider.binding.runtimeInstanceId, device.binding.runtimeInstanceId);
  const after = await invoke('domain-after', wider);
  assert.notEqual(after, before, 'the reconnected Runtime never shares the earlier protocol session');
  assert.equal(f.captures.mcp.filter(row => row.method === 'initialize').length, 2);
  assert.equal(f.captures.mcp.filter(row => row.method === 'tools/call').length, 2);
  const journal = JSON.stringify(sessions.flatMap(session => f.facts(session)));
  assert.ok(!journal.includes('authorization_domain'), 'the Device-derived authorization domain stays out of the journal');
});

test('stopping a Run sends best-effort cancellation on the fixed Device and preserves the pool', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'hold' });
  const device = await f.connect(true, 'cancel-runtime');
  const session = await f.run('cancel', device.declaration, 'connector', [], 8);
  const call = await until('fixed upstream invocation', () => f.captures.mcp.find(row => row.method === 'tools/call'));
  const runId = one(f.facts(session), 'run.started').runId;
  assert.deepEqual(await f.post('/sessions/stop', { session_id: session, run_id: runId }),
    { status: 'accepted', run_id: runId });
  const cancelled = await until('Device cancellation', () => f.captures.mcp.find(row => row.method === 'notifications/cancelled'));
  assert.equal(cancelled.params.requestId, call.id);
  assert.equal(cancelled.session, call.session);
  assert.equal(f.captures.ws.filter(row => row.method === 'notifications/cancelled').length, 1);
  assert.equal(f.captures.ws.filter(row => row.method === 'tools/call').length, 1);
  assert.equal(f.captures.mcp.filter(row => row.method === 'DELETE').length, 0);
  const rows = await terminal(f, session);
  assert.equal(one(rows, 'tool.ended').value.interruption, 'unknown');
  assert.equal(one(rows, 'run.ended').value.outcome, 'interrupted');
});

test('a timed-out fixed call cancels only itself while its sibling in the same turn completes', { timeout: 65_000 }, async t => {
  // One model turn asks for two fixed calls on one MCP session. The upstream answers the
  // first at once and never answers the second, which times out on its own budget. The
  // Engine commits the batch's tool results together when the batch ends.
  const f = await fixture(t, { callMode: 'hold', holdItem: 'held', script: [
    { calls: [
      { tool: WIRE_TOOL, id: 'fixed-plain', args: { item: 'plain', adjustment: 0.25 } },
      { tool: WIRE_TOOL, id: 'fixed-held', args: { item: 'held', adjustment: 0.5 } },
    ] },
  ] });
  const device = await f.connect(true, 'cancel-sibling-runtime');
  const session = await f.run('cancel-sibling', device.declaration, 'connector', [], 2);
  const held = await until('held upstream invocation', () => f.captures.mcp.find(row =>
    row.method === 'tools/call' && row.params.arguments?.item === 'held'));
  const cancelled = await until('Device cancellation of the held call', () => f.captures.mcp.find(row =>
    row.method === 'notifications/cancelled'));
  assert.equal(cancelled.params.requestId, held.id, 'the cancellation addresses the held request only');
  const rows = await terminal(f, session);
  const ended = rows.filter(row => row.kind === 'tool.ended');
  assert.equal(ended.length, 2, 'both calls of the turn reach tool.ended');
  const byCall = new Map(ended.map(row => [row.value.call_id, row.value]));
  assert.equal(byCall.get('fixed-plain').outcome, 'completed', JSON.stringify(byCall.get('fixed-plain').error));
  assert.equal(byCall.get('fixed-plain').message.content, 'Fixture result');
  assert.equal(byCall.get('fixed-held').outcome, 'interrupted');
  assert.equal(byCall.get('fixed-held').interruption, 'unknown');
  assert.deepEqual([byCall.get('fixed-held').error.code, byCall.get('fixed-held').error.dispatch_stage,
    byCall.get('fixed-held').error.result_certainty], ['MCP_UNREACHABLE', 'sent', 'unknown']);
  assert.equal(f.captures.mcp.filter(row => row.method === 'tools/call').length, 2);
  assert.equal(f.captures.mcp.filter(row => row.method === 'notifications/cancelled').length, 1);
  assert.equal(f.captures.mcp.filter(row => row.method === 'DELETE').length, 0, 'the shared MCP session stays open');
  assert.equal(f.captures.mcp.filter(row => row.method === 'initialize').length, 1, 'both calls share one protocol session');
  const mcp = f.captures.mcp.map(row => row.method);
  assert.ok(mcp.indexOf('tools/call') < mcp.lastIndexOf('tools/call')
    && mcp.lastIndexOf('tools/call') < mcp.indexOf('notifications/cancelled'),
    'both calls are in flight on one session before the single cancellation');
});
