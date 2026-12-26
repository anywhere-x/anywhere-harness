// Payload shard A of the fixed-MCP suite: direct HTTP at 20 MiB.
// One channel per process, so the TL-27 byte boundary is exercised at its
// full size without sharing a process — or a queue slot — with another
// large transfer.
// @scenario fixed-mcp-unavailable-device@d5b4c6cda502d9aa
// @scenario fixed-mcp-invalid-tool-receipt@890e1bac67ae4454
// @scenario mcp-image-transport-bounds@7af5d4f789928a1e
// @scenario mcp-http-fixed-hidden-device-switch@2c3be12eae10a9ad
// @scenario mcp-http-fixed-device-pool@f69ca628ce14f6a1
// @scenario mcp-http-fixed-lifecycle-cancel@2872bfa8c7471aa2
// @scenario mcp-http-fixed-pool-isolation@69ff4218e72518c7
// @scenario mcp-model-device-selection@a5cffc398ced64ff
// @proves TL-28 TL-29 TL-30 DV-24 DV-25
// @scenario fixed-mcp-unavailable-device@d5b4c6cda502d9aa
// @scenario fixed-mcp-invalid-tool-receipt@890e1bac67ae4454
// @scenario mcp-image-transport-bounds@7af5d4f789928a1e
// @scenario mcp-http-fixed-hidden-device-switch@2c3be12eae10a9ad
// @scenario mcp-http-fixed-device-pool@f69ca628ce14f6a1
// @scenario mcp-http-fixed-lifecycle-cancel@2872bfa8c7471aa2
// @scenario mcp-http-fixed-pool-isolation@69ff4218e72518c7
// @scenario mcp-model-device-selection@a5cffc398ced64ff
// @proves TL-28 TL-29 TL-30 DV-24 DV-25

// Shard of fixed_http_mcp_reverse.test.mjs: the three payload cases, kept in
// one process so their real byte boundaries stay exactly what they were.
// @scenario fixed-mcp-unavailable-device@d5b4c6cda502d9aa
// @scenario fixed-mcp-invalid-tool-receipt@890e1bac67ae4454
// @scenario mcp-image-transport-bounds@7af5d4f789928a1e
// @scenario mcp-http-fixed-hidden-device-switch@2c3be12eae10a9ad
// @scenario mcp-http-fixed-device-pool@f69ca628ce14f6a1
// @scenario mcp-http-fixed-lifecycle-cancel@2872bfa8c7471aa2
// @scenario mcp-http-fixed-pool-isolation@69ff4218e72518c7
// @scenario mcp-model-device-selection@a5cffc398ced64ff
// @proves TL-28 TL-29 TL-30 DV-24 DV-25

// @scenario fixed-mcp-unavailable-device@d5b4c6cda502d9aa
// @scenario fixed-mcp-invalid-tool-receipt@890e1bac67ae4454
// @scenario mcp-image-transport-bounds@7af5d4f789928a1e
// @scenario mcp-http-fixed-hidden-device-switch@2c3be12eae10a9ad
// @scenario mcp-http-fixed-device-pool@f69ca628ce14f6a1
// @scenario mcp-http-fixed-lifecycle-cancel@2872bfa8c7471aa2
// @scenario mcp-http-fixed-pool-isolation@69ff4218e72518c7
// @scenario mcp-model-device-selection@a5cffc398ced64ff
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

for (const [transport, imageSizes] of [
  ['direct HTTP', [20 * MiB]],
]) {
  test(`MCP image transport preserves ${transport} at its TL-27 byte boundary`, { timeout: 90_000 }, async t => {
    const direct = transport === 'direct HTTP';
    const f = await fixture(t, { imageSizes, protocol: direct ? null : 'anywhere-v2' });
    const device = await f.connect(!direct, 'boundary-runtime');
    const session = await f.run('boundary', device.declaration, direct ? null : 'connector', [], 15, false,
      { active: 'media', list: [{ id: 'media', device: 'connector', path: device.declaration.root }] });
    // The debug binaries transfer, hash, and reread three files through the real Device.
    const rows = await terminal(f, session, 60_000);
    const result = one(rows, 'tool.ended').value;
    assert.equal(result.outcome, 'completed', JSON.stringify(result.error ?? result.message?.content));
    assert.deepEqual(result.message.attachments.map(image => image.size), imageSizes);
    for (const [index, image] of result.message.attachments.entries()) {
      const digest = createHash('sha256').update(Buffer.alloc(imageSizes[index], index + 1)).digest('hex');
      const onDisk = join(device.declaration.root, 'media', `${digest}.png`);
      assert.equal(image.path, process.platform === 'win32' ? onDisk.replaceAll('\\', '/') : onDisk);
      assert.equal(createHash('sha256').update(await readFile(image.path)).digest('hex'), digest);
    }
    const input = f.captures.models[1].input.find(item => item.role === 'user' &&
      Array.isArray(item.content) && item.content.some(part => part.type === 'input_image'));
    assert.ok(input, 'the next model request includes native image input');
    assert.deepEqual(input.content.filter(part => part.type === 'input_image').map(part =>
      createHash('sha256').update(Buffer.from(part.image_url.split(',')[1], 'base64')).digest('hex')),
    result.message.attachments.map(image => image.path.split('/').at(-1).slice(0, -4)));
  });
}

for (const [label, imageSizes] of [
  ['oversize image', [1, 20 * MiB + 1]],
  ['oversize batch', [20 * MiB, 20 * MiB, 10 * MiB + 1]],
]) {
  test(`fixed MCP rejects ${label} before its first media write`, { timeout: 65_000 }, async t => {
    const f = await fixture(t, { imageSizes });
    const device = await f.connect(true, 'oversize-runtime');
    const session = await f.run('oversize', device.declaration, 'connector', [], 15, false,
      { active: 'media', list: [{ id: 'media', device: 'connector', path: device.declaration.root }] });
    const rows = await terminal(f, session);
    const result = one(rows, 'tool.ended').value;
    assert.equal(result.error?.code, 'mcp_invalid_result');
    assert.equal(result.message?.attachments?.length ?? 0, 0);
    assert.deepEqual(await readdir(join(device.declaration.root, 'media')), []);
    assert.equal(f.captures.ws.filter(row => row.operation === 'file.write').length, 0);
  });
}
