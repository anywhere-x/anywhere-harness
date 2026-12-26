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
// @scenario mcp-package-version-path@9c918ddd277efe1e
// @proves TL-28 TL-29 TL-30 DV-24 DV-25 TL-34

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
import { execFileSync, spawn } from 'node:child_process';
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
import { crc32 } from 'node:zlib';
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
    assert.ok(!Object.hasOwn(target, 'enum'));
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
  httpSchema = SCHEMA, rewrite } = {}) {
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
    const finalText = manualCompaction && body.tool_choice === 'none'
      ? '---\nname: Fixed MCP compaction\n---\n\n## Current Goal and Progress\nFixture handoff\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone'
      : 'Fixture done';
    const reply = step
      ? (step.calls ?? [step]).map((call, output_index) =>
        ['response.output_item.done', { output_index, item: { type: 'function_call', name: call.tool,
          call_id: call.id, arguments: JSON.stringify(call.args) } }])
      : [['response.output_text.delta', { delta: finalText }]];
    const event = (type, body) => `event: ${type}\ndata: ${JSON.stringify({ type, ...body })}\n\n`;
    response.writeHead(200, { 'content-type': 'text/event-stream' });
    response.end(reply.map(item => event(...item)).join('') + event('response.completed', { response: { status: 'completed' } }));
  }, cleanup);
  if (manualCompaction) await mkdir(join(active, '.anywhere', 'compaction'), { recursive: true });
  const hidden = join(root, 'hidden');
  await mkdir(hidden);
  await mkdir(join(hidden, 'media'));
  async function connect(allowMcp, id, endpoint, credential = randomBytes(32).toString('base64url'), extraOperations = [],
    stdioCwd = stdio && !stdio.declaration.package && !stdio.declaration.source_uri ? active : hidden) {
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
      if (request.operation === 'mcp.open') {
        record.initializeTimeout = request.params.initialize_timeout_s;
        record.cwd = request.params.cwd;
        record.package = request.params.package;
      }
      if (request.operation === 'asset.unpack') {
        record.name = request.params.name;
        // Only the digest of the archive is kept, never the payload (DV-14).
        record.sentHash = createHash('sha256').update(Buffer.from(request.params.data_b64, 'base64')).digest('hex');
        record.format = request.params.format;
      }
      if (request.operation === 'file.stat') record.path = request.params.path;
      captures.ws.push(record);
      const response = await dispatch(request, transport);
      record.code = response.error?.code;
      record.state = response.state;
      record.completed = true;
      record.instance = response.result?.instance_id;
      if (request.operation === 'asset.unpack') {
        record.path = response.result?.path;
        record.contentHash = response.result?.content_hash;
      }
      if (callMode === 'lost-receipt' && record.method === 'tools/call' && captures.lostReceipt === undefined) {
        captures.lostReceipt = response.state;
        // Lose the WS receipt only after the real executor obtained the upstream result.
        await bridge.disconnect();
      }
      return rewrite ? rewrite(request, response) : response;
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
      mcps: stdio ? [stdio.declaration] : [{ name: SOURCE, transport: 'http', url: mcp + '/mcp', ...(device ? { connect_from_device: device } : {}),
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
  conflict = false, packageVersion = 'rev-1', ...options } = {}) {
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
  const packageEntry = process.platform === 'win32' ? 'server.exe' : 'server';
  const windowsShell = process.platform === 'win32'
    ? join(process.env.SystemRoot, 'System32', 'WindowsPowerShell', 'v1.0', 'powershell.exe') : undefined;
  const psString = value => "'" + value.replaceAll("'", "''") + "'";
  const windowsPeer = [
    "$ErrorActionPreference = 'Stop'",
    '$expected = ConvertFrom-Json ' + psString(JSON.stringify(STDIO_TOOL_ARGS)),
    '$offered = ConvertFrom-Json ' + psString(JSON.stringify({ tools: advertisedTools })),
    'while ($null -ne ($line = [Console]::In.ReadLine())) {',
    '  $request = ConvertFrom-Json $line',
    '  if ($null -eq $request.id) { continue }',
    '  switch ($request.method) {',
    "    'initialize' { $result = @{ protocolVersion = '2024-11-05'; capabilities = @{ tools = @{} }; serverInfo = @{ name = 'stdio-fixture'; version = '1' } } }",
    "    'tools/list' { $result = $offered }",
    "    'tools/call' {",
    '      if ($request.params.name -cne ' + psString(TOOL) + ') { exit 2 }',
    '      $actual = $request.params.arguments.PSObject.Properties',
    '      if (@($actual).Count -ne @($expected.PSObject.Properties).Count) { exit 2 }',
    '      foreach ($arg in $expected.PSObject.Properties) {',
    '        if ($actual[$arg.Name].Value -cne $arg.Value) { exit 2 }',
    '      }',
    "      $result = @{ content = @(@{ type = 'text'; text = (Join-Path (Get-Location).Path 'fixture-result') }) }",
    '    }',
    '    default { exit 2 }',
    '  }',
    "  $reply = @{ jsonrpc = '2.0'; id = $request.id; result = $result }",
    '  [Console]::Out.WriteLine(($reply | ConvertTo-Json -Depth 15 -Compress))',
    '}',
  ].join('\n');
  const command = packaged ? ['./' + packageEntry, ...(windowsShell
    ? ['-NoLogo', '-NoProfile', '-NonInteractive', '-EncodedCommand', Buffer.from(windowsPeer, 'utf16le').toString('base64')]
    : [])] : [node, '-e', program];
  const declaration = { name: SOURCE, transport: 'stdio', command,
    ...(packaged && { package: { name: 'fixture', device: 'package-source', path: '', version: packageVersion } }),
    ...(declaredTools !== undefined && { tools: declaredTools }),
    timeouts: { list_tools_s: 3, call_tool_s: 3,
      ...(initializeTimeout !== undefined && { initialize_s: initializeTimeout }) } };
  const grant = [SOURCE, command, []];
  const grants = [];
  const f = await fixture(t, { ...options, stdio: { declaration, grants } });
  if (packaged) {
    const directory = join(f.root, 'source-package');
    await mkdir(join(directory, 'empty'), { recursive: true });
    const executable = windowsShell ? await readFile(windowsShell) : Buffer.from(`#!${node}\n${program}`);
    await writeFile(join(directory, packageEntry), executable, { mode: 0o700 });
    declaration.package.path = directory;
  }
  // TL-34: a packaged launch grant covers [name, command, env_entries, version].
  const grantFor = version => createHash('sha256').update(canonicalJson(
    packaged ? [...grant, version] : grant)).digest('hex');
  grants.push(grantFor(packageVersion));
  // The Device snapshots the granted launch digests when it connects. A test
  // that bumps the version grants that launch before connecting the Devices.
  f.regrant = version => grants.push(grantFor(version));
  f.package = packaged ? declaration.package : null;
  f.packageEntry = packageEntry;
  f.stdioDeclaration = declaration;
  return f;
}

test('Engine discovers and runs fixed MCP through the declared hidden Reverse WS Device', { timeout: 65_000 }, async t => {
  const f = await fixture(t);
  const device = await f.connect(true, 'fixed-runtime');
  const session = await f.run('positive', device.declaration);
  const rows = await parked(f, session);
  modelMcpTool(f.captures.models[0], 'fixed HTTP');
  const record = one(rows, 'tools.resolved').value.sources[0];
  assert.equal(record.name, SOURCE);
  assert.equal(record.status, 'ok');
  assert.equal(record.detail.protocol, 'anywhere-v2');
  const wait = one(rows, 'wait.started');
  const blockId = wait.value.block_id;
  assert.deepEqual(wait.value.block, BLOCK);
  const operations = f.captures.ws.filter(row => row.operation.startsWith('mcp.'));
  assert.ok(operations.every(row => row.device === 'fixed-runtime'));
  assert.ok(operations.some(row => row.operation === 'mcp.open' && row.instance));
  assert.deepEqual(operations.filter(row => row.operation === 'mcp.send').map(row => row.method), ['tools/list', 'tools/call']);
  assert.deepEqual(f.captures.mcp.map(row => row.method), ['initialize', 'notifications/initialized', 'tools/list', 'tools/call']);
  const call = f.captures.mcp.at(-1).params;
  assert.equal(call.name, TOOL);
  assert.deepEqual(call.arguments, TOOL_ARGS);
  assert.deepEqual(call._meta.workspace, { id: 'here', device: 'active-device', cwd: f.active,
    cwd_uri: deviceFileUri('active-device', f.active) });
  assert.equal(call._meta.session_id, session);
  assert.equal(call._meta.run_id, wait.runId);
  const beforeRead = [f.captures.ws.length, f.captures.mcp.length];
  const { snapshot: { agents } } = await f.post('/sessions/timeline/read', { session_id: session });
  assert.deepEqual(agents.find(agent => agent.agent_id === 'm').tool_sources,
    [{ name: SOURCE, kind: 'mcp', status: 'ok', reason: '', tool_count: 1 }]);
  assert.deepEqual([f.captures.ws.length, f.captures.mcp.length], beforeRead,
    'reading the committed tool source summary performs no Device or upstream calls');
  const opening = await f.post('/sessions/timeline/read', { session_id: session });
  assert.equal(opening.snapshot.pending_blocks[0].block_id, blockId);
  const settle = expectedStatus => f.post('/sessions/blocks/respond', {
    session_id: session, block_id: blockId,
    response: { kind: 'tool_result', outcome: 'resolved', content: ANSWER },
  }, expectedStatus);
  assert.deepEqual(await settle(200), { status: 'recorded', block_id: blockId });
  assert.equal((await settle(400)).error.code, 'BLOCK_NOT_FOUND');
  const finished = await terminal(f, session);
  assert.equal(one(finished, 'run.started').runId, wait.runId);
  assert.equal(one(finished, 'run.ended').runId, wait.runId);
  assert.equal(one(finished, 'tool.ended').value.message.content, ANSWER);
  assert.equal(f.captures.models[1].input.find(item => item.call_id === CALL && item.type === 'function_call_output').output
    .replace(/^<tool-result ended_at="[^"]+" duration_ms="[^"]+">/, ''), `${ANSWER}</tool-result>`);
  assert.equal(f.captures.mcp.filter(row => row.method === 'tools/list').length, 1);
  assert.equal(f.captures.mcp.filter(row => row.method === 'tools/call').length, 1);
});

test('active manual compaction meters the fixed product MCP catalogue', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { manualCompaction: true });
  const device = await f.connect(true, 'fixed-meter-runtime');
  const { session, config } = await f.run('meter', device.declaration);
  const normal = await until('ordinary model request after MCP resolution', () => f.captures.models[0]);
  assert.deepEqual(normal.tools.map(tool => tool.name), ['Read', WIRE_TOOL]);
  assert.deepEqual(normal.tools[1].parameters, SCHEMA);
  const before = [f.captures.ws.length, f.captures.mcp.length];
  const { opening, nextUpdate } = await f.observe(session);
  assert.equal(opening.snapshot.agents[0].tool_sources[0].status, 'ok');
  assert.deepEqual(await f.post('/sessions/inputs/submit', {
    session_id: session, request_id: 'compact', input: { kind: 'compact' }, config,
  }), { status: 'accepted', request_id: 'compact' });
  f.releaseFirstModel();
  let completed;
  while (!completed) {
    const update = await nextUpdate();
    if (update.upsert_items?.some(entry => entry.kind === 'context.compaction' && entry.outcome === 'completed')) {
      completed = update.snapshot.agents[0].context_usage;
    }
  }
  assert.equal(completed.basis, 'estimate');
  assert.ok(Number.isSafeInteger(completed.used) && completed.used > 0);
  const facts = await terminal(f, session);
  assert.equal(one(facts, 'context.compaction').runId, one(facts, 'tools.resolved').runId);
  assert.equal(f.captures.models.length, 2, 'the run uses one ordinary request and one summary request');
  const reopened = await f.post('/sessions/timeline/read', { session_id: session, agent_id: 'm' });
  assert.deepEqual(reopened.snapshot.agents[0].context_usage, completed);
  const detail = await f.post('/v1/sessions/context', { session_id: session, agent_id: 'm' });
  assert.equal(detail.rev, reopened.snapshot.agents[0].rev);
  assert.deepEqual(detail.wire.request.tools, normal.tools);
  assert.equal(detail.wire.token_distribution.total_estimated, completed.used);
  assert.ok(detail.wire.token_distribution.parts.find(part => part.kind === 'mcp_tools').tokens_estimated > 0);
  assert.doesNotMatch(JSON.stringify(detail), /connection_identity|fixture-meta|annotations/);
  assert.deepEqual([f.captures.ws.length, f.captures.mcp.length], before);
});

test('fixed MCP image results publish on the workspace Device and reach the next model request', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'image' });
  const device = await f.connect(true, 'image-runtime');
  const session = await f.run('image', device.declaration, 'connector', [], 2, false,
    { active: 'media', list: [{ id: 'media', device: 'connector', path: device.declaration.root }] });
  const rows = await terminal(f, session);
  const result = one(rows, 'tool.ended').value.message;
  assert.equal(result.content, 'Fixture image');
  const bytes = Buffer.from(IMAGE, 'base64');
  const path = join(device.declaration.root, 'media', `${createHash('sha256').update(bytes).digest('hex')}.png`);
  assert.equal(result.attachments.length, 1);
  assert.deepEqual(one(rows, 'tool.ended').value.tool_state_update, { 'fixed.choose_route': { image: 'published' } });
  assert.deepEqual({ device_id: result.attachments[0].device_id, path: result.attachments[0].path,
    mime_type: result.attachments[0].mime_type, size: result.attachments[0].size },
  { device_id: 'connector', path: process.platform === 'win32' ? path.replaceAll('\\', '/') : path,
    mime_type: 'image/png', size: bytes.length });
  assert.deepEqual(await readFile(path), bytes);
  assert.ok(!JSON.stringify(rows).includes(IMAGE));
  assert.ok(JSON.stringify(f.captures.models[1].input).includes(`data:image/png;base64,${IMAGE}`));
  assert.equal(f.captures.mcp.filter(row => row.method === 'tools/call').length, 1);
});

for (const callMode of ['pure-image', 'duplicate-image', 'invalid-image', 'failed-image', 'suspended-image']) {
  test(`fixed MCP ${callMode} validates media before publication and retains its declared outcome`, { timeout: 65_000 }, async t => {
    const f = await fixture(t, { callMode });
    const device = await f.connect(true, `${callMode}-runtime`);
    const session = await f.run(callMode, device.declaration, 'connector', [], 2, false,
      { active: 'media', list: [{ id: 'media', device: 'connector', path: device.declaration.root }] });
    const rows = callMode === 'suspended-image' ? await parked(f, session) : await terminal(f, session);
    const files = await readdir(join(device.declaration.root, 'media'));
    if (callMode === 'pure-image' || callMode === 'duplicate-image') {
      const message = one(rows, 'tool.ended').value.message;
      assert.equal(message.attachments.length, callMode === 'duplicate-image' ? 2 : 1);
      assert.equal(message.content, callMode === 'pure-image' ? '' : 'Fixture image');
      assert.equal(files.length, 1);
      const writes = f.captures.ws.filter(row => row.operation === 'file.write');
      assert.equal(writes.length, message.attachments.length);
      assert.equal(new Set(writes.map(row => row.requestId)).size, 1);
      if (callMode === 'duplicate-image') {
        assert.equal(message.attachments[0].path, message.attachments[1].path);
        assert.ok(f.captures.ws.some(row => row.operation === 'file.read'));
      }
    } else {
      assert.deepEqual(files, []);
      assert.equal(f.captures.ws.filter(row => row.operation === 'file.write').length, 0);
      if (callMode === 'invalid-image') {
        assert.equal(one(rows, 'tool.ended').value.error.code, 'mcp_invalid_result');
      } else if (callMode === 'failed-image') {
        assert.equal(one(rows, 'tool.ended').value.message.content, 'Fixture image');
      } else {
        assert.deepEqual(one(rows, 'wait.started').value.block, BLOCK);
      }
    }
    assert.ok(!JSON.stringify(rows).includes(IMAGE));
  });
}

test('engine HTTP preserves its declared $device_id business parameter and publishes images through a workspace Device', { timeout: 65_000 }, async t => {
  const args = { ...TOOL_ARGS, $device_id: 'upstream-business-value' };
  const f = await fixture(t, { callMode: 'image', protocol: null, httpSchema: CONFLICT_SCHEMA,
    script: [{ tool: WIRE_TOOL, id: CALL, args }] });
  const device = await f.connect(false, 'direct-media-runtime');
  const session = await f.run('direct-image', device.declaration, null, [], 2, false,
    { active: 'media', list: [{ id: 'media', device: 'connector', path: device.declaration.root }] });
  const rows = await terminal(f, session);
  assert.ok(rows.some(row => row.kind === 'tool.ended'), JSON.stringify({
    sources: rows.filter(row => row.kind === 'tools.resolved').map(row => row.value),
    upstream: f.captures.mcp.map(row => row.method),
  }));
  modelMcpTool(f.captures.models[0], 'engine HTTP', undefined, CONFLICT_SCHEMA);
  const call = f.captures.mcp.filter(row => row.method === 'tools/call');
  assert.equal(call.length, 1);
  assert.equal(call[0].params.name, TOOL);
  assert.deepEqual(call[0].params.arguments, args);
  const message = one(rows, 'tool.ended').value.message;
  assert.equal(message.attachments[0].device_id, 'connector');
  assert.deepEqual(await readFile(message.attachments[0].path), Buffer.from(IMAGE, 'base64'));
  assert.equal(f.captures.ws.filter(row => row.operation.startsWith('mcp.')).length, 0);
});

test('unknown, host-denied, wrong credential and offline Device each leave a failed source without upstream I/O', { timeout: 65_000 }, async t => {
  const f = await fixture(t);
  const run = await f.connect(true, 'accessible-runtime');
  const denied = await f.connect(false, 'host-denied-runtime');
  const offline = await f.connect(true, 'offline-runtime');
  await offline.bridge.disconnect();
  for (const [label, declaration, reference, expected] of [
    ['unknown', run.declaration, 'missing', 'DEVICE_NOT_FOUND'],
    ['denied', denied.declaration, denied.declaration.id, 'PERMISSION_DENIED'],
    ['credential', { ...run.declaration, token: f.seal(randomBytes(32).toString('base64url')) }, run.declaration.id, 'CREDENTIAL_INVALID'],
    ['offline', offline.declaration, offline.declaration.id, 'DEVICE_UNREACHABLE'],
  ]) {
    const session = await f.run(label, declaration, reference);
    const rows = await terminal(f, session);
    const record = one(rows, 'tools.resolved').value.sources[0];
    assert.equal(record.name, SOURCE, label);
    assert.equal(record.status, 'failed', label);
    assert.equal(record.reason, expected, label);
    assert.equal(one(rows, 'run.ended').value.outcome, 'completed', label);
    assert.equal(rows.filter(row => row.kind === 'tool.dispatched' || row.kind === 'wait.started').length, 0, label);
  }
  assert.deepEqual(f.captures.mcp, []);
  assert.equal(f.captures.ws.filter(row => row.operation === 'mcp.open').length, 1, 'only the reachable authorized Device receives the request');
});

test('a fixed tool can complete after its send cutoff within its configured response budget', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'slow' });
  const device = await f.connect(true, 'slow-runtime');
  const session = await f.run('slow', device.declaration, 'connector', [], 8);
  const ended = one(await terminal(f, session), 'tool.ended').value;
  assert.equal(ended.outcome, 'completed');
  assert.equal(ended.message.content, 'Fixture result');
  assert.equal(f.captures.ws.filter(row => row.method === 'tools/call').length, 1);
});

function probeWorkspace(f, id, declaration) {
  const { endpoint, root, token, type } = declaration;
  return f.post('/v1/devices/probe', {
    authorization_context_id: 'workspace-environment', capabilities_only: true,
    workspace: { id, path: root, device: { id: declaration.id, endpoint, root, token, type } },
  });
}

test('the first model request reuses the current Device environment without contacting workspace Devices', { timeout: 30_000 }, async t => {
  const f = await fixture(t, { script: [], declaredTools: [] });
  const device = await f.connect(true, 'workspace-runtime');
  const probe = await probeWorkspace(f, 'current', device.declaration);
  assert.equal(probe.reachable, true);
  assert.ok(f.captures.ws.some(record => record.operation === 'capabilities' && record.state === 'completed'));
  const afterProbe = f.captures.ws.length;
  const cleanup = [];
  let unexpectedRequests = 0;
  const unavailable = await loopback((_request, response) => {
    unexpectedRequests++;
    response.writeHead(503).end();
  }, cleanup);
  t.after(async () => {
    for (const close of cleanup) await close();
  });
  const stalled = Array.from({ length: 8 }, (_, index) => ({
    id: `a-stalled-${index}`, type: 'http', base_url: unavailable,
    root: device.declaration.root, token: f.seal('fixture-token'),
  }));
  const workspace = {
    active: 'current',
    list: [
      ...stalled.map(({ id, root }) => ({ id, device: id, path: root })),
      { id: 'current', device: device.declaration.id, path: device.declaration.root },
    ],
  };
  const declaration = { ...device.declaration, token: f.seal(device.credential) };
  const session = await f.run('workspace-environment', declaration, null, [], 2, false, workspace, stalled);
  assert.equal(one(await terminal(f, session), 'run.ended').value.outcome, 'completed');
  const notice = f.captures.models[0].input.find(item => JSON.stringify(item).includes('## Current Workspace'));
  assert.ok(notice, 'the workspace reminder reaches the first model request');
  const context = notice.content.split('### Available Workspaces', 1)[0];
  const targetOs = process.platform === 'win32' ? 'windows' : process.platform;
  assert.ok(context.includes("OS: `" + targetOs + "`"), context);
  assert.match(context, process.platform === 'win32' ? /Shell: `[^`]*(?:powershell|pwsh)\.exe`/i : /Shell: `(?!Unspecified`)[^`]+`/);
  assert.match(context, process.platform === 'win32' ? /Shell syntax: `PowerShell:/ : /Shell syntax: `(?!Unspecified`)[^`]+`/);
  assert.equal(f.captures.ws.length, afterProbe);
  assert.equal(unexpectedRequests, 0);
});

test('a workspace Device that reconnects and is explicitly probed refreshes its environment', { timeout: 30_000 }, async t => {
  const f = await fixture(t, { callMode: 'complete', holdFirstModel: true,
    script: [{ tool: WIRE_TOOL, id: CALL, args: TOOL_ARGS }] });
  const device = await f.connect(true, 'recovering-workspace-runtime');
  const probe = async () => probeWorkspace(f, 'here', device.declaration);
  assert.equal((await probe()).reachable, true);
  await device.bridge.disconnect();
  const workspace = { active: 'here', list: [{ id: 'here', device: device.declaration.id, path: device.declaration.root }] };
  const session = await f.run('recovered-workspace', device.declaration, null, [], 2, false, workspace);
  await until('first model request while workspace Device is disconnected', () => f.captures.models.length === 1);
  assert.ok(f.captures.models[0].input.some(item => item.content?.includes?.('OS: `Unspecified`')));
  await within(device.bridge.start(), 'reconnected workspace Device');
  assert.equal((await probe()).reachable, true);
  f.releaseFirstModel();
  assert.equal(one(await terminal(f, session), 'run.ended').value.outcome, 'completed');
  assert.equal(f.captures.models.length, 2);
  const notice = f.captures.models[1].input.find(item => item.content?.includes?.('## Available Workspaces Changed'));
  assert.ok(notice, 'the model receives the recovered Device environment');
  assert.ok(notice.content.includes('OS: `' + (process.platform === 'win32' ? 'windows' : process.platform) + '`'));
  assert.match(notice.content, /Shell syntax: `(?!Unspecified`)[^`]+`/);
  assert.ok(f.captures.ws.some(record => record.operation === 'capabilities' && record.state === 'completed'));
});

for (const [transport, setup] of [['fixed HTTP', fixture], ['STDIO', stdioFixture]]) {
  for (const protocol of ['anywhere-v1', 'anywhere-v99']) {
    test(`${transport} Device handles ${protocol} on an individual MCP call`, { timeout: 65_000 }, async t => {
      const f = await setup(t, {
        protocol: null,
        callResult: { content: [], _meta: { protocol, outcome: 'suspended', block: BLOCK } },
      });
      const device = await f.connect(true, 'anywhere-runtime');
      const workspace = { active: 'here', list: [{ id: 'here', device: device.declaration.id, path: f.active }] };
      const session = await f.run('anywhere-outcome', device.declaration, undefined, [], undefined, false, workspace);

      if (protocol === 'anywhere-v1') {
        const wait = one(await parked(f, session), 'wait.started');
        assert.deepEqual(wait.value.block, BLOCK);
        const blockId = wait.value.block_id;
        const opening = await f.post('/sessions/timeline/read', { session_id: session });
        assert.equal(opening.snapshot.pending_blocks[0].block_id, blockId);
        assert.deepEqual(await f.post('/sessions/blocks/respond', {
          session_id: session, block_id: blockId,
          response: { kind: 'tool_result', outcome: 'resolved', content: ANSWER },
        }), { status: 'recorded', block_id: blockId });
      }

      const rows = await terminal(f, session);
      const start = one(rows, 'run.started');
      const end = one(rows, 'run.ended');
      const tool = one(rows, 'tool.ended');
      assert.equal(end.runId, start.runId);
      assert.equal(end.value.outcome, 'completed');
      assert.equal(tool.runId, start.runId);
      assert.equal(tool.value.call_id, CALL);
      if (protocol === 'anywhere-v1') {
        assert.equal(one(rows, 'wait.started').runId, start.runId);
        assert.equal(tool.value.outcome, 'completed');
        assert.equal(tool.value.message.content, ANSWER);
      } else {
        assert.ok(!rows.some(row => row.kind === 'wait.started'));
        assert.equal(tool.value.outcome, 'failed');
        assert.equal(tool.value.message.content, 'mcp_invalid_result');
      }
      assert.equal(one(rows, 'tools.resolved').value.sources[0].status, 'ok');
      assert.ok(f.captures.models[1].tools.some(tool => tool.name === WIRE_TOOL));
      const output = f.captures.models[1].input.find(item => item.call_id === CALL && item.type === 'function_call_output');
      assert.equal(output.output.replace(/^<tool-result ended_at="[^"]+" duration_ms="[^"]+">/, ''), `${tool.value.message.content}</tool-result>`);
      assert.deepEqual(f.captures.ws.filter(row => row.operation === 'mcp.send').map(row => row.method), ['tools/list', 'tools/call']);
    });
  }
}

for (const transport of ['fixed HTTP', 'STDIO']) {
  test(`pre-resolved ${transport} binds on approval and opens on actual dispatch`, { timeout: 65_000 }, async t => {
    const declaredTools = [{ name: TOOL, title: 'From configuration', description: 'Fixture supplied by the product',
      inputSchema: transport === 'STDIO' ? STDIO_SCHEMA : SCHEMA, annotations: { readOnlyHint: true } }];
    const options = { declaredTools, callMode: 'complete' };
    const stdio = transport === 'STDIO';
    const f = await (stdio ? stdioFixture(t, options) : fixture(t, options));
    const device = await f.connect(true, 'declared-runtime');
    const workspace = { active: 'here', list: [{ id: 'here', device: device.declaration.id, path: f.active }] };
    const rules = [{ tools: `${SOURCE}.${TOOL}`, decision: 'ask', reason: 'Fixture approval' }];
    const session = await f.run('pre-resolved', device.declaration, undefined, rules, undefined, false, workspace);
    const start = await until('persisted MCP approval', () => {
      const rows = f.facts(session);
      assert.ok(!rows.some(row => row.kind === 'run.ended'), 'Run must park for approval');
      return rows.find(row => row.kind === 'approval.started');
    });
    const source = one(f.facts(session), 'tools.resolved').value.sources[0];
    assert.equal(source.tools[0].title, 'From configuration');
    modelMcpTool(f.captures.models[0], transport, declaredTools[0].description);
    const operations = () => f.captures.ws.filter(row => row.operation === 'mcp.open' || row.operation === 'mcp.send');
    assert.deepEqual(operations(), []);
    assert.deepEqual(f.captures.mcp, []);
    assert.equal(start.value.action.mcp_execution.connection_identity.runtime_instance_id, device.binding.runtimeInstanceId);
    assert.deepEqual(await f.post('/sessions/blocks/respond', {
      session_id: session, block_id: start.value.block_id,
      response: { kind: 'approval', decision: 'approved' },
    }), { status: 'recorded', block_id: start.value.block_id });

    const ended = one(await terminal(f, session), 'tool.ended').value;
    assert.equal(ended.outcome, 'completed');
    assert.equal(ended.message.content, stdio ? join(f.active, 'fixture-result') : 'Fixture result');
    assert.deepEqual(operations().map(row => row.method ?? row.operation), ['mcp.open', 'tools/call']);
    assert.deepEqual(f.captures.mcp.map(row => row.method), stdio ? [] : ['initialize', 'notifications/initialized', 'tools/call']);
  });
}

const PACKAGE_ROOT = f => join(f.root, 'hidden', 'assets', 'mcp');
// The complete relative path the Engine declares for a program package copy
// (DV-14, TL-34): the `assets` tree, then `mcp/<name>/<version>`.
const PACKAGE_PATH = 'assets/mcp/fixture/rev-1';
// `ops` are the Device operations one Run caused (see `packagedFixture`).
const of = (ops, operation) => ops.filter(row => row.operation === operation);
const packageOpens = ops => of(ops, 'mcp.open');
const packageSyncs = ops => [...of(ops, 'asset.pack'), ...of(ops, 'asset.unpack')];

async function packagedFixture(t, { versions = ['rev-1'], version = versions[0], before, ...extra } = {}) {
  const f = await stdioFixture(t, { ...extra, packaged: true, packageVersion: version });
  // The Device snapshots the granted launch digests when it connects, so
  // every version this test will launch is granted before connecting.
  for (const version of versions.slice(1)) f.regrant(version);
  await before?.(f);
  const source = await f.connect(true, 'package-source-runtime', undefined, undefined, ['asset.pack']);
  const target = await f.connect(true, 'package-target-runtime', undefined, undefined, ['asset.unpack']);
  const workspace = { active: 'here', list: [{ id: 'here', device: target.declaration.id, path: f.active }] };
  // One Run of the packaged tool. `ops` are the Device operations this Run
  // caused, from its own discovery to its terminal fact.
  const run = async label => {
    const since = f.captures.ws.length;
    const session = await f.run(label, target.declaration, undefined, [], undefined, false, workspace,
      [{ ...source.declaration, id: 'package-source' }]);
    const rows = await terminal(f, session);
    return { session, rows, ops: f.captures.ws.slice(since) };
  };
  return { f, run, target };
}

// Every launch of a packaged STDIO MCP probes its version path first
// (TL-34). One Run opens the program twice — discovery and the tool's own
// preparation — so `ops` is asserted per Run, never as a grand total.
const devicePathSpelling = path => process.platform === 'win32' ? path.replaceAll('\\', '/') : path;
const launchedOn = (ops, expected, version) => {
  const opens = of(ops, 'mcp.open');
  assert.ok(opens.length >= 1, 'the packaged program was launched');
  for (const open of opens) {
    assert.deepEqual(open.package, { name: 'fixture', version });
    assert.equal(devicePathSpelling(open.cwd), devicePathSpelling(expected));
    assert.equal(open.state, 'completed');
    assert.equal(open.device, 'package-target-runtime');
  }
};

test('STDIO MCP copies an authorized program from another Reverse WS Device', { timeout: 65_000 }, async t => {
  const { f, run } = await packagedFixture(t);
  const { rows, ops } = await run('stdio-package');
  const resolution = one(rows, 'tools.resolved').value.sources[0];
  assert.equal(resolution.status, 'ok', JSON.stringify(resolution));
  const ended = one(rows, 'tool.ended').value;
  assert.deepEqual(of(ops, 'asset.pack').map(row => [row.device, row.state]),
    [['package-source-runtime', 'completed']]);
  // TL-34, DV-14: the Engine declares the complete relative path under the run
  // Device data root, and the copy lands on the version path it names.
  const expected = join(PACKAGE_ROOT(f), 'fixture', 'rev-1');
  assert.deepEqual(of(ops, 'asset.unpack').map(row => [row.device, row.name, row.state, row.path]),
    [['package-target-runtime', PACKAGE_PATH, 'completed', expected]]);
  // The request names no format (directory-v1 is the only archive) and the
  // receipt carries the hash of the archive that was sent.
  const [unpack] = of(ops, 'asset.unpack');
  assert.equal(unpack.format, undefined);
  assert.match(unpack.contentHash, /^[0-9a-f]{64}$/);
  assert.equal(unpack.contentHash, unpack.sentHash);
  assert.equal(ended.outcome, 'completed');
  assert.equal(ended.message.content, join(expected, 'fixture-result'));
  assert.deepEqual(await readdir(join(expected, 'empty')), []);
  // TL-34: the launch parameter and cwd carry the version path, never a content hash.
  launchedOn(ops, expected, 'rev-1');
  // The tool's own preparation probes again and reuses the copy it just made.
  assert.equal(of(ops, 'file.stat').filter(row => devicePathSpelling(row.path) === devicePathSpelling(expected)).length, 2);
  assert.deepEqual(of(ops, 'mcp.send').map(row => row.method), ['tools/list', 'tools/call']);
  assert.ok(of(ops, 'mcp.open').every(open => open.instance === of(ops, 'mcp.open')[0].instance),
    'one STDIO instance serves discovery and the call (TL-23)');
});

test('STDIO MCP reuses an existing package version path without packing or unpacking', { timeout: 65_000 }, async t => {
  const { f, run } = await packagedFixture(t);
  const expected = join(PACKAGE_ROOT(f), 'fixture', 'rev-1');
  const first = await run('stdio-package-first');
  assert.equal(one(first.rows, 'tools.resolved').value.sources[0].status, 'ok');
  assert.equal(packageSyncs(first.ops).length, 2);

  // A new session has its own discovery and STDIO instance (TL-23). The
  // version path already exists, so nothing is packed or transferred again.
  const second = await run('stdio-package-second');
  assert.equal(one(second.rows, 'tools.resolved').value.sources[0].status, 'ok');
  assert.deepEqual(packageSyncs(second.ops), [], 'no asset.pack or asset.unpack for an existing version path');
  // Each launch probed the existing directory and used it as cwd directly.
  assert.deepEqual(of(second.ops, 'file.stat').map(row => [row.path, row.state]),
    [[devicePathSpelling(expected), 'completed'], [devicePathSpelling(expected), 'completed']]);
  launchedOn(second.ops, expected, 'rev-1');
  assert.equal(of(second.ops, 'mcp.open')[0].instance, of(second.ops, 'mcp.open')[1].instance);
  assert.notEqual(of(second.ops, 'mcp.open')[0].instance, of(first.ops, 'mcp.open')[0].instance,
    'the other session does not share the STDIO instance (TL-23)');
  assert.equal(one(second.rows, 'tool.ended').value.message.content, join(expected, 'fixture-result'));
  assert.deepEqual(await readdir(join(expected, 'empty')), []);
});

test('STDIO MCP refuses a program package whose version directory is shared', { timeout: 65_000 }, async t => {
  const { f, run } = await packagedFixture(t);
  const initial = await run('private-version');
  assert.equal(one(initial.rows, 'tools.resolved').value.sources[0].status, 'ok');
  const directory = join(PACKAGE_ROOT(f), 'fixture', 'rev-1');
  if (process.platform === 'win32') {
    const icacls = join(process.env.SystemRoot, 'System32', 'icacls.exe');
    execFileSync(icacls, [directory, '/grant', '*S-1-5-32-545:RX'], { windowsHide: true, timeout: 10000 });
  } else {
    await chmod(directory, 0o755);
  }
  const next = await run('shared-version');
  const source = one(next.rows, 'tools.resolved').value.sources[0];
  assert.equal(source.status, 'failed');
  assert.equal(source.reason, 'MCP_LOCATION_FAILED');
  assert.deepEqual(of(next.ops, 'mcp.open').map(row => row.state), ['rejected']);
});

test('STDIO MCP syncs a new package version to its own path and keeps the old directory', { timeout: 65_000 }, async t => {
  const { f, run } = await packagedFixture(t, { versions: ['rev-1', 'rev-2'] });
  const first = join(PACKAGE_ROOT(f), 'fixture', 'rev-1');
  const before = await run('stdio-package-before');
  assert.equal(one(before.rows, 'tools.resolved').value.sources[0].status, 'ok');
  assert.equal(one(before.rows, 'tool.ended').value.message.content, join(first, 'fixture-result'));
  assert.deepEqual(of(before.ops, 'asset.unpack').map(row => row.name), [PACKAGE_PATH]);

  // The product bumped the version; the new path does not exist yet.
  f.package.version = 'rev-2';
  const { rows, ops } = await run('stdio-package-after');
  const resolution = one(rows, 'tools.resolved').value.sources[0];
  assert.equal(resolution.status, 'ok', JSON.stringify(resolution));
  const second = join(PACKAGE_ROOT(f), 'fixture', 'rev-2');
  assert.deepEqual(of(ops, 'asset.unpack').map(row => [row.name, row.state, row.path]),
    [[`${PACKAGE_PATH.slice(0, PACKAGE_PATH.lastIndexOf('/'))}/rev-2`, 'completed', second]]);
  assert.equal(of(ops, 'asset.pack').length, 1);
  launchedOn(ops, second, 'rev-2');
  assert.equal(one(rows, 'tool.ended').value.message.content, join(second, 'fixture-result'));
  // DV-14: the previous version directory is kept as it was.
  assert.deepEqual(await readdir(join(first, 'empty')), []);
  assert.deepEqual(await readdir(join(second, 'empty')), []);
  // DV-14: the previous version directory is kept as it was.
  assert.deepEqual(await readdir(join(first, 'empty')), []);
  assert.deepEqual(await readdir(join(second, 'empty')), []);
});

for (const [label, version] of [['an empty', ''], ['a separator-bearing', 'rev/2'], ['a dot', '.']]) {
  test(`STDIO MCP rejects a package with ${label} version at load`, { timeout: 65_000 }, async t => {
    const { rows, ops } = await (await packagedFixture(t, { version })).run('stdio-package-invalid');
    const source = one(rows, 'tools.resolved').value.sources[0];
    assert.equal(source.status, 'failed', JSON.stringify(source));
    assert.equal(source.reason, 'mcp_bad_declaration');
    assert.equal(one(rows, 'run.ended').value.outcome, 'completed');
    // An invalid declaration never reaches a Device: no probe, transfer or launch.
    assert.deepEqual(ops.filter(row =>
      row.operation.startsWith('mcp.') || row.operation.startsWith('asset.')).map(row => row.operation), []);
  });
}

test('STDIO MCP refuses an unpack receipt that does not name the package version path', { timeout: 65_000 }, async t => {
  const landed = [];
  const { f, run } = await packagedFixture(t, { rewrite: (request, response) => {
    // The Device reports a landing outside assets/mcp/<name>/<version>.
    if (request.operation === 'asset.unpack' && response.result) {
      landed.push(response.result.path);
      return { ...response, result: { ...response.result, path: '/elsewhere/package-copy' } };
    }
    return response;
  } });
  const { rows, ops } = await run('stdio-package-receipt');
  const source = one(rows, 'tools.resolved').value.sources[0];
  assert.equal(source.status, 'failed', JSON.stringify(source));
  assert.equal(source.reason, 'DEVICE_PROTOCOL_VIOLATION');
  assert.equal(source.detail.phase, 'asset.unpack');
  // The Device itself landed on the version path; the forged receipt is what
  // the engine refuses.
  assert.deepEqual(landed, [join(PACKAGE_ROOT(f), 'fixture', 'rev-1')]);
  assert.deepEqual(of(ops, 'asset.unpack').map(row => row.name), [PACKAGE_PATH]);
  // The engine never launches on a path the Device did not confirm.
  assert.deepEqual(packageOpens(ops), []);
  assert.deepEqual(of(ops, 'mcp.send'), []);
});

test('STDIO MCP refuses to launch when a file occupies the package version path', { timeout: 65_000 }, async t => {
  let occupied;
  const { f, run } = await packagedFixture(t, { before: async f => {
    occupied = join(PACKAGE_ROOT(f), 'fixture', 'rev-1');
    await mkdir(join(occupied, '..'), { recursive: true });
    await writeFile(occupied, 'not a directory');
  } });
  const { rows, ops } = await run('stdio-package-occupied');
  const source = one(rows, 'tools.resolved').value.sources[0];
  assert.equal(source.status, 'failed', JSON.stringify(source));
  assert.equal(source.reason, 'NOT_A_DIRECTORY');
  // Nothing is packed or unpacked over the occupant and nothing is launched.
  assert.deepEqual(packageSyncs(ops), []);
  assert.deepEqual(packageOpens(ops), []);
  assert.equal(await readFile(occupied, 'utf8'), 'not a directory');
});

test('STDIO MCP applies the public initialization timeout on the active Device', { timeout: 65_000 }, async t => {
  const f = await stdioFixture(t, { initializeTimeout: 1, holdInitialize: true });
  const device = await f.connect(true, 'slow-stdio-runtime');
  const workspace = { active: 'here', list: [{ id: 'here', device: device.declaration.id, path: f.active }] };
  const session = await f.run('slow-stdio', device.declaration, undefined, [], undefined, false, workspace);
  const rows = await terminal(f, session, 10_000);
  const source = one(rows, 'tools.resolved').value.sources[0];
  assert.equal(source.status, 'failed');
  assert.ok(f.captures.models.length);
  assert.ok(f.captures.models.every(request => !request.tools?.some(tool => tool.name === WIRE_TOOL)));
  const opens = f.captures.ws.filter(row => row.operation === 'mcp.open');
  assert.equal(opens.length, 1);
  assert.equal(opens[0].initializeTimeout, 1);
  assert.equal(opens[0].state, 'failed');
  assert.equal(f.captures.ws.filter(row => row.operation === 'mcp.send').length, 0);
});

test('a discovered reserved parameter rejects the entire STDIO MCP source', { timeout: 65_000 }, async t => {
  const f = await stdioFixture(t, { conflict: true, script: [] });
  const device = await f.connect(true, 'conflict-stdio-runtime');
  const workspaces = { active: 'here', list: [{ id: 'here', device: device.declaration.id, path: f.active }] };
  const session = await f.run('stdio-conflict', device.declaration, undefined, [], undefined, false, workspaces);
  const rows = await terminal(f, session);
  const source = one(rows, 'tools.resolved').value.sources[0];
  assert.equal(source.status, 'failed', JSON.stringify(source));
  assert.equal(source.reason, 'mcp_parameter_conflict');
  assert.equal(one(rows, 'run.ended').value.outcome, 'completed');
  assert.ok(f.captures.models.length > 0);
  for (const request of f.captures.models) {
    assert.ok(!request.tools?.some(tool => tool.name.startsWith(`${SOURCE}__`)));
  }
  const notice = f.captures.models[0].input.find(item =>
    typeof item.content === 'string' && item.content.includes('kind="tool_unavailable"'));
  assert.ok(notice, 'the model sees a tool source failure notice');
  assert.match(notice.content, /\$device_id/);
  assert.match(notice.content, /reserves .* device routing/i);
  assert.deepEqual(f.captures.ws.filter(row => row.operation === 'mcp.send').map(row => row.method), ['tools/list']);
  assert.equal(rows.filter(row => row.kind === 'tool.dispatched').length, 0);
});

test('STDIO MCP requires the reserved selector and the original business parameters before dispatch', { timeout: 65_000 }, async t => {
  const missingDevice = 'missing-device';
  const unknownDevice = 'unknown-device';
  const missingItem = 'missing-item';
  const f = await stdioFixture(t, { holdFirstModel: true, script: [
    { tool: WIRE_TOOL, id: missingDevice, args: STDIO_TOOL_ARGS },
    { tool: WIRE_TOOL, id: unknownDevice, args: stdioArgs('not-configured') },
    { tool: WIRE_TOOL, id: missingItem, args: { $device_id: 'destination',
      adjustment: STDIO_TOOL_ARGS.adjustment, device_id: STDIO_TOOL_ARGS.device_id } },
    { tool: WIRE_TOOL, id: CALL, args: stdioArgs('destination') },
  ] });
  const initial = await f.connect(true, 'initial-stdio-runtime');
  const targetCwd = join(f.root, 'target-workspace');
  await mkdir(targetCwd);
  const destination = await f.connect(true, 'destination-stdio-runtime', undefined, undefined, [], targetCwd);
  const second = { ...destination.declaration, id: 'destination' };
  const workspaces = { active: 'here', list: [
    { id: 'here', device: initial.declaration.id, path: f.active },
    { id: 'elsewhere', device: second.id, path: targetCwd },
  ] };
  const rules = [{ tools: `${SOURCE}.${TOOL}`, decision: 'ask', reason: 'Fixture approval' }];
  const session = await f.run('stdio-approved', initial.declaration, undefined, rules, undefined, false, workspaces, [second]);
  const mcpOperations = device => f.captures.ws.filter(row => row.device === device.binding.deviceId
    && (row.operation === 'mcp.open' || row.operation === 'mcp.send')).map(row => row.method ?? row.operation);
  const first = await until('first model after initial STDIO discovery', () => f.captures.models[0]);
  modelMcpTool(first, 'STDIO');
  assert.deepEqual(mcpOperations(initial), ['mcp.open', 'tools/list']);
  assert.deepEqual(mcpOperations(destination), [], 'discovery does not probe the other Device');
  f.releaseFirstModel();

  const start = await until('persisted STDIO approval', () => {
    const rows = f.facts(session);
    assert.ok(!rows.some(row => row.kind === 'run.ended'),
      `Run must park for approval: ${JSON.stringify(rows.filter(row => row.kind === 'tool.ended').map(row => row.value))}`);
    return rows.find(row => row.kind === 'approval.started');
  });
  assert.equal(start.value.call_id, CALL);
  const beforeApproval = f.facts(session);
  assert.deepEqual(beforeApproval.filter(row => row.kind === 'tool.ended').map(row =>
    [row.value.call_id, row.value.outcome, row.runId]), [
    [missingDevice, 'failed', start.runId], [unknownDevice, 'failed', start.runId], [missingItem, 'failed', start.runId],
  ]);
  assert.equal(beforeApproval.filter(row => row.kind === 'tool.dispatched').length, 0);
  const execution = start.value.action.mcp_execution;
  assert.equal(execution.device_id, second.id);
  assert.equal(execution.workspace_id, 'here');
  assert.equal(execution.workspace_cwd, f.active);
  assert.equal(execution.cwd, targetCwd);
  assert.equal(execution.connection_identity.runtime_instance_id, destination.binding.runtimeInstanceId);
  assert.deepEqual(mcpOperations(initial), ['mcp.open', 'tools/list']);
  assert.deepEqual(mcpOperations(destination), [], 'approval precedes opening the selected program');
  assert.deepEqual(await f.post('/sessions/blocks/respond', {
    session_id: session, block_id: start.value.block_id,
    response: { kind: 'approval', decision: 'approved' },
  }), { status: 'recorded', block_id: start.value.block_id });
  const rows = await terminal(f, session);
  const finished = rows.find(row => row.kind === 'tool.ended' && row.value.call_id === CALL);
  assert.equal(finished?.value.outcome, 'completed', JSON.stringify(finished?.value));
  assert.equal(finished.value.message.content, join(targetCwd, 'fixture-result'));
  assert.equal(finished.runId, start.runId);
  const dispatch = one(rows, 'tool.dispatched');
  assert.equal(dispatch.value.call_id, CALL);
  assert.equal(dispatch.runId, start.runId);
  assert.equal(one(rows, 'run.ended').runId, start.runId);
  assert.deepEqual(mcpOperations(initial), ['mcp.open', 'tools/list']);
  assert.deepEqual(mcpOperations(destination), ['mcp.open', 'tools/call']);
  assert.deepEqual(f.captures.mcp, []);
});

test('fixed MCP initialization shares its configured budget across both handshake requests', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'complete', handshakeDelay: 750 });
  const device = await f.connect(true, 'slow-handshake-runtime');
  const session = await f.run('slow-handshake', device.declaration, 'connector', [], { initialize_s: 1.2 });
  const source = one(await terminal(f, session), 'tools.resolved').value.sources[0];
  assert.equal(source.status, 'failed');
  assert.equal(source.reason, 'MCP_INITIALIZE_FAILED');
  assert.deepEqual(f.captures.mcp.filter(row => row.method !== 'DELETE').map(row => row.method),
    ['initialize', 'notifications/initialized']);
});

test('a lost WS reply after Device completion settles RESULT_UNKNOWN and never replays the tool', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'lost-receipt' });
  const device = await f.connect(true, 'lost-reply-runtime');
  const session = await f.run('lost-receipt', device.declaration);
  const rows = await terminal(f, session);
  const ended = one(rows, 'tool.ended').value;
  assert.equal(f.captures.lostReceipt, 'completed');
  assert.equal(ended.outcome, 'interrupted');
  assert.equal(ended.interruption, 'unknown');
  assert.deepEqual([ended.error.code, ended.error.dispatch_stage, ended.error.result_certainty], ['RESULT_UNKNOWN', 'sent', 'unknown']);
  const reconnected = await within(device.bridge.start(), 'reconnect the same Runtime');
  assert.equal(reconnected.runtimeInstanceId, device.binding.runtimeInstanceId);
  assert.notEqual(reconnected.connectionId, device.binding.connectionId);
  assert.equal(one(f.facts(session), 'tool.dispatched').runId, one(rows, 'tool.ended').runId);
  assert.equal(f.captures.mcp.filter(row => row.method === 'tools/call').length, 1);
  assert.equal(f.captures.ws.filter(row => row.method === 'tools/call').length, 1);
});

for (const callMode of ['malformed-result', 'malformed-content', 'rpc-error', 'tool-error']) {
  test(`fixed WS classifies ${callMode} after exactly one call`, { timeout: 65_000 }, async t => {
    const f = await fixture(t, { callMode });
    const device = await f.connect(true, `${callMode}-runtime`);
    const session = await f.run(callMode, device.declaration);
    const rows = await terminal(f, session);
    const dispatched = one(rows, 'tool.dispatched');
    const finished = one(rows, 'tool.ended');
    const ended = finished.value;
    assert.equal(dispatched.value.call_id, CALL);
    assert.deepEqual([finished.runId, ended.call_id], [dispatched.runId, CALL]);
    assert.equal(f.captures.mcp.filter(row => row.method === 'tools/call').length, 1);
    const ws = f.captures.ws.filter(row => row.method === 'tools/call');
    assert.equal(ws.length, 1);
    assert.equal(ws[0].state, 'completed');
    assert.equal(ws[0].code, undefined);
    if (callMode === 'tool-error') {
      assert.equal(ended.outcome, 'failed');
      assert.equal(ended.message.content, 'Fixture tool error');
      assert.equal(ended.interruption, undefined);
      assert.equal(ended.error, undefined);
    } else {
      assert.equal(ended.outcome, 'interrupted');
      assert.equal(ended.interruption, 'unknown');
      assert.equal(ended.tool_state_update, undefined);
      assert.deepEqual([ended.error.code, ended.error.dispatch_stage, ended.error.result_certainty],
        [callMode === 'rpc-error' ? 'mcp_error' : 'mcp_invalid_result', 'sent', 'unknown']);
      assert.ok(!JSON.stringify(ended).includes('Fixture protocol error'));
    }
  });
}

test('a parent and child use one fixed protocol session with separate Run catalogues', { timeout: 65_000 }, async t => {
  const f = await fixture(t, { callMode: 'complete', childUsesFixedSource: true });
  const device = await f.connect(true, 'shared-family-runtime');
  const session = await f.run('shared-family', device.declaration);
  const calls = await until('the parent and child sent their fixed tool calls', () => {
    const observed = f.captures.mcp.filter(row => row.method === 'tools/call');
    return observed.length === 2 ? observed : undefined;
  });
  const [parent, child] = calls;
  assert.equal(parent.params._meta.role, 'main');
  assert.equal(child.params._meta.role, 'subagent');
  assert.notEqual(parent.params._meta.agent_id, child.params._meta.agent_id);
  assert.notEqual(parent.params._meta.run_id, child.params._meta.run_id);
  assert.ok(calls.every(call => call.params._meta.session_id === session));
  assert.ok(parent.session);
  assert.equal(child.session, parent.session);
  const rows = await until('the parent and child Runs finished', () => {
    const rows = f.facts(session);
    const terminalIds = new Set(rows.filter(row => row.kind === 'run.ended').map(row => row.runId));
    return calls.every(call => terminalIds.has(call.params._meta.run_id)) ? rows : undefined;
  });
  for (const { params: { _meta } } of calls) {
    const run = rows.filter(row => row.runId === _meta.run_id);
    assert.equal(one(run, 'tools.resolved').value.sources.find(source => source.name === SOURCE).status, 'ok');
    assert.equal(run.filter(row => row.kind === 'tool.ended' && row.value.message.content === 'Fixture result').length, 1);
  }
  assert.equal(f.captures.mcp.filter(row => row.method === 'initialize').length, 1);
  const catalogues = rows.filter(row => row.kind === 'run.started' || row.kind === 'tools.resolved');
  assert.equal(f.captures.mcp.filter(row => row.method === 'tools/list').length, 2,
    JSON.stringify(catalogues.map(({ kind, runId }) => ({ kind, runId }))));
});

function storedExecutableZip(name, contents) {
  const filename = Buffer.from(name);
  const local = Buffer.alloc(30);
  local.writeUInt32LE(0x04034b50, 0);
  local.writeUInt16LE(20, 4);
  local.writeUInt32LE(crc32(contents), 14);
  local.writeUInt32LE(contents.length, 18);
  local.writeUInt32LE(contents.length, 22);
  local.writeUInt16LE(filename.length, 26);
  const central = Buffer.alloc(46);
  central.writeUInt32LE(0x02014b50, 0);
  central.writeUInt16LE(0x0314, 4);
  local.copy(central, 6, 4, 28);
  central.writeUInt32LE(0o100700 * 65536, 38);
  const end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50, 0);
  end.writeUInt16LE(1, 8);
  end.writeUInt16LE(1, 10);
  end.writeUInt32LE(central.length + filename.length, 12);
  end.writeUInt32LE(local.length + filename.length + contents.length, 16);
  return Buffer.concat([local, filename, contents, central, filename, end]);
}

test('STDIO MCP downloads a ZIP and runs directly from its version directory', { timeout: 65_000 }, async t => {
  const f = await stdioFixture(t, { packaged: true, packageVersion: 'v2' });
  const executable = await readFile(join(f.package.path, f.packageEntry));
  const zip = storedExecutableZip('repo-v2/' + f.packageEntry, executable);
  const cleanup = [];
  t.after(async () => { for (const close of cleanup) await close(); });
  let downloads = 0;
  const base = await loopback((request, response) => {
    assert.equal(request.url, '/program.zip');
    downloads++;
    response.writeHead(200, { 'content-type': 'application/zip' }).end(zip);
  }, cleanup);
  delete f.stdioDeclaration.package;
  Object.assign(f.stdioDeclaration, { source_uri: base + '/program.zip', version: 'v2' });
  const target = await f.connect(true, 'download-runtime', undefined, undefined, ['asset.unpack']);
  const rootUri = deviceFileUri(target.declaration.id, f.active);
  const workspace = { active: 'here', list: [{ id: 'here', root_uri: rootUri }] };
  for (const label of ['first-zip', 'reuse-zip']) {
    const session = await f.run(label, target.declaration, undefined, [], undefined, false, workspace);
    const rows = await terminal(f, session);
    const expected = join(PACKAGE_ROOT(f), SOURCE, 'v2');
    const ended = one(rows, 'tool.ended').value;
    assert.equal(ended.outcome, 'completed', JSON.stringify(ended));
    assert.equal(ended.message.content, join(expected, 'fixture-result'));
    assert.deepEqual(await readdir(expected), [f.packageEntry]);
    assert.equal(downloads, 1);
  }
  assert.equal(of(f.captures.ws, 'asset.pack').length, 0);
  assert.equal(of(f.captures.ws, 'asset.unpack').length, 1);
});
