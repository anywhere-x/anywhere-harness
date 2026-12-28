// Drive the actual Rust IPC bindings and a synthetic HTTP MCP listener.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, readFile, realpath, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as interval } from 'node:timers/promises';

const [mode, binary] = process.argv.slice(2);
assert(['local', 'local-baseline', 'reverse'].includes(mode));
// Pairing is by version and nothing else (DV-26): the manifest states the
// protocol's version, and every request carries that number, never a literal
// that can go stale when it moves.
const { protocol_version: PROTOCOL_VERSION } = JSON.parse(await readFile(
  new URL('../../../../../../device-protocol/contracts/manifest.json', import.meta.url), 'utf8',
));
const root = await realpath(await mkdtemp(join(tmpdir(), 'fixed-mcp-loopback-')));
const device_id = 'fixed-mcp-fixture';
const product_id = 'mcp-fixture-product';
const credential = 'synthetic-device-authority';
const upstream = 'synthetic-upstream-authority';
const events = [];
let nextSession = 0;
const held = new Map();
const server = createServer(async (request, response) => {
  const headers = request.headers;
  const session = headers['mcp-session-id'];
  const record = { session, version: headers['mcp-protocol-version'], method: request.method,
    authorized: headers['x-fixture-upstream'] === upstream, path: request.url };
  if (request.method === 'DELETE') {
    events.push(record);
    response.writeHead(405).end();
    return;
  }
  assert.equal(request.method, 'POST');
  let data = '';
  for await (const part of request) data += part;
  const message = JSON.parse(data);
  events.push({ ...record, message });
  if (message.method === 'notifications/cancelled') {
    held.get(message.params.requestId)?.destroy();
    held.delete(message.params.requestId);
    response.writeHead(202).end();
    return;
  }
  if (!Object.hasOwn(message, 'id')) {
    response.writeHead(202).end();
    return;
  }
  const reply = result => JSON.stringify({ jsonrpc: '2.0', id: message.id, result });
  switch (message.method) {
    case 'initialize': {
      const id = `fixture-session-${++nextSession}`;
      response.writeHead(200, { 'content-type': 'application/json', 'mcp-session-id': id });
      response.end(reply({ protocolVersion: '2025-06-18', capabilities: { tools: {}, prompts: {}, resources: {} } }));
      break;
    }
    case 'tools/list':
      response.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8' });
      response.write(': synthetic heartbeat\r\n\r\n');
      response.write('data: {"jsonrpc":"2.0","method":"notifications/message"}\n\n');
      response.write('data: ' + reply({ tools: [{ name: 'fixture-tool' }] }) + '\r\n\r\n');
      // A matching response ends the Device request even if the SSE stays open.
      break;
    case 'resources/list':
      response.writeHead(200, { 'content-type': 'application/json' }).end(reply({ resources: [] }));
      break;
    case 'prompts/list':
      response.writeHead(200, { 'content-type': 'application/json' }).end(reply({ prompts: [] }));
      break;
    default:
      if (message.params?.hold) { held.set(message.id, response); return; }
      if (message.params?.oversize) {
        // TL-27 permits up to 72 MiB for tools/call. The announced size
        // exceeds that limit without allocating or sending a large body.
        response.writeHead(200, { 'content-type': 'application/json', 'content-length': 72 * 1024 * 1024 + 1 });
        response.flushHeaders();
        return;
      }
      if (message.params?.disconnect) { request.socket.destroy(); return; }
      if (message.params?.redirect) { response.writeHead(302, { location: '/unexpected-retry' }).end(); return; }
      response.writeHead(200, { 'content-type': 'application/json' }).end(reply({ label: message.params?.label }));
  }
});
server.listen(0, '127.0.0.1');
await once(server, 'listening');
const endpoint = `http://127.0.0.1:${server.address().port}/fixed-mcp`;
const windows = process.platform === 'win32';
const system = windows ? join(process.env.SystemRoot, 'System32') : undefined;
const env = windows ? {
  SystemRoot: process.env.SystemRoot,
  USERPROFILE: process.env.USERPROFILE,
  TEMP: root,
  TMP: root,
  PATH: system,
} : { PATH: '/usr/bin:/bin:/usr/sbin:/sbin' };
const exitBeforeInit = windows ? [await realpath(join(system, 'cmd.exe')), '/d', '/c', 'exit 1'] : ['/usr/bin/false'];
const scope = ['capabilities', 'mcp.open', 'mcp.send', 'mcp.close_owner'];
const digest = value => createHash('sha256').update(value).digest('hex');
if (mode !== 'reverse') env.ANYWHERE_LOCAL_STDIO_MCP = JSON.stringify({
  device_id, namespace: 'trusted-local-fixture', cwd: root,
});
const child = spawn(binary, mode === 'reverse' ? ['reverse-ipc'] : ['local-ipc'],
  { env, stdio: ['pipe', 'pipe', 'pipe'] });
let stderr = '';
child.stderr.setEncoding('utf8').on('data', chunk => {
  stderr = (stderr + chunk).slice(-4096);
});
child.stdin.on('error', () => {});
const exited = once(child, 'close');
const pending = new Map();
let ready;
let startupResolve;
const startup = new Promise(resolve => { startupResolve = resolve; });
let received = Buffer.alloc(0);
child.stdout.on('data', chunk => {
  received = Buffer.concat([received, chunk]);
  while (received.length >= 4 && received.length >= 4 + received.readUInt32BE(0)) {
    const len = received.readUInt32BE(0);
    const message = JSON.parse(received.subarray(4, 4 + len));
    received = received.subarray(4 + len);
    if (message.type === 'ready') startupResolve(message);
    else {
      const id = message.id ?? message.request_id;
      assert(pending.has(id), 'every reply must identify a pending request');
      pending.get(id)(message);
      pending.delete(id);
    }
  }
});
function limit(promise) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error('Timed out waiting for synthetic MCP fixture')), 12000).unref();
  });
  return Promise.race([promise, timeout, exited.then(() => assert.fail('Device exited before its fixture receipt'))])
    .finally(() => clearTimeout(timer));
}
function frame(id, value) {
  const body = Buffer.from(JSON.stringify(value));
  const length = Buffer.alloc(4);
  length.writeUInt32BE(body.length);
  const result = new Promise(resolve => { pending.set(id, resolve); });
  child.stdin.write(Buffer.concat([length, body]));
  return limit(result);
}
const jsonRpc = (id, method = 'tools/call', params = {}) => ({ jsonrpc: '2.0', id, method, params });
const params = (owner = 'fixture-owner', extra = {}) => ({ transport: 'http', root, owner, name: 'fixture-source',
  url: endpoint, headers: { 'x-fixture-upstream': upstream }, timeout_s: 4, stateful: false, ...extra });
function completed(result) {
  assert.equal(result.state, 'completed', JSON.stringify(result.error ?? {}));
  assert.equal(result.result_certainty, 'known');
  assert(!JSON.stringify(result).includes(upstream), 'Device receipt must not project upstream credentials');
  return result.result;
}
function fault(result, certainty, code) {
  assert.equal(result.result_certainty, certainty, JSON.stringify(result));
  assert.equal(result.error?.code, code, JSON.stringify(result));
  assert(!JSON.stringify(result).includes(upstream), 'Device error must redact upstream credentials');
}
function dispatch(operation, params, binding = {}, override = {}) {
  const request_id = randomUUID();
  const request = { protocol_version: PROTOCOL_VERSION, ...(mode === 'reverse' ? { device_id } : {}), request_id,
    operation, params, ...(ready?.runtime_instance_id ? { runtime_instance_id: ready.runtime_instance_id } : {}), ...binding, ...override };
  if (mode !== 'reverse') {
    request.auth_identity = {
      kind: 'agent_session', product_id, session_id: 'session-one',
      agent_id: 'main', authorization_context_id: null,
    };
    return frame(request_id, request);
  }
  const id = randomUUID();
  return frame(id, { id, method: 'dispatch', params: request }).then(reply => {
    assert(!reply.error, JSON.stringify(reply.error));
    assert.equal(reply.result.request_id, request_id);
    assert.equal(reply.result.device_id, device_id);
    assert.equal(reply.result.operation, operation);
    assert.match(reply.result.request_fingerprint, /^[a-f0-9]{64}$/);
    return reply.result;
  });
}
async function bind(session_id, agent_id = 'main', directContext) {
  const product = { product_id, product_auth_version: '1', product_key_version: '1' };
  const auth_context = directContext === undefined
    ? { kind: 'agent_session', ...product, session_id, agent_id }
    : { kind: 'direct_device', ...product, authorization_context_id: directContext };
  const authorization = { stage: 'device_dispatch', transport: 'ws', auth_context,
    device_auth: { scheme: 'bearer', credential } };
  const caps = completed(await dispatch('capabilities', {}, { authorization }));
  assert.equal(Object.hasOwn(caps, 'kind'), false);
  const sample = caps.admission_clock;
  const admission = { admission_clock_id: sample.clock_id, admission_sample_id: sample.sample_id,
    admission_deadline_at: new Date(Date.parse(sample.device_sent_at) + 60_000).toISOString() };
  return (operation, params, changes) => dispatch(operation, params, { authorization, ...admission }, changes);
}
const send = (call, instance_id, message, timeout_s = 3) => call('mcp.send', { instance_id, message, timeout_s });
const openedCount = () => events.filter(e => e.message?.method === 'initialize').length;
async function observed(predicate) {
  const deadline = performance.now() + 5000;
  for (;;) {
    const event = events.find(predicate);
    if (event) return event;
    assert(performance.now() < deadline, 'synthetic upstream never received the expected request');
    await interval(10);
  }
}

async function exerciseMcp() {
  let call = dispatch, peer, other;
  if (mode === 'reverse') {
    const id = randomUUID();
    const init = await frame(id, { id, method: 'initialize', params: { ipc_version: 3, device_id,
      credential_sha256: digest(credential), operations: scope,
      run: { enable_pty: false, allow_unsandboxed: false, allow_http_mcp: true, stdio_cwd: root } } });
    assert(!init.error, JSON.stringify(init.error));
    assert.deepEqual(Object.keys(init.result).sort(), ['identity', 'ipc_version']);
    assert.equal(init.result.ipc_version, 3);
    ready = init.result.identity;
    [call, peer, other] = await Promise.all([bind('session-one'), bind('session-one', 'sub'), bind('session-two')]);
  } else {
    ready = await limit(startup);
    assert.equal(Object.hasOwn(ready, 'operations'), false);
  }
  if (mode === 'local-baseline') {
    // The grant list is gone (DV-48); nothing host-side gates the HTTP
    // transport any more. What the baseline mode still proves is that the
    // same caller reaches the same fixed pool without any extra enable flag:
    // the stateless open completes exactly as the full local mode.
    const stateless = completed(await call('mcp.open', params()));
    assert.equal(stateless.transport, 'http');
    assert.deepEqual(stateless.capabilities, { tools: {}, prompts: {}, resources: {} });
    return;
  }
  // DV-48: the launch tuple is the caller's declaration. The local program is
  // allowed to start and immediately exits, failing initialization.
  {
    const receipt = await call('mcp.open', { owner: 'fixture-stdio', name: 'fixture-stdio', root, cwd: root,
      command: exitBeforeInit, env: {} });
    assert.equal(receipt.state, 'failed', JSON.stringify(receipt));
    // The process dies before any reply: whether the failure could be
    // confirmed depends on the read racing the exit, so either code is the
    // honest outcome of a launch that never initialized.
    assert.ok(['MCP_INITIALIZE_FAILED', 'RESULT_UNKNOWN'].includes(receipt.error.code),
      `unexpected failure code ${receipt.error.code}`);
  }

  const stateless = completed(await call('mcp.open', params()));
  const id = stateless.instance_id;
  assert.deepEqual(Object.keys(stateless).sort(), ['capabilities', 'instance_id', 'transport']);
  assert.equal(stateless.transport, 'http');
  assert.deepEqual(stateless.capabilities, { tools: {}, prompts: {}, resources: {} });
  assert.equal(completed(await (other ?? call)('mcp.open', params('another-owner', {
    name: 'renamed', root: join(root, 'different-root'), headers: { 'X-FIXTURE-UPSTREAM': upstream },
  }))).instance_id, id);
  assert.equal(openedCount(), 1);
  assert.deepEqual(completed(await send(call, id, jsonRpc(1, 'tools/list'))).message.result, { tools: [{ name: 'fixture-tool' }] });
  assert.deepEqual(completed(await send(call, id, jsonRpc(2, 'resources/list'))).message.result, { resources: [] });
  assert.deepEqual(completed(await send(call, id, jsonRpc(3, 'prompts/list'))).message.result, { prompts: [] });
  assert.equal(completed(await send(call, id, jsonRpc(4, 'tools/call', { label: 'okay' }))).message.result.label, 'okay');
  for (const event of events.filter(e => e.message?.method !== 'initialize')) {
    assert(event.authorized);
    assert.equal(event.session, 'fixture-session-1');
    assert.equal(event.version, '2025-06-18');
  }
  fault(await call('mcp.open', params('fixture-owner', { headers: { 'Mcp-Session-Id': 'spoof' } })), 'not_executed', 'INVALID_ARGUMENT');
  fault(await call('mcp.open', { ...params(), cwd: root }), 'not_executed', 'INVALID_ARGUMENT');
  assert.equal(openedCount(), 1);
  const changedHeaders = completed(await call('mcp.open', params('fixture-owner', {
    headers: { 'x-fixture-upstream': upstream, 'x-fixture-extra': 'different-effective-header' },
  }))).instance_id;
  const changedTimeout = completed(await call('mcp.open', params('fixture-owner', { timeout_s: 3 }))).instance_id;
  assert.equal(new Set([id, changedHeaders, changedTimeout]).size, 3);

  const heldCall = send(call, id, jsonRpc('visible-id', 'tools/call', { hold: true }), mode === 'reverse' ? 3 : 0.15);
  const physical = await observed(e => e.message?.params?.hold);
  if (mode === 'reverse') {
    const cancel = { jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 'visible-id' } };
    assert.equal(completed(await send(other, id, cancel)).message, null);
    assert(!events.some(e => e.message?.method === cancel.method));
    assert.equal(completed(await send(peer, id, cancel)).message, null);
  }
  fault(await heldCall, 'unknown', 'MCP_UNREACHABLE');
  const cancel = await observed(e => e.message?.method === 'notifications/cancelled');
  assert.equal(cancel.message.params.requestId, physical.message.id);
  assert.notEqual(physical.message.id, 'visible-id');
  assert.equal(cancel.session, physical.session);
  assert.equal(cancel.version, physical.version);
  assert(cancel.authorized);
  assert(!events.some(e => e.method === 'DELETE'));
  assert.equal(completed(await send(call, id, jsonRpc('after'))).message.id, 'after');

  if (mode === 'reverse') {
    const stateful = params('fixture-owner', { stateful: true });
    const [one, same] = (await Promise.all([call('mcp.open', stateful), peer('mcp.open', stateful)])).map(completed);
    assert.equal(one.instance_id, same.instance_id);
    const distinct = completed(await other('mcp.open', stateful));
    assert.notEqual(one.instance_id, distinct.instance_id);
    fault(await send(other, one.instance_id, jsonRpc('foreign')), 'not_executed', 'MCP_INSTANCE_NOT_FOUND');
    completed(await other('mcp.close_owner', { owner: stateful.owner }));
    assert.equal(completed(await send(call, one.instance_id, jsonRpc('still-here'))).message.id, 'still-here');
    await call('mcp.close_owner', { owner: stateful.owner }).then(completed);
    fault(await send(call, one.instance_id, jsonRpc('closed')), 'not_executed', 'MCP_INSTANCE_NOT_FOUND');
    const directA = await bind(undefined, undefined, 'direct-a');
    const directB = await bind(undefined, undefined, 'direct-b');
    const directId = completed(await directA('mcp.open', params())).instance_id;
    assert.notEqual(directId, id);
    fault(await send(directB, directId, jsonRpc('foreign-domain')), 'not_executed', 'MCP_INSTANCE_NOT_FOUND');
    fault(await call('mcp.send', { instance_id: id, message: jsonRpc('replaced-runtime'), timeout_s: 2 },
      { runtime_instance_id: 'replacement' }), 'not_executed', 'RUNTIME_INSTANCE_MISMATCH');
  }
  // A consumer cannot destroy a stateless connection borrowed by its peers.
  completed(await call('mcp.close_owner', { owner: 'http-stateless' }));
  assert.equal(completed(await send(call, id, jsonRpc('stateless-peer'))).message.id, 'stateless-peer');
  fault(await send(call, id, jsonRpc('bounded', 'tools/call', { oversize: true })), 'unknown', 'MCP_INVALID_RESPONSE');
  fault(await send(call, id, jsonRpc('old')), 'not_executed', 'MCP_INSTANCE_NOT_FOUND');
  const next = completed(await call('mcp.open', params())).instance_id;
  assert.notEqual(next, id);
  fault(await send(call, next, jsonRpc('once', 'tools/call', { disconnect: true })), 'unknown', 'MCP_UNREACHABLE');
  assert.equal(events.filter(e => e.message?.params?.disconnect).length, 1);
  const redirected = completed(await call('mcp.open', params())).instance_id;
  fault(await send(call, redirected, jsonRpc('redirect', 'tools/call', { redirect: true })), 'unknown', 'MCP_UNREACHABLE');
  assert(events.every(e => e.path === '/fixed-mcp'));
  const last = completed(await call('mcp.open', params())).instance_id;
  assert.equal(new Set([redirected, next, last]).size, 3);
  const alive = await send(call, last, jsonRpc('shutdown')).then(completed);
  assert.equal(alive.message.id, 'shutdown');
}

try {
  await exerciseMcp();
  child.stdin.end();
  const kill = setTimeout(() => child.kill('SIGKILL'), 10000).unref();
  try { assert.deepEqual(await exited, [0, null], stderr); } finally { clearTimeout(kill); }
  // baseline opened one fixed pool entry like every other mode; the DELETE
  // assertions below cover it the same way.
  const deletions = events.filter(e => e.method === 'DELETE');
  assert.equal(deletions.length, openedCount());
  assert(deletions.every(e => e.authorized && e.version === '2025-06-18' && e.path === '/fixed-mcp'));
  assert(deletions.every(e => e.session && deletions.filter(item => item.session === e.session).length === 1));
  console.log(`fixed HTTP MCP ${mode} loopback passed`);
} finally {
  child.stdin.end();
  const kill = setTimeout(() => child.kill('SIGKILL'), 10000).unref();
  await exited.catch(() => {});
  clearTimeout(kill);
  server.closeAllConnections();
  await new Promise(resolve => server.close(resolve));
  await rm(root, { recursive: true, force: true });
}
