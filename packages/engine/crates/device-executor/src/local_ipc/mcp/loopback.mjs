// macOS isolated MCP binding. The only process on the MCP wire is test_server.mjs.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

const [mode, binary, httpFixture, protocol] = process.argv.slice(2);
assert(['ipc', 'http'].includes(mode));
// Pairing is by version and nothing else (DV-26): the manifest states the protocol's version,
// and what the Device announces is compared to it. No digest of a contract is read or expected.
const { protocol_version: PROTOCOL_VERSION } = JSON.parse(await readFile(
  new URL('../../../../../../device-protocol/contracts/manifest.json', import.meta.url), 'utf8',
));
const root = await realpath(await mkdtemp(join(tmpdir(), 'rust-stdio-loopback-')));
const script = join(root, 'test_server.mjs');
const marker = join(root, 'mcp-started');
const differentCwd = join(root, 'different-cwd');
const node = await realpath(process.execPath);
const device_id = 'stdio-loopback-device';
let sequence = 0;
const requestId = () => `fixture-request-${++sequence}`;
const owned = [];
const owner = 'fixture-owner';
const launch = { root, cwd: root, owner, name: 'fixture-source', command: [node, script], env: {} };

function completed(reply) {
  assert.equal(reply.state, 'completed', JSON.stringify(reply));
  assert.equal(reply.result_certainty, 'known');
  assert.equal(Object.hasOwn(reply, 'error'), false);
  return reply.result;
}

function failed(reply, state, certainty, code) {
  assert.deepEqual([reply.state, reply.result_certainty, reply.error?.code], [state, certainty, code]);
  assert.equal(Object.hasOwn(reply, 'result'), false);
}

async function launchesFromDeclaredCwd(call) {
  // DV-48: the launch directory is declared per call; another real directory
  // of the same account launches there — the receipt resolves to it.
  const opened = completed(await call('mcp.open', { ...launch, cwd: differentCwd }));
  assert.equal(opened.resolved_cwd, differentCwd);
  assert.deepEqual(completed(await call('mcp.close_owner', { owner })), { ok: true });
}

const sendParams = (instance_id, id, method = 'echo', value = '', timeout_s = 5) => ({
  instance_id, timeout_s, message: { jsonrpc: '2.0', id, method, params: { value } },
});
const send = async (call, ...params) => completed(await call('mcp.send', sendParams(...params))).message;

function start(exe, args, env) {
  const child = spawn(exe, args, { stdio: ['pipe', 'pipe', 'pipe'], env });
  child.stderr.resume();
  const closed = once(child, 'close');
  closed.catch(() => {});
  const handle = { child, closed, stopped: false };
  owned.push(handle);
  return handle;
}

async function stop(handle, shutdown) {
  if (handle.stopped) return;
  handle.stopped = true;
  shutdown(handle.child);
  const expiry = setTimeout(() => handle.child.kill('SIGKILL'), 10_000).unref();
  try { assert.deepEqual(await handle.closed, [0, null]); }
  finally { clearTimeout(expiry); }
}

function withDeadline(promise, description) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(description)), 10_000).unref();
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

function frames(stdout) {
  const iterator = stdout[Symbol.asyncIterator]();
  let bytes = Buffer.alloc(0);
  return async () => {
    while (bytes.length < 4 || bytes.length < 4 + bytes.readUInt32BE(0)) {
      const next = await iterator.next();
      assert(!next.done, 'IPC ended before the correlated receipt');
      bytes = Buffer.concat([bytes, next.value]);
    }
    const size = bytes.readUInt32BE(0);
    assert(size > 0 && size <= 32 * 1024 * 1024);
    const message = JSON.parse(bytes.subarray(4, 4 + size));
    bytes = bytes.subarray(4 + size);
    return message;
  };
}

async function local() {
  const operations = ['mcp.open', 'mcp.send', 'mcp.close_owner'];
  const grant = createHash('sha256').update(JSON.stringify([launch.name, launch.command, []])).digest('hex');
  const auth_identity = { kind: 'agent_session', product_id: 'fixture-product',
    session_id: 'isolated-session', agent_id: 'm', authorization_context_id: null };
  const bootstrap = { device_id, namespace: `${auth_identity.product_id}/${auth_identity.session_id}`,
    cwd: root, grants: [grant] };
  const close = handle => stop(handle, child => child.stdin.end());
  const spawnLocal = config => start(binary, ['local-ipc'], {
    PATH: '/usr/bin:/bin:/usr/sbin:/sbin',
    ...(config === undefined ? {} : { ANYWHERE_LOCAL_STDIO_MCP: JSON.stringify(config) }),
  });
  async function connect(config) {
    const handle = spawnLocal(config);
    const receive = frames(handle.child.stdout);
    const ready = await withDeadline(receive(), 'missing IPC ready');
    assert.equal(ready.type, 'ready');
    assert.equal(ready.protocol_version, PROTOCOL_VERSION);
    assert.equal(ready.contract_digest, undefined);
    assert.equal(ready.request_dedupe, false);
    const runtime_instance_id = ready.runtime_instance_id;
    async function call(operation, params, identity = {}) {
      const request_id = requestId();
      const payload = Buffer.from(JSON.stringify({ protocol_version: PROTOCOL_VERSION,
        runtime_instance_id, request_id, operation, params, auth_identity, ...identity }));
      const header = Buffer.alloc(4);
      header.writeUInt32BE(payload.length);
      await new Promise((resolve, reject) => handle.child.stdin.write(Buffer.concat([header, payload]),
        error => error ? reject(error) : resolve()));
      const receipt = await withDeadline(receive(), `missing IPC response for ${operation}`);
      assert.equal(Object.hasOwn(receipt, 'device_id'), false);
      assert.deepEqual([receipt.runtime_instance_id, receipt.request_id, receipt.operation],
        [runtime_instance_id, request_id, operation]);
      return receipt;
    }
    return { handle, call, ready };
  }

  // DV-02/DV-48: every Local Run serves STDIO MCP. The host bootstrap no
  // longer gates anything — with or without it the operations are declared and
  // a verified caller opens an instance from its declared cwd.
  for (const configuration of [undefined, bootstrap]) {
    const { handle, call, ready } = await connect(configuration);
    assert.equal(Object.hasOwn(ready, 'operations'), false);
    const opened = completed(await call('mcp.open', launch));
    assert.equal(opened.resolved_cwd, root);
    assert.deepEqual(completed(await call('mcp.close_owner', { owner })), { ok: true });
    await close(handle);
  }
  // The bootstrap no longer gates the launch: neither an unknown device id
  // nor an unparsable grant list refuses start-up. The private channel selects the Runtime.
  for (const ignored of [{ ...bootstrap, device_id: 'wrong-binding' }, { ...bootstrap, grants: ['invalid'] }]) {
    const { handle, call, ready } = await connect(ignored);
    assert.equal(ready.type, 'ready');
    assert.equal(Object.hasOwn(ready, 'operations'), false);
    assert.deepEqual(completed(await call('mcp.close_owner', { owner })), { ok: true });
    await close(handle);
  }

  const { handle, call, ready } = await connect(bootstrap);
  assert.equal(Object.hasOwn(ready, 'operations'), false);
  assert.equal(Object.hasOwn(ready, 'device_id'), false);
  failed(await call('mcp.open', launch, { runtime_instance_id: 'old-runtime' }), 'rejected', 'not_executed', 'RUNTIME_INSTANCE_MISMATCH');
  failed(await call('mcp.open', { ...launch, namespace: bootstrap.namespace }), 'rejected', 'not_executed', 'INVALID_ARGUMENT');
  // The launch tuple is the caller's declaration now: a different env value
  // or extra command argument launches as declared, nothing to match against.
  assert.equal(completed(await call('mcp.open', { ...launch, env: { FIXTURE: 'changed' } })).resolved_cwd, root);
  assert.equal(completed(await call('mcp.open', { ...launch, command: [node, script, 'extra'] })).resolved_cwd, root);
  assert.deepEqual(completed(await call('mcp.close_owner', { owner })), { ok: true });
  // An http transport on the same entry is a real outbound attempt now, not
  // a capability refusal: an unreachable endpoint fails initialization.
  failed(await call('mcp.open', { transport: 'http', root, owner, name: launch.name,
    url: 'http://127.0.0.1:1', headers: {}, timeout_s: 2, stateful: true }), 'failed', 'not_executed', 'MCP_INITIALIZE_FAILED');

  await launchesFromDeclaredCwd(call);
  const opened = completed(await call('mcp.open', launch));
  const id = opened.instance_id;
  assert.equal(opened.resolved_cwd, root);
  assert.equal(await readFile(marker, 'utf8'), root);
  assert.deepEqual(opened.capabilities, { tools: {} });
  assert.equal(completed(await call('mcp.open', launch)).instance_id, id);
  const first = await send(call, id, 0);
  assert.equal(first.result.initialized, true);
  assert.equal(first.result.cwd, root);
  assert.equal(first.id, 0);
  failed(await call('mcp.send', sendParams(id, 0, 'hold', 'timed', 0.15)), 'failed', 'unknown', 'RESULT_UNKNOWN');
  const after = await send(call, id, 0);
  assert.equal(after.result.pid, first.result.pid);
  assert.notEqual(after.result.wire_id, first.result.wire_id);
  assert.deepEqual(completed(await call('mcp.close_owner', { owner: 'other-owner' })), { ok: true });
  assert.equal((await send(call, id, 0)).result.pid, first.result.pid);
  assert.deepEqual(completed(await call('mcp.close_owner', { owner })), { ok: true });
  assert.throws(() => process.kill(first.result.pid, 0), { code: 'ESRCH' });
  failed(await call('mcp.send', sendParams(id, 0)), 'rejected', 'not_executed', 'MCP_INSTANCE_NOT_FOUND');
  const next = completed(await call('mcp.open', launch)).instance_id;
  assert.notEqual(next, id);
  const live = await send(call, next, 1);
  await close(handle);
  assert.throws(() => process.kill(live.result.pid, 0), { code: 'ESRCH' });
}

async function waitUntil(check) {
  const deadline = performance.now() + 8000;
  while (performance.now() < deadline) {
    const value = await check();
    if (value) return value;
    await delay(15);
  }
  assert.fail('The synthetic child did not observe its requests');
}

async function http() {
  const { assertDeviceResponse, makeAdmissionFields, requestFingerprint } =
    await import(pathToFileURL(resolve(protocol)).href);
  const credential = randomBytes(32).toString('hex');
  const config = join(root, 'fixture-credential.sha256');
  await writeFile(config, createHash('sha256').update(credential).digest('hex'), { mode: 0o600, flag: 'wx' });
  const grant = createHash('sha256').update(JSON.stringify([launch.name, launch.command, []])).digest('hex');
  const fixture = { cwd: root, grants: [grant], product_id: 'fixture-product',
    sessions: ['fixture-session-a', 'fixture-session-b'] };
  const handle = start(httpFixture, ['--listen', '127.0.0.1:0', '--device-id', device_id,
    '--credential-sha256-file', config], {
    PATH: '/usr/bin:/bin:/usr/sbin:/sbin',
    ANYWHERE_PRIVATE_HTTP_STDIO_MCP: JSON.stringify(fixture),
  });
  const lines = createInterface({ input: handle.child.stdout });
  let address;
  try {
    const [line] = await withDeadline(Promise.race([once(lines, 'line'),
      handle.closed.then(() => assert.fail('private HTTP fixture exited before listening'))]), 'missing HTTP listener');
    address = JSON.parse(line).address;
  } finally { lines.close(); }
  assert.match(address, /^127\.0\.0\.1:[0-9]+$/);
  const base = `http://${address}`;
  const privateUrl = base + '/__private_shell_fixture';
  const identity = await (await fetch(privateUrl + '/v1/device/identity', { redirect: 'error', signal: AbortSignal.timeout(5000) })).json();
  assert.equal(identity.device_id, device_id);
  assert.equal(identity.protocol_version, PROTOCOL_VERSION);
  assert.equal(identity.contract_digest, undefined);
  const runtime_instance_id = identity.runtime_instance_id;
  async function exchange(endpoint, request) {
    const response = await fetch(endpoint + '/v1/device', { method: 'POST', redirect: 'error',
      headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(request), signal: AbortSignal.timeout(12_000) });
    assert.equal(response.status, 200);
    const receipt = await response.json();
    assertDeviceResponse(receipt);
    assert.deepEqual([receipt.device_id, receipt.runtime_instance_id, receipt.request_id, receipt.operation, receipt.request_fingerprint],
      [device_id, runtime_instance_id, request.request_id, request.operation, requestFingerprint(request)]);
    return receipt;
  }
  async function bind(session_id, agent_id) {
    const authorization = { stage: 'device_dispatch', transport: 'http',
      device_auth: { scheme: 'bearer', credential }, auth_context: { kind: 'agent_session', product_id: 'fixture-product',
        product_auth_version: '1', product_key_version: '1', session_id, agent_id } };
    const common = { protocol_version: PROTOCOL_VERSION, device_id, authorization };
    const caps = completed(await exchange(privateUrl, { ...common, request_id: requestId(), operation: 'capabilities', params: {} }));
    assert.equal(Object.hasOwn(caps, 'kind'), false);
    const admission = makeAdmissionFields(caps.admission_clock, 60_000);
    return (operation, params, options = {}) => exchange(options.public ? base : privateUrl, {
      ...common, ...admission, runtime_instance_id, request_id: requestId(), operation, params,
      ...(options.credential ? { authorization: { ...authorization,
        device_auth: { scheme: 'bearer', credential: options.credential } } } : {}),
    });
  }
  const [a, peer, other, outside] = await Promise.all([
    bind('fixture-session-a', 'm'), bind('fixture-session-a', 'sub'),
    bind('fixture-session-b', 'm'), bind('fixture-unenrolled', 'm'),
  ]);
  failed(await a('mcp.open', launch, { public: true }), 'rejected', 'not_executed', 'DEVICE_UNSUPPORTED');
  failed(await a('mcp.open', launch, { credential: 'wrong-fixture-credential' }), 'rejected', 'not_executed', 'CREDENTIAL_INVALID');
  failed(await outside('mcp.open', launch), 'rejected', 'not_executed', 'PERMISSION_DENIED');
  await launchesFromDeclaredCwd(a);
  const [first, same, separate] = (await Promise.all([a('mcp.open', launch), peer('mcp.open', launch), other('mcp.open', launch)])).map(completed);
  const id = first.instance_id;
  assert.equal(first.resolved_cwd, root);
  assert.equal(await readFile(marker, 'utf8'), root);
  assert.equal(id, same.instance_id);
  assert.notEqual(id, separate.instance_id);
  failed(await other('mcp.send', sendParams(id, 1)), 'rejected', 'not_executed', 'MCP_INSTANCE_NOT_FOUND');

  const long = send(peer, id, 1, 'hold', 'peer', 10);
  const short = a('mcp.send', sendParams(id, 1, 'hold', 'timed', 1.25));
  const both = Promise.all([long, short]);
  both.catch(() => {});
  const inspected = await waitUntil(async () => {
    const report = (await send(a, id, 'inspect', 'inspect')).result;
    return report.held.includes('peer') && report.held.includes('timed') ? report : undefined;
  });
  assert.notEqual(inspected.seen.peer, inspected.seen.timed);
  failed(await short, 'failed', 'unknown', 'RESULT_UNKNOWN');
  const after = (await send(a, id, 'inspect', 'inspect')).result;
  assert.deepEqual(after.cancelled, [inspected.seen.timed]);
  assert.deepEqual(after.held, ['peer']);
  await send(a, id, 'release', 'release');
  const [completedPeer] = await both;
  assert.equal(completedPeer.id, 1);
  assert.equal(completedPeer.result.value, 'peer');
  assert.equal(completedPeer.result.wire_id, inspected.seen.peer);
  assert.equal(completedPeer.result.initialized, true);
  assert.deepEqual(completed(await a('mcp.close_owner', { owner })), { ok: true });
  assert.throws(() => process.kill(completedPeer.result.pid, 0), { code: 'ESRCH' });
  assert.equal((await send(other, separate.instance_id, 'separate')).id, 'separate');
  await stop(handle, child => child.kill('SIGTERM'));
}

try {
  const server = await readFile(new URL('./test_server.mjs', import.meta.url), 'utf8');
  await writeFile(script, [
    "import { writeFileSync } from 'node:fs';",
    "writeFileSync(new URL('./mcp-started', import.meta.url), process.cwd());",
    server,
  ].join('\n'));
  await mkdir(differentCwd);
  await (mode === 'ipc' ? local() : http());
  console.log(`synthetic STDIO MCP ${mode} loopback passed`);
} finally {
  try {
    await Promise.all(owned.map(handle => stop(handle,
      child => mode === 'ipc' ? child.stdin.end() : child.kill('SIGTERM'))));
  } finally { await rm(root, { recursive: true, force: true }); }
}
