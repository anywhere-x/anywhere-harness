// @proves DE-01 DE-04 DE-06 DV-35
// @scenario device-connector-observation-auth@5747b7852f070380
// These cases exercise the SDK reverse WebSocket connector and its private IPC with the Rust Device.
import test from 'node:test';
import assert from 'node:assert/strict';
import childProcess from 'node:child_process';
import { createServer } from 'node:http';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { realpathSync, symlinkSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { createRustReverseDevice, IpcError } from '../dist/index.js';
import { ReverseDeviceConnector } from '../dist/reverse-device.js';
import { PrivateRpc } from '../dist/reverse-ipc.js';
import { DEVICE_OPERATION_GRANTS, DEVICE_PROTOCOL_VERSION, DEVICE_REVERSE_IPC_VERSION, canonicalJson, requestFingerprint } from '@anywhere-x/device-protocol';
import { auth, binary, credential, endpoint, fixture, product, requestClient } from './reverse-device-fixture.mjs';

// Start the fixture through Node on every host. The SDK still exchanges
// framed IPC through real inherited pipes and launches real Rust subprocesses.
function useScriptedExecutable(t, executablePath) {
  const spawn = childProcess.spawn;
  const fixture = t.mock.method(childProcess, 'spawn', (file, args, options) => {
    if (file === executablePath) return spawn(process.execPath, [executablePath, ...args], options);
    return spawn(file, args, options);
  });
  syncBuiltinESMExports();
  return () => {
    fixture.mock.restore();
    syncBuiltinESMExports();
  };
}
// @proves DV-28 DV-29 DV-31 DV-33 DV-34 DE-02 DE-04
// @scenario device-file-primitives@2d536c4df0d7bbfa
test('Rust reverse Device preserves WS admission, result pairing and identity across reconnects', { timeout: 30000 }, async () => {
  assert.equal(typeof createRustReverseDevice, 'function');
    const base = { executablePath: binary };
  const f = await fixture({}, ({ scope, ...options }) => createRustReverseDevice({ ...options, ...base,
    scope: { ...scope, operations: scope.operations.filter(operation => operation !== 'file.delete') } }));
  try {
    const starting = f.owner.start();
    const { peer, hello } = await f.connect();
    const connection = await starting;
    const identity = await f.owner.identity();
    assert.equal(hello.device_id, identity.device_id);
    assert.equal(connection.runtimeInstanceId, identity.runtime_instance_id);
    assert.equal(f.saved.length, 1);

    const client = await requestClient(peer, identity);
    assert.equal(Object.hasOwn(client.caps, 'kind'), false);
    assert(!Object.hasOwn(client.caps, 'extensions'));
    assert.equal(client.caps.file_create_new, true);
    const filename = path.join(f.root, 'rust.bin');
    const bytes = Buffer.from([0, 255, 19, 9]);
    const write = client.request('file.write', { root: f.root, path: 'rust.bin', data_b64: bytes.toString('base64'), create_new: true });
    const rejected = async (fields, code) => {
      const request = { ...structuredClone(write), request_id: randomUUID(), ...fields };
      const { body } = await peer.call('/v1/device', request);
      assert.equal(body?.request_fingerprint, requestFingerprint(request));
      assert.equal(body?.state, 'rejected');
      assert.equal(body.error.code, code);
      assert.equal(body.result_certainty, 'not_executed');
    };
    const wrongBearer = auth(); wrongBearer.device_auth.credential = 'synthetic-rejected-bearer';
    const wrongProduct = auth(); wrongProduct.auth_context.product_id = 'unrelated-product';
    const wrongContext = auth(); wrongContext.auth_context.authorization_context_id = 'other-owner-context';
    const wrongLane = auth(); wrongLane.transport = 'http';
    const local = { stage: 'local_dispatch', transport: 'local', auth_context: auth().auth_context,
      device_auth: { scheme: 'local_process', host_binding_id: 'not-a-host-capability' } };
    await rejected({ authorization: wrongBearer }, 'CREDENTIAL_INVALID');
    // A different product cannot borrow the original caller's admission sample.
    await rejected({ authorization: wrongProduct }, 'ADMISSION_CLOCK_UNVERIFIABLE');
    await rejected({ authorization: wrongContext }, 'ADMISSION_CLOCK_UNVERIFIABLE');
    await rejected({ authorization: wrongLane }, 'CREDENTIAL_INVALID');
    await rejected({ authorization: local }, 'CREDENTIAL_INVALID');
    await rejected({ runtime_instance_id: 'previous-runtime' }, 'RUNTIME_INSTANCE_MISMATCH');
    assert.deepEqual(await readdir(f.root), []);
    const { body: written } = await peer.call('/v1/device', write);
    assert.equal(written.state, 'completed');
    assert.equal(written.request_fingerprint, requestFingerprint(write));
    assert.deepEqual(await readFile(filename), bytes);
    const { body: metadata } = await client.call('file.stat', { root: f.root, path: 'rust.bin' });
    assert.equal(metadata.state, 'completed');
    assert.equal(metadata.result.size, bytes.length);
    assert.equal((await client.call('exec', { root: f.root, file_mutation: { action: 'delete', path: 'rust.bin' } })).body.error.code, 'PERMISSION_DENIED');
    const command = { root: f.root, cwd: f.root, command: 'exit 0', timeout_ms: 5000,
      max_output_bytes: 0, background_on_budget: false, policy: { apply_sandbox: false, outside_sandbox: false } };
    await rejected({ operation: 'exec', params: command, authorization: wrongBearer }, 'CREDENTIAL_INVALID');
    const executed = (await client.call('exec', command)).body;
    assert.equal(executed.state, 'completed');
    assert.equal(executed.result.exit_code, 0);

    await f.owner.disconnect();
    await peer.closed.promise;
    assert.equal(f.owner.connection(), undefined);
    assert.deepEqual(await f.owner.identity(), identity);
    const restarting = f.owner.start();
    const second = await f.connect(2);
    await restarting;
    assert.equal(second.hello.endpoint, connection.endpoint);
    assert.equal(second.hello.runtime_instance_id, identity.runtime_instance_id);
    assert.equal(second.hello.token, 'fresh-product-jwt-2');
    const read = client.request('file.read', { root: f.root, path: 'rust.bin', offset: 0, length: bytes.length });
    const { body: readResult } = await second.peer.call('/v1/device', read);
    assert.equal(readResult.state, 'completed');
    assert.equal(readResult.request_fingerprint, requestFingerprint(read));
    assert.equal(readResult.result.data_b64, bytes.toString('base64'));
  } finally { await f.close(); }
});

// @scenario device-endpoint-preserve-address@a5f3b306330f12bb
for (const restored of [false, true]) {
  test(`WS refuses a changed endpoint before publishing readiness (${restored ? 'restart' : 'reconnect'})`,
    { timeout: 30_000 }, async () => {
      const f = await fixture(restored ? { endpoint } : {});
      try {
        if (!restored) {
          const start = f.owner.start();
          await f.connect();
          assert.equal((await start).endpoint, endpoint);
          await f.owner.disconnect();
        }
        const start = f.owner.start();
        const peer = await f.connections.next();
        assert.equal((await peer.messages.next()).endpoint, endpoint);
        peer.connected(2, 'dep_' + 'x'.repeat(32));
        await assert.rejects(start, { code: 'DEVICE_PROTOCOL_VIOLATION' });
        assert.equal(f.owner.connection(), undefined);
        assert.deepEqual(f.saved.map(value => value.endpoint), restored ? [] : [endpoint]);
        await assert.rejects(f.owner.start(), { code: 'DEVICE_PROTOCOL_VIOLATION' });
        assert.equal(f.tokenCalls(), restored ? 1 : 2);
      } finally { await f.close(); }
    });
}

test('Rust reverse replacement retains stable device and endpoint while fencing the old bearer and Runtime', { timeout: 30000 }, async () => {
    const makeOwner = options => createRustReverseDevice({ ...options, executablePath: binary });
  const first = await fixture({}, makeOwner);
  let oldIdentity, oldCredentialRecord;
  try {
    const starting = first.owner.start();
    const { peer } = await first.connect();
    await starting;
    oldIdentity = await first.owner.identity();
    ({ credential_record: oldCredentialRecord } = (await requestClient(peer, oldIdentity)).caps);
  } finally { await first.close(); }
  await assert.rejects(first.owner.identity(), { code: 'DEVICE_UNAVAILABLE' });

  const replacementBearer = `fixture-${randomUUID()}`;
  const second = await fixture({ credential: replacementBearer, endpoint }, makeOwner);
  try {
    const starting = second.owner.start();
    const { peer, hello } = await second.connect(2);
    await starting;
    const identity = await second.owner.identity();
    assert.equal(hello.endpoint, endpoint);
    assert.equal(identity.device_id, oldIdentity.device_id);
    assert.notEqual(identity.runtime_instance_id, oldIdentity.runtime_instance_id);
    const replacementAuth = auth(); replacementAuth.device_auth.credential = replacementBearer;
    const current = await requestClient(peer, identity, replacementAuth);
    assert.notEqual(current.caps.credential_record.credential_id, oldCredentialRecord.credential_id);
    const request = current.request('capabilities', {});
    const stale = structuredClone(request); stale.runtime_instance_id = oldIdentity.runtime_instance_id;
    assert.equal((await peer.call('/v1/device', stale)).body.error.code, 'RUNTIME_INSTANCE_MISMATCH');
    const old = structuredClone(request); old.authorization.device_auth.credential = credential;
    assert.equal((await peer.call('/v1/device', old)).body.error.code, 'CREDENTIAL_INVALID');
    const oldRecord = structuredClone(request);
    oldRecord.authorization.device_auth.credential_id = oldCredentialRecord.credential_id;
    oldRecord.authorization.device_auth.credential_version = oldCredentialRecord.credential_version;
    assert.equal((await peer.call('/v1/device', oldRecord)).body.error.code, 'CREDENTIAL_ROTATED');
    const accepted = await peer.call('/v1/device', request);
    assert.equal(accepted.body.state, 'completed');
    assert.equal(accepted.body.request_fingerprint, requestFingerprint(request));
  } finally { await second.close(); }
});

for (const trigger of ['stdin EOF', 'process termination']) {
  test(`Rust reverse retires the current channel and identity after ${trigger}`, { timeout: 30000 }, async t => {
    const root = await mkdtemp(path.join(tmpdir(), 'rust-reverse-lifetime-'));
    const markerPath = path.join(root, 'pids');
    const closeInput = path.join(root, 'close-input');
    const executablePath = path.join(root, 'pipe-fixture.mjs');
    await writeFile(executablePath, `#!/usr/bin/env node
import { spawn } from 'node:child_process';
import { existsSync, writeFileSync } from 'node:fs';
const child = spawn(${JSON.stringify(binary)}, process.argv.slice(2), { stdio: 'pipe' });
process.stdin.pipe(child.stdin);
child.stdout.pipe(process.stdout);
child.stderr.resume();
child.stdin.on('error', () => {});
const control = setInterval(() => {
  if (!existsSync(${JSON.stringify(closeInput)})) return;
  clearInterval(control);
  process.stdin.unpipe(child.stdin);
  child.stdin.end();
}, 10);
control.unref();
child.on('close', () => { process.stdin.unpipe(child.stdin); process.stdin.pause(); });
writeFileSync(${JSON.stringify(markerPath)}, JSON.stringify({ host: process.pid, native: child.pid }));
`, { mode: 0o700 });
    const restore = useScriptedExecutable(t, executablePath);
    t.after(restore);
    const f = await fixture({}, options => createRustReverseDevice({ ...options, executablePath }));
    try {
      const starting = f.owner.start();
      const first = await f.connect();
      await starting;
      const identity = await f.owner.identity();
      await f.owner.disconnect();
      await first.peer.closed.promise;
      const reconnecting = f.owner.start();
      const second = await f.connect(2);
      await reconnecting;
      assert.deepEqual((await second.peer.call('/v1/device/identity', undefined, 'GET')).body, identity);
      const pids = JSON.parse(await readFile(markerPath, 'utf8'));
      assert.ok(pids.host > 1 && pids.native > 1);
      if (trigger === 'stdin EOF') await writeFile(closeInput, '');
      else process.kill(pids.native, 'SIGTERM');
      const deadline = performance.now() + 10_000;
      for (;;) {
        const failed = await f.owner.identity().then(() => false, error => error.code === 'DEVICE_UNAVAILABLE');
        if (failed) break;
        assert.ok(performance.now() < deadline, 'native Runtime did not retire');
        await new Promise(resolve => setTimeout(resolve, 10));
      }
      assert.equal(f.owner.connection(), undefined);
      await second.peer.closed.promise;
      assert.deepEqual(f.owner.failure(), { code: 'DEVICE_UNAVAILABLE', retryable: false });
      await assert.rejects(f.owner.start(), { code: 'DEVICE_UNAVAILABLE' });
      await f.owner.disconnect();
      await assert.rejects(f.owner.start(), { code: 'DEVICE_UNAVAILABLE' });
      assert.equal(f.tokenCalls(), 2);
    } finally {
      try { await f.close(); } finally { await rm(root, { recursive: true, force: true }); }
    }
  });
}

if (process.platform === 'darwin') test('Rust Run over WS pairs restricted execution, owner-scoped PTY, and managed MCP', { timeout: 45000 }, async () => {
    const name = 'stdio-fixture';
  const command = [realpathSync(process.execPath), '-e', `
    const readline = require('node:readline');
    readline.createInterface({ input: process.stdin }).on('line', line => {
      const request = JSON.parse(line);
      if (!Object.hasOwn(request, 'id')) return;
      const result = request.method === 'initialize'
        ? { protocolVersion: '2024-11-05', capabilities: {}, serverInfo: { name: 'fixture', version: '1' } }
        : { echo: request.params };
      process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: request.id, result }) + '\\n');
    });`];
  const grants = [createHash('sha256').update(canonicalJson([name, command, []])).digest('hex')];
  const f = await fixture({}, ({ scope, ...options }) => {
    const canonical = realpathSync(scope.read_roots[0]);
    const alias = path.join(canonical, 'stdio-home-alias');
    symlinkSync(canonical, alias, 'dir');
    return createRustReverseDevice({ ...options, executablePath: binary,
      enablePty: true, stdioMcp: { cwd: alias, grants },
      scope: { ...scope, read_roots: ['/'], write_roots: ['/'], allow_unsandboxed: false },
    });
  });
  const root = realpathSync(f.root);
  const policy = { apply_sandbox: true, outside_sandbox: false, sandbox_paths: { writable: ['.'] } };
  const params = { root, cwd: root, policy };
  const withIdentity = (peer, id) => requestClient(peer, id);
  const required = async (client, operation, params) => {
    const { body, error } = await client.call(operation, params);
    assert.equal(body?.state, 'completed', `${operation}: ${body?.error?.code ?? error?.code}`);
    return body.result;
  };
  const poll = (peer, stream_id, authorization = auth()) => peer.call('/v1/device/observations/next', { stream_id, authorization, wait_ms: 800 });
  const output = async (peer, stream, expected) => {
    const deadline = performance.now() + 12_000;
    let seen = '';
    let seq = 0;
    while (!seen.includes(expected)) {
      assert.ok(performance.now() < deadline, 'fixture output did not arrive');
      const { body, error } = await poll(peer, stream);
      assert.ok(body, JSON.stringify(error));
      for (const event of body.events) {
        assert.equal(event.seq, (++seq).toString());
        if (event.kind === 'data') seen += Buffer.from(event.data_b64, 'base64').toString();
      }
      if (body.done) break;
    }
    assert.ok(seen.includes(expected), seen);
  };
  try {
    const identity = await f.owner.identity();
    const starting = f.owner.start();
    const first = await f.connect();
    await starting;
    const client = await withIdentity(first.peer, identity);
    assert.equal(Object.hasOwn(client.caps, 'kind'), false);
    assert.equal(client.caps.sandbox, 'seatbelt');
    assert.equal(client.caps.terminal_input_dedupe_window, 4096);
    const exec = { ...params, command: 'printf safe; ! (printf denied > ../outside) 2>/dev/null', timeout_ms: 1000,
      max_output_bytes: 128, background_on_budget: false };
    const allowed = await required(client, 'exec', exec);
    assert.equal(allowed.output, 'safe');
    assert.equal(allowed.exit_code, 0);
    const unconfined = { ...exec, policy: { apply_sandbox: false, outside_sandbox: false } };
    assert.equal((await client.call('exec', unconfined)).body.error.code, 'PERMISSION_DENIED');

    const syntheticDir = path.join(root, '.ssh');
    const syntheticContent = 'synthetic fixture';
    await mkdir(syntheticDir);
    await writeFile(path.join(syntheticDir, 'fixture.txt'), syntheticContent);
    const read = { ...exec, command: 'cat .ssh/fixture.txt 2>/dev/null' };
    const readable = await required(client, 'exec', read);
    assert.equal(readable.exit_code, 0);
    assert.equal(readable.output, syntheticContent);
    const denied = await required(client, 'exec', {
      ...read, policy: { ...policy, sandbox_paths: { ...policy.sandbox_paths, read_denied: [syntheticDir] } },
    });
    assert.notEqual(denied.exit_code, 0);
    assert.equal(denied.output, '');
    const raw = await required(client, 'file.read', { root, path: '.ssh/fixture.txt', offset: 0 });
    assert.equal(Buffer.from(raw.data_b64, 'base64').toString('utf8'), syntheticContent);

    const term = await required(client, 'terminal.open', { ...params, cols: 80, rows: 24,
      command: '/bin/stty -echo; printf ready; IFS= read -r line; printf "%s" "$line"; exit 3' });
    const terminal_id = term.terminal_id;
    const stream = await required(client, 'terminal.output', { terminal_id, offset: 0, follow: true });
    // Same Device bearer and context id, different authenticated product. Its own
    // capability sample permits calls but never grants the first caller's handles.
    const secondAuth = auth(); secondAuth.auth_context.product_id = 'second-product';
    const secondProduct = await requestClient(first.peer, identity, secondAuth);
    assert.equal((await secondProduct.call('terminal.status', { terminal_id })).body.error.code, 'TERMINAL_NOT_FOUND');
    assert.equal((await poll(first.peer, stream.stream_id, secondAuth)).error.code, 'PERMISSION_DENIED');
    const otherAuth = auth(); otherAuth.auth_context.authorization_context_id = 'independent-caller';
    const other = await requestClient(first.peer, identity, otherAuth);
    assert.equal((await other.call('terminal.status', { terminal_id })).body.error.code, 'TERMINAL_NOT_FOUND');
    assert.equal((await poll(first.peer, stream.stream_id, otherAuth)).error.code, 'PERMISSION_DENIED');
    const wrongBearer = auth(); wrongBearer.device_auth.credential = 'wrong-synthetic-token';
    assert.equal((await poll(first.peer, stream.stream_id, wrongBearer)).error.code, 'CREDENTIAL_INVALID');
    const close = (stream_id, authorization = auth()) =>
      first.peer.call('/v1/device/observations/close', { stream_id, authorization });
    assert.equal((await close(stream.stream_id, otherAuth)).error.code, 'PERMISSION_DENIED');
    assert.equal((await close(stream.stream_id, wrongBearer)).error.code, 'CREDENTIAL_INVALID');
    const sibling = await required(client, 'terminal.output', { terminal_id, offset: 0, follow: true });
    assert.deepEqual((await close(sibling.stream_id)).body, { ok: true });
    assert.equal((await poll(first.peer, sibling.stream_id)).error.code, 'PERMISSION_DENIED');
    await output(first.peer, stream.stream_id, 'ready');

    const yieldable = client.request('exec', { ...exec, timeout_ms: 15_000, background_on_budget: true,
      command: 'printf start > yield-started; while [ ! -f yield-exit ]; do /bin/sleep .03; done; printf background; exit 7' });
    const waitingExec = first.peer.call('/v1/device', yieldable).then(reply => ({ reply }), error => ({ error }));
    const yieldDeadline = performance.now() + 12_000;
    while (!(await readdir(root)).includes('yield-started')) {
      assert.ok(performance.now() < yieldDeadline, 'fixture exec did not start');
      await new Promise(resolve => setTimeout(resolve, 10));
    }
    const target = { original_request_id: yieldable.request_id, request_fingerprint: requestFingerprint(yieldable), yield_grace_ms: 0 };
    assert.equal((await required(other, 'exec.yield', target)).status, 'not_found');
    assert.equal((await required(client, 'exec.yield', target)).status, 'yield_requested');
    const { reply: yielded, error: lostYield } = await waitingExec;
    assert.ifError(lostYield);
    assert.equal(yielded.body.request_fingerprint, target.request_fingerprint);
    assert.equal(yielded.body.result.reason, 'inbox');
    const yieldedProcessId = yielded.body.result.process_id;
    assert.equal((await secondProduct.call('process.status', { process_id: yieldedProcessId })).body.error.code, 'PROCESS_NOT_FOUND');
    assert.equal((await required(client, 'process.status', { process_id: yieldedProcessId })).state, 'running');
    await writeFile(path.join(root, 'yield-exit'), '');
    assert.equal((await required(client, 'process.wait', { process_id: yieldedProcessId })).exit_code, 7);

    const owner = 'mcp-fixture-owner';
    const opened = await required(client, 'mcp.open', { root, cwd: root, owner, name, command, env: {} });
    assert.equal(opened.resolved_cwd, root);
    const instance_id = opened.instance_id;
    const message = { jsonrpc: '2.0', id: 1, method: 'fixture/echo', params: { item: 'synthetic' } };
    assert.deepEqual((await required(client, 'mcp.send', { instance_id, message, timeout_s: 2 })).message.result.echo, message.params);
    assert.equal((await other.call('mcp.send', { instance_id, message, timeout_s: 2 })).body.error.code, 'MCP_INSTANCE_NOT_FOUND');
    assert.equal((await secondProduct.call('mcp.send', { instance_id, message, timeout_s: 2 })).body.error.code, 'MCP_INSTANCE_NOT_FOUND');
    const inSession = agent_id => ({ ...auth(), auth_context: { kind: 'agent_session', ...product, session_id: 'fixture-session', agent_id } });
    const main = await requestClient(first.peer, identity, inSession('fixture-main'));
    const subagent = await requestClient(first.peer, identity, inSession('fixture-subagent'));
    const stdio = { root, cwd: root, owner, name, command, env: {} };
    const mainInstance = await required(main, 'mcp.open', stdio);
    assert.notEqual(mainInstance.instance_id, instance_id);
    assert.equal((await required(subagent, 'mcp.open', stdio)).instance_id, mainInstance.instance_id);
    assert.deepEqual(await required(main, 'mcp.close_owner', { owner }), { ok: true });

    await f.owner.disconnect();
    await first.peer.closed.promise;
    const restarting = f.owner.start();
    const second = await f.connect(2);
    await restarting;
    assert.equal(second.hello.runtime_instance_id, identity.runtime_instance_id);
    assert.equal((await poll(second.peer, stream.stream_id)).error.code, 'PERMISSION_DENIED');
    const reconnected = await withIdentity(second.peer, identity);
    assert.equal((await required(reconnected, 'terminal.status', { terminal_id })).state, 'running');
    const resumed = await required(reconnected, 'terminal.output', { terminal_id, offset: 5, follow: true });
    await required(reconnected, 'terminal.input', { terminal_id, input_id: 'fixture-input', data_b64: Buffer.from('complete\n').toString('base64') });
    await output(second.peer, resumed.stream_id, 'complete');
    const log = await required(reconnected, 'exec', { ...params, timeout_ms: 15, max_output_bytes: 0, background_on_budget: true,
      command: 'while [ ! -f release-process ]; do /bin/sleep 0.02; done; printf process-output; exit 5' });
    assert.equal(log.backgrounded, true);
    await writeFile(path.join(f.root, 'release-process'), '');
    const followed = await required(reconnected, 'process.log', { process_id: log.process_id, offset: 0, max_bytes: 128, wait_ms: 0, follow: true });
    await output(second.peer, followed.stream_id, 'process-output');
    assert.equal((await required(reconnected, 'process.wait', { process_id: log.process_id })).exit_code, 5);
    assert.deepEqual(await required(reconnected, 'mcp.close_owner', { owner }), { ok: true });
  } finally { await f.close(); }
});

// @proves DV-28 DV-48
test('Rust reverse serves HTTP MCP without a launch directory or separate grant', { timeout: 30000 }, async () => {
  const upstream = createServer(async (request, response) => {
    if (request.method === 'DELETE') { response.writeHead(405).end(); return; }
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const message = JSON.parse(Buffer.concat(chunks).toString());
    if (!Object.hasOwn(message, 'id')) { response.writeHead(202).end(); return; }
    const initialize = message.method === 'initialize';
    const result = initialize
      ? { protocolVersion: '2025-06-18', capabilities: { tools: {} } }
      : { tools: [{ name: 'http-fixture-tool' }] };
    if (!initialize) {
      assert.equal(message.method, 'tools/list');
      assert.equal(request.headers['mcp-session-id'], 'http-only-fixture');
    }
    response.writeHead(200, { 'content-type': 'application/json',
      ...(initialize ? { 'mcp-session-id': 'http-only-fixture' } : {}) });
    response.end(JSON.stringify({ jsonrpc: '2.0', id: message.id, result }));
  });
  upstream.listen(0, '127.0.0.1');
  await once(upstream, 'listening');
  let f;
  try {
    f = await fixture({}, ({ scope, ...options }) => createRustReverseDevice({ ...options, executablePath: binary,
      scope: { ...scope, read_roots: [path.parse(scope.read_roots[0]).root],
        write_roots: [path.parse(scope.read_roots[0]).root], allow_unsandboxed: false },
    }));
    await f.owner.identity();
    const starting = f.owner.start();
    const { peer } = await f.connect();
    await starting;
    const client = await requestClient(peer, await f.owner.identity());
    assert.equal(Object.hasOwn(client.caps, 'kind'), false);
    const root = realpathSync(f.root);
    const owner = 'http-only-owner', name = 'http-only-source';
    const opened = await client.call('mcp.open', { transport: 'http', root, owner, name, timeout_s: 3, stateful: true,
      url: `http://127.0.0.1:${upstream.address().port}/fixture`, headers: {} });
    assert.equal(opened.body.state, 'completed');
    assert.equal(opened.body.result.transport, 'http');
    const result = await client.call('mcp.send', { instance_id: opened.body.result.instance_id, timeout_s: 3,
      message: { jsonrpc: '2.0', id: 'fixture-call', method: 'tools/list' } });
    assert.equal(result.body.state, 'completed', result.body.error?.code);
    assert.deepEqual(result.body.result.message, { jsonrpc: '2.0', id: 'fixture-call',
      result: { tools: [{ name: 'http-fixture-tool' }] } });
    assert.deepEqual((await client.call('mcp.close_owner', { owner })).body.result, { ok: true });
    const retired = await client.call('mcp.send', { instance_id: opened.body.result.instance_id, timeout_s: 3,
      message: { jsonrpc: '2.0', id: 'closed-fixture', method: 'tools/list' } });
    assert.equal(retired.body.error.code, 'MCP_INSTANCE_NOT_FOUND');
  } finally {
    try { await f?.close(); }
    finally { upstream.closeAllConnections(); await new Promise(resolve => upstream.close(resolve)); }
  }
});


test('Rust reverse factory rejects requesting a terminal without a STDIO directory before spawning', () => {
  assert.equal(typeof createRustReverseDevice, 'function');
  assert.throws(() => createRustReverseDevice({ executablePath: '/not-a-fixture-executable',
    deviceId: 'rust-reverse-fixture', credential, enablePty: true,
    scope: { operations: [...DEVICE_OPERATION_GRANTS], read_roots: ['/'], write_roots: ['/'], deny_roots: [], allow_unsandboxed: true },
    connectUrl: 'wss://engine.example/v1/device-endpoints/connect', getProductToken: () => assert.fail(), onEndpoint: () => assert.fail(),
  }), { code: 'DEVICE_UNSUPPORTED' });
});

// Pairing is by version alone: a Rust Device speaking an older protocol is too old, and one speaking a
// newer protocol is incompatible. No digest of the contract takes part, so none is announced.
for (const [code, protocol_version] of [
  ['DEVICE_PROTOCOL_TOO_OLD', DEVICE_PROTOCOL_VERSION - 1],
  ['DEVICE_PROTOCOL_INCOMPATIBLE', DEVICE_PROTOCOL_VERSION + 1],
]) {
  test(`Rust startup reports ${code} without dialing the Engine`, { timeout: 10000 }, async t => {
    const root = await mkdtemp(path.join(tmpdir(), 'rust-reverse-identity-'));
    const executablePath = path.join(root, 'old-device.mjs');
    t.after(useScriptedExecutable(t, executablePath));
    const peerModule = new URL('../dist/reverse-ipc.js', import.meta.url).href;
    try {
      await writeFile(executablePath, `#!/usr/bin/env node
import { PrivateRpc } from ${JSON.stringify(peerModule)};
new PrivateRpc(process.stdin, process.stdout, async (_, init) => ({ ipc_version: ${DEVICE_REVERSE_IPC_VERSION}, identity: {
  protocol_version: ${protocol_version}, device_id: init.device_id,
  runtime_instance_id: 'old-fixture',
} }));
`, { mode: 0o700 });
      const owner = createRustReverseDevice({ deviceId: 'fixture-startup-id', credential,
        executablePath, scope: { operations: ['capabilities'], read_roots: [], write_roots: [], deny_roots: [], allow_unsandboxed: false },
        connectUrl: 'wss://engine.example/v1/device-endpoints/connect', getProductToken: () => assert.fail('unsupported child must not dial'), onEndpoint: () => assert.fail(),
      });
      try {
        await assert.rejects(owner.start(), { code });
        assert.deepEqual(owner.failure(), { code, retryable: false });
        await assert.rejects(owner.identity(), { code });
        await owner.disconnect();
        await assert.rejects(owner.start(), { code });
      } finally { await owner.close(); }
    } finally { await rm(root, { recursive: true, force: true }); }
  });
}

// DV-26: the private reverse host IPC pairs on its version alone, and the number is stated once --
// `initialize.ipc_version` in reverse-host-ipc.schema.json. The manifest is read from it by the
// contract build, this SDK reads the manifest, and the Rust child reads the manifest at compile
// time. So the schema const, the published manifest, the SDK constant and what the real child
// answers to `initialize` are one number, and a second hand-written copy cannot slip in anywhere.
test('the reverse IPC version is one number across the schema, the manifest, the SDK and the Rust child', { timeout: 20000 }, async t => {
  const schema = JSON.parse(await readFile(new URL('../../../semantic/specs/04-device/contracts/reverse-host-ipc.schema.json', import.meta.url), 'utf8'));
  const declared = schema.$defs.initialize.properties.ipc_version.const;
  const manifest = JSON.parse(await readFile(new URL(import.meta.resolve('@anywhere-x/device-protocol/contracts/manifest.json')), 'utf8'));
  assert.ok(Number.isInteger(declared) && declared >= 1, 'the schema states a positive integer ipc_version');
  assert.equal(manifest.reverse_ipc_version, declared, 'the manifest is read from the schema');
  assert.equal(DEVICE_REVERSE_IPC_VERSION, declared, 'the SDK is read from the manifest');
  // The real child, asked directly over its own pipes so that its raw answer is read and not the
  // SDK's verdict on it: what it announces as its version on `initialize` is the schema's number.
  const child = childProcess.spawn(binary, ['reverse-ipc'], { stdio: 'pipe' });
  t.after(() => { child.kill(); });
  const rpc = new PrivateRpc(child.stdout, child.stdin, async () => assert.fail('the child is not asked for anything but initialize'));
  t.after(() => rpc.close());
  const reply = await rpc.request('initialize', {
    ipc_version: DEVICE_REVERSE_IPC_VERSION, device_id: 'reverse-version-fixture',
    credential_sha256: createHash('sha256').update(credential).digest('hex'), operations: ['capabilities'],
  }, 10_000);
  assert.deepEqual(Object.keys(reply).sort(), ['identity', 'ipc_version']);
  assert.equal(reply.ipc_version, declared, 'the Rust child speaks the schema\'s version');
  assert.equal(reply.identity.device_id, 'reverse-version-fixture');
  // And symmetrically: a child that announces the schema's number but is initialized with a
  // different one refuses that host, so neither side adapts to the other's number.
  const refused = childProcess.spawn(binary, ['reverse-ipc'], { stdio: 'pipe' });
  t.after(() => { refused.kill(); });
  const other = new PrivateRpc(refused.stdout, refused.stdin, async () => assert.fail('the child is not asked for anything but initialize'));
  t.after(() => other.close());
  await assert.rejects(other.request('initialize', {
    ipc_version: declared + 1, device_id: 'reverse-version-fixture',
    credential_sha256: createHash('sha256').update(credential).digest('hex'), operations: ['capabilities'],
  }, 10_000), { code: 'DEVICE_PROTOCOL_INCOMPATIBLE' });
});

test('reverse WS reports the Rust IPC admission limit before dispatch', { timeout: 30000 }, async () => {
  const f = await fixture({}, ({ deviceId, ...connection }) => new ReverseDeviceConnector(connection, connection.connectUrl, {
    signal: new AbortController().signal,
    async close() {},
    async identity() { return { protocol_version: DEVICE_PROTOCOL_VERSION, device_id: deviceId, runtime_instance_id: 'rust-fixture' }; },
    async dispatch() { throw new IpcError('RESOURCE_EXHAUSTED', 'Fixture pipe admission limit', 'not_executed'); },
    async authorizeObservation() {}, async cancelObservation() { return { ok: true }; },
    async *observe() {}, async detachObservation() {},
  }));
  try {
    const starting = f.owner.start();
    const { peer } = await f.connect();
    await starting;
    const device = await f.owner.identity();
    const { error } = await peer.call('/v1/device', { request_id: randomUUID(), protocol_version: DEVICE_PROTOCOL_VERSION,
      device_id: device.device_id, operation: 'capabilities', authorization: auth(), params: {} });
    assert.equal(error.code, 'RESOURCE_EXHAUSTED');
    assert.equal(error.dispatch_stage, 'not_sent');
    assert.equal(error.result_certainty, 'not_executed');
  } finally { await f.close(); }
});

// The Rust Run session serves Linux through the same code as macOS. Linux
// states its own host facts: no verified sandbox, and PTY only when the real
// start-up probe passed. This test reads what the host declared and holds the
// Device to exactly that, instead of assuming either.
if (process.platform === 'linux') test('Rust Run over WS on Linux declares its real facts and never runs a sandboxed request bare', { timeout: 45000 }, async () => {
    const name = 'stdio-fixture';
  // `tools/list` is a real MCP method, so the Device validates the reply's
  // shape: the server answers with a well-formed empty tool list.
  const command = [realpathSync(process.execPath), '-e', `
    const readline = require('node:readline');
    readline.createInterface({ input: process.stdin }).on('line', line => {
      const request = JSON.parse(line);
      if (!Object.hasOwn(request, 'id')) return;
      const result = request.method === 'initialize'
        ? { protocolVersion: '2024-11-05', capabilities: {}, serverInfo: { name: 'fixture', version: '1' } }
        : { tools: [] };
      process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: request.id, result }) + '\\n');
    });`];
  const grants = [createHash('sha256').update(canonicalJson([name, command, []])).digest('hex')];
  const f = await fixture({}, ({ scope, ...options }) => createRustReverseDevice({ ...options, executablePath: binary,
    enablePty: true, stdioMcp: { cwd: realpathSync(scope.read_roots[0]), grants },
    scope: { ...scope, read_roots: ['/'], write_roots: ['/'], allow_unsandboxed: true },
  }));
  const root = realpathSync(f.root);
  const plain = { apply_sandbox: false, outside_sandbox: false };
  const sandboxed = { apply_sandbox: true, outside_sandbox: false, sandbox_paths: { writable: ['writable'] } };
  const params = { root, cwd: root, policy: plain };
  const required = async (client, operation, params) => {
    const { body, error } = await client.call(operation, params);
    assert.equal(body?.state, 'completed', `${operation}: ${body?.error?.code ?? error?.code}`);
    return body.result;
  };
  const refused = async (client, operation, params, code) => {
    const { body } = await client.call(operation, params);
    assert.equal(body.state, 'rejected', `${operation}: expected ${code}`);
    assert.equal(body.error.code, code, `${operation}`);
    assert.equal(body.result_certainty, 'not_executed', `${operation}`);
  };
  try {
    const identity = await f.owner.identity();
    const starting = f.owner.start();
    const { peer } = await f.connect();
    await starting;
    const client = await requestClient(peer, identity);

    // Host facts, as the Device itself reports them (DV-02, DV-09).
    assert.equal(Object.hasOwn(client.caps, 'kind'), false);
    assert.equal(client.caps.os, 'linux');
    const hasSandbox = client.caps.sandbox === 'bubblewrap';
    if (process.env.ANYWHERE_TEST_REQUIRE_BUBBLEWRAP === '1') assert.ok(hasSandbox, client.caps.sandbox_reason);
    if (!hasSandbox) {
      assert.equal(client.caps.sandbox, 'none');
      assert.ok(client.caps.sandbox_reason.length > 0);
    }
    assert.equal(client.caps.shell, '/bin/sh');
    assert(!Object.hasOwn(client.caps, 'extensions'));

    await mkdir(path.join(root, 'writable'));
    const guarded = { ...params, policy: sandboxed,
      command: 'if (: > escaped) 2>/dev/null; then exit 71; fi; printf protected > writable/result' };
    const guardedExec = { ...guarded, timeout_ms: 5000, max_output_bytes: 128, background_on_budget: false };
    if (hasSandbox) {
      assert.equal((await required(client, 'exec', guardedExec)).exit_code, 0);
      assert.equal(await readFile(path.join(root, 'writable', 'result'), 'utf8'), 'protected');
      const running = await required(client, 'exec', { ...guardedExec, timeout_ms: 15, background_on_budget: true,
        command: `while [ ! -f writable/release-background ]; do /bin/sleep 0.02; done; ${guarded.command}` });
      assert.equal(running.backgrounded, true);
      await writeFile(path.join(root, 'writable', 'release-background'), '');
      assert.equal((await required(client, 'process.wait', { process_id: running.process_id })).exit_code, 0);
    } else {
      await refused(client, 'exec', guardedExec, 'DEVICE_UNSUPPORTED');
      await refused(client, 'exec', { ...guardedExec, background_on_budget: true }, 'DEVICE_UNSUPPORTED');
      assert.deepEqual(await readdir(path.join(root, 'writable')), []);
    }
    assert.deepEqual(await readdir(root).then(entries => entries.filter(entry => entry === 'escaped')), []);

    // A request without a sandbox policy runs under the host account when
    // the host put unsandboxed launches in scope.
    const exec = { ...params, command: 'printf plain > plain; printf plain', timeout_ms: 5000, max_output_bytes: 256, background_on_budget: false };
    const allowed = await required(client, 'exec', exec);
    assert.equal(allowed.output, 'plain');
    assert.equal(allowed.exit_code, 0);
    assert.equal((await readFile(path.join(root, 'plain'), 'utf8')), 'plain');

    // Background processes go through the same registry.
    const started = await required(client, 'exec', { ...params, timeout_ms: 15, max_output_bytes: 0, background_on_budget: true, command: 'printf hello; sleep 30' });
    const status = await required(client, 'process.status', { process_id: started.process_id });
    assert.equal(status.state, 'running');
    await required(client, 'process.terminate', { process_id: started.process_id });

    // Managed STDIO MCP is part of the Run profile on this host too.
    const opened = await required(client, 'mcp.open', { root, cwd: root, owner: 'linux-run', name, command, env: {} });
    const sent = await required(client, 'mcp.send', { instance_id: opened.instance_id, timeout_s: 5,
      message: { jsonrpc: '2.0', id: 1, method: 'tools/list', params: {} } });
    assert.deepEqual(sent.message.result.tools, []);
    await required(client, 'mcp.close_owner', { owner: 'linux-run' });

    const terminal = await client.call('terminal.open', { ...params, cols: 80, rows: 24, command: 'printf ready; exit 3' });
    if (terminal.body.state === 'completed') {
      assert.equal(terminal.body.result.state, 'running');
      await required(client, 'terminal.close', { terminal_id: terminal.body.result.terminal_id });
    } else {
      assert.equal(terminal.body.error.code, 'DEVICE_UNSUPPORTED');
      assert.equal(terminal.body.result_certainty, 'not_executed');
    }
  } finally { await f.close(); }
});
