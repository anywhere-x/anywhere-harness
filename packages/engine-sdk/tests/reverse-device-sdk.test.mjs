// @proves DE-01
// @scenario device-endpoint-connect-url-policy@c3fe61edec0ed41f
// SDK reverse transport, private IPC frames, and WS admission and pairing.
// The Rust cases talk to the real Device binary; the synthetic cases pin the exact wire bytes.
import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, parse, resolve } from 'node:path';
import { Duplex } from 'node:stream';
import { IpcError, PrivateRpc, createIndependentDevice, createRustReverseDevice } from '../dist/index.js';
import {
  DEVICE_ENDPOINT_CLOSE_CODES, DEVICE_ENDPOINT_ROUTES, DEVICE_OPERATION_GRANTS, DEVICE_PROTOCOL_VERSION, makeAdmissionFields, requestFingerprint,
} from '@anywhere-x/device-protocol';

const sdkRoot = resolve(import.meta.dirname, '../..');
const binary = process.env.ANYWHERE_TEST_DEVICE_BIN
  ? resolve(process.env.ANYWHERE_TEST_DEVICE_BIN)
  : resolve(sdkRoot, 'engine', process.env.CARGO_TARGET_DIR ?? 'target', 'debug',
    process.platform === 'win32' ? 'anywhere-device.exe' : 'anywhere-device');

const product = { product_id: 'sdk-reverse-fixture', product_auth_version: '1', product_key_version: '1' };
const credential = 'sdk-reverse-operation-fixture';
const auth = () => ({ stage: 'device_dispatch', transport: 'ws', auth_context: { kind: 'direct_device', authorization_context_id: 'sdk-selected-device', ...product }, device_auth: { scheme: 'bearer', credential } });
const endpoint = 'dep_' + 'c'.repeat(32);

// ---------------------------------------------------------------- URL policy (no Runtime is ever touched)
function unused() { throw new Error('URL validation must not access the Runtime or start a connection'); }
const callbacks = { getProductToken: unused, onEndpoint: unused };
const rustBase = { executablePath: binary, deviceId: 'url-fixture', credential,
  scope: { operations: ['capabilities'], read_roots: [], write_roots: [], deny_roots: [], allow_unsandboxed: false } };
const create = options => createRustReverseDevice({ ...rustBase, ...callbacks, ...options });
const remoteWs = 'ws://engine.invalid/tenant/a/v1/device-endpoints/connect';
const invalidArgument = { code: 'INVALID_ARGUMENT' };

test('createRustReverseDevice accepts WSS and loopback WS with a deployment prefix by default', () => {
  for (const connectUrl of [
    'wss://engine.invalid/v1/device-endpoints/connect',
    'wss://engine.invalid/tenant/a/v1/device-endpoints/connect',
    'ws://127.0.0.1:9876/tenant/a/v1/device-endpoints/connect',
    'ws://[::1]:9876/tenant/a/v1/device-endpoints/connect',
    'ws://localhost:9876/tenant/a/v1/device-endpoints/connect',
  ]) assert.doesNotThrow(() => create({ connectUrl }));
});

test('createRustReverseDevice accepts remote WS only when explicitly allowed', () => {
  assert.throws(() => create({ connectUrl: remoteWs }), invalidArgument);
  for (const allowInsecureWebSocket of [false, 'true', 1]) {
    assert.throws(() => create({ connectUrl: remoteWs, allowInsecureWebSocket }), invalidArgument);
  }
  assert.doesNotThrow(() => create({ connectUrl: remoteWs, allowInsecureWebSocket: true }));
});

test('independent registration accepts remote WS only on explicit boolean opt-in', async () => {
  const options = { ...rustBase, registration: 'independent', reconnectToken: Buffer.alloc(32, 7).toString('base64url'),
    connectUrl: remoteWs, onEndpoint() {} };
  for (const allowInsecureWebSocket of [undefined, false, 'true', 1]) {
    assert.throws(() => createIndependentDevice({ ...options, allowInsecureWebSocket }), invalidArgument);
  }
  assert.throws(() => createIndependentDevice({ ...options, connectUrl: remoteWs + '?token=invalid',
    allowInsecureWebSocket: true }), invalidArgument);
  const bridge = createIndependentDevice({ ...options, allowInsecureWebSocket: true });
  await bridge.close();
});

test('createRustReverseDevice rejects credentials, query, fragment and invalid routes even when WS is allowed', () => {
  for (const connectUrl of [
    'wss://user:secret@engine.invalid/tenant/a/v1/device-endpoints/connect',
    'wss://engine.invalid/tenant/a/v1/device-endpoints/connect?token=synthetic',
    'wss://engine.invalid/tenant/a/v1/device-endpoints/connect#fragment',
    'wss://engine.invalid/tenant/a/other',
    'wss://engine.invalid/tenant/a/v1/device-endpoints/connect/extra',
  ]) assert.throws(() => create({ connectUrl }), invalidArgument);

  for (const connectUrl of [
    'http://engine.invalid/tenant/a/v1/device-endpoints/connect',
    'https://engine.invalid/tenant/a/v1/device-endpoints/connect',
    'ws:engine.invalid/tenant/a/v1/device-endpoints/connect',
    'ws://user:secret@engine.invalid/tenant/a/v1/device-endpoints/connect',
    'ws://@engine.invalid/tenant/a/v1/device-endpoints/connect',
    `${remoteWs}?token=synthetic`, `${remoteWs}?`, `${remoteWs}#fragment`, `${remoteWs}#`,
    'ws://engine.invalid/tenant/a/other', `${remoteWs}/extra`,
  ]) assert.throws(() => create({ connectUrl, allowInsecureWebSocket: true }), invalidArgument, connectUrl);
});

test('a Rust reverse Device can serve HTTP MCP without a STDIO directory', () => {
  const wss = 'wss://engine.invalid/v1/device-endpoints/connect';
  assert.doesNotThrow(() => createRustReverseDevice({ ...rustBase, ...callbacks, connectUrl: wss, allowHttpMcp: true,
    scope: { operations: ['capabilities', 'mcp.open', 'mcp.send', 'mcp.close_owner'],
      read_roots: [parse(tmpdir()).root], write_roots: [parse(tmpdir()).root], deny_roots: [], allow_unsandboxed: false } }));
  for (const operation of ['exec', 'mcp.open']) {
    assert.throws(() => create({ connectUrl: wss, scope: { ...rustBase.scope,
      operations: ['capabilities', operation], read_roots: [tmpdir()], write_roots: [tmpdir()] } }),
    { code: 'DEVICE_UNSUPPORTED' });
  }
  assert.throws(() => createRustReverseDevice({ ...rustBase, ...callbacks, executablePath: 'relative/path', connectUrl: wss }),
    { code: 'INVALID_ARGUMENT' });
});

// ---------------------------------------------------------------- Private IPC framing against a synthetic peer
test('PrivateRpc frames a 4-byte big-endian length and correlates concurrent replies by id', async () => {
  const input = new Duplex({ read() {} });
  const writes = [];
  const output = new Duplex({
    read() {},
    write(frame, _encoding, done) { writes.push(Buffer.from(frame)); done(); },
  });
  const rpc = new PrivateRpc(input, output, async () => assert.fail('the reverse client never exposes callbacks'),
    undefined, true);
  const first = rpc.request('dispatch', { synthetic: true }, 5_000).then(result => ({ result }), error => ({ error }));
  try {
    assert.equal(writes.length, 1);
    const length = writes[0].readUInt32BE(0);
    assert.equal(writes[0].length, length + 4, 'header declares the JSON body length');
    const sent = JSON.parse(writes[0].subarray(4).toString('utf8'));
    assert.deepEqual(Object.keys(sent).sort(), ['id', 'method', 'params']);
    assert.equal(sent.method, 'dispatch');
    const second = rpc.request('dispatch', {}, 5_000);
    assert.equal(writes.length, 2);
    const other = JSON.parse(writes[1].subarray(4).toString('utf8'));
    for (const [id, result] of [[other.id, 'second'], [sent.id, 'ok']]) {
      const body = Buffer.from(JSON.stringify({ id, result }));
      const prefix = Buffer.alloc(4); prefix.writeUInt32BE(body.length);
      input.push(Buffer.concat([prefix, body]));
    }
    assert.equal(await second, 'second');
    assert.deepEqual(await first, { result: 'ok' });
  } finally { rpc.close(); input.destroy(); output.destroy(); }
});

test('a late private reply after timeout leaves other requests usable', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const input = new Duplex({ read() {} });
  const pendingIds = [];
  const output = new Duplex({ read() {}, write(frame, _encoding, done) {
    pendingIds.push(JSON.parse(frame.subarray(4)).id);
    done();
  } });
  const rpc = new PrivateRpc(input, output, async () => assert.fail('unexpected callback'), undefined, true);
  try {
    const expired = assert.rejects(rpc.request('dispatch', {}, 10), { code: 'RESULT_UNKNOWN' });
    const active = rpc.request('dispatch', {}, 1_000);
    void active.catch(() => {});
    t.mock.timers.tick(10);
    await expired;
    for (const [index, id] of pendingIds.entries()) {
      const body = Buffer.from(JSON.stringify({ id, result: index }));
      const prefix = Buffer.alloc(4);
      prefix.writeUInt32BE(body.length);
      input.push(Buffer.concat([prefix, body]));
    }
    assert.equal(await active, 1);
  } finally {
    rpc.close();
    input.destroy();
    output.destroy();
  }
});

test('PrivateRpc reports a peer error with its producer code and treats an unsolicited reply as a protocol fault', async () => {
  const input = new Duplex({ read() {} });
  const output = new Duplex({ read() {}, write(_frame, _encoding, done) { done(); } });
  const rpc = new PrivateRpc(input, output, async () => assert.fail('unexpected callback'), undefined, true);
  const reply = value => { const body = Buffer.from(JSON.stringify(value)); const prefix = Buffer.alloc(4); prefix.writeUInt32BE(body.length); input.push(Buffer.concat([prefix, body])); };
  const pending = rpc.request('dispatch', {}).catch(error => error);
  await new Promise(resolveTurn => setImmediate(resolveTurn));
  // An unknown id is a protocol fault for a bounded client, never silently dropped.
  reply({ id: randomUUID(), result: 'unsolicited' });
  const failure = await pending;
  assert.ok(failure instanceof IpcError, 'a bounded client surfaces its own IpcError class');
  assert.equal(failure.code, 'DEVICE_PROTOCOL_VIOLATION');
  const afterClose = await rpc.request('dispatch', {}).catch(error => error);
  assert.equal(afterClose.code, 'DEVICE_UNAVAILABLE');
  assert.equal(afterClose.result_certainty, 'not_executed');
  input.destroy(); output.destroy();
});

// ---------------------------------------------------------------- Real Rust Device over the WS connector
// A small RFC6455 peer, using only Node builtins. It is not shipped by the package.
function wireFrame(opcode, bytes = Buffer.alloc(0)) {
  if (typeof bytes === 'string') bytes = Buffer.from(bytes);
  const header = Buffer.alloc(bytes.length < 126 ? 2 : bytes.length <= 65535 ? 4 : 10);
  header[0] = 0x80 | opcode;
  if (header.length === 2) header[1] = bytes.length;
  else if (header.length === 4) { header[1] = 126; header.writeUInt16BE(bytes.length, 2); }
  else { header[1] = 127; header.writeBigUInt64BE(BigInt(bytes.length), 2); }
  return Buffer.concat([header, bytes]);
}

class Queue {
  items = [];
  waiters = [];
  push(item) { const waiter = this.waiters.shift(); if (waiter) waiter(item); else this.items.push(item); }
  next() {
    if (this.items.length) return Promise.resolve(this.items.shift());
    return new Promise((resolve, reject) => {
      const done = item => { clearTimeout(timer); resolve(item); };
      const timer = setTimeout(() => { this.waiters = this.waiters.filter(value => value !== done); reject(new Error('fixture event deadline expired')); }, 15000);
      this.waiters.push(done);
    });
  }
}

class Peer {
  messages = new Queue();
  pending = new Map();
  count = 0;
  closeCode;
  constructor(socket) {
    this.socket = socket;
    this.buffer = Buffer.alloc(0);
    this.fragments = [];
    this.closed = new Promise(resolveClose => {
      socket.on('close', () => {
        for (const item of this.pending.values()) { clearTimeout(item.timer); item.reject(new Error('fixture peer closed')); }
        this.pending.clear();
        resolveClose();
      });
    });
    socket.on('error', () => {});
    socket.on('data', chunk => this.feed(chunk));
  }
  feed(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    for (;;) {
      const data = this.buffer;
      if (data.length < 2) return;
      let length = data[1] & 127, offset = 2;
      if (length === 126) { if (data.length < 4) return; length = data.readUInt16BE(2); offset = 4; }
      else if (length === 127) { if (data.length < 10) return; length = Number(data.readBigUInt64BE(2)); offset = 10; }
      assert.equal((data[1] & 128) !== 0, true, 'native client must mask its frames');
      if (data.length < offset + 4 + length) return;
      const mask = data.subarray(offset, offset + 4); offset += 4;
      const bytes = Buffer.from(data.subarray(offset, offset + length));
      for (let index = 0; index < bytes.length; index++) bytes[index] ^= mask[index % 4];
      this.buffer = data.subarray(offset + length);
      const opcode = data[0] & 15;
      if (opcode === 8) { this.closeCode = bytes.length >= 2 ? bytes.readUInt16BE() : 1005; if (!this.socket.destroyed) this.socket.end(wireFrame(8, bytes)); continue; }
      if (opcode === 9) { this.socket.write(wireFrame(10, bytes)); continue; }
      if (opcode === 10) continue;
      assert.ok(opcode === 1 || opcode === 0, 'fixture accepts text frames');
      this.fragments.push(bytes);
      if (!(data[0] & 128)) continue;
      const frame = JSON.parse(Buffer.concat(this.fragments).toString('utf8')); this.fragments = [];
      const pending = frame.type === 'response' ? this.pending.get(frame.id) : undefined;
      if (pending) { this.pending.delete(frame.id); clearTimeout(pending.timer); pending.resolve(frame); }
      else this.messages.push(frame);
    }
  }
  send(frame) { this.socket.write(wireFrame(1, JSON.stringify(frame))); }
  raw(text) { this.socket.write(wireFrame(1, text)); }
  connected(number = 1) { this.send({ type: 'connected', endpoint, connection_id: 'dcn_' + String(number).padStart(32, '0') }); }
  call(pathname, body, method = 'POST') {
    const id = 'wire-' + (++this.count);
    const promise = new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.pending.delete(id); reject(new Error('fixture response deadline expired')); }, 15000);
      this.pending.set(id, { resolve, reject, timer });
    });
    this.send({ type: 'request', id, method, path: pathname, ...(body === undefined ? {} : { body }) });
    return promise;
  }
  destroy() { this.socket.destroy(); }
}

async function fixture(options = {}, createOwner = optionsIn => createRustReverseDevice({ ...rustBase, ...optionsIn })) {
  const root = await mkdtemp(join(tmpdir(), 'sdk-reverse-device-'));
  const connections = new Queue(), peers = new Set();
  const server = createServer((_request, response) => { response.writeHead(404); response.end(); });
  server.on('upgrade', (request, socket, head) => {
    const accept = createHash('sha1').update(request.headers['sec-websocket-key'] + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
    socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
    const peer = new Peer(socket); peers.add(peer); connections.push(peer);
    if (head.length) peer.feed(head);
  });
  server.listen(0, '127.0.0.1'); await once(server, 'listening');
  let tokenCalls = 0;
  const saved = [];
  let owner;
  try {
    owner = createOwner({
      deviceId: 'sdk-reverse-fixture', credential,
      // Same default closed set the legacy fixture used; a case narrows it through its own wrapper.
      scope: { operations: [...DEVICE_OPERATION_GRANTS], read_roots: [parse(root).root], write_roots: [parse(root).root], deny_roots: [], allow_unsandboxed: false },
      connectUrl: `ws://127.0.0.1:${server.address().port}${DEVICE_ENDPOINT_ROUTES.connect.path}`,
      getProductToken: () => 'fresh-product-jwt-' + (++tokenCalls),
      onEndpoint: value => { saved.push(value); },
      ...options,
    });
  } catch (error) {
    // A refused owner must not leave a listening server behind; that would hang the runner.
    await new Promise(resolveClose => server.close(resolveClose));
    await rm(root, { recursive: true, force: true });
    throw error;
  }
  return {
    root, owner, connections, saved, tokenCalls: () => tokenCalls,
    async connect(number = 1) { const peer = await connections.next(); const hello = await peer.messages.next(); peer.connected(number); return { peer, hello }; },
    async close() {
      const errors = [];
      try { await owner.close(); }
      catch (error) { errors.push(error); }
      finally {
        for (const peer of peers) { try { peer.destroy(); } catch (error) { errors.push(error); } }
        try { await new Promise((resolveClose, reject) => server.close(error => error ? reject(error) : resolveClose())); } catch (error) { errors.push(error); }
        try { await rm(root, { recursive: true, force: true }); } catch (error) { errors.push(error); }
      }
      if (errors.length === 1) throw errors[0];
      if (errors.length > 1) throw new AggregateError(errors, 'Reverse device fixture shutdown failed');
    },
  };
}

async function requestClient(peer, identity, authorization = auth()) {
  const capsRequest = { protocol_version: DEVICE_PROTOCOL_VERSION, device_id: identity.device_id, request_id: randomUUID(), operation: 'capabilities', authorization, params: {} };
  const cap = await peer.call('/v1/device', capsRequest);
  assert.equal(cap.body.state, 'completed');
  const fields = { protocol_version: DEVICE_PROTOCOL_VERSION, device_id: identity.device_id, runtime_instance_id: identity.runtime_instance_id, authorization, ...makeAdmissionFields(cap.body.result.admission_clock) };
  return {
    caps: cap.body.result,
    request: (operation, params) => ({ ...structuredClone(fields), request_id: randomUUID(), operation, params }),
    async call(operation, params) {
      const request = this.request(operation, params);
      const response = await peer.call('/v1/device', request);
      if (response.body) {
        assert.equal(response.body.request_id, request.request_id);
        assert.equal(response.body.request_fingerprint, requestFingerprint(request));
        assert.equal(response.body.operation, operation);
        assert.equal(response.body.device_id, identity.device_id);
        assert.equal(response.body.runtime_instance_id, identity.runtime_instance_id);
      }
      return response;
    },
  };
}

test('SDK Rust reverse Device preserves WS admission, result pairing and identity across reconnects', { timeout: 30000 }, async () => {
  const f = await fixture({}, ({ scope, ...options }) => createRustReverseDevice({ ...options, executablePath: binary,
    scope: { ...scope, operations: scope.operations.filter(operation => operation !== 'file.delete') } }));
  try {
    const starting = f.owner.start();
    const { peer, hello } = await f.connect();
    const connection = await starting;
    const identity = await f.owner.identity();
    assert.equal(hello.type, 'hello');
    assert.equal(hello.device_id, identity.device_id);
    assert.equal(hello.token, 'fresh-product-jwt-1');
    assert.equal(Object.hasOwn(hello, 'endpoint'), false, 'the first hello carries no saved endpoint');
    assert.equal(connection.runtimeInstanceId, identity.runtime_instance_id);
    assert.equal(f.saved.length, 1, 'the engine-produced endpoint is persisted before any request can run');

    const client = await requestClient(peer, identity);
    assert.equal(Object.hasOwn(client.caps, 'kind'), false);
    assert.equal(client.caps.file_create_new, true);
    const filename = join(f.root, 'rust.bin');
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
    await rejected({ authorization: wrongBearer }, 'CREDENTIAL_INVALID');
    // A different product cannot borrow the original caller's admission sample.
    await rejected({ authorization: wrongProduct }, 'ADMISSION_CLOCK_UNVERIFIABLE');
    await rejected({ authorization: wrongContext }, 'ADMISSION_CLOCK_UNVERIFIABLE');
    await rejected({ runtime_instance_id: 'previous-runtime' }, 'RUNTIME_INSTANCE_MISMATCH');
    assert.deepEqual(await readdir(f.root), []);
    const { body: written } = await peer.call('/v1/device', write);
    assert.equal(written.state, 'completed');
    assert.equal(written.request_fingerprint, requestFingerprint(write));
    assert.deepEqual(await readFile(filename), bytes);
    // The scope stays closed after an authenticated connection.
    assert.equal((await client.call('exec', { root: f.root, file_mutation: { action: 'delete', path: 'rust.bin' } })).body.error.code, 'PERMISSION_DENIED');
    assert.equal((await client.call('exec', { root: f.root, cwd: f.root, command: 'exit 0', timeout_ms: 1000,
      max_output_bytes: 0, background_on_budget: false, policy: { apply_sandbox: false, outside_sandbox: false } })).body.error.code, 'PERMISSION_DENIED');

    await f.owner.disconnect();
    await peer.closed;
    assert.equal(f.owner.connection(), undefined);
    assert.deepEqual(await f.owner.identity(), identity, 'the Runtime survives a disconnect');
    const restarting = f.owner.start();
    const second = await f.connect(2);
    await restarting;
    assert.equal(second.hello.endpoint, connection.endpoint, 'a resumed hello names the persisted endpoint');
    assert.equal(second.hello.runtime_instance_id, identity.runtime_instance_id);
    assert.equal(second.hello.token, 'fresh-product-jwt-2');
    const read = client.request('file.read', { root: f.root, path: 'rust.bin', offset: 0, length: bytes.length });
    const { body: readResult } = await second.peer.call('/v1/device', read);
    assert.equal(readResult.state, 'completed');
    assert.equal(readResult.result.data_b64, bytes.toString('base64'));
  } finally { await f.close(); }
});

test('real reverse Device keeps Bash, List and file requests independent', { timeout: 30000 }, async () => {
  const f = await fixture({}, ({ scope, ...options }) => createRustReverseDevice({
    ...options, executablePath: binary,
    allowHttpMcp: true, stdioMcp: { cwd: tmpdir() },
    scope: { ...scope, read_roots: [parse(tmpdir()).root], write_roots: [parse(tmpdir()).root],
      allow_unsandboxed: true },
  }));
  try {
    const starting = f.owner.start();
    const { peer } = await f.connect();
    await starting;
    const client = await requestClient(peer, await f.owner.identity());
    const exec = command => client.call('exec', { root: f.root, cwd: f.root, command,
      timeout_ms: 12000, max_output_bytes: 4096, background_on_budget: false,
      policy: { apply_sandbox: false, outside_sandbox: false } });
    const windows = process.platform === 'win32';
    const first = exec(windows
      ? "Set-Content started ready; while (!(Test-Path release)) { Start-Sleep -Milliseconds 25 }; Write-Output first"
      : "printf ready > started; while [ ! -f release ]; do /bin/sleep 0.03; done; printf first");
    void first.catch(() => {});
    try {
      const deadline = performance.now() + 8000;
      while (!(await readdir(f.root)).includes('started')) {
        assert.ok(performance.now() < deadline, 'the first command must start');
        await new Promise(resolvePoll => setTimeout(resolvePoll, 20));
      }
      const second = await exec(windows ? 'Write-Output second' : 'printf second');
      assert.equal(second.body.result.output.trim(), 'second');
      const write = await client.call('file.write', { root: f.root, path: 'SKILL.md', data_b64: 'c2tpbGw=' });
      assert.equal(write.body.state, 'completed');
      const list = await client.call('file.list', { root: f.root, path: '.' });
      assert.ok(list.body.result.entries.some(entry => entry.name === 'SKILL.md'));
      const reads = await Promise.all(Array.from({ length: 70 }, () => client.call('file.read', {
        root: f.root, path: 'SKILL.md', offset: 0, length: 5,
      })));
      assert.ok(reads.every(read => read.body?.result?.data_b64 === 'c2tpbGw='));
    } finally {
      await writeFile(join(f.root, 'release'), '');
    }
    assert.equal((await first).body.result.output.trim(), 'first');
  } finally {
    await f.close();
  }
});

if (process.platform === 'win32') test('product-equivalent Rust reverse bridge executes with the Windows sandbox', { timeout: 30000 }, async () => {
  const nativeRoot = parse(tmpdir()).root;
  const f = await fixture({}, ({ scope, ...options }) => createRustReverseDevice({
    ...options, executablePath: binary,
    allowHttpMcp: false, stdioMcp: { cwd: tmpdir() },
    scope: { ...scope, read_roots: [nativeRoot], write_roots: [nativeRoot], allow_unsandboxed: false },
  }));
  try {
    const starting = f.owner.start();
    const { peer } = await f.connect();
    await starting;
    const client = await requestClient(peer, await f.owner.identity());
    assert.equal(client.caps.sandbox, 'none');
    const reply = await client.call('capabilities', { probe_sandbox: true });
    assert.equal(reply.body.state, 'completed', JSON.stringify(reply.body));
    const verified = reply.body.result;
    assert.equal(verified.sandbox, 'windows-acl-write');
    assert.deepEqual(verified.sandbox_features, { read_deny: false, write_deny: false, multiple_write_roots: true, enforcement: 'partial' });
    const cwd = f.root;
    await mkdir(join(cwd, 'allowed'));
    await mkdir(join(cwd, 'forbidden'));
    const response = await client.call('exec', { root: cwd, cwd, timeout_ms: 10000, max_output_bytes: 4096, background_on_budget: false,
      command: 'Set-Content allowed/marker.txt verified -ErrorAction Stop; Set-Content forbidden/marker.txt denied -ErrorAction Stop',
      policy: { apply_sandbox: true, outside_sandbox: false, sandbox_paths: { writable: [join(cwd, 'allowed'), verified.directories.tmp] } },
    });
    assert.equal(response.body.state, 'completed', JSON.stringify(response.body));
    assert.notEqual(response.body.result.exit_code, 0);
    assert.equal((await readFile(join(cwd, 'allowed/marker.txt'), 'utf8')).trim(), 'verified');
    await assert.rejects(readFile(join(cwd, 'forbidden/marker.txt')), { code: 'ENOENT' });
  } finally { await f.close(); }
});

test('an invalid frame body is refused before the Runtime and the socket keeps serving', { timeout: 30000 }, async () => {
  const f = await fixture();
  try {
    const starting = f.owner.start();
    const { peer } = await f.connect();
    await starting;
    const identity = await f.owner.identity();
    // A well-framed request whose body is not a device protocol request: the protocol layer refuses it
    // before any Runtime dispatch. The reply is correlated, not sent, and the socket stays open.
    const invalid = await peer.call('/v1/device', { not: 'a-request' });
    assert.equal(invalid.type, 'response');
    assert.equal(invalid.error.dispatch_stage, 'not_sent');
    assert.equal(invalid.error.result_certainty, 'not_executed');
    assert.ok(['INVALID_ARGUMENT', 'DEVICE_PROTOCOL_INCOMPATIBLE', 'DEVICE_PROTOCOL_TOO_OLD'].includes(invalid.error.code), invalid.error.code);
    const client = await requestClient(peer, identity);
    assert.equal(Object.hasOwn(client.caps, 'kind'), false);
    // Duplicate JSON keys fail device-protocol parsing: a policy violation that retires only this
    // connection, and the Runtime is untouched. (Same trigger the legacy fixture proved.)
    peer.raw('{"type":"request","id":"duplicate","id":"other","method":"GET","path":"/v1/device/identity"}');
    await peer.closed;
    assert.equal(peer.closeCode, DEVICE_ENDPOINT_CLOSE_CODES.policy_violation);
    assert.equal(f.owner.connection(), undefined);
    assert.deepEqual(await f.owner.identity(), identity, 'the Runtime is untouched by a refused frame');
  } finally { await f.close(); }
});
