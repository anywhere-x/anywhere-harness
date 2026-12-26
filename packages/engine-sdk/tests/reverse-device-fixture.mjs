// Shared fixture for the SDK's reverse-device tests that drive a real Rust Device binary over the
// SDK's WS connector: a small RFC6455 peer using only Node builtins (not shipped by the package),
// a loopback Engine stand-in, and an admitted request client.
// It is a superset of the helpers the device-runtime fixture provided, so cases move between the two
// suites without changing their bodies. It is not a test file and is never collected on its own.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, parse, resolve } from 'node:path';
import { createRustReverseDevice } from '../dist/index.js';
import { DEVICE_ENDPOINT_ROUTES, DEVICE_OPERATION_GRANTS, DEVICE_PROTOCOL_VERSION, makeAdmissionFields, requestFingerprint, validateDeviceDefinition } from '@anywhere-x/device-protocol';

const sdkRoot = resolve(import.meta.dirname, '../..');
// The standard suite hands the Device binary it built in the same round; a bare run falls back to
// the ordinary debug artifact, exactly as reverse-device-sdk.test.mjs does.
export const binary = process.env.ANYWHERE_TEST_DEVICE_BIN
  ? resolve(process.env.ANYWHERE_TEST_DEVICE_BIN)
  : resolve(sdkRoot, 'engine', process.env.CARGO_TARGET_DIR ?? 'target', 'debug',
    process.platform === 'win32' ? 'anywhere-device.exe' : 'anywhere-device');

// The same product and bearer the device-runtime fixture used, so moved cases keep their bytes.
export const product = { product_id: 'node-connector-fixture', product_auth_version: '1', product_key_version: '1' };
export const credential = 'node-device-operation-fixture';
// The Engine-side endpoint the peer acknowledges; a replacement case pins the second owner to the same one.
export const endpoint = 'dep_' + 'e'.repeat(32);
export const auth = () => ({ stage: 'device_dispatch', transport: 'ws', auth_context: { kind: 'direct_device', authorization_context_id: 'selected-device', ...product }, device_auth: { scheme: 'bearer', credential } });

export class Queue {
  items = [];
  waiters = [];
  push(item) { const waiter = this.waiters.shift(); if (waiter) waiter(item); else this.items.push(item); }
  next() {
    if (this.items.length) return Promise.resolve(this.items.shift());
    return new Promise((resolveItem, reject) => {
      const done = item => { clearTimeout(timer); resolveItem(item); };
      const timer = setTimeout(() => { this.waiters = this.waiters.filter(value => value !== done); reject(new Error('fixture event deadline expired')); }, 15000);
      this.waiters.push(done);
    });
  }
}

export function wireFrame(opcode, bytes = Buffer.alloc(0)) {
  if (typeof bytes === 'string') bytes = Buffer.from(bytes);
  const header = Buffer.alloc(bytes.length < 126 ? 2 : bytes.length <= 65535 ? 4 : 10);
  header[0] = 0x80 | opcode;
  if (header.length === 2) header[1] = bytes.length;
  else if (header.length === 4) { header[1] = 126; header.writeUInt16BE(bytes.length, 2); }
  else { header[1] = 127; header.writeBigUInt64BE(BigInt(bytes.length), 2); }
  return Buffer.concat([header, bytes]);
}

export class Peer {
  messages = new Queue();
  pending = new Map();
  count = 0;
  received = [];
  closeCode;
  closed = new Promise(resolveClosed => { this.resolveClosed = resolveClosed; });
  closeReceived = new Promise(resolveClose => { this.resolveCloseReceived = resolveClose; });
  respondToClose = true;
  pongs = new Queue();
  constructor(socket, url, head) {
    this.socket = socket;
    this.url = url;
    this.buffer = Buffer.alloc(0);
    this.fragments = [];
    socket.on('error', () => {});
    socket.on('close', () => {
      for (const item of this.pending.values()) { clearTimeout(item.timer); item.reject(new Error('fixture peer closed')); }
      this.pending.clear(); this.resolveClosed();
    });
    socket.on('data', chunk => this.feed(chunk));
    if (head?.length) this.feed(head);
  }
  feed(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    for (;;) {
      const data = this.buffer;
      if (data.length < 2) return;
      let length = data[1] & 127, offset = 2;
      if (length === 126) { if (data.length < 4) return; length = data.readUInt16BE(2); offset = 4; }
      else if (length === 127) { if (data.length < 10) return; length = Number(data.readBigUInt64BE(2)); offset = 10; }
      const masked = (data[1] & 128) !== 0;
      assert.equal(masked, true, 'native client must mask its frames');
      if (data.length < offset + 4 + length) return;
      const mask = data.subarray(offset, offset + 4); offset += 4;
      const bytes = Buffer.from(data.subarray(offset, offset + length));
      for (let index = 0; index < bytes.length; index++) bytes[index] ^= mask[index % 4];
      this.buffer = data.subarray(offset + length);
      const opcode = data[0] & 15;
      if (opcode === 8) { this.closeCode = bytes.length >= 2 ? bytes.readUInt16BE() : 1005; this.resolveCloseReceived(); if (this.respondToClose && !this.socket.destroyed) this.socket.end(wireFrame(8, bytes)); continue; }
      if (opcode === 9) { this.socket.write(wireFrame(10, bytes)); continue; }
      if (opcode === 10) { this.pongs.push(bytes); continue; }
      assert.ok(opcode === 1 || opcode === 0, 'fixture accepts text frames');
      this.fragments.push(bytes);
      if (!(data[0] & 128)) continue;
      const frame = JSON.parse(Buffer.concat(this.fragments).toString('utf8')); this.fragments = [];
      this.received.push(frame);
      const pending = frame.type === 'response' ? this.pending.get(frame.id) : undefined;
      if (pending) { this.pending.delete(frame.id); clearTimeout(pending.timer); pending.resolve(frame); }
      else this.messages.push(frame);
    }
  }
  send(frame) { this.socket.write(wireFrame(1, JSON.stringify(frame))); }
  raw(text) { this.socket.write(wireFrame(1, text)); }
  ping(bytes) { this.socket.write(wireFrame(9, bytes)); }
  connected(number = 1, endpoint = 'dep_' + 'e'.repeat(32)) { this.send({ type: 'connected', endpoint, connection_id: 'dcn_' + String(number).padStart(32, '0') }); }
  call(pathname, body, method = 'POST') {
    const id = 'wire-' + (++this.count);
    const promise = new Promise((resolveCall, reject) => {
      const timer = setTimeout(() => { this.pending.delete(id); reject(new Error('fixture response deadline expired')); }, 15000);
      this.pending.set(id, { resolve: resolveCall, reject, timer });
    });
    this.send({ type: 'request', id, method, path: pathname, ...(body === undefined ? {} : { body }) });
    return promise;
  }
  destroy() { this.socket.destroy(); }
}

// Same shape as the device-runtime fixture: `options` override the connection options, `createOwner`
// wraps the connector (the default is the SDK's Rust reverse Device), `endpoint` is the Engine-side
// endpoint the peer acknowledges and may be overridden for a replacement case.
export async function fixture(options = {}, createOwner = optionsIn => createRustReverseDevice({ ...optionsIn, executablePath: binary })) {
  const acknowledged = options.endpoint ?? endpoint;
  const root = await mkdtemp(join(tmpdir(), 'sdk-reverse-device-'));
  const connections = new Queue(), peers = new Set();
  const server = createServer((_request, response) => { response.writeHead(404); response.end(); });
  server.on('upgrade', (request, socket, head) => {
    const accept = createHash('sha1').update(request.headers['sec-websocket-key'] + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
    socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
    const peer = new Peer(socket, request.url, head); peers.add(peer); connections.push(peer);
  });
  server.listen(0, '127.0.0.1'); await once(server, 'listening');
  let tokenCalls = 0;
  const saved = [];
  let owner;
  const connection = {
    deviceId: 'node-reverse-fixture', credential, enablePty: false,
    scope: { operations: [...DEVICE_OPERATION_GRANTS], read_roots: [root, parse(root).root], write_roots: [parse(root).root], deny_roots: [], allow_unsandboxed: true },
    connectUrl: `ws://127.0.0.1:${server.address().port}${DEVICE_ENDPOINT_ROUTES.connect.path}`,
    getProductToken: () => 'fresh-product-jwt-' + (++tokenCalls),
    onEndpoint: value => { saved.push(value); },
    ...options,
  };
  try {
    owner = createOwner(connection);
  } catch (error) {
    // A refused owner must not leave a listening server behind; that would hang the runner.
    await new Promise(resolveClose => server.close(resolveClose));
    await rm(root, { recursive: true, force: true });
    throw error;
  }
  return {
    root, owner, connections, saved, tokenCalls: () => tokenCalls,
    async connect(number = 1) { const peer = await connections.next(); const hello = await peer.messages.next(); peer.connected(number, acknowledged); return { peer, hello }; },
    async close() {
      const errors = [];
      try { await owner.close(); }
      catch (error) { errors.push(error); }
      finally {
        for (const peer of peers) {
          try { peer.destroy(); } catch (error) { errors.push(error); }
        }
        try { await new Promise((resolveClose, reject) => server.close(error => error ? reject(error) : resolveClose())); }
        catch (error) { errors.push(error); }
        try { await rm(root, { recursive: true, force: true }); } catch (error) { errors.push(error); }
      }
      if (errors.length === 1) throw errors[0];
      if (errors.length > 1) throw new AggregateError(errors, 'Reverse device fixture shutdown failed');
    },
  };
}

export async function requestClient(peer, identity, authorization = auth()) {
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
        assert.equal(validateDeviceDefinition('response', response.body), true);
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
