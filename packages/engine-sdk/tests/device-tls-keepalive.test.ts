/* @proves DV-39 */
import assert from 'node:assert/strict';
import { once } from 'node:events';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { createServer } from 'node:https';
import type { Socket } from 'node:net';
import type { Duplex } from 'node:stream';
import test, { type TestContext } from 'node:test';
import { DEVICE_CONTRACT_DIGEST, assertDeviceRequestV11 } from '@anywhere-x/device-protocol/v11';
import { connectDevice } from '../dist/device-client.js';
import { DeviceHttpNotSent, deviceHttpsFetch } from '../dist/device-https-fetch.js';
import { certificate } from './device-tls-fixture.ts';
import { context, reply } from './device-v11-fixture.ts';

const authority = certificate('keep-alive fixture CA');
const unrelated = certificate('unrelated keep-alive fixture CA');
const leaf = certificate('localhost', authority);

async function listen(t: TestContext, handler: (req: IncomingMessage, res: ServerResponse) => void,
  { cert, key }: Pick<typeof leaf, 'cert' | 'key'> = leaf) {
  const server = createServer({ cert, key, keepAliveTimeout: 60_000 }, handler);
  const sockets = new Set<Duplex>();
  const secure: Socket[] = [];
  server.on('connection', socket => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
  });
  server.on('secureConnection', socket => secure.push(socket));
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  t.after(() => new Promise<void>(resolve => {
    server.close(() => resolve());
    for (const socket of sockets) socket.destroy();
  }));
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  return { origin: `https://127.0.0.1:${address.port}`, secure };
}

const credentials = ['test-credential-a', 'test-credential-b'];
const connectOptions = (endpoint: string, index = 0, tlsCaPem = authority.cert) => ({
  endpoint, tlsCaPem, credential: credentials[index], authContext: context(), root: '/fixture', timeoutMs: 5000,
});

async function deviceReply(req: IncomingMessage) {
  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(chunk);
  if (req.method === 'GET') return { operation: 'identity', auth: -1, payload: {
    protocol_version: 11, device_id: 'fixture-device', runtime_instance_id: 'fixture-instance', contract_digest: DEVICE_CONTRACT_DIGEST,
  } };
  const request: unknown = JSON.parse(Buffer.concat(chunks).toString());
  assertDeviceRequestV11(request);
  const authorization = request.authorization.device_auth;
  const auth = authorization.scheme === 'bearer' && typeof authorization.credential === 'string'
    ? credentials.indexOf(authorization.credential) : -1;
  const operation = request.operation;
  const payload = reply(request);
  if (operation === 'terminal.open') {
    return { operation, auth, payload: { ...payload, result_certainty: 'known', result: {
      terminal_id: 'fixture-terminal', device_id: 'fixture-device', state: 'running', cols: 80, rows: 24,
    } } };
  }
  if (operation === 'terminal.output') {
    return { operation, auth, payload: { ...payload, result: {
      terminal_id: 'fixture-terminal', mode: 'follow', stream_id: 'fixture-stream', base_offset: 0, next_offset: 0,
    } } };
  }
  return { operation, auth, payload };
}

function json(res: ServerResponse, payload: unknown) {
  res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(payload));
}

test('terminal open and another SDK instance share one TLS connection only for the exact origin and CA', { timeout: 12_000 }, async t => {
  const calls: { path?: string; operation: string; auth: number; socket: Socket }[] = [];
  const handler = async (req: IncomingMessage, res: ServerResponse) => {
    try {
      const { operation, auth, payload } = await deviceReply(req);
      calls.push({ path: req.url, operation, auth, socket: req.socket });
      json(res, payload);
    } catch {
      res.destroy();
    }
  };
  const { origin, secure } = await listen(t, handler);
  const opened = await (await connectDevice(connectOptions(`${origin}/first/`))).terminalOpen(undefined, { cols: 80, rows: 24 });
  assert.equal(opened.terminal_id, 'fixture-terminal');
  await connectDevice(connectOptions(`${origin}/second`, 1));
  assert.equal(secure.length, 1);
  const requests = calls.map(({ path, operation, auth }) => [path, operation, auth]);
  assert.deepEqual(requests[0], ['/first/v1/device/identity', 'identity', -1]);
  const firstCapabilities = requests.slice(1, -3);
  assert.ok(firstCapabilities.length >= 1);
  for (const request of firstCapabilities) assert.deepEqual(request, ['/first/v1/device', 'capabilities', 0]);
  assert.deepEqual(requests.slice(-3), [
    ['/first/v1/device', 'terminal.open', 0],
    ['/second/v1/device/identity', 'identity', -1], ['/second/v1/device', 'capabilities', 1],
  ]);

  const before = calls.length;
  await assert.rejects(connectDevice(connectOptions(origin, 0, unrelated.cert)), { code: 'DEVICE_TLS_VERIFICATION_FAILED' });
  assert.equal(calls.length, before);
  await connectDevice(connectOptions(origin, 0, `${authority.cert}\n`));
  assert.notEqual(calls.at(-1)?.socket, calls[0].socket, 'a byte-distinct CA bundle must create a different pool');
  await connectDevice(connectOptions(origin));
  assert.equal(calls.at(-1)?.socket, calls[0].socket);

  const other = await listen(t, handler);
  await connectDevice(connectOptions(other.origin));
  assert.equal(other.secure.length, 1);
  assert.notEqual(calls.at(-1)?.socket, calls[0].socket);
});

test('an open terminal stream uses a dedicated socket, and abort closes the stream without disturbing JSON requests', { timeout: 12_000 }, async t => {
  const streamSockets = new Set<Socket>();
  const closed = Promise.withResolvers<void>();
  const { origin, secure } = await listen(t, async (req, res) => {
    try {
      const { operation, payload } = await deviceReply(req);
      if (operation !== 'terminal.output') return json(res, payload);
      streamSockets.add(req.socket);
      req.socket.once('close', () => closed.resolve());
      res.writeHead(200, { 'Content-Type': 'text/event-stream' });
      res.write(`event: response\ndata: ${JSON.stringify(payload)}\n\n`);
      res.write('event: stream\ndata: {"stream_id":"fixture-stream","seq":"1","kind":"data","data_b64":"YQ==","base_offset":0,"next_offset":1}\n\n');
    } catch {
      res.destroy();
    }
  });
  const client = await connectDevice(connectOptions(origin));
  const controller = new AbortController();
  const follow = client.terminalOutput('fixture-terminal', 0, { follow: true, signal: controller.signal });
  assert.deepEqual(await follow.next(), { done: false, value: { event: 'output', data_base64: 'YQ==', base_offset: 0, next_offset: 1 } });
  assert.equal(secure.length, 2);
  assert.deepEqual([...streamSockets], [secure[1]]);
  await connectDevice(connectOptions(origin, 1));
  assert.equal(secure.length, 2, 'ordinary requests must reuse their original socket while SSE stays open');
  const end = follow.next();
  controller.abort();
  assert.equal((await end).done, true);
  await closed.promise;
  await connectDevice(connectOptions(origin));
  assert.equal(secure.length, 2);
});

test('concurrent short requests use at most eight sockets and queued abort does not reach the server', { timeout: 12_000 }, async t => {
  const held = new Set<ServerResponse>();
  const saturated = Promise.withResolvers<void>();
  const paths: string[] = [];
  const { origin, secure } = await listen(t, (req, res) => {
    paths.push(req.url!);
    if (req.url === '/hold') {
      held.add(res);
      if (held.size === 8) saturated.resolve();
    } else res.end('ok');
  });
  const fetch = deviceHttpsFetch(origin, authority.cert);
  const get = async (path: string, signal = t.signal, beforeSend?: () => void) => (await fetch(new URL(path, origin), {
    method: 'GET', headers: {}, signal, redirect: 'error', beforeSend,
  })).text();
  const holding = Promise.all(Array.from({ length: 8 }, () => get('/hold')));
  await saturated.promise;
  const requests = Promise.all(Array.from({ length: 32 }, () => get('/ok')));
  const controller = new AbortController();
  let checked = false;
  const cancelled = assert.rejects(get('/cancelled', controller.signal, () => { checked = true; }),
    error => error instanceof DeviceHttpNotSent && error.cause === controller.signal.reason);
  controller.abort();
  await cancelled;
  let closed = 0;
  const excessClosed = Promise.withResolvers<void>();
  for (const socket of secure) socket.once('close', () => { if (++closed === 6) excessClosed.resolve(); });
  for (const res of held) res.end('ok');
  assert.deepEqual(await holding, Array(8).fill('ok'));
  assert.deepEqual(await requests, Array(32).fill('ok'));
  assert.equal(secure.length, 8);
  assert.equal(paths.includes('/cancelled'), false);
  assert.equal(checked, false);
  await excessClosed.promise;
  assert.equal(await get('/ok'), 'ok');
  assert.equal(secure.length, 8, 'at least one idle socket must still be available');
});

test('a queued POST respects settings revoked while waiting and returns its socket slot', { timeout: 12_000 }, async t => {
  const held: ServerResponse[] = [];
  const saturated = Promise.withResolvers<void>();
  let posts = 0;
  const { origin, secure } = await listen(t, (req, res) => {
    if (req.method === 'POST') posts++;
    if (req.url === '/hold') {
      held.push(res);
      if (held.length === 8) saturated.resolve();
    } else res.end('ok');
  });
  const fetch = deviceHttpsFetch(origin, authority.cert);
  const send = async (path: string, init?: { beforeSend: () => void }) => (await fetch(new URL(path, origin), {
    method: init ? 'POST' : 'GET', headers: {}, body: init ? '{}' : undefined,
    signal: t.signal, redirect: 'error', ...init,
  })).text();
  const holding = Promise.all(Array.from({ length: 8 }, () => send('/hold')));
  try {
    await saturated.promise;
    let revoked = false;
    let checks = 0;
    const cause = Object.assign(new Error('Fixture settings changed'), { code: 'DEVICE_SETTINGS_CHANGED' });
    const refused = assert.rejects(send('/write', { beforeSend: () => {
      checks++;
      if (revoked) throw cause;
    } }), error => error instanceof DeviceHttpNotSent && error.cause === cause);
    assert.equal(checks, 0, 'the guard runs only when the queued request can send');
    revoked = true;
    held[0].end('ok');
    await refused;
    assert.equal(checks, 1);
    assert.equal(await send('/next'), 'ok', 'the released slot is usable while the other seven requests are still held');
    assert.equal(posts, 0);
    assert.equal(secure.length, 8);
  } finally {
    for (const res of held) if (!res.writableEnded) res.end('ok');
    assert.deepEqual(await holding, Array(8).fill('ok'));
  }
});

test('the pool cache evicts an idle binding without closing an in-flight request', { timeout: 12_000 }, async t => {
  const held = Promise.withResolvers<ServerResponse>();
  const { origin, secure } = await listen(t, (req, res) => {
    if (req.url === '/hold') held.resolve(res);
    else res.end('ok');
  });
  const get = async (suffix: number, path = '/') => {
    const fetch = deviceHttpsFetch(origin, authority.cert + ' '.repeat(suffix));
    return (await fetch(new URL(path, origin), { method: 'GET', headers: {}, signal: t.signal, redirect: 'error' })).text();
  };
  const active = get(0, '/hold');
  const heldResponse = await held.promise;
  assert.equal(await get(1), 'ok');
  await Promise.all([
    once(secure[1], 'close', { signal: AbortSignal.timeout(2000) }),
    (async () => { for (let i = 2; i <= 16; i++) assert.equal(await get(i), 'ok'); })(),
  ]);
  assert.equal(secure[0].destroyed, false);
  assert.equal(secure.length, 17);
  heldResponse.end('ok');
  assert.equal(await active, 'ok');
  assert.equal(await get(0), 'ok');
  assert.equal(secure.length, 17, 'the oldest, active binding could not be evicted');
});

for (const earliest of ['leaf', 'intermediate', 'root'] as const) {
  test(`the next request replaces an idle socket when its ${earliest} certificate reaches expiry`, { timeout: 12_000 }, async t => {
    const expiry = '401231235959Z';
    const expiresAt = Date.UTC(2040, 11, 31, 23, 59, 59);
    const root = certificate('expiry fixture root', undefined, 'valid', { validTo: earliest === 'root' ? expiry : undefined });
    const issuer = certificate('expiry fixture intermediate', root, 'valid', {
      ca: true, validTo: earliest === 'intermediate' ? expiry : undefined,
    });
    const peer = certificate('localhost', issuer, 'valid', { validTo: earliest === 'leaf' ? expiry : undefined });
    let held: ServerResponse | undefined;
    let requests = 0;
    const { origin, secure } = await listen(t, (req, res) => {
      requests++;
      if (req.url === '/hold') {
        held = res;
        res.flushHeaders();
      } else res.end('ok');
    }, { key: peer.key, cert: peer.cert + issuer.cert });
    const fetch = deviceHttpsFetch(origin, root.cert);
    const get = (path = '/') => fetch(new URL(path, origin), { method: 'GET', headers: {}, signal: t.signal, redirect: 'error' });
    let now = expiresAt - 1;
    t.mock.method(Date, 'now', () => now);
    const active = await get('/hold');
    assert.equal(await (await get()).text(), 'ok');
    assert.equal(await (await get()).text(), 'ok');
    assert.equal(secure.length, 2, 'the second short request uses the same idle socket before expiry');

    // OpenSSL uses real time, so the replacement handshake succeeds in this fixture.
    now = expiresAt;
    assert.equal(await (await get()).text(), 'ok');
    assert.equal(secure.length, 3, 'the next request performs a new TLS handshake at expiry');
    assert.equal(requests, 4);
    assert.ok(held);
    held.end('complete');
    assert.equal(await active.text(), 'complete');
  });
}

test('an idle pooled TLS socket closes before the peer idle deadline and the next request reconnects', { timeout: 12_000 }, async t => {
  const { origin, secure } = await listen(t, (_req, res) => res.writeHead(204).end());
  const fetch = deviceHttpsFetch(origin, authority.cert);
  const get = () => fetch(new URL(origin), { method: 'GET', headers: {}, signal: t.signal, redirect: 'error' });
  assert.equal((await get()).body, null);
  const closed = once(secure[0], 'close', { signal: t.signal });
  assert.equal((await get()).status, 204);
  assert.equal(secure.length, 1);
  await closed;
  assert.equal((await get()).status, 204);
  assert.equal(secure.length, 2);
});
