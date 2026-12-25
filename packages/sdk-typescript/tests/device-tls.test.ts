/* @proves DV-26 DV-29 DV-31 DO-11 */
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer as httpServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { createServer as httpsServer } from 'node:https';
import type { Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { promisify } from 'node:util';
import { FileWriteError } from '@anywhere-x/device-protocol';
import { DEVICE_CONTRACT_DIGEST, assertDeviceRequestV11, type DeviceRequestV11 } from '@anywhere-x/device-protocol/v11';
import { connectDevice } from '../dist/device-client.js';
import { context, reply } from './device-v11-fixture.ts';
import { certificate } from './device-tls-fixture.ts';

const authority = certificate('fixture authority');
const otherAuthority = certificate('independent fixture authority');
const validLeaf = certificate('localhost', authority);
const otherLeaf = certificate('localhost', otherAuthority);
const credential = randomUUID();
const tlsFailure = { code: 'DEVICE_TLS_VERIFICATION_FAILED' };
const options = (endpoint: string, tlsCaPem?: string) => ({ endpoint, tlsCaPem, credential,
  timeoutMs: 5000, root: '/fixture', authContext: context() });

async function listen(t: TestContext, server: ReturnType<typeof httpServer> | ReturnType<typeof httpsServer>) {
  const sockets = new Set<Socket>();
  server.on('connection', socket => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  t.after(() => new Promise<void>(resolve => {
    server.close(() => resolve());
    for (const socket of sockets) socket.destroy();
  }));
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  return address.port;
}

type ReplyOverride = (req: IncomingMessage, res: ServerResponse, request?: DeviceRequestV11) => boolean | void;
async function serveDevice(t: TestContext, leaf = validLeaf, override?: ReplyOverride) {
  const calls: { path?: string; operation?: string; credentialMatched: boolean }[] = [];
  const server = httpsServer({ cert: leaf.cert, key: leaf.key }, async (req, res) => {
    try {
      const body: Buffer[] = [];
      for await (const chunk of req) body.push(chunk);
      const request: unknown = body.length ? JSON.parse(Buffer.concat(body).toString('utf8')) : undefined;
      if (request !== undefined) assertDeviceRequestV11(request);
      const auth = request?.authorization.device_auth;
      calls.push({ path: req.url, operation: request?.operation,
        credentialMatched: auth?.scheme === 'bearer' && auth.credential === credential });
      if (override?.(req, res, request)) return;
      if (req.method === 'GET' && req.url === '/v1/device/identity') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ protocol_version: 11, device_id: 'fixture-device',
          runtime_instance_id: 'fixture-instance', contract_digest: DEVICE_CONTRACT_DIGEST }));
      } else if (req.method === 'POST' && req.url === '/v1/device' && request) {
        const response = reply(request);
        if (request.operation === 'terminal.output') {
          const terminal = { terminal_id: request.params.terminal_id, mode: 'follow', stream_id: 'fixture-stream', base_offset: 0, next_offset: 0 };
          res.writeHead(200, { 'Content-Type': 'text/event-stream' });
          res.write(`event: response\ndata: ${JSON.stringify({ ...response, result: terminal })}\n\n`);
          res.end('event: stream\ndata: {"stream_id":"fixture-stream","seq":"1","kind":"end","state":"exited","exit_code":0}\n\n');
        } else {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          if (request.operation === 'file.stat') {
            res.end(JSON.stringify({ ...response, result: { exists: false, resolved_path: '/other/missing' } }));
          } else if (request.operation === 'file.write') {
            const bytes = Buffer.from(request.params.data_b64, 'base64');
            const result = { ok: true, size: bytes.length, content_hash: createHash('sha256').update(bytes).digest('hex'),
              modified_at: '2030-01-01T00:00:00.000Z' };
            res.end(JSON.stringify({ ...response, result, result_certainty: 'known' }));
          } else {
            res.end(JSON.stringify(response));
          }
        }
      } else {
        res.writeHead(404).end();
      }
    } catch {
      res.destroy();
    }
  });
  const port = await listen(t, server);
  return { endpoint: `https://127.0.0.1:${port}`, calls, server };
}

test('the explicit private CA covers v11 identity, authenticated files and terminal SSE on the same device', async t => {
  const device = await serveDevice(t);
  const client = await connectDevice(options(device.endpoint, authority.cert));
  assert.equal(client.deviceId, 'fixture-device');
  assert.equal((await client.withRoot('/other').withContext(context()).files.stat('missing')).exists, false);
  const bytes = Buffer.from('文件内容');
  const written = await client.files.write('示例', bytes, { requestId: 'verified-write' });
  assert.equal(written.request_id, 'verified-write');
  assert.equal(written.content_hash, createHash('sha256').update(bytes).digest('hex'));
  const terminal = [];
  for await (const event of client.terminalOutput('fixture-terminal', 0, { follow: true })) terminal.push(event);
  assert.deepEqual(terminal, [{ event: 'end', state: 'exited', reason: 'terminal_exited', exit_code: 0 }]);
  assert.deepEqual(device.calls.map(call => [call.path, call.operation, call.credentialMatched]), [
    ['/v1/device/identity', undefined, false], ['/v1/device', 'capabilities', true],
    ['/v1/device', 'capabilities', true], ['/v1/device', 'file.stat', true],
    ['/v1/device', 'capabilities', true], ['/v1/device', 'file.write', true],
    ['/v1/device', 'terminal.output', true],
  ]);
  const other = await serveDevice(t, otherLeaf);
  await assert.rejects(connectDevice(options(other.endpoint, authority.cert)), tlsFailure);
  await assert.rejects(connectDevice(options(device.endpoint)), tlsFailure);
  assert.equal(other.calls.length, 0);
  assert.equal(device.calls.length, 7);
});

test('the same HTTPS endpoint must declare the expected stable ID before receiving credentials', async t => {
  let discoveredId: string | undefined = 'fixture-device';
  const device = await serveDevice(t, validLeaf, (req, res) => {
    if (req.method !== 'GET' || req.url !== '/v1/device/identity') return;
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ protocol_version: 11, device_id: discoveredId,
      runtime_instance_id: 'fixture-instance', contract_digest: DEVICE_CONTRACT_DIGEST }));
    return true;
  });
  const opts = { ...options(device.endpoint, authority.cert), stableDeviceId: 'fixture-device' };
  assert.equal((await connectDevice(opts)).deviceId, opts.stableDeviceId);
  assert.equal(device.calls.find(call => call.operation === 'capabilities')?.credentialMatched, true);

  for (const [deviceId, code] of [
    ['replacement-device', 'DEVICE_PROTOCOL_VIOLATION'],
    [undefined, 'DEVICE_PROTOCOL_INCOMPATIBLE'],
  ] as const) {
    discoveredId = deviceId;
    const before = device.calls.length;
    await assert.rejects(connectDevice(opts), { code });
    assert.deepEqual(device.calls.slice(before), [
      { path: '/v1/device/identity', operation: undefined, credentialMatched: false },
    ]);
  }
});

test('the configured CA does not bypass hostname/SAN or certificate expiry', async t => {
  for (const variant of ['wrong-host', 'expired'] as const) {
    const device = await serveDevice(t, certificate('localhost', authority, variant));
    await assert.rejects(connectDevice(options(device.endpoint, authority.cert)), tlsFailure, variant);
    assert.equal(device.calls.length, 0, variant);
  }
});

test('only an explicit HTTPS CA is accepted and fetch injection cannot replace its verification', async t => {
  const tls = await serveDevice(t);
  for (const invalid of ['', 'not PEM', `${authority.cert}not PEM`, validLeaf.cert,
    `${authority.cert}\u00a0`, `${authority.cert}${' '.repeat(65536)}`]) {
    await assert.rejects(connectDevice(options(tls.endpoint, invalid)), { code: 'INVALID_ARGUMENT' });
  }
  let plaintextRequests = 0;
  const httpPort = await listen(t, httpServer((_req, res) => { plaintextRequests++; res.end(); }));
  await assert.rejects(connectDevice(options(`http://127.0.0.1:${httpPort}`, authority.cert)), { code: 'INVALID_ARGUMENT' });
  for (const endpoint of [`${tls.endpoint}?`, `${tls.endpoint}#`, tls.endpoint.replace('https://', 'https://user@')]) {
    await assert.rejects(connectDevice(options(endpoint, authority.cert)), { code: 'INVALID_ARGUMENT' });
  }
  let injectedRequests = 0;
  await assert.rejects(connectDevice({ ...options(tls.endpoint, authority.cert),
    fetch: async () => { injectedRequests++; return new Response(); } }), { code: 'INVALID_ARGUMENT' });
  assert.equal(plaintextRequests + injectedRequests + tls.calls.length, 0);
});

test('absent CA uses Node default trust and explicit CA replaces it', async t => {
  const device = await serveDevice(t, otherLeaf);
  const dir = await mkdtemp(join(tmpdir(), 'device-tls-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const defaultCa = join(dir, 'default.pem'), explicitCa = join(dir, 'explicit.pem');
  await Promise.all([writeFile(defaultCa, otherAuthority.cert), writeFile(explicitCa, authority.cert)]);
  // The test-only default CA applies solely to the child process.
  const code = `
    import assert from 'node:assert/strict';
    import { readFileSync } from 'node:fs';
    import { connectDevice } from ${JSON.stringify(new URL('../dist/device-client.js', import.meta.url).href)};
    const opts = { endpoint: process.argv[1], credential: 'test-credential', timeoutMs: 5000,
      authContext: { kind: 'direct_device', authorization_context_id: 'test-context' } };
    assert.equal((await connectDevice(opts)).deviceId, 'fixture-device');
    await assert.rejects(connectDevice({ ...opts, tlsCaPem: readFileSync(process.argv[2], 'utf8') }),
      { code: 'DEVICE_TLS_VERIFICATION_FAILED' });
  `;
  await promisify(execFile)(process.execPath, ['--input-type=module', '--eval', code, device.endpoint, explicitCa], {
    env: { ...process.env, NODE_EXTRA_CA_CERTS: defaultCa, NODE_TLS_REJECT_UNAUTHORIZED: '1' }, timeout: 15000,
  });
  assert.equal(device.calls.length, 2);
});

test('identity, authenticated handshake, file write and SSE reject redirects without sending to the target', async t => {
  let plaintextRequests = 0;
  const httpPort = await listen(t, httpServer((_req, res) => { plaintextRequests++; res.end(); }));
  const alternate = await serveDevice(t);
  let destination: string | undefined;
  let phase: 'identity' | 'capabilities' | 'file.write' | 'terminal.output';
  const original = await serveDevice(t, validLeaf, (req, res, request) => {
    if (req.url === '/redirect-target') return;
    if (destination && (request?.operation ?? 'identity') === phase) {
      res.writeHead(307, { Location: destination }).end();
      return true;
    }
  });
  const opts = options(original.endpoint, authority.cert);
  const client = await connectDevice(opts);
  phase = 'identity';
  destination = original.endpoint.replace('127.0.0.1', 'localhost') + '/redirect-target';
  await assert.rejects(connectDevice(opts));
  phase = 'capabilities';
  destination = alternate.endpoint + '/redirect-target';
  await assert.rejects(connectDevice(opts));
  phase = 'file.write';
  destination = `http://127.0.0.1:${httpPort}/redirect-target`;
  await assert.rejects(client.files.write('a', new Uint8Array(), { requestId: 'redirected-write' }), (error: unknown) =>
    error instanceof FileWriteError && error.request_id === 'redirected-write' && error.dispatch_stage === 'sent'
    && error.result_certainty === 'unknown' && !error.retryable);
  phase = 'terminal.output';
  destination = alternate.endpoint + '/redirect-target';
  await assert.rejects(async () => {
    for await (const event of client.terminalOutput('fixture-terminal', 0, { follow: true })) void event;
  });
  assert.equal(alternate.calls.length + plaintextRequests, 0);
  assert.equal(original.calls.filter(call => call.path === '/redirect-target').length, 0);
  assert.equal(original.calls.filter(call => call.operation === 'file.write').length, 1);
});

test('losing the response to a real TLS write preserves unknown publication and the request ID', async t => {
  const device = await serveDevice(t, validLeaf, (_req, res, request) => {
    if (request?.operation === 'file.write') { res.destroy(); return true; }
  });
  const client = await connectDevice(options(device.endpoint, authority.cert));
  await assert.rejects(client.files.write('a', Buffer.from('fixture bytes'), { requestId: 'lost-write' }), (error: unknown) =>
    error instanceof FileWriteError && error.request_id === 'lost-write' && error.device_id === 'fixture-device'
    && error.runtime_instance_id === 'fixture-instance' && error.dispatch_stage === 'sent'
    && error.result_certainty === 'unknown' && !error.retryable && !error.message.includes(credential));
  assert.equal(device.calls.filter(call => call.operation === 'file.write').length, 1);
  device.server.setSecureContext({ key: otherLeaf.key, cert: otherLeaf.cert });
  await assert.rejects(client.files.write('a', new Uint8Array(), { requestId: 'untrusted-write' }), (error: unknown) =>
    error instanceof FileWriteError && error.code === tlsFailure.code && error.request_id === 'untrusted-write'
    && error.dispatch_stage === 'not_sent' && error.result_certainty === 'not_executed' && !error.retryable);
  assert.equal(device.calls.filter(call => call.operation === 'file.write').length, 1);
});
