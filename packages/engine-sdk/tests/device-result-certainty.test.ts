/* @proves DO-01 DO-05 DO-06 DO-07 DO-08 DO-09 DO-10 DO-11 DV-30 DV-31 EX-04 DC-01
 * @scenario device-response-loss-certainty@7770b14bcc8971cd
 * @scenario direct-explicit-new-call@2923604d25c79a87
 * @scenario sdk-client@b267230c703a849d
 */
import test, { type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { once } from 'node:events';
import { AnywhereClient, EngineError, TransportError, ProtocolError, DeviceContractError, DeviceOperationError, DeviceClient, FileWriteError } from '../dist/index.js';
import type { ClientOptions, EngineWsDevice } from '../dist/index.js';
import { Http } from '../dist/http.js';
import { deviceHttpDispatch, DeviceTransportError, DeviceRequestClient } from '../dist/device-request-client.js';
import { fixture, params, context, reply, facts } from './device-fixture.ts';
import { fileWriteCertainty, validateDeviceDefinition, DEVICE_PROTOCOL_VERSION, type DeviceRequest } from '@anywhere-x/device-protocol';

function writeReceipt(bytes: Uint8Array) {
  return { size: bytes.byteLength, content_hash: createHash('sha256').update(bytes).digest('hex'), modified_at: '2030-01-01T00:00:00Z' };
}

async function loopback(t: TestContext, handler: (request: IncomingMessage, response: ServerResponse) => Promise<void>) {
  const failures: unknown[] = [];
  const server = createServer((request, response) => {
    void handler(request, response).catch(error => { failures.push(error); response.destroy(); });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(async () => {
    const closed = once(server, 'close');
    server.close();
    server.closeAllConnections();
    await closed;
    assert.deepEqual(failures, []);
  });
  const address = server.address();
  assert(address && typeof address === 'object');
  return `http://127.0.0.1:${address.port}`;
}

async function requestBytes(request: IncomingMessage) {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(chunk);
  return Buffer.concat(chunks);
}

function sendJson(response: ServerResponse, body: unknown, status = 200) {
  response.writeHead(status, { 'Content-Type': 'application/json' });
  response.end(JSON.stringify(body));
}

test('transport safety is explicit per request, never inferred from status or an id', async () => {
  const http = new Http({ baseUrl: 'https://fixture.invalid', auth: () => ({}),
    fetch: async () => { throw new Error('lost after side effect'); } });
  await assert.rejects(http.json('POST', '/mutation', { request_id: 'stable' }),
    error => error instanceof TransportError && !error.retryable && error.resendSafety === 'unknown');
  await assert.rejects(http.json('POST', '/idempotent-operation', {}, undefined, 'safe'),
    error => error instanceof TransportError && error.retryable && error.resendSafety === 'safe');
  assert.equal(new EngineError('DEVICE_UNAVAILABLE', 'fixture', 503).retryable, false);
});

test('product errors preserve explicit execution evidence and connection identity', async () => {
  const http = new Http({ baseUrl: 'https://fixture.invalid', auth: () => ({}) });
  await assert.rejects(http.parse(Response.json({ error: 'DEVICE_UNREACHABLE', detail: 'Check device before another execution',
    dispatch_stage: 'sent', result_certainty: 'unknown' }, { status: 503 })), error =>
      error instanceof EngineError && error.code === 'DEVICE_UNREACHABLE' && error.dispatch_stage === 'sent'
      && error.result_certainty === 'unknown' && !error.retryable);
  await assert.rejects(http.parse(Response.json({ error: 'DEVICE_UNREACHABLE', dispatch_stage: 'sent' }, { status: 503 })), ProtocolError);
});

test('explicit Direct calls carry authority and remain new operations without an intent field', async () => {
  const seen: Array<{ path: string; body: Record<string, unknown> }> = [];
  const client = new AnywhereClient({ baseUrl: 'https://fixture.invalid', auth: () => ({}), authorizationContextId: 'choice',
    fetch: (async (url, init) => {
      const form = init?.body instanceof FormData ? init.body : undefined;
      const data = form ? JSON.parse(String(form.get('meta'))) : JSON.parse(String(init?.body));
      const path = new URL(String(url)).pathname;
      seen.push({ path, body: data });
      if (form) return Response.json(writeReceipt(new Uint8Array(await (form.get('content') as Blob).arrayBuffer())));
      return Response.json(hostedMutationRoutes.find(route => route.path === path)?.result ?? {});
    }) as typeof fetch });
  const workspace = { id: 'ws', path: '/tmp', device: { id: 'd', type: 'local' as const, root: '/tmp' } };
  await client.filesWrite(workspace, 'a', new Uint8Array([1]));
  await client.filesMkdir(workspace, 'dir');
  await client.filesDelete(workspace, 'a');
  await client.filesMove(workspace, 'a', 'b');
  await client.exec(workspace, { command: 'fixture' });
  await client.probeDevice(workspace);
  await client.filesList(workspace, ['.']);
  await client.filesStat(workspace, ['a']);
  await client.exec(workspace, { command: 'first explicit operation', request_id: 'reused' });
  await client.exec(workspace, { command: 'second explicit operation', request_id: 'reused' });
  assert.equal(seen.length, 10);
  for (const item of seen) {
    assert.equal(Object.hasOwn(item.body, 'execution_intent'), false, item.path);
    assert.equal(item.body.authorization_context_id, 'choice');
  }
  assert.deepEqual(seen.slice(-2).map(item => [item.body.request_id, item.body.command]),
    [['reused', 'first explicit operation'], ['reused', 'second explicit operation']]);
});

const wsWorkspace = () => ({
  id: 'fixture-workspace', path: '/workspace',
  device: { id: 'fixture-ws', type: 'ws' as const, root: '/device-root', endpoint: 'opaque-endpoint',
    token: { $enc: 'fixture-encrypted' }, exec: { env: { PRIVATE: { $enc: 'fixture-encrypted-env' } } } },
});
const wsFacts = () => ({ ...facts({ request_id: 'fixture-probe' } as Parameters<typeof facts>[0]),
  directories: { home: '/runtime-discovered-home' } });

test('hosted WS device requires explicit authorization and a WS workspace at construction', () => {
  for (const authorizationContextId of [undefined, '', '  ']) {
    const client = new AnywhereClient({ baseUrl: 'https://source.invalid', auth: () => ({}), authorizationContextId });
    assert.throws(() => client.wsDevice(wsWorkspace()), { name: 'ProtocolError', message: /explicit authorizationContextId/ });
  }
  const client = new AnywhereClient({ baseUrl: 'https://source.invalid', auth: () => ({}), authorizationContextId: 'choice' });
  for (const type of ['local', 'http'] as const) {
    const workspace = wsWorkspace();
    assert.throws(() => client.wsDevice({ ...workspace, device: { ...workspace.device, type } }), ProtocolError);
  }
});

test('hosted WS device sends each operation through the captured Engine, authority and workspace', async () => {
  const seen: Array<{ url: string; method?: string; auth: string | null; body: Record<string, unknown>; content?: number[] }> = [];
  const probeFacts = wsFacts();
  const entries = [{ name: 'a', type: 'file', size: 3, modified_at: '2030-01-01T00:00:00Z' }];
  const stat = { exists: true, resolved_path: '/device-root/a', content_hash: 'fixture-stat-hash' };
  const receipt = writeReceipt(Uint8Array.of(4, 5));
  const execution = { exit_code: 7, output: 'fixture-output', timed_out: false, truncated: false };
  const options: ClientOptions = {
    baseUrl: 'https://source.invalid/', auth: () => ({ Authorization: 'Bearer fixture-source' }), authorizationContextId: 'explicit-choice',
    fetch: async (url, init) => {
      const form = init?.body instanceof FormData ? init.body : undefined;
      const body = JSON.parse(String(form ? form.get('meta') : init?.body));
      const content = form ? Array.from(new Uint8Array(await (form.get('content') as Blob).arrayBuffer())) : undefined;
      seen.push({ url: String(url), method: init?.method, auth: new Headers(init?.headers).get('Authorization'), body, content });
      switch (new URL(String(url)).pathname) {
        case '/v1/devices/probe': return Response.json({ reachable: true, protocol_version: DEVICE_PROTOCOL_VERSION, capabilities: probeFacts });
        case '/v1/devices/files/list': return Response.json({ results: [{ path: '.', ok: true, entries }] });
        case '/v1/devices/files/stat': return Response.json({ results: [{ path: 'a', ok: true, stat }] });
        case '/v1/devices/files/read': return new Response(new Uint8Array([2, 3]), { headers: { 'X-File-Size': '3' } });
        case '/v1/devices/files/write': return Response.json(receipt);
        case '/v1/devices/files/mkdir': return Response.json({ status: 'created' });
        case '/v1/devices/files/delete': return Response.json({ deleted: false });
        case '/v1/devices/files/move': return Response.json({ status: 'moved' });
        case '/v1/devices/exec': return Response.json(execution);
        default: assert.fail(`unexpected route ${url}`);
      }
    },
  };
  const workspace = wsWorkspace();
  const device: EngineWsDevice = new AnywhereClient(options).wsDevice(workspace);
  options.baseUrl = 'https://other.invalid';
  options.authorizationContextId = 'other-choice';
  options.auth = () => ({ Authorization: 'Bearer fixture-other' });
  workspace.id = 'other-workspace';
  workspace.path = '/other-space';
  workspace.device.root = '/other-root';
  workspace.device.endpoint = 'other-endpoint';
  workspace.device.token.$enc = 'other-token';
  workspace.device.exec.env.PRIVATE.$enc = 'other-env';
  workspace.device = { ...workspace.device, id: 'other-device' };

  assert.deepEqual(await device.capabilities(), probeFacts);
  assert.deepEqual(await device.files.list('.'), { entries });
  assert.deepEqual(await device.files.stat('a', { withHash: true }), stat);
  assert.deepEqual(await device.files.read('a', { offset: 1, length: 17 * 1024 * 1024 }), { bytes: new Uint8Array([2, 3]), size: 3 });
  assert.deepEqual(await device.files.write('a', new Uint8Array([4, 5]), { requestId: 'write-fixture', createNew: true }), receipt);
  assert.deepEqual(await device.files.mkdir('dir'), { status: 'created' });
  assert.deepEqual(await device.files.delete('missing'), { deleted: false });
  assert.deepEqual(await device.files.move('a', 'b', { overwrite: true }), { status: 'moved' });
  const sandbox_paths = { write_roots: ['dir'] };
  assert.deepEqual(await device.exec('fixture', { cwd: 'dir', timeoutMs: 1234, apply_sandbox: true, sandbox_paths, outside_sandbox: false }), execution);
  assert.deepEqual(await device.exec('fixture'), execution);
  assert.equal('terminalOpen' in device, false);
  assert.equal('readSnapshot' in device.files, false);

  assert.deepEqual(seen.map(item => new URL(item.url).pathname), [
    '/v1/devices/probe', '/v1/devices/files/list', '/v1/devices/files/stat', '/v1/devices/files/read', '/v1/devices/probe',
    '/v1/devices/files/write', '/v1/devices/files/mkdir', '/v1/devices/files/delete', '/v1/devices/files/move', '/v1/devices/exec', '/v1/devices/exec',
  ]);
  for (const item of seen) {
    assert.equal(new URL(item.url).origin, 'https://source.invalid');
    assert.equal(new URL(item.url).search, '');
    assert.equal(item.method, 'POST');
    assert.equal(item.auth, 'Bearer fixture-source');
    assert.equal(item.body.authorization_context_id, 'explicit-choice');
    assert.deepEqual(item.body.workspace, wsWorkspace());
    assert.equal(Object.hasOwn(item.body, 'execution_intent'), false);
  }
  assert.deepEqual(seen.map(({ body: { workspace, authorization_context_id, request_id, ...operation } }) => operation), [
    { capabilities_only: true }, { paths: ['.'] }, { paths: ['a'], with_hash: true }, { path: 'a', offset: 1, length: 16 * 1024 * 1024 },
    { capabilities_only: true }, { path: 'a', create_new: true }, { path: 'dir' }, { path: 'missing' }, { from: 'a', to: 'b', overwrite: true },
    { command: 'fixture', cwd: 'dir', timeout_ms: 1234, apply_sandbox: true, sandbox_paths, outside_sandbox: false }, { command: 'fixture' },
  ]);
  assert.deepEqual(seen[5]!.content, [4, 5]);
  assert.equal(seen[5]!.body.request_id, 'write-fixture');
  assert.equal(typeof seen[8]!.body.request_id, 'string');
  assert.equal(typeof seen[9]!.body.request_id, 'string');
  assert.equal(typeof seen[10]!.body.request_id, 'string');
  assert.notEqual(seen[9]!.body.request_id, seen[10]!.body.request_id);
});

test('hosted WS requires create-new capability, preserves a conflict and sends each write once', async () => {
  let fileCreateNew: boolean | undefined;
  const actions: string[] = [];
  const writes: unknown[] = [];
  const device = new AnywhereClient({ baseUrl: 'https://source.invalid', auth: () => ({}), authorizationContextId: 'choice',
    fetch: async (url, init) => {
      const path = new URL(String(url)).pathname;
      actions.push(path);
      if (path.endsWith('/probe')) {
        return Response.json({ reachable: true, protocol_version: DEVICE_PROTOCOL_VERSION, capabilities: { ...wsFacts(), file_create_new: fileCreateNew } });
      }
      assert(path.endsWith('/write'));
      assert(init?.body instanceof FormData);
      assert.equal(init.redirect, 'error');
      writes.push(JSON.parse(String(init.body.get('meta'))));
      if (writes.length === 1) return Response.json({ error: 'FILE_CONFLICT', detail: 'Destination exists',
        dispatch_stage: 'sent', result_certainty: 'not_executed' }, { status: 409 });
      if (writes.length === 3) return Response.json({ error: 'RESULT_UNKNOWN', detail: 'Publication receipt unavailable',
        dispatch_stage: 'sent', result_certainty: 'unknown' }, { status: 503 });
      return Response.json(writeReceipt(Uint8Array.of(1)));
    } }).wsDevice(wsWorkspace());
  const bytes = Uint8Array.of(1);
  const obsolete = { expectedHash: '', requestId: 'obsolete' };
  await assert.rejects(device.files.write('x', bytes, obsolete), { code: 'INVALID_ARGUMENT' });
  const hiddenFlag = Object.defineProperty({}, 'createNew', { value: true });
  await assert.rejects(device.files.write('x', bytes, hiddenFlag), { code: 'INVALID_ARGUMENT' });
  assert.deepEqual(actions, []);
  await assert.rejects(device.files.write('x', bytes, { createNew: true }), {
    code: 'DEVICE_UNSUPPORTED', dispatch_stage: 'not_sent', result_certainty: 'not_executed', retryable: false,
  });
  fileCreateNew = true;
  await assert.rejects(device.files.write('x', bytes, { createNew: true, root: '/new-root', requestId: 'occupied' }), {
    code: 'FILE_CONFLICT', dispatch_stage: 'sent', result_certainty: 'not_executed', retryable: false,
  });
  await device.files.write('x', bytes, { createNew: false, requestId: 'overwrite' });
  await assert.rejects(device.files.write('x', bytes, { createNew: true, requestId: 'lost' }), {
    code: 'RESULT_UNKNOWN', dispatch_stage: 'sent', result_certainty: 'unknown', retryable: false,
  });
  assert.deepEqual(actions, ['/v1/devices/probe', '/v1/devices/probe', '/v1/devices/files/write', '/v1/devices/files/write',
    '/v1/devices/probe', '/v1/devices/files/write']);
  assert.deepEqual(writes, [
    { workspace: { ...wsWorkspace(), path: '/new-root' }, path: 'x', request_id: 'occupied', create_new: true, authorization_context_id: 'choice' },
    { workspace: wsWorkspace(), path: 'x', request_id: 'overwrite', create_new: false, authorization_context_id: 'choice' },
    { workspace: wsWorkspace(), path: 'x', request_id: 'lost', create_new: true, authorization_context_id: 'choice' },
  ]);
});

test('hosted WS device preserves declared error codes and refuses incompatible probe facts', async () => {
  let response: Response;
  let calls = 0;
  const device = new AnywhereClient({ baseUrl: 'https://source.invalid', auth: () => ({}), authorizationContextId: 'choice',
    fetch: async () => { calls++; return response; } }).wsDevice(wsWorkspace());
  for (const [code, status] of [['PERMISSION_DENIED', 403], ['PATH_NOT_FOUND', 400], ['DEVICE_UNAVAILABLE', 503], ['FIXTURE_NEW_CODE', 502]] as const) {
    response = Response.json({ results: [{ path: 'a', ok: false, error: code }] });
    await assert.rejects(device.files.list('a'), { name: 'EngineError', code, status, retryable: code === 'DEVICE_UNAVAILABLE' });
  }
  response = Response.json({ error: 'PERMISSION_DENIED', detail: 'declared permission error',
    dispatch_stage: 'not_sent', result_certainty: 'not_executed' }, { status: 403 });
  await assert.rejects(device.exec('fixture'), error => error instanceof EngineError && error.status === 403
    && String(error.code) === 'PERMISSION_DENIED' && error.detail === 'declared permission error'
    && error.dispatch_stage === 'not_sent' && error.result_certainty === 'not_executed');
  response = Response.json({ reachable: false, error: 'DEVICE_UNAVAILABLE' });
  await assert.rejects(device.capabilities(), { code: 'DEVICE_UNAVAILABLE', status: 503, retryable: true });
  // Pairing is by version alone, so the refusals are a probe speaking an older protocol, and a probe
  // whose stated version disagrees with the version its own capabilities carry. No digest takes part.
  for (const [protocol_version, capabilities] of [
    [DEVICE_PROTOCOL_VERSION - 1, wsFacts()],
    [DEVICE_PROTOCOL_VERSION, { ...wsFacts(), protocol_version: DEVICE_PROTOCOL_VERSION + 1 }],
  ]) {
    response = Response.json({ reachable: true, protocol_version, capabilities });
    await assert.rejects(device.capabilities(), error => error instanceof DeviceContractError && error.code === 'DEVICE_PROTOCOL_INCOMPATIBLE');
  }
  response = Response.json({ capabilities: wsFacts() });
  await assert.rejects(device.capabilities(), ProtocolError);
  const timeout = { exit_code: null, output: '', timed_out: true, truncated: false };
  response = Response.json(timeout);
  assert.deepEqual(await device.exec('fixture'), timeout);
  response = Response.json({ output: 'partial' });
  await assert.rejects(device.exec('fixture'), unknownMutation);
  assert.equal(calls, 11);
});

test('hosted WS device validates single results and receipts and keeps file size limits', async () => {
  let response: Response;
  let calls = 0;
  const device = new AnywhereClient({ baseUrl: 'https://source.invalid', auth: () => ({}), authorizationContextId: 'choice',
    fetch: async () => { calls++; return response; } }).wsDevice(wsWorkspace());
  for (const results of [[], [{ path: 'a', ok: true }, { path: 'a', ok: true }], [{ path: 'other', ok: true }],
    [{ path: 'a', ok: 'true' }], [{ path: 'a', ok: false }], [{ path: 'a', ok: true }]]) {
    response = Response.json({ results });
    await assert.rejects(device.files.list('a'), ProtocolError);
  }
  response = Response.json({ results: [{ path: 'a', ok: true, stat: { exists: false, resolved_path: '/device-root/a' } }] });
  assert.deepEqual(await device.files.stat('a'), { exists: false, resolved_path: '/device-root/a' });
  response = Response.json({ results: [{ path: 'a', ok: true, stat: { exists: true } }] });
  await assert.rejects(device.files.stat('a'), ProtocolError);
  response = new Response(new Uint8Array(), { headers: { 'X-File-Size': '1' } });
  assert.deepEqual(await device.files.read('a', { offset: 99 }), { bytes: new Uint8Array(), size: 1 });
  const shortRead = new Uint8Array([1]);
  response = new Response(shortRead, { headers: { 'X-File-Size': '3' } });
  assert.deepEqual(await device.files.read('a', { offset: 1, length: 2 }), { bytes: shortRead, size: 3 });
  response = new Response(new Uint8Array([1, 2]), { headers: { 'X-File-Size': '2' } });
  await assert.rejects(device.files.read('a', { offset: 1, length: 2 }), ProtocolError);
  response = new Response(new Uint8Array([1, 2]), { headers: { 'X-File-Size': '3' } });
  await assert.rejects(device.files.read('a', { length: 1 }), ProtocolError);
  response = new Response(new Uint8Array());
  await assert.rejects(device.files.read('a'), ProtocolError);
  response = Response.json({ ...writeReceipt(new Uint8Array()), size: 1 });
  await assert.rejects(device.files.write('a', new Uint8Array()), { code: 'RESULT_UNKNOWN', dispatch_stage: 'sent', result_certainty: 'unknown' });
  response = Response.json({ size: 0, content_hash: 'fixture-hash' });
  await assert.rejects(device.files.write('a', new Uint8Array()), { code: 'RESULT_UNKNOWN', dispatch_stage: 'sent', result_certainty: 'unknown' });
  for (const [operation, malformed] of [
    [() => device.files.mkdir('dir'), { status: 'pending' }],
    [() => device.files.move('a', 'b'), { status: 'pending' }],
    [() => device.files.delete('a'), { deleted: 'false' }],
  ] as const) {
    response = Response.json(malformed);
    await assert.rejects(operation, unknownMutation);
  }
  const beforeOversize = calls;
  await assert.rejects(device.files.write('a', new Uint8Array(50 * 1024 * 1024 + 1)), { code: 'PAYLOAD_TOO_LARGE', status: 413 });
  assert.equal(calls, beforeOversize);
});

test('hosted WS device rechecks authorization before dispatch and before returning a result', async () => {
  const events: string[] = [];
  const revoked = Object.assign(new Error('selection revoked'), { code: 'AUTHORIZATION_REVOKED', status: 403 });
  let current = false;
  const options = { assertCurrent: async () => { events.push('check'); if (!current) throw revoked; } };
  const device = new AnywhereClient({ baseUrl: 'https://source.invalid', auth: () => ({}), authorizationContextId: 'choice',
    fetch: async () => { events.push('dispatch'); current = false; return Response.json({ deleted: true }); } }).wsDevice(wsWorkspace(), options);
  options.assertCurrent = async () => { assert.fail('the replacement hook must not be used'); };
  await assert.rejects(device.files.delete('a'), {
    code: 'AUTHORIZATION_REVOKED', status: 403, dispatch_stage: 'not_sent', result_certainty: 'not_executed', retryable: false,
  });
  assert.deepEqual(events, ['check']);
  current = true;
  await assert.rejects(device.files.delete('a'), unknownMutation);
  assert.deepEqual(events, ['check', 'check', 'dispatch', 'check']);
});

test('hosted WS reports an unconfirmed write if the selected authority changes during dispatch', async () => {
  let current = false;
  let writes = 0;
  const revoked = new Error('selection revoked');
  const bytes = Uint8Array.of(1);
  const device = new AnywhereClient({ baseUrl: 'https://source.invalid', auth: () => ({}), authorizationContextId: 'choice',
    fetch: async () => {
      writes++;
      current = false;
      return Response.json(writeReceipt(bytes));
    },
  }).wsDevice(wsWorkspace(), { assertCurrent: () => { if (!current) throw revoked; } });
  await assert.rejects(device.files.write('a', bytes), error => error === revoked);
  assert.equal(writes, 0);
  current = true;
  await assert.rejects(device.files.write('a', bytes, { requestId: 'revoked-after-send' }), {
    name: 'FileWriteError', code: 'RESULT_UNKNOWN', request_id: 'revoked-after-send', dispatch_stage: 'sent',
    result_certainty: 'unknown', retryable: false,
  });
  assert.equal(writes, 1);
});

const hostedMutationRoutes = [
  { path: '/v1/devices/files/mkdir', run: (device: EngineWsDevice) => device.files.mkdir('fixture-dir'), result: { status: 'created' } },
  { path: '/v1/devices/files/delete', run: (device: EngineWsDevice) => device.files.delete('fixture-path'), result: { deleted: false } },
  { path: '/v1/devices/files/move', run: (device: EngineWsDevice) => device.files.move('fixture-from', 'fixture-to'), result: { status: 'moved' } },
  { path: '/v1/devices/exec', run: (device: EngineWsDevice) => device.exec('fixture-command'),
    result: { exit_code: null, output: 'fixture-output', timed_out: true, truncated: false } },
];

const unknownMutation = {
  name: 'EngineError', code: 'RESULT_UNKNOWN', dispatch_stage: 'sent', result_certainty: 'unknown', retryable: false,
};

for (const route of hostedMutationRoutes) {
  test(`hosted mutation loopback pairs results and never resends ${route.path}`, { timeout: 10_000 }, async t => {
    let answer: (response: ServerResponse) => void = response => sendJson(response, route.result);
    let dispatches = 0;
    let redirected = 0;
    const endpoint = await loopback(t, async (request, response) => {
      if (request.url === '/redirect-target') {
        redirected++;
        return sendJson(response, route.result);
      }
      assert.equal(request.url, route.path);
      assert.equal(request.method, 'POST');
      const body = JSON.parse((await requestBytes(request)).toString());
      assert.deepEqual(body.workspace, wsWorkspace());
      assert.equal(body.authorization_context_id, 'choice');
      dispatches++;
      answer(response);
    });
    const device = new AnywhereClient({ baseUrl: endpoint, auth: () => ({}), authorizationContextId: 'choice' }).wsDevice(wsWorkspace());
    assert.deepEqual(await route.run(device), route.result);
    const failures = [
      { error: 'PATH_EXISTS', dispatch_stage: 'sent', result_certainty: 'unknown' },
      { error: 'PATH_NOT_FOUND', dispatch_stage: 'sent', result_certainty: 'known' },
      { error: 'PATH_NOT_FOUND', dispatch_stage: 'sent', result_certainty: 'not_executed' },
      { error: 'PATH_EXISTS', dispatch_stage: 'not_sent', result_certainty: 'not_executed' },
    ];
    for (const failure of failures) {
      const detail = 'fixture detail does not declare dispatch or certainty';
      answer = response => sendJson(response, { ...failure, detail }, 409);
      await assert.rejects(() => route.run(device), {
        name: 'EngineError', code: failure.error, status: 409, detail, dispatch_stage: failure.dispatch_stage,
        result_certainty: failure.result_certainty, retryable: false,
      });
    }
    const faults: Array<(response: ServerResponse) => void> = [
      response => response.destroy(),
      response => { response.writeHead(307, { Location: '/redirect-target' }); response.end(); },
      response => sendJson(response, { error: 'PATH_EXISTS', detail: 'not executed' }, 409),
      response => sendJson(response, { ...failures[0], detail: 'fixture', dispatch_stage: 'not_sent' }, 409),
      response => sendJson(response, { ...failures[0], detail: 'fixture', ...route.result }, 409),
      response => sendJson(response, { ...route.result, error: 'PATH_EXISTS' }),
      response => sendJson(response, { unrelated: true }),
      response => { response.writeHead(200, { 'Content-Type': 'application/json' }); response.end('{"incomplete":'); },
      response => { response.writeHead(200, { 'Content-Type': 'text/plain' }); response.end(JSON.stringify(route.result)); },
      response => { response.writeHead(409, { 'Content-Type': 'application/json' });
        response.end('{"error":"PATH_EXISTS","detail":"fixture","dispatch_stage":"sent","result_certainty":"unknown","result_certainty":"not_executed"}'); },
      response => {
        response.writeHead(409, { 'Content-Type': 'application/json' });
        response.end(Buffer.concat([Buffer.from('{"error":"PATH_EXISTS","detail":"'), Buffer.of(255),
          Buffer.from('","dispatch_stage":"sent","result_certainty":"unknown"}')]));
      },
      response => { response.writeHead(200, { 'Content-Type': 'application/json', 'Content-Length': '1024' });
        response.write('{"truncated":'); setImmediate(() => response.destroy()); },
    ];
    for (const fault of faults) {
      answer = fault;
      await assert.rejects(() => route.run(device), unknownMutation);
    }
    assert.equal(dispatches, 1 + failures.length + faults.length);
    assert.equal(redirected, 0);
  });

  test(`hosted mutation loopback checks current authority around ${route.path}`, { timeout: 10_000 }, async t => {
    let current = false;
    let calls = 0;
    let checks = 0;
    const answers = [
      (response: ServerResponse) => sendJson(response, route.result),
      (response: ServerResponse) => sendJson(response, { error: 'PATH_EXISTS', detail: 'fixture', dispatch_stage: 'sent', result_certainty: 'known' }, 409),
      (response: ServerResponse) => response.destroy(),
    ];
    const endpoint = await loopback(t, async (request, response) => {
      assert.equal(request.url, route.path);
      assert.equal(request.method, 'POST');
      await requestBytes(request);
      current = false;
      answers[calls++]!(response);
    });
    const revoked = Object.assign(new Error('fixture selection revoked'), { code: 'AUTHORIZATION_REVOKED', status: 403 });
    const device = new AnywhereClient({ baseUrl: endpoint, auth: () => ({}), authorizationContextId: 'choice' })
      .wsDevice(wsWorkspace(), { assertCurrent: async () => { checks++; if (!current) throw revoked; } });
    await assert.rejects(() => route.run(device), {
      code: 'AUTHORIZATION_REVOKED', dispatch_stage: 'not_sent', result_certainty: 'not_executed', retryable: false,
    });
    assert.equal(calls, 0);
    for (const _ of answers) {
      current = true;
      await assert.rejects(() => route.run(device), unknownMutation);
    }
    assert.equal(calls, answers.length);
    assert.equal(checks, 1 + 2 * answers.length);
  });
}

test('hosted WS device reports transport loss without leaking details or resending', async () => {
  let calls = 0;
  let checks = 0;
  const device = new AnywhereClient({ baseUrl: 'https://source.invalid', auth: () => ({}), authorizationContextId: 'choice',
    fetch: async (url) => {
      calls++;
      if (String(url).endsWith('/read')) {
        return new Response(new ReadableStream({ start(controller) { controller.error(new Error('private body failure')); } }),
          { headers: { 'X-File-Size': '1' } });
      }
      if (String(url).endsWith('/list')) return new Response('private invalid error body', { status: 502 });
      throw new Error('private fetch failure');
    } }).wsDevice(wsWorkspace(), { assertCurrent: () => { checks++; } });
  await assert.rejects(device.files.read('a'), error => error instanceof TransportError
    && (error as TransportError & { code: string; status: number }).code === 'ENGINE_UNAVAILABLE'
    && (error as TransportError & { code: string; status: number }).status === 502
    && !error.retryable && error.resendSafety === 'unknown'
    && error.message === 'The source Engine device operation did not return a result');
  await assert.rejects(device.files.mkdir('dir'), unknownMutation);
  await assert.rejects(device.files.write('a', new Uint8Array(), { requestId: 'lost-write' }), {
    name: 'FileWriteError', code: 'RESULT_UNKNOWN', request_id: 'lost-write',
    dispatch_stage: 'sent', result_certainty: 'unknown', retryable: false,
  });
  await assert.rejects(device.files.list('a'), { name: 'ProtocolError', message: 'Invalid response from the source Engine device API' });
  assert.equal(calls, 4);
  assert.equal(checks, 8);
});

test('a device response lost after execution is unknown and never automatically retried', async () => {
  const prepared = await fixture().client.prepare('exec', params(), { requestId: 'request' });
  let effects = 0;
  const dispatch = deviceHttpDispatch({ endpoint: 'https://fixture.invalid', fetch: async () => {
    effects++;
    throw new TypeError('response lost');
  } });
  await assert.rejects(dispatch(prepared.request), error => error instanceof DeviceTransportError
    && error.code === 'DEVICE_UNREACHABLE' && error.dispatch_stage === 'sent'
    && error.result_certainty === 'unknown' && !error.retryable);
  assert.equal(effects, 1);
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(dispatch(prepared.request, controller.signal), error => error instanceof DeviceTransportError
    && error.dispatch_stage === 'not_sent' && error.result_certainty === 'not_executed');
  assert.equal(effects, 1);
});

test('local HTTP body limit rejection declares not sent before fetch', async () => {
  let fetches = 0;
  const dispatch = deviceHttpDispatch({ endpoint: 'https://fixture.invalid', fetch: async () => {
    fetches++;
    throw new Error('fetch must not run');
  } });
  const client = new DeviceRequestClient({ stableDeviceId: 'fixture-device', credential: 'fixture-token',
    authorizationContext: context(), monotonic: () => 0,
    dispatch: request => request.operation === 'capabilities' ? Promise.resolve(reply(request)) : dispatch(request) });
  const prepared = await client.prepare('exec', { ...params(), file_mutation: { ...params().file_mutation, from: 's'.repeat(33 * 1024 * 1024) } }, { requestId: 'oversize' });
  await assert.rejects(client.send(prepared), error => error instanceof DeviceTransportError
    && error.code === 'INVALID_ARGUMENT' && error.dispatch_stage === 'not_sent'
    && error.result_certainty === 'not_executed');
  assert.equal(fetches, 0);
});

test('nonterminal device errors never claim a known execution result', () => {
  for (const state of ['accepted', 'running', 'unknown']) {
    const error = new DeviceOperationError({ state, error: { code: 'RESULT_UNKNOWN', detail: 'fixture' } });
    assert.equal(error.result_certainty, 'unknown');
    assert.equal(error.dispatch_stage, 'sent');
    assert.equal(error.retryable, false);
  }
  assert.equal(new DeviceOperationError({ state: 'rejected', error: { code: 'PERMISSION_DENIED', detail: 'fixture' } }).result_certainty, 'known');
});

test('public write rejects a nonterminal claim of no publication',async()=>{
  for(const state of ['accepted','running','unknown']) {
    const f = fixture((request, response) => request.operation === 'capabilities' ? response
      : { ...response, state, result: undefined, result_certainty: 'not_executed', error: { code: 'RESULT_UNKNOWN', detail: 'contradictory' } });
    const device = new DeviceClient({ stableDeviceId: 'fixture-device', credential: 'fixture-token',
      endpoint: 'https://fixture.invalid', root: '/fixture', authContext: context() }, f.client);
    await assert.rejects(device.files.write('a', new Uint8Array(), { createNew: true, requestId: 'nonterminal-write' }), {
      code: 'RESULT_UNKNOWN', request_id: 'nonterminal-write', dispatch_stage: 'sent', result_certainty: 'unknown', retryable: false,
    });
    assert.deepEqual(f.sent.map(request => request.operation), ['capabilities', 'file.write']);
  }
});

test('public write requires explicit completed publication and rejects contradictory cancellation', async () => {
  for (const [state, result_certainty] of [
    ['completed', undefined], ['completed', 'unknown'],
    ['cancelled', 'known'], ['cancelled', 'not_executed'],
  ] as const) {
    const f = fixture((request, response) => request.operation === 'capabilities' ? response : {
      ...response, state, ...(state === 'completed'
        ? { result: { ok: true, size: 0, content_hash: '0'.repeat(64), modified_at: '2030-01-01T00:00:00.000Z' } }
        : { result: undefined }),
      ...(result_certainty === undefined ? {} : { result_certainty }),
    });
    const device = new DeviceClient({ stableDeviceId: 'fixture-device', credential: 'fixture-token',
      endpoint: 'https://fixture.invalid', root: '/fixture', authContext: context() }, f.client);
    await assert.rejects(device.files.write('a', new Uint8Array(), { createNew: true, requestId: 'unconfirmed-write' }), {
      code: 'RESULT_UNKNOWN', request_id: 'unconfirmed-write', dispatch_stage: 'sent', result_certainty: 'unknown', retryable: false,
    });
    assert.deepEqual(f.sent.map(request => request.operation), ['capabilities', 'file.write']);
  }
});

test('HTTP writes use the verified create-new capability and preserve vacancy conflicts', async () => {
  const makeDevice = (f: ReturnType<typeof fixture>) => new DeviceClient({ stableDeviceId: 'fixture-device', credential: 'fixture-token',
    endpoint: 'https://fixture.invalid', root: '/fixture', authContext: context() }, f.client);
  for (const declaration of [undefined, false]) {
    const f = fixture((request, response) => request.operation === 'capabilities'
      ? { ...response, result: { ...facts(request), file_create_new: declaration } } : response);
    await assert.rejects(makeDevice(f).files.write('a', new Uint8Array(), { createNew: true, requestId: 'exclusive' }), {
      name: 'FileWriteError', code: 'DEVICE_UNSUPPORTED', dispatch_stage: 'not_sent', result_certainty: 'not_executed', retryable: false,
    });
    assert.deepEqual(f.sent.map(request => request.operation), ['capabilities']);
  }
  const f = fixture((request, response) => request.operation === 'capabilities' ? response : {
    ...response, state: 'rejected', result: undefined, result_certainty: 'not_executed',
    error: { code: 'FILE_CONFLICT', detail: 'Destination exists' },
  });
  const device = makeDevice(f);
  await assert.rejects(device.files.write('a', new Uint8Array(), { createNew: true, root: '/target', requestId: 'occupied' }), error => {
    assert(error instanceof FileWriteError);
    assert.equal(error.code, 'FILE_CONFLICT');
    assert.equal(error.dispatch_stage, 'sent');
    assert.equal(error.result_certainty, 'not_executed');
    assert.equal(error.retryable, false);
    return true;
  });
  assert.deepEqual(f.sent.map(request => request.operation), ['capabilities', 'file.write']);
  assert.deepEqual(f.sent[1].params, { root: '/target', path: 'a', data_b64: '', create_new: true });
  const obsolete = { expectedHash: '', requestId: 'obsolete' };
  await assert.rejects(device.files.write('a', new Uint8Array(), obsolete), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(device.files.write('a', new Uint8Array(), { createNew: 'true' as unknown as boolean }), { code: 'INVALID_ARGUMENT' });
  assert.equal(f.sent.length, 2);
});

test('direct HTTP file writes reject lost or mismatched loopback receipts after exactly one dispatch', { timeout: 10_000 }, async t => {
  const writes: string[] = [];
  const bytes = Uint8Array.of(97);
  const endpoint = await loopback(t, async (request, response) => {
    assert.equal(request.url, '/v1/device');
    const wire = JSON.parse((await requestBytes(request)).toString()) as DeviceRequest;
    if (wire.operation === 'capabilities') return sendJson(response, reply(wire));
    assert.equal(wire.operation, 'file.write');
    if (wire.operation !== 'file.write') return;
    assert.equal(wire.device_id, 'fixture-device');
    assert.equal(wire.runtime_instance_id, 'fixture-instance');
    assert.deepEqual(Buffer.from(wire.params.data_b64, 'base64'), Buffer.from(bytes));
    writes.push(wire.request_id);
    const result = { ok: true, ...writeReceipt(bytes) };
    const completed = { ...reply(wire), result_certainty: 'known', result };
    switch (wire.request_id) {
      case 'size': return sendJson(response, { ...completed, result: { ...result, size: 2 } });
      case 'hash': return sendJson(response, { ...completed, result: { ...result, content_hash: '0'.repeat(64) } });
      case 'contradictory': return sendJson(response, { ...completed, error: { code: 'RESULT_UNKNOWN', detail: 'unconfirmed' } });
      case 'request': return sendJson(response, { ...completed, request_id: 'another-request' });
      case 'device': return sendJson(response, { ...completed, device_id: 'another-device' });
      case 'runtime': return sendJson(response, { ...completed, runtime_instance_id: 'another-runtime' });
      case 'fingerprint': return sendJson(response, { ...completed, request_fingerprint: '0'.repeat(64) });
      case 'drop': response.destroy(); return;
      default: return sendJson(response, completed);
    }
  });
  const device = new DeviceClient({ stableDeviceId: 'fixture-device', credential: 'fixture-token',
    endpoint, root: '/fixture', authContext: context() });
  const faults = ['size', 'hash', 'contradictory', 'request', 'device', 'runtime', 'fingerprint', 'drop'];
  for (const requestId of faults) {
    await assert.rejects(device.files.write('a', bytes, { requestId }), {
      name: 'FileWriteError', code: 'RESULT_UNKNOWN', dispatch_stage: 'sent', result_certainty: 'unknown', retryable: false,
      request_id: requestId, device_id: 'fixture-device', runtime_instance_id: 'fixture-instance',
    });
  }
  assert.deepEqual(writes, faults);
  assert.deepEqual(await device.files.write('a', bytes, { requestId: 'new-explicit-call' }), {
    ok: true, ...writeReceipt(bytes), request_id: 'new-explicit-call', device_id: 'fixture-device', runtime_instance_id: 'fixture-instance',
  });
  assert.deepEqual(writes, [...faults, 'new-explicit-call']);
});

test('Engine-hosted WS file writes reject untrusted loopback receipts without sending again', { timeout: 10_000 }, async t => {
  const writes: string[] = [];
  const bytes = Uint8Array.of(97);
  const endpoint = await loopback(t, async (request, response) => {
    assert.equal(request.url, '/v1/devices/files/write');
    const contentType = request.headers['content-type'];
    assert.equal(typeof contentType, 'string');
    const form = await new Response(await requestBytes(request), { headers: { 'Content-Type': contentType! } }).formData();
    const { request_id } = JSON.parse(String(form.get('meta')));
    assert.deepEqual(new Uint8Array(await (form.get('content') as Blob).arrayBuffer()), bytes);
    writes.push(request_id);
    const receipt = writeReceipt(bytes);
    switch (request_id) {
      case 'size': return sendJson(response, { ...receipt, size: 2 });
      case 'hash': return sendJson(response, { ...receipt, content_hash: '0'.repeat(64) });
      case 'contradictory': return sendJson(response, { ...receipt, error: 'RESULT_UNKNOWN' });
      case 'contradictory-failure': return sendJson(response, { ...receipt, error: 'FILE_CONFLICT', detail: 'conflict',
        dispatch_stage: 'sent', result_certainty: 'not_executed' }, 409);
      case 'unknown-certainty': return sendJson(response, { error: 'RESULT_UNKNOWN', detail: 'unknown',
        dispatch_stage: 'sent', result_certainty: 'not_executed' }, 503);
      case 'drop': response.destroy(); return;
      default: return sendJson(response, receipt);
    }
  });
  const device = new AnywhereClient({ baseUrl: endpoint, auth: () => ({}), authorizationContextId: 'choice' }).wsDevice(wsWorkspace());
  const faults = ['size', 'hash', 'contradictory', 'contradictory-failure', 'unknown-certainty', 'drop'];
  for (const requestId of faults) {
    await assert.rejects(device.files.write('a', bytes, { requestId }), {
      name: 'FileWriteError', code: 'RESULT_UNKNOWN', dispatch_stage: 'sent', result_certainty: 'unknown', retryable: false,
      request_id: requestId,
    });
  }
  assert.deepEqual(writes, faults);
  assert.deepEqual(await device.files.write('a', bytes, { requestId: 'new-explicit-call' }), writeReceipt(bytes));
  assert.deepEqual(writes, [...faults, 'new-explicit-call']);
});

test('file publication evidence has a complete state matrix in the authoritative validator', () => {
  const allowed = {
    accepted: ['unknown'], running: ['unknown'], unknown: ['unknown'], cancelled: ['unknown'],
    completed: ['known'], rejected: ['not_executed'], failed: ['not_executed', 'unknown'],
  };
  for (const [state, certainties] of Object.entries(allowed)) {
    for (const certainty of [undefined, 'known', 'unknown', 'not_executed'] as const) {
      const result = { ok: true, size: 0, content_hash: '0'.repeat(64), modified_at: '2030-01-01T00:00:00.000Z' };
      const failure = { code: 'FILE_CONFLICT', detail: 'fixture' };
      const response = { device_id: 'device', runtime_instance_id: 'instance', request_id: 'request',
        operation: 'file.write', request_fingerprint: '0'.repeat(64), state,
        ...(state === 'completed' ? { result } : { error: failure }),
        ...(certainty === undefined ? {} : { result_certainty: certainty }) };
      assert.equal(validateDeviceDefinition('response', response),
        certainty === undefined ? state !== 'completed' : certainties.includes(certainty), `${state}/${certainty}`);
      assert.equal(validateDeviceDefinition('response', { ...response, result, error: failure }), false, `success and error/${state}`);
      if (certainty === 'not_executed') {
        assert.equal(validateDeviceDefinition('response', { ...response, error: { ...failure, code: 'RESULT_UNKNOWN' } }), false);
      }
    }
  }
  assert.equal(fileWriteCertainty({ state: 'cancelled', result_certainty: 'known' }), 'unknown');
});
