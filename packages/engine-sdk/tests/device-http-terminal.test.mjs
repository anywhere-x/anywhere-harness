import assert from 'node:assert/strict';
import test from 'node:test';
import { DEVICE_CONTRACT_DIGEST, assertDeviceRequestV11, requestFingerprint } from '@anywhere-x/device-protocol/v11';
import { connectDevice } from '../dist/index.js';
import { facts, reply } from './device-v11-fixture.ts';

const identity = {
  protocol_version: 11,
  contract_digest: DEVICE_CONTRACT_DIGEST,
  device_id: 'fixture-device',
  runtime_instance_id: 'fixture-instance',
};
const json = body => new Response(JSON.stringify(body), { headers: { 'content-type': 'application/json' } });

function connect(fetchOperation, root) {
  return connectDevice({
    endpoint: 'http://fixture.invalid',
    credential: 'test-only',
    root,
    authContext: { kind: 'direct_device', authorization_context_id: 'fixture' },
    fetch: async (url, init) => {
      if (init.method === 'GET') {
        assert.equal(new URL(url).pathname, '/v1/device/identity');
        return json(identity);
      }
      assert.equal(new URL(url).pathname, '/v1/device');
      const request = JSON.parse(init.body);
      assertDeviceRequestV11(request);
      return fetchOperation(request);
    },
  });
}

function complete(request, result) {
  return {
    device_id: identity.device_id,
    runtime_instance_id: identity.runtime_instance_id,
    request_id: request.request_id,
    operation: request.operation,
    request_fingerprint: requestFingerprint(request),
    state: 'completed',
    result,
  };
}

test('the HTTP client preserves native Windows paths independently of the caller platform', async () => {
  const root = 'C:\\work';
  let opened = false;
  const device = await connect(request => {
    if (request.operation === 'capabilities') {
      return json(complete(request, {
        ...facts(request), os: 'windows', shell: 'C:\\Windows\\System32\\WindowsPowerShell\\v1.0\\powershell.exe',
        directories: { home: 'C:\\Users\\fixture' },
      }));
    }
    assert.equal(request.operation, 'terminal.open');
    assert.equal(request.params.root, root);
    assert.equal(request.params.cwd, root);
    assert.equal(Object.hasOwn(request.params, 'command'), false);
    opened = true;
    return json({
      ...complete(request, { terminal_id: 'term', device_id: identity.device_id, state: 'running', cols: 80, rows: 24 }),
      result_certainty: 'known',
    });
  }, root);
  await device.terminalOpen(undefined, { cols: 80, rows: 24 });
  assert.equal(opened, true);
});

test('the HTTP client parses byte-fragmented SSE and cancels the unread stream when the iterator returns', async () => {
  const dataBase64 = Buffer.from('实时字节').toString('base64');
  const output = { event: 'output', data_base64: dataBase64, base_offset: 0, next_offset: 12 };
  const end = { event: 'end', state: 'exited', reason: 'terminal_exited', exit_code: 0 };
  let cancelled = false;
  let streams = 0;
  const device = await connect(request => {
    if (request.operation === 'capabilities') return json(reply(request));
    assert.equal(request.operation, 'terminal.output');
    assert.equal(request.params.follow, true);
    streams++;
    const response = complete(request, { mode: 'follow', terminal_id: 'id', stream_id: 'fixture-stream', base_offset: 0, next_offset: 12 });
    const data = { stream_id: 'fixture-stream', seq: '1', kind: 'data', base_offset: 0, next_offset: 12, data_b64: dataBase64 };
    const ended = { stream_id: 'fixture-stream', seq: '2', kind: 'end', state: 'exited', exit_code: 0 };
    const bytes = new TextEncoder().encode([
      ': keep-alive\r\n\r\n', `event: response\r\ndata: ${JSON.stringify(response)}\r\n\r\n`,
      `event: stream\ndata: ${JSON.stringify(data)}\n\n`, ': heartbeat\n\n',
      `event: stream\ndata: ${JSON.stringify(ended)}\n\n`,
    ].join(''));
    let offset = 0;
    return new Response(new ReadableStream({
      pull(controller) {
        if (offset < bytes.length) controller.enqueue(bytes.subarray(offset, ++offset));
      },
      cancel() { cancelled = true; },
    }), { headers: { 'content-type': 'text/event-stream' } });
  });
  const iterator = device.terminalOutput('id', 0, { follow: true });
  assert.deepEqual((await iterator.next()).value, output);
  assert.deepEqual((await iterator.next()).value, end);
  await iterator.return();
  assert.equal(streams, 1);
  assert.equal(cancelled, true);
});
