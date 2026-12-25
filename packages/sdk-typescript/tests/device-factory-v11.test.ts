/* @proves DV-26 DV-29 DV-31 DV-32 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { connectDevice } from '../dist/device-client.js';
import { DEVICE_CONTRACT_DIGEST, assertDeviceRequestV11, requestFingerprint, type DeviceRequestV11 } from '@anywhere-x/device-protocol/v11';
import { facts, context } from './device-v11-fixture.ts';

function factoryFixture() {
  const requests: DeviceRequestV11[] = [];
  const paths: string[] = [];
  let bytes = Buffer.from('hello');
  const fetcher = (async (url: any, init?: RequestInit) => {
    const path = new URL(String(url)).pathname; paths.push(path);
    if (path === '/v1/device/identity') return json({ protocol_version: 11, device_id: 'fixture-device', runtime_instance_id: 'fixture-instance', contract_digest: DEVICE_CONTRACT_DIGEST });
    if (path !== '/v1/device') return json({ error: { code: 'NOT_FOUND', detail: 'canonical-only fixture' } }, 404);
    const request: unknown = JSON.parse(String(init?.body)); assertDeviceRequestV11(request); requests.push(request);
    let result: unknown;
    switch (request.operation) {
      case 'capabilities': result = facts(request); break;
      case 'file.list': result = { entries: [] }; break;
      case 'file.read': {
        const offset = request.params.offset;
        const data = bytes.subarray(offset, request.params.length === undefined ? undefined : offset + request.params.length);
        result = { delivery: 'inline', size: bytes.length, byte_length: data.length, offset,
          next_offset: offset + data.length, eof: offset + data.length >= bytes.length, data_b64: data.toString('base64') };
        break;
      }
      case 'file.write': {
        bytes = Buffer.from(request.params.data_b64, 'base64');
        result = {
          ok: true,
          size: bytes.length,
          content_hash: createHash('sha256').update(bytes).digest('hex'),
          modified_at: '2030-01-01T00:00:00.000Z',
        };
        break;
      }
      case 'file.stat': result = { exists: false, resolved_path: '/fixture/missing' }; break;
      case 'exec':
        if ('file_mutation' in request.params) {
          result = request.params.file_mutation.action === 'delete' ? { deleted: true } : { ok: true };
          break;
        }
        result = { outcome: 'completed', output: 'fixture exec', exit_code: 0, truncated: false, timed_out: false, backgrounded: false }; break;
      case 'terminal.open': result = { terminal_id: 'fixture-terminal', device_id: 'fixture-device', state: 'running', cols: 80, rows: 24 }; break;
      case 'terminal.status': result = { terminal_id: 'fixture-terminal', state: 'running', cols: 80, rows: 24, exit_code: null }; break;
      case 'terminal.input': result = { terminal_id: request.params.terminal_id, input_id: request.params.input_id, accepted: true, duplicate: false }; break;
      case 'terminal.resize': result = { terminal_id: request.params.terminal_id, resize_seq: request.params.resize_seq, cols: request.params.cols, rows: request.params.rows, applied: true }; break;
      case 'terminal.output': result = { terminal_id: 'fixture-terminal', mode: 'snapshot', events: [
        { stream_id: 'fixture-stream', seq: '1', kind: 'data', base_offset: 0, next_offset: 2, data_b64: 'aGk=' },
        { stream_id: 'fixture-stream', seq: '2', kind: 'end', state: 'exited', exit_code: 0 },
      ] }; break;
      case 'terminal.close': result = { terminal_id: 'fixture-terminal', state: 'closed' }; break;
      default: throw new Error('fixture does not emulate an undeclared golden operation');
    }
    return json({ device_id: 'fixture-device', runtime_instance_id: 'fixture-instance', request_id: request.request_id,
      operation: request.operation, request_fingerprint: requestFingerprint(request), state: 'completed', result,
      ...(['file.write', 'exec', 'terminal.open'].includes(request.operation) ? { result_certainty: 'known' } : {}) });
  }) as typeof fetch;
  return { fetcher, requests, paths };
}
function json(body: unknown, status = 200) { return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } }); }

test('public HTTP factory preserves friendly file/exec/PTY operations using only canonical v11', async () => {
  const fixture = factoryFixture();
  const device = await connectDevice({ endpoint: 'https://fixture.invalid', credential: 'fixture-token',
    root: '/fixture', authContext: context(), fetch: fixture.fetcher } as any);
  assert.equal((await device.capabilities()).protocol_version, 11);
  assert.equal(device.deviceId, 'fixture-device');
  await device.files.write('a', new TextEncoder().encode('changed'));
  assert.equal(new TextDecoder().decode((await device.files.read('a')).bytes), 'changed');
  assert.equal((await device.files.read('a', { offset: 99 })).bytes.length, 0);
  assert.equal((await device.files.read('a', { offset: 7 })).size, 7);
  await device.files.move('a', 'b', { overwrite: false });
  await device.files.mkdir('dir'); await device.files.delete('b');
  const requestsBeforeExec = fixture.requests.length;
  const exec = await device.exec('fixture-command', { cwd: 'sub', timeoutMs: 10, maxOutputBytes: 32, apply_sandbox: false, outside_sandbox: false });
  assert.equal(exec.output, 'fixture exec');
  assert.deepEqual(fixture.requests.slice(requestsBeforeExec).map(request => request.operation), ['capabilities', 'exec']);
  const terminal = await device.terminalOpen(undefined, { cols: 80, rows: 24, root: '/fixture', cwd: '/fixture', apply_sandbox: false, outside_sandbox: false });
  await device.terminalStatus(terminal.terminal_id);
  await device.terminalInput(terminal.terminal_id, 'fixture-input', new Uint8Array([1, 2]));
  await device.terminalResize(terminal.terminal_id, 81, 25);
  await device.terminalResize(terminal.terminal_id, 81, 25);
  const events = [];
  for await (const event of device.terminalOutput(terminal.terminal_id, 0, { follow: false })) events.push(event);
  assert.equal(events[0].event, 'output');
  assert.equal(events[1].event, 'end');
  await device.terminalClose(terminal.terminal_id);
  const move = fixture.requests.find(r => r.operation === 'exec' && 'file_mutation' in r.params && r.params.file_mutation.action === 'move')!;
  assert.deepEqual(move.params, { root: '/fixture', file_mutation: { action: 'move', from: 'a', to: 'b', overwrite: false } });
  const execution = fixture.requests.find(r => r.operation === 'exec' && !('file_mutation' in r.params))!;
  assert.equal((execution.params as any).cwd, '/fixture/sub');
  const resize = fixture.requests.filter(r => r.operation === 'terminal.resize');
  assert.deepEqual(resize.map(r => (r.params as any).resize_seq), ['1', '2']);
  assert.ok(fixture.paths.every(path => ['/v1/device/identity', '/v1/device'].includes(path)));
});

test('root and explicit context views retain their own authorization selection without mutating another view', async () => {
  const fixture = factoryFixture();
  const device = await connectDevice({ endpoint: 'https://fixture.invalid', credential: 'fixture-token', root: '/fixture', authContext: context(), fetch: fixture.fetcher } as any);
  const otherRoot = device.withRoot('/fixture/other');
  await otherRoot.files.list('.');
  const other = device.withContext({ kind: 'direct_device', authorization_context_id: 'fixture-B-choice' });
  await other.files.stat('missing');
  await device.files.list('.');
  const list = fixture.requests.filter(r => r.operation === 'file.list');
  assert.equal((list[0].params as any).root, '/fixture/other');
  assert.equal((list[1].params as any).root, '/fixture');
  assert.equal(list[1].authorization.auth_context.authorization_context_id, 'fixture-explicit-choice');
  const stat = fixture.requests.find(r => r.operation === 'file.stat')!;
  assert.equal(stat.authorization.auth_context.authorization_context_id, 'fixture-B-choice');
});
