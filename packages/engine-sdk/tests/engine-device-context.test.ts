/* @proves DO-01 SK-09 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { AnywhereClient, noAuth, ProtocolError } from '../dist/index.js';

const workspace = { id: 'fixture', path: '/fixture', device: { id: 'fixture', type: 'local' as const, root: '/fixture' } };
test('engine Device JSON, binary and multipart requests preserve the explicit selected authorization context', async () => {
  const captured: Record<string, unknown>[] = [];
  const options = { baseUrl: 'https://fixture.invalid', auth: noAuth(), authorizationContextId: 'selected-context',
    fetch: (async (url, init) => {
      const value = init?.body instanceof FormData
        ? JSON.parse(String(init.body.get('meta'))) : JSON.parse(String(init?.body));
      captured.push(value);
      if (String(url).endsWith('/read')) return new Response(new Uint8Array(), { headers: { 'X-File-Size': '0' } });
      if (String(url).endsWith('/write')) return Response.json({ size: 0,
        content_hash: 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855', modified_at: '2030-01-01T00:00:00Z' });
      if (String(url).endsWith('/mkdir')) return Response.json({ status: 'created' });
      if (String(url).endsWith('/delete')) return Response.json({ deleted: false });
      if (String(url).endsWith('/move')) return Response.json({ status: 'moved' });
      if (String(url).endsWith('/exec')) return Response.json({ exit_code: 0, output: '', truncated: false, timed_out: false });
      return new Response('{}', { headers: { 'content-type': 'application/json' } });
    }) as typeof fetch };
  const client = new AnywhereClient(options);
  options.authorizationContextId = 'changed-after-construction';
  await client.probeDevice(workspace);
  await client.filesList(workspace, ['.']);
  await client.filesStat(workspace, ['a']);
  await client.filesRead(workspace, 'a');
  await client.filesWrite(workspace, 'a', new Uint8Array());
  await client.filesMkdir(workspace, 'dir');
  await client.filesDelete(workspace, 'a');
  await client.filesMove(workspace, 'a', 'b');
  await client.exec(workspace, { command: 'true' });
  assert.equal(captured.length, 9);
  for (const request of captured) {
    assert.equal(request.authorization_context_id, 'selected-context');
    assert.deepEqual(request.workspace, workspace);
    assert.equal(Object.hasOwn(request, 'user_id'), false);
  }
});

test('engine Device scope is never fabricated from a workspace or product auth', async () => {
  let calls = 0;
  const client = new AnywhereClient({ baseUrl: 'https://fixture.invalid', auth: noAuth(),
    fetch: async () => { calls++; return new Response('{}'); } });
  assert.throws(() => client.probeDevice(workspace), ProtocolError);
  await assert.rejects(client.filesRead(workspace, 'a'), ProtocolError);
  await assert.rejects(client.filesWrite(workspace, 'a', new Uint8Array()), ProtocolError);
  assert.equal(calls, 0);
});
