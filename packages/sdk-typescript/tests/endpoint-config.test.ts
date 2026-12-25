import { test } from 'node:test';
import assert from 'node:assert/strict';
import { AnywhereClient, noAuth, RequestConfigValidationError, type DeviceDefinition } from '../dist/index.js';

// @proves SK-14 DV-35 TL-28
// @scenario device-endpoint-config-auth@a2c50b16118ec7de
const enc = { $enc: 'synthetic-operation-credential-envelope' };
const device: DeviceDefinition = { id: 'my-mac', type: 'ws', root: '/device-data', endpoint: 'dep_example', token: enc };
const submission = {
  session_id: 'session',
  request_id: 'endpoint-config',
  input: { kind: 'message' as const, text: 'test' },
};
const permission = { preset: 'readonly' };
function fixture() {
  const bodies: unknown[] = [];
  const client = new AnywhereClient({ baseUrl: 'https://engine.invalid', auth: noAuth(), fetch: async (_url, init) => {
    bodies.push(JSON.parse(String(init?.body)));
    return Response.json({ status: 'accepted', request_id: submission.request_id });
  } });
  return { client, bodies };
}

test('WS endpoint and fixed-device HTTP MCP remain explicit product declarations', async () => {
  const config = { permission, devices: { list: [device] },
    agent: { model_policy: { model_id: 'fixture' }, tools: ['!Bash'] },
    subagents: [{ name: 'child', description: 'fixture', tools: 'all', mcps: ['product'] }],
    mcps: [{
      name: 'product', transport: 'http' as const, connect_from_device: 'my-mac', url: 'http://127.0.0.1:1234/mcp',
      timeout_s: 150, meta: { tenant: { id: 'fixture' }, label: enc },
    }] };
  const before = structuredClone(config);
  const { client, bodies } = fixture();
  await client.submitSessionInput({ ...submission, config });
  assert.deepEqual((bodies[0] as { config: unknown }).config, before);
  assert.deepEqual(config, before);
  assert.equal('workspaces' in config, false);
});

test('invalid WS addressing and stdio device override are rejected before network activity', async () => {
  for (const config of [
    { devices: { list: [{ id: 'd', type: 'ws', root: '/data', token: enc }] } },
    { devices: { list: [{ ...device, endpoint: '' }] } },
    { devices: { list: [{ ...device, endpoint: ' ' }] } },
    { devices: { list: [{ ...device, token: 'not-an-envelope' }] } },
    { devices: { list: [{ ...device, base_url: 'https://another-device.invalid' }] } },
    { devices: { list: [{ id: 'd', type: 'local', root: '/data', endpoint: 'dep_example' }] } },
    { mcps: [{ name: 'm', transport: 'http', url: 'http://localhost/mcp', connect_from_device: null }] },
    { mcps: [{ name: 'm', transport: 'http', url: 'http://localhost/mcp', connect_from_device: ' ' }] },
    { mcps: [{ name: 'm', transport: 'stdio', command: ['server'], connect_from_device: 'my-mac' }] },
    { mcps: [{ name: 'm', transport: 'stdio', command: ['server'], timeout_s: 150 }] },
    { mcps: [{ name: 'm', transport: 'http', url: 'https://mcp.invalid', timeout_s: 301 }] },
    { agent: { tools: 'everything' } },
    { subagents: [{ name: 'child', description: 'fixture', skills: 'inherit' }] },
    { mcps: [{ name: 'm', transport: 'http', url: 'https://mcp.invalid', meta: { nested: { $secret: 'fixture' } } }] },
  ]) {
    const { client, bodies } = fixture();
    await assert.rejects(() => client.submitSessionInput({ ...submission, config: { ...config, permission } }), RequestConfigValidationError);
    assert.equal(bodies.length, 0);
  }
});

test('endpoint and device existence are checked by the engine', async () => {
  const { client, bodies } = fixture();
  const config = { permission, devices: { list: [device] },
    mcps: [{ name: 'm', transport: 'http', connect_from_device: 'not-in-list', url: 'https://mcp.invalid' }] };
  await client.submitSessionInput({ ...submission, config });
  assert.deepEqual(bodies, [{ ...submission, config }]);
});
