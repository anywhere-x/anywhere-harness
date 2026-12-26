// @proves DE-01
// @scenario device-endpoint-config-auth@159c036a7920daa8
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { assertDeviceEndpointFrame, validateDeviceEndpointDefinition, DEVICE_ENDPOINT_LIMITS, DEVICE_ENDPOINT_ROUTES, parseDeviceJson } from '../dist/index.js';

const endpoint = 'dep_' + 'a'.repeat(32);
const connection_id = 'dcn_' + 'b'.repeat(32);
test('endpoint framing, routes and budgets use the shipped authority', () => {
  const authority = JSON.parse(readFileSync(new URL('../../../semantic/specs/05-sdk/contracts/device-endpoints.schema.json', import.meta.url)));
  assert.deepEqual(DEVICE_ENDPOINT_LIMITS, authority.limits);
  assert.deepEqual(DEVICE_ENDPOINT_ROUTES, authority.routes);
  assertDeviceEndpointFrame({ type: 'hello', token: 'synthetic-product-proof', device_id: 'stable-device', runtime_instance_id: 'runtime', endpoint });
  assertDeviceEndpointFrame({ type: 'connected', endpoint, connection_id });
  assertDeviceEndpointFrame({ type: 'request', id: 'identity', method: 'GET', path: '/v1/device/identity' });
  assertDeviceEndpointFrame({ type: 'request', id: 'operation', method: 'POST', path: '/v1/device', body: {} });
  assertDeviceEndpointFrame({ type: 'response', id: 'operation', body: { state: 'completed' } });
  assertDeviceEndpointFrame({ type: 'response', id: 'operation', error: { code: 'DEVICE_UNREACHABLE', detail: 'Result unavailable', dispatch_stage: 'sent', result_certainty: 'unknown' } });
});

test('endpoint frames cannot smuggle URLs, methods, ambiguous replies or implicit authority', () => {
  for (const frame of [
    { type: 'connected', endpoint, connection_id, token: 'unexpected' },
    { type: 'hello', endpoint, device_id: 'd', runtime_instance_id: 'r' },
    { type: 'request', id: 'r', method: 'GET', path: '/v1/device/identity', body: {} },
    { type: 'request', id: 'r', method: 'POST', path: '/arbitrary/http-proxy', body: {} },
    { type: 'request', id: 'r', method: 'POST', path: '/v1/device/observations/next', body: { stream_id: 's', authorization: {}, wait_ms: 1001 } },
    { type: 'response', id: 'r', body: {}, error: { code: 'FAIL', detail: '' } },
    { type: 'response', id: 'r', error: { code: 'FAIL', detail: '' } },
  ]) assert.throws(() => assertDeviceEndpointFrame(frame));
  assert.equal(validateDeviceEndpointDefinition('endpoint', 'https://device.invalid'), false);
  assert.throws(() => parseDeviceJson('{"type":"response","id":"one","id":"two","body":{}}'));
});
