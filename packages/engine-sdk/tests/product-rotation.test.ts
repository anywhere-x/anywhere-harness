/* @proves AM-03 AM-04 DI-04 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { generateKeyPair } from '../dist/product-auth.js';
import * as sdk from '../dist/index.js';
const api = sdk as any, pair = generateKeyPair();
const context = () => ({ baseUrl: 'https://fixture.invalid', privateKeyPem: pair.privatePem, productId: 'fixture-product', productAuthVersion: '7', productKeyVersion: '3' });
const prepare = () => api.prepareProductKeyRotation({ expectedProductAuthVersion: '7', expectedProductKeyVersion: '3', expectedProductRevision: '9' });
function receipt(request: any, result = 'OK') { return { request_id: request.request_id, action: 'rotate-key', product_id: 'fixture-product', result_code: result, product_auth_version: '7', product_key_version: '4', product_revision: '10', delivery: 'first_response_only' }; }
test('rotation requires stable request identity, record revision and both CAS versions', () => {
  const request = prepare();
  assert.equal(typeof request.request_id, 'string');
  assert.deepEqual({ ...request, request_id: 'fixed' }, { request_id: 'fixed', expected_product_auth_version: '7', expected_product_key_version: '3', expected_product_revision: '9' });
  assert.equal(Object.isFrozen(request), true);
  for (const missing of ['expectedProductAuthVersion', 'expectedProductKeyVersion', 'expectedProductRevision']) {
    const input: any = { expectedProductAuthVersion: '7', expectedProductKeyVersion: '3', expectedProductRevision: '9' };
    delete input[missing]; assert.throws(() => api.prepareProductKeyRotation(input));
  }
});
test('first key and repeat receipt-only response preserve intent; CAS revision is absent from JWT', async () => {
  const request = prepare(), bodies: unknown[] = []; let count = 0;
  const fetcher = (async (url: any, init: any) => {
    assert.equal(String(url), 'https://fixture.invalid/v1/products/rotate-key');
    bodies.push(JSON.parse(init.body));
    const claims = JSON.parse(Buffer.from(new Headers(init.headers).get('Authorization')!.split('.')[1], 'base64url').toString());
    assert.deepEqual(Object.keys(claims).sort(), ['aud', 'exp', 'iat', 'iss', 'product_auth_version', 'product_key_version']);
    return Response.json({ receipt: receipt(request), ...(count++ === 0 ? { private_key_pem: 'fixture-first-key' } : {}) });
  }) as typeof fetch;
  const first = await api.rotateProductKey({ ...context(), request, fetch: fetcher });
  const repeated = await api.rotateProductKey({ ...context(), request, fetch: fetcher });
  assert.equal(first.private_key_pem, 'fixture-first-key'); assert.equal(repeated.private_key_pem, undefined);
  assert.deepEqual(first.receipt, repeated.receipt); assert.deepEqual(bodies, [request, request]);
});
test('rotation conflict retains the receipt and record revision', async () => {
  const request = prepare();
  await assert.rejects(api.rotateProductKey({ ...context(), request, fetch: async () => Response.json({ receipt: receipt(request, 'VERSION_CONFLICT') }, { status: 409 }) }), (error: any) => error.code === 'VERSION_CONFLICT' && error.receipt.product_revision === '10' && error.receipt.request_id === request.request_id && error.status === 409);
});
test('rotation refuses old success shape or a receipt missing the declared record revision', async () => {
  const request = prepare(), { product_revision, ...oldReceipt } = receipt(request);
  for (const response of [{ product_id: 'fixture-product', private_key_pem: 'old' }, { receipt: oldReceipt }]) await assert.rejects(api.rotateProductKey({ ...context(), request, fetch: async () => Response.json(response) }));
});
test('missing rotation revision is rejected before any HTTP request', async () => {
  let calls = 0; const { expected_product_revision, ...oldRequest } = prepare();
  await assert.rejects(api.rotateProductKey({ ...context(), request: oldRequest, fetch: async () => { calls++; return Response.json({}); } }));
  assert.equal(calls, 0);
});
