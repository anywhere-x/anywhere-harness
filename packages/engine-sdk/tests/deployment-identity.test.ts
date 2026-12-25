/* @proves DI-03 DI-04 CF-17 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { generateKeyPairSync, verify, createHash } from 'node:crypto';
import * as sdk from '../dist/index.js';
const api = sdk as any;
const pair = generateKeyPairSync('rsa', { modulusLength: 2048 });
const privateKeyPem = pair.privateKey.export({ type: 'pkcs8', format: 'pem' }).toString();
const publicPem = pair.publicKey.export({ type: 'spki', format: 'pem' }).toString();
const discovery = () => ({ engine_api_version: 'fixture-api', transport_key_revision: 'sha256-spki-der:' + createHash('sha256').update(pair.publicKey.export({ type: 'spki', format: 'der' })).digest('hex'), public_key_pem: publicPem, algorithm: 'rsa-oaep-sha256+aes-256-gcm' });
const identity = () => ({ product_id: 'fixture-product', product_auth_version: '7', product_key_version: '3', product_revision: '9', engine_api_version: 'fixture-api', supported_transports: ['http'], features: [] });
const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), { status, headers: { 'Content-Type': 'application/json' } });
function decode(token: string): Record<string, any> {
  const [header, payload, signature] = token.split('.');
  assert.equal(verify('RSA-SHA256', Buffer.from(header + '.' + payload), pair.publicKey, Buffer.from(signature, 'base64url')), true);
  return JSON.parse(Buffer.from(payload, 'base64url').toString());
}
test('business JWT has product tenant and live versions without a deployment or user identity', () => {
  const claims = decode(api.signProductJwt({ privateKeyPem, productId: 'fixture-product', productAuthVersion: '7', productKeyVersion: '3' }));
  assert.deepEqual(Object.keys(claims).sort(), ['aud', 'exp', 'iat', 'iss', 'product_auth_version', 'product_key_version']);
  assert.equal(claims.aud, 'anywhere-engine');
  assert.equal(claims.iss, 'fixture-product');
  assert.equal(claims.product_auth_version, '7');
  assert.equal(claims.product_key_version, '3');
  assert.ok(claims.exp - claims.iat > 0 && claims.exp - claims.iat <= 300);
  for (const missing of ['productId', 'productAuthVersion', 'productKeyVersion']) {
    const input: any = { privateKeyPem, productId: 'fixture-product', productAuthVersion: '7', productKeyVersion: '3' };
    delete input[missing]; assert.throws(() => api.signProductJwt(input));
  }
  for (const extra of ['subject', 'deploymentId']) assert.throws(() => api.signProductJwt({ privateKeyPem, productId: 'fixture-product', productAuthVersion: '7', productKeyVersion: '3', [extra]: 'legacy' }));
});
test('probe has exactly six claims and an independent random nonce', () => {
  const first = api.createProductIdentityProbe({ privateKeyPem, productId: 'fixture-product' });
  const second = api.createProductIdentityProbe({ privateKeyPem, productId: 'fixture-product' });
  const claims = decode(first.token);
  assert.deepEqual(Object.keys(claims).sort(), ['aud', 'exp', 'iat', 'iss', 'nonce', 'purpose']);
  assert.equal(claims.purpose, 'product_identity_probe');
  assert.equal(claims.aud, 'anywhere-engine:identity-probe');
  assert.equal(claims.nonce, first.nonce);
  assert.ok(Buffer.from(first.nonce, 'base64url').length >= 16);
  assert.notEqual(first.nonce, second.nonce);
  assert.ok(claims.exp - claims.iat > 0 && claims.exp - claims.iat <= 60);
});
test('explicit product probe validates transport and current versions at the new route', async () => {
  const calls: string[] = [];
  const result = await api.probeProductIdentity({ baseUrl: 'https://fixture.invalid', privateKeyPem, productId: 'fixture-product', fetch: (async (url, init) => {
    calls.push(String(url)); assert.equal(init?.redirect, 'error');
    if (calls.length === 1) { assert.equal(new Headers(init?.headers).has('Authorization'), false); return json(discovery()); }
    const claims = decode(new Headers(init?.headers).get('Authorization')!.slice(7));
    return json({ ...identity(), probe_nonce: claims.nonce });
  }) as typeof fetch });
  assert.equal(result.identity.product_auth_version, '7');
  assert.deepEqual(calls, ['https://fixture.invalid/v1/transport-key', 'https://fixture.invalid/v1/product-identity']);
});
for (const invalid of ['probe_nonce', 'product_id', 'product_auth_version', 'deployment_id', 'identity_revision']) {
  test(`probe refuses invalid or removed field ${invalid}`, async () => {
    let calls = 0;
    await assert.rejects(api.probeProductIdentity({ baseUrl: 'https://fixture.invalid', privateKeyPem, productId: 'fixture-product', fetch: (async (_url, init) => {
      if (++calls === 1) return json(discovery());
      const claims = decode(new Headers(init?.headers).get('Authorization')!.slice(7));
      return json({ ...identity(), probe_nonce: claims.nonce, [invalid]: invalid === 'product_auth_version' ? '0' : 'other' });
    }) as typeof fetch }), (error: any) => ['ENGINE_IDENTITY_MISMATCH', 'ENGINE_IDENTITY_UNSUPPORTED'].includes(error.code));
  });
}
test('normal response excludes probe nonce and removed deployment metadata', async () => {
  const input = { baseUrl: 'https://fixture.invalid', purpose: 'normal', authorization: 'Bearer fixture', expectedProductId: 'fixture-product' };
  assert.deepEqual(await api.fetchProductIdentity({ ...input, fetch: async () => json(identity()) }), identity());
  for (const extra of ['probe_nonce', 'deployment_id', 'identity_revision', 'identity_schema_revision']) await assert.rejects(api.fetchProductIdentity({ ...input, fetch: async () => json({ ...identity(), [extra]: 'old' }) }));
});
test('transport discovery requires key revision but rejects identity metadata', async () => {
  assert.deepEqual(await sdk.fetchTransportKey({ baseUrl: 'https://fixture.invalid', fetch: (async () => json(discovery())) as typeof fetch }), discovery());
  for (const value of [{ public_key_pem: publicPem }, { ...discovery(), deployment_id: 'old' }]) await assert.rejects(sdk.fetchTransportKey({ baseUrl: 'https://fixture.invalid', fetch: (async () => json(value)) as typeof fetch }));
});
for (const status of [401, 404, 503]) test(`identity HTTP ${status} never refreshes or registers implicitly`, async () => {
  let calls = 0;
  await assert.rejects(api.fetchProductIdentity({ baseUrl: 'https://fixture.invalid', purpose: 'normal', authorization: 'Bearer fixture', expectedProductId: 'fixture-product', fetch: async () => { calls++; return json({}, status); } }), (error: any) => error.code === (status === 401 ? 'UNAUTHORIZED' : status === 404 ? 'ENGINE_IDENTITY_UNSUPPORTED' : 'ENGINE_IDENTITY_UNAVAILABLE'));
  assert.equal(calls, 1);
});
test('removed SDK names are not compatibility aliases', () => {
  for (const name of ['signDeploymentJwt', 'createDeploymentIdentityProbe', 'fetchDeploymentIdentity', 'probeDeploymentIdentity']) assert.equal(api[name], undefined);
});
