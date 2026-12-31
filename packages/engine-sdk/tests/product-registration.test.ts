/* @proves CF-16 SK-09 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EngineError, ProtocolError, TransportError, registerProduct } from '../dist/index.js';

const ok = () => Response.json({ product_id: 'prod_1', name: 'Fixture', private_key_pem: '-----BEGIN PRIVATE KEY-----',
  transport_public_key_pem: '-----BEGIN PUBLIC KEY-----' });
const register = (response: Response | (() => Promise<Response>), init?: { productId?: string }) =>
  registerProduct({ baseUrl: 'https://engine.invalid/', name: 'Fixture product', ...(init ?? {}),
    fetch: (async () => typeof response === 'function' ? response() : response) as typeof fetch });

test('registration closed (404, empty body) is an EngineError with code NOT_FOUND, never a SyntaxError', async () => {
  for (const response of [new Response(null, { status: 404 }), new Response('', { status: 404 }),
    Response.json({ error: 'NOT_FOUND', detail: 'Route not found' }, { status: 404 })]) {
    await assert.rejects(register(response), (error: unknown) => {
      assert.ok(error instanceof EngineError, `EngineError, got ${error?.constructor.name}`);
      assert.equal(error.code, 'NOT_FOUND');
      assert.equal(error.status, 404);
      assert.equal(error.retryable, false);
      return true;
    });
  }
});

test('a rejected registration body (400) is an EngineError whose message does not echo the engine detail', async () => {
  const detail = 'Invalid product registration body name="SECRET-PRODUCT-NAME" api_key=sk-leaked';
  await assert.rejects(register(Response.json({ error: 'INVALID_ARGUMENT', detail }, { status: 400 })), (error: unknown) => {
    assert.ok(error instanceof EngineError);
    assert.equal(error.code, 'INVALID_ARGUMENT');
    assert.equal(error.status, 400);
    for (const leaked of ['SECRET-PRODUCT-NAME', 'sk-leaked', 'Invalid product registration body']) {
      assert.equal(error.message.includes(leaked), false, `message must not contain ${leaked}`);
      assert.equal(String(error.detail).includes(leaked), false, `detail must not contain ${leaked}`);
    }
    assert.equal(error.detail, 'Product registration body was rejected');
    return true;
  });
});

test('a draining engine (503 ENGINE_UNAVAILABLE) is surfaced with its code and SDK wording, never auto-retryable', async () => {
  // The engine refuses the anonymous registration outright while draining (engine-server routes.rs,
  // errors.md N-12/N-15); nothing was written, so the product alone decides when to try again.
  await assert.rejects(register(Response.json({ error: 'ENGINE_UNAVAILABLE', detail: 'Engine is draining' }, { status: 503 })), (error: unknown) => {
    assert.ok(error instanceof EngineError);
    assert.equal(error.code, 'ENGINE_UNAVAILABLE');
    assert.equal(error.status, 503);
    assert.equal(error.retryable, false);
    assert.equal(error.category, 'state');
    assert.equal(error.message.includes('Engine is draining'), false, 'the engine detail is not echoed');
    assert.equal(error.detail, 'Product registration was not processed because the engine is draining; retry only after the engine is ready');
    return true;
  });
});

test('a non-JSON failure is a ProtocolError, not a SyntaxError', async () => {
  for (const response of [new Response('<html>502 Bad Gateway</html>', { status: 502 }),
    new Response('not json', { status: 500 }), Response.json({ unexpected: true }, { status: 400 })]) {
    await assert.rejects(register(response), (error: unknown) => error instanceof ProtocolError);
  }
});

test('a transport failure is a TransportError and a 2xx with the wrong shape is a ProtocolError', async () => {
  await assert.rejects(register(async () => { throw new TypeError('fetch failed'); }), TransportError);
  for (const body of [{}, null, { product_id: 'p' }, 'string', { product_id: 'p', name: 'n', private_key_pem: 1, transport_public_key_pem: 'k' }]) {
    await assert.rejects(register(Response.json(body)), ProtocolError);
  }
});

test('a successful registration posts the optional product_id and returns the key once', async () => {
  const bodies: unknown[] = [];
  const fetcher = (async (_url: unknown, init: RequestInit) => {
    assert.equal(init.method, 'POST');
    assert.equal((init as RequestInit & { redirect?: string }).redirect, 'error');
    bodies.push(JSON.parse(String(init.body)));
    return ok();
  }) as typeof fetch;
  const result = await registerProduct({ baseUrl: 'https://engine.invalid/', name: 'Fixture product', fetch: fetcher });
  assert.equal(result.private_key_pem.startsWith('-----BEGIN PRIVATE KEY-----'), true);
  await registerProduct({ baseUrl: 'https://engine.invalid/', name: 'Fixture product', productId: 'prod_1', fetch: fetcher });
  assert.deepEqual(bodies, [{ name: 'Fixture product' }, { name: 'Fixture product', product_id: 'prod_1' }]);
});
