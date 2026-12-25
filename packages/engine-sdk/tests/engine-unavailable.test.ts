import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EngineError, ERROR_CODES, AnywhereClient, noAuth } from '../dist/index.js';

// @proves N-12 N-15
test('deployment-unavailable is a declared engine rejection without automatic resend', async () => {
  let requests = 0;
  const client = new AnywhereClient({ baseUrl: 'https://engine.invalid', auth: noAuth(),
    fetch: async () => {
      requests += 1;
      return Response.json({ error: 'ENGINE_UNAVAILABLE', detail: 'engine is not accepting new requests' }, { status: 503 });
    },
  });
  assert.ok(ERROR_CODES.includes('ENGINE_UNAVAILABLE'));
  await assert.rejects(() => client.createSessionNext({ request_id: "fixture-create" }), error => {
    assert.ok(error instanceof EngineError);
    assert.equal(error.code, 'ENGINE_UNAVAILABLE');
    assert.equal(error.status, 503);
    assert.equal(error.retryable, false);
    assert.equal(error.category, 'state');
    assert.equal(error.recovery, 'none');
    return true;
  });
  assert.equal(requests, 1);
});
