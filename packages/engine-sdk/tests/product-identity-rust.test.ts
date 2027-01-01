/* @proves CF-16 DI-02 DI-03 DI-04 */
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createPublicKey, createSign } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { Ajv2020 } from 'ajv/dist/2020.js';

import {
  bearerAuth, createProductIdentityProbe, fetchProductIdentity, fetchTransportKey, generateKeyPair,
  AnywhereClient, observationTimeline, probeProductIdentity, registerProduct, signProductJwt,
} from '../dist/index.js';

const productId = 'anywhere-local-fixture';
const dbName = 'isolated-auth.db';
const privateMarker = 'BEGIN PRIVATE KEY';
const engineRoot = resolve(import.meta.dirname, '../../engine');
// Test-fixture variable set by scripts/test-engine.mjs; the product never reads it.
const binary = process.env.ANYWHERE_TEST_ENGINE_BIN
  ? resolve(process.env.ANYWHERE_TEST_ENGINE_BIN)
  : resolve(engineRoot, process.env.CARGO_TARGET_DIR ?? 'target', 'debug',
    process.platform === 'win32' ? 'anywhere-engine.exe' : 'anywhere-engine');

async function start(root: string, transportKey: string, allow: boolean) {
  const config = join(root, 'engine-config.json');
  await writeFile(config, JSON.stringify({
    server: { deployment_mode: 'single', host: '127.0.0.1', port: 0, transport_key: transportKey },
    components: { store: { type: 'sqlite', config: { path: dbName } }, message_bus: { type: 'in_process' } },
    auth: { allow_product_registration: allow },
  }), { mode: 0o600 });
  const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !/^ANYWHERE_/i.test(key)));
  const child = spawn(binary, ['--config', config, '--parent-control'], { cwd: root, env, windowsHide: true });
  const closed = once(child, 'close');
  const lines = createInterface({ input: child.stdout });
  let privateLogged = false;
  let recentOutput = '';
  const checkLog = (chunk: string) => {
    const next = recentOutput + chunk;
    privateLogged ||= next.includes(privateMarker);
    recentOutput = next.slice(-privateMarker.length);
  };
  child.stderr.setEncoding('utf8').on('data', checkLog);
  child.stdout.setEncoding('utf8').on('data', checkLog);
  child.stdin.on('error', () => {}); // An early child exit may close the parent-control pipe.

  const readiness = new Promise<string>((ready) => {
    lines.on('line', line => {
      const match = /^Engine started: (http:\/\/127\.0\.0\.1:\d+)$/.exec(line);
      if (match) ready(match[1]);
    });
  });
  const killDeadline = setTimeout(() => child.kill('SIGKILL'), 20_000);
  let baseUrl: string;
  try {
    baseUrl = await Promise.race([readiness, closed.then(() => {
      throw new Error('Rust engine exited before loopback startup announcement');
    })]);
  } finally {
    clearTimeout(killDeadline);
    lines.close();
  }

  return {
    baseUrl,
    async stop() {
      if (child.exitCode === null && child.signalCode === null) child.stdin.end('shutdown\n');
      const shutdownDeadline = setTimeout(() => child.kill('SIGKILL'), 10_000);
      try {
        const [code] = await closed;
        assert.equal(code, 0);
        assert(!privateLogged, 'process logs must not contain private key material');
      } finally {
        clearTimeout(shutdownDeadline);
      }
    },
  };
}

async function request(baseUrl: string, path: string, init: RequestInit = {}) {
  const response = await fetch(baseUrl + path, { ...init, redirect: 'error', signal: AbortSignal.timeout(12_000) });
  assert.equal(response.headers.get('content-type'), 'application/json');
  assert.equal(response.headers.get('cache-control'), 'no-store');
  return { status: response.status, body: await response.json() };
}

function token(privateKeyPem: string, auth = '1', key = '1') {
  return signProductJwt({ privateKeyPem, productId, productAuthVersion: auth, productKeyVersion: key });
}

function identityRequest(baseUrl: string, jwt?: string) {
  return request(baseUrl, '/v1/product-identity', jwt ? { headers: { Authorization: `Bearer ${jwt}` } } : {});
}

function assertRejected(reply: Awaited<ReturnType<typeof request>>, jwt?: string) {
  assert.equal(reply.status, 401);
  assert.equal(reply.body.error?.code ?? reply.body.error, 'UNAUTHORIZED');
  const encoded = JSON.stringify(reply.body);
  assert(!encoded.includes(privateMarker) && (!jwt || !encoded.includes(jwt)), 'never echo a credential');
}

function signRaw(privateKeyPem: string, claims: string, header = '{"alg":"RS256"}') {
  const input = `${Buffer.from(header).toString('base64url')}.${Buffer.from(claims).toString('base64url')}`;
  return `${input}.${createSign('RSA-SHA256').update(input).sign(privateKeyPem).toString('base64url')}`;
}

test('Node SDK proves a product against the Rust listener and reuses the persisted identity on restart', { timeout: 65_000 }, async () => {
  const root = await mkdtemp(join(tmpdir(), 'sdk-rust-product-identity-'));
  const hostTransport = generateKeyPair();
  let engine: Awaited<ReturnType<typeof start>> | undefined;
  try {
    engine = await start(root, hostTransport.privatePem, true);
    const { baseUrl } = engine;
    const firstDiscovery = await fetchTransportKey({ baseUrl });
    assert.equal(firstDiscovery.public_key_pem, hostTransport.publicPem);
    assert.equal(firstDiscovery.engine_api_version, '1');
    assertRejected(await identityRequest(baseUrl));
    const malformed = await identityRequest(baseUrl, 'a.b.c');
    assertRejected(malformed, 'a.b.c');

    const registrationBody = { name: 'Anywhere Local', product_id: productId };
    const input = { headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(registrationBody) };
    assert.equal((await request(baseUrl, '/v1/products', { method: 'PUT', ...input })).status, 404);
    const wrongContentType = await request(baseUrl, '/v1/products', {
      method: 'POST', body: input.body, headers: { 'Content-Type': 'text/plain' },
    });
    assert.equal(wrongContentType.status, 400);
    assert.equal(wrongContentType.body.error, 'INVALID_ARGUMENT');
    for (const invalidBody of [
      { ...registrationBody, public_key_pem: hostTransport.publicPem },
      [registrationBody.name, registrationBody.product_id],
    ]) {
      const invalid = await request(baseUrl, '/v1/products', {
        method: 'POST', ...input, body: JSON.stringify(invalidBody),
      });
      assert.equal(invalid.status, 400);
      assert.equal(invalid.body.error, 'INVALID_ARGUMENT');
    }

    const first = await registerProduct({ baseUrl, name: registrationBody.name, productId });
    assert.deepEqual(Object.keys(first).sort(), ['name', 'private_key_pem', 'product_id', 'transport_public_key_pem']);
    assert.equal(first.product_id, productId);
    assert.equal(first.transport_public_key_pem, firstDiscovery.public_key_pem);
    const regular = token(first.private_key_pem);
    const normal = await fetchProductIdentity({ baseUrl, purpose: 'normal', expectedProductId: productId, authorization: `Bearer ${regular}` });
    assert.deepEqual([normal.product_auth_version, normal.product_key_version, normal.product_revision], ['1', '1', '1']);
    assert(!('probe_nonce' in normal));
    const probe = createProductIdentityProbe({ privateKeyPem: first.private_key_pem, productId });
    const proved = await fetchProductIdentity({ baseUrl, purpose: 'probe', expectedProductId: productId, expectedProbeNonce: probe.nonce, authorization: `Bearer ${probe.token}` });
    assert.equal(proved.probe_nonce, probe.nonce);
    const session = (jwt: string) => request(baseUrl, '/sessions/create', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ request_id: 'auth-boundary-fixture' }),
    });
    assertRejected(await session(probe.token), probe.token);
    const created = await session(regular);
    assert.equal(created.status, 200);
    assert.equal(created.body.status, 'created', 'the rejected probe must not have created the session');
    assert.equal(created.body.request_id, 'auth-boundary-fixture');
    assert.equal(created.body.main_agent_id, 'm');
    const wronglySigned = token(hostTransport.privatePem);
    assertRejected(await identityRequest(baseUrl, wronglySigned), wronglySigned);
    const now = Math.floor(Date.now() / 1000);
    const claims = {
      iss: productId, aud: 'anywhere-engine', product_auth_version: '1', product_key_version: '1',
      iat: now - 1.5, nbf: now - 1.25, exp: now + 55.5,
    };
    const valid = signRaw(first.private_key_pem, JSON.stringify(claims));
    assert.equal((await identityRequest(baseUrl, valid)).status, 200);
    const probeClaims = {
      iss: productId, aud: 'anywhere-engine:identity-probe', purpose: 'product_identity_probe',
      iat: claims.iat, exp: claims.exp, nonce: probe.nonce,
    };
    for (const bad of [
      signRaw(first.private_key_pem, `${JSON.stringify(claims).slice(0, -1)},"iss":"${productId}"}`),
      signRaw(first.private_key_pem, JSON.stringify(claims), '["RS256","JWT"]'),
      signRaw(first.private_key_pem, JSON.stringify({ ...claims, product_key_version: '01' })),
      signRaw(first.private_key_pem, JSON.stringify({ ...claims, iat: now - 600, exp: now - 300 })),
      signRaw(first.private_key_pem, JSON.stringify({ ...probeClaims, nonce: `${probe.nonce}=` })),
    ]) {
      assertRejected(await identityRequest(baseUrl, bad), bad);
    }

    const rotated = await registerProduct({ baseUrl, name: 'ignored replacement name', productId });
    assert.equal(rotated.name, registrationBody.name);
    assertRejected(await identityRequest(baseUrl, regular), regular);
    assertRejected(await identityRequest(baseUrl, probe.token), probe.token);
    const rotatedProof = await probeProductIdentity({ baseUrl, productId, privateKeyPem: rotated.private_key_pem });
    assert.deepEqual([rotatedProof.identity.product_auth_version, rotatedProof.identity.product_key_version, rotatedProof.identity.product_revision], ['1', '2', '2']);
    await engine.stop();
    engine = undefined;

    const file = join(root, dbName);
    assert(!(await readFile(file)).includes(privateMarker), 'engine database must not contain a registered private key');
    const stored = new DatabaseSync(file);
    try {
      const row = stored.prepare('SELECT public_key_pem, status FROM products WHERE id = ?').get(productId);
      assert.equal(row?.public_key_pem, createPublicKey(rotated.private_key_pem).export({ type: 'spki', format: 'pem' }));
      assert.equal(row?.status, 'enabled');
      assert.equal(stored.prepare('SELECT product_id FROM view_agent WHERE session_id = ?').get(created.body.session_id)?.product_id, productId);
      assert.equal(stored.prepare("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'deployment_identity'").get(), undefined);
    } finally {
      stored.close();
    }

    engine = await start(root, hostTransport.privatePem, false);
    const endpoint = engine.baseUrl;
    assert.deepEqual(await fetchTransportKey({ baseUrl: endpoint }), firstDiscovery);
    assertRejected(await identityRequest(endpoint, regular), regular);
    const current = token(rotated.private_key_pem, '1', '2');
    assert.equal((await identityRequest(endpoint, current)).status, 200);
    const closed = await request(endpoint, '/v1/products', { method: 'POST', body: 'invalid JSON' });
    assert.equal(closed.status, 404);
    assert.equal(closed.body.error, 'NOT_FOUND');
    assert.equal((await request(endpoint, '/v1/deployment-identity')).status, 404);

    // The restarted engine can hold a short write lock during maintenance.
    // Wait only on this fixture connection. The engine must still return 503
    // when this connection deliberately holds BEGIN EXCLUSIVE below.
    const control = new DatabaseSync(file, { timeout: 5_000 });
    try {
      control.prepare('UPDATE products SET product_auth_version = 2, product_revision = 3 WHERE id = ?').run(productId);
      const revoked = await identityRequest(endpoint, current);
      assertRejected(revoked, current);
      assert.notEqual(revoked.body.detail, malformed.body.detail);
      const wrongKeyVersion = token(rotated.private_key_pem, '2', '1');
      const stale = await identityRequest(endpoint, wrongKeyVersion);
      assertRejected(stale, wrongKeyVersion);
      assert.equal(stale.body.detail, revoked.body.detail);
      const newJwt = token(rotated.private_key_pem, '2', '2');
      assert.equal((await identityRequest(endpoint, newJwt)).status, 200);
      control.exec('BEGIN EXCLUSIVE');
      try {
        assertRejected(await identityRequest(endpoint, 'a.b.c'));
        const unavailable = await identityRequest(endpoint, newJwt);
        assert.equal(unavailable.status, 503);
        assert.equal(unavailable.body.error, 'ENGINE_UNAVAILABLE');
      } finally {
        control.exec('ROLLBACK');
      }
      assert.equal((await identityRequest(endpoint, newJwt)).status, 200);
    } finally {
      control.close();
    }
  } finally {
    try { await engine?.stop(); }
    finally { await rm(root, { recursive: true, force: true }); }
  }
});

// @scenario live-incremental-frames@8a6246f9ed87b1ce
test('Node SDK observes the SQLite engine through the new session endpoints', { timeout: 45_000 }, async () => {
  const schema = JSON.parse(await readFile(new URL(
    '../../../semantic/specs/05-sdk/contracts/next-design-schemas/sessions/observation.schema.json', import.meta.url), 'utf8'));
  const validateLive = new Ajv2020({ strict: false }).compile({
    $ref: '#/$defs/live',
    $defs: schema.$defs,
  });
  const root = await mkdtemp(join(tmpdir(), 'sdk-rust-session-observation-'));
  const abort = new AbortController();
  const signal = AbortSignal.any([abort.signal, AbortSignal.timeout(30_000)]);
  const calls: { path?: string; body: string }[] = [];
  const firstThinking = Promise.withResolvers<void>();
  const appendedThinking = Promise.withResolvers<void>();
  const endedThinking = Promise.withResolvers<void>();
  const model = createServer(async (request, response) => {
    try {
      let body = '';
      for await (const chunk of request) body += chunk;
      calls.push({ path: request.url, body });
      response.writeHead(200, { 'Content-Type': 'text/event-stream' });
      const reasoning = 'response.reasoning_summary_text.delta';
      const writeThinking = (delta: string) =>
        response.write(`event: ${reasoning}\ndata: ${JSON.stringify({ type: reasoning, delta })}\n\n`);
      writeThinking('💭');
      await Promise.race([firstThinking.promise, once(response, 'close', { signal })]);
      if (response.destroyed) return;
      writeThinking(' plan');
      await Promise.race([appendedThinking.promise, once(response, 'close', { signal })]);
      if (response.destroyed) return;
      response.write('event: response.output_text.delta\ndata: {"type":"response.output_text.delta","delta":"A durable SDK reply"}\n\n');
      await Promise.race([endedThinking.promise, once(response, 'close', { signal })]);
      if (response.destroyed) return;
      response.end('event: response.completed\ndata: {"type":"response.completed","response":{"status":"completed"}}\n\n');
    } catch {
      response.destroy();
    }
  });
  let engine: Awaited<ReturnType<typeof start>> | undefined;
  try {
    model.listen(0, '127.0.0.1');
    await once(model, 'listening', { signal });
    const address = model.address();
    assert(address && typeof address === 'object');
    engine = await start(root, generateKeyPair().privatePem, true);
    const { baseUrl } = engine;
    const product = await registerProduct({ baseUrl, productId, name: 'Session observation fixture' });
    const client = new AnywhereClient({ baseUrl, auth: bearerAuth(token(product.private_key_pem)), timeoutMs: 10_000 });
    const stream = client.streamSessionUpdates.bind(client);
    client.streamSessionUpdates = async (...args) => {
      const connection = await stream(...args);
      const events = (async function* () {
        for await (const frame of connection.events) {
          if (frame.event === 'live') {
            assert(validateLive(frame.data), JSON.stringify(validateLive.errors));
          }
          yield frame;
        }
      })();
      return { ...connection, events };
    };
    const { session_id: sessionId } = await client.createSessionNext({ request_id: 'observe-first' });
    const states = client.subscribeSessionUpdates(sessionId, { signal });
    try {
      const first = await states.next();
      assert(!first.done);
      assert.equal(first.value.snapshot?.activity, 'idle');
      assert.deepEqual(observationTimeline(first.value), []);
      assert(!(await states.next()).done, 'the preview snapshot opens observation');
      const receipt = await client.submitSessionInput({
        session_id: sessionId, request_id: 'input-1', input: { kind: 'message', text: 'SDK first input' },
        config: {
          agent: { name: 'assistant', model_policy: { model_id: 'sdk-catalog' }, tools: [] },
          models: [{ id: 'sdk-catalog', name: 'wire-model', provider: 'openai-responses',
            base_url: `http://127.0.0.1:${address.port}/v1`, context_window_tokens: 32768 }],
          permission: { preset: 'readonly' },
        },
      });
      assert.deepEqual(receipt, { request_id: 'input-1', status: 'accepted' });
      for await (const state of states) {
        const thinking = Object.values(state.preview.items).find(item => item.kind === 'thinking');
        if (thinking?.text === '💭') firstThinking.resolve();
        if (thinking?.text === '💭 plan') {
          appendedThinking.resolve();
          if (typeof thinking.ended_at === 'number') endedThinking.resolve();
        }
        const items = observationTimeline(state);
        const completed = items.filter(item => item.kind === 'run' && item.outcome === 'completed');
        if (completed.length === 0) continue;
        assert.equal(completed.length, 1);
        assert.equal(state.snapshot?.activity, 'idle');
        assert.equal(state.snapshot?.agents[0].model_id, 'sdk-catalog');
        assert.equal(state.snapshot?.agents[0].config_request_id, 'input-1');
        assert(items.some(item => item.kind === 'assistant_message' && item.text === 'A durable SDK reply'));
        const readBack = await client.readSessionTimeline(sessionId, { signal, expand_recent: 1 });
        assert.deepEqual(readBack.snapshot, state.snapshot);
        assert.equal(readBack.observation_cursor, state.cursor);
        // A terminal update can add checkpoints around a Run the SDK already holds.
        // Compare committed items by the identity used by the observation reducer.
        const byItemId = (entries: typeof items) => new Map(entries.map(item => [item.item_id, item]));
        assert.deepEqual(byItemId(readBack.items), byItemId(items));
        const checkpoints = items.filter(item => item.kind === 'checkpoint');
        assert.equal(checkpoints.length, 2);
        assert(checkpoints.some(item => item.checkpoint_id === 'cp-0' &&
          Array.isArray(item.checkpoint_actions) && item.checkpoint_actions.includes('rewind')));
        assert(checkpoints.some(item => item.rev === completed[0].rev &&
          Array.isArray(item.checkpoint_actions) && item.checkpoint_actions.includes('fork')));
        const main = readBack.snapshot.agents[0];
        assert(main.last_completed);
        const startedAt = completed[0].started_at;
        assert.equal(typeof startedAt, 'number');
        const status = await client.readSessionStatuses([sessionId, 'unknown-session'], { signal });
        assert.deepEqual(status, {
          items: [
            { session_id: sessionId, result: 'ok', lifecycle: 'active', activity: 'idle', main_agent_id: 'm', pending_block_count: 0,
              summary: { rev: readBack.snapshot.rev, working: false, agent_rev: main.rev,
                last_completed: main.last_completed, last_outcome: 'completed', last_activity_at: startedAt, attention: [] } },
            { session_id: 'unknown-session', result: 'not_found' },
          ],
        });
        const current = status.items[0];
        assert(current.result === 'ok' && current.lifecycle === 'active');
        assert.deepEqual(state.snapshot?.status_summary, current.summary);
        assert.equal(calls.length, 1);
        assert.equal(calls[0].path, '/v1/responses');
        const modelRequest = JSON.parse(calls[0].body);
        assert.equal(modelRequest.model, 'wire-model');
        assert(JSON.stringify(modelRequest.input).includes('SDK first input'));
        assert.equal(validateLive({ agent_id: 'm', rev: 1, op: 'append', key: 'preview',
          field: 'text', offset: 0, text: 'x' }), false);
        return;
      }
      assert.fail('the SDK did not observe the committed reply');
    } finally {
      abort.abort();
      await states.return(undefined);
    }
  } finally {
    model.closeAllConnections();
    try { await new Promise<void>(resolveClose => model.close(() => resolveClose())); }
    finally {
      try { await engine?.stop(); }
      finally { await rm(root, { recursive: true, force: true }); }
    }
  }
});
