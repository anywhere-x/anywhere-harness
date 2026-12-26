// @scenario device-endpoint-cross-node-reconnect@11bc96ef9df95085
// @proves DE-01 DE-02 DE-03 DE-04 DE-05 DE-06 DO-05 DO-06 DO-09 DI-03 DI-04 DV-28 DV-29
// Both backends are provisioned by cluster_support/run.mjs --device-endpoint-public.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash, generateKeyPairSync, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, readdir, realpath, rm, writeFile } from 'node:fs/promises';
import { createServer as createHttpServer } from 'node:http';
import { createRequire } from 'node:module';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, isAbsolute, join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import test from 'node:test';

const PRODUCT = 'ws-public-fixture';
const CONTEXT = 'ws-public-operation';
const DEVICE = 'ws-public-device';
const PAYLOAD = Buffer.from([17, 0, 255, 82]);
const WAIT = 20_000;
const FIXTURE_SESSION_ID = /^s-[a-f0-9]{32}$/;
const KEY = () => generateKeyPairSync('rsa', {
  modulusLength: 2048,
  publicKeyEncoding: { type: 'spki', format: 'pem' },
  privateKeyEncoding: { type: 'pkcs8', format: 'pem' },
});
const hash = bytes => createHash('sha256').update(bytes).digest('hex');
const exec = promisify(execFile);

function nodeArtifact(variable, file, defaultPath) {
  return process.env[variable] ? pathToFileURL(resolve(process.env[variable], file)) : new URL(defaultPath, import.meta.url);
}

function executableArtifact(variable, optional = false) {
  const path = process.env[variable];
  if (optional && path === undefined) return undefined;
  assert.ok(path && isAbsolute(path), `set ${variable} to an absolute executable path`);
  return path;
}

function fixtureUrl(variable, protocol, path) {
  let url;
  try { url = new URL(process.env[variable]); }
  catch { assert.fail(`Invalid ${variable}. Use the isolated cluster runner.`); }
  const redis = protocol === 'redis:';
  const options = { 'postgres:': '?sslmode=disable', 'mysql:': '?ssl-mode=disabled', 'redis:': '' };
  assert.ok(url.protocol === protocol && url.hostname === '127.0.0.1' && Number(url.port) > 0 && url.pathname === path
    && url.search === options[protocol] && !url.hash && /^[0-9a-f]{48}$/.test(url.password)
    && (redis ? url.username === '' : /^cluster_[0-9a-f]{16}$/.test(url.username)), `Invalid isolated ${variable}`);
  return url;
}

async function bounded(promise, label, ms = WAIT) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`Timed out waiting for ${label}`)), ms);
    })]);
  } finally { clearTimeout(timer); }
}

async function poll(label, check, ms = WAIT) {
  const until = performance.now() + ms;
  do {
    if (await check()) return;
    await delay(50);
  } while (performance.now() < until);
  assert.fail(`Timed out waiting for ${label}`);
}

async function port() {
  const server = createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address();
  await new Promise((done, fail) => server.close(error => error ? fail(error) : done()));
  return port;
}

async function database(backend, root) {
  const pg = backend === 'postgres';
  const url = pg ? fixtureUrl('ANYWHERE_TEST_POSTGRES_URL', 'postgres:', '/postgres')
    : fixtureUrl('ANYWHERE_TEST_MYSQL_URL', 'mysql:', '/mysql');
  const namespace = `ws_public_${randomBytes(8).toString('hex')}`;
  const base = ['-h', '127.0.0.1', '-p', url.port, '-U', decodeURIComponent(url.username), '-d', 'postgres'];
  const password = decodeURIComponent(url.password);
  const env = { PATH: process.env.PATH, LC_ALL: 'C', ...(pg ? { PGPASSWORD: password, PGSSLMODE: 'disable',
    PGCONNECT_TIMEOUT: '3', PGPASSFILE: join(root, 'unused-pgpass') }
    : { MYSQL_PWD: password, MYSQL_TEST_LOGIN_FILE: join(root, 'unused-mylogin') }) };
  async function sql(statement, label) {
    try {
      const { stdout } = pg
        ? await exec(process.env.ANYWHERE_TEST_WS_PSQL || 'psql',
          ['-X', '-q', '-w', ...base, '-AtF', '\t', '-v', 'ON_ERROR_STOP=1', '-c', statement], { cwd: root, env, timeout: 5_000 })
        : await exec(process.env.ANYWHERE_TEST_WS_MYSQL || 'mysql',
          ['--no-defaults', '--protocol=TCP', '--connect-timeout=3', '-h', '127.0.0.1', '-P', url.port,
            '-u', decodeURIComponent(url.username), '--batch', '--raw', '--skip-column-names', '-e', statement],
          { cwd: root, env, timeout: 5_000 });
      return stdout.trim();
    } catch { assert.fail(`${backend} fixture SQL failed: ${label}`); }
  }
  await sql(`CREATE ${pg ? 'SCHEMA' : 'DATABASE'} ${namespace}`, 'create owned namespace');
  const dsn = new URL(url);
  if (!pg) dsn.pathname = `/${namespace}`;
  const publicKeySql = publicKey => {
    const hex = Buffer.from(publicKey).toString('hex');
    return pg ? `convert_from(decode('${hex}','hex'),'UTF8')` : `CONVERT(UNHEX('${hex}') USING utf8mb4)`;
  };
  return {
    config: { type: backend, config: { dsn: '${WS_FIXTURE_SQL_DSN}', min_pool_size: 1, max_pool_size: 4,
      ...(pg ? { schema: namespace } : {}) } },
    dsn: dsn.href,
    async seed(productId, publicKey) {
      assert.match(productId, /^[a-z0-9-]{1,64}$/);
      await sql(`INSERT INTO ${namespace}.products (id,name,public_key_pem,created_at)
        VALUES ('${productId}','Synthetic WS API product',${publicKeySql(publicKey)},'${new Date().toISOString()}')`,
      'seed signature verification key');
    },
    async rotate(publicKey) {
      const change = `UPDATE ${namespace}.products SET public_key_pem=${publicKeySql(publicKey)},
        rotated_at='${new Date().toISOString()}', product_key_version=product_key_version+1, product_revision=product_revision+1
        WHERE id='${PRODUCT}' AND status='enabled' AND product_auth_version=1 AND product_key_version=1 AND product_revision=1`;
      const changed = await sql(pg ? `${change} RETURNING id` : `${change}; SELECT ROW_COUNT()`, 'rotate the isolated product key');
      assert.equal(changed, pg ? PRODUCT : '1', 'ordinary rotation must update exactly one matching product');
    },
    async route() {
      const sealed = pg ? `rpc_credential::jsonb ? '$secret'` : `JSON_CONTAINS_PATH(rpc_credential, 'one', '$."$secret"')`;
      const rows = await sql(`SELECT b.endpoint, c.connection_id, c.runtime_instance_id, c.owner_node_id,
        c.rpc_url, c.product_auth_version, c.product_key_version, CASE WHEN ${sealed} THEN 1 ELSE 0 END
        FROM ${namespace}.device_endpoint_bindings b
        JOIN ${namespace}.device_endpoint_connections c ON b.endpoint=c.endpoint
        WHERE b.product_id='${PRODUCT}' AND b.device_id='${DEVICE}'`, 'observe authoritative route');
      if (!rows) return null;
      assert.ok(!rows.includes('\n'), 'exactly one route for a stable binding');
      const [endpoint, generation, runtime, owner, origin, authVersion, keyVersion, sealedFlag] = rows.split('\t');
      assert.equal(sealedFlag, '1', 'a route must carry a sealed credential');
      return { endpoint, generation, runtime, owner, origin, authVersion, keyVersion };
    },
    async bindingCount(productId = PRODUCT) {
      assert.match(productId, /^[a-z0-9-]{1,64}$/);
      return await sql(`SELECT count(*) FROM ${namespace}.device_endpoint_bindings
        WHERE product_id='${productId}'`, 'observe stable binding count');
    },
    async leaseHolder(sessionId) {
      assert.match(sessionId, FIXTURE_SESSION_ID);
      return await sql(`SELECT holder FROM ${namespace}.lease WHERE session_id='${sessionId}' AND agent_id='m'`,
        'observe the real session worker');
    },
    async processRuntime(sessionId, processId, callId) {
      assert.match(sessionId, FIXTURE_SESSION_ID);
      assert.match(processId, /^[a-zA-Z0-9_-]{1,128}$/);
      assert.match(callId, /^[a-z0-9-]{1,64}$/);
      return await sql(`SELECT runtime_instance_id FROM ${namespace}.background_process
        WHERE session_id='${sessionId}' AND agent_id='m' AND process_id='${processId}' AND call_id='${callId}'`,
      'observe the original process coordinates');
    },
    async processNoticeHandled(sessionId) {
      assert.match(sessionId, FIXTURE_SESSION_ID);
      return await sql(`SELECT count(*) FROM ${namespace}.view_agent a
        WHERE a.session_id='${sessionId}' AND a.agent_id='m' AND a.status='idle'
          AND NOT EXISTS (SELECT 1 FROM ${namespace}.inbox i
            WHERE i.session_id=a.session_id AND i.agent_id=a.agent_id AND i.kind='background_process')
          AND NOT EXISTS (SELECT 1 FROM ${namespace}.lease l
            WHERE l.session_id=a.session_id AND l.agent_id=a.agent_id)`, 'observe the ending Run and its consumed process notice') === '1';
    },
    // "Arrived mid-run" is proven by the message's own request_id alone: a durable inbox
    // row with no `input.received` carrying that same id. Admission writes the inbox_receipt
    // inside the same transaction, so "read" is read from the journal, never the receipt.
    async inboxState(sessionId, requestId) {
      assert.match(sessionId, FIXTURE_SESSION_ID);
      assert.match(requestId, /^[a-z0-9-]{1,64}$/);
      const read = pg
        ? `j.content::jsonb ->> 'request_id' = '${requestId}'`
        : `JSON_UNQUOTE(JSON_EXTRACT(j.content, '$.request_id')) = '${requestId}'`;
      const rows = await sql(`SELECT
        (SELECT count(*) FROM ${namespace}.inbox i
          WHERE i.session_id='${sessionId}' AND i.agent_id='m' AND i.request_id='${requestId}'),
        (SELECT count(*) FROM ${namespace}.journal j
          WHERE j.session_id='${sessionId}' AND j.agent_id='m'
            AND j.type='input.received' AND ${read})`, 'observe one synthetic message by its own request id');
      const [waiting, received] = rows.split('\t').map(Number);
      assert.ok(Number.isInteger(waiting) && Number.isInteger(received), 'one inbox row per request id');
      if (received > 0) return 'consumed';
      return waiting === 1 ? 'pending' : 'missing';
    },
    // The registered row and the tool.ended declaration it came from, joined on the call
    // they both write. The statement only compares the two durable records: it copies no
    // predicate from the Engine's projection code.
    async processDeclaration(sessionId, callId) {
      assert.match(sessionId, FIXTURE_SESSION_ID);
      assert.match(callId, /^[a-z0-9-]{1,64}$/);
      const declared = name => pg
        ? `j.content::jsonb #>> '{background_process,${name}}'`
        : `JSON_UNQUOTE(JSON_EXTRACT(j.content, '$.background_process.${name}'))`;
      const note = pg ? "convert_from(b.note,'UTF8')" : 'b.note';
      const rows = await sql(`SELECT b.process_id, b.device_id, b.stable_device_id, b.runtime_instance_id,
        b.workspace_id, ${declared('reason')}, ${declared('process_id')}, ${note}
        FROM ${namespace}.background_process b JOIN ${namespace}.journal j
          ON j.session_id=b.session_id AND j.agent_id=b.agent_id AND j.call_id=b.call_id
        WHERE b.session_id='${sessionId}' AND b.agent_id='m' AND b.call_id='${callId}'
          AND j.type='tool.ended'`, 'observe the registration and its own declaration');
      if (!rows) return null;
      assert.ok(!rows.includes('\n'), 'exactly one declaration for one yielded call');
      const [processId, deviceId, stableId, runtime, workspaceId, reason, names, intent] = rows.split('\t');
      assert.equal(names, processId, 'the declaration names the registered process');
      return { processId, deviceId, stableId, runtime, workspaceId, reason, intent };
    },
    async revoke() {
      await sql(`UPDATE ${namespace}.products SET status='disabled', product_revision=product_revision+1
        WHERE id='${PRODUCT}'`, 'disable the isolated synthetic product');
    },
  };
}

async function startEngine(label, executable, root, store, redis, key, master, children, actors) {
  const origin = `http://127.0.0.1:${await port()}`;
  const config = join(root, `${label}.json`);
  const logs = actors ? join(root, `${label}-logs`) : undefined;
  await writeFile(config, JSON.stringify({
    server: { deployment_mode: 'cluster', host: '127.0.0.1', port: Number(new URL(origin).port), local_devices: 'deny',
      log_dir: logs, device_rpc_url: origin, transport_key: '${WS_FIXTURE_TRANSPORT_KEY}',
      master_keys: { active: 'fixture', keys: [{ kid: 'fixture', key: '${WS_FIXTURE_MASTER}' }] } },
    auth: { allow_product_registration: false },
    components: { store: store.config, message_bus: { type: 'redis', config: {
      host: '127.0.0.1', port: Number(redis.port), db: Number(redis.pathname.slice(1)), password: '${WS_FIXTURE_REDIS_PASSWORD}',
    } } },
  }));
  const child = spawn(executable, ['--config', config, '--parent-control'], {
    cwd: root, stdio: ['pipe', 'pipe', 'pipe'], env: { PATH: process.env.PATH, TOKIO_WORKER_THREADS: '2',
      WS_FIXTURE_TRANSPORT_KEY: key, WS_FIXTURE_MASTER: master,
      WS_FIXTURE_SQL_DSN: store.dsn, WS_FIXTURE_REDIS_PASSWORD: decodeURIComponent(redis.password) },
  });
  let spawnFailure;
  let started = false;
  child.on('error', error => { spawnFailure = error.code; });
  child.stdin.on('error', () => {});
  let diagnostic = '';
  child.stderr.setEncoding('utf8').on('data', chunk => { diagnostic = (diagnostic + chunk).slice(-8192); });
  const closed = new Promise(done => child.once('close', (code, signal) => done([code, signal])));
  const lines = createInterface({ input: child.stdout });
  children.push(async () => {
    child.stdin.end('shutdown\n');
    let exit;
    try { exit = await bounded(closed, `Engine ${label} shutdown`); }
    catch (error) { child.kill('SIGKILL'); await closed; throw error; }
    finally { lines.close(); }
    if (started) assert.deepEqual(exit, [0, null], `Engine ${label} must drain cleanly`);
  });
  const startup = once(lines, 'line').then(([line]) => {
    assert.ok(line === `Engine started: ${origin}`, `unexpected Engine ${label} startup announcement`);
  });
  await bounded(Promise.race([startup, closed.then(([code, signal]) => {
    const category = ['PostgreSQL', 'MySQL', 'Redis', 'transport_key', 'master_keys', 'device_rpc_url', 'deployment guard']
      .find(name => diagnostic.includes(name)) || 'startup';
    assert.fail(`Engine ${label} exited during ${category} (${spawnFailure ?? signal ?? code})`);
  })]), `Engine ${label} listener`);
  started = true;
  if (actors) {
    const files = await readdir(logs);
    assert.equal(files.length, 1, 'one log identity per Engine node');
    const match = /^engine-(n-[a-f0-9]{32})\.log$/.exec(files[0]);
    assert.ok(match, 'isolated Engine announces a node identity in its log filename');
    actors[label] = { nodeId: match[1], pid: child.pid, signal: name => {
      assert.ok(child.exitCode === null && child.signalCode === null && child.kill(name), `signal owned Engine ${label}`);
    } };
  }
  return origin;
}

function traceDeviceSockets(a, credential, deliveries, lostReceipt, credentialChecks) {
  const NativeWebSocket = globalThis.WebSocket;
  globalThis.WebSocket = class extends NativeWebSocket {
    lostId;
    pending = new Map();

    addEventListener(type, listener, options) {
      if (type !== 'message') return super.addEventListener(type, listener, options);
      return super.addEventListener(type, event => {
        const frame = JSON.parse(event.data);
        if (frame.type === 'request' && frame.path === '/v1/device/identity') {
          deliveries.push({ origin: new URL(this.url).origin.replace(/^ws:/, 'http:'), operation: 'identity', authorized: true });
        }
        if (frame.type === 'request' && frame.path === '/v1/device') {
          const { operation, params, authorization, request_id: requestId } = frame.body;
          const context = authorization.auth_context;
          const origin = new URL(this.url).origin.replace(/^ws:/, 'http:');
          const sessionId = context.kind === 'agent_session' ? context.session_id : undefined;
          const credentialMatches = authorization.device_auth.credential === credential;
          const authorizedContext = (context.kind === 'direct_device' && context.authorization_context_id === CONTEXT)
            || (sessionProcess && sessionId && FIXTURE_SESSION_ID.test(sessionId) && context.agent_id === 'm');
          const delivery = { origin, operation, path: params.path, keyVersion: context.product_key_version,
            sessionId, credentialMatches,
            authorized: authorization.stage === 'device_dispatch' && authorization.transport === 'ws'
              && authorizedContext && context.product_id === PRODUCT && context.product_auth_version === '1'
              && (credentialMatches || operation === 'capabilities') };
          deliveries.push(delivery);
          if (origin === a && operation === 'file.write' && params.path === 'lost.bin') this.lostId = frame.id;
          const sessionExec = sessionId && operation === 'exec';
          if (sessionExec) {
            Object.assign(delivery, { requestId, budget: params.timeout_ms,
              backgroundOnBudget: params.background_on_budget, receivedAt: performance.now() });
          }
          // The yield control names the original exec it asks to hand over. It is its own
          // frame with its own id, so it is recorded as a separate delivery and never
          // rewrites the original exec's receipt.
          const sessionYield = sessionId && operation === 'exec.yield';
          if (sessionYield) {
            Object.assign(delivery, { originalRequestId: params.original_request_id,
              graceMs: params.yield_grace_ms, sentAt: performance.now() });
          }
          if (params.path?.startsWith('rotation-') || operation === 'exec' || sessionYield
            || (sessionId && operation === 'exec.log')) {
            this.pending.set(frame.id, { originalFingerprint: requestFingerprint(frame.body), delivery });
          }
          const fields = credentialChecks.get(params.path);
          if (fields) {
            // Exercise optional Device credential coordinates on a dedicated request. Public file
            // calls use a bearer alone. These fields leave the original request fingerprint intact.
            Object.assign(authorization.device_auth, fields);
            return listener.call(this, new MessageEvent('message', { data: JSON.stringify(frame) }));
          }
        }
        return listener.call(this, event);
      }, options);
    }

    send(data) {
      if (this.lostId !== undefined || this.pending.size) {
        const frame = JSON.parse(data);
        if (frame.type === 'response') {
          const pending = this.pending.get(frame.id);
          if (pending) {
            const { delivery, originalFingerprint } = pending;
            const body = frame.body;
            delivery.receipt = { fingerprintMatches: body?.request_fingerprint === originalFingerprint,
              state: body?.state, certainty: body?.result_certainty, code: body?.error?.code };
            if (delivery.operation === 'exec' && body?.result) {
              const { backgrounded, reason, exit_code, process_id, timed_out } = body.result;
              const elapsedMs = performance.now() - delivery.receivedAt;
              Object.assign(delivery.receipt, { backgrounded, reason, exit_code, process_id, timed_out, elapsedMs });
            }
            if (delivery.operation === 'exec.yield') {
              Object.assign(delivery.receipt, { yieldStatus: body?.result?.status,
                requestedReason: body?.result?.requested_reason, answeredAt: performance.now() });
            }
            this.pending.delete(frame.id);
          }
          // Discard one already paired receipt after the executor completed publication.
          if (frame.id === this.lostId) {
            lostReceipt.resolve(frame.body?.state);
            return;
          }
        }
      }
      super.send(data);
    }
  };
  return () => { globalThis.WebSocket = NativeWebSocket; };
}

function post(origin, path, jwt, options) {
  // Rejected requests can close the HTTP/1 connection before consuming the upload.
  const headers = { authorization: `Bearer ${jwt}`, connection: 'close' };
  const body = options instanceof FormData ? options : JSON.stringify(options);
  if (typeof body === 'string') headers['content-type'] = 'application/json';
  return fetch(origin + path, { method: 'POST', redirect: 'error', headers, body, signal: AbortSignal.timeout(WAIT) });
}

async function json(reply, label) {
  try { return await reply.json(); }
  catch { assert.fail(`Invalid public JSON for ${label} (HTTP ${reply.status})`); }
}

async function success(reply, label) {
  if (reply.status !== 200) {
    const body = await json(reply, label);
    const code = /^[A-Z_]{1,50}$/.test(body.error) ? body.error : 'unclassified';
    assert.fail(`${label}: HTTP ${reply.status}, ${code}`);
  }
  return await json(reply, label);
}

function errorEvidence(reply, body) {
  return [reply.status, body.error, body.dispatch_stage, body.result_certainty];
}

// Each gated marker is followed by deterministic output beyond the credential's
// trailing redaction window so the observer can see the marker before exit.
const foregroundPadding = '0'.repeat(256);
const firstForegroundOutput = 'ws-first\n' + foregroundPadding;
const pausedForegroundOutput = firstForegroundOutput + 'ws-second\nws-pause\n' + foregroundPadding;
const firstBackgroundOutput = 'before' + foregroundPadding;
const pausedBackgroundOutput = firstBackgroundOutput + 'middle' + foregroundPadding;
const finalBackgroundOutput = pausedBackgroundOutput + 'after';

async function startProcessModel(children, observedCapabilities) {
  const foregroundId = 'ws-foreground-fixture';
  const callId = 'ws-background-fixture';
  const offered = Promise.withResolvers();
  const foreground = Promise.withResolvers();
  const release = Promise.withResolvers();
  let calls = 0;
  const server = createHttpServer(async (request, response) => {
    try {
      assert.equal(request.method, 'POST');
      assert.equal(request.url, '/v1/responses');
      const chunks = [];
      let bytes = 0;
      for await (const chunk of request) {
        bytes += chunk.length;
        assert.ok(bytes <= 256 * 1024);
        chunks.push(chunk);
      }
      const input = JSON.parse(Buffer.concat(chunks));
      const event = (type, body) => `event: ${type}\ndata: ${JSON.stringify({ type, ...body })}\n\n`;
      const bashCall = (id, command, timeout_ms) => event('response.output_item.done', { output_index: 0,
        item: { type: 'function_call', call_id: id, name: 'Bash', arguments: JSON.stringify({ command, timeout_ms }) } });
      let result;
      if (++calls === 1) {
        assert.equal(input.tools?.filter(tool => tool.name === 'Bash').length, 1);
        assert.deepEqual(observedCapabilities(), [], 'declaring Bash performs no device probe');
        const waitFor = name => `i=0; while [ ! -f ${name} ] && [ "$i" -lt 900 ]; do /bin/sleep .05; i=$((i+1)); done; test -f ${name} || exit 19;`;
        const command = `printf 'ws-first\\n'; printf '%0256d' 0; ${waitFor('foreground.next')} { printf 'ws-second\\nws-pause\\n'; printf '%0256d' 0; } >&2; ` +
          `${waitFor('foreground.exit')} printf 'ws-final'`;
        result = bashCall(foregroundId, command, 60_000);
        offered.resolve(true);
        await release.promise;
      } else if (calls === 2) {
        assert.equal(input.tools?.filter(tool => tool.name === 'Bash').length, 1);
        assert.deepEqual(observedCapabilities(), [true, true], 'foreground dispatch and clock refresh use authenticated capabilities');
        const output = input.input.find(item => item.type === 'function_call_output' && item.call_id === foregroundId)?.output;
        assert.match(output ?? '', /^<tool-result ended_at="[^"]+" duration_ms="[^"]+">/);
        const body = output.slice(output.indexOf('>') + 1, output.indexOf('</tool-result>'));
        assert.equal(body, pausedForegroundOutput + 'ws-final');
        const waitFor = name => `i=0; while [ ! -f ${name} ] && [ "$i" -lt 600 ]; do /bin/sleep .05; i=$((i+1)); done; test -f ${name} || exit 19;`;
        const command = `printf '%s\\n' "$$" >observe.started; printf before; printf '%0256d' 0; ${waitFor('observe.next')} ` +
          `printf middle; printf '%0256d' 0; ${waitFor('observe.exit')} printf '%s\\n' "$$" >observe.finished; printf after; exit 7`;
        result = bashCall(callId, command, sessionBackgroundBudget);
        foreground.resolve(true);
      } else {
        result = event('response.output_text.delta', { delta: 'Process fixture accepted' });
      }
      response.writeHead(200, { 'content-type': 'text/event-stream' });
      response.end(result + event('response.completed', { response: { status: 'completed' } }));
    } catch (error) {
      offered.resolve(error);
      foreground.resolve(error);
      await release.promise;
      response.writeHead(400).end();
    }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  children.push(() => new Promise((done, fail) => {
    release.resolve();
    server.close(error => error ? fail(error) : done());
    server.closeAllConnections();
  }));
  return { baseUrl: `http://127.0.0.1:${server.address().port}/v1`, callId, foregroundId,
    offered: offered.promise, foreground: foreground.promise, release: release.resolve };
}

async function* processLogEvents(reply) {
  if (reply.status !== 200) await success(reply, 'public process log');
  assert.match(reply.headers.get('content-type') ?? '', /^text\/event-stream/);
  const decoder = new TextDecoder();
  let pending = '';
  for await (const chunk of reply.body) {
    pending += decoder.decode(chunk, { stream: true });
    assert.ok(pending.length <= 256 * 1024, 'bounded public process log frame');
    for (let end; (end = pending.indexOf('\n\n')) >= 0;) {
      const event = pending.slice(0, end);
      pending = pending.slice(end + 2);
      if (event.startsWith(':')) continue;
      const [kind, data] = event.split('\n');
      assert.match(kind ?? '', /^event: (log|error|end)$/);
      assert.ok(data?.startsWith('data: '));
      yield [kind.slice(7), JSON.parse(data.slice(6))];
    }
  }
  assert.equal(pending, '');
}

function processRunConfig(workspace, baseUrl, description) {
  return {
    agent: { name: 'm', model_policy: { model_id: 'fixture-model' }, tools: ['Bash'] },
    models: [{ id: 'fixture-model', name: 'fixture-model', provider: 'openai-responses', base_url: baseUrl, max_retries: 0 }],
    devices: { list: [workspace.device] },
    workspaces: { active: workspace.id, list: [{ id: workspace.id, path: workspace.path, device: workspace.device.id }] },
    permission: { presence: 'unattended', attitude: 'proceed', description,
      paths: { write: { allow: ['{workspace}'] }, read: { deny: [] } } },
  };
}

async function exerciseSessionProcess({ a, b, c, token, workspace, bridge, connect, store, children, deliveries, actors, t }) {
  const api = (origin, path, body) => post(origin, `/v1/sessions/${path}`, token(), body);
  const session = await success(await post(b, '/sessions/create', token(), { request_id: 'ws-process-session' }), 'B creates the session');
  const { session_id } = session;
  const frozen = [];
  const startIndex = deliveries.length;
  const model = await startProcessModel(children, () => deliveries.slice(startIndex)
    .filter(item => item.sessionId === session_id && item.operation === 'capabilities')
    .map(item => item.authorized && item.credentialMatches));
  try {
    // Hold the other two owned processes only until B has the real SQL lease. The model
    // releases its tool call after all listeners resume. No route or session fact is seeded.
    for (const peer of [actors.A, actors.C]) {
      peer.signal('SIGSTOP');
      frozen.push(peer);
      await poll('owned peer paused for lease claim', async () => {
        const { stdout } = await exec('/bin/ps', ['-o', 'state=', '-p', String(peer.pid)], { timeout: 1_000 });
        return stdout.trim().startsWith('T');
      });
    }
    const input = await success(await post(b, '/sessions/inputs/submit', token(), {
      session_id, request_id: 'ws-process-message',
      input: { kind: 'message', text: 'Run the synthetic background process.' },
      config: processRunConfig(workspace, model.baseUrl, 'Synthetic Rust WS command'),
    }), 'B accepts the turn');
    assert.deepEqual(input, { status: 'accepted', request_id: 'ws-process-message' });
    await poll('node B claims the session lease', async () => await store.leaseHolder(session_id) === actors.B.nodeId, 5_000);
  } finally {
    for (const peer of frozen) peer.signal('SIGCONT');
  }
  try {
    assert.equal(await bounded(model.offered, 'model requests the declared Bash tool'), true,
      'Engine must offer Bash for the WS workspace');
    assert.equal(await store.leaseHolder(session_id), actors.B.nodeId, 'node B reached the real model');
  } finally { model.release(); }
  const streamController = new AbortController();
  try {
    const target = { session_id, agent_id: 'm' };
    const opening = await success(await post(b, '/sessions/timeline/read', token(), target), 'B opens session observation');
    const reply = await fetch(`${b}/sessions/updates/subscribe`, {
      method: 'POST',
      headers: { authorization: `Bearer ${token()}`, 'content-type': 'application/json' },
      body: JSON.stringify({ ...target, observation_cursor: opening.observation_cursor }),
      signal: AbortSignal.any([streamController.signal, AbortSignal.timeout(50_000)]),
    });
    assert.equal(reply.status, 200);
    const decoder = new TextDecoder();
    const reader = reply.body.getReader();
    const key = `live:tool_output:${model.foregroundId}`;
    let pending = '';
    let output = '';
    let stage = 0;
    for (;;) {
      const chunk = await reader.read();
      assert.equal(chunk.done, false, 'foreground Bash remained observable');
      pending += decoder.decode(chunk.value, { stream: true });
      for (let end; (end = pending.indexOf('\n\n')) >= 0;) {
        const frame = pending.slice(0, end);
        pending = pending.slice(end + 2);
        const kind = frame.split('\n').find(line => line.startsWith('event: '))?.slice(7);
        const payload = frame.split('\n').find(line => line.startsWith('data: '))?.slice(6);
        if (!payload) continue;
        const data = JSON.parse(payload);
        const item = kind === 'live_snapshot' ? data.items.find(item => item.item_id === key)
          : kind === 'live' && data.op?.put?.item.item_id === key ? data.op.put.item : undefined;
        if (kind === 'live' && data.op?.append?.key === key) {
          assert.equal(data.agent_id, 'm');
          assert.equal(data.op.append.field, 'text');
          assert.equal(data.op.append.offset, output.length);
          output += data.op.append.text;
        }
        if (item) {
          assert.equal(item.kind, 'tool_output');
          assert.equal(item.agent_id, 'm');
          assert.ok(item.text.startsWith(output));
          output = item.text;
        }
        if (stage === 0 && output.includes('ws-first\n')) {
          assert.ok(firstForegroundOutput.startsWith(output), "the live preview preserves the first output chunk");
          await poll('foreground observation refreshes its own Device clock', () => deliveries.slice(startIndex)
            .filter(item => item.sessionId === session_id && item.operation === 'capabilities').length === 2, 40_000);
          await writeFile(join(workspace.path, 'foreground.next'), 'yes');
          stage = 1;
        }
        if (stage === 1 && output.includes('ws-pause\n')) {
          assert.ok(pausedForegroundOutput.startsWith(output), "the live preview preserves both output streams in order");
          const sessionDeliveries = deliveries.slice(startIndex).filter(item => item.sessionId === session_id);
          const execs = sessionDeliveries.filter(item => item.operation === 'exec');
          assert.equal(execs.length, 1);
          assert.equal(execs[0].receipt, undefined);
          assert.ok(sessionDeliveries.filter(item => item.operation === 'exec.log').length >= 2);
          stage = 2;
          break;
        }
      }
      if (stage === 2) break;
    }
  } finally {
    streamController.abort();
  }
  const observations = () => deliveries.slice(startIndex)
    .filter(item => item.sessionId === session_id && item.operation === 'exec.log');
  // The process is still at the second gate. Allow a pending 750 ms read to
  // drain, then measure a full observation window with no further requests.
  await poll('last observer leaves no active Device read', () => observations().every(item => item.receipt), 5_000);
  const detachedReadCount = observations().length;
  await delay(1_500);
  assert.equal(observations().length, detachedReadCount, 'a paused command with no observers sends no new Device reads');
  await writeFile(join(workspace.path, 'foreground.exit'), 'yes');
  assert.equal(await bounded(model.foreground, 'model receives the foreground Bash output with the same tool declaration'), true);
  const record = async origin => {
    const listing = await success(await api(origin, 'processes/directory', { session_id }), 'session processes');
    const records = [...listing.registered.entries, ...listing.history.entries];
    assert.ok(!records.some(item => item.call_id === model.foregroundId), 'foreground Bash creates no process record');
    return records.find(item => item.call_id === model.callId && item.agent_id === 'm');
  };
  let original;
  await poll('real Bash background registration', async () => (original = await record(b))?.registered === true);
  assert.equal(original.state, 'running');
  assert.match(original.process_id, /^[a-zA-Z0-9_-]+$/);
  const log = async (origin, offset) => processLogEvents(await api(origin, 'processes/log', {
    session_id, agent_id: 'm', process_id: original.process_id, call_id: model.callId, offset,
  }));
  const expectLog = async (origin, offset, expected, markerEnd, terminal = false) => {
    const events = await log(origin, offset);
    try {
      // Every fixture character is ASCII. Check the literal bytes and use the
      // last acknowledged cursor to resume, including any remaining padding.
      while (offset < markerEnd) {
        const event = await events.next();
        assert.equal(event.done, false);
        const [kind, chunk] = event.value;
        assert.equal(kind, 'log');
        assert.equal(chunk.base_offset, offset);
        assert.ok(chunk.next_offset > offset && chunk.next_offset <= expected.length);
        assert.equal(chunk.data, expected.slice(offset, chunk.next_offset));
        offset = chunk.next_offset;
      }
      if (terminal) {
        assert.deepEqual((await events.next()).value, ['end', { reason: 'exited' }]);
        assert.equal((await events.next()).done, true);
      }
      return offset;
    } finally { await events.return(); }
  };
  const originalPid = await readFile(join(workspace.path, 'observe.started'), 'utf8');
  assert.match(originalPid, /^[1-9][0-9]*\n$/);
  const beforeOffset = await expectLog(b, 0, firstBackgroundOutput, 'before'.length);
  const originalRoute = await store.route();
  assert.equal(originalRoute.origin, a);
  assert.equal(await store.processRuntime(session_id, original.process_id, model.callId), originalRoute.runtime);
  await bridge.disconnect();
  await poll('original WS route released', async () => await store.route() === null);
  const resumed = await bounded(bridge.start(), 'same Runtime WS reconnect for the old process');
  assert.notEqual(resumed.connectionId, originalRoute.generation);
  assert.deepEqual(await store.route(), { ...originalRoute, generation: resumed.connectionId });
  const since = deliveries.length;
  await writeFile(join(workspace.path, 'observe.next'), 'yes');
  const middleOffset = await expectLog(c, beforeOffset, pausedBackgroundOutput, firstBackgroundOutput.length + 'middle'.length);
  assert.ok(deliveries.slice(since).some(d => d.origin === a && d.operation === 'process.log'));

  const replacement = await connect(c, originalRoute.endpoint, token);
  assert.notEqual(replacement.connected.runtimeInstanceId, originalRoute.runtime);
  await bridge.disconnect();
  const unknown = await record(b);
  assert.deepEqual([unknown.process_id, unknown.registered, unknown.state], [original.process_id, true, 'unknown']);
  assert.equal(await store.processRuntime(session_id, original.process_id, model.callId), originalRoute.runtime);
  const archive = { session_id, request_id: 'archive-after-process-observation' };
  const archiveRefusal = await post(c, '/sessions/archive', token(), archive);
  const blocked = await json(archiveRefusal, 'archive with the original process still registered');
  assert.deepEqual([archiveRefusal.status, blocked.error.code], [400, 'ARCHIVE_BLOCKED']);
  assert.equal((await record(c)).registered, true);
  const staleLog = await log(b, middleOffset);
  try {
    const { value } = await staleLog.next();
    assert.deepEqual([value?.[0], value?.[1]?.code], ['error', 'PROCESS_LOG_UNAVAILABLE']);
    assert.equal((await staleLog.next()).done, true);
  } finally { await staleLog.return(); }
  await assert.rejects(readFile(join(workspace.path, 'observe.finished')), { code: 'ENOENT' });

  await replacement.bridge.disconnect();
  await poll('unrelated replacement route released', async () => await store.route() === null);
  const recovered = await bounded(bridge.start(), 'original Runtime returns to serve the old log');
  assert.deepEqual(await store.route(), { ...originalRoute, generation: recovered.connectionId });
  await writeFile(join(workspace.path, 'observe.exit'), 'yes');
  await expectLog(c, middleOffset, finalBackgroundOutput, finalBackgroundOutput.length, true);
  assert.ok(await readFile(join(workspace.path, 'observe.finished'), 'utf8') === originalPid,
    'the original process produced both the resumed output and the final receipt');
  const executions = deliveries.slice(startIndex).filter(item => item.operation === 'exec');
  assert.deepEqual(executions.map(({ origin, sessionId, budget, backgroundOnBudget }) => [origin, sessionId, budget, backgroundOnBudget]),
    [[a, session_id, 60_000, true], [a, session_id, sessionBackgroundBudget, true]]);
  assert.equal(new Set(executions.map(item => item.requestId)).size, 2, 'each model command was dispatched once');
  for (const { receipt } of executions) {
    assert.equal(receipt?.fingerprintMatches, true);
    assert.equal(receipt.state, 'completed');
    assert.equal(receipt.timed_out, false);
  }
  const [foreground, background] = executions.map(item => item.receipt);
  assert.deepEqual([foreground.backgrounded, foreground.exit_code, foreground.process_id], [false, 0, undefined]);
  assert.deepEqual([background.backgrounded, background.exit_code, background.process_id, background.reason],
    [true, null, original.process_id, 'budget']);
  if (sessionBackgroundBudget === 5_000) {
    assert.ok(background.elapsedMs > 3_000, 'a started exec retains its original reply past the send cutoff');
  }
  await poll('committed process settlement after verified exit', async () => {
    const settled = await record(c);
    return settled?.process_id === original.process_id && settled.registered === false && settled.state === 'failed';
  });
  // Settlement can wake another Run. Wait for the archive prerequisites independently.
  await poll('agent consumes the process notice and releases its lease', () => store.processNoticeHandled(session_id));
  const archived = await success(await post(c, '/sessions/archive', token(), archive), 'archive after the original process settles');
  assert.equal(archived.status, 'archived');
  // The budget arm is fully done and archived here. The inbox-yield scenario runs after
  // it, in its own session, so the budget assertions above stay exactly as they were.
  const inbox = await exerciseInboxYield({ a, b, c, token, workspace, store, children, deliveries });
  t.diagnostic(`inbox yield: reason=${inbox.reason} pid=${inbox.pid} process=${inbox.processId} ` +
    `status=${inbox.yieldStatus} handoff=${inbox.handoffMs}ms`);
}

const PRODUCT_SMOKE_WAIT = 180_000;

// DV-18 over the real reverse WS Device: a message admitted while the command is already
// running must make the Engine ask the Device to hand that *same* child to the background
// with `reason: "inbox"`, and only the original exec receipt may say so.
const INBOX_SESSION = 'ws-inbox-session';
const INBOX_TURN = 'ws-inbox-turn';
const INBOX_CALL = 'ws-inbox-call';
const INBOX_MESSAGE = 'ws-inbox-followup';
// Half of the 30 000 ms Bash default the fixture never overrides. The probe is 500 ms and
// the Device grace is 5 000 ms, so a correct handoff lands far inside this bound while a
// budget expiry (25 s command self-limit) stays clearly outside it.
const INBOX_HANDOFF_BOUND = 15_000;

/// A Bash turn in its own session, answering only the inbox-yield question.
///
/// The command writes its own PID, prints one line, then waits behind a file fence. The
/// fixture releases that fence only *after* the handoff is proven, so the same kernel child
/// must produce the tail: the handoff, never the fixture, ends the foreground wait.
async function startInboxYieldModel(children) {
  const offered = Promise.withResolvers();
  const receipt = Promise.withResolvers();
  let calls = 0;
  const server = createHttpServer(async (request, response) => {
    try {
      assert.equal(request.method, 'POST');
      assert.equal(request.url, '/v1/responses');
      const chunks = [];
      let bytes = 0;
      for await (const chunk of request) {
        bytes += chunk.length;
        assert.ok(bytes <= 256 * 1024);
        chunks.push(chunk);
      }
      const input = JSON.parse(Buffer.concat(chunks));
      const event = (type, body) => `event: ${type}\ndata: ${JSON.stringify({ type, ...body })}\n\n`;
      let result;
      if (++calls === 1) {
        assert.equal(input.tools?.filter(tool => tool.name === 'Bash').length, 1);
        const waitFor = name => `i=0; while [ ! -f ${name} ] && [ "$i" -lt 1100 ]; do /bin/sleep .05; i=$((i+1)); done; test -f ${name} || exit 19;`;
        const command = `printf '%s\\n' "$$" >inbox.started; printf 'inbox-running\\n'; ` +
          `${waitFor('inbox.release')} printf '%s\\n' "$$" >inbox.finished; printf 'inbox-tail\\n'`;
        result = event('response.output_item.done', { output_index: 0, item: { type: 'function_call',
          call_id: INBOX_CALL, name: 'Bash',
          arguments: JSON.stringify({ command, timeout_ms: 30_000, intent: 'Wait for the fixture gate' }) } });
        offered.resolve(true);
      } else {
        const output = input.input.find(item => item.type === 'function_call_output' && item.call_id === INBOX_CALL)?.output;
        receipt.resolve(output ?? '');
        result = event('response.output_text.delta', { delta: 'Inbox yield accepted' });
      }
      response.writeHead(200, { 'content-type': 'text/event-stream' });
      response.end(result + event('response.completed', { response: { status: 'completed' } }));
    } catch (error) {
      offered.resolve(error);
      receipt.resolve(error);
      response.writeHead(400).end();
    }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  children.push(() => new Promise((done, fail) => {
    server.close(error => error ? fail(error) : done());
    server.closeAllConnections();
  }));
  return { baseUrl: `http://127.0.0.1:${server.address().port}/v1`,
    offered: offered.promise, receipt: receipt.promise };
}

async function exerciseInboxYield({ a, b, c, token, workspace, store, children, deliveries }) {
  const api = (origin, path, body) => post(origin, `/v1/sessions/${path}`, token(), body);
  const session = await success(await post(b, '/sessions/create', token(), { request_id: INBOX_SESSION }),
    'B creates the inbox-yield session');
  const sessionId = session.session_id;
  const inboxModel = await startInboxYieldModel(children);
  // One configuration literal serves the opening turn and the mid-run message, so the
  // second admission folds a delta that changes no permission and no Device binding.
  const config = processRunConfig(workspace, inboxModel.baseUrl, 'Synthetic Rust WS inbox yield');
  const input = await success(await post(b, '/sessions/inputs/submit', token(), {
    session_id: sessionId, request_id: INBOX_TURN,
    input: { kind: 'message', text: 'Run the synthetic command that waits for an inbox message.' }, config,
  }), 'B accepts the inbox-yield turn');
  assert.deepEqual(input, { status: 'accepted', request_id: INBOX_TURN });
  assert.equal(await bounded(inboxModel.offered, 'model requests the declared Bash tool'), true);

  // "Really running" is two durable facts, not elapsed time: the command wrote its own PID,
  // and the Engine committed the exec frame that carries it.
  const startedAt = performance.now();
  const execs = () => deliveries.filter(d => d.sessionId === sessionId && d.operation === 'exec');
  let startedPid;
  await poll('the inbox command wrote its own PID', async () => {
    try { startedPid = (await readFile(join(workspace.path, 'inbox.started'), 'utf8')).trim(); }
    catch (error) { if (error.code === 'ENOENT') return false; throw error; }
    return /^[1-9][0-9]*$/.test(startedPid);
  }, 25_000);
  await poll('the inbox exec is on the Device', () => execs().length === 1, 25_000);
  assert.deepEqual(execs().map(d => [d.origin, d.budget, d.backgroundOnBudget]), [[a, 30_000, true]],
    'the yield arm keeps the untouched 30 000 ms default budget');
  assert.equal(execs()[0].receipt, undefined, 'the original exec has not answered yet');

  // The message is admitted while the tool still holds the foreground. Its own request id
  // is the only key: a durable inbox row with no input.received means "waiting, unread".
  assert.equal(await store.inboxState(sessionId, INBOX_MESSAGE), 'missing',
    'the synthetic message is not queued before it is sent');
  const followup = await success(await post(b, '/sessions/inputs/submit', token(), {
    session_id: sessionId, request_id: INBOX_MESSAGE,
    input: { kind: 'message', text: 'A synthetic user message arrives while the command runs.' }, config,
  }), 'B admits the synthetic message mid-run');
  assert.deepEqual(followup, { status: 'accepted', request_id: INBOX_MESSAGE });
  await poll('the message waits unread while the command holds the foreground',
    async () => await store.inboxState(sessionId, INBOX_MESSAGE) === 'pending', 25_000);
  assert.equal(execs()[0].receipt, undefined, 'the command was still running when the message was admitted');

  // Only the original exec receipt decides whether a process moved to the background.
  await poll('the original exec answers the inbox handoff', () => execs()[0].receipt !== undefined, 30_000);
  const handoff = performance.now() - startedAt;
  const receipt = execs()[0].receipt;
  assert.ok(handoff < INBOX_HANDOFF_BOUND,
    `an inbox yield must land well inside the 30 s budget, took ${Math.round(handoff)} ms`);
  assert.equal(receipt.fingerprintMatches, true);
  assert.deepEqual([receipt.state, receipt.backgrounded, receipt.reason, receipt.exit_code, receipt.timed_out],
    ['completed', true, 'inbox', null, false]);
  assert.match(receipt.process_id, /^lp-[a-f0-9]{32}$/);

  // Exactly one control, naming the very exec it asks to hand over, with the fixed grace.
  const yields = deliveries.filter(d => d.sessionId === sessionId && d.operation === 'exec.yield');
  assert.equal(yields.length, 1, 'one yield control per exec');
  assert.equal(yields[0].authorized, true, 'the yield frame carries original operation authority');
  assert.equal(yields[0].originalRequestId, execs()[0].requestId);
  const [control] = yields;
  assert.equal(control.graceMs, 5_000);
  assert.equal(control.receipt?.state, 'completed');
  assert.equal(control.receipt?.requestedReason, 'inbox');
  assert.equal(control.receipt?.yieldStatus, 'yield_requested');
  assert.ok(control.sentAt >= execs()[0].receivedAt, 'the control follows the exec it names');
  assert.ok(control.receipt.answeredAt < execs()[0].receivedAt + receipt.elapsedMs,
    'the Device acknowledges the control before the original exec reports the handoff');

  // The registration is the same one a budget handoff writes, and it agrees with the
  // declaration row it came from. No fact is copied from the Engine's projection code.
  let declared;
  await poll('the yielded process is registered',
    async () => (declared = await store.processDeclaration(sessionId, INBOX_CALL)) !== null, 25_000);
  assert.equal(declared.reason, 'inbox');
  assert.equal(declared.processId, receipt.process_id, 'the declaration names the registered process');
  assert.equal(declared.intent, 'Wait for the fixture gate', 'the note is the model intent');
  assert.equal(declared.deviceId, workspace.device.id);
  assert.equal(declared.workspaceId, workspace.id);
  // The registration names the Runtime that is actually serving this endpoint right now.
  assert.equal(declared.runtime, (await store.route()).runtime, 'the registration names the live Runtime');
  assert.equal(await store.processRuntime(sessionId, receipt.process_id, INBOX_CALL), declared.runtime);

  // The model saw why, and only why, before the command was released.
  const output = await bounded(inboxModel.receipt, 'model receives the inbox-yield receipt');
  assert.match(output, /^<tool-result ended_at="[^"]+" duration_ms="[^"]+">inbox-running\n/);
  assert.match(output, /A new inbox message arrived\. The command yielded to the background\./);
  assert.match(output, new RegExp(`Process ID ${receipt.process_id}`));
  assert.doesNotMatch(output, /Foreground budget expired/, 'an inbox yield is not a budget handoff');
  assert.doesNotMatch(output, /inbox-tail/, 'the handoff happened before the command could print its tail');

  // Same kernel process: release the gate and let the child that was handed over run to its
  // own end. C, which owns no part of this exec, reads the log of the same process.
  await writeFile(join(workspace.path, 'inbox.release'), 'yes');
  await poll('the handed-over child reaches its own end', async () => {
    try { return (await readFile(join(workspace.path, 'inbox.finished'), 'utf8')).trim() === startedPid; }
    catch (error) { if (error.code === 'ENOENT') return false; throw error; }
  }, 25_000);
  const log = processLogEvents(await api(c, 'processes/log', {
    session_id: sessionId, agent_id: 'm', process_id: receipt.process_id, call_id: INBOX_CALL, offset: 0,
  }));
  try {
    const { value } = await log.next();
    assert.equal(value?.[0], 'log');
    assert.match(value?.[1]?.data ?? '', /inbox-running\ninbox-tail\n/, 'the background log keeps the same stdout');
  } finally { await log.return(); }
  await poll('the yielded registration settles after verified exit', async () => {
    const listing = await success(await api(b, 'processes/directory', { session_id: sessionId }), 'inbox session processes');
    const records = [...listing.registered.entries, ...listing.history.entries];
    const record = records.find(item => item.call_id === INBOX_CALL && item.agent_id === 'm');
    return record?.process_id === declared.processId && record.registered === false;
  }, 40_000);
  assert.equal(await store.inboxState(sessionId, INBOX_MESSAGE), 'consumed',
    'the Run read the message it yielded for');
  // Same predicate the budget arm uses: the Run is idle and the process notice is drained.
  await poll('the yielded process notice was consumed and the lease released',
    () => store.processNoticeHandled(sessionId), 40_000);
  return { reason: receipt.reason, processId: receipt.process_id, pid: startedPid,
    handoffMs: Math.round(handoff), yieldStatus: yields[0].receipt?.yieldStatus };
}

async function runProductSmoke(entry, store, root, a, b, c) {
  const fixtureRoot = join(root, 'product-smoke');
  await mkdir(fixtureRoot, { mode: 0o700 });
  const productId = 'ws-product-smoke';
  const key = KEY();
  await store.seed(productId, key.publicKey);
  // Node test isolation would close FD 3 before the test can read it.
  const child = spawn(process.execPath, ['--import', 'tsx', '--test', '--test-isolation=none',
    '--test-reporter=tap', '--test-name-pattern', 'product routes four Engine', entry], {
    cwd: dirname(dirname(entry)), stdio: ['ignore', 'pipe', 'ignore', 'pipe'],
    env: { PATH: process.env.PATH, TMPDIR: fixtureRoot, ANYWHERE_TEST_ENGINE_BIN: executable, ANYWHERE_TEST_DEVICE_BIN: rustBinary,
      ANYWHERE_SMOKE_FIXTURE_ROOT: fixtureRoot, ANYWHERE_SMOKE_ENGINE_WS_NODE: a,
      ANYWHERE_SMOKE_ENGINE_CALL_NODE: b, ANYWHERE_SMOKE_ENGINE_REPLY_NODE: c, ANYWHERE_SMOKE_PRODUCT_CREDENTIAL_FD: '3' },
  });
  const closed = once(child, 'close').catch(() => ['spawn failed', null]);
  let questionSettled = false;
  const lines = createInterface({ input: child.stdout });
  lines.on('line', line => {
    if (line.trim() === '# fixed Local question confirmed through C') questionSettled = true;
  });
  child.stdio[3].on('error', () => {});
  child.stdio[3].end(JSON.stringify({ product_id: productId, private_key_pem: key.privateKey,
    product_auth_version: '1', product_key_version: '1' }) + '\n');
  let status;
  try { status = await bounded(closed, 'product A/B/C smoke process', PRODUCT_SMOKE_WAIT); }
  catch (error) {
    child.kill('SIGTERM');
    await bounded(closed, 'product A/B/C smoke shutdown', 5_000).catch(async () => {
      child.kill('SIGKILL');
      await closed;
    });
    throw error;
  } finally { lines.close(); }
  assert.deepEqual(status, [0, null], 'product A/B/C smoke exit status');
  assert.ok(questionSettled, 'the product smoke must observe the fixed Local question confirmation through C');
  assert.equal(await store.bindingCount(productId), '2', 'both product hosts created real WS bindings');
}

const executable = executableArtifact('ANYWHERE_TEST_WS_ENGINE_BIN');
const productSmokeEntry = executableArtifact('ANYWHERE_TEST_WS_PRODUCT_SMOKE_ENTRY', true);
const rustBinary = executableArtifact('ANYWHERE_TEST_WS_RUST_DEVICE_BIN');
const rustKind = process.env.ANYWHERE_TEST_WS_RUST_DEVICE_KIND ?? 'file';
assert.ok(rustKind === 'file' || rustKind === 'run', 'select the restricted or command-enabled host test scope');
const rustRun = rustKind === 'run';
const sessionProcess = process.env.ANYWHERE_TEST_WS_SESSION_PROCESS === '1';
const foregroundOnly = process.env.ANYWHERE_TEST_WS_FOREGROUND_OUTPUT_ONLY === '1';
assert.ok(!sessionProcess || rustRun, 'the process fixture requires host authorization for execution');
assert.ok(!foregroundOnly || sessionProcess, 'foreground-only mode requires the session process fixture');
const sessionBackgroundBudget = Number(process.env.ANYWHERE_TEST_WS_SESSION_PROCESS_BUDGET_MS ?? 1_000);
assert.ok(sessionBackgroundBudget === 1_000 || (sessionProcess && sessionBackgroundBudget === 5_000),
  'the session process fixture uses a 1000 ms or 5000 ms foreground budget');
const executor = `Rust reverse IPC (${rustRun ? 'execution authorized' : 'host denies exec'})`;
const sdkEntry = nodeArtifact('ANYWHERE_REVERSE_FIXTURE_SDK_DIST', 'index.js', '../../../../engine-sdk/dist/index.js');
const protocolEntry = createRequire(sdkEntry).resolve('@anywhere-x/device-protocol/v11');
const { canonicalJson, requestFingerprint } = await import(pathToFileURL(protocolEntry).href);
const { createRustReverseDevice } = await import(sdkEntry.href);
const { sealValue, signJwt } = await import(nodeArtifact('ANYWHERE_REVERSE_FIXTURE_SDK_DIST',
  'product-auth.js', '../../../../engine-sdk/dist/product-auth.js'));

for (const backend of ['postgres', 'mysql']) {
  test(`${backend} + Redis: signed public API routes to the WS owner and fences replacements (${executor})`,
    { timeout: 120_000 + (productSmokeEntry ? PRODUCT_SMOKE_WAIT : 0) }, async t => {
    const redis = fixtureUrl('ANYWHERE_TEST_REDIS_URL', 'redis:', '/7');
    if (backend === 'mysql') redis.pathname = '/8';
    const root = await realpath(await mkdtemp(join(tmpdir(), 'ws-public-api-')));
    const workspaceRoot = join(root, 'device');
    const children = [];
    const wroteBeforeLoss = Promise.withResolvers();
    // The body's own failure is kept and rethrown after cleanup: a teardown problem is
    // reported separately instead of replacing the assertion that actually failed.
    let failure;
    try {
      await mkdir(workspaceRoot);
      const store = await database(backend, root);
      const key = KEY();
      const transport = KEY();
      const master = randomBytes(32).toString('base64');
      const credential = randomBytes(32).toString('base64url');
      const actors = sessionProcess ? {} : undefined;
      const start = label => startEngine(label, executable, root, store, redis, transport.privateKey, master, children, actors);
      // Bootstrap schema on A first, then start two independent public listeners.
      const a = await start('A');
      await store.seed(PRODUCT, key.publicKey);
      const b = await start('B');
      const c = await start('C');
      assert.equal(new Set([a, b, c]).size, 3);
      if (productSmokeEntry) {
        await runProductSmoke(productSmokeEntry, store, root, a, b, c);
        t.diagnostic('product A/B/C smoke exited 0 with two WS bindings and the fixed Local question confirmed through C');
      }
      const signer = (privateKey, productKeyVersion) => () => signJwt(privateKey, PRODUCT, {
        productAuthVersion: '1', productKeyVersion,
      });
      const originalToken = signer(key.privateKey, '1');
      let token = originalToken;
      let aToken = originalToken;
      const sealed = sealValue(credential, transport.publicKey);
      const deliveries = [];
      const credentialChecks = new Map();
      children.push(traceDeviceSockets(a, credential, deliveries, wroteBeforeLoss, credentialChecks));
      const connect = async (origin, endpoint, getProductToken = originalToken) => {
        const connection = { connectUrl: origin.replace(/^http:/, 'ws:') + '/v1/device-endpoints/connect',
          endpoint, getProductToken, onEndpoint: () => {} };
        const operations = ['capabilities', 'file.stat', 'file.read', 'file.write'];
        if (rustRun) operations.push('exec');
        if (sessionProcess) operations.push('exec.yield', 'process.status', 'process.log', 'process.wait', 'process.terminate');
        const roots = rustRun ? ['/'] : [workspaceRoot];
        const scope = { operations, read_roots: roots, write_roots: roots, deny_roots: [], allow_unsandboxed: false };
        const stdioMcp = rustRun ? { cwd: workspaceRoot,
          grants: [hash(canonicalJson(['unused-stdio-fixture', ['/usr/bin/true'], []]))] } : undefined;
        const bridge = createRustReverseDevice({ ...connection, deviceId: DEVICE, credential, scope,
          enablePty: false, stdioMcp, executablePath: rustBinary });
        children.push(() => bridge.close());
        return { bridge, connected: await bounded(bridge.start(), 'authenticated Device WS') };
      };
      const first = await connect(a, undefined, () => aToken());
      const routeA = await store.route();
      assert.ok(routeA);
      assert.deepEqual([routeA.endpoint, routeA.generation, routeA.runtime, routeA.origin, routeA.authVersion, routeA.keyVersion],
        [first.connected.endpoint, first.connected.connectionId, first.connected.runtimeInstanceId, a, '1', '1']);
      assert.match(routeA.owner, /^n-[a-f0-9]+$/);
      const workspace = { id: 'ws-public-workspace', path: workspaceRoot, device: { id: 'ws-public-ref', type: 'ws',
        root: workspaceRoot, endpoint: first.connected.endpoint, token: sealed } };
      const data = more => ({ workspace, authorization_context_id: CONTEXT, ...more });
      const call = (path, more, origin = b) => post(origin, `/v1/devices/${path}`, token(), data(more));
      const write = (path, { jwt = token(), deviceToken = sealed } = {}) => {
        const form = new FormData();
        const target = { ...workspace, device: { ...workspace.device, token: deviceToken } };
        form.set('meta', JSON.stringify(data({ workspace: target, path, request_id: `fixture-${path}`, create_new: true })));
        form.set('content', new Blob([PAYLOAD]), 'fixture.bin');
        return post(b, '/v1/devices/files/write', jwt, form);
      };
      async function read(path, origin) {
        const reply = await call('files/read', { path, offset: 0, length: PAYLOAD.length }, origin);
        if (reply.status !== 200) await success(reply, 'read file');
        assert.equal(reply.headers.get('x-file-size'), String(PAYLOAD.length));
        assert.deepEqual(Buffer.from(await reply.arrayBuffer()), PAYLOAD);
      }
      const probe = await success(await call('probe', { capabilities_only: true }), 'B probe while WS is at A');
      assert.equal(probe.reachable, true);
      assert.equal(probe.capabilities.runtime_instance_id, routeA.runtime);
      assert.equal(Object.hasOwn(probe.capabilities, 'kind'), false);
      assert.equal((await success(await write('regular.bin'), 'B write via A')).content_hash, hash(PAYLOAD));
      assert.deepEqual(await readFile(join(workspaceRoot, 'regular.bin')), PAYLOAD);
      await read('regular.bin', b);
      await read('regular.bin', c);
      assert.deepEqual(deliveries.filter(d => d.path === 'regular.bin').map(d => d.operation),
        ['file.write', 'file.read', 'file.read']);
      const incorrect = sealValue(randomBytes(32).toString('base64url'), transport.publicKey);
      const invalid = await write('bad-bearer.bin', { deviceToken: incorrect });
      assert.deepEqual(errorEvidence(invalid, await json(invalid, 'incorrect Device credential')),
        [400, 'CREDENTIAL_INVALID', 'not_sent', 'not_executed']);
      const policy = rustRun ? { apply_sandbox: true, outside_sandbox: false, sandbox_paths: { writable: ['.'] } } : {};
      const command = await call('exec', {
        request_id: 'fixture-exec', command: rustRun ? 'printf ws-executed' : 'printf unexpected > refused-exec.txt',
        cwd: '.', timeout_ms: 5_000, ...policy,
      });
      if (!rustRun) {
        assert.deepEqual(errorEvidence(command, await json(command, 'Device exec refusal')),
          [403, 'PERMISSION_DENIED', 'sent', 'not_executed']);
        assert.deepEqual(deliveries.filter(d => d.operation === 'exec').map(d => d.receipt),
          [{ fingerprintMatches: true, state: 'rejected', certainty: 'not_executed', code: 'PERMISSION_DENIED' }]);
        await assert.rejects(readFile(join(workspaceRoot, 'refused-exec.txt')), { code: 'ENOENT' });
        t.diagnostic('WS at A, signed file API at B and C, and B received the paired exec refusal from the Device');
      } else {
        assert.deepEqual(await success(command, 'B exec via A'),
          { exit_code: 0, output: 'ws-executed', truncated: false, timed_out: false });
        assert.equal(deliveries.filter(d => d.operation === 'exec').length, 1);
        t.diagnostic('WS at A, signed file API at B and C, signed exec result at B');
      }
      assert.ok(deliveries.every(delivery => delivery.origin === a));
      if (foregroundOnly) {
        await exerciseSessionProcess({ a, b, c, token, workspace, bridge: first.bridge, connect, store, children, deliveries, actors, t });
        t.diagnostic('B rendered real Bash output after Device clock renewal, and C resumed the original background process.');
        return;
      }

      // This run-profile job stays alive until explicitly released by the fixture after replacement.
      const jobMarker = async name => {
        try { return await readFile(join(workspaceRoot, name), 'utf8') === 'yes'; }
        catch (error) { if (error.code === 'ENOENT') return false; throw error; }
      };
      let oldJob;
      if (rustRun) {
        oldJob = call('exec', { request_id: 'fixture-job-before-replacement', cwd: '.', timeout_ms: 15_000, ...policy,
          command: 'printf yes >job.started; while [ ! -e job.release ]; do /bin/sleep 0.05; done; printf yes >job.finished' });
        void oldJob.catch(() => {});
        await poll('job in the old Runtime started', () => jobMarker('job.started'));
      }

      // The fixture discards a paired receipt after real publication. Replace the route while
      // B still waits, then disconnect A. C must have no replay of the lost mutation.
      const lost = write('lost.bin');
      void lost.catch(() => {});
      const observed = await bounded(Promise.race([wroteBeforeLoss.promise, lost.then(reply => {
        assert.fail(`B replied HTTP ${reply.status} before the Device receipt loss point`);
      })]), 'Device publication without an Engine receipt');
      assert.equal(observed, 'completed');
      assert.deepEqual(await readFile(join(workspaceRoot, 'lost.bin')), PAYLOAD);
      const replacement = await connect(c, routeA.endpoint);
      const routeC = await store.route();
      assert.ok(routeC);
      assert.deepEqual([routeC.endpoint, routeC.generation, routeC.runtime, routeC.origin],
        [routeA.endpoint, replacement.connected.connectionId, replacement.connected.runtimeInstanceId, c]);
      assert.notEqual(routeC.generation, routeA.generation);
      assert.notEqual(routeC.runtime, routeA.runtime);
      assert.notEqual(routeC.owner, routeA.owner);
      await first.bridge.disconnect();
      const lostReply = await lost;
      assert.deepEqual(errorEvidence(lostReply, await json(lostReply, 'lost mutation')),
        [503, 'RESULT_UNKNOWN', 'sent', 'unknown']);
      assert.equal((await first.bridge.identity()).runtime_instance_id, routeA.runtime);
      assert.deepEqual(await store.route(), routeC, 'old connection close must preserve the replacement');
      if (oldJob) {
        const interrupted = await oldJob;
        assert.deepEqual(errorEvidence(interrupted, await json(interrupted, 'old job lost receipt')),
          [503, 'RESULT_UNKNOWN', 'sent', 'unknown']);
        assert.equal(await jobMarker('job.finished'), false);
        await writeFile(join(workspaceRoot, 'job.release'), 'yes');
        await poll('old job finished on its original Runtime', () => jobMarker('job.finished'));
        t.diagnostic('the old run-profile job completed after its socket was replaced');
      }
      const after = await success(await call('probe', { capabilities_only: true }), 'B probe while WS is at C');
      assert.equal(after.capabilities.runtime_instance_id, routeC.runtime);
      assert.equal((await success(await write('replacement.bin'), 'B write via C')).content_hash, hash(PAYLOAD));
      await read('lost.bin', b);
      assert.deepEqual(deliveries.filter(d => d.operation === 'file.write' && d.path === 'lost.bin').map(d => d.origin), [a]);
      assert.deepEqual(deliveries.filter(d => d.operation === 'file.write' && d.path === 'replacement.bin').map(d => d.origin), [c]);
      t.diagnostic('new owner C, same binding, new Runtime and generation, one lost write, sent/unknown');

      await replacement.bridge.disconnect();
      await poll('detached route deletion', async () => await store.route() === null);
      const offline = await write('offline.bin');
      const offlineBody = await json(offline, 'offline mutation');
      assert.deepEqual(errorEvidence(offline, offlineBody),
        [400, 'DEVICE_UNREACHABLE', 'not_sent', 'not_executed']);
      const again = await bounded(replacement.bridge.start(), 'same Runtime reconnect');
      const sameRuntime = await store.route();
      assert.deepEqual([again.endpoint, again.runtimeInstanceId], [routeA.endpoint, routeC.runtime]);
      assert.notEqual(again.connectionId, routeC.generation);
      assert.deepEqual(sameRuntime, { ...routeC, generation: again.connectionId });
      assert.equal(await store.bindingCount(), '1');
      await read('replacement.bin', b);

      const rotationStart = performance.now();
      const beforeRotation = deliveries.length;
      const oldJwt = originalToken();
      const newKey = KEY();
      await store.rotate(newKey.publicKey);
      token = signer(newKey.privateKey, '2');
      const unavailable = await write('rotation-old-route.bin');
      assert.deepEqual(errorEvidence(unavailable, await json(unavailable, 'old endpoint route after rotation')),
        [400, 'DEVICE_UNREACHABLE', 'not_sent', 'not_executed']);
      const fencedRoute = await store.route();
      if (fencedRoute) {
        assert.deepEqual(fencedRoute, sameRuntime);
        t.diagnostic('B refused the old-key route while its row was still present');
      }
      for (const [path, jwt] of [
        ['rotation-old-jwt.bin', oldJwt],
        ['rotation-old-version.bin', signer(newKey.privateKey, '1')()],
      ]) {
        const denied = await write(path, { jwt });
        assert.deepEqual(errorEvidence(denied, await json(denied, 'obsolete product authorization')),
          [401, 'UNAUTHORIZED', 'not_sent', 'not_executed']);
      }
      await assert.rejects(bounded(first.bridge.start(), 'old JWT WS hello'), { code: 'CREDENTIAL_INVALID' });
      await first.bridge.disconnect();
      await poll('old-key WS disconnected and SQL route cleared', async () =>
        replacement.bridge.connection() === undefined && await store.route() === null, 5_000);
      assert.equal(deliveries.length, beforeRotation, 'stale authentication and the old route must reach no Device');
      assert.equal(await store.bindingCount(), '1');

      aToken = token;
      const rotated = await bounded(first.bridge.start(), 'current JWT WS hello');
      assert.notEqual(rotated.connectionId, routeA.generation);
      assert.notEqual(rotated.connectionId, sameRuntime.generation);
      assert.deepEqual(await store.route(), { ...routeA, generation: rotated.connectionId, keyVersion: '2' });
      assert.deepEqual([rotated.endpoint, rotated.runtimeInstanceId], [routeA.endpoint, routeA.runtime]);
      assert.equal(await store.bindingCount(), '1');
      const identity = await success(await fetch(`${b}/v1/product-identity`, {
        headers: { authorization: `Bearer ${token()}` }, redirect: 'error', signal: AbortSignal.timeout(WAIT),
      }), 'current product identity on B');
      assert.deepEqual([identity.product_id, identity.product_auth_version, identity.product_key_version, identity.product_revision],
        [PRODUCT, '1', '2', '2']);

      const current = await success(await call('probe', { capabilities_only: true }), 'B probe after rotation');
      assert.equal(current.reachable, true);
      assert.equal(current.capabilities.runtime_instance_id, routeA.runtime);
      assert.deepEqual(current.capabilities.credential_record, probe.capabilities.credential_record);
      assert.equal(current.capabilities.request_dedupe, probe.capabilities.request_dedupe);
      assert.equal(current.capabilities.admission_clock.max_admission_horizon_ms,
        probe.capabilities.admission_clock.max_admission_horizon_ms);
      const verifyWrite = async path => {
        assert.equal((await success(await write(path), 'B write after rotation')).content_hash, hash(PAYLOAD));
        assert.deepEqual(await readFile(join(workspaceRoot, path)), PAYLOAD);
      };
      await verifyWrite('rotation-current.bin');
      await read('rotation-current.bin', b);
      const paired = (path, operation, state, certainty, code) => {
        const receipts = deliveries.filter(d => d.path === path && d.operation === operation).map(d => d.receipt);
        assert.deepEqual(receipts, [{ fingerprintMatches: true, state, certainty, code }],
          `one paired WS receipt for ${operation} ${path}`);
      };
      paired('rotation-current.bin', 'file.write', 'completed', 'known');
      paired('rotation-current.bin', 'file.read', 'completed', 'known');

      const { credential_id, credential_version } = current.capabilities.credential_record;
      assert.match(credential_id, /^[a-f0-9]{32}$/);
      assert.equal(credential_version, '1');
      credentialChecks.set('rotation-current-record.bin', { credential_id, credential_version });
      await verifyWrite('rotation-current-record.bin');
      paired('rotation-current-record.bin', 'file.write', 'completed', 'known');
      for (const [path, fields] of [
        ['rotation-stale-id.bin', { credential_id: randomBytes(16).toString('hex'), credential_version }],
        ['rotation-stale-version.bin', { credential_id, credential_version: '2' }],
      ]) {
        credentialChecks.set(path, fields);
        const stale = await write(path);
        assert.deepEqual(errorEvidence(stale, await json(stale, 'stale Device credential coordinates')),
          [400, 'CREDENTIAL_ROTATED', 'sent', 'not_executed']);
        paired(path, 'file.write', 'rejected', 'not_executed', 'CREDENTIAL_ROTATED');
        await assert.rejects(readFile(join(workspaceRoot, path)), { code: 'ENOENT' });
      }
      assert.ok(deliveries.slice(0, beforeRotation).every(d => d.operation === 'identity' || d.keyVersion === '1'));
      assert.ok(deliveries.slice(beforeRotation).every(d => d.origin === a && (d.operation === 'identity' || d.keyVersion === '2')));
      for (const path of ['rotation-old-route.bin', 'rotation-old-jwt.bin', 'rotation-old-version.bin']) {
        await assert.rejects(readFile(join(workspaceRoot, path)), { code: 'ENOENT' });
      }
      t.diagnostic(`product key rotation kept endpoint, auth version and Device credential (${Math.round(performance.now() - rotationStart)} ms)`);

      if (rustRun) {
        const since = deliveries.length;
        const started = 'rotation-run-started.pid';
        const finished = 'rotation-run-finished.pid';
        const resumedJob = call('exec', { request_id: 'fixture-same-runtime', cwd: '.', timeout_ms: 15_000, ...policy,
          command: `printf '%s\\n' "$$" >${started}; while [ ! -e resume.release ]; do /bin/sleep .05; done; printf '%s\\n' "$$" >${finished}` });
        void resumedJob.catch(() => {});
        const pid = async path => {
          try { return await readFile(join(workspaceRoot, path), 'utf8'); }
          catch (error) { if (error.code === 'ENOENT') return ''; throw error; }
        };
        let originalPid;
        await poll('Rust command started before disconnect', async () => /^[1-9][0-9]*\n$/.test(originalPid = await pid(started)));
        await first.bridge.disconnect();
        const interrupted = await resumedJob;
        assert.deepEqual(errorEvidence(interrupted, await json(interrupted, 'Rust exec socket lost')),
          [503, 'RESULT_UNKNOWN', 'sent', 'unknown']);
        await poll('rotated connection released before reconnect', async () => await store.route() === null);
        const reconnected = await bounded(first.bridge.start(), 'same running Rust Device reconnect');
        assert.notEqual(reconnected.connectionId, rotated.connectionId);
        assert.deepEqual(await store.route(), { ...routeA, keyVersion: '2', generation: reconnected.connectionId });
        assert.equal(await pid(finished), '');
        await writeFile(join(workspaceRoot, 'resume.release'), 'yes');
        await poll('original Rust command finished', async () => await pid(finished) === originalPid);
        const published = await call('files/read', { path: finished, offset: 0, length: 64 }, c);
        assert.equal(published.status, 200);
        assert.ok(await published.text() === originalPid, 'C reads the completion from the same OS process');
        assert.deepEqual(deliveries.slice(since).filter(d => d.operation === 'exec').map(d => d.origin), [a]);
        t.diagnostic('C read the original Rust process result after a same-Runtime WS reconnect on A');
      }
      if (sessionProcess) {
        await exerciseSessionProcess({ a, b, c, token, workspace, bridge: first.bridge, connect, store, children, deliveries, actors, t });
        t.diagnostic(`B reused the Bash catalogue and received the 1000 ms foreground and ${sessionBackgroundBudget} ms background receipts. C resumed the original process and archived after settlement.`);
      }
      const beforeRevoke = deliveries.length;
      const staleJwt = token();
      await store.revoke();
      const denied = await write('revoked.bin', { jwt: staleJwt });
      assert.deepEqual(errorEvidence(denied, await json(denied, 'revoked mutation')),
        [401, 'UNAUTHORIZED', 'not_sent', 'not_executed']);
      await poll('revoked WS closed and SQL route cleared', async () =>
        first.bridge.connection() === undefined && await store.route() === null, 5_000);
      assert.equal(await store.bindingCount(), '1');
      assert.equal(deliveries.length, beforeRevoke);
      assert.ok(deliveries.every(delivery => delivery.authorized), 'Device WS carries original operation authority');
      for (const absent of ['bad-bearer.bin', 'offline.bin', 'revoked.bin']) {
        await assert.rejects(readFile(join(workspaceRoot, absent)), { code: 'ENOENT' });
      }
      t.diagnostic('same-Runtime reconnect allocated a generation, offline and revoked writes stayed unsent');
    } catch (error) {
      failure = error;
      throw error;
    } finally {
      const closed = [];
      for (const stop of children.reverse()) {
        try { await stop(); } catch (error) { closed.push(error); }
      }
      try { await rm(root, { recursive: true, force: true }); }
      catch (error) { closed.push(error); }
      if (closed.length) {
        const cleanup = new AggregateError(closed, 'failed to stop owned WS fixture processes');
        if (failure) {
          // Keep the original failure visible; record cleanup trouble as context on it.
          failure.cleanupError = cleanup;
          t.diagnostic(`cleanup after the original failure also failed: ${cleanup.message}`);
        } else {
          throw cleanup;
        }
      }
    }
  });
}
