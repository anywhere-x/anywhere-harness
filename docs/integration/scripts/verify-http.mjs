// Standalone Node 20+ diagnostic. No SDK, no npm dependencies, no credentials on the command line.
import { readFile } from 'node:fs/promises';
import { constants, createCipheriv, createHash, createPrivateKey, createPublicKey, publicEncrypt,
  randomBytes, randomUUID, sign } from 'node:crypto';

const env = process.env;
let stage = 'configuration';
const check = (ok, message) => { if (!ok) throw new SafeError(message); };
class SafeError extends Error {}
function required(name) {
  check(env[name]?.trim(), `Please set ${name}`);
  return env[name];
}
function trusted(name) {
  const url = new URL(required(name));
  check(!url.username && !url.password && !url.search && !url.hash &&
    (url.protocol === 'https:' || (url.protocol === 'http:' && ['127.0.0.1', '[::1]', 'localhost'].includes(url.hostname))),
    `Expected HTTPS or loopback HTTP without credentials, query or fragment in ${name}`);
  return url.href.replace(/\/+$/, '');
}
function rsa(key) {
  check(key.asymmetricKeyType === 'rsa' && key.asymmetricKeyDetails.modulusLength >= 2048, 'Expected RSA >= 2048');
  return key;
}
const encode = value => Buffer.from(JSON.stringify(value)).toString('base64url');
function token(key, claims, ttl) {
  const iat = Math.floor(Date.now() / 1000);
  const payload = encode({ alg: 'RS256', typ: 'JWT' }) + '.' + encode({ ...claims, iat, exp: iat + ttl });
  return payload + '.' + sign('RSA-SHA256', Buffer.from(payload), key).toString('base64url');
}
function seal(value, publicKey) {
  const magic = Buffer.from([0x41, 0x48, 0x32, 0]);
  const key = randomBytes(32), iv = randomBytes(12);
  const cipher = createCipheriv('aes-256-gcm', key, iv);
  cipher.setAAD(magic);
  const wrapped = publicEncrypt({ key: publicKey, padding: constants.RSA_PKCS1_OAEP_PADDING, oaepHash: 'sha256' }, key);
  return { $enc: Buffer.concat([magic, wrapped, iv, cipher.update(value, 'utf8'), cipher.final(), cipher.getAuthTag()]).toString('base64url') };
}

// The fixture uses SSE blank-line framing, including CR/LF split across network chunks.
async function* events(body) {
  let buffer = '', event = '', id, data = [], bytes = 0;
  for await (const chunk of body.pipeThrough(new TextDecoderStream('utf-8', { fatal: true }))) {
    buffer += chunk;
    check(buffer.length <= 32 * 1024 * 1024, 'SSE input too large');
    let start = 0;
    for (let i = 0; i < buffer.length; i++) {
      if (buffer[i] !== '\r' && buffer[i] !== '\n') continue;
      if (buffer[i] === '\r' && i + 1 === buffer.length) break;
      const line = buffer.slice(start, i);
      if (buffer[i] === '\r' && buffer[i + 1] === '\n') i++;
      start = i + 1;
      bytes += Buffer.byteLength(line) + 1;
      check(bytes <= 16 * 1024 * 1024, 'SSE frame too large');
      if (!line) {
        if (data.length) {
          check(event === 'update' ? id?.trim() : id === undefined, 'Invalid SSE cursor');
          yield { event, id, value: JSON.parse(data.join('\n')) };
        }
        event = ''; id = undefined; data = []; bytes = 0;
      } else {
        const split = line.indexOf(':');
        const name = split < 0 ? line : line.slice(0, split);
        const value = split < 0 ? '' : line.slice(split + 1).replace(/^ /, '');
        if (name === 'event') event = value;
        if (name === 'id') id = value;
        if (name === 'data') data.push(value);
      }
    }
    buffer = buffer.slice(start);
  }
}

async function run() {
  const args = process.argv.slice(2);
  const exercise = args.length === 1 && args[0] === '--exercise';
  check(!args.length || exercise, 'Usage: node verify-http.mjs [--exercise]');
  const base = trusted('HARNESS_URL'), iss = required('HARNESS_PRODUCT_ID');
  const key = rsa(createPrivateKey(await readFile(required('HARNESS_PRIVATE_KEY_FILE'))));
  async function call(path, jwt, body, stream = false) {
    stage = path;
    const response = await fetch(base + path, {
      method: body ? 'POST' : 'GET', redirect: 'error', signal: AbortSignal.timeout(stream ? 120000 : 20000),
      headers: { Accept: stream ? 'text/event-stream' : 'application/json',
        ...(body && { 'Content-Type': 'application/json' }), ...(jwt && { Authorization: 'Bearer ' + jwt }) },
      body: body && JSON.stringify(body),
    });
    if (!response.ok) {
      const error = (await response.json().catch(() => null))?.error;
      const code = typeof error === 'string' ? error : error?.code;
      throw new SafeError(`HTTP ${response.status} ${/^[A-Z][A-Z0-9_]{0,79}$/.test(code) ? code : ''}`);
    }
    const type = response.headers.get('content-type')?.split(';')[0].trim();
    check(type === (stream ? 'text/event-stream' : 'application/json'), 'Wrong response type');
    return stream ? response.body : response.json();
  }
  const nonce = randomBytes(32).toString('base64url');
  const identity = await call('/v1/product-identity', token(key, {
    iss, aud: 'anywhere-engine:identity-probe', purpose: 'product_identity_probe', nonce,
  }, 60));
  const { product_auth_version, product_key_version } = identity;
  check(identity.product_id === iss && identity.probe_nonce === nonce && identity.engine_api_version === '1'
    && [product_auth_version, product_key_version, identity.product_revision].every(v => typeof v === 'string'
      && /^[1-9][0-9]{0,18}$/.test(v) && BigInt(v) <= 9223372036854775807n), 'Product, nonce or version mismatch');
  const business = () => token(key, { iss, aud: 'anywhere-engine', product_auth_version, product_key_version }, 300);
  const normal = await call('/v1/product-identity', business());
  check(normal.product_id === iss && normal.product_auth_version === product_auth_version
    && normal.product_key_version === product_key_version, 'Business identity mismatch');
  const discovery = await call('/v1/transport-key');
  const publicKey = rsa(createPublicKey(discovery.public_key_pem));
  const fingerprint = createHash('sha256').update(publicKey.export({ type: 'spki', format: 'der' })).digest('hex');
  check(discovery.algorithm === 'rsa-oaep-sha256+aes-256-gcm' && discovery.engine_api_version === identity.engine_api_version
    && discovery.transport_key_revision === 'sha256-spki-der:' + fingerprint, 'Transport key mismatch');
  console.log('PASS: product probe, business JWT, transport key');
  if (!exercise) return;

  stage = 'test model';
  const model = { id: 'test', provider: 'openai-responses', name: required('HARNESS_MODEL_NAME'),
    base_url: trusted('HARNESS_MODEL_URL'), api_key: seal((await readFile(required('HARNESS_MODEL_KEY_FILE'), 'utf8')).trim(), publicKey) };
  const post = (path, body, stream) => call(path, business(), body, stream);
  const request_id = randomUUID(), createId = randomUUID();
  console.log(`Test request IDs: create=${createId} input=${request_id}`);
  const created = await post('/sessions/create', { request_id: createId });
  check(created.status === 'created' && created.request_id === createId && created.session_id && created.main_agent_id, 'Invalid creation receipt');
  const { session_id, main_agent_id: agent_id } = created;
  console.log(`Test session ID: ${session_id}`);
  const target = { session_id, agent_id };
  const open = () => post('/sessions/timeline/read', { ...target, limit: 20, expand_recent: 1 });
  const page = await open();
  check(page.snapshot?.session_id === session_id && page.snapshot?.agent_id === agent_id && page.observation_cursor, 'Invalid opening');
  const stream = await post('/sessions/updates/subscribe', { ...target, observation_cursor: page.observation_cursor }, true);
  let submitted = false, runId, finished = false;
  for await (const { event, value } of events(stream)) {
    if (!submitted && event === 'live_snapshot') {
      submitted = true;
      const result = await post('/sessions/inputs/submit', { session_id, request_id,
        input: { kind: 'message', text: 'Reply with OK.' },
        config: { agent: { model_policy: { model_id: 'test' } }, models: [model], permission: { preset: 'readonly' } },
      });
      check(result.status === 'accepted' && result.request_id === request_id, 'Unexpected receipt; check the input ID');
      stage = 'observation';
    }
    check(!['reset', 'closed'].includes(event), 'Stream reset or closed; check the input ID before further action');
    if (event !== 'update') continue;
    const items = value.upsert_items ?? [];
    const input = items.find(item => item.request_id === request_id && ['input', 'input.rejected'].includes(item.kind));
    check(input?.kind !== 'input.rejected', 'Input rejected at intake');
    if (input) runId = input.run_id;
    const run = items.find(item => runId && item.kind === 'run' && item.run_id === runId && item.outcome);
    if (run) { check(run.outcome === 'completed', 'Run did not complete'); finished = true; break; }
  }
  check(finished, 'Stream ended without a confirmed outcome');
  const status = await post('/sessions/inputs/read', { session_id, request_id });
  check(status.request_id === request_id && status.status === 'read', 'Unconfirmed input');
  const reopened = await open();
  check(reopened.snapshot?.session_id === session_id && reopened.snapshot?.agent_id === agent_id &&
    reopened.items.some(row => row.run_id === runId && row.kind === 'assistant_message'), 'Missing persisted answer');
  console.log('PASS: creation, opening, SSE, sealed submission, completed Run, input receipt and persisted answer');
}

run().catch(error => {
  console.error(`FAIL: ${stage}: ${error instanceof SafeError ? error.message : 'check connectivity, input files, timeout and response format'}`);
  process.exitCode = 1;
});
