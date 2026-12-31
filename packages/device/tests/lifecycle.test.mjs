// @scenario standalone-device-lifecycle@552126cf8023d9ad
import test from 'node:test';
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { promisify } from 'node:util';
import { createInterface } from 'node:readline';
import {
  realpath,
  chmod,
  mkdtemp,
  mkdir,
  rm,
  writeFile,
  readFile,
  stat,
  access,
  readdir,
  unlink,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { resolve, join } from 'node:path';
import { randomBytes, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { normalizeConfig, startDevice } from '../src/index.js';
import { describeStaleDeviceBinary, staleDeviceBinary } from './stale-binary.mjs';
import {
  AnywhereClient,
  bearerAuth,
  noAuth,
  sealValue,
  signProductJwt,
  connectDevice,
  connectDeviceRequestClient,
} from '@anywhere-x/engine-sdk';

const designatedDevice = process.env.PRODUCT_DEVICE_RUST_DEVICE_BIN;
const bin = designatedDevice ?? resolve(import.meta.dirname, '../../engine/target/debug/anywhere-device');
const engine =
  process.env.PRODUCT_DEVICE_ENGINE_BIN ??
  resolve(import.meta.dirname, '../../engine/target/debug/anywhere-engine');
// A binary from the default development location that predates its source is not the program under
// test. Every test that starts it would fail the same way, with a sentence about the protocol; the
// sentence that is true is said here, once. A binary named by the caller is taken as it is: if that
// one does not pair, it is the finding, and it is not dressed up as a stale build.
const stale = designatedDevice ? { stale: false } : staleDeviceBinary(bin);
// Called first thing by a test that starts the Device: with a stale binary from the default location,
// it fails that test at once with the whole story, instead of after a handshake that says nothing.
function requireCurrentDeviceBinary() {
  if (stale.stale) throw new Error(describeStaleDeviceBinary(stale));
}
const exec = promisify(execFile);
const command = process.platform === 'win32' ? "Write-Host -NoNewline 'device-ok'" : 'printf device-ok';
const plain = { apply_sandbox: false, outside_sandbox: false };

async function checkStdio(endpoint, credential, root) {
  const client = await connectDeviceRequestClient({
    endpoint,
    credential,
    authorizationContext: { kind: 'direct_device', authorization_context_id: 'test' },
  });
  const call = async (op, params) => {
    const reply = await client.send(await client.prepare(op, params, { requestId: randomUUID() }));
    assert.equal(reply.state, 'completed', `${op}: ${reply.error?.code}`);
    return reply.result;
  };
  const owner = randomUUID();
  const server = `require('node:readline').createInterface({ input: process.stdin }).on('line', line => {
    const { id, method } = JSON.parse(line);
    if (id === undefined) return;
    const result = method === 'initialize'
      ? { protocolVersion: '2025-06-18', capabilities: {}, serverInfo: { name: 'test', version: '1' } }
      : { cwd: process.cwd() };
    console.log(JSON.stringify({ jsonrpc: '2.0', id, result }));
  });`;
  const { instance_id } = await call('mcp.open', {
    owner,
    root,
    cwd: root,
    name: 'test',
    command: [process.execPath, '-e', server],
    env: {},
  });
  try {
    const { message } = await call('mcp.send', {
      instance_id,
      timeout_s: 5,
      message: { jsonrpc: '2.0', id: 1, method: 'fixture/cwd', params: {} },
    });
    assert.equal(await realpath(message.result.cwd), root);
  } finally {
    await call('mcp.close_owner', { owner });
  }
}

const cli = resolve(import.meta.dirname, '../src/cli.js');
async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'aw-device-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

// Material the Rust Device reads must be private to this account: a profile directory, and the key of its
// TLS pair. POSIX gets that from the mode bit; Windows judges the access list, and anything made under a
// temp folder another account may write to inherits that account's entry, so there the list is replaced
// with this account's alone, the way the Device's own `config` writes a profile. A directory's grant
// carries the inheritance flags so that what is written into it is private too; on a file they leave the
// file itself with no entry at all, so a file's grant carries none.
async function restrictToOwner(path) {
  if (process.platform !== 'win32') return;
  const system = join(process.env.SystemRoot ?? process.env.SYSTEMROOT ?? 'C:\\Windows', 'System32');
  const run = promisify(execFile);
  const { stdout } = await run(join(system, 'whoami.exe'), ['/user', '/fo', 'csv', '/nh']);
  const sid = stdout.trim().split(',').at(-1).replaceAll('"', '');
  const inherit = (await stat(path)).isDirectory() ? '(OI)(CI)' : '';
  await run(join(system, 'icacls.exe'), [path, '/inheritance:r', '/grant:r', `*${sid}:${inherit}F`]);
}

// Drive the actual CLI through pipes, marking only the test child's input as interactive.
async function configureInteractive(dir, url, answer) {
  const child = spawn(
    process.execPath,
    ['--import', 'data:text/javascript,process.stdin.isTTY=true', cli, 'config', '--identity-dir', dir],
    { timeout: 15_000 },
  );
  const prompts = [
    ['Transport', 'ws'],
    ['Engine URL:', url],
    ['[y/N]', answer],
  ];
  let stderr = '',
    stdout = '';
  child.stdout.on('data', (data) => {
    stdout += data;
  });
  child.stderr.on('data', (data) => {
    stderr += data;
    if (prompts.length && stderr.includes(prompts[0][0])) child.stdin.write(prompts.shift()[1] + '\n');
  });
  const [code] = await once(child, 'close');
  assert.match(stderr, /unencrypted.*credentials.*data/i);
  assert.equal(prompts.length, 0);
  return { code, stdout, stderr };
}

test('CLI exposes a safe diagnostic for configuration and control failures', async (t) => {
  const dir = await fixture(t);
  const run = (...args) => exec(process.execPath, [cli, ...args, '--identity-dir', join(dir, 'profile'), '--device-binary', bin], {
    cwd: dir,
    env: { ...process.env },
  });

  await assert.rejects(run('start'), (error) =>
    error.stderr.includes('anywhere-device failed [CONFIG_INVALID]: Run config before start'),
  );

  const profile = join(dir, 'profile');
  await mkdir(profile, { recursive: true, mode: 0o700 });
  await restrictToOwner(profile);
  await writeFile(join(profile, 'control.json'), JSON.stringify({ secret: 'invalid' }), { mode: 0o600 });
  await assert.rejects(run('stop'), (error) =>
    error.stderr.includes('anywhere-device failed [PROFILE_INVALID]: Invalid control state'),
  );
});

test('remote plaintext WS requires explicit consent for each new config and preserves the previous one on refusal', async (t) => {
  const dir = await fixture(t),
    home = join(dir, 'ws');
  const config = (...args) => exec(process.execPath, [cli, 'config', '--identity-dir', home, ...args]);
  const url = 'http://192.0.2.10:8788/';
  const secure = await config('--type', 'ws', '--engine-url', 'https://engine.invalid');
  assert.match(secure.stdout, /wss:/);
  for (const value of [undefined, false, 'true', 1]) {
    assert.throws(() => normalizeConfig({ type: 'ws', engineUrl: url, allowInsecureWebSocket: value }));
  }
  assert.throws(() => normalizeConfig({ type: 'http', host: '192.0.2.10', allowInsecureWebSocket: true }));
  await assert.rejects(config('--type', 'ws', '--engine-url', url), (e) =>
    e.stderr.includes('--allow-insecure-ws'),
  );
  for (const answer of ['', 'n']) {
    const deny = await configureInteractive(home, url, answer);
    assert.equal(deny.code, 1);
    assert.equal(deny.stdout, '');
    assert.equal((await config('--show')).stdout, secure.stdout);
  }
  const accepted = await configureInteractive(home, url, 'yes');
  assert.equal(accepted.code, 0);
  assert.deepEqual(JSON.parse(accepted.stdout), {
    type: 'ws',
    engineUrl: 'ws://192.0.2.10:8788/v1/device-endpoints/connect',
    allowInsecureWebSocket: true,
  });
  await assert.rejects(config('--type', 'ws', '--engine-url', 'ws://other.invalid'));
  for (const invalid of [
    'http://user:private-marker@host',
    'ws://host/?token=private-marker',
    'http://host:bad',
  ]) {
    await assert.rejects(
      config('--type', 'ws', '--engine-url', invalid, '--allow-insecure-ws'),
      (e) => e.stderr.includes('Invalid Engine URL') && !e.stderr.includes('private-marker'),
    );
  }
  assert.equal((await config('--show')).stdout, accepted.stdout);
  const scripted = await config(
    '--type',
    'ws',
    '--engine-url',
    'ws://192.0.2.10:8788',
    '--allow-insecure-ws',
  );
  assert.equal(scripted.stdout, accepted.stdout);
  assert.equal(
    (await config('--type', 'ws', '--engine-url', 'https://engine.invalid')).stdout,
    secure.stdout,
  );
});

test(
  'independent WS registers without a product, rejects a foreign recovery proof, persists across CLI restarts',
  { timeout: 60_000 },
  async (t) => {
  requireCurrentDeviceBinary();
    const dir = await mkdtemp(join(tmpdir(), 'aw-device-')),
      config = join(dir, 'engine.json'),
      home = join(dir, 'profile');
    await writeFile(
      config,
      JSON.stringify({
        server: {
          deployment_mode: 'single',
          host: '127.0.0.1',
          port: 0,
          local_devices: 'deny',
          master_keys: { active: 'fixture', keys: [{ kid: 'fixture', key: '${DEVICE_TEST_MASTER}' }] },
        },
        auth: { allow_product_registration: true },
        components: {
          store: { type: 'sqlite', config: { path: join(dir, 'engine.db') } },
          message_bus: { type: 'in_process' },
        },
      }),
    );
    const child = spawn(engine, ['--config', config, '--parent-control'], {
      cwd: dir,
      stdio: ['pipe', 'pipe', 'pipe'],
      env: { DEVICE_TEST_MASTER: randomBytes(32).toString('base64') },
    });
    const closed = once(child, 'close');

    const output = createInterface({ input: child.stdout });
    const [line] = await Promise.race([
      once(output, 'line'),
      closed.then(() => {
        throw Error('engine refused startup');
      }),
    ]);
    const url = /^Engine started: (http:\/\/127\.0\.0\.1:\d+)$/.exec(line)[1];
    const run = async (...args) =>
      JSON.parse(
        (
          await exec(process.execPath, [cli, ...args, '--identity-dir', home, '--device-binary', bin], {
            cwd: dir,
            env: { ...process.env },
            timeout: 20_000,
          })
        ).stdout,
      );
    t.after(async () => {
      try {
        await run('stop');
      } finally {
        child.stdin.end();
        await closed;
        await rm(dir, { recursive: true, force: true });
      }
    });
    assert.equal((await run('status')).state, 'stopped');
    await assert.rejects(access(home), { code: 'ENOENT' });
    // An IPv4-mapped IPv6 literal reaches only the local fixture but is not on the WS exemption list.
    const remote = url.replace('127.0.0.1', '[::ffff:127.0.0.1]');
    assert.equal((await configureInteractive(home, remote, 'y')).code, 0);
    assert.equal((await run('config', '--show')).allowInsecureWebSocket, true);
    const first = await run('start');
    assert.match(first.endpoint, /^dep_/);
    assert.ok(!('deviceId' in first));
    assert.equal((await run('start')).pid, first.pid);
    const tokenPath = join(home, 'access');
    assert.deepEqual(await run('token', '--out', tokenPath), { exported: true });
    const token = (await readFile(tokenPath, 'utf8')).trim();
    const second = await run('restart');
    assert.equal(second.endpoint, first.endpoint);
    assert.notEqual(second.runtimeInstanceId, first.runtimeInstanceId);
    await assert.rejects(run('token', '--out', tokenPath));
    assert.ok(!JSON.stringify(await run('status')).includes(token));
    const anonymous = new AnywhereClient({ baseUrl: url, auth: noAuth() });
    const reg = await anonymous.registerProduct({ name: 'independent reader' });
    const jwt = signProductJwt({
      productId: reg.product_id,
      privateKeyPem: reg.private_key_pem,
      productAuthVersion: '1',
      productKeyVersion: '1',
    });
    const reader = new AnywhereClient({
      baseUrl: url,
      auth: bearerAuth(jwt),
      authorizationContextId: 'independent-reader',
    });
    const encrypted = sealValue(token, (await anonymous.transportKey()).public_key_pem);
    const device = reader.wsDevice({
      id: 'test',
      path: dir,
      device: { id: 'caller-alias', type: 'ws', endpoint: second.endpoint, token: encrypted, root: dir },
    });
    assert.equal((await device.capabilities()).runtime_instance_id, second.runtimeInstanceId);
    assert.equal((await device.exec(command, { ...plain, cwd: await realpath(dir) })).output, 'device-ok');
    const peer = new WebSocket(url.replace('http:', 'ws:') + '/v1/device-endpoints/connect');
    await once(peer, 'open');
    peer.send(
      JSON.stringify({
        type: 'device_hello',
        device_id: JSON.parse(await readFile(join(home, 'identity.json'), 'utf8')).transport,
        runtime_instance_id: 'other',
        endpoint: first.endpoint,
        reconnect_token: token,
      }),
    );
    const [close] = await once(peer, 'close');
    assert.equal(close.code, 4008);
    assert.equal((await run('status')).state, 'running');
    assert.equal((await device.capabilities()).runtime_instance_id, second.runtimeInstanceId);
    assert.equal((await run('stop')).state, 'stopped');
    assert.equal((await run('stop')).state, 'stopped');
    const identityFile = join(home, 'identity.json');
    const original = await readFile(identityFile);
    await unlink(identityFile);
    await assert.rejects(run('start'));
    await assert.rejects(access(identityFile), { code: 'ENOENT' });
    await writeFile(identityFile, original, { mode: 0o600 });
    const proof = (await readdir(home)).find((name) => /^ws-[a-f0-9]{64}\.json$/.test(name));
    await unlink(join(home, proof));
    await assert.rejects(run('start'));
    await assert.rejects(access(join(home, proof)), { code: 'ENOENT' });
    // A separate loopback target needs no consent and does not inherit the remote exception.
    const local = await run('config', '--type', 'ws', '--engine-url', url);
    assert.ok(!('allowInsecureWebSocket' in local));
    assert.match((await run('start')).endpoint, /^dep_/);
    assert.equal((await run('stop')).state, 'stopped');
  },
);

test('one operation token covers files, commands and MCP across restarts', { timeout: 30_000 }, async (t) => {
  requireCurrentDeviceBinary();
  const dir = await fixture(t),
    identityDir = join(dir, 'state');
  const options = { type: 'http', port: 0, identityDir, executablePath: bin };
  const host = await startDevice(options);
  t.after(() => host.stop());
  const facts = host.status();
  assert.deepEqual(await readdir(identityDir), ['identity.json']);
  const secret = host.operationToken();
  assert.ok(!JSON.stringify(facts).includes(secret));
  await writeFile(join(dir, 'example'), 'hello');
  const device = await connectDevice({
    endpoint: facts.baseUrl,
    credential: secret,
    root: dir,
    authContext: { kind: 'direct_device', authorization_context_id: 'test' },
  });
  assert.equal(Buffer.from((await device.files.read('example')).bytes).toString(), 'hello');
  await host.stop();
  assert.equal(host.status().state, 'stopped');
  const next = await startDevice(options);
  t.after(() => next.stop());
  assert.ok(next.operationToken() === secret);
  const target = {
    endpoint: next.status().baseUrl,
    root: await realpath(dir),
    authContext: { kind: 'direct_device', authorization_context_id: 'test' },
  };
  await assert.rejects(connectDevice({ ...target, credential: randomBytes(32).toString('base64url') }), {
    code: 'CREDENTIAL_INVALID',
  });
  const resumed = await connectDevice({ ...target, credential: secret });
  assert.equal((await resumed.exec(command, plain)).output, 'device-ok');
  await checkStdio(target.endpoint, secret, target.root);
  if (process.platform !== 'win32') assert.equal((await stat(identityDir)).mode & 0o077, 0);
  await next.stop();
  const identity = join(identityDir, 'identity.json');
  const prior = await readFile(identity, 'utf8');
  await writeFile(identity, '{');
  await assert.rejects(startDevice(options));
  assert.equal(await readFile(identity, 'utf8'), '{');
  assert.ok(prior.length > 1);
});

test('HTTPS requires real TLS material and serves a verified device', { timeout: 30_000 }, async (t) => {
  requireCurrentDeviceBinary();
  const dir = await fixture(t);
  const certFile = join(dir, 'cert.pem'),
    keyFile = join(dir, 'key.pem');
  const config = {
    type: 'https',
    port: 0,
    identityDir: join(dir, 'profile'),
    executablePath: bin,
    tls: { certFile, keyFile },
  };
  await assert.rejects(startDevice(config));
  await writeFile(
    join(dir, 'openssl.cnf'),
    `[req]
distinguished_name=dn
[dn]
[ca]
basicConstraints=critical,CA:TRUE
keyUsage=critical,keyCertSign,cRLSign
subjectKeyIdentifier=hash
[leaf]
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=IP:127.0.0.1
`,
  );
  const ssl = (...args) => exec('openssl', args, { cwd: dir });
  await ssl(
    'req',
    '-x509',
    '-newkey',
    'rsa:2048',
    '-nodes',
    '-days',
    '1',
    '-config',
    'openssl.cnf',
    '-extensions',
    'ca',
    '-subj',
    '/CN=test-ca',
    '-keyout',
    'ca.key',
    '-out',
    'ca.pem',
  );
  await ssl(
    'req',
    '-new',
    '-newkey',
    'rsa:2048',
    '-nodes',
    '-config',
    'openssl.cnf',
    '-subj',
    '/CN=localhost',
    '-keyout',
    'key.pem',
    '-out',
    'leaf.csr',
  );
  await ssl(
    'x509',
    '-req',
    '-in',
    'leaf.csr',
    '-CA',
    'ca.pem',
    '-CAkey',
    'ca.key',
    '-CAcreateserial',
    '-days',
    '1',
    '-sha256',
    '-extfile',
    'openssl.cnf',
    '-extensions',
    'leaf',
    '-out',
    'cert.pem',
  );
  await chmod(keyFile, 0o600);
  // The Device reads the certificate as public material no other account may write, and the key as this
  // account's alone (DV-44). On Windows both are access-list facts, and what openssl wrote under the temp
  // folder inherits another account's write, so each list is replaced with this account's alone.
  await restrictToOwner(certFile);
  await restrictToOwner(keyFile);
  const host = await startDevice(config);
  try {
    assert.match(host.status().baseUrl, /^https:/);
    const device = await connectDevice({
      endpoint: host.status().baseUrl,
      credential: host.operationToken(),
      root: dir,
      tlsCaPem: await readFile(join(dir, 'ca.pem'), 'utf8'),
      authContext: { kind: 'direct_device', authorization_context_id: 'tls-test' },
    });
    assert.ok((await device.capabilities()).runtime_instance_id);
    assert.equal((await device.exec(command, plain)).output, 'device-ok');
    assert.ok(!('deviceId' in host.status()));
  } finally {
    await host.stop();
  }
});
