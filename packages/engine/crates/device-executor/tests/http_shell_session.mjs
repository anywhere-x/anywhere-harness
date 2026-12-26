// macOS DV-07, DV-17/18/19, DV-26/28/29/31 and BP-09/12 integration.
// Executed by the macOS-only Rust integration target in stdio_mcp.rs.
// Usage: node http_shell_session.mjs DEVICE_BINARY HTTP_SHELL_FIXTURE_BINARY SDK_INDEX
import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from 'node:fs/promises';
import { request } from 'node:http';
import { createServer } from 'node:https';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

assert.equal(process.platform, 'darwin', 'The HTTP shell fixture uses the verified macOS launcher');
const [deviceBinary, shellFixtureBinary, sdkIndex] = process.argv.slice(2);
assert(deviceBinary && shellFixtureBinary && sdkIndex);
const { connectDevice, connectDeviceRequestClient, deviceHttpDispatch, DEVICE_PROTOCOL_VERSION } =
  await import(pathToFileURL(resolve(sdkIndex)).href);
const temp = await realpath(await mkdtemp(join(tmpdir(), 'rust-device-shell-tls-')));
const base = join(temp, 'work');
const credential = randomBytes(32).toString('base64url');
const digestFile = join(temp, 'fixture.digest');
const deviceId = 'rust-shell-fixture-device';
const privatePath = '/__private_shell_fixture';
const authContext = { kind: 'direct_device', authorization_context_id: 'shell-tls-fixture' };
const children = [];
let proxy;
let upstream;
let baseUrl;
let tlsCaPem;
let loseNextReply = false;
let receivedLostReply;

async function boot(binary, fixture) {
  const args = ['--listen', '127.0.0.1:0', '--device-id', deviceId, '--credential-sha256-file', digestFile];
  const child = spawn(resolve(binary), fixture ? args : ['http', ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
  const closed = once(child, 'close');
  closed.catch(() => {});
  const entry = { child, closed };
  children.push(entry);
  const lines = createInterface({ input: child.stdout });
  try {
    const [line] = await Promise.race([
      once(lines, 'line', { signal: AbortSignal.timeout(15_000) }),
      closed.then(() => { throw new Error('Device exited before listening'); }),
    ]);
    const listening = JSON.parse(line);
    assert.equal(listening.type, 'listening');
    assert.match(listening.address, /^127\.0\.0\.1:\d+$/);
    return { ...entry, address: `http://${listening.address}` };
  } finally { lines.close(); }
}

async function stop(entry) {
  if (entry.child.exitCode === null && entry.child.signalCode === null) entry.child.kill('SIGTERM');
  let timer;
  try {
    return await Promise.race([entry.closed, new Promise((_, reject) => {
      timer = setTimeout(() => {
        if (entry.child.exitCode === null && entry.child.signalCode === null) entry.child.kill('SIGKILL');
        reject(new Error('Fixture Device did not finish during its shutdown budget'));
      }, 15_000);
    })]);
  } finally { clearTimeout(timer); }
}

async function buildProxy() {
  const key = join(temp, 'tls.key'), cert = join(temp, 'ca.pem');
  execFileSync('/usr/bin/openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1', '-subj', '/CN=127.0.0.1',
    '-addext', 'basicConstraints=critical,CA:TRUE', '-addext', 'subjectAltName=IP:127.0.0.1',
    '-keyout', key, '-out', cert], { stdio: 'ignore', timeout: 10_000 });
  const certificate = await readFile(cert);
  tlsCaPem = certificate.toString();
  proxy = createServer({ key: await readFile(key), cert: certificate, minVersion: 'TLSv1.2' }, (incoming, outgoing) => {
    const target = new URL(incoming.url, upstream.address);
    const headers = { ...incoming.headers, host: target.host, connection: 'close' };
    const loseReply = loseNextReply && incoming.method === 'POST' && incoming.url === privatePath + '/v1/device';
    if (loseReply) loseNextReply = false;
    const forwarded = request(target, { method: incoming.method, headers }, response => {
      if (loseReply) {
        const body = [];
        response.on('data', chunk => body.push(chunk));
        response.on('end', () => {
          receivedLostReply = JSON.parse(Buffer.concat(body).toString());
          outgoing.destroy();
        });
      } else {
        outgoing.writeHead(response.statusCode, response.headers);
        response.pipe(outgoing);
      }
    });
    forwarded.on('error', () => {
      if (!outgoing.headersSent) outgoing.statusCode = 502;
      outgoing.end();
    });
    outgoing.on('close', () => forwarded.destroy());
    incoming.pipe(forwarded);
  });
  proxy.listen(0, '127.0.0.1');
  await once(proxy, 'listening');
  baseUrl = `https://127.0.0.1:${proxy.address().port}`;
}

async function until(probe) {
  const deadline = performance.now() + 8_000;
  while (performance.now() < deadline) {
    const value = await probe();
    if (value !== undefined && value !== false) return value;
    await delay(25);
  }
  throw new Error('Fixture observation did not reach its expected state');
}

function options(endpoint) {
  return { endpoint, credential, tlsCaPem, timeoutMs: 40_000 };
}

function gate(name) {
  return `i=0; while [ ! -f ${name} ] && [ "$i" -lt 350 ]; do /bin/sleep .03; i=$((i+1)); done; test -f ${name} || exit 29; `;
}

const policy = { apply_sandbox: true, outside_sandbox: false, sandbox_paths: { writable: ['.'] } };
const commandParams = command => ({ root: base, cwd: base, command, policy });
const execParams = (command, timeout_ms, background_on_budget = false) => ({ ...commandParams(command), timeout_ms, background_on_budget, max_output_bytes: 1024 });
const logParams = (process_id, offset, wait_ms = 0) => ({ process_id, offset, max_bytes: 128, wait_ms, follow: false });
const logText = result => Buffer.from(result.data_b64, 'base64').toString();
const read = name => readFile(join(base, name), 'utf8');
async function readWhenExists(name) {
  try { return await read(name); }
  catch (error) { if (error.code !== 'ENOENT') throw error; }
}

function known(response, prepared) {
  assert.equal(response.device_id, deviceId);
  assert.equal(response.runtime_instance_id, prepared.request.runtime_instance_id);
  assert.equal(response.request_id, prepared.request.request_id);
  assert.equal(response.operation, prepared.request.operation);
  assert.equal(response.request_fingerprint, prepared.fingerprint);
  assert.equal(response.state, 'completed', JSON.stringify(response));
  assert.equal(response.result_certainty, 'known');
  return response.result;
}

function rejected(response, code) {
  assert.equal(response.state, 'rejected', JSON.stringify(response));
  assert.equal(response.result_certainty, 'not_executed');
  assert.equal(response.error.code, code);
  assert.equal(Object.hasOwn(response, 'result'), false);
}

const prepare = (client, operation, params, extra = {}) => client.prepare(operation, params, { requestId: randomUUID(), ...extra });
async function perform(client, operation, params) {
  const planned = await prepare(client, operation, params);
  return known(await client.send(planned), planned);
}
async function deny(client, operation, params, code) {
  rejected(await client.send(await prepare(client, operation, params)), code);
}
async function bind(endpoint) {
  return connectDevice({ ...options(endpoint), stableDeviceId: deviceId, authContext, root: base });
}
async function bindRaw(endpoint) {
  return connectDeviceRequestClient({ ...options(endpoint), expectedStableDeviceId: deviceId, authorizationContext: authContext });
}

try {
  await mkdir(base);
  await writeFile(digestFile, createHash('sha256').update(credential).digest('hex'), { mode: 0o600 });
  const release = await boot(deviceBinary, false);
  upstream = release;
  await buildProxy();
  const privateUrl = baseUrl + privatePath;
  const published = await bind(baseUrl);
  assert.equal(Object.hasOwn(published.verifiedCapabilities, 'kind'), false);
  assert.equal((await published.exec('printf ready', { apply_sandbox: false, outside_sandbox: false })).output, 'ready');
  await assert.rejects(bindRaw(privateUrl), { status: 404 });
  assert.equal(await readWhenExists('unexpected'), undefined);
  assert.deepEqual(await stop(release), [0, null]);

  const first = await boot(shellFixtureBinary, true);
  upstream = first;
  const client = await bind(privateUrl);
  const raw = await bindRaw(privateUrl);
  const direct = deviceHttpDispatch(options(privateUrl));
  const runtimeA = raw.pinnedRuntimeInstanceId;
  // Pairing is by the protocol version (DV-26): the capabilities state it and name no digest.
  assert.equal(client.verifiedCapabilities.protocol_version, DEVICE_PROTOCOL_VERSION);
  assert.equal(client.verifiedCapabilities.contract_digest, undefined);
  assert.equal(Object.hasOwn(client.verifiedCapabilities, 'kind'), false);
  assert(!Object.hasOwn(client.verifiedCapabilities, 'extensions'));
  const publicFacts = (await bind(baseUrl)).verifiedCapabilities;
  assert.equal(Object.hasOwn(publicFacts, 'kind'), false);
  assert(!Object.hasOwn(publicFacts, 'extensions'));
  const canonical = await bindRaw(baseUrl);
  await deny(canonical, 'exec', execParams('printf bad > unexpected', 2000), 'DEVICE_UNSUPPORTED');
  await assert.rejects(connectDevice({ ...options(privateUrl), credential: 'wrong-synthetic-token', authContext, root: base }), { code: 'CREDENTIAL_INVALID' });
  await assert.rejects(connectDevice({ ...options(privateUrl), tlsCaPem: undefined, authContext, root: base }), { code: 'DEVICE_TLS_VERIFICATION_FAILED' });

  const observationKey = randomBytes(32).toString('hex');
  const observed = await prepare(raw, 'exec', {
    ...execParams(`printf 'first\n'; ${gate('foreground-one')} printf 'second\npause\n' >&2; ${gate('foreground-two')} printf 'final\n'`, 30_000),
    output_observation_key: observationKey,
  });
  let execSettled = false;
  const observedReceipt = raw.send(observed).then(
    response => { execSettled = true; return { response }; },
    error => { execSettled = true; return { error }; },
  );
  const observeParams = (offset, key = observationKey) => ({
    original_request_id: observed.request.request_id, output_observation_key: key,
    offset, max_bytes: 128, wait_ms: 500,
  });
  const firstChunk = await until(async () => {
    const chunk = await perform(raw, 'exec.log', observeParams(0));
    if (chunk.data_b64) return chunk;
  });
  assert.equal(logText(firstChunk), 'first\n');
  assert.equal(firstChunk.base_offset, 0);
  assert.equal(firstChunk.next_offset, 6);
  const sibling = await connectDeviceRequestClient({ ...options(privateUrl), expectedStableDeviceId: deviceId,
    authorizationContext: { ...authContext, authorization_context_id: 'another-shell-observer' } });
  for (const view of [
    await perform(sibling, 'exec.log', observeParams(0)),
    await perform(raw, 'exec.log', observeParams(0, randomBytes(32).toString('hex'))),
  ]) {
    assert.equal(view.status, 'unavailable');
    assert.equal(view.data_b64, '');
  }
  assert.equal(execSettled, false);
  await writeFile(join(base, 'foreground-one'), '');
  let secondOutput = '';
  let cursor = firstChunk.next_offset;
  await until(async () => {
    const chunk = await perform(raw, 'exec.log', observeParams(cursor));
    assert.equal(chunk.base_offset, cursor);
    secondOutput += logText(chunk);
    cursor = chunk.next_offset;
    return secondOutput.includes('pause\n');
  });
  assert.equal(secondOutput, 'second\npause\n');
  assert.equal(execSettled, false);
  await writeFile(join(base, 'foreground-two'), '');
  const settled = await observedReceipt;
  if (settled.error) throw settled.error;
  const result = known(settled.response, observed);
  assert.equal(result.output, 'first\nsecond\npause\nfinal\n');
  assert.equal(result.backgrounded, false);
  assert(!Object.hasOwn(result, 'output_observation_key'));

  const foreground = await client.exec('test ! -t 0 && ! IFS= read -r input || exit 38; ! (printf blocked > ../outside) 2>/dev/null || exit 39; printf %s "$FIXTURE_LITERAL"; printf "|stderr" >&2; exit 7', {
    timeoutMs: 5000, maxOutputBytes: 128, cwd: '.', ...policy, env: { FIXTURE_LITERAL: '中文 $literal `argument`' },
  });
  assert.deepEqual(foreground, { outcome: 'failed', output: '中文 $literal `argument`|stderr', exit_code: 7,
    truncated: false, timed_out: false, backgrounded: false });
  const timeout = await client.exec('exec /bin/sleep 8', { timeoutMs: 180, ...policy });
  assert.equal(timeout.outcome, 'failed');
  assert.equal(timeout.timed_out, true);
  assert.equal(timeout.backgrounded, false);
  assert.equal(timeout.exit_code, 137);

  const authorizationProbe = await prepare(raw, 'exec', execParams('printf bad > unexpected', 5000));
  const forged = { ...authorizationProbe.request, admission_sample_id: 'invalid-fixture-sample' };
  rejected(await direct(forged), 'ADMISSION_CLOCK_UNVERIFIABLE');
  const expired = { ...authorizationProbe.request, admission_deadline_at: new Date(Date.parse(authorizationProbe.request.admission_deadline_at) - 29_900).toISOString() };
  assert.equal(typeof expired.admission_deadline_at, 'string');
  await delay(140); // Time passing is the scenario being exercised.
  rejected(await direct(expired), 'REQUEST_EXPIRED');
  const malformed = await prepare(raw, 'exec', { ...execParams('printf bad > unexpected', 2000), command: 'printf x\0' });
  rejected(await raw.send(malformed), 'INVALID_ARGUMENT');
  assert.equal(await readWhenExists('unexpected'), undefined);

  const budget = await prepare(raw, 'exec', execParams(
    `printf '%s\\n' "$$" >> promoted-pid; printf before; ${gate('go')} printf '%s\\n' "$$" > final-pid; printf after >&2; exit 7`,
    650, true));
  const promotion = known(await raw.send(budget), budget);
  assert.equal(promotion.outcome, 'backgrounded');
  assert.equal(promotion.reason, 'budget');
  assert.equal(promotion.timed_out, false);
  assert.equal(promotion.output, 'before');
  assert.equal(promotion.exit_code, null);
  assert.equal(await readFile(promotion.log_path, 'utf8'), 'before');
  const processId = promotion.process_id;
  const initial = await perform(raw, 'process.log', logParams(processId, 0));
  assert.equal(initial.exited, false);
  assert.equal(logText(initial), 'before');
  assert.equal(initial.next_offset, 6);
  const watch = await prepare(raw, 'process.log', logParams(processId, 6, 6000));
  const pending = raw.send(watch);
  const view = await perform(raw, 'process.status', { process_id: processId });
  assert.equal(view.state, 'running');
  assert.equal(typeof view.started_at, 'number');
  await client.files.write('go', new Uint8Array());
  const last = known(await pending, watch);
  assert.equal(logText(last), 'after');
  assert.equal(last.next_offset, 11);
  const ended = await perform(raw, 'process.wait', { process_id: processId });
  assert.equal(ended.exit_code, 7);
  assert.equal(ended.terminated, false);
  assert.equal(ended.started_at, view.started_at);
  assert(ended.duration_ms >= 650);
  assert.equal(await read('promoted-pid'), await read('final-pid'));
  const eof = await perform(raw, 'process.log', logParams(processId, 11));
  assert.equal(eof.exited, true);
  assert.equal(eof.log_complete, true);
  assert.equal(await readFile(promotion.log_path, 'utf8'), 'beforeafter');

  await deny(raw, 'mcp.open', { root: base, cwd: base, owner: 'fixture-owner', name: 'fixture-mcp', command: ['/usr/bin/true'], env: {} }, 'DEVICE_UNSUPPORTED');
  await deny(raw, 'terminal.open', { root: base, cwd: base, cols: 80, rows: 24, policy }, 'DEVICE_UNSUPPORTED');
  const yielding = await prepare(raw, 'exec', execParams(
    `printf '%s\\n' "$$" > yield-pid; ${gate('yield-go')} printf '%s\\n' "$$" > yield-final-pid; exit 9`, 15_000, true));
  const running = raw.send(yielding).then(response => ({ response }), error => ({ error }));
  await until(() => readWhenExists('yield-pid'));
  const target = { original_request_id: yielding.request.request_id, request_fingerprint: yielding.fingerprint, yield_grace_ms: 0 };
  await deny(raw, 'exec.yield', { ...target, request_fingerprint: '0'.repeat(64) }, 'REQUEST_CONFLICT');
  assert.deepEqual(await perform(raw, 'exec.yield', target), {
    original_request_id: target.original_request_id, requested_reason: 'inbox', status: 'yield_requested',
  });
  const reply = await running;
  assert.ifError(reply.error);
  const yielded = known(reply.response, yielding);
  assert.equal(yielded.outcome, 'backgrounded');
  assert.equal(yielded.reason, 'inbox');
  assert.equal((await perform(raw, 'process.status', { process_id: yielded.process_id })).state, 'running');
  await client.files.write('yield-go', new Uint8Array());
  assert.equal((await perform(raw, 'process.wait', { process_id: yielded.process_id })).exit_code, 9);
  assert.equal(await read('yield-pid'), await read('yield-final-pid'));
  assert.equal((await perform(raw, 'exec.yield', target)).status, 'not_found');
  await deny(raw, 'process.log', { ...logParams(processId, 0), follow: true }, 'DEVICE_UNSUPPORTED');

  const started = await perform(raw, 'exec', execParams('exec /bin/sleep 10', 15, true));
  const toStop = { process_id: started.process_id };
  const waitReady = await prepare(raw, 'process.wait', toStop);
  const logReady = await prepare(raw, 'process.log', logParams(started.process_id, 0, 9000));
  const observations = Promise.all([raw.send(waitReady), raw.send(logReady)]);
  const capacityCheck = await prepare(raw, 'process.log', logParams(started.process_id, 0));
  await until(async () => (await raw.send(capacityCheck)).error?.code === 'RESOURCE_EXHAUSTED');
  const stopped = await perform(raw, 'process.terminate', toStop);
  assert.equal(stopped.status, 'stopped');
  assert.equal(stopped.terminated, true);
  assert.equal(stopped.exit_code, 137);
  const [waited, tail] = await observations;
  assert.equal(known(waited, waitReady).exit_code, 137);
  assert.equal(known(tail, logReady).exited, true);

  const lost = await prepare(raw, 'exec', execParams("printf '%s\\n' once >> lost-receipt; printf complete", 5000));
  loseNextReply = true;
  await assert.rejects(raw.send(lost), { dispatch_stage: 'sent', result_certainty: 'unknown' });
  assert.equal(known(receivedLostReply, lost).output, 'complete');
  assert.equal(await read('lost-receipt'), 'once\n');

  const detach = await prepare(raw, 'exec', execParams(`printf running > disconnected; ${gate('release')} printf reached-end > completed-after-close`, 15_000));
  const abort = new AbortController();
  const detached = assert.rejects(raw.send(detach, { signal: abort.signal }), { dispatch_stage: 'sent', result_certainty: 'unknown' });
  await until(() => readWhenExists('disconnected'));
  abort.abort();
  await detached;
  await client.files.write('release', new Uint8Array());
  assert.equal(await until(() => readWhenExists('completed-after-close')), 'reached-end');

  const runningDuringRotation = await perform(raw, 'exec', execParams("printf '%s\\n' \"$$\" > closing-pid; exec /bin/sleep 10", 650, true));
  assert.equal(runningDuringRotation.outcome, 'backgrounded');
  const childPid = Number((await read('closing-pid')).trim());
  assert(Number.isSafeInteger(childPid) && childPid > 1);
  const staleStop = await prepare(raw, 'process.terminate', { process_id: runningDuringRotation.process_id });
  const foregroundDuringClose = await prepare(raw, 'exec', execParams("printf '%s\\n' \"$$\" > foreground-pid; exec /bin/sleep 10", 15_000));
  const closeReceipt = assert.rejects(raw.send(foregroundDuringClose), { dispatch_stage: 'sent', result_certainty: 'unknown' });
  const foregroundPid = Number((await until(() => readWhenExists('foreground-pid'))).trim());
  assert(Number.isSafeInteger(foregroundPid) && foregroundPid > 1);
  const second = await boot(shellFixtureBinary, true);
  upstream = second;
  const replacement = await bindRaw(privateUrl);
  assert.notEqual(replacement.pinnedRuntimeInstanceId, runtimeA);
  const stale = await direct(staleStop.request);
  assert.equal(stale.device_id, deviceId);
  assert.equal(stale.runtime_instance_id, replacement.pinnedRuntimeInstanceId);
  assert.equal(stale.request_fingerprint, staleStop.fingerprint);
  rejected(stale, 'RUNTIME_INSTANCE_MISMATCH');
  await assert.rejects(prepare(raw, 'process.wait', { process_id: runningDuringRotation.process_id }), {
    code: 'RUNTIME_INSTANCE_MISMATCH', dispatch_stage: 'not_sent', result_certainty: 'not_executed',
  });
  await deny(replacement, 'process.status', { process_id: runningDuringRotation.process_id, original_device_id: deviceId,
    original_runtime_instance_id: runtimeA }, 'RUNTIME_INSTANCE_MISMATCH');
  await deny(replacement, 'process.terminate', { process_id: runningDuringRotation.process_id }, 'PROCESS_NOT_FOUND');
  assert.doesNotThrow(() => process.kill(childPid, 0));
  assert.deepEqual(await stop(first), [0, null]);
  await closeReceipt;
  for (const originalPid of [childPid, foregroundPid]) {
    await until(() => {
      try { process.kill(originalPid, 0); return false; }
      catch (error) { if (error.code === 'ESRCH') return true; throw error; }
    });
  }
  assert.equal((await perform(replacement, 'exec', execParams('printf replacement', 3000))).output, 'replacement');
  assert.deepEqual(await stop(second), [0, null]);
  console.log(`Rust HTTP private Shell and process session passed via SDK HTTPS (${process.platform} ${process.arch}, protocol ${DEVICE_PROTOCOL_VERSION})`);
} finally {
  if (proxy) {
    proxy.closeAllConnections();
    await new Promise(resolveClose => proxy.close(resolveClose));
  }
  await Promise.all(children.map(stop));
  await rm(temp, { recursive: true, force: true });
}
