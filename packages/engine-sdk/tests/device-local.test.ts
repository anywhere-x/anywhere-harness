/* @proves DV-28 DV-30 DV-34 EX-04 */
// @scenario private-ipc-capacity-recovery@25651b9e55fe8d4b
import assert from 'node:assert/strict';
import { ChildProcess, spawn, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from 'node:fs/promises';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { PassThrough, Writable } from 'node:stream';
import test, { type TestContext } from 'node:test';
import { connectLocalDevice, DEVICE_PROTOCOL_VERSION, FileWriteError, type Device, type LocalDeviceReady } from '../dist/index.js';
import { loadLocalFramePairing, localFramePairing, LocalIpcChannel, localAuthIdentity } from '../dist/device-local-ipc.js';
import { LocalDevice } from '../dist/device-local.js';

// The private frame's own pairing value, read from the device-protocol manifest the generator
// publishes. Pairing is decided by this version alone; the manifest names no digest.
const frameManifest = JSON.parse(readFileSync(
  new URL(import.meta.resolve('@anywhere-x/device-protocol/contracts/manifest.json')), 'utf8')) as {
    protocol_version: number; local_ipc_version: number };
const frameProtocolVersion = frameManifest.protocol_version;
const frameVersion = frameManifest.local_ipc_version;
// The version the SDK actually implements. It is a literal in the source precisely so a
// regenerated manifest cannot move it.
const IMPLEMENTED_FRAME_VERSION = 1;

const context = { kind: 'direct_device', authorization_context_id: 'sdk-local-test' } as const;
const agentContext = { kind: 'agent_session', product_id: 'product-fixture', product_auth_version: '3',
  product_key_version: '2', session_id: 'session-fixture', agent_id: 'agent-fixture' } as const;
const deviceId = 'sdk-local-test-device';
const frameBytes = 32 * 1024 * 1024;
const ready = {
  type: 'ready', ipc_version: frameVersion, protocol_version: frameProtocolVersion,
  runtime_instance_id: 'fixture-instance', runtime_version: '0.1.0', os: 'posix', arch: 'fixture',
  sandbox: 'none', sandbox_reason: 'fixture has no command sandbox',
  request_dedupe: false, file_stat_hash: false, file_create_new: true, file_append: true,
  max_frame_bytes: frameBytes, max_file_bytes: 16 * 1024 * 1024, max_file_write_bytes: 20 * 1024 * 1024,
  // The contract's `directories`: each resolved name carries its stable path.
  directories: { home: '/fixture/home', tmp: '/fixture/tmp' },
};
// The identity a direct channel caller supplies when it is not driven through LocalDevice.
const identity = localAuthIdentity(context);
const windows = process.platform === 'win32';
const sleepCommand = windows ? 'Start-Sleep -Seconds 30' : 'exec /bin/sleep 30';

async function connectScriptedLocal(t: TestContext, script: string, root: string, bound = true): Promise<LocalDevice> {
  const child = spawn(process.execPath, [script], { stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true });
  const closed = new Promise<void>(resolve => child.once('close', () => resolve()));
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    await closed;
  });
  const channel = await LocalIpcChannel.connect(child, {
    deviceId, readyTimeoutMs: 10_000, timeoutMs: 10_000, pairing: localFramePairing(),
  });
  return Reflect.construct(LocalDevice, [channel, root, bound ? context : undefined, bound ? identity : undefined]);
}

function peer(t: TestContext, behavior: string, handshake = 'send(ready);', onEof = '') {
  const child = spawn(process.execPath, ['--input-type=module', '--eval', `
    const ready = ${JSON.stringify(ready)};
    function raw(body) {
      const bytes = Buffer.from(body);
      const header = Buffer.alloc(4);
      header.writeUInt32BE(bytes.length);
      process.stdout.write(header.subarray(0, 2));
      process.stdout.write(header.subarray(2));
      process.stdout.write(bytes);
    }
    function send(value) { raw(JSON.stringify(value)); }
    ${handshake}
    let pending = Buffer.alloc(0);
    process.stdin.on('data', chunk => {
      pending = Buffer.concat([pending, chunk]);
      while (pending.length >= 4) {
        const size = pending.readUInt32BE();
        if (pending.length < size + 4) return;
        const request = JSON.parse(pending.subarray(4, size + 4));
        pending = pending.subarray(size + 4);
        const { runtime_instance_id, request_id, operation } = request;
        ${behavior}
      }
    });
    process.stdin.on('end', () => { ${onEof} });
  `], { stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true });
  const closed = new Promise<void>(finish => child.once('close', () => finish()));
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    await closed;
  });
  const connect = (signal?: AbortSignal) => LocalIpcChannel.connect(child, {
    deviceId, readyTimeoutMs: 10_000, timeoutMs: 10_000, signal, pairing: localFramePairing(),
  });
  return { child, closed, connect };
}

const confirmation = `send({ runtime_instance_id, request_id, operation,
  state: 'completed', result_certainty: 'known', result: { request_id } });`;
const writeParams = { root: '/test', path: 'target', data_b64: 'YQ==', create_new: true };
const acceptResult = (result: unknown) => result;
const unsupported = { code: 'DEVICE_UNSUPPORTED' };

function writeFailure(stage: 'not_sent' | 'sent', certainty: 'not_executed' | 'unknown', request: string, code: string) {
  return (error: unknown) => {
    assert(error instanceof FileWriteError);
    assert.equal(error.code, code);
    assert.equal(error.dispatch_stage, stage);
    assert.equal(error.result_certainty, certainty);
    assert.equal(error.request_id, request);
    assert.equal(error.device_id, deviceId);
    assert.equal(error.runtime_instance_id, ready.runtime_instance_id);
    assert.equal(error.retryable, false);
    return true;
  };
}

const rustRoot = resolve(import.meta.dirname, '../../engine');
const binary = process.env.ANYWHERE_TEST_DEVICE_BIN
  ? resolve(process.env.ANYWHERE_TEST_DEVICE_BIN)
  : resolve(rustRoot, process.env.CARGO_TARGET_DIR ?? 'target', 'debug',
    process.platform === 'win32' ? 'anywhere-device.exe' : 'anywhere-device');

// These cases talk to the real Device binary, which must be built in the same batch as
// this SDK: `ipc_version` is a pairing switch, not a capability, so a Device of another
// version is refused at the handshake rather than downgraded. A merged build must therefore
// present a peer of the implemented version, and this suite fails -- never skips -- when the
// binary under test is not one. The synthetic cases already prove that refusal; here a stale
// binary is a real misconfiguration, so it stops the run instead of quietly reporting nothing.
const devicePairing = ((): { synchronized: boolean; detail: string } => {
  let probe;
  try {
    probe = spawnSync(binary, ['local-ipc'], {
      input: '', encoding: 'buffer', timeout: 5_000, windowsHide: true,
    });
  } catch (error) {
    return { synchronized: false, detail: error instanceof Error ? error.message : 'probe failed' };
  }
  const out = probe.stdout as Buffer | undefined;
  if (!out || out.length < 4) return { synchronized: false, detail: 'device did not announce a ready frame' };
  try {
    const size = out.readUInt32BE(0);
    const frame = JSON.parse(out.subarray(4, 4 + size).toString('utf8')) as Record<string, unknown>;
    const ok = frame.ipc_version === frameVersion && frame.protocol_version === frameProtocolVersion;
    return { synchronized: ok,
      detail: `device ipc_version=${String(frame.ipc_version)} protocol_version=${String(frame.protocol_version)}` };
  } catch (error) {
    return { synchronized: false, detail: error instanceof Error ? error.message : 'unreadable ready frame' };
  }
})();
function requireSynchronizedDevice(): void {
  if (!devicePairing.synchronized) {
    assert.fail(`this SDK frames ipc_version ${frameVersion} / protocol_version ${frameProtocolVersion}, but the Device binary at `
      + `${binary} reports ${devicePairing.detail}; the real-device suite needs a Device of that version, not a skip`);
  }
}

test('one native Local binding serves files and commands', { timeout: 25_000 }, async t => {
  requireSynchronizedDevice();
  const root = await realpath(await mkdtemp(join(tmpdir(), 'sdk-local-execution-device-')));
  t.after(() => rm(root, { force: true, recursive: true }));
  await writeFile(join(root, 'fixture'), 'readable');
  const device = await connectLocalDevice({ executablePath: binary, deviceId, root, authContext: context });
  t.after(() => device.close());
  const facts = await device.localCapabilities();
  assert.equal((await device.files.stat('fixture')).exists, true);
  const command = process.platform === 'win32'
    ? "Get-Content -Raw -LiteralPath fixture"
    : "/bin/cat fixture";
  const result = await device.exec(command);
  assert.equal(result.exit_code, 0);
  assert.equal(result.output.trim(), 'readable');
  assert.equal((await device.localCapabilities()).runtime_instance_id, facts.runtime_instance_id);
});

test('SDK Device uses Rust for stat, bounded reads, publish and atomic create-new', { timeout: 25_000 }, async t => {
  requireSynchronizedDevice();
  const root = await mkdtemp(join(tmpdir(), 'sdk-local-device-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const connected = await connectLocalDevice({ executablePath: binary, root, deviceId });
  t.after(() => connected.close());
  const runtime = await connected.localCapabilities();
  await assert.rejects(connected.files.stat('missing'), { code: 'INVALID_ARGUMENT' });
  // Pairing is by version alone: the ready frame carries both versions and no digest of either contract.
  assert.equal(runtime.ipc_version, frameVersion);
  assert.equal(runtime.protocol_version, DEVICE_PROTOCOL_VERSION);
  for (const digest of ['contract_digest', 'local_frame_digest']) {
    assert.equal(Object.hasOwn(runtime, digest), false, `the ready frame must not carry ${digest}`);
  }
  assert.equal(runtime.device_id, deviceId);
  assert.equal(runtime.request_dedupe, false);
  assert.equal(runtime.file_create_new, true);
  assert(!Object.hasOwn(runtime, "operations"));
  const native: Device = connected.withContext(context).withRoot(root);
  assert.deepEqual(await native.capabilities(), runtime);
  assert.equal((await native.files.stat('missing')).exists, false);
  assert.equal((await native.files.stat('.')).type, 'dir');
  assert.equal((await native.files.stat('missing', { withHash: false })).exists, false);
  if (runtime.file_stat_hash) {
    assert.equal((await native.files.stat('missing', { withHash: true })).exists, false);
  } else {
    await assert.rejects(native.files.stat('missing', { withHash: true }), unsupported);
  }
  assert.equal('readSnapshot' in native.files, false);

  const file = '字节.bin';
  const first = Uint8Array.of(0, 255, 16, 32, 128);
  const created = await native.files.write(file, first, { createNew: true, requestId: 'new-file' });
  assert.equal(created.request_id, 'new-file');
  assert.equal(created.device_id, deviceId);
  assert.equal(created.runtime_instance_id, runtime.runtime_instance_id);
  assert.equal(created.content_hash, createHash('sha256').update(first).digest('hex'));
  assert.equal((await native.files.stat(file)).size, first.length);
  if (runtime.file_stat_hash) {
    assert.equal((await native.files.stat(file, { withHash: true })).content_hash, created.content_hash);
  }
  assert.deepEqual(await native.files.read(file, { offset: 1, length: 2 }), { bytes: Uint8Array.of(255, 16), size: 5 });
  assert.deepEqual(await native.files.read(file, { offset: 7 }), { bytes: new Uint8Array(), size: 5 });
  await assert.rejects(native.files.write(file, new Uint8Array(), { createNew: true, requestId: 'occupied' }), {
    code: 'FILE_CONFLICT', dispatch_stage: 'sent', result_certainty: 'not_executed', retryable: false,
  });
  const obsolete = { expectedHash: '', requestId: 'obsolete' };
  await assert.rejects(native.files.write(file, new Uint8Array(), obsolete), {
    code: 'INVALID_ARGUMENT', dispatch_stage: 'not_sent', result_certainty: 'not_executed', retryable: false,
  });
  assert.deepEqual((await native.files.read(file)).bytes, first);
  await native.files.write(file, Uint8Array.of(47), { createNew: false });
  await native.files.write(file, Uint8Array.of(41));
  assert.deepEqual(await readFile(join(root, file)), Buffer.from([41]));
  await connected.close();
  await assert.rejects(native.files.stat(file), { code: 'DEVICE_UNAVAILABLE' });
  const explicit = await connectLocalDevice({ executablePath: binary, root, deviceId, authContext: context });
  try {
    assert.notEqual((await explicit.localCapabilities()).runtime_instance_id, runtime.runtime_instance_id);
  } finally { await explicit.close(); }
});

test('independent Rust Devices share the exclusive-create decision', { timeout: 25_000 }, async t => {
  requireSynchronizedDevice();
  const root = await mkdtemp(join(tmpdir(), 'sdk-device-create-race-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const options = { executablePath: binary, root, deviceId, authContext: context };
  const first = await connectLocalDevice(options);
  t.after(() => first.close());
  const second = await connectLocalDevice(options);
  t.after(() => second.close());
  const [a, b] = await Promise.all([first.localCapabilities(), second.localCapabilities()]);
  assert.notEqual(a.runtime_instance_id, b.runtime_instance_id);
  const candidates = [Buffer.from('first writer'), Buffer.from('second writer')];
  const writes = await Promise.allSettled([first, second].map((device, index) =>
    device.files.write('target', candidates[index], { createNew: true })));
  const winner = writes.findIndex(result => result.status === 'fulfilled');
  assert(winner >= 0);
  assert.equal(writes.filter(result => result.status === 'fulfilled').length, 1);
  const conflict = writes[1 - winner];
  assert.equal(conflict.status, 'rejected');
  assert.equal(conflict.reason.code, 'FILE_CONFLICT');
  assert.equal(conflict.reason.result_certainty, 'not_executed');
  assert.deepEqual(await readFile(join(root, 'target')), candidates[winner]);
});

test('Local file paths use the Device account and root only resolves relative paths', { timeout: 25_000 }, async t => {
  requireSynchronizedDevice();
  const root = await mkdtemp(join(tmpdir(), 'sdk-local-os-paths-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const work = join(root, 'work');
  await mkdir(work);
  const local = await connectLocalDevice({ executablePath: binary, root: work, deviceId, authContext: context });
  t.after(() => local.close());
  const outside = join(root, 'outside');
  await local.files.write(outside, Buffer.from('absolute'), { createNew: true });
  assert.equal(Buffer.from((await local.files.read(outside)).bytes).toString(), 'absolute');
  assert.equal(Buffer.from((await local.files.read('outside', { root })).bytes).toString(), 'absolute');
  assert.equal((await local.files.stat('outside')).exists, false);
});

test('Local Device writes up to 20 MiB and reads it in ranges of at most 16 MiB', { timeout: 25_000 }, async t => {
  requireSynchronizedDevice();
  const root = await mkdtemp(join(tmpdir(), 'sdk-local-write-limit-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const local = await connectLocalDevice({ executablePath: binary, root, deviceId, authContext: context });
  t.after(() => local.close());
  const { max_file_bytes: readLimit, max_file_write_bytes: writeLimit } = await local.localCapabilities();
  assert.equal(readLimit, 16 * 1024 * 1024);
  assert.equal(writeLimit, 20 * 1024 * 1024);
  await assert.rejects(local.files.write('oversize', Buffer.alloc(writeLimit + 1), { createNew: true }), {
    code: 'RESOURCE_EXHAUSTED', dispatch_stage: 'not_sent', result_certainty: 'not_executed',
  });
  assert.equal((await local.files.stat('oversize')).exists, false);
  const bytes = Buffer.alloc(writeLimit, 0x37);
  assert.equal((await local.files.write('at-limit', bytes, { createNew: true })).size, writeLimit);
  const first = await local.files.read('at-limit', { length: writeLimit });
  const tail = await local.files.read('at-limit', { offset: readLimit });
  assert.equal(first.size, writeLimit);
  assert.equal(first.bytes.length, readLimit);
  assert.equal(tail.size, writeLimit);
  assert.equal(tail.bytes.length, writeLimit - readLimit);
  assert.equal(createHash('sha256').update(first.bytes).update(tail.bytes).digest('hex'),
    createHash('sha256').update(bytes).digest('hex'));
});

test('SDK Device performs directory mutations and collects more than one Rust directory page', { timeout: 25_000 }, async t => {
  requireSynchronizedDevice();
  const root = await mkdtemp(join(tmpdir(), 'sdk-local-paged-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const local = await connectLocalDevice({ executablePath: binary, root, deviceId, authContext: context });
  t.after(() => local.close());
  const supportsMove = process.platform === 'darwin' || process.platform === 'linux' || windows;
  assert.deepEqual(await local.files.mkdir('pages'), { ok: true });
  const directory = local.withRoot(join(root, 'pages'));
  assert.deepEqual(await directory.files.list('.'), { entries: [] });
  const names = Array.from({ length: 262 }, (_, i) => `entry-${i.toString().padStart(3, '0')}`);
  for (const name of names) await writeFile(join(directory.root, name), name);
  const listed = await directory.files.list('.');
  assert.deepEqual(listed.entries.map(entry => entry.name).sort(), names);
  if (supportsMove) {
    assert.deepEqual(await directory.files.move(names[0], 'moved'), { ok: true });
    assert.equal(await readFile(join(directory.root, 'moved'), 'utf8'), names[0]);
    await assert.rejects(directory.files.move('moved', names[1]), { code: 'PATH_EXISTS' });
    assert.equal(await readFile(join(directory.root, names[1]), 'utf8'), names[1]);
    assert.deepEqual(await directory.files.move('moved', names[1], { overwrite: true }), { ok: true });
    assert.equal(await readFile(join(directory.root, names[1]), 'utf8'), names[0]);
  } else {
    await assert.rejects(directory.files.move(names[0], 'moved'), unsupported);
  }
  assert.deepEqual(await directory.files.delete(names[1]), { deleted: true });
  assert.deepEqual(await directory.files.delete(names[1]), { deleted: false });
});

async function observeUntil<T>(observe: () => Promise<T | undefined>): Promise<T> {
  const deadline = performance.now() + 10_000;
  do {
    const value = await observe();
    if (value !== undefined) return value;
    await new Promise<void>(resolve => setTimeout(resolve, 20));
  } while (performance.now() < deadline);
  assert.fail('Local Device condition was not observed');
}

function commandPid(root: string, name: string): Promise<number> {
  return observeUntil(async () => {
    let contents: string;
    try { contents = await readFile(join(root, name), 'utf8'); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') return;
      throw error;
    }
    return /^[1-9][0-9]*$/.test(contents) ? Number(contents) : undefined;
  });
}

test('Rust exec applies a requested command sandbox and reports its own execution timeout', { timeout: 25_000 }, async t => {
  requireSynchronizedDevice();
  const root = await mkdtemp(join(tmpdir(), 'sdk-local-exec-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const local = await connectLocalDevice({ executablePath: binary, root, deviceId, authContext: context, timeoutMs: 20 });
  t.after(() => local.close());
  const ready = await local.localCapabilities();
  if (!ready.shell) {
    await assert.rejects(local.exec('printf unused'), unsupported);
    return;
  }
  const envCommand = windows ? '[Console]::Write($env:SDK_LOCAL_FIXTURE)' : 'printf \'%s\' "$SDK_LOCAL_FIXTURE"';
  assert.deepEqual(await local.exec(envCommand, { cwd: '.', env: { SDK_LOCAL_FIXTURE: 'literal $value' } }),
    { output: 'literal $value', exit_code: 0, truncated: false, timed_out: false });
  const result = await local.exec(sleepCommand, { timeoutMs: 100 });
  assert.equal(result.timed_out, true);
  assert.notEqual(result.exit_code, 0);
  if (windows) {
    // The 20 ms default above proves exec uses its own deadline. Native
    // mechanism discovery starts a separate probe with the normal IPC budget.
    const sandbox = await connectLocalDevice({ executablePath: binary, root, deviceId, authContext: context });
    t.after(() => sandbox.close());
    const probed = await sandbox.localCapabilities({ probeSandbox: true });
    assert.equal(probed.sandbox, 'windows-acl-write');
    assert.ok(probed.directories.tmp);
    const policy = { apply_sandbox: true, sandbox_paths: { writable: [probed.directories.tmp] } };
    const wrote = await sandbox.exec('Set-Content -LiteralPath denied.txt -Value forbidden -ErrorAction Stop', policy);
    assert.notEqual(wrote.exit_code, 0);
    await assert.rejects(readFile(join(root, 'denied.txt')), { code: 'ENOENT' });
    assert.equal((await sandbox.exec("Write-Output 'sandboxed'", policy)).output.trim(), 'sandboxed');
    return;
  }
  if (ready.sandbox === 'none') {
    await assert.rejects(local.exec('printf unused', { apply_sandbox: true }), unsupported);
  } else {
    const policy = { apply_sandbox: true, sandbox_paths: { writable: ['writable'] } };
    await mkdir(join(root, 'writable'));
    if (process.platform === 'linux') {
      await assert.rejects(local.exec('printf unused', { apply_sandbox: true }), { code: 'PERMISSION_DENIED' });
    }
    const wrote = await local.exec('printf forbidden > denied.txt', policy);
    assert.notEqual(wrote.exit_code, 0);
    await assert.rejects(readFile(join(root, 'denied.txt')), { code: 'ENOENT' });
    assert.equal((await local.exec('printf sandboxed', policy)).output, 'sandboxed');
  }
});

test('closing during Rust exec reaps the command and leaves its in-flight result unknown', { timeout: 25_000 }, async t => {
  requireSynchronizedDevice();
  const root = await mkdtemp(join(tmpdir(), 'sdk-local-exec-close-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const local = await connectLocalDevice({ executablePath: binary, root, deviceId, authContext: context });
  t.after(() => local.close());
  if (!(await local.localCapabilities()).shell) {
    await assert.rejects(local.exec('printf unused'), unsupported);
    return;
  }
  const command = windows ? `[IO.File]::WriteAllText('command.pid', [string]$PID); ${sleepCommand}`
    : `printf '%s' "$$" > command.pid; ${sleepCommand}`;
  const result = assert.rejects(local.exec(command),
    { code: 'RESULT_UNKNOWN', dispatch_stage: 'sent', result_certainty: 'unknown', retryable: false });
  const pid = await Promise.race([
    commandPid(root, 'command.pid'),
    result.then(() => assert.fail('Command retired before the SDK initiated close')),
  ]);
  await local.close();
  await result;
  assert.throws(() => process.kill(pid, 0), { code: 'ESRCH' });
});

test('Rust PTY uses one pinned Runtime for bounded output, input, resize and close', { timeout: 25_000 }, async t => {
  requireSynchronizedDevice();
  const root = await mkdtemp(join(tmpdir(), 'sdk-local-pty-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const local = await connectLocalDevice({ executablePath: binary, root, deviceId, authContext: context });
  t.after(() => local.close());
  const facts = await local.localCapabilities();
  // Linux supports restricted exec independently of PTYs. Check the refusal
  // explicitly, then exercise the PTY lifecycle in the supported mode.
  const linux = process.platform === 'linux';
  const options = { cols: 80, rows: 24, apply_sandbox: !linux && facts.sandbox !== 'none' };
  if (!facts.terminal_follow) {
    await assert.rejects(local.terminalOpen('printf unused', options), unsupported);
    await assert.rejects(local.terminalOutput('unused').next(), unsupported);
    return;
  }
  if (linux) {
    await assert.rejects(local.terminalOpen('printf unused', {
      ...options, apply_sandbox: true, sandbox_paths: { writable: [root] },
    }), unsupported);
  }
  for (const operation of ['terminal.status', 'terminal.resize', 'terminal.input', 'terminal.output', 'terminal.close'] as const) {
    assert(!Object.hasOwn(facts, 'operations'));
  }
  const terminalCommand = windows
    ? "Write-Output ('SDK_' + 'READY'); $line = Read-Host; Write-Output ('<' + $line + '>')"
    : 'stty -echo; printf ready; IFS= read -r line; printf "<%s>" "$line"';
  const { terminal_id } = await local.terminalOpen(terminalCommand, options);
  const original = { stableDeviceId: facts.device_id, runtimeInstanceId: facts.runtime_instance_id };
  assert.equal((await local.terminalRuntimeStatus(terminal_id, original)).state, 'running');
  // Another stable device is refused before anything is sent (DV-28).
  await assert.rejects(local.terminalRuntimeStatus(terminal_id, { ...original, stableDeviceId: 'another-device' }),
    { code: 'RUNTIME_INSTANCE_MISMATCH' });
  assert.deepEqual(await local.terminalResize(terminal_id, 82, 25, { resizeSeq: '4' }),
    { terminal_id, applied: true, resize_seq: '4', cols: 82, rows: 25 });
  assert.deepEqual(await local.terminalResize(terminal_id, 1, 1, { resizeSeq: '2' }),
    { terminal_id, applied: false, resize_seq: '4', cols: 82, rows: 25 });
  assert.equal((await local.withRoot(root).terminalResize(terminal_id, 85, 28)).resize_seq, '5');
  assert.equal(facts.terminal_follow, true);
  const abort = new AbortController();
  const observation = local.terminalOutput(terminal_id, 0, { signal: abort.signal }).next();
  abort.abort();
  assert.equal((await observation).done, true);
  // Status is queued behind the abandoned snapshot and confirms the dispatch slot is free.
  assert.equal((await local.terminalStatus(terminal_id)).state, 'running');
  const inputAbort = new AbortController();
  const receipt = assert.rejects(local.terminalInput(terminal_id, 'cancelled-receipt', new Uint8Array(), { signal: inputAbort.signal }),
    { code: 'RESULT_UNKNOWN', dispatch_stage: 'sent', result_certainty: 'unknown', retryable: false });
  inputAbort.abort();
  await receipt;
  assert.equal((await local.terminalStatus(terminal_id)).state, 'running');

  const snapshot = async () => {
    const chunks: Buffer[] = [];
    let ended = false;
    for await (const event of local.terminalOutput(terminal_id)) {
      if (event.event === 'output') chunks.push(Buffer.from(event.data_base64, 'base64'));
      else ended = true;
    }
    return { text: Buffer.concat(chunks).toString(), ended };
  };
  await observeUntil(async () => {
    const { text } = await snapshot();
    return (windows ? text.includes('SDK_READY') : text === 'ready') ? true : undefined;
  });
  const input = Buffer.from(windows ? 'fixture input\r' : 'fixture input\n');
  assert.equal((await local.terminalInput(terminal_id, 'input-id', input)).duplicate, false);
  assert.equal((await local.terminalInput(terminal_id, 'input-id', input)).duplicate, true);
  await assert.rejects(local.terminalInput(terminal_id, 'input-id', Buffer.from('different\n')), { code: 'REQUEST_CONFLICT' });
  const output = await observeUntil(async () => {
    const value = await snapshot();
    return value.ended ? value.text : undefined;
  });
  if (windows) assert.match(output, /SDK_READY[\s\S]*<fixture input>/);
  else assert.equal(output, 'ready<fixture input>');
  assert.equal((await local.terminalClose(terminal_id)).state, 'exited');
  const live = await local.terminalOpen(sleepCommand, options);
  assert.equal((await local.terminalResize(live.terminal_id, 77, 23)).resize_seq, '1');
  assert.equal((await local.terminalClose(live.terminal_id)).state, 'closed');
  const pidCommand = windows ? `[IO.File]::WriteAllText('terminal.pid', [string]$PID); ${sleepCommand}`
    : `printf '%s' "$$" > terminal.pid; ${sleepCommand}`;
  await local.terminalOpen(pidCommand, {
    ...options, ...(options.apply_sandbox ? { sandbox_paths: { writable: [root] } } : {}),
  });
  const pid = await commandPid(root, 'terminal.pid');
  await local.close();
  assert.throws(() => process.kill(pid, 0), { code: 'ESRCH' });
});

// @scenario terminal-runtime-ended@fa8a3bca2b6609c1
test('a terminal of a Runtime instance that ended is answered with the runtime_ended fact, never a mismatch', { timeout: 25_000 }, async t => {
  requireSynchronizedDevice();
  const root = await realpath(await mkdtemp(join(tmpdir(), 'sdk-local-pty-ended-')));
  t.after(() => rm(root, { force: true, recursive: true }));
  const first = await connectLocalDevice({ executablePath: binary, root, deviceId, authContext: context });
  const facts = await first.localCapabilities();
  assert.equal(facts.terminal_follow, true, 'this host serves terminals');
  const { terminal_id } = await first.terminalOpen(sleepCommand, { cols: 80, rows: 24, apply_sandbox: false });
  const original = { stableDeviceId: facts.device_id, runtimeInstanceId: facts.runtime_instance_id };
  assert.equal((await first.terminalRuntimeStatus(terminal_id, original)).state, 'running');
  // The device process ends: its Runtime instance, and the terminal with it, are gone.
  await first.close();
  // A new device process serves the same stable device under another Runtime instance.
  const second = await connectLocalDevice({ executablePath: binary, root, deviceId, authContext: context });
  t.after(() => second.close());
  const replacement = await second.localCapabilities();
  assert.equal(replacement.device_id, original.stableDeviceId);
  assert.notEqual(replacement.runtime_instance_id, original.runtimeInstanceId);
  // The fact names the original identities exactly as the request gave them (DV-53).
  assert.deepEqual(await second.terminalRuntimeStatus(terminal_id, original), {
    terminal_id, device_id: original.stableDeviceId, runtime_instance_id: original.runtimeInstanceId,
    state: 'lost', reason: 'runtime_ended',
  });
  // The old handle stays unusable on this instance: nothing is looked up, nothing is controlled.
  await assert.rejects(second.terminalStatus(terminal_id), { code: 'TERMINAL_NOT_FOUND' });
  await assert.rejects(second.terminalInput(terminal_id, 'late-input', new Uint8Array()), { code: 'TERMINAL_NOT_FOUND' });
  await assert.rejects(second.terminalClose(terminal_id), { code: 'TERMINAL_NOT_FOUND' });
  // The original instance being the serving one is an ordinary status.
  const live = await second.terminalOpen(sleepCommand, { cols: 80, rows: 24, apply_sandbox: false });
  assert.equal((await second.terminalRuntimeStatus(live.terminal_id, {
    stableDeviceId: replacement.device_id, runtimeInstanceId: replacement.runtime_instance_id })).state, 'running');
  await second.terminalClose(live.terminal_id);
});

test('Local Device rejects obsolete launch options before starting a process', async () => {
  const options = { executablePath: binary, root: tmpdir(), deviceId };
  for (const obsolete of [{ access: 'sandbox_required' }, { pathPolicy: {} }]) {
    await assert.rejects(connectLocalDevice({ ...options, ...obsolete }), { code: 'INVALID_ARGUMENT' });
  }
});

test('bad handshake version, frame shape, identity and strict JSON retire the child during connect', { timeout: 25_000 }, async t => {
  for (const [handshake, code] of [
    [`send({ ...ready, ipc_version: ${frameVersion - 1} });`, 'DEVICE_PROTOCOL_INCOMPATIBLE'],
    [`send({ ...ready, ipc_version: ${frameVersion + 1} });`, 'DEVICE_PROTOCOL_INCOMPATIBLE'],
    // Pairing is decided by the two versions alone. An older protocol is too old; a newer one, or
    // one that differs while ipc_version matches, is incompatible.
    [`send({ ...ready, protocol_version: ${DEVICE_PROTOCOL_VERSION - 1} });`, 'DEVICE_PROTOCOL_TOO_OLD'],
    [`send({ ...ready, protocol_version: ${DEVICE_PROTOCOL_VERSION + 1} });`, 'DEVICE_PROTOCOL_INCOMPATIBLE'],
    // The member set is exact. A digest is no longer part of the frame, so announcing one is a
    // shape violation -- refused as an unknown member, never compared as a pairing value.
    [`send({ ...ready, contract_digest: "0".repeat(64) });`, 'DEVICE_PROTOCOL_VIOLATION'],
    [`send({ ...ready, local_frame_digest: "0".repeat(64) });`, 'DEVICE_PROTOCOL_VIOLATION'],
    ['send({ ...ready, device_id: "different" });', 'DEVICE_PROTOCOL_VIOLATION'],
    ['send({ ...ready, runtime_instance_id: "" });', 'DEVICE_PROTOCOL_VIOLATION'],
    ['send({ ...ready, operations: ["file.stat", "file.stat"] });', 'DEVICE_PROTOCOL_VIOLATION'],
    ['raw(JSON.stringify(ready).replace(`"type":"ready"`, `"type":"ready","type":"ready"`));', 'DEVICE_PROTOCOL_VIOLATION'],
    ['raw(Buffer.concat([Buffer.from(JSON.stringify(ready).slice(0, -1) + ",\\"extra\\":\\""), Buffer.from([0xff]), Buffer.from("\\"}")]));', 'DEVICE_PROTOCOL_VIOLATION'],
  ]) {
    const fixture = peer(t, '', handshake);
    await assert.rejects(fixture.connect(), { code });
    assert(fixture.child.exitCode !== null || fixture.child.signalCode !== null);
  }
});

test('a mismatched pairing pair is refused before any request frame reaches the device', { timeout: 25_000 }, async t => {
  // Zero-send is the point: a device of another frame version, or one whose protocol version is
  // newer than this SDK speaks, must be retired during the handshake, so its stdin observes no
  // byte at all. Every case is derived from the current versions, so none can drift into pairing.
  const wrongPairs = [
    `send({ ...ready, ipc_version: ${frameVersion - 1} });`,
    `send({ ...ready, ipc_version: ${frameVersion + 1} });`,
    `send({ ...ready, protocol_version: ${DEVICE_PROTOCOL_VERSION + 1} });`,
    `send({ ...ready, ipc_version: ${frameVersion + 1}, protocol_version: ${DEVICE_PROTOCOL_VERSION + 1} });`,
  ];
  for (const handshake of wrongPairs) {
    // The child exits on stdin EOF, so teardown is fast and the stderr marker is final.
    const fixture = peer(t, 'process.stderr.write("frame:" + operation + "\\n");', handshake, 'process.exit(0);');
    const stderr: Buffer[] = [];
    fixture.child.stderr.on('data', chunk => stderr.push(chunk));
    await assert.rejects(fixture.connect(), { code: 'DEVICE_PROTOCOL_INCOMPATIBLE' }, handshake);
    await fixture.closed;
    assert.equal(Buffer.concat(stderr).toString(), '', `the device must never see a request frame: ${handshake}`);
    assert(fixture.child.exitCode !== null || fixture.child.signalCode !== null);
  }
});

test('the pairing version is the implemented literal, not the manifest, so a regenerated manifest of another version cannot pass these frames', () => {
  // The trap this guards: reading the version from the manifest would let a newer dependency
  // make a still-current SDK compare against that version and accept a peer whose frames it cannot read.
  assert.equal(IMPLEMENTED_FRAME_VERSION, 1);
  assert.equal(frameVersion, IMPLEMENTED_FRAME_VERSION, 'the shipped manifest must agree with what the SDK implements');
  assert.equal(frameProtocolVersion, DEVICE_PROTOCOL_VERSION, 'the private frame speaks the protocol version');
  // The live module loaded against the real manifest and locked onto the implemented version.
  const live = loadLocalFramePairing(new URL(import.meta.resolve('@anywhere-x/device-protocol/contracts/manifest.json')));
  assert.equal(live.ipc_version, IMPLEMENTED_FRAME_VERSION);
  // Pairing is by version alone: the resolved authority carries no digest of either contract.
  assert.deepEqual(Object.keys(live).sort(), ['ipc_version', 'shell_syntax_max', 'source']);
  for (const digest of ['contract_digest', 'local_frame_digest']) {
    assert.equal(Object.hasOwn(live, digest), false, `the pairing authority must not carry ${digest}`);
  }
  assert.equal(Object.isFrozen(live), true);
  // A manifest of another version is rejected in either direction, exactly as Device and Engine
  // require strict equality: no silent upgrade or downgrade path from a dependency swap.
  const dir = mkdtempSync(join(tmpdir(), 'pairing-other-version-'));
  try {
    const file = join(dir, 'manifest.json');
    for (const local_ipc_version of [IMPLEMENTED_FRAME_VERSION - 1, IMPLEMENTED_FRAME_VERSION + 1]) {
      writeFileSync(file, JSON.stringify({ protocol_version: frameProtocolVersion, local_ipc_version }));
      assert.throws(() => loadLocalFramePairing(pathToFileURL(file)), { code: 'DEVICE_PROTOCOL_INCOMPATIBLE' }, `local_ipc_version ${local_ipc_version}`);
    }
  } finally { rmSync(dir, { force: true, recursive: true }); }
});

test('an unreadable, malformed, or incomplete manifest fails before any device is spawned', () => {
  const dir = mkdtempSync(join(tmpdir(), 'pairing-bad-'));
  const write = (name: string, text: string) => { const file = join(dir, name); writeFileSync(file, text); return pathToFileURL(file); };
  try {
    // Missing file: the path does not exist.
    assert.throws(() => loadLocalFramePairing(pathToFileURL(join(dir, 'absent.json'))), {
      code: 'DEVICE_PROTOCOL_INCOMPATIBLE', message: /unreadable or not valid JSON/ });
    // Unparsable JSON: a truncated object is not a manifest.
    assert.throws(() => loadLocalFramePairing(write('truncated.json', '{"local_ipc_version":2,')),
      { code: 'DEVICE_PROTOCOL_INCOMPATIBLE', message: /not valid JSON/ });
    // A JSON scalar is not an object.
    assert.throws(() => loadLocalFramePairing(write('scalar.json', '42')), {
      code: 'DEVICE_PROTOCOL_INCOMPATIBLE', message: /not a JSON object/ });
    // Missing or wrong-typed version.
    assert.throws(() => loadLocalFramePairing(write('no-version.json', JSON.stringify({ protocol_version: frameProtocolVersion }))),
      { code: 'DEVICE_PROTOCOL_INCOMPATIBLE', message: /missing an integer local_ipc_version/ });
    assert.throws(() => loadLocalFramePairing(write('str-version.json', JSON.stringify({ local_ipc_version: String(frameVersion) }))),
      { code: 'DEVICE_PROTOCOL_INCOMPATIBLE', message: /missing an integer local_ipc_version/ });
    // A version that is present but not a safe integer is as unusable as a missing one.
    assert.throws(() => loadLocalFramePairing(write('fraction-version.json', JSON.stringify({ local_ipc_version: frameVersion + 0.5 }))),
      { code: 'DEVICE_PROTOCOL_INCOMPATIBLE', message: /missing an integer local_ipc_version/ });
    assert.throws(() => loadLocalFramePairing(write('bool-version.json', JSON.stringify({ local_ipc_version: true }))),
      { code: 'DEVICE_PROTOCOL_INCOMPATIBLE', message: /missing an integer local_ipc_version/ });
    // A manifest naming another version pairs with nothing, whichever direction it differs in.
    assert.throws(() => loadLocalFramePairing(write('other-version.json', JSON.stringify({ local_ipc_version: frameVersion + 1 }))),
      { code: 'DEVICE_PROTOCOL_INCOMPATIBLE', message: /only frames v/ });
    // Pairing is by version alone, so a manifest that states only the versions is complete: there is
    // no digest to require, and none is read. The frame schema is the published one, because a
    // paired manifest still has to read the `shell_syntax` ceiling from beside it.
    const versionOnly = loadLocalFramePairing(write('version-only.json',
      JSON.stringify({ protocol_version: frameProtocolVersion, operation_count: 0, local_ipc_version: frameVersion })),
      new URL(import.meta.resolve('@anywhere-x/device-protocol/contracts/device-local-frame.schema.json')));
    assert.equal(versionOnly.ipc_version, IMPLEMENTED_FRAME_VERSION);
    assert.deepEqual(Object.keys(versionOnly).sort(), ['ipc_version', 'shell_syntax_max', 'source']);
  } finally { rmSync(dir, { force: true, recursive: true }); }
});

test('a peer of another frame version is refused even when it is otherwise a well-formed ready frame', { timeout: 25_000 }, async t => {
  // The failure must be a version mismatch, not a shape miss: the frame is otherwise a
  // complete, well-formed ready shape with only ipc_version raised.
  const fixture = peer(t, 'process.stderr.write("frame:" + operation + "\\n");',
    `send({ ...ready, ipc_version: ${frameVersion + 1} });`, 'process.exit(0);');
  const stderr: Buffer[] = [];
  fixture.child.stderr.on('data', chunk => stderr.push(chunk));
  await assert.rejects(fixture.connect(), { code: 'DEVICE_PROTOCOL_INCOMPATIBLE', message: /incompatible/ });
  await fixture.closed;
  assert.equal(Buffer.concat(stderr).toString(), '', 'a refused peer must never see a request frame');
});

test('a dependency of another frame version never breaks the SDK import, and fails pairing before any spawn', () => {
  // The real trap: someone bumps the installed device-protocol to a manifest of another version
  // while this SDK still frames its own. Two properties must hold at once, and together they are why pairing
  // is resolved lazily instead of at import time:
  //   1. importing @anywhere-x/engine-sdk must NOT depend on a manifest being installed -- a caller
  //      that only uses HTTP must never fail because a local child cannot be paired;
  //   2. the first Local connect must fail closed with DEVICE_PROTOCOL_INCOMPATIBLE, and must
  //      not spawn a child it would then have to kill.
  const otherVersion = IMPLEMENTED_FRAME_VERSION + 1;
  const sdkDist = resolve(import.meta.dirname, '../dist');
  // Resolve the installed protocol package through its own exports map, so this works
  // whether the dependency is hoisted to the workspace root or nested under the SDK.
  const protocol = resolve(dirname(fileURLToPath(import.meta.resolve('@anywhere-x/device-protocol/contracts/manifest.json'))), '..');
  const scratch = mkdtempSync(join(tmpdir(), 'pairing-other-version-dep-'));
  try {
    // A minimal dependency graph: contracts + a manifest of another version, over the same protocol dist.
    const pkg = join(scratch, 'other-version-protocol');
    mkdirSync(join(pkg, 'contracts'), { recursive: true });
    mkdirSync(join(scratch, 'node_modules/@anywhere-x'), { recursive: true });
    mkdirSync(join(scratch, 'lib'), { recursive: true });
    // Same compiled code as the SDK under test; only the dependency's manifest differs.
    for (const file of ['device-local-ipc.js', 'device-local.js', 'device-request-client.js', 'device-https-fetch.js',
      'file-write-options.js', 'file-write-receipt.js', 'request-id.js']) {
      writeFileSync(join(scratch, 'lib', file), readFileSync(join(sdkDist, file)));
    }
    writeFileSync(join(pkg, 'package.json'), JSON.stringify({ name: '@anywhere-x/device-protocol', type: 'module',
      exports: { '.': './dist/index.js', './contracts/*': './contracts/*' } }));
    symlinkSync(join(protocol, 'dist'), join(pkg, 'dist'));
    for (const name of readdirSync(join(protocol, 'contracts'))) {
      if (name.endsWith('.json')) writeFileSync(join(pkg, 'contracts', name), readFileSync(join(protocol, 'contracts', name)));
    }
    const manifestPath = join(pkg, 'contracts/manifest.json');
    const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'));
    writeFileSync(manifestPath, JSON.stringify({ ...manifest, local_ipc_version: otherVersion }));
    symlinkSync(pkg, join(scratch, 'node_modules/@anywhere-x/device-protocol'));
    // A stand-in Device that records being launched. "Before any spawn" is asserted on the
    // absence of this marker, not on timing.
    const launched = join(scratch, 'launched');
    const executable = join(scratch, 'device.mjs');
    writeFileSync(executable,
      `#!/usr/bin/env node\nimport { writeFileSync } from 'node:fs';\nwriteFileSync(${JSON.stringify(launched)}, 'x');\n`,
      { mode: 0o755 });
    const probe = spawnSync(process.execPath, ['--input-type=module', '--eval', `
      const mod = await import(${JSON.stringify(pathToFileURL(join(scratch, 'lib/device-local.js')).href)});
      console.log('imported');
      try {
        await mod.connectLocalDevice({ executablePath: ${JSON.stringify(executable)}, deviceId: 'pairing-probe',
          root: ${JSON.stringify(scratch)} });
        console.log('connected');
      } catch (error) {
        console.log('pairing ' + error.code + ' ' + error.message);
      }`], { cwd: scratch, encoding: 'utf8', windowsHide: true });
    // Importing is not a pairing decision: it must succeed with the other-version dependency installed.
    assert.match(probe.stdout, /imported/, `the SDK must still import; stderr: ${probe.stderr}`);
    // Connecting is, and it fails before a child exists.
    assert.match(probe.stdout, /pairing DEVICE_PROTOCOL_INCOMPATIBLE/);
    assert.match(probe.stdout, new RegExp(`local_ipc_version ${otherVersion}, but this SDK only frames v${IMPLEMENTED_FRAME_VERSION}\\b`));
    assert.doesNotMatch(probe.stdout, /connected/, 'a dependency of another version must not pair with this SDK');
    assert.equal(existsSync(launched), false, 'the child must never have been spawned');
  } finally { rmSync(scratch, { force: true, recursive: true }); }
});

test('two views of one Runtime advance one terminal resize sequence, never a stale copy', { timeout: 25_000 }, async t => {
  // Regression: `withContext` used to snapshot the resize map, so two views of the same
  // Runtime proposed the same next number. A real Device compares (length, digits) and
  // answers applied:false for the loser, while that caller believed it had resized. The
  // sequence belongs to the Runtime behind the channel, not to the view.
  const root = await mkdtemp(join(tmpdir(), 'sdk-local-resize-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const executable = join(root, 'device.mjs');
  await writeFile(executable, `#!/usr/bin/env node
const ready = ${JSON.stringify({ ...ready, terminal_follow: false,
  terminal_follow: true })};
let last = '0', cols = 0, rows = 0;
function send(value) {
  const bytes = Buffer.from(JSON.stringify(value));
  const header = Buffer.alloc(4);
  header.writeUInt32BE(bytes.length);
  process.stdout.write(Buffer.concat([header, bytes]));
}
send(ready);
let pending = Buffer.alloc(0);
process.stdin.on('data', chunk => {
  pending = Buffer.concat([pending, chunk]);
  while (pending.length >= 4) {
    const size = pending.readUInt32BE();
    if (pending.length < size + 4) return;
    const request = JSON.parse(pending.subarray(4, size + 4));
    pending = pending.subarray(size + 4);
    const { runtime_instance_id, request_id, operation, params } = request;
    if (operation === 'terminal.resize') {
      // The Device's own rule: a sequence applies only when it is strictly greater than the
      // last one, compared as (length, digits). Echo what really happened.
      const digits = params.resize_seq;
      const greater = digits.length > last.length || (digits.length === last.length && digits > last);
      if (greater) { last = digits; cols = params.cols; rows = params.rows; }
      send({ runtime_instance_id, request_id, operation, state: 'completed', result_certainty: 'known',
        result: { terminal_id: params.terminal_id, resize_seq: last, cols, rows, applied: greater } });
    } else if (operation === 'terminal.open') {
      send({ runtime_instance_id, request_id, operation, state: 'completed', result_certainty: 'known',
        result: { terminal_id: 'term-1', state: 'running', cols: 80, rows: 24 } });
      last = '0';
    } else if (operation === 'terminal.close') {
      send({ runtime_instance_id, request_id, operation, state: 'completed', result_certainty: 'known',
        result: { terminal_id: params.terminal_id, state: 'closed' } });
      // The Device drops the whole record on close, so its sequence memory goes with it.
      last = '0';
    }
  }
});
process.stdin.on('end', () => process.exit(0));
`, { mode: 0o755 });
  const local = await connectScriptedLocal(t, executable, root);
  t.after(() => local.close());
  const first = local.withContext(context);
  const second = local.withContext(context);
  await first.terminalOpen(undefined, { root, cols: 80, rows: 24 });
  // Two independent views of one Runtime, one terminal.
  assert.equal((await first.terminalResize('term-1', 90, 30)).resize_seq, '1');
  const next = await second.terminalResize('term-1', 100, 40);
  assert.equal(next.resize_seq, '2', 'the second view must continue the shared sequence, not replay 1');
  assert.equal(next.applied, true, 'a replayed sequence is applied:false on a real Device');
  assert.equal(next.cols, 100);
  // A view bound after the fact joins the same sequence instead of restarting it.
  assert.equal((await local.withRoot(root).withContext(context).terminalResize('term-1', 110, 45)).resize_seq, '3');
  // Closing releases the number, so the next terminal on this Runtime starts at 1 again.
  await first.terminalClose('term-1');
  assert.equal((await second.terminalResize('term-1', 120, 50)).resize_seq, '1', 'a closed terminal starts over');
});

test('Local file writes require explicit exclusive-create capability before dispatch', { timeout: 25_000 }, async t => {
  const root = await mkdtemp(join(tmpdir(), 'sdk-local-create-capability-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const file = join(root, 'target');
  await writeFile(file, 'unchanged');
  const fixture = peer(t, `process.stdout.write(Buffer.alloc(4)); process.exit(11);`,
    'send({ ...ready, file_create_new: false });', 'process.exit(0);');
  const channel = await fixture.connect();
  t.after(() => channel.close());
  // Use the real Device view over an observed private-pipe peer on every host.
  const local: LocalDevice = Reflect.construct(LocalDevice, [channel, root, context, identity]);
  const dispatch = t.mock.method(channel, 'request');
  await assert.rejects(local.files.write('target', Buffer.from('replacement'), { createNew: true, requestId: 'unsupported-create' }),
    writeFailure('not_sent', 'not_executed', 'unsupported-create', 'DEVICE_UNSUPPORTED'));
  assert.equal(dispatch.mock.callCount(), 0);
  assert.equal(await readFile(file, 'utf8'), 'unchanged');
});

test('Local Device ready rejects unsupported write capabilities and malformed write limits', { timeout: 25_000 }, async t => {
  for (const handshake of [
    "send({ ...ready, max_file_bytes: 0 });",
    'send({ ...ready, max_file_write_bytes: undefined });',
    'send({ ...ready, max_file_write_bytes: ready.max_file_write_bytes + 1 });',
    'send({ ...ready, file_edit_safety: true });',
    "send({ ...ready, host_policy_sha256: '0'.repeat(64) });",
  ]) {
    const fixture = peer(t, '', handshake);
    await assert.rejects(fixture.connect(), { code: 'DEVICE_PROTOCOL_VIOLATION' });
  }
});

test('Local ready sandbox accepts exactly the four registered mechanisms, and rejects unknown ones', { timeout: 25_000 }, async t => {
  // The registered mechanisms come from the machine contract (DV-09), not from
  // what this host happens to verify today. A macOS fixture that verified
  // Seatbelt must not make the SDK reject a Linux Bubblewrap or Windows ACL
  // device before the engine can even route a command to it.
  const registered = ['none', 'seatbelt', 'bubblewrap', 'windows-acl-write'] as const;
  const declared: readonly LocalDeviceReady['sandbox'][] = registered;
  assert.deepEqual([...declared], [...registered]);
  for (const sandbox of registered) {
    const fixture = peer(t, '', `send({ ...ready, sandbox: ${JSON.stringify(sandbox)} });`);
    const channel = await fixture.connect();
    t.after(() => channel.close());
    assert.equal(channel.ready.sandbox, sandbox);
  }
  for (const sandbox of ['apparmor', 'seccomp', 'Seatbelt', 'windows_acl_write', '', null, 1, true]) {
    const fixture = peer(t, '', `send({ ...ready, sandbox: ${JSON.stringify(sandbox)} });`);
    await assert.rejects(fixture.connect(), { code: 'DEVICE_PROTOCOL_VIOLATION' }, `sandbox ${JSON.stringify(sandbox)}`);
  }
});

test('a registered sandbox mechanism alone declares no command or PTY capability', { timeout: 25_000 }, async t => {
  const root = await mkdtemp(join(tmpdir(), 'sdk-local-sandbox-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  for (const sandbox of ['bubblewrap', 'windows-acl-write'] as const) {
    const executable = join(root, `device-${sandbox}.mjs`);
    const announcement = { ...ready, sandbox, sandbox_reason: `fixture reports ${sandbox}` };
    await writeFile(executable, `#!/usr/bin/env node
const ready = ${JSON.stringify(announcement)};
const bytes = Buffer.from(JSON.stringify(ready));
const header = Buffer.alloc(4);
header.writeUInt32BE(bytes.length);
process.stdout.write(Buffer.concat([header, bytes]));
let buffered = Buffer.alloc(0);
process.stdin.on('data', chunk => {
  buffered = Buffer.concat([buffered, chunk]);
  while (buffered.length >= 4 && buffered.length >= 4 + buffered.readUInt32BE(0)) {
    const count = buffered.readUInt32BE(0);
    const request = JSON.parse(buffered.subarray(4, 4 + count).toString());
    buffered = buffered.subarray(4 + count);
    const { runtime_instance_id, request_id, operation } = request;
    const reply = Buffer.from(JSON.stringify({ runtime_instance_id, request_id, operation,
      state: 'rejected', result_certainty: 'not_executed',
      error: { code: 'DEVICE_UNSUPPORTED', detail: 'Fixture has no command host' } }));
    const size = Buffer.alloc(4);
    size.writeUInt32BE(reply.length);
    process.stdout.write(Buffer.concat([size, reply]));
  }
});
process.stdin.on('end', () => process.exit(0));
`, { mode: 0o755 });
    const local = await connectScriptedLocal(t, executable, root, false);
    t.after(() => local.close());
    const facts = await local.localCapabilities();
    // The sandbox is a fact about the host; it never adds operations the device did not declare.
    assert.equal(facts.sandbox, sandbox);
    assert(!Object.hasOwn(facts, 'operations'));
    assert.equal(facts.shell, undefined);
    assert(facts.terminal_follow !== true);
    const bound = local.withContext(context).withRoot(root);
    await assert.rejects(bound.exec('printf sandboxed', { apply_sandbox: true }), unsupported);
    await assert.rejects(bound.exec('printf plain'), unsupported);
    await assert.rejects(bound.terminalOpen(undefined, { root, cols: 80, rows: 24, apply_sandbox: true }), unsupported);
  }
});

test('Local Device ready directories follow the contract: resolved names carry a path, nothing else', { timeout: 25_000 }, async t => {
  for (const handshake of [
    // A name that did not resolve is absent; `null` is not a path.
    'send({ ...ready, directories: { ...ready.directories, music: null } });',
    'send({ ...ready, directories: { ...ready.directories, volume: "/fixture/volume" } });',
    'send({ ...ready, directories: { ...ready.directories, tmp: "" } });',
    'send({ ...ready, directories: ["/fixture/home"] });',
    'send({ ...ready, directories: undefined });',
  ]) {
    const fixture = peer(t, '', handshake);
    await assert.rejects(fixture.connect(), { code: 'DEVICE_PROTOCOL_VIOLATION' });
  }
  // No name resolved at all: an empty object is a valid statement.
  const bare = peer(t, '', 'send({ ...ready, directories: {} });');
  const channel = await bare.connect();
  assert.deepEqual({ ...channel.ready.directories }, {});
  t.after(() => channel.close());
});

test('cancelling a sent request leaves another request and its Device alive', async t => {
  const fixture = await framed(t);
  const active = new AbortController();
  const first = assert.rejects(fixture.channel.request('file.write', writeParams, acceptResult,
    { requestId: 'first', authIdentity: identity, signal: active.signal }),
  writeFailure('sent', 'unknown', 'first', 'RESULT_UNKNOWN'));
  await fixture.awaitSent(1);
  active.abort();
  await first;
  const second = fixture.channel.request('file.stat', { root: '/test', path: 'item' }, acceptResult,
    { requestId: 'second', authIdentity: identity });
  await fixture.awaitSent(2);
  fixture.reply(fixture.sent[1], { id: 'second' });
  assert.deepEqual(await second, { id: 'second' });
  fixture.reply(fixture.sent[0], {});
  fixture.channel.assertOpen();
});

test('invalid replies and host close give the private child time to exit on stdin EOF', { timeout: 25_000 }, async t => {
  for (const trigger of ['invalid reply', 'close'] as const) {
    await t.test(trigger, async t => {
      const wrongIdentity = confirmation.replace('runtime_instance_id,', 'runtime_instance_id: "stale",');
      const fixture = peer(t, trigger === 'invalid reply' ? wrongIdentity : '', 'send(ready);', 'process.exitCode = 42;');
      const channel = await fixture.connect();
      const dispatched = assert.rejects(channel.request('file.write', writeParams, acceptResult,
        { requestId: 'dispatched', authIdentity: identity }), writeFailure('sent', 'unknown', 'dispatched', 'RESULT_UNKNOWN'));
      if (trigger === 'close') await channel.close();
      await dispatched;
      assert.equal(fixture.child.signalCode, null);
      assert.equal(fixture.child.exitCode, 42);
    });
  }
});

test('close sends stdin EOF before SIGKILL and waits for the unresponsive child to exit', { timeout: 25_000 }, async t => {
  const fixture = peer(t, '', 'send(ready);', `
    process.stderr.write('stdin EOF\\n');
    setInterval(() => {}, 60_000);
  `);
  const stderr: Buffer[] = [];
  fixture.child.stderr.on('data', chunk => stderr.push(chunk));
  const channel = await fixture.connect();
  await channel.close();
  assert.equal(fixture.child.signalCode, 'SIGKILL');
  assert.equal(Buffer.concat(stderr).toString(), 'stdin EOF\n');
});

test('oversized frames, stale identities and missing replies leave sent writes unknown', { timeout: 25_000 }, async t => {
  for (const behavior of [
    'const header = Buffer.alloc(4); header.writeUInt32BE(ready.max_frame_bytes + 1); process.stdout.write(header);',
    'process.exit(0);',
    confirmation.replace('runtime_instance_id,', 'runtime_instance_id: "stale",'),
    confirmation.replace("state: 'completed', result_certainty: 'known'", "state: 'completed', result_certainty: 'not_executed'"),
    'raw(`{"type":"protocol_error","error":{"code":"INVALID_ARGUMENT","detail":"not a receipt"}}`);',
  ]) {
    const fixture = peer(t, behavior);
    const channel = await fixture.connect();
    await assert.rejects(channel.request('file.write', writeParams, acceptResult, { requestId: 'lost', authIdentity: identity }),
      writeFailure('sent', 'unknown', 'lost', 'RESULT_UNKNOWN'));
    assert(fixture.child.exitCode !== null || fixture.child.signalCode !== null);
    await assert.rejects(channel.request('file.write', writeParams, acceptResult, { requestId: 'new', authIdentity: identity }),
      writeFailure('not_sent', 'not_executed', 'new', 'DEVICE_UNAVAILABLE'));
  }
});

test('every command frame carries the five-key identity projection of the bound context, never a credential', async t => {
  // Two things at once: the projection is exactly the contract's five keys, and it is
  // copied from what withContext validated -- no invented product tenant, no auth/version
  // fields, and the context object itself never travels as a credential.
  const sent: Array<Record<string, unknown>> = [];
  const stdin = new Writable({ write(chunk, _encoding, done) {
    sent.push(JSON.parse(chunk.subarray(4)));
    done();
  } });
  const stdout = new PassThrough();
  const child = Object.assign(new ChildProcess(), { stdin, stdout });
  const send = (value: unknown) => {
    const body = Buffer.from(JSON.stringify(value));
    const header = Buffer.alloc(4);
    header.writeUInt32BE(body.length);
    stdout.write(Buffer.concat([header, body]));
  };
  const connecting = LocalIpcChannel.connect(child, { deviceId, readyTimeoutMs: 10_000, timeoutMs: 10_000,
    pairing: localFramePairing() });
  send(ready);
  const channel = await connecting;
  t.after(async () => {
    const closed = channel.close();
    child.emit('close', 0, null);
    await closed;
  });
  const agent = { kind: 'agent_session', product_id: 'product-fixture', product_auth_version: '3',
    product_key_version: '2', session_id: 'session-fixture', agent_id: 'agent-fixture' } as const;
  const reply = (identity: Record<string, unknown>) => send({ runtime_instance_id: ready.runtime_instance_id,
    request_id: 'one', operation: 'file.stat', state: 'completed', result_certainty: 'known', result: {} });
  const first = channel.request('file.stat', { root: '/test', path: 'item' }, acceptResult, { requestId: 'one', authIdentity: identity });
  assert.deepEqual(sent[0].auth_identity, {
    kind: 'direct_device', product_id: null, session_id: null, agent_id: null, authorization_context_id: 'sdk-local-test',
  });
  reply(identity);
  await first;
  const second = channel.request('file.stat', { root: '/test', path: 'item' }, acceptResult,
    { requestId: 'one', authIdentity: localAuthIdentity(agent) });
  assert.deepEqual(sent[1].auth_identity, {
    kind: 'agent_session', product_id: 'product-fixture', session_id: 'session-fixture', agent_id: 'agent-fixture',
    authorization_context_id: null,
  });
  for (const frame of sent) {
    // Exactly the private frame's members: no authorization envelope and no admission clock.
    assert.deepEqual(Object.keys(frame).sort(), ['auth_identity', 'operation', 'params', 'protocol_version', 'request_id', 'runtime_instance_id']);
    assert.deepEqual(Object.keys(frame.auth_identity as object).sort(),
      ['agent_id', 'authorization_context_id', 'kind', 'product_id', 'session_id']);
    for (const forbidden of ['authorization', 'auth_context', 'deployment_id', 'user_id', 'product_auth_version',
      'product_key_version', 'admission_clock_id', 'admission_sample_id', 'admission_deadline_at']) {
      assert.equal(Object.hasOwn(frame, forbidden) || Object.hasOwn(frame.auth_identity as object, forbidden), false, forbidden);
    }
  }
  reply(localAuthIdentity(agent));
  await second;
});

test('an unbound channel refuses a command locally instead of inventing an identity', async t => {
  const sent: string[] = [];
  const stdin = new Writable({ write(chunk, _encoding, done) {
    sent.push(JSON.parse(chunk.subarray(4)).operation);
    done();
  } });
  const stdout = new PassThrough();
  const child = Object.assign(new ChildProcess(), { stdin, stdout });
  const connecting = LocalIpcChannel.connect(child, { deviceId, readyTimeoutMs: 10_000, timeoutMs: 10_000,
    pairing: localFramePairing() });
  const body = Buffer.from(JSON.stringify(ready));
  const header = Buffer.alloc(4);
  header.writeUInt32BE(body.length);
  stdout.write(Buffer.concat([header, body]));
  const channel = await connecting;
  t.after(async () => {
    const closed = channel.close();
    child.emit('close', 0, null);
    await closed;
  });
  // Cast mirrors a caller that skipped the typed path: the runtime check must still hold.
  const unbound = { requestId: 'unbound' } as unknown as Parameters<typeof channel.request>[3];
  await assert.rejects(channel.request('file.stat', { root: '/test', path: 'item' }, acceptResult, unbound),
    { code: 'INVALID_ARGUMENT' });
  assert.deepEqual(sent, [], 'a command without a validated identity is never framed');
});

test('observation controls carry no authorization projection and stay parallel to the command slot', async t => {
  // local-observation.schema.json closes the next-request member set and does not list
  // auth_identity. Ownership came from the authorized terminal.output open, so a demand
  // inherits it; restating identity would break the closed set and the 8 KiB bound.
  const seen: Array<Record<string, unknown>> = [];
  const stdin = new Writable({ write(chunk, _encoding, done) {
    seen.push(JSON.parse(chunk.subarray(4)));
    done();
  } });
  const stdout = new PassThrough();
  const child = Object.assign(new ChildProcess(), { stdin, stdout });
  const send = (value: unknown) => {
    const body = Buffer.from(JSON.stringify(value));
    const header = Buffer.alloc(4);
    header.writeUInt32BE(body.length);
    stdout.write(Buffer.concat([header, body]));
  };
  const followReady = { ...ready, terminal_follow: true };
  const connecting = LocalIpcChannel.connect(child, { deviceId, readyTimeoutMs: 10_000, timeoutMs: 10_000,
    pairing: localFramePairing() });
  send(followReady);
  const channel = await connecting;
  t.after(async () => {
    const closed = channel.close();
    child.emit('close', 0, null);
    await closed;
  });
  // A command still holds the ordinary slot while two observations are demanded in parallel.
  const stat = channel.request('file.stat', { root: '/test', path: 'item' }, acceptResult, { requestId: 'stat', authIdentity: identity });
  const [a, b] = [channel.observationNext('stream-a', 'demand-a', value => value),
    channel.observationNext('stream-b', 'demand-b', value => value)];
  const close = channel.observationClose('stream-a', 'close-a', value => value);
  assert.deepEqual(seen.map(frame => frame.operation), ['file.stat', 'observation.next', 'observation.next', 'observation.close']);
  const demands = seen.filter(frame => frame.operation !== 'file.stat');
  for (const frame of demands) {
    assert.deepEqual(Object.keys(frame).sort(),
      ['operation', 'params', 'protocol_version', 'request_id', 'runtime_instance_id']);
    assert.equal(Object.hasOwn(frame, 'auth_identity'), false, 'observation controls carry no auth_identity');
    assert.deepEqual(Object.keys(frame.params as object), ['stream_id']);
  }
  assert.deepEqual(demands.map(frame => (frame.params as { stream_id: string }).stream_id), ['stream-a', 'stream-b', 'stream-a']);
  for (const request_id of ['close-a', 'stat', 'demand-a', 'demand-b']) {
    send({ runtime_instance_id: ready.runtime_instance_id, request_id, operation: seen.find(f => f.request_id === request_id)!.operation,
      state: 'completed', result_certainty: 'known', result: request_id === 'stat' ? {} : { event: null } });
  }
  assert.deepEqual(await stat, {});
  assert.deepEqual(await a, { event: null });
  assert.deepEqual(await b, { event: null });
  assert.deepEqual(await close, { event: null });
});

test('the pipe correlates ordinary replies arriving in reverse order', async t => {
  const fixture = await framed(t);
  const ids = ['one', 'two', 'three'];
  const requests = ids.map(requestId => fixture.channel.request('file.stat',
    { root: '/test', path: 'item' }, acceptResult, { requestId, authIdentity: identity }));
  const all = Promise.all(requests);
  void all.catch(() => {});
  await fixture.awaitSent(3);
  for (const frame of [...fixture.sent].reverse()) fixture.reply(frame, { id: frame.request_id });
  assert.deepEqual(await all, ids.map(id => ({ id })));
});

test('an expired sent request leaves independent receipts usable', async t => {
  const fixture = await framed(t);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const stat = (requestId: string, replyTimeoutMs: number) => fixture.channel.request(
    'file.stat', { root: '/test', path: 'item' }, acceptResult, { requestId, authIdentity: identity, replyTimeoutMs });
  const first = assert.rejects(stat('expired', 5000), { dispatch_stage: 'sent', result_certainty: 'unknown' });
  const second = stat('live', 10000);
  await fixture.awaitSent(2);
  t.mock.timers.tick(5000);
  await first;
  fixture.reply(fixture.sent[0], {});
  fixture.reply(fixture.sent[1], { id: 'live' });
  assert.deepEqual(await second, { id: 'live' });
  fixture.channel.assertOpen();
});

test('paged replies must include a bounded opaque continuation on successful paged requests', { timeout: 25_000 }, async t => {
  const result = `send({ runtime_instance_id, request_id, operation,
    state: 'completed', result_certainty: 'known', result: { entries: [] }, page: { next_cursor: 'a'.repeat(32) } });`;
  const fixture = peer(t, result);
  const channel = await fixture.connect();
  const cursor = await channel.request('file.list', { root: '/test', path: '.' }, (_value, page) => page?.next_cursor,
    { requestId: 'paged', authIdentity: identity, page: { limit: 256 } });
  assert.equal(cursor, 'a'.repeat(32));
  await assert.rejects(channel.request('file.list', { root: '/test', path: '.' }, acceptResult, { requestId: 'unpaged', authIdentity: identity }),
    { code: 'DEVICE_PROTOCOL_VIOLATION' });
  assert(fixture.child.exitCode !== null || fixture.child.signalCode !== null);
  for (const behavior of [confirmation, result.replace("'a'.repeat(32)", "'x'.repeat(33)")]) {
    const malformed = peer(t, behavior);
    const connection = await malformed.connect();
    await assert.rejects(connection.request('file.list', { root: '/test', path: '.' }, acceptResult,
      { requestId: 'bad-page', authIdentity: identity, page: { limit: 256 } }), { code: 'DEVICE_PROTOCOL_VIOLATION' });
  }
});

test('lost receipts for directory mutations report RESULT_UNKNOWN with no replay', { timeout: 25_000 }, async t => {
  for (const action of ['mkdir', 'move', 'delete'] as const) {
    const fixture = peer(t, 'process.exit(0);');
    const channel = await fixture.connect();
    const file_mutation = action === 'move' ? { action, from: 'old', to: 'new', overwrite: false } : { action, path: 'entry' };
    const params = { root: '/test', file_mutation };
    await assert.rejects(channel.request('exec', params, acceptResult, { requestId: 'dispatched', authIdentity: identity }), {
      code: 'RESULT_UNKNOWN', dispatch_stage: 'sent', result_certainty: 'unknown', retryable: false,
    });
    await assert.rejects(channel.request('exec', params, acceptResult, { requestId: 'explicit-next-call', authIdentity: identity }), {
      code: 'DEVICE_UNAVAILABLE', dispatch_stage: 'not_sent', result_certainty: 'not_executed', retryable: false,
    });
  }
});

// --- Capacity: the command slot and the observation budget are declared, bounded
// resources. Both refuse at once instead of queueing, and neither is released by a
// caller that stopped waiting (private-ipc-capacity-recovery). -------------------

/** An in-memory peer: it records every framed request and lets a case answer one
 * specific request, so "the device saw nothing" and "exactly one frame" are facts
 * about bytes, not about timing. */
async function framed(t: TestContext, announcement: Record<string, unknown> = ready) {
  const sent: Array<Record<string, any>> = [];
  const waiting: Array<() => void> = [];
  const stdin = new Writable({ write(chunk, _encoding, done) {
    sent.push(JSON.parse(chunk.subarray(4)));
    for (const notify of waiting.splice(0)) notify();
    done();
  } });
  const stdout = new PassThrough();
  const child = Object.assign(new ChildProcess(), { stdin, stdout });
  const send = (value: unknown) => {
    const body = Buffer.from(JSON.stringify(value));
    const header = Buffer.alloc(4);
    header.writeUInt32BE(body.length);
    stdout.write(Buffer.concat([header, body]));
  };
  const connecting = LocalIpcChannel.connect(child, { deviceId, readyTimeoutMs: 10_000, timeoutMs: 10_000,
    pairing: localFramePairing() });
  send(announcement);
  const channel = await connecting;
  t.after(async () => {
    const closed = channel.close();
    child.emit('close', 0, null);
    await closed;
  });
  // Event-driven, with a deadline: a frame that never arrives is a clear failure, not a
  // hung suite. The deadline is an order of magnitude above the normal path.
  const awaitSent = async (count: number): Promise<void> => {
    const deadline = performance.now() + 5_000;
    while (sent.length < count) {
      const remaining = deadline - performance.now();
      if (remaining <= 0) assert.fail(`the device received ${sent.length} frames, expected at least ${count}`);
      await new Promise<void>(resolve => {
        const timer = setTimeout(resolve, remaining);
        waiting.push(() => { clearTimeout(timer); resolve(); });
      });
    }
  };
  const reply = (request: Record<string, any>, result: unknown) => send({
    runtime_instance_id: request.runtime_instance_id,
    request_id: request.request_id, operation: request.operation,
    state: 'completed', result_certainty: 'known', result });
  const settle = () => new Promise<void>(resolve => setImmediate(resolve));
  return { child, sent, send, channel, awaitSent, reply, settle };
}

test('an unanswered command or observation does not limit new frames', async t => {
  const followReady = { ...ready, terminal_follow: true };
  const fixture = await framed(t, followReady);
  const commands = Array.from({ length: 70 }, (_, index) => fixture.channel.request('file.stat',
    { root: '/test', path: 'item' }, acceptResult, { requestId: 'stat-' + index, authIdentity: identity }));
  const observations = Array.from({ length: 20 }, (_, index) => fixture.channel.observationNext(
    'stream-' + index, 'demand-' + index, value => value));
  const all = Promise.all([...commands, ...observations]);
  void all.catch(() => {});
  await fixture.awaitSent(90);
  for (const frame of [...fixture.sent].reverse()) fixture.reply(frame, { id: frame.request_id });
  const replies = await all;
  assert.deepEqual(replies[0], { id: 'stat-0' });
  assert.deepEqual(replies.at(-1), { id: 'demand-19' });
});

// DV-21's `shell_syntax` is a sentence, not an identifier, so the SDK must not measure it with the
// 256-code-point `id` bound it applies to `shell`. The ceiling is read from the generated frame
// schema -- the same declaration the Rust Device reads -- and never kept as a literal here or in the
// manifest. These cases run against a real fake device child through the full handshake.
const frameSchemaUrl = new URL(import.meta.resolve('@anywhere-x/device-protocol/contracts/device-local-frame.schema.json'));
const frameSchema = JSON.parse(readFileSync(frameSchemaUrl, 'utf8')) as {
  $defs: { local_ready: { properties: Record<string, { $ref?: string; maxLength?: number; minLength?: number; type?: string }> } };
};
const declaredSyntax = frameSchema.$defs.local_ready.properties.shell_syntax;
// The real DV-21 statement, the same text the Device's `powershell_rules::POWERSHELL_SYNTAX` carries.
const dv21Syntax = 'PowerShell: $env:NAME for environment variables; use ; and if ($?) for command sequencing '
  + '(&& is unavailable in Windows PowerShell 5.1). Windows PowerShell 5.1 needs explicitly authorized '
  + 'private temp for BOM-free UTF-8; unsupported strict no-write startup fails before the caller command.';
const shellProgram = 'C:\\Program Files\\PowerShell\\7\\pwsh.exe';

async function handshakeShell(t: TestContext, shell: string, shellSyntax: string) {
  // A ready frame that declares `exec`, so the shell pair is legitimately present. The write facts
  // the shared fixture carries are dropped: without `file.write` they would be refused for a
  // reason that has nothing to do with the shell.
  const frame = { ...ready, os: 'windows' as const, arch: 'x86_64',
    file_create_new: false, file_append: false, shell, shell_syntax: shellSyntax };
  const child = spawn(process.execPath, ['--input-type=module', '--eval', `
    const bytes = Buffer.from(JSON.stringify(${JSON.stringify(frame)}));
    const header = Buffer.alloc(4);
    header.writeUInt32BE(bytes.length);
    process.stdout.write(header.subarray(0, 2));
    process.stdout.write(header.subarray(2));
    process.stdout.write(bytes);
    process.stdin.resume();
  `], { stdio: ['pipe', 'pipe', 'ignore'], windowsHide: true });
  const closed = new Promise<void>(finish => child.once('close', () => finish()));
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    await closed;
  });
  try {
    const channel = await LocalIpcChannel.connect(child,
      { deviceId, readyTimeoutMs: 10_000, timeoutMs: 10_000, pairing: localFramePairing() });
    const declared = channel.ready.shell_syntax;
    await channel.close();
    return { ok: true as const, declared };
  } catch (error) {
    return { ok: false as const, code: (error as { code?: string }).code, message: error instanceof Error ? error.message : String(error) };
  }
}

test('the SDK reads the syntax ceiling from the generated schema, which states it apart from the id bound', () => {
  // The schema states its own bounds; `shell` keeps the shared id shape.
  assert.equal(declaredSyntax.$ref, undefined, 'shell_syntax must not borrow $defs/id');
  assert.equal(declaredSyntax.type, 'string');
  assert.equal(declaredSyntax.minLength, 1);
  assert.equal(declaredSyntax.maxLength, 512);
  assert.equal(frameSchema.$defs.local_ready.properties.shell.$ref, 'device-operations.schema.json#/$defs/id');
  // The pairing carries exactly that declaration, and the manifest carries no copy of it.
  const pairing = loadLocalFramePairing(new URL(import.meta.resolve('@anywhere-x/device-protocol/contracts/manifest.json')));
  assert.equal(pairing.shell_syntax_max, declaredSyntax.maxLength);
  assert.equal(pairing.shell_syntax_max, 512);
  const manifest = JSON.parse(readFileSync(new URL(import.meta.resolve('@anywhere-x/device-protocol/contracts/manifest.json')), 'utf8')) as Record<string, unknown>;
  assert.equal('shell_syntax_max' in manifest, false, 'the manifest carries no duplicate ceiling');
  // Pairing is by version: the manifest states its three versions and the operation count, and no digest.
  assert.deepEqual(Object.keys(manifest).sort(),
    ['local_ipc_version', 'operation_count', 'protocol_version', 'reverse_ipc_version']);
  for (const digest of ['contract_digest', 'local_frame_digest']) {
    assert.equal(Object.hasOwn(manifest, digest), false, `the manifest must not state ${digest}`);
  }
});

test('the real DV-21 statement fits the declared ceiling and is the one the id limit used to refuse', () => {
  assert.equal([...dv21Syntax].length, 289);
  assert.ok([...dv21Syntax].length <= localFramePairing().shell_syntax_max, 'the schema must admit DV-21\'s own statement');
  assert.ok([...dv21Syntax].length > 256, 'and it outgrows the id limit, which is why it needed its own');
});

test('a matching Ready that declares the DV-21 syntax statement is accepted by the channel', { timeout: 25_000 }, async t => {
  const result = await handshakeShell(t, shellProgram, dv21Syntax);
  assert.equal(result.ok, true, `a matching Ready must pair: ${result.ok ? '' : result.message}`);
  assert.equal(result.ok && result.declared, dv21Syntax);
});

test('the syntax ceiling admits 512 code points and refuses 513, counted in characters not bytes', { timeout: 25_000 }, async t => {
  assert.equal((await handshakeShell(t, shellProgram, 'x'.repeat(512))).ok, true, '512 is inside the ceiling');
  const past = await handshakeShell(t, shellProgram, 'x'.repeat(513));
  assert.equal(past.ok, false, '513 must be refused');
  assert.equal(past.ok === false && past.code, 'DEVICE_PROTOCOL_VIOLATION');
  assert.match(past.ok === false ? past.message : '', /capabilities are invalid/);
  // 200 three-byte characters is 600 UTF-8 bytes but only 200 code points, so it fits;
  // counting bytes would wrongly refuse it.
  assert.equal((await handshakeShell(t, shellProgram, '目录'.repeat(200))).ok, true, 'code points, not bytes');
});

test('an empty syntax statement and one carrying NUL are refused whatever the ceiling', { timeout: 25_000 }, async t => {
  const empty = await handshakeShell(t, shellProgram, '');
  assert.equal(empty.ok, false, 'an empty declaration is refused');
  assert.equal(empty.ok === false && empty.code, 'DEVICE_PROTOCOL_VIOLATION');
  const nul = await handshakeShell(t, shellProgram, 'x\0y');
  assert.equal(nul.ok, false, 'a NUL never travels');
  assert.equal(nul.ok === false && nul.code, 'DEVICE_PROTOCOL_VIOLATION');
});

test('an over-long shell path is still refused by the id limit', { timeout: 25_000 }, async t => {
  // The path is a separate member with its own 256 bound; the syntax ceiling must not widen it.
  const longPath = 'C:\\' + 'a'.repeat(260) + '.exe';
  const result = await handshakeShell(t, longPath, dv21Syntax);
  assert.equal(result.ok, false, 'a 267-code-point program path is not an id');
  assert.equal(result.ok === false && result.code, 'DEVICE_PROTOCOL_VIOLATION');
});

test('a frame schema without a usable shell_syntax bound fails pairing instead of guessing a ceiling', () => {
  // The ceiling is never defaulted: a dependency whose schema lost the bound cannot start a Device.
  // The reader takes the schema beside the manifest, so each broken schema is a real file paired
  // with a well-formed manifest, exactly as a damaged installation would present itself.
  const dir = mkdtempSync(join(tmpdir(), 'syntax-ceiling-'));
  try {
    const manifestUrl = pathToFileURL(join(dir, 'manifest.json'));
    writeFileSync(manifestUrl, JSON.stringify({ local_ipc_version: frameVersion }));
    const cases: Record<string, unknown> = {
      'no-bound': { $defs: { local_ready: { properties: { shell_syntax: { type: 'string' } } } } },
      'zero-bound': { $defs: { local_ready: { properties: { shell_syntax: { type: 'string', maxLength: 0 } } } } },
      'fraction-bound': { $defs: { local_ready: { properties: { shell_syntax: { type: 'string', maxLength: 1.5 } } } } },
      'string-bound': { $defs: { local_ready: { properties: { shell_syntax: { type: 'string', maxLength: '512' } } } } },
      'ref-bound': { $defs: { local_ready: { properties: { shell_syntax: { $ref: 'device-operations.schema.json#/$defs/id' } } } } },
      'no-ready': { $defs: {} },
    };
    for (const [name, schema] of Object.entries(cases)) {
      const schemaUrl = pathToFileURL(join(dir, name + '.schema.json'));
      writeFileSync(schemaUrl, JSON.stringify(schema));
      assert.throws(() => loadLocalFramePairing(manifestUrl, schemaUrl),
        { code: 'DEVICE_PROTOCOL_INCOMPATIBLE', message: /shell_syntax maxLength/ }, name);
    }
    // A manifest that is itself not pairable is reported as such: its own failure comes first,
    // so a broken schema can never mask the real reason, and a bad manifest never reads the schema.
    const otherVersion = pathToFileURL(join(dir, 'other-version.json'));
    writeFileSync(otherVersion, JSON.stringify({ local_ipc_version: frameVersion + 1 }));
    assert.throws(() => loadLocalFramePairing(otherVersion, pathToFileURL(join(dir, 'absent.schema.json'))),
      { code: 'DEVICE_PROTOCOL_INCOMPATIBLE', message: /only frames v/ });
    // With no schema supplied, the one beside the manifest is read; when it is absent, that is a
    // pairing failure too -- never a guessed ceiling.
    assert.throws(() => loadLocalFramePairing(manifestUrl),
      { code: 'DEVICE_PROTOCOL_INCOMPATIBLE', message: /frame schema/ });
  } finally { rmSync(dir, { force: true, recursive: true }); }
});
