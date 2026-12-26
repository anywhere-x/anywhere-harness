// Usage: node packages/engine/crates/device-executor/tests/http_file_profile.mjs DEVICE_BINARY [SDK_INDEX]
import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { chmod, mkdir, mkdtemp, readFile, readdir, realpath, rm, stat, symlink, truncate, writeFile } from 'node:fs/promises';
import { request } from 'node:http';
import { createServer } from 'node:https';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';

const binary = process.argv[2];
assert(binary, 'Pass the freshly built Rust Device executable');
const sdk = process.argv[3]
  ? pathToFileURL(resolve(process.argv[3])).href
  : new URL('../../../../engine-sdk/dist/index.js', import.meta.url).href;
const { connectDevice, connectDeviceRequestClient, DEVICE_PROTOCOL_VERSION } = await import(sdk);
const fixture = await realpath(await mkdtemp(join(tmpdir(), 'rust-device-https-')));
const credential = randomBytes(32).toString('base64url');
const credentialPath = join(fixture, 'credential.digest');
const certificate = join(fixture, 'ca.pem');
const key = join(fixture, 'key.pem');
const deviceId = 'rust-device-tls-fixture';
const requestPaths = new Set();
const work = join(fixture, 'work');
const outside = join(fixture, 'outside');
let processHandle, exited, proxy;

function openssl(args) {
  execFileSync('/usr/bin/openssl', args, { stdio: 'ignore', timeout: 10_000 });
}

// One `directory-v1` member (DV-14): kind (1 byte), execute bits (2), path
// length (4), path, content length (8), content. `directory: true` makes the
// empty-directory member; an implied directory needs no member of its own.
const ARCHIVE_MAGIC = Buffer.from('DIRV\x01', 'latin1');
function member(path, bytes = Buffer.from('fixture'), { directory = false } = {}) {
  const label = Buffer.from(path);
  const header = Buffer.alloc(7);
  header.writeUInt8(directory ? 0 : 1, 0);
  header.writeUInt16LE(0, 1);
  header.writeUInt32LE(label.length, 3);
  const length = Buffer.alloc(8);
  length.writeBigUInt64LE(BigInt(directory ? 0 : bytes.length));
  return Buffer.concat([header, label, length, directory ? Buffer.alloc(0) : bytes]);
}
const archiveOf = (...members) => Buffer.concat([ARCHIVE_MAGIC, ...members]);

async function boot() {
  await writeFile(credentialPath, createHash('sha256').update(credential).digest('hex'), { mode: 0o600 });
  processHandle = spawn(resolve(binary), ['http', '--listen', '127.0.0.1:0', '--device-id', deviceId,
    '--credential-sha256-file', credentialPath], { stdio: ['ignore', 'pipe', 'ignore'] });
  exited = once(processHandle, 'exit');
  const lines = createInterface({ input: processHandle.stdout });
  const [line] = await Promise.race([
    once(lines, 'line', { signal: AbortSignal.timeout(10_000) }),
    exited.then(() => { throw new Error('Device exited before listening'); }),
  ]);
  lines.close();
  const listening = JSON.parse(line);
  assert.equal(listening.type, 'listening');
  assert.match(listening.address, /^127\.0\.0\.1:\d+$/);
  assert.equal(Object.hasOwn(listening, 'profile_ready'), false);
  return `http://${listening.address}`;
}

async function startTls(upstream) {
  openssl(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1', '-subj', '/CN=127.0.0.1',
    '-addext', 'basicConstraints=critical,CA:TRUE', '-addext', 'subjectAltName=IP:127.0.0.1',
    '-keyout', key, '-out', certificate]);
  const cert = await readFile(certificate);
  proxy = createServer({ key: await readFile(key), cert, minVersion: 'TLSv1.2' }, (incoming, outgoing) => {
    const headers = { ...incoming.headers, host: new URL(upstream).host, connection: 'close' };
    requestPaths.add(`${incoming.method} ${incoming.url}`);
    const forwarded = request(new URL(incoming.url, upstream), { method: incoming.method, headers }, reply => {
      outgoing.writeHead(reply.statusCode, reply.headers);
      reply.pipe(outgoing);
    });
    forwarded.on('error', () => { outgoing.statusCode = 502; outgoing.end(); });
    outgoing.on('close', () => forwarded.destroy());
    incoming.pipe(forwarded);
  });
  proxy.listen(0, '127.0.0.1');
  await once(proxy, 'listening');
  return { endpoint: `https://127.0.0.1:${proxy.address().port}`, tlsCaPem: cert.toString() };
}

async function exercise(tls) {
  const authContext = { kind: 'direct_device', authorization_context_id: 'tls-fixture-context' };
  const options = { ...tls, credential, authContext, root: work, stableDeviceId: deviceId, timeoutMs: 40_000 };
  await assert.rejects(connectDevice({ ...options, credential: 'wrong-fixture-credential' }), { code: 'CREDENTIAL_INVALID' });
  await assert.rejects(connectDevice({ ...options, tlsCaPem: undefined }), { code: 'DEVICE_TLS_VERIFICATION_FAILED' });
  const device = await connectDevice(options);
  const facts = device.verifiedCapabilities;
  // Pairing is by the protocol version (DV-26): the facts state it and name no digest.
  assert.equal(facts.protocol_version, DEVICE_PROTOCOL_VERSION);
  assert.equal(facts.contract_digest, undefined);
  assert.equal(facts.device_id, deviceId);
  assert.equal(Object.hasOwn(facts, 'kind'), false);
  assert.ok(['none', 'seatbelt', 'bubblewrap', 'windows-acl-write'].includes(facts.sandbox));
  assert.equal(facts.scan_no_follow_symlinks, true);
  assert.equal(facts.file_create_new, true);
  assert.equal(facts.request_dedupe, false);
  assert.equal(facts.directory_status.tmp, 'available');
  assert.equal(await realpath(facts.directories.tmp), facts.directories.tmp);
  assert.equal(facts.admission_clock.runtime_instance_id, facts.runtime_instance_id);

  // The SDK's raw request client uses the same TLS transport and obtains its own
  // admission samples for operations outside the friendly file API.
  const raw = await connectDeviceRequestClient({ ...options, authorizationContext: authContext, expectedStableDeviceId: deviceId });
  const send = async (operation, params) => raw.send(await raw.prepare(operation, params, { requestId: randomUUID() }));
  const call = async (operation, params) => {
    const reply = await send(operation, params);
    assert.equal(reply.state, 'completed', `${operation} failed: ${reply.error?.code}`);
    assert.equal(reply.result_certainty, 'known');
    return reply.result;
  };
  assert.equal(typeof facts.shell, 'string');
  assert.equal(typeof facts.shell_syntax, 'string');
  const executed = await call('exec', {
    root: work, cwd: work, command: 'exit 0', timeout_ms: 1000, max_output_bytes: 0,
    background_on_budget: false, policy: { apply_sandbox: false, outside_sandbox: false },
  });
  assert.equal(executed.exit_code, 0);
  assert.equal(executed.backgrounded, false);

  await device.files.mkdir('../outside/files');
  const logical = '../outside/files/raw.bin';
  const bytes = Buffer.from([0, 0xff, 0x5a, 0x07]);
  const hash = createHash('sha256').update(bytes).digest('hex');
  const written = await device.files.write(logical, bytes, { createNew: true });
  assert.equal(written.content_hash, hash);
  await assert.rejects(device.files.write(logical, bytes, { createNew: true }), { code: 'FILE_CONFLICT' });
  await assert.rejects(device.files.write('missing/../not-created', bytes, { createNew: true }), {
    code: 'PATH_NOT_FOUND', result_certainty: 'not_executed',
  });
  await assert.rejects(device.files.write('directory-form/', bytes), {
    code: 'NOT_A_FILE', result_certainty: 'not_executed',
  });
  assert.deepEqual(await readdir(work), []);
  const absolute = join(outside, 'files', 'raw.bin');
  const metadata = await device.files.stat(absolute, { withHash: true });
  assert.equal(metadata.content_hash, hash);
  assert.equal(metadata.resolved_path, absolute);
  assert.equal(metadata.size, bytes.length);
  assert.deepEqual(Buffer.from((await device.files.read(logical, { offset: 1, length: 2 })).bytes), bytes.subarray(1, 3));
  await device.files.move(logical, '../outside/files/moved.bin');
  const listing = await device.files.list(join(outside, 'files'));
  assert.deepEqual(listing.entries.map(entry => entry.name), ['moved.bin']);
  assert.deepEqual(await device.files.delete('../outside/files/moved.bin'), { deleted: true });
  assert.equal((await device.files.stat(logical)).exists, false);
  for (let index = 0; index < 260; index++) await writeFile(join(outside, 'files', String(index)), '');
  assert.equal((await device.files.list(join(outside, 'files'))).entries.length, 260);

  const source = join(outside, 'source');
  await mkdir(join(source, 'sub'), { recursive: true });
  await mkdir(join(source, 'ignored'));
  await mkdir(join(source, 'node_modules'));
  await writeFile(join(source, '.gitignore'), 'ignored/\n');
  await writeFile(join(source, 'note.txt'), 'one\nneedle root\n');
  await writeFile(join(source, 'sub/deep.txt'), 'needle nested\n');
  await writeFile(join(source, 'sub/long.txt'), `needle ${'q'.repeat(2500)}\n`);
  await writeFile(join(source, 'ignored/private.txt'), 'needle ignored\n');
  await writeFile(join(source, 'node_modules/dependency.txt'), 'needle dependency\n');
  await symlink(join(source, 'ignored'), join(source, 'alias'));
  await writeFile(join(source, 'large.txt'), '');
  await truncate(join(source, 'large.txt'), 10 * 1024 * 1024 + 1);
  const searched = await call('search', { root: work, path: '../outside/source', pattern: '^needle', include: '*.txt', max_matches: 10 });
  assert.deepEqual(searched.matches.map(hit => [hit.path, hit.line_number]), [['note.txt', 2], ['sub/deep.txt', 1], ['sub/long.txt', 1]]);
  assert(searched.matches[2].line.endsWith('[line truncated]'));
  assert.deepEqual(searched.skipped_oversized, ['large.txt']);
  assert.equal(searched.budget_exceeded, false);
  assert.equal(searched.truncated, false);
  assert.equal((await call('search', { root: work, path: source, pattern: 'needle', include: '*.txt', max_matches: 1 })).truncated, true);
  assert.equal((await call('search', { root: work, path: join(source, 'ignored'), pattern: 'needle', include: '*.txt', max_matches: 1 })).matches[0].path, 'private.txt');
  const globbed = await call('glob', { root: work, path: source, pattern: '**/[dn]*.txt' });
  assert.deepEqual(globbed.paths, ['note.txt', 'sub/deep.txt']);
  const invalidRegex = await send('search', { root: work, path: source, pattern: '(', include: '*', max_matches: 1 });
  assert.equal(invalidRegex.error.code, 'INVALID_ARGUMENT');

  const packSource = join(outside, 'archive');
  await mkdir(join(packSource, 'nested'), { recursive: true });
  await mkdir(join(packSource, 'empty-dir'));
  await writeFile(join(packSource, 'file.bin'), bytes);
  await writeFile(join(packSource, 'nested/file.txt'), 'example');
  // `asset.pack` knows one archive format, directory-v1: the magic, then every
  // member with its kind, execute bits, path and bytes. Empty directories are
  // members of their own. There is no `format` parameter and no `format` in
  // the receipt (DV-14).
  const packed = await call('asset.pack', { root: work, path: packSource });
  const archive = Buffer.from(packed.data_b64, 'base64');
  assert.deepEqual(Object.keys(packed).sort(), ['byte_length', 'content_hash', 'data_b64', 'delivery']);
  assert.equal(packed.delivery, 'inline');
  assert.equal(packed.byte_length, archive.length);
  assert.deepEqual(archive, archiveOf(
    member('empty-dir', undefined, { directory: true }),
    member('file.bin', bytes),
    member('nested', undefined, { directory: true }),
    member('nested/file.txt', Buffer.from('example')),
  ));
  assert.equal(packed.content_hash, createHash('sha256').update(archive).digest('hex'));
  // `name` is the complete relative path under the data root, declared by the
  // caller. The device checks path safety only: a path with no asset prefix
  // and one deep under `assets/` land alike (DV-14).
  const unpack = (name, data_b64 = packed.data_b64) => call('asset.unpack', { root: outside, name, data_b64 });
  const plain = await unpack('plain/dir/v1');
  assert.equal(plain.path, join(outside, 'plain/dir/v1'));
  assert.equal(plain.content_hash, packed.content_hash);
  // Two concurrent landings of the same declared path with the same bytes are
  // handed one and the same directory: the data root holds one copy.
  const version = join(outside, 'assets/skills/example/v1');
  const copies = await Promise.all([0, 1].map(() => unpack('assets/skills/example/v1')));
  assert.equal(copies[0].path, copies[1].path);
  for (const { path } of copies) {
    assert.equal(path, version);
    assert.deepEqual(Object.keys(plain).sort(), ['content_hash', 'path']);
    assert.deepEqual(await readFile(join(path, 'file.bin')), bytes);
    assert.equal(await readFile(join(path, 'nested/file.txt'), 'utf8'), 'example');
    assert.deepEqual(await readdir(join(path, 'empty-dir')), []);
  }
  for (const malformed of [
    archiveOf(member('../escape')), archiveOf(member('/escape')),
    archiveOf(member('same'), member('same')),
    archiveOf(member('file'), member('file/child')),
    archiveOf(member('file/child'), member('file')),
    archiveOf(member('dir', undefined, { directory: true }), member('dir', undefined, { directory: true })),
    archive.slice(0, archive.length - 1),
    ARCHIVE_MAGIC.subarray(0, 4),
    // A header cut off inside its fixed part.
    archiveOf(member('file')).subarray(0, ARCHIVE_MAGIC.length + 10),
    // A file member carrying bits other than the execute bits.
    archiveOf(member('file').subarray(0, 1), Buffer.from([0x44]), Buffer.from(member('file').subarray(2))),
    // A member whose kind is neither directory nor regular file.
    archiveOf(Buffer.concat([Buffer.from([2]), member('link').subarray(1)])),
    // The retired `mcp-directory-v1` header is not this format.
    Buffer.concat([Buffer.from('MCPD\x01', 'latin1'), archive.subarray(5)]),
  ]) {
    const rejected = await send('asset.unpack', { root: outside, name: 'assets/skills/example/v1', data_b64: malformed.toString('base64') });
    assert.equal(rejected.error.code, 'INVALID_ARGUMENT');
    assert.equal(rejected.result_certainty, 'not_executed');
  }
  // Two layers read the one contract. A request whose shape it no longer
  // admits — a `format` member on either primitive, an empty `name` — is
  // refused by the SDK before it is sent: nothing reaches the Device. A name
  // that is well-shaped but not a safe path is the Device's own to refuse
  // (DV-14): it reaches the Device and comes back `INVALID_ARGUMENT`, with
  // nothing written.
  const prepared = async (operation, params) => {
    try { await raw.prepare(operation, params, { requestId: randomUUID() }); return null; }
    catch (error) { return error; }
  };
  for (const [operation, params] of [
    ['asset.pack', { root: work, path: packSource, format: 'mcp-directory-v1' }],
    ['asset.unpack', { root: outside, name: 'assets/skills/refused/v1', data_b64: packed.data_b64, format: 'mcp-directory-v1' }],
    ['asset.unpack', { root: outside, name: '', data_b64: packed.data_b64 }],
  ]) {
    const refused = await prepared(operation, params);
    assert(refused, `${operation} with a retired member was prepared for sending`);
    assert.equal(refused.code, 'INVALID_ARGUMENT', `${operation} ${JSON.stringify(params.name ?? '')}`);
  }
  for (const name of [
    '../outside/assets/skills/refused/v1',
    'assets/skills/refused/../../v1',
    'assets/skills/refused/../v1',
    'assets/skills/refused/v1/..',
  ]) {
    const refused = await send('asset.unpack', { root: outside, name, data_b64: packed.data_b64 });
    assert.equal(refused.error.code, 'INVALID_ARGUMENT', name);
    assert.equal(refused.result_certainty, 'not_executed', name);
  }
  // An empty segment and a trailing separator are well-shaped strings that
  // are not safe paths only once the Device reads them as a path.
  for (const name of ['assets//skills/refused/v1', 'assets/skills/refused/v1/', 'assets/skills/./refused/v1']) {
    const outcome = await send('asset.unpack', { root: outside, name, data_b64: packed.data_b64 }).catch(error => error);
    const code = outcome?.error?.code ?? outcome?.code;
    assert.equal(code, 'INVALID_ARGUMENT', name);
  }
  assert(!existsSync(join(outside, 'assets/skills/refused')));
  assert.deepEqual((await readdir(join(outside, 'assets/skills'))).sort(), ['example']);
  // The archive root is implicit: a member-less archive is an empty directory.
  const empty = await call('asset.unpack', { root: outside, name: 'assets/skills/empty/v1', data_b64: ARCHIVE_MAGIC.toString('base64') });
  assert.equal(empty.path, join(outside, 'assets/skills/empty/v1'));
  assert.deepEqual(await readdir(empty.path), []);
  assert.equal(empty.content_hash, createHash('sha256').update(ARCHIVE_MAGIC).digest('hex'));
  assert.deepEqual((await readdir(join(outside, 'assets/skills/example'))).sort(), ['v1']);
  assert.deepEqual((await readdir(join(outside, 'assets/skills'))).sort(), ['empty', 'example']);
  // Execute bits survive the transfer (the member carries 0111 of the mode).
  await chmod(join(packSource, 'file.bin'), 0o755);
  const executable = await call('asset.pack', { root: work, path: packSource });
  const program = await unpack('assets/mcp/program-fixture/v2', executable.data_b64);
  assert.equal(program.path, join(outside, 'assets/mcp/program-fixture/v2'));
  assert.equal(program.content_hash, executable.content_hash);
  assert.deepEqual(await readdir(join(program.path, 'empty-dir')), []);
  assert.deepEqual(await readFile(join(program.path, 'file.bin')), bytes);
  assert.equal((await stat(join(program.path, 'file.bin'))).mode & 0o777, 0o711);
  assert.equal((await stat(join(program.path, 'nested/file.txt'))).mode & 0o777, 0o600);
  assert.equal((await stat(program.path)).mode & 0o777, 0o700);
  assert.deepEqual((await readdir(join(outside, 'assets'))).sort(), ['mcp', 'skills']);
  assert.deepEqual([...requestPaths].sort(), ['GET /v1/device/identity', 'POST /v1/device']);
}

try {
  await chmod(fixture, 0o700);
  await mkdir(work);
  await mkdir(outside);
  const upstream = await boot();
  await exercise(await startTls(upstream));
  processHandle.kill('SIGTERM');
  assert.deepEqual(await exited, [0, null]);
  console.log(`Rust Device 协议 ${DEVICE_PROTOCOL_VERSION} 的 SDK HTTPS 握手与全部文件原语通过`);
} finally {
  if (proxy) {
    proxy.closeAllConnections();
    await new Promise(resolveClosed => proxy.close(resolveClosed));
  }
  if (processHandle?.exitCode === null && processHandle?.signalCode === null) {
    processHandle.kill('SIGTERM');
    await exited;
  }
  await rm(fixture, { recursive: true, force: true });
}
