// The private stdio Device frame has its own machine contract, and pairs on its version alone.
// These regressions pin what makes that sound: the shipped versions are the machine schema's own and
// not a second authority, a ready frame speaking another version is not this frame, no digest of the
// frame is carried anywhere, and regeneration is byte-idempotent.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const packageRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const root = path.resolve(packageRoot, '../..');
const authority = path.join(root, 'semantic/specs/04-device/contracts');
const shipped = path.join(packageRoot, 'contracts');
const read = (file) => JSON.parse(readFileSync(file, 'utf8'));

const operations = read(path.join(authority, 'device-operations.schema.json'));
const authorization = read(path.join(authority, 'device-authorization.schema.json'));
const identity = read(path.join(root, 'semantic/specs/05-sdk/contracts/deployment-identity.schema.json'));
const local = read(path.join(authority, 'device-local-frame.schema.json'));
const reverse = read(path.join(authority, 'reverse-host-ipc.schema.json'));
const manifest = read(path.join(shipped, 'manifest.json'));

const outputs = [
  'device-operations.schema.json', 'device-authorization.schema.json', 'deployment-identity.schema.json',
  'device-endpoints.schema.json', 'device-local-frame.schema.json', 'reverse-host-ipc.schema.json', 'manifest.json',
];
const snapshot = () => Object.fromEntries([
  ...outputs.map((name) => [path.join(shipped, name), readFileSync(path.join(shipped, name))]),
  [path.join(packageRoot, 'src/generated.ts'), readFileSync(path.join(packageRoot, 'src/generated.ts'))],
]);

test('the pairing versions are exactly the machine schema, not a parallel authority, and no digest is carried', () => {
  // The shipped copy must be the same document the versions are read from, byte for byte.
  const copied = read(path.join(shipped, 'device-local-frame.schema.json'));
  assert.deepEqual(copied, local);
  assert.equal(readFileSync(path.join(shipped, 'device-local-frame.schema.json'), 'utf8'), `${JSON.stringify(local, null, 2)}\n`);
  // The pairing switch and the protocol version come from the frame itself, never a second constant.
  assert.equal(manifest.local_ipc_version, local['x-local-binding'].ipc_version);
  assert.equal(manifest.local_ipc_version, local.$defs.local_ready.properties.ipc_version.const);
  assert.equal(manifest.protocol_version, local['x-local-binding'].protocol_version);
  assert.equal(manifest.protocol_version, operations.$defs.request.properties.protocol_version.const);
  assert.equal(local.$defs.local_ready.properties.protocol_version.const, manifest.protocol_version);
  assert.equal(local.$defs.local_request.properties.protocol_version.const, manifest.protocol_version);
  assert.equal(local.$defs.observation_request.properties.protocol_version.const, manifest.protocol_version);
  // The private reverse host IPC pairs on its own version, read from its schema the same way.
  assert.equal(manifest.reverse_ipc_version, reverse.$defs.initialize.properties.ipc_version.const);
  // The version is the whole of pairing, so it is a positive integer stated in the manifest and nowhere else.
  for (const name of ['protocol_version', 'local_ipc_version', 'reverse_ipc_version']) {
    assert.ok(Number.isInteger(manifest[name]) && manifest[name] >= 1, `${name} must be a positive integer`);
  }
  assert.deepEqual(Object.keys(manifest).sort(), ['local_ipc_version', 'operation_count', 'protocol_version', 'reverse_ipc_version']);
  // Pairing is by version: no digest of either contract is carried by the manifest or named by a schema.
  for (const name of ['contract_digest', 'local_frame_digest']) {
    assert.equal(name in manifest, false, `the manifest must not carry ${name}`);
    for (const [label, document] of [['local', local], ['operations', operations], ['authorization', authorization], ['identity', identity]]) {
      assert.equal(JSON.stringify(document).includes(name), false, `${label} must not name ${name}`);
    }
  }
  assert.equal('digest_field' in local['x-local-binding'], false);
});

test('named local directory facts use the protocol directory shape', () => {
  assert.ok(local.$defs.local_ready.required.includes('directories'));
  assert.deepEqual(local.$defs.local_ready.properties.directories, {
    $ref: 'device-operations.schema.json#/$defs/directories',
  });
});

test('private fingerprints omit the network device ID and share the other fields', () => {
  const localProjection = local.$defs.local_request_fingerprint_projection;
  const httpProjection = operations.$defs.request_fingerprint_projection;
  assert.deepEqual(Object.keys(localProjection.properties).sort(), Object.keys(httpProjection.properties).filter(k => k !== 'device_id').sort());
  assert.deepEqual([...localProjection.required].sort(), httpProjection.required.filter(k => k !== 'device_id').sort());
  // Identical definition for every key the private channel really carries. The private frame points at
  // the same definitions by file name because it lives beside device-operations; compare by fragment.
  const target = (ref) => ref.split('#')[1];
  const nonNull = (schema) => {
    const branches = schema.oneOf;
    return Array.isArray(branches) ? branches.find((branch) => branch.type !== 'null') : schema;
  };
  for (const key of ['protocol_version', 'runtime_instance_id', 'request_id', 'operation', 'params', 'auth_identity']) {
    const mine = nonNull(localProjection.properties[key]);
    const theirs = nonNull(httpProjection.properties[key]);
    if (mine.$ref) assert.equal(target(mine.$ref), target(theirs.$ref), key);
    else assert.deepEqual(mine, theirs, key);
  }
  // The private channel always names its Runtime: the private channel always carries runtime_instance_id,
  // so it is a plain id there rather than "id or null" as on the nullable HTTP projection.
  assert.deepEqual(localProjection.properties.runtime_instance_id, { $ref: 'device-operations.schema.json#/$defs/id' });
  assert.equal(target(localProjection.properties.runtime_instance_id.$ref), target(httpProjection.properties.runtime_instance_id.oneOf[0].$ref));
  // ... and only the three admission-clock keys differ, as constant null.
  for (const key of ['admission_clock_id', 'admission_sample_id', 'admission_deadline_at']) {
    assert.deepEqual(localProjection.properties[key], { type: 'null' }, key);
  }
  // auth_identity is the very same $def, not a look-alike.
  assert.equal(target(localProjection.properties.auth_identity.$ref), target(httpProjection.properties.auth_identity.$ref));
  assert.equal(target(localProjection.properties.auth_identity.$ref), '/$defs/fingerprint_auth_identity');
  // The request frame is the HTTP request minus the authorization envelope and the admission clock.
  const request = new Set(Object.keys(local.$defs.local_request.properties));
  for (const forbidden of ['device_id', 'authorization', 'admission_clock_id', 'admission_sample_id', 'admission_deadline_at']) {
    assert.equal(request.has(forbidden), false, forbidden);
  }
  assert.equal(local.$defs.local_request.additionalProperties, false);
  assert.equal(target(local.$defs.local_request.properties.auth_identity.$ref), '/$defs/fingerprint_auth_identity');
});

test('the private frame and the HTTP contract carry independent versions, so one can change alone', () => {
  // The two contracts are paired by two numbers, and only by those numbers. A change confined to the
  // private frame is therefore expressed by raising ipc_version and nothing else: the HTTP contract's
  // protocol_version does not move, and no shared value ties them together.
  const binding = local['x-local-binding'];
  assert.equal(binding.protocol_version, manifest.protocol_version);
  assert.equal(binding.ipc_version, manifest.local_ipc_version);
  assert.deepEqual(Object.keys(binding).sort(), ['ipc_version', 'pairing', 'protocol_version']);
  // A private-frame-only edit lands as a raised ipc_version: the frame's version moves, and only it.
  const edited = structuredClone(local);
  edited.$defs.local_ready.properties.ipc_version.const += 1;
  edited['x-local-binding'].ipc_version = edited.$defs.local_ready.properties.ipc_version.const;
  assert.notEqual(edited['x-local-binding'].ipc_version, binding.ipc_version);
  assert.equal(edited['x-local-binding'].protocol_version, manifest.protocol_version);
  assert.equal(operations.$defs.request.properties.protocol_version.const, manifest.protocol_version);
  // A version is one number stated in two places that must agree; the build refuses it when they drift.
  const drifted = structuredClone(local);
  drifted['x-local-binding'].ipc_version += 1;
  assert.notEqual(drifted['x-local-binding'].ipc_version, drifted.$defs.local_ready.properties.ipc_version.const);
});

test('the shipped private frame validates as a ready frame only when it speaks the pairing versions', async () => {
  // The frame shape comes from the machine schema alone; the generator adds no second constant
  // authority. The three sides read the versions from the manifest and each compares them by strict
  // equality at the handshake. That comparison is the whole of pairing.
  const ready = { type: 'ready', ipc_version: manifest.local_ipc_version, protocol_version: manifest.protocol_version,
    runtime_instance_id: 'r', runtime_version: 'v', os: 'darwin', arch: 'arm64',
    sandbox: 'none', sandbox_reason: '', request_dedupe: false, file_stat_hash: false, file_create_new: false, file_append: false,
    max_frame_bytes: 1024, max_file_bytes: 1, max_file_write_bytes: 1, directories: {} };
  const { Ajv2020 } = await import('ajv/dist/2020.js');
  const ajv = new Ajv2020({ strict: false });
  for (const schema of [identity, authorization, operations, local]) ajv.addSchema(schema);
  const validateReady = ajv.compile({ $ref: local.$id + '#/$defs/local_ready' });
  assert.equal(validateReady(ready), true, JSON.stringify(validateReady.errors));
  assert.equal(validateReady({ ...ready, device_id: 'legacy' }), false);
  // The version decides: another ipc version, another protocol version, or none, is not this frame.
  for (const other of [manifest.local_ipc_version - 1, manifest.local_ipc_version + 1]) {
    assert.equal(validateReady({ ...ready, ipc_version: other }), false, `ipc_version ${other} is not this frame`);
  }
  for (const other of [manifest.protocol_version - 1, manifest.protocol_version + 1]) {
    assert.equal(validateReady({ ...ready, protocol_version: other }), false, `protocol_version ${other} is not this frame`);
  }
  const { ipc_version: _noIpc, ...withoutIpc } = ready;
  const { protocol_version: _noProtocol, ...withoutProtocol } = ready;
  assert.equal(validateReady(withoutIpc), false);
  assert.equal(validateReady(withoutProtocol), false);
  // A digest has no place on this frame: the shape itself refuses one, so no handshake ever compares it.
  assert.equal(validateReady({ ...ready, local_frame_digest: '0'.repeat(64) }), false);
  assert.equal(validateReady({ ...ready, contract_digest: '0'.repeat(64) }), false);
  // No generated constant shadows the manifest: the frame's pairing facts live in exactly one place.
  const generated = await import('../dist/generated.js');
  for (const name of ['DEVICE_LOCAL_IPC_VERSION', 'DEVICE_LOCAL_PROTOCOL_VERSION', 'DEVICE_LOCAL_FRAME_DIGEST']) {
    assert.equal(name in generated, false, name + ' would be a second authority beside the manifest');
  }
});

test('regeneration is byte-idempotent and keeps the shipped contracts unchanged', (t) => {
  const before = snapshot();
  const run = () => {
    const child = spawnSync(process.execPath, [path.join(packageRoot, 'scripts/build-contracts.mjs')], { cwd: packageRoot, encoding: 'utf8' });
    assert.equal(child.status, 0, child.stderr || child.stdout);
    return child.stdout;
  };
  const first = run();
  const once = snapshot();
  const stamps = Object.keys(once).map((file) => statSync(file).mtimeMs);
  const second = run();
  const twice = snapshot();
  // Identical bytes on both runs, and identical stdout summary.
  assert.deepEqual(Object.keys(once).sort(), Object.keys(twice).sort());
  for (const file of Object.keys(once)) assert.deepEqual(twice[file], once[file], file);
  assert.equal(second, first);
  // writeIfChanged must not rewrite an already-correct file: Cargo keys freshness off these mtimes.
  assert.deepEqual(Object.keys(twice).map((file) => statSync(file).mtimeMs), stamps);
  // And the trees we started from were already the generator's own output.
  for (const file of Object.keys(before)) assert.deepEqual(once[file], before[file], file);
  const summary = JSON.parse(first);
  assert.equal(summary.protocol_version, manifest.protocol_version);
  assert.deepEqual(Object.keys(summary).sort(), ['local_ipc_version', 'operation_count', 'protocol_version', 'reverse_ipc_version', 'source']);
  assert.equal(summary.local_ipc_version, manifest.local_ipc_version);
  assert.equal(summary.reverse_ipc_version, manifest.reverse_ipc_version);
  // Nothing else is published into the contracts directory: no stray private schema copies.
  assert.deepEqual(readdirSync(shipped).sort(), outputs.slice().sort());
  t.diagnostic(`protocol_version=${summary.protocol_version} local_ipc_version=${summary.local_ipc_version}`);
});

// DV-21's Windows syntax statement is a sentence, not an identifier, so it must not inherit
// $defs/id's 256-code-point ceiling. The bound is declared once, in the machine schema, and both
// consumers read it from there: the SDK through the published `contracts/*` export, the Rust Device
// through `include_str!`. No manifest field and no code constant repeats the number.
test('shell_syntax has its own bounded text and does not borrow the shared id ceiling', () => {
  const syntax = local.$defs.local_ready.properties.shell_syntax;
  const id = operations.$defs.id;
  assert.equal(syntax.$ref, undefined, 'shell_syntax must state its own bounds, not $ref the 256-capped id');
  assert.equal(syntax.type, 'string');
  assert.equal(syntax.minLength, 1, 'a non-empty declaration is required');
  assert.equal(syntax.maxLength, 512);
  // The two facts this test exists to separate: the id ceiling stays where it was, and the syntax
  // ceiling is strictly larger, so a shift in one cannot silently move the other.
  assert.equal(id.maxLength, 256);
  assert.ok(syntax.maxLength > id.maxLength);
  // `shell` keeps the id shape: it is the absolute program path, still an identifier-like string.
  assert.equal(local.$defs.local_ready.properties.shell.$ref, 'device-operations.schema.json#/$defs/id');
  // No second copy in the pairing document.
  assert.equal('shell_syntax_max' in manifest, false, 'the manifest carries no duplicate ceiling');
});

test('the generated schema enforces 512 code points and accepts the DV-21 statement', async () => {
  const { Ajv2020 } = await import('ajv/dist/2020.js');
  const ajv = new Ajv2020({ strict: false });
  for (const schema of [identity, authorization, operations, local]) ajv.addSchema(schema);
  const validateReady = ajv.compile({ $ref: local.$id + '#/$defs/local_ready' });
  const ready = (shellSyntax) => ({ type: 'ready', ipc_version: manifest.local_ipc_version, protocol_version: manifest.protocol_version,
    runtime_instance_id: 'r', runtime_version: 'v', os: 'windows', arch: 'x86_64',
    sandbox: 'none', sandbox_reason: '', shell: 'C:\\Program Files\\PowerShell\\7\\pwsh.exe',
    shell_syntax: shellSyntax, request_dedupe: false, file_stat_hash: false, file_create_new: false, file_append: false,
    max_frame_bytes: 1024, max_file_bytes: 1, max_file_write_bytes: 1, directories: {} });
  // 512 is inside the ceiling; 513 is not. Counted in code points, so a 300-character string of
  // 3-byte characters is still under the limit while being 900 UTF-8 bytes.
  assert.equal(validateReady(ready('x'.repeat(512))), true, JSON.stringify(validateReady.errors));
  assert.equal(validateReady(ready('x'.repeat(513))), false, 'one past the ceiling must be refused');
  assert.equal(validateReady(ready('目录'.repeat(150))), true, 'code points, not bytes');
  assert.equal(validateReady(ready('')), false, 'an empty declaration is refused');
  // The real DV-21 statement, the same text the Device's `powershell_rules::POWERSHELL_SYNTAX`
  // carries, must fit. Only its length is restated here; the sentence lives in the Rust constant.
  const dv21 = 'PowerShell: $env:NAME for environment variables; use ; and if ($?) for command sequencing '
    + '(&& is unavailable in Windows PowerShell 5.1). Windows PowerShell 5.1 needs explicitly authorized '
    + 'private temp for BOM-free UTF-8; unsupported strict no-write startup fails before the caller command.';
  assert.equal([...dv21].length, 289);
  assert.equal(validateReady(ready(dv21)), true, 'DV-21\'s own statement must validate');
});
