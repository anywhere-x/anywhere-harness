// The private stdio Device frame has its own machine contract and its own digest. These regressions
// pin three properties: the generated pairing values match the machine schema, a change that touches
// only the private frame cannot move the HTTP contract_digest, and regeneration is byte-idempotent.
import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import { canonicalize } from 'json-canonicalize';

const packageRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const root = path.resolve(packageRoot, '../..');
const authority = path.join(root, 'semantic/specs/04-device/contracts');
const shipped = path.join(packageRoot, 'contracts');
const read = (file) => JSON.parse(readFileSync(file, 'utf8'));
const digest = (value) => createHash('sha256').update(canonicalize(value), 'utf8').digest('hex');

// An independent RFC 8785 implementation for the JSON shapes this contract actually uses
// (objects, arrays, strings, integers, booleans, null). It exists to catch a generator that
// canonicalizes something else, or hashes the wrong input, and answers to nobody but the spec.
function jcs(value) {
  if (value === null) return 'null';
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'boolean') return value ? 'true' : 'false';
  if (typeof value === 'number') {
    assert.ok(Number.isInteger(value), 'this contract only carries integers');
    return String(value);
  }
  if (Array.isArray(value)) return `[${value.map(jcs).join(',')}]`;
  return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${jcs(value[key])}`).join(',')}}`;
}
const strictDigest = (value) => createHash('sha256').update(jcs(value), 'utf8').digest('hex');

const operations = read(path.join(authority, 'device-operations.schema.json'));
const authorization = read(path.join(authority, 'device-authorization.schema.json'));
const identity = read(path.join(root, 'semantic/specs/05-sdk/contracts/deployment-identity.schema.json'));
const local = read(path.join(authority, 'device-local-frame.schema.json'));
const manifest = read(path.join(shipped, 'manifest.json'));

const outputs = [
  'device-operations.schema.json', 'device-authorization.schema.json', 'deployment-identity.schema.json',
  'device-endpoints.schema.json', 'device-local-frame.schema.json', 'manifest.json',
];
const snapshot = () => Object.fromEntries([
  ...outputs.map((name) => [path.join(shipped, name), readFileSync(path.join(shipped, name))]),
  [path.join(packageRoot, 'src/generated.ts'), readFileSync(path.join(packageRoot, 'src/generated.ts'))],
]);

test('local_frame_digest and the pairing versions are exactly the machine schema, not a parallel authority', () => {
  // The digest names one document: device-local-frame.schema.json, canonicalized per RFC 8785.
  assert.equal(manifest.local_frame_digest, digest(local));
  assert.equal(manifest.local_frame_digest, strictDigest(local));
  assert.match(manifest.local_frame_digest, /^[0-9a-f]{64}$/);
  // The shipped copy must be the same document the digest covers, byte for byte.
  const copied = read(path.join(shipped, 'device-local-frame.schema.json'));
  assert.deepEqual(copied, local);
  assert.equal(readFileSync(path.join(shipped, 'device-local-frame.schema.json'), 'utf8'), `${JSON.stringify(local, null, 2)}\n`);
  // The pairing switch and the protocol version come from the frame itself, never a second constant.
  assert.equal(manifest.local_ipc_version, local['x-local-binding'].ipc_version);
  assert.equal(manifest.local_ipc_version, local.$defs.local_ready.properties.ipc_version.const);
  assert.equal(manifest.protocol_version, local['x-local-binding'].protocol_version);
  assert.equal(local.$defs.local_ready.properties.protocol_version.const, manifest.protocol_version);
  assert.equal(local.$defs.local_request.properties.protocol_version.const, manifest.protocol_version);
  assert.equal(local['x-local-binding'].digest_field, 'local_frame_digest');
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

test('changing only the private frame moves local_frame_digest and leaves the HTTP contract_digest alone', () => {
  // The HTTP digest covers exactly these three documents, in this order.
  assert.equal(manifest.contract_digest, digest({ authorization, operations, identity }));
  assert.equal(manifest.contract_digest, strictDigest({ authorization, operations, identity }));
  // Simulate a private-frame-only edit: a new optional member on the ready frame.
  const edited = structuredClone(local);
  edited.$defs.local_ready.properties.private_probe = { type: 'boolean' };
  assert.notEqual(digest(edited), manifest.local_frame_digest);
  // The HTTP projection never reads the private frame, so its value is a fixed point of that edit.
  assert.equal(digest({ authorization, operations, identity }), manifest.contract_digest);
  // Nor is the private frame silently in the covered set: feeding it in changes the digest, which is
  // what would happen if it were folded into contract_digest.
  assert.notEqual(digest({ authorization, operations, identity, local }), manifest.contract_digest);
  assert.notEqual(strictDigest({ authorization, operations, identity, local }), manifest.contract_digest);
});

test('the shipped private frame validates as a ready frame only with its pairing fields', async () => {
  // The frame shape comes from the machine schema alone; the generator adds no second constant
  // authority. The three sides read local_ipc_version / local_frame_digest from the manifest and
  // each keeps only its own implementation version, compared by strict equality at the handshake.
  const ready = { type: 'ready', ipc_version: manifest.local_ipc_version, protocol_version: 11, contract_digest: manifest.contract_digest,
    local_frame_digest: manifest.local_frame_digest, runtime_instance_id: 'r', runtime_version: 'v', os: 'darwin', arch: 'arm64',
    sandbox: 'none', sandbox_reason: '', request_dedupe: false, file_stat_hash: false, file_create_new: false,
    max_frame_bytes: 1024, max_file_bytes: 1, max_file_write_bytes: 1, directories: {} };
  const { Ajv2020 } = await import('ajv/dist/2020.js');
  const ajv = new Ajv2020({ strict: false });
  for (const schema of [identity, authorization, operations, local]) ajv.addSchema(schema);
  const validateReady = ajv.compile({ $ref: local.$id + '#/$defs/local_ready' });
  assert.equal(validateReady(ready), true, JSON.stringify(validateReady.errors));
  // A ready frame that omits local_frame_digest, or reports another ipc_version, is not this frame.
  const { local_frame_digest: _omitted, ...withoutDigest } = ready;
  assert.equal(validateReady(withoutDigest), false);
  assert.equal(validateReady({ ...ready, device_id: 'legacy' }), false);
  assert.equal(validateReady({ ...ready, ipc_version: 1 }), false);
  assert.equal(validateReady({ ...ready, ipc_version: manifest.local_ipc_version - 1 }), false);
  assert.equal(validateReady({ ...ready, ipc_version: manifest.local_ipc_version + 1 }), false);
  assert.equal(validateReady({ ...ready, local_frame_digest: '0'.repeat(64) }), true, 'the frame shape is checked here; the digest value is compared by the handshake');
  // No generated constant shadows the manifest: the frame's pairing facts live in exactly one place.
  const generated = await import('../dist/generated.js');
  for (const name of ['DEVICE_LOCAL_IPC_VERSION', 'DEVICE_LOCAL_FRAME_DIGEST', 'DEVICE_LOCAL_PROTOCOL_VERSION']) {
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
  assert.equal(summary.contract_digest, manifest.contract_digest);
  assert.equal(summary.local_frame_digest, manifest.local_frame_digest);
  assert.equal(summary.local_ipc_version, manifest.local_ipc_version);
  // Nothing else is published into the contracts directory: no stray private schema copies.
  assert.deepEqual(readdirSync(shipped).sort(), outputs.slice().sort());
  t.diagnostic(`local_frame_digest=${summary.local_frame_digest}`);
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
  const ready = (shellSyntax) => ({ type: 'ready', ipc_version: manifest.local_ipc_version, protocol_version: 11,
    contract_digest: manifest.contract_digest, local_frame_digest: manifest.local_frame_digest,
    runtime_instance_id: 'r', runtime_version: 'v', os: 'windows', arch: 'x86_64',
    sandbox: 'none', sandbox_reason: '', shell: 'C:\\Program Files\\PowerShell\\7\\pwsh.exe',
    shell_syntax: shellSyntax, request_dedupe: false, file_stat_hash: false, file_create_new: false,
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
