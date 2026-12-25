import { test } from 'node:test';
import assert from 'node:assert/strict';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, symlinkSync, unlinkSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createRequire } from 'node:module';
import { spawnSync } from 'node:child_process';

// @proves CF-01 CF-07 CF-17
// The generator and its inputs run inside a disposable repository. No SDK build,
// actual schema mutation, actual output mutation, or dist cleanup is involved.
const packageRoot = dirname(dirname(fileURLToPath(import.meta.url)));
const repoRoot = dirname(dirname(packageRoot));
const require = createRequire(join(packageRoot, 'package.json'));
const tsc = require.resolve('typescript/bin/tsc');
const schemaRelative = 'semantic/specs/05-sdk/contracts/request-config.schema.json';
// Every path in this file is relative to the repository root: the fixture joins it to the disposable root, and the
// generator resolves the same schemas from its own repoRoot. A path written relative to the script's own location
// (`packages/sdk-typescript/scripts/`) escapes the disposable root and lands at the filesystem root.
const submitSchemaRelative = 'semantic/specs/05-sdk/contracts/next-design-schemas/sessions/submit.schema.json';
const hooksSchemaRelative = 'semantic/specs/05-sdk/contracts/next-design-schemas/sessions/hooks.schema.json';
const secretsRelative = 'semantic/specs/01-foundation/contracts/config-secrets.json';
const scriptRelative = 'packages/sdk-typescript/scripts/build-config-contract.mjs';
const outputRelatives = [
  'src/generated/request-config-contract.ts',
  'src/generated/request-config-types.ts',
  'contracts/request-config.schema.json',
  'src/generated/session-submit-contract.ts',
];
const extraSubmitSchemas = [
  'state', 'sessions/skill', 'sessions/mcp', 'sessions/mcp-timeouts',
  'sessions/devices', 'sessions/workspaces', 'mcp/tool-input',
].map(file => `semantic/specs/05-sdk/contracts/next-design-schemas/${file}.schema.json`);
function fixture(t) {
  const root = mkdtempSync(join(tmpdir(), 'request-config-generator-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  for (const relative of [schemaRelative, submitSchemaRelative, hooksSchemaRelative, secretsRelative, scriptRelative, ...extraSubmitSchemas]) {
    const target = join(root, relative);
    mkdirSync(dirname(target), { recursive: true });
    copyFileSync(join(repoRoot, relative), target);
  }
  // Only dependency resolution is shared; script, authority and outputs are copied.
  symlinkSync(join(repoRoot, 'node_modules'), join(root, 'node_modules'), 'junction');
  const sdk = join(root, 'packages/sdk-typescript');
  const outputs = outputRelatives.map(relative => join(sdk, relative));
  const run = (...args) => spawnSync(process.execPath, [join(root, scriptRelative), ...args], { cwd: root, encoding: 'utf8', timeout: 30_000 });
  const readSchema = () => JSON.parse(readFileSync(join(root, schemaRelative), 'utf8'));
  const setSchema = schema => writeFileSync(join(root, schemaRelative), JSON.stringify(schema, null, 2) + '\n');
  return { root, sdk, outputs, run, readSchema, setSchema };
}
function passes(result) {
  assert.equal(result.error, undefined);
  assert.equal(result.status, 0, result.stderr || result.stdout);
}
function fails(result, message) {
  assert.equal(result.error, undefined);
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, message);
}
function snapshots(paths) {
  return paths.map(path => ({ bytes: readFileSync(path), modified: statSync(path).mtimeMs }));
}
function unchanged(paths, before) {
  paths.forEach((path, index) => {
    assert.deepEqual(readFileSync(path), before[index].bytes);
    assert.equal(statSync(path).mtimeMs, before[index].modified);
  });
}
function plain(definition) {
  return definition.anyOf.find(branch => branch.type === 'object');
}

test('both configuration contracts require encrypted Hook credentials and accept ordinary headers', t => {
  const f = fixture(t);
  passes(f.run());
  const Ajv2020 = require('ajv/dist/2020').default;
  const ajv = new Ajv2020({ strict: false });
  const files = [submitSchemaRelative, hooksSchemaRelative, ...extraSubmitSchemas];
  // The same id the generator registers each session schema under: the path relative to
  // `next-design-schemas/sessions/`, resolved against the generator's base (build-config-contract.mjs).
  // A path here is `<…/next-design-schemas>/<rest>`; the generator names `<rest>` relative to the `sessions/` directory,
  // so a file directly under next-design-schemas/ is `../state.schema.json` from there.
  const schemasRoot = 'semantic/specs/05-sdk/contracts/next-design-schemas/';
  const schemaId = (path) => {
    const rest = path.slice(path.indexOf(schemasRoot) + schemasRoot.length);
    return new URL(rest.startsWith('sessions/') ? rest.slice('sessions/'.length) : `../${rest}`, 'https://schema.invalid/sessions/').href;
  };
  for (const file of files) {
    ajv.addSchema(JSON.parse(readFileSync(join(f.root, file), 'utf8')), schemaId(file));
  }
  const accepts = ajv.getSchema(schemaId(submitSchemaRelative));
  assert.ok(accepts);
  const { Ajv } = require('ajv');
  const acceptsPackaged = new Ajv({ strict: false }).compile(JSON.parse(readFileSync(f.outputs[2], 'utf8')));
  const encrypted = { $enc: 'synthetic-envelope' };
  const endpoint = { url: 'https://hook.invalid/callback', timeout_s: 3 };
  const sync = { ...endpoint, id: 'boundary', event: 'step_boundary', mode: 'sync', on_failure: 'pass' };
  const async = { ...endpoint, id: 'idle', event: 'session_idle', mode: 'async' };
  for (const validates of [
    hooks => accepts({
      session_id: 'fixture', input: { kind: 'message', text: 'Check Hook config' }, config_patch: { hooks },
    }),
    hooks => acceptsPackaged({ hooks }),
  ]) {
    assert.equal(validates([
      { ...sync, headers: { Authorization: encrypted, 'X-Tag': 'fixture', 'X-Credential': encrypted },
        state_reads: { boundary: ['revision'] }, state_writes: ['revision'] },
      { ...async, headers: { Cookie: encrypted } },
    ]), true);
    assert.equal(validates([sync, async]), true);
    for (const header of ['aUtHoRiZaTiOn', 'COOKIE', 'Proxy-Authorization']) {
      assert.equal(validates([{ ...sync, headers: { [header]: 'plaintext' } }]), false);
    }
    assert.equal(validates([{ ...sync, auth_secret: encrypted }]), false);
    assert.equal(validates({ stop: [{ hooks: [sync] }] }), false);
  }
});

test('changing the authoritative Hook Schema updates the standalone publication', t => {
  const f = fixture(t);
  passes(f.run());
  const path = join(f.root, hooksSchemaRelative);
  const schema = JSON.parse(readFileSync(path, 'utf8'));
  schema.$defs.hook.properties.id.minLength = 4;
  writeFileSync(path, JSON.stringify(schema));
  fails(f.run('--check'), /generated content differs/);
  passes(f.run());
  const { Ajv } = require('ajv');
  const accepts = new Ajv({ strict: false }).compile(JSON.parse(readFileSync(f.outputs[2], 'utf8')));
  const hook = { id: 'abc', event: 'session_idle', mode: 'async', url: 'https://hook.invalid/callback' };
  assert.equal(accepts({ hooks: [hook] }), false);
  assert.equal(accepts({ hooks: [{ ...hook, id: 'abcd' }] }), true);
});

test('the submit contract checks work model identity and encrypts both kinds of model credentials', () => {
  const Ajv2020 = require('ajv/dist/2020').default;
  const ajv = new Ajv2020({ strict: false });
  const schemaRoot = 'semantic/specs/05-sdk/contracts/next-design-schemas';
  const base = 'https://schema.invalid/';
  for (const file of [
    'state', 'sessions/submit', 'sessions/skill', 'sessions/mcp', 'sessions/mcp-timeouts',
    'sessions/devices', 'sessions/hooks', 'sessions/workspaces', 'mcp/tool-input',
  ]) {
    const path = `${file}.schema.json`;
    const schema = JSON.parse(readFileSync(join(repoRoot, schemaRoot, path), 'utf8'));
    ajv.addSchema(schema, base + path);
  }
  const accepts = ajv.getSchema(base + 'sessions/submit.schema.json');
  assert.ok(accepts);
  const model = { id: 'fixture', name: 'fixture', base_url: 'https://model.invalid/v1' };
  const reviewer = api_key => ({ attitude: 'ai_review', reviewer: { model: { ...model, api_key }, timeout_s: 30 } });
  const encrypted = { $enc: 'synthetic-envelope' };
  const message = { session_id: 'fixture', input: { kind: 'message', text: 'Check model config' } };
  assert.equal(accepts({ ...message, config: { models: [{ ...model, api_key: encrypted }], permission: reviewer(encrypted) } }), true);
  assert.equal(accepts({ ...message, config_patch: { permission: { reviewer: { model: { max_retries: 0 } } } } }), true);
  for (const invalid of [{}, { ...model, unknown: true }, { ...model, base_url: 'file:///fixture' }, { ...model, api_key: 'plain' }]) {
    assert.equal(accepts({ ...message, config: { models: [invalid], permission: { preset: 'readonly' } } }), false);
  }
  assert.equal(accepts({ ...message, config: { permission: reviewer('plain') } }), false);
  assert.equal(accepts({ ...message, config_patch: { permission: { reviewer: { model: { api_key: 'plain' } } } } }), false);
});

test('strict pattern endings reject trailing newlines while preserving environment and tool-pattern semantics', t => {
  const f = fixture(t);
  passes(f.run());
  const { Ajv } = require('ajv');
  const schema = JSON.parse(readFileSync(f.outputs[2], 'utf8'));
  const validate = new Ajv({ strict: true, strictTypes: false, strictRequired: false }).compile(schema);
  const mcp = { name: 'server', transport: 'http', url: 'https://example.invalid' };
  const device = env => ({ devices: { list: [{ id: 'd', type: 'local', root: '/data', exec: { env } }] } });
  const rule = tools => ({ permission: { rules: [{ tools, decision: 'deny' }] } });
  for (const config of [
    { model: { extra_headers: { 'X-Name\n': 'value' } } },
    ...['\n', '\r', '\r\n', '\u2028', '\u2029'].map(end => ({ model: { extra_headers: { 'X-Name': `value${end}` } } })),
    { model: { response_header_forwarding: { 'X-Source\n': 'X-Target' } } },
    { model: { response_header_forwarding: { 'X-Source': 'X-Target\n' } } },
    { context: { tool_result_limit: '5%\n' } },
    { mcps: [{ ...mcp, url: `${mcp.url}\n` }] },
    { mcps: [{ ...mcp, headers: { 'X-Name\n': 'value' } }] },
    { mcps: [{ ...mcp, headers: { 'X-Name': 'value\n' } }] },
    { mcps: [{ ...mcp, headers: { 'X-Name': 'value\r' } }] },
    device({ 'VAR\0\n': 'value' }),
    device({ VAR: 'value\0\n' }),
    rule('*\n'),
  ]) assert.equal(validate(config), false, JSON.stringify(config));
  for (const config of [
    { model: { extra_headers: { 'X-Name': 'value \u00ff' }, response_header_forwarding: { 'X-Source': 'X-Target' } } },
    { context: { tool_result_limit: '005%' } },
    { mcps: [{ ...mcp, headers: { 'X-Name': 'value' } }] },
    device({ 'VAR\n': 'value\n' }),
    device({ VAR: { $enc: 'ciphertext' } }),
    rule('*'),
    rule('Read\n'),
    { skills: [{ name: 's', description: 'description\n', device: 'd', path: '/skills/s\n' }] },
  ]) assert.equal(validate(config), true, `${JSON.stringify(config)}: ${JSON.stringify(validate.errors)}`);
});

test('nullable model timeout and budgets preserve explicit unlimited settings in generated schema', t => {
  const f = fixture(t);
  passes(f.run());
  const { Ajv } = require('ajv');
  const validate = new Ajv({ strict: true, strictTypes: false, strictRequired: false }).compile(JSON.parse(readFileSync(f.outputs[2], 'utf8')));
  const unlimited = { timeout_s: null };
  const budget = { max_steps: null, max_wall_s: null };
  assert.equal(validate({ model: unlimited, budget, subagents: [{ name: 'worker', description: 'purpose', model: unlimited, budget }], permission: { reviewer: { model: { name: 'reviewer', ...unlimited }, timeout_s: 1 } } }), true);
  for (const config of [{ model: { timeout_s: 'unlimited' } }, { budget: { max_steps: 'unlimited' } }, { budget: { max_wall_s: 'unlimited' } }, { permission: { reviewer: { model: { name: 'reviewer' }, timeout_s: null } } }]) {
    assert.equal(validate(config), false, JSON.stringify(config));
  }
});

test('generator derives public TypeScript types from changed schema rather than a parallel field list', t => {
  const f = fixture(t);
  const schema = f.readSchema();
  schema.$defs.ContractProbe = {
    type: 'object', additionalProperties: false, required: ['mode', 'entries'],
    properties: {
      mode: { enum: ['alpha', 'beta'] },
      entries: { type: 'array', items: { anyOf: [{ type: 'number' }, { type: 'null' }] } },
      tags: { type: 'object', additionalProperties: { type: 'boolean' } },
    },
  };
  plain(schema.$defs.RequestConfig).properties.contract_probe = { $ref: '#/$defs/ContractProbe' };
  f.setSchema(schema);
  passes(f.run());
  passes(f.run('--check'));
  const packaged = JSON.parse(readFileSync(f.outputs[2], 'utf8'));
  assert.deepEqual(packaged.$defs.ContractProbe, schema.$defs.ContractProbe);
  const consumer = join(f.sdk, 'consumer.ts');
  writeFileSync(consumer, `import type { RequestConfig, ContractProbe, ModelConfig, BudgetConfig } from './src/generated/request-config-types.js';
const unlimitedModel: ModelConfig = { timeout_s: null };
const unlimitedBudget: BudgetConfig = { max_steps: null, max_wall_s: null };
const probe: ContractProbe = { mode: 'alpha', entries: [1, null], tags: { enabled: true } };
const request: RequestConfig = { contract_probe: probe, model: unlimitedModel, budget: unlimitedBudget };
// @ts-expect-error enum comes from the changed schema
const wrongMode: ContractProbe = { mode: 'gamma', entries: [] };
// @ts-expect-error required property comes from the changed schema
const missingEntries: ContractProbe = { mode: 'alpha' };
// @ts-expect-error array items come from the changed schema
const wrongItems: ContractProbe = { mode: 'beta', entries: ['invalid'] };
// @ts-expect-error additionalProperties value comes from the changed schema
const wrongMap: ContractProbe = { mode: 'beta', entries: [], tags: { enabled: 1 } };
void [request, wrongMode, missingEntries, wrongItems, wrongMap];
`);
  passes(spawnSync(process.execPath, [tsc, '--noEmit', '--strict', '--skipLibCheck', '--target', 'es2022', '--module', 'nodenext', '--moduleResolution', 'nodenext', consumer], { cwd: f.root, encoding: 'utf8', timeout: 30_000 }));
});

test('unknown nested schema keywords fail closed before changing generated outputs', t => {
  const f = fixture(t);
  passes(f.run());
  const before = snapshots(f.outputs);
  const schema = f.readSchema();
  plain(schema.$defs.ModelConfig).properties.id = { type: 'string', format: 'uuid' };
  f.setSchema(schema);
  fails(f.run(), /unsupported schema keyword format/);
  fails(f.run('--check'), /unsupported schema keyword format/);
  unchanged(f.outputs, before);
});

test('--check is read-only for clean outputs and detects every drifting output', t => {
  const f = fixture(t);
  passes(f.run());
  const original = snapshots(f.outputs);
  passes(f.run('--check'));
  unchanged(f.outputs, original);
  for (const output of f.outputs) {
    writeFileSync(output, readFileSync(output, 'utf8') + '\nDRIFT\n');
    const drifted = snapshots(f.outputs);
    fails(f.run('--check'), /generated content differs/);
    unchanged(f.outputs, drifted);
    writeFileSync(output, original[f.outputs.indexOf(output)].bytes);
  }
  passes(f.run('--check'));
});

test('--check rejects missing outputs without creating directories or repairing files', t => {
  const f = fixture(t);
  fails(f.run('--check'), /generated output is missing/);
  assert.equal(existsSync(join(f.sdk, 'src')), false);
  assert.equal(existsSync(join(f.sdk, 'contracts')), false);
  passes(f.run());
  for (const output of f.outputs) {
    unlinkSync(output);
    const remaining = f.outputs.filter(path => path !== output);
    const before = snapshots(remaining);
    fails(f.run('--check'), /generated output is missing/);
    assert.equal(existsSync(output), false);
    unchanged(remaining, before);
    passes(f.run());
  }
});

test('closed sensitive fields are checked through refs and arrays', t => {
  const f = fixture(t);
  passes(f.run());
  const before = snapshots(f.outputs);
  const baseline = f.readSchema();
  for (const [definition, property] of [
    ['ModelConfig', 'api_key'],
    ['DeviceConfig', 'token'],
  ]) {
    const schema = structuredClone(baseline);
    plain(schema.$defs[definition]).properties[property] = { anyOf: [{ $ref: '#/$defs/EncryptedConfigValue' }, { type: 'string' }] };
    f.setSchema(schema);
    fails(f.run('--check'), /sensitive field must reference EncryptedConfigValue exclusively/);
    unchanged(f.outputs, before);
  }
  const widened = structuredClone(baseline);
  widened.$defs.ModelConfig.anyOf.push({});
  f.setSchema(widened);
  fails(f.run('--check'), /sensitive path has unrestricted schema/);
  unchanged(f.outputs, before);
  const missing = structuredClone(baseline);
  delete plain(missing.$defs.ModelConfig).properties.api_key;
  f.setSchema(missing);
  fails(f.run('--check'), /missing sensitive field api_key/);
  unchanged(f.outputs, before);
});

test('the existing secret contract drives the gate when a new closed path is declared', t => {
  const f = fixture(t);
  const schema = f.readSchema();
  plain(schema.$defs.ModelConfig).properties.new_sensitive_field = { type: 'string' };
  f.setSchema(schema);
  const secretFile = join(f.root, secretsRelative);
  const secrets = JSON.parse(readFileSync(secretFile, 'utf8'));
  secrets.closed_sensitive_paths.push('model.new_sensitive_field');
  writeFileSync(secretFile, JSON.stringify(secrets));
  fails(f.run(), /sensitive field must reference EncryptedConfigValue exclusively/);
  assert.equal(existsSync(f.outputs[0]), false);
  plain(schema.$defs.ModelConfig).properties.new_sensitive_field = { $ref: '#/$defs/EncryptedConfigValue' };
  f.setSchema(schema);
  passes(f.run());
  passes(f.run('--check'));
});

test('repeated generation preserves unchanged output files instead of truncating them', t => {
  const f = fixture(t);
  passes(f.run());
  for (const file of f.outputs) utimesSync(file, new Date(2000), new Date(2000));
  const before = snapshots(f.outputs);
  passes(f.run());
  unchanged(f.outputs, before);
});

test('identity contract generation is also a no-op for identical publications', t => {
  const f = fixture(t);
  const relative = 'packages/sdk-typescript/scripts/build-identity-contract.mjs';
  copyFileSync(join(repoRoot, relative), join(f.root, relative));
  const declared = [['deployment-identity.schema.json', 'engine-identity-contract.ts'], ['admin.schema.json', 'engine-admin-contract.ts'], ['agent-stream.schema.json', 'agent-stream-contract.ts']];
  for (const [name] of declared) copyFileSync(join(repoRoot, 'semantic/specs/05-sdk/contracts', name), join(f.root, 'semantic/specs/05-sdk/contracts', name));
  const run = () => spawnSync(process.execPath, [join(f.root, relative)], { cwd: f.root, encoding: 'utf8' });
  passes(run());
  const outputs = declared.flatMap(([name, module]) => [join(f.sdk, 'src/generated', module), join(f.sdk, 'contracts', name)]);
  for (const file of outputs) utimesSync(file, new Date(2000), new Date(2000));
  const before = snapshots(outputs);
  passes(run());
  unchanged(outputs, before);
});
