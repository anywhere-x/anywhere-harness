#!/usr/bin/env node
// Generate configuration types and validators from the wire Schemas.
import { readFileSync, writeFileSync, mkdirSync, lstatSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Ajv } from 'ajv';
import { Ajv2020 } from 'ajv/dist/2020.js';

const args = process.argv.slice(2);
if (args.some(arg => arg !== '--check') || args.length > 1) throw new Error('Usage: build-config-contract.mjs [--check]');
const checkOnly = args.includes('--check');
const packageRoot = join(dirname(fileURLToPath(import.meta.url)), '..');
const repoRoot = join(packageRoot, '..', '..');
const sourceParts = ['semantic', 'specs', '05-sdk', 'contracts', 'request-config.schema.json'];
let source = repoRoot;
for (const [index, part] of sourceParts.entries()) {
  source = join(source, part);
  const stat = lstatSync(source);
  if (stat.isSymbolicLink() || (index === sourceParts.length - 1 ? !stat.isFile() : !stat.isDirectory())) {
    throw new Error('Request config authority must be an ordinary file under ordinary directories');
  }
}
const schema = JSON.parse(readFileSync(source, 'utf8'));
if (schema.$schema !== 'http://json-schema.org/draft-07/schema#') throw new Error('Expected draft-7');
const definitions = schema.$defs;
if (!definitions || !Object.hasOwn(definitions, 'RequestConfig')) throw new Error('Missing RequestConfig definition');

// Fail closed on unimplemented keywords. These assertions constrain values without a
// TypeScript equivalent; they remain authoritative in the generated runtime schema.
const annotations = new Set(['$schema', '$id', 'title', 'description', '$comment', 'default']);
const scalarAssertions = new Set([
  'minimum', 'maximum', 'exclusiveMinimum', 'exclusiveMaximum',
  'minLength', 'maxLength', 'pattern', 'minItems', 'maxItems',
  'minProperties', 'maxProperties', 'uniqueItems',
]);
const maps = new Set(['$defs', 'properties', 'patternProperties']);
const singles = new Set(['items', 'additionalProperties', 'propertyNames', 'not', 'if', 'then', 'else']);
const multiples = new Set(['anyOf', 'oneOf', 'allOf']);
const supportedTypes = new Set(['string', 'number', 'integer', 'boolean', 'null', 'object', 'array']);
function refName(ref) {
  if (typeof ref !== 'string' || !ref.startsWith('#/$defs/')) throw new Error(`Unsupported reference ${ref}`);
  const name = ref.slice('#/$defs/'.length);
  if (!/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(name) || !Object.hasOwn(definitions, name)) {
    throw new Error(`Unresolved or invalid definition reference ${ref}`);
  }
  return name;
}
function inspect(node, path = '#') {
  if (typeof node === 'boolean') return;
  if (node === null || typeof node !== 'object' || Array.isArray(node)) throw new Error(`${path}: expected schema`);
  for (const [key, value] of Object.entries(node)) {
    if (annotations.has(key) || scalarAssertions.has(key) || key === 'enum' || key === 'const') continue;
    if (key === '$ref') { refName(value); continue; }
    if (key === 'type') {
      const types = Array.isArray(value) ? value : [value];
      if (!types.length || types.some(type => !supportedTypes.has(type))) throw new Error(`${path}: unsupported type`);
      continue;
    }
    if (key === 'required') {
      if (!Array.isArray(value) || value.some(name => typeof name !== 'string')) throw new Error(`${path}: invalid required`);
      continue;
    }
    if (maps.has(key)) {
      for (const [name, child] of Object.entries(value)) {
        if (key === '$defs' && !/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(name)) throw new Error(`Invalid type name ${name}`);
        inspect(child, `${path}/${key}/${name}`);
      }
      continue;
    }
    if (singles.has(key)) { inspect(value, `${path}/${key}`); continue; }
    if (multiples.has(key)) {
      if (!Array.isArray(value) || !value.length) throw new Error(`${path}/${key}: expected nonempty array`);
      value.forEach((child, index) => inspect(child, `${path}/${key}/${index}`));
      continue;
    }
    throw new Error(`${path}: unsupported schema keyword ${key}`);
  }
}
// The existing CF-17 closed list owns which wire fields require encryption.
// Follow only schema structure, never resource names or decrypted values. An
// encrypted ancestor hides its descendants, so it is valid without inspecting them.
const secrets = JSON.parse(readFileSync(join(repoRoot, 'semantic/specs/01-foundation/contracts/config-secrets.json'), 'utf8'));
if (!Array.isArray(secrets.closed_sensitive_paths) || !secrets.closed_sensitive_paths.length) {
  throw new Error('Missing config-secrets closed_sensitive_paths');
}
function sensitiveTargets(node, segments, location, seen = new Set()) {
  if (node === false) return 0;
  if (node === true) throw new Error(`${location}: sensitive path has unrestricted schema`);
  if (node.$ref) {
    const name = refName(node.$ref);
    if (name === 'EncryptedConfigValue') return segments.length ? 0 : 1;
    const identity = `${name}:${segments.join('.')}`;
    if (seen.has(identity)) throw new Error(`${location}: recursive sensitive path`);
    return sensitiveTargets(definitions[name], segments, location, new Set([...seen, identity]));
  }
  if (!segments.length) {
    // Keep this assertion deliberately narrow: sensitive terminals must name the
    // envelope definition, not merely happen to reject plaintext today.
    throw new Error(`${location}: sensitive field must reference EncryptedConfigValue exclusively`);
  }
  if ((node.anyOf || node.oneOf || node.allOf) && !node.type && !node.properties && !Object.hasOwn(node, 'additionalProperties')) {
    return (node.anyOf ?? node.oneOf ?? node.allOf).reduce((total, branch) =>
      total + sensitiveTargets(branch, segments, location, seen), 0);
  }
  if (node.type === 'array') return sensitiveTargets(node.items ?? true, segments, location, seen);
  if (node.type === 'object' || node.properties || Object.hasOwn(node, 'additionalProperties')) {
    const [head, ...tail] = segments;
    if (head === '*') {
      let count = Object.values(node.properties ?? {}).reduce((total, child) =>
        total + sensitiveTargets(child, tail, location, seen), 0);
      if (node.additionalProperties !== false) count += sensitiveTargets(node.additionalProperties ?? true, tail, location, seen);
      return count;
    }
    const child = node.properties?.[head] ?? node.additionalProperties;
    if (child === undefined || child === false) throw new Error(`${location}: missing sensitive field ${head}`);
    return sensitiveTargets(child, tail, location, seen);
  }
  // Null/scalar union members and pure conditional/assertion fragments do not
  // expose descendants. Their structural sibling supplies the inspected path.
  if (node.type || node.required || node.if || node.then || node.else || node.not) return 0;
  throw new Error(`${location}: sensitive path has unrestricted schema`);
}
const sessionSchemasRoot = join(repoRoot, 'semantic/specs/05-sdk/contracts/next-design-schemas/sessions');
const submitSchemaFile = 'submit.schema.json';
const hooksSchemaFile = 'hooks.schema.json';
const readSessionSchema = file => JSON.parse(readFileSync(join(sessionSchemasRoot, file), 'utf8'));
const sessionSchemas = Object.fromEntries([
  submitSchemaFile, hooksSchemaFile, 'devices.schema.json', 'workspaces.schema.json',
  'skill.schema.json', 'mcp.schema.json', 'mcp-timeouts.schema.json',
  '../state.schema.json', '../mcp/tool-input.schema.json',
].map(file => [file, readSessionSchema(file)]));
const submitSchemaBase = 'https://schema.invalid/sessions/';
const submitSchemas = Object.fromEntries(Object.entries(sessionSchemas)
  .map(([file, document]) => [new URL(file, submitSchemaBase).href, document]));
const submitSchemaId = new URL(submitSchemaFile, submitSchemaBase).href;
const submitAjv = new Ajv2020({ strict: false });
for (const [id, document] of Object.entries(submitSchemas)) submitAjv.addSchema(document, id);
if (!submitAjv.getSchema(submitSchemaId)) throw new Error('Missing submit validator');
function submitReference(ref, file) {
  const reference = ref.match(/^(submit\.schema\.json|hooks\.schema\.json|\.\.\/state\.schema\.json)?(?:#\/\$defs\/([A-Za-z][A-Za-z0-9]*))?$/);
  if (!reference || !ref) throw new Error('Unknown submit configuration schema reference');
  const [, referencedFile = file, definition] = reference;
  const document = sessionSchemas[referencedFile];
  const schema = definition === undefined ? document : document?.$defs?.[definition];
  if (schema === undefined) throw new Error('Unknown submit configuration schema reference');
  return { file: referencedFile, definition, schema };
}

// The SDK publishes a self-contained draft-07 document. Copy the compatible
// Hook Schema fragments into local definitions and preserve their constraints.
// The literal $ref value in request-config.schema.json (relative to its own directory); compared verbatim below.
const hookSource = 'next-design-schemas/sessions/hooks.schema.json';
if (definitions.HooksConfig?.$ref !== hookSource) {
  throw new Error('Request config must reference the session Hook Schema');
}
const hookDefinitionNames = {
  [hooksSchemaFile]: { hook: 'HookConfig' },
  [submitSchemaFile]: { EncryptedConfigValue: 'HookEncryptedValue', nonBlank: 'HookNonBlankString' },
  '../state.schema.json': { reads: 'HookStateReads', fields: 'HookStateFields', nonBlank: 'HookStateFieldName' },
};
const bundledHookDefinitions = new Map();
function bundleHook(node, file) {
  if (typeof node === 'boolean') return node;
  const result = {};
  for (const [keyword, value] of Object.entries(node)) {
    if (keyword === '$schema' || keyword === '$defs') continue;
    if (keyword === '$ref') {
      const target = submitReference(value, file);
      const name = hookDefinitionNames[target.file]?.[target.definition];
      if (!name || Object.hasOwn(definitions, name)) {
        throw new Error(`Unexpected reference in the Hook Schema: ${value}`);
      }
      if (!bundledHookDefinitions.has(name)) {
        bundledHookDefinitions.set(name, null);
        bundledHookDefinitions.set(name, bundleHook(target.schema, target.file));
      }
      result.$ref = `#/$defs/${name}`;
    } else if (maps.has(keyword)) {
      result[keyword] = Object.fromEntries(Object.entries(value)
        .map(([key, child]) => [key, bundleHook(child, file)]));
    } else if (singles.has(keyword)) {
      result[keyword] = bundleHook(value, file);
    } else if (multiples.has(keyword)) {
      result[keyword] = value.map(child => bundleHook(child, file));
    } else {
      result[keyword] = value;
    }
  }
  return result;
}
definitions.HooksConfig = bundleHook(sessionSchemas[hooksSchemaFile], hooksSchemaFile);
for (const [name, definition] of bundledHookDefinitions) definitions[name] = definition;

inspect(schema);
// Keep strict checking of the Schema fragments that participate in generation.
new Ajv({ strict: true, strictTypes: false, strictRequired: false }).compile(schema);
for (const path of secrets.closed_sensitive_paths) {
  if (typeof path !== 'string' || !path || !sensitiveTargets(schema, path.split('.'), path)) {
    throw new Error(`Unresolved closed sensitive path ${String(path)}`);
  }
}
for (const path of secrets.session_submit_sensitive_paths) {
  let file = submitSchemaFile;
  let field = sessionSchemas[file].$defs.configFields;
  for (const segment of path.split('.')) {
    if (field?.$ref) ({ file, schema: field } = submitReference(field.$ref, file));
    if (field?.type === 'array') {
      field = field.items;
      if (field?.$ref) ({ file, schema: field } = submitReference(field.$ref, file));
    }
    field = field?.properties?.[segment];
  }
  const target = field?.$ref && submitReference(field.$ref, file);
  if (target?.file !== submitSchemaFile || target?.definition !== 'EncryptedConfigValue') {
    throw new Error(`${path}: submit configuration must exclusively accept an encrypted value`);
  }
}

function union(parts) { return [...new Set(parts)].map(part => `(${part})`).join(' | ') || 'never'; }
function objectType(node) {
  const properties = node.properties ?? {};
  const required = new Set(node.required ?? []);
  const keys = [...new Set([...Object.keys(properties), ...required])];
  const fields = keys.map(key => `${JSON.stringify(key)}${required.has(key) ? '' : '?'}: ${properties[key] === undefined ? 'unknown' : toType(properties[key])};`);
  const additional = node.additionalProperties;
  if (additional !== false) {
    // An index signature also covers explicit properties in TypeScript.
    const value = additional === undefined || additional === true ? 'unknown'
      : union([toType(additional), ...Object.values(properties).map(toType), ...(keys.some(key => !required.has(key)) ? ['undefined'] : [])]);
    fields.push(`[key: string]: ${value};`);
  }
  return fields.length ? `{ ${fields.join(' ')} }` : 'Record<string, never>';
}
function primitive(type, node) {
  switch (type) {
    case 'string': return 'string';
    case 'integer': case 'number': return 'number';
    case 'boolean': return 'boolean';
    case 'null': return 'null';
    case 'object': return objectType(node);
    case 'array': return `Array<${toType(node.items ?? true)}>`;
    default: throw new Error(`Unsupported type ${type}`);
  }
}
function toType(node) {
  if (node === true) return 'unknown';
  if (node === false) return 'never';
  const parts = [];
  if (node.$ref) parts.push(refName(node.$ref));
  if (Object.hasOwn(node, 'const')) parts.push(JSON.stringify(node.const));
  if (node.enum) parts.push(union(node.enum.map(value => JSON.stringify(value))));
  if (node.type) parts.push(union((Array.isArray(node.type) ? node.type : [node.type]).map(type => primitive(type, node))));
  else if (node.properties || node.required || Object.hasOwn(node, 'additionalProperties')) parts.push(objectType(node));
  if (node.anyOf) parts.push(union(node.anyOf.map(toType)));
  if (node.oneOf) parts.push(union(node.oneOf.map(toType)));
  if (node.allOf) parts.push(node.allOf.map(child => `(${toType(child)})`).join(' & '));
  // not/patternProperties/propertyNames/if/then/else and scalar assertions cannot generally be
  // represented by structural TS types. Runtime validation retains all of them.
  return parts.length ? parts.map(part => `(${part})`).join(' & ') : 'unknown';
}
const banner = '// GENERATED from the request config and session Hook Schemas. Do not edit.\n';
const typeSource = banner
  + '// Structural wire types; numeric/string bounds, conditional requirements and key restrictions are enforced by the schema.\n'
  + Object.entries(definitions).map(([name, node]) => {
    const description = node.description ? `/** ${node.description.replaceAll('*/', '* /')} */\n` : '';
    return `${description}export type ${name} = ${toType(node)};\n`;
  }).join('\n');
const outputs = [
  ['src/generated/request-config-contract.ts', banner + 'const schema = ' + JSON.stringify(schema, null, 2) + ';\nexport default schema;\n'],
  ['src/generated/request-config-types.ts', typeSource],
  ['contracts/request-config.schema.json', JSON.stringify(schema, null, 2) + '\n'],
  ['src/generated/session-submit-contract.ts',
    '// GENERATED from semantic/specs/05-sdk/contracts/next-design-schemas. Do not edit.\n'
    + 'export const submitSchemaId = ' + JSON.stringify(submitSchemaId) + ';\n'
    + 'export const submitSchemas = ' + JSON.stringify(submitSchemas, null, 2) + ';\n'],
];
// Prepare and validate everything before touching outputs. Never clean shared dist.
if (checkOnly) {
  const drift = [];
  for (const [relative, content] of outputs) {
    try {
      const actual = readFileSync(join(packageRoot, relative));
      const expected = Buffer.isBuffer(content) ? content : Buffer.from(content);
      if (!actual.equals(expected)) drift.push(`${relative}: generated content differs`);
    } catch (error) {
      if (error.code !== 'ENOENT') throw error;
      drift.push(`${relative}: generated output is missing`);
    }
  }
  if (drift.length) throw new Error(`Request config generated outputs are stale:\n${drift.join('\n')}`);
  console.log('Request config generated outputs match the schema (read-only check).');
} else {
  for (const [relative, content] of outputs) {
    const target = join(packageRoot, relative);
    mkdirSync(dirname(target), { recursive: true });
    const expected = Buffer.isBuffer(content) ? content : Buffer.from(content);
    let actual;
    try { actual = readFileSync(target); }
    catch (error) { if (error.code !== 'ENOENT') throw error; }
    // An unchanged publication is a no-op: in particular, do not truncate files
    // that a Windows source/index reader may still hold open.
    if (!actual?.equals(expected)) writeFileSync(target, expected);
  }
  console.log('Generated request config schema module, public types and packaged contract.');
}
