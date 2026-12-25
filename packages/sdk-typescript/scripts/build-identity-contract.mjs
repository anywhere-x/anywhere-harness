#!/usr/bin/env node
// Package assets and static modules are generated from the 05-SDK authority.
// They are never independently maintained or loaded with a runtime fs read.
import { readFileSync, writeFileSync, mkdirSync, lstatSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
const packageRoot = join(dirname(fileURLToPath(import.meta.url)), '..');
const repoRoot = join(packageRoot, '..', '..');
const declared = [
  ['deployment-identity.schema.json', 'engine-identity-contract.ts'],
  ['admin.schema.json', 'engine-admin-contract.ts'],
  ['agent-stream.schema.json', 'agent-stream-contract.ts'],
];
const prepared = declared.map(([name, module]) => {
  const parts = ['semantic', 'specs', '05-sdk', 'contracts', name];
  let source = repoRoot;
  for (const [index, part] of parts.entries()) {
    source = join(source, part);
    const stat = lstatSync(source);
    if (stat.isSymbolicLink() || (index === parts.length - 1 ? !stat.isFile() : !stat.isDirectory())) {
      throw new Error('Declared Engine schema must be an ordinary file under ordinary directories');
    }
  }
  const bytes = readFileSync(source);
  return { name, module, bytes, schema: JSON.parse(bytes.toString('utf8')) };
});
function publish(file, content) {
  const expected = Buffer.isBuffer(content) ? content : Buffer.from(content);
  let actual;
  try { actual = readFileSync(file); }
  catch (error) { if (error.code !== 'ENOENT') throw error; }
  if (!actual?.equals(expected)) writeFileSync(file, expected);
}
for (const { name, module, bytes, schema } of prepared) {
  const generated = join(packageRoot, 'src', 'generated', module);
  mkdirSync(dirname(generated), { recursive: true });
  publish(generated, '// GENERATED from semantic/specs/05-sdk/contracts/' + name + '. Do not edit.\n'
    + 'const schema = ' + JSON.stringify(schema, null, 2) + ';\nexport default schema;\n');
  const target = join(packageRoot, 'contracts', name);
  mkdirSync(dirname(target), { recursive: true });
  publish(target, bytes);
}
