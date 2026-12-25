/* @proves DI-03 RT-02 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { cpSync, existsSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const packageRoot = dirname(dirname(fileURLToPath(import.meta.url)));
const require = createRequire(import.meta.url);
test('identity schema module loads from generated static data without filesystem contract resolution', async () => {
  const root = mkdtempSync(join(tmpdir(), 'identity-static-import-'));
  try {
    writeFileSync(join(root, 'package.json'), '{"type":"module"}');
    mkdirSync(join(root, 'node_modules'));
    for (const dependency of ['ajv', 'ajv-formats']) {
      symlinkSync(dirname(require.resolve(dependency + '/package.json')), join(root, 'node_modules', dependency),
        process.platform === 'win32' ? 'junction' : 'dir');
    }
    cpSync(join(packageRoot, 'dist'), join(root, 'dist'), { recursive: true });
    assert.equal(existsSync(join(root, 'contracts')), false);
    const validator = await import(pathToFileURL(join(root, 'dist/engine-identity-schema.js')).href);
    assert.equal(validator.identitySchemaAccepts('version', '1'), true);
    assert.equal(validator.identitySchemaAccepts('version', 1), false);
  } finally { rmSync(root, { recursive: true, force: true }); }
});
