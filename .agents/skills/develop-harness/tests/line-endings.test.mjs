import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, readFileSync, existsSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { execFileSync } from 'node:child_process';
import { join } from 'node:path';
import { loadSpecs, parseFrontMatter, scenarioBindingDigest, changedConstraintIds, digest } from '../scripts/lib.mjs';

const chapter = '# Probe\n\n## Rules\n\n- **AB-01** Must preserve input.\n  Must preserve identity.\n\n## 术语表\n';
const story = '---\nid: fixture\ntitle: Fixture\nproves: [AB-01]\n---\n\n## 经过\n\n1. Execute.\n\n## 应该看到\n\n- Preserved.\n';

test('LF and CRLF chapters preserve constraints, headings and semantic digests', t => {
  const root = mkdtempSync(join(tmpdir(), 'harness-newlines-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const directory = join(root, 'semantic/specs/fixture');
  mkdirSync(join(directory, 'contracts'), { recursive: true });
  writeFileSync(join(directory, 'contracts/invariants.json'), '{"items":[]}');
  const config = { specs: [{ name: 'fixture', dir: 'fixture' }], sources: [], tests: [] };
  const file = join(directory, 'README.md');
  writeFileSync(file, chapter);
  const before = loadSpecs(root, join(root, 'semantic'), config)[0];
  const beforeDigest = digest(root, config);
  writeFileSync(file, chapter.replaceAll('\n', '\r\n'));
  const after = loadSpecs(root, join(root, 'semantic'), config)[0];
  assert.deepEqual(after.constraints, before.constraints);
  assert.deepEqual(after.files[0].sections, ['Rules', '术语表']);
  assert.equal(digest(root, config), beforeDigest);
  assert.deepEqual(changedConstraintIds(chapter, chapter.replaceAll('\n', '\r\n')), []);
});

test('CRLF front matter retains declarations and scenario binding identities', () => {
  const before = parseFrontMatter(story);
  const after = parseFrontMatter(story.replaceAll('\n', '\r\n'));
  assert.deepEqual(after, before);
  assert.equal(scenarioBindingDigest(after), scenarioBindingDigest(before));
});


test('generated contract checkouts remain byte-exact LF even with core.autocrlf=true', t => {
  const root = mkdtempSync(join(tmpdir(), 'generated-eol-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const attributes = new URL('../../../../.gitattributes', import.meta.url);
  writeFileSync(join(root, '.gitattributes'), existsSync(attributes) ? readFileSync(attributes) : '');
  const git = args => execFileSync('git', ['-c', 'core.autocrlf=true', '-c', 'core.safecrlf=false', ...args], { cwd: root, stdio: 'pipe' });
  git(['init', '-q']);
  for (const file of ['packages/sdk-typescript/src/generated/request-config-types.ts',
    'packages/sdk-typescript/contracts/request-config.schema.json',
    'packages/device-protocol/src/generated.ts', 'packages/device-protocol/contracts/manifest.json']) {
    const target = join(root, file);
    mkdirSync(join(target, '..'), { recursive: true });
    const content = file.endsWith('.json') ? '{"version":1}\n' : 'export const value = 1;\n';
    writeFileSync(target, content);
    git(['add', '.gitattributes', file]);
    rmSync(target);
    git(['checkout-index', '--force', '--', file]);
    assert.equal(readFileSync(target, 'utf8'), content, file);
  }
});
