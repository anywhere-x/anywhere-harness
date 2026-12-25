import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import checkMocks from '../../../../semantic/checks/mock-scenarios.mjs';
import { buildMap } from '../scripts/model.mjs';

function fixture(t) {
  const root = mkdtempSync(join(tmpdir(), 'harness-paths-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  return { root, write(file, body) {
    const target = join(root, file); mkdirSync(dirname(target), { recursive: true });
    writeFileSync(target, body);
  } };
}

test('native mock paths identify the basename, not a full Windows path', t => {
  const f = fixture(t);
  f.write('semantic/scenarios/story.md', '---\nid: story\n---\nUses the sample-script mock.\n');
  f.write('packages/mock-model/scenarios/sample-script.json', JSON.stringify({ scenario: 'story', turns: [] }));
  const errors = [];
  checkMocks({ root: f.root, sem: join(f.root, 'semantic'), read: p => readFileSync(p, 'utf8'), fail: (...row) => errors.push(row) });
  assert.deepEqual(errors, []);
});

test('map spec paths remain repository-relative and slash-delimited', async t => {
  const f = fixture(t);
  f.write('semantic/specs/probe/README.md', '# Probe\n\n## 术语表\n');
  f.write('semantic/specs/probe/contracts/invariants.json', '{"items":[]}');
  const config = { specs: [{ name: 'probe', dir: 'probe' }], sources: [], owners: {}, tests: [], results: 'results.json' };
  const model = await buildMap({ root: f.root, sem: join(f.root, 'semantic'), config, gates: 'pass' });
  assert.equal(model.specs[0].dir, 'semantic/specs/probe');
});
