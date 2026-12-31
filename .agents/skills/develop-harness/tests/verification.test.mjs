import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { execFileSync, spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import * as lib from '../scripts/lib.mjs';
import { buildMap } from '../scripts/model.mjs';
import checkSdk, { OPEN_CODE_TABLES, readOpenCodeTables } from '../../../../semantic/checks/sdk-contract.mjs';
import { readFileSync as readFileUnchanged } from 'node:fs';

function fixture(t) {
  const root = mkdtempSync(join(tmpdir(), 'semantic-verification-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const chapter = join(root, 'semantic/specs/01-probe');
  mkdirSync(join(chapter, 'contracts'), { recursive: true });
  mkdirSync(join(root, 'src'));
  const config = { specs: [{ name: 'probe', dir: '01-probe' }], sources: ['src/**'],
    owners: { probe: ['src/**'] }, tests: [], results: 'results.json' };
  const text = '# Probe\n\n## Rules\n\n- **AB-01** Must preserve input.\n  Must preserve identity.\n\n## 术语表\n';
  writeFileSync(join(chapter, 'README.md'), text);
  writeFileSync(join(chapter, 'contracts/invariants.json'), JSON.stringify({ items: [
    { id: 'AB-01', owner: 'probe', checks: ['review'], status: '有效',
      reviewed: { by: 'fixture-reviewer', digest: lib.sha('Must preserve input.\n  Must preserve identity.') } },
  ] }));
  return { root, sem: join(root, 'semantic'), config, chapter, text };
}

test('map displays the full constraint; editing only its continuation invalidates review', async t => {
  const f = fixture(t);
  const before = await buildMap({ ...f, gates: 'pass' });
  assert.equal(before.constraints[0].text, 'Must preserve input.\n  Must preserve identity.');
  assert.equal(before.constraints[0].state, '闭环');
  writeFileSync(join(f.chapter, 'README.md'), f.text.replace('Must preserve identity.', 'May discard identity.'));
  const after = await buildMap({ ...f, gates: 'pass' });
  assert.equal(after.constraints[0].evidence[0].result, '需重新核对');
  assert.equal(after.constraints[0].evidence[0].ref, 'fixture-reviewer');
  assert.equal(after.constraints[0].state, '有证据未通过');
});

test('the semantic map attributes extensions independently and preserves the overall failure', t => {
  const f = fixture(t);
  writeFileSync(join(f.chapter, 'README.md'),
    '# Probe\n\n## Rules\n\n- **AB-01** Gate evidence.\n- **AB-02** Registry evidence.\n- **AB-03** Independent coverage.\n\n## 术语表\n');
  writeFileSync(join(f.chapter, 'contracts/invariants.json'), JSON.stringify({
    title: 'fixture', format_version: 1, items: [
      { id: 'AB-01', owner: 'probe', checks: ['gate'], status: '有效' },
      { id: 'AB-02', owner: 'probe', checks: ['registry'], status: '有效' },
      { id: 'AB-03', owner: 'probe', checks: ['test'], status: '有效' },
    ],
  }));
  const checks = join(f.sem, 'checks');
  mkdirSync(checks);
  writeFileSync(join(checks, 'gate.mjs'), 'export const proves = ["AB-01"]; export default () => "Gate passed";');
  const registry = join(checks, 'registry.mjs');
  writeFileSync(registry, 'export const proves = ["AB-02"]; export default ({ fail }) => fail("registry", "failed");');
  writeFileSync(join(checks, 'coverage.mjs'), 'export default ({ fail }) => fail("coverage", "missing platform fixture");');
  f.config.extensions = ['gate', 'registry', 'coverage'].map(name => ({ module: `${name}.mjs` }));
  writeFileSync(join(f.sem, 'config.json'), JSON.stringify(f.config));
  const map = fileURLToPath(new URL('../scripts/map.mjs', import.meta.url));
  const readMap = () => {
    const result = spawnSync(process.execPath, [map, '--json'], { cwd: f.root, encoding: 'utf8', timeout: 10000 });
    assert.equal(result.status, 0, result.stderr);
    return JSON.parse(result.stdout);
  };
  const first = readMap();
  assert.equal(first.source.gates, 'fail');
  assert.deepEqual(first.constraints.map(c => c.evidence[0]?.result), ['pass', 'fail', undefined]);

  writeFileSync(registry, 'export const proves = ["AB-02"]; export default () => "Registry passed";');
  const second = readMap();
  assert.equal(second.source.gates, 'fail');
  assert.deepEqual(second.constraints.map(c => c.evidence[0]?.result), ['pass', 'pass', undefined]);

  const check = fileURLToPath(new URL('../scripts/check.mjs', import.meta.url));
  const result = spawnSync(process.execPath, [check], { cwd: f.root, encoding: 'utf8', timeout: 10000 });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /missing platform fixture/);
});

test('map resolves scenario evidence from the current bound files, including legacy summaries', async t => {
  const f = fixture(t);
  f.config.tests = ['packages/*/tests'];
  const story = '---\nid: combined\ntitle: Combined\nproves: [AB-01]\n---\n\n## 经过\n\nExecute.\n\n## 应该看到\n\nPass.\n';
  mkdirSync(join(f.sem, 'scenarios'));
  writeFileSync(join(f.sem, 'scenarios/combined.md'), story);
  const first = 'packages/engine/tests/first.test.mjs';
  const second = 'packages/diagnostic-platform/tests/second.test.mjs';
  const mark = '// @' + `scenario combined@${lib.scenarioBindingDigest(lib.parseFrontMatter(story))}\n`;
  for (const file of [first, second]) {
    mkdirSync(join(f.root, file, '..'), { recursive: true });
    writeFileSync(join(f.root, file), mark);
  }
  const digest = lib.digest(f.root, f.config);
  for (const [summary, files, expected, notApplicable] of [
    ['pass', ['pass'], '未运行'],
    ['pass', ['fail'], 'fail'],
    ['fail', ['pass'], '未运行'],
    ['fail', ['pass', 'pass'], 'pass'],
    ['pass', ['pass', 'pass'], '未运行', { [second]: ['win32'] }],
  ]) {
    const results = { 'scenario:combined': summary };
    files.forEach((value, i) => { results[`test:${[first, second][i]}`] = value; });
    writeFileSync(join(f.root, f.config.results), JSON.stringify({ digest, results, not_applicable: notApplicable }));
    const map = await buildMap({ ...f, gates: 'pass' });
    assert.equal(map.scenarios[0].result, expected);
  }
});

test('full text includes indented paragraphs, nested lists and lazy continuation, not adjacent prose', t => {
  const f = fixture(t);
  const text = '# T\n\n## Rules\n- **AB-01** First line.\n  - Nested requirement.\n\n  Second paragraph.\nLazy continuation.\n\nUnrelated prose.\n- **AB-02** Next.\n\n## Other\nOutside.';
  writeFileSync(join(f.chapter, 'README.md'), text);
  const cs = lib.loadSpecs(f.root, f.sem, f.config)[0].constraints;
  assert.equal(cs[0].text, 'First line.\n  - Nested requirement.\n\n  Second paragraph.\nLazy continuation.');
  assert.equal(cs[1].text, 'Next.');
  assert.deepEqual(cs.map(c => c.section), ['Rules', 'Rules']);
});

test('fenced examples stay in the containing constraint and cannot create ids or headings', async t => {
  const f = fixture(t);
  const body = ['Keep the complete example.', '  ```markdown', '  - **ZZ-99** This is code.',
    '## Also code, not a chapter', '  ```', '  Real continuation.'].join('\n');
  const text = ['# T', '## Rules', '- **AB-01** ' + body, '', '- **AB-02** Next.', '', '## 术语表'].join('\n');
  writeFileSync(join(f.chapter, 'README.md'), text);
  const inventoryPath = join(f.chapter, 'contracts/invariants.json');
  const inventory = JSON.parse(readFileSync(inventoryPath, 'utf8'));
  inventory.items[0].reviewed.digest = lib.sha(body);
  writeFileSync(inventoryPath, JSON.stringify(inventory));
  const before = lib.loadSpecs(f.root, f.sem, f.config)[0];
  assert.deepEqual(before.constraints.map(c => c.id), ['AB-01', 'AB-02']);
  assert.equal(before.constraints[0].text, body);
  assert.equal(before.constraints[1].section, 'Rules');
  assert.equal((await buildMap({ ...f, gates: 'pass' })).constraints[0].evidence[0].result, 'pass');
  const changed = text.replace('This is code.', 'This code changed.');
  writeFileSync(join(f.chapter, 'README.md'), changed);
  assert.deepEqual(lib.changedConstraintIds(text, changed), ['AB-01']);
  const after = await buildMap({ ...f, gates: 'pass' });
  assert.equal(after.constraints[0].evidence[0].result, '需重新核对');
});

test('top-level and longer/tilde fences suppress pseudo constraints; nested indented ids remain body', () => {
  for (const fence of ['```', '~~~~', '````']) {
    const text = ['# T', fence + 'markdown', '- **ZZ-99** Example.', '## Fake', fence, '',
      '- **AB-01** Real.', '  - **ZZ-98** Nested example.', '', '- **AB-02** Next.'].join('\n');
    const blocks = lib.constraintBlocks(text);
    assert.deepEqual(blocks.map(c => c.id), ['AB-01', 'AB-02']);
    assert.equal(blocks[0].text, 'Real.\n  - **ZZ-98** Nested example.');
  }
});

test('continuation-only, additions, deletions and abolished text are mapped on both old and new bodies', () => {
  const old = '# T\n- **AB-01** First.\n  Continued.\n- **AB-02** Removed.\n- **AB-03** Active.\n';
  const now = '# T\n\n- **AB-01** First.\n  Changed.\n- **AB-03** 已废除。\n- **AB-04** Added.\n';
  assert.deepEqual(new Set(lib.changedConstraintIds(old, now)), new Set(['AB-01', 'AB-02', 'AB-03', 'AB-04']));
  assert.deepEqual(lib.changedConstraintIds(old, '\n' + old), []);
});

test('changed CLI blocks a continuation-only edit using full base/current bodies', t => {
  const f = fixture(t);
  writeFileSync(join(f.root, 'semantic/config.json'), JSON.stringify(f.config));
  const inventoryPath = join(f.chapter, 'contracts/invariants.json');
  const inventory = JSON.parse(readFileSync(inventoryPath, 'utf8'));
  writeFileSync(inventoryPath, JSON.stringify({ title: 'fixture', format_version: 1, ...inventory }));
  writeFileSync(join(f.root, 'src/owned.js'), 'export const owned = true;');
  // Use a private real Git repository: executable shebang doubles cannot run on
  // ordinary Windows hosts, and real Git exercises the same read-only boundary.
  const git = args => execFileSync('git', ['-c', 'core.autocrlf=false',
    '-c', 'commit.gpgSign=false', '-c', 'core.hooksPath=' + join(f.root, 'disabled-hooks'),
    '-c', 'user.name=Harness Fixture', '-c', 'user.email=harness@example.invalid', ...args],
    { cwd: f.root, stdio: 'pipe' });
  git(['init', '-q']);
  git(['add', '.']);
  git(['commit', '-q', '-m', 'fixture base']);
  writeFileSync(join(f.chapter, 'README.md'), f.text.replace('Must preserve identity.', 'May discard identity.'));
  const map = new URL('../scripts/map.mjs', import.meta.url);
  const result = spawnSync(process.execPath, [fileURLToPath(map), '--changed', 'semantic/specs/01-probe/README.md'], {
    cwd: f.root, encoding: 'utf8', timeout: 10000,
  });
  assert.equal(result.status, 1, result.stdout + result.stderr);
  assert.match(result.stdout, /1 constraints changed directly/);
  assert.match(result.stdout, /AB-01.*有证据未通过/);
  assert.doesNotMatch(result.stdout, /no blockers/);
});

test('follow-ups and improvement ideas stay discoverable and keep constraint evidence independent', t => {
  const f = fixture(t);
  writeFileSync(join(f.sem, 'config.json'), JSON.stringify(f.config));
  const inventoryPath = join(f.chapter, 'contracts/invariants.json');
  const inventory = JSON.parse(readFileSync(inventoryPath, 'utf8'));
  writeFileSync(inventoryPath, JSON.stringify({ title: 'fixture', format_version: 1, ...inventory }));
  writeFileSync(join(f.root, 'src/owned.js'), 'export const owned = true;');
  const issues = join(f.sem, 'issues');
  mkdirSync(issues);
  const deferred = ['---', 'id: Q-0001', 'kind: 规范缺口', 'refs: [AB-01]',
    'status: 待完善', 'found_by: 开发', 'decided_by: fixture-user', '---', '# Deferred issue', '',
    '## 用户取舍', 'The fixture user chose deferral because this host cannot verify it.', '', '## 后续',
    'Waiting for a native host. Revisit when the host is available.', ''].join('\n');
  const issue = join(issues, 'Q-0001.md');
  writeFileSync(issue, deferred);
  writeFileSync(join(issues, 'Q-0002.md'), ['---', 'id: Q-0002', 'kind: 改进想法', 'refs: []',
    'status: 待完善', 'found_by: 开发', 'decided_by: fixture-user', '---', '# Improvement idea', '',
    '## 用户取舍', 'The fixture user chose to evaluate the idea later.', '', '## 后续',
    'Evaluate this when planning the next interface revision.', ''].join('\n'));
  const map = fileURLToPath(new URL('../scripts/map.mjs', import.meta.url));
  const run = (...args) => spawnSync(process.execPath, [map, ...args], { cwd: f.root, encoding: 'utf8', timeout: 10000 });
  const gate = () => run('--changed', 'src/owned.js');
  const first = gate();
  assert.equal(first.status, 0, first.stdout + first.stderr);
  assert.match(first.stdout, /待完善（记录项）[\s\S]+Q-0001/);
  assert.match(first.stdout, /no blockers/);
  assert.doesNotMatch(first.stdout, /open issue Q-0001/);
  const json = run('--json');
  assert.equal(json.status, 0, json.stderr);
  assert.deepEqual(JSON.parse(json.stdout).issues.map(i => [i.id, i.status, i.decided_by]),
    [['Q-0001', '待完善', 'fixture-user'], ['Q-0002', '待完善', 'fixture-user']]);
  assert.match(run().stdout, /Q-0002.*Improvement idea/);

  writeFileSync(issue, deferred.replace('status: 待完善', 'status: 未解决'));
  const reopened = gate();
  assert.equal(reopened.status, 1, reopened.stdout + reopened.stderr);
  assert.match(reopened.stdout, /open issue Q-0001/);

  for (const missing of ['decided_by: fixture-user', '## 用户取舍', '## 后续']) {
    writeFileSync(issue, deferred.replace(missing, ''));
    const invalid = gate();
    assert.equal(invalid.status, 1, invalid.stdout + invalid.stderr);
    assert.match(invalid.stdout, /consistency check failed/);
  }

  writeFileSync(issue, deferred);
  writeFileSync(join(f.chapter, 'README.md'), f.text.replace('Must preserve identity.', 'May discard identity.'));
  const evidence = gate();
  assert.equal(evidence.status, 1, evidence.stdout + evidence.stderr);
  assert.match(evidence.stdout, /AB-01.*有证据未通过/);
  assert.doesNotMatch(evidence.stdout, /open issue Q-0001/);
});

test('pending-review view reads current complete records without signing or limiting ids', t => {
  const f = fixture(t);
  writeFileSync(join(f.root, 'semantic/config.json'), JSON.stringify(f.config));
  const inventoryPath = join(f.chapter, 'contracts/invariants.json');
  const inventory = JSON.parse(readFileSync(inventoryPath, 'utf8'));
  inventory.items[0].reviewed.digest = '0000000000000000';
  writeFileSync(inventoryPath, JSON.stringify(inventory));
  const original = readFileSync(inventoryPath, 'utf8');
  const result = spawnSync(process.execPath, [fileURLToPath(new URL('../scripts/map.mjs', import.meta.url)), '--review-pending'], {
    cwd: f.root, encoding: 'utf8', timeout: 10000,
  });
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /当前待核对：1 项/);
  assert.match(result.stdout, /fixture-reviewer/);
  assert.match(result.stdout, /0000000000000000/);
  assert.ok(result.stdout.includes('Must preserve input.\n  Must preserve identity.'));
  assert.equal(readFileSync(inventoryPath, 'utf8'), original);
});

test('real configured mock fixtures invalidate results when their response changes', t => {
  const f = fixture(t);
  const config = JSON.parse(readFileSync(new URL('../../../../semantic/config.json', import.meta.url), 'utf8'));
  const path = join(f.root, 'packages/mock-model/scenarios/probe.json');
  mkdirSync(join(f.root, 'packages/mock-model/scenarios'), { recursive: true });
  writeFileSync(path, '{"turns": []}');
  const input = { ...config, specs: f.config.specs, extensions: [] };
  const before = lib.targetDigest(f.root, input, { file: 'tests/mock.test.mjs', closure: ['packages/mock-model/scenarios/probe.json'] });
  writeFileSync(path, '{"turns": [{"response": {"text": "changed"}}]}');
  assert.notEqual(lib.targetDigest(f.root, input, { file: 'tests/mock.test.mjs', closure: ['packages/mock-model/scenarios/probe.json'] }), before);
  assert.ok(lib.matchAny('packages/mock-model/scenarios/probe.json', Object.values(config.owners).flat()));
});

test('formal machine source and generators are fingerprinted; derived package contracts are not a second source', t => {
  const f = fixture(t);
  const actual = JSON.parse(readFileSync(new URL('../../../../semantic/config.json', import.meta.url), 'utf8'));
  const config = { ...actual, specs: f.config.specs, extensions: [] };
  const canonical = 'semantic/specs/04-device/contracts/device-operations.schema.json';
  const generator = 'packages/device-protocol/scripts/generate.mjs';
  const derived = 'packages/device-protocol/contracts/device-operations.schema.json';
  for (const path of [canonical, generator, derived]) {
    mkdirSync(join(f.root, path, '..'), { recursive: true });
    writeFileSync(join(f.root, path), '{}');
  }
  const initial = lib.digest(f.root, config);
  writeFileSync(join(f.root, derived), '{"generated":"changed"}');
  assert.equal(lib.digest(f.root, config), initial);
  assert.equal(lib.matchAny(derived, [...actual.sources, ...Object.values(actual.owners).flat()]), false);
  writeFileSync(join(f.root, canonical), '{"source":"changed"}');
  const afterCanonical = lib.digest(f.root, config);
  assert.notEqual(afterCanonical, initial);
  const beforeGenerator = lib.targetDigest(f.root, config, { file: 'tests/generate.test.mjs', closure: [generator] });
  writeFileSync(join(f.root, generator), '// changed generator');
  assert.equal(lib.digest(f.root, config), afterCanonical);
  assert.notEqual(lib.targetDigest(f.root, config, { file: 'tests/generate.test.mjs', closure: [generator] }), beforeGenerator);
});

test('cluster evidence is a push reminder, a release blocker, and an exclusive-path blocker', t => {
  const root = mkdtempSync(join(tmpdir(), 'semantic-cluster-gate-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const write = (file, text) => {
    mkdirSync(join(root, file, '..'), { recursive: true });
    writeFileSync(join(root, file), text);
  };
  const cluster = 'tests/cluster.test.mjs';
  const unit = 'tests/unit.test.mjs';
  write('semantic/specs/01-probe/README.md', '# Probe\n\n## Rules\n\n- **AB-01** Cluster fact.\n- **AB-02** Unit fact.\n\n## 术语表\n\n- Fact: a stored row.\n');
  write('semantic/specs/01-probe/contracts/invariants.json', JSON.stringify({
    title: 'probe', format_version: 1, items: [
      { id: 'AB-01', owner: 'probe', checks: ['test'], status: '有效' },
      { id: 'AB-02', owner: 'probe', checks: ['test'], status: '有效' },
    ],
  }));
  const story = `---
id: cluster-fact
title: Cluster fact
proves: [AB-01]
---
# Cluster fact

## 前提

A stored row is available.

## 经过

Run the unit and database tests.

## 应该看到

Both tests confirm the stored row.
`;
  const binding = lib.scenarioBindingDigest(lib.parseFrontMatter(story));
  write('semantic/scenarios/cluster-fact.md', story);
  write(cluster, '// @' + 'proves AB-01\n' + '// @' + `scenario cluster-fact@${binding}\n`);
  write(unit, '// @' + 'proves AB-02\n' + '// @' + `scenario cluster-fact@${binding}\n`);
  write('src/providers/sqlite/mod.rs', 'fn sqlite() {}\n');
  write('src/providers/postgres/mod.rs', 'fn postgres() {}\n');
  const config = {
    specs: [{ name: 'probe', dir: '01-probe' }],
    sources: ['src/**'],
    owners: { probe: ['src/**'] },
    tests: ['tests'],
    results: '.harness/evidence',
    evidence: {
      global_impact: ['shared.txt'],
      cluster_providers: { postgres: ['src/providers/postgres/**'], mysql: ['src/providers/mysql/**'] },
      cluster_files: { postgres: [cluster], mysql: [], shared: [] },
      cluster_commands: { postgres: 'npm test -- --with-cluster=pg' },
      bootstrap_command: 'npm test',
    },
  };
  write('semantic/config.json', JSON.stringify(config));
  write('shared.txt', 'base\n');
  const unitRecord = join(root, '.harness/evidence', `${lib.sha(`test:${unit}`)}.json`);
  const stale = join(root, '.harness/evidence', `${lib.sha(`test:${cluster}`)}.json`);
  mkdirSync(join(root, '.harness/evidence'), { recursive: true });
  writeFileSync(unitRecord, JSON.stringify({
    target: `test:${unit}`, file: unit, digest: lib.targetDigestForFile(root, config, unit), outcome: 'pass', database: null,
  }));
  writeFileSync(stale, JSON.stringify({
    target: `test:${cluster}`, file: cluster, digest: '0000000000000000', outcome: 'pass', database: 'postgres',
  }));
  const map = fileURLToPath(new URL('../scripts/map.mjs', import.meta.url));
  const run = (args) => spawnSync(process.execPath, [map, ...args], { cwd: root, encoding: 'utf8', timeout: 15000 });
  const remind = run(['--changed', 'src/providers/sqlite/mod.rs']);
  assert.equal(remind.status, 0, remind.stderr + remind.stdout);
  assert.match(remind.stdout, /待集群验证/);
  assert.match(remind.stdout, /no blockers/);
  const rendered = run(['--json']);
  assert.equal(rendered.status, 0, rendered.stderr);
  assert.equal(JSON.parse(rendered.stdout).scenarios.find(item => item.id === 'cluster-fact').result, '待集群验证');
  const release = run(['--changed', '--release', 'src/providers/sqlite/mod.rs']);
  assert.equal(release.status, 1, release.stdout);
  assert.match(release.stdout, /待集群验证/);
  const exclusive = run(['--changed', 'src/providers/postgres/mod.rs']);
  assert.equal(exclusive.status, 1, exclusive.stdout);
  assert.match(exclusive.stdout, /npm test -- --with-cluster=pg/);
  rmSync(join(root, '.harness/evidence'), { recursive: true, force: true });
  const empty = run(['--changed', 'src/providers/sqlite/mod.rs']);
  assert.equal(empty.status, 1, empty.stdout);
  assert.match(empty.stdout, /npm test/);
});

/* A project whose evidence is native to one host, run twice: the Windows declaration (evidence a Windows
 * host produces, deferrable off Windows) and its mirror, the POSIX declaration (deferrable on Windows).
 * Whichever host runs the test sees one half whole and the other flag refused. */
function nativeDeferral(t, { native, label, title, key, flag, header }) {
  const f = fixture(t);
  const { root, config } = f;
  const write = (file, contents) => {
    mkdirSync(join(root, file, '..'), { recursive: true });
    writeFileSync(join(root, file), contents);
  };
  write('semantic/specs/01-probe/README.md', [
    '# Probe', '## Rules', '- **AB-01** Shared behavior.', '- **AB-02** Native behavior.',
    '## 异常和边界场景', '| 场景 | 行为 | 约束 |', '| --- | --- | --- |',
    '| ' + title + ' run | Run native | AB-02 |', '## 术语表', '- Native: real platform execution.',
  ].join('\n'));
  write('semantic/specs/01-probe/contracts/invariants.json', JSON.stringify({
    title: 'fixture', format_version: 1,
    items: ['AB-01', 'AB-02'].map(id => ({ id, owner: 'probe', checks: ['test'], status: '有效' })),
  }));
  const nativeStory = [
    '---', 'id: native-' + label, 'title: Native ' + title, 'proves: [AB-02]', 'edge: [probe：' + title + ' run]',
    '---', '## 前提', 'A real native fixture.', '## 经过', 'Run the test.', '## 应该看到', 'It passes.',
  ].join('\n');
  write('semantic/scenarios/native-' + label + '.md', nativeStory);
  const mixedStory = nativeStory.split('\n')
    .filter(line => !line.startsWith('edge:'))
    .map(line => line === 'id: native-' + label ? 'id: mixed-' + label
      : line === 'proves: [AB-02]' ? 'proves: [AB-01]' : line);
  write('semantic/scenarios/mixed-' + label + '.md', mixedStory.join('\n'));
  const mixedBinding = lib.scenarioBindingDigest(lib.loadScenarios(root).find(story => story.meta.id === 'mixed-' + label));
  write('semantic/issues/Q-0001.md', [
    '---', 'id: Q-0001', 'kind: 实现偏差', 'refs: [AB-02]', 'found_by: 开发', 'status: 未解决',
    'scenario: native-' + label, '---', '# Native acceptance',
  ].join('\n'));
  write('src/implementation.mjs', '');
  const shared = 'tests/shared.test.mjs';
  const nativeFile = 'tests/native-' + label + '.test.mjs';
  const binding = '// @' + 'scenario mixed-' + label + '@' + mixedBinding + '\n';
  write(shared, binding);
  write(nativeFile, '// @' + 'proves AB-01\n' + binding);
  const coverage = new URL('../../../../semantic/checks/coverage.mjs', import.meta.url).href;
  write('semantic/checks/coverage.mjs', 'export { default } from ' + JSON.stringify(coverage));
  Object.assign(config, {
    tests: ['tests'],
    evidence: {},
    results: 'evidence',
    extensions: [{ module: 'coverage.mjs' }],
    [key]: {
      scenarios: ['native-' + label, 'mixed-' + label], tests: [nativeFile], constraints: ['AB-02'], issues: ['Q-0001'],
    },
  });
  write('semantic/config.json', JSON.stringify(config));
  const save = (file, outcome) => write('evidence/' + lib.sha('test:' + file) + '.json', JSON.stringify({
    file, target: 'test:' + file, digest: lib.targetDigestForFile(root, config, file), outcome,
  }));
  const run = (script, ...args) => spawnSync(process.execPath, [
    fileURLToPath(new URL('../scripts/' + script, import.meta.url)), ...args,
  ], { cwd: root, encoding: 'utf8', timeout: 15000 });
  const strict = run('check.mjs');
  assert.equal(strict.status, 1);
  assert.match(strict.stderr, new RegExp(title + ' run'));
  assert.match(strict.stderr, /AB-02/);
  // The deferral is accepted only on the host that cannot produce the evidence.
  const deferrableHere = native === 'win32' ? process.platform !== 'win32' : process.platform === 'win32';
  const scoped = run('check.mjs', flag);
  if (!deferrableHere) {
    assert.equal(scoped.status, 2);
    return;
  }
  assert.equal(scoped.status, 0, scoped.stderr);
  assert.match(scoped.stdout, new RegExp(header));
  const affected = () => run('map.mjs', '--changed', flag, 'src/implementation.mjs');
  const missing = affected();
  assert.equal(missing.status, 1, missing.stdout + missing.stderr);
  assert.match(missing.stdout, /AB-01.*有证据未通过/);
  save(shared, 'pass');
  const ready = affected();
  assert.equal(ready.status, 0, ready.stdout + ready.stderr);
  assert.match(ready.stdout, /open issue Q-0001/);
  const json = run('map.mjs', '--json');
  assert.equal(JSON.parse(json.stdout).constraints.find(item => item.id === 'AB-02').state, '缺证据');
  save(nativeFile, 'fail');
  const failed = affected();
  assert.equal(failed.status, 1, failed.stdout + failed.stderr);
  assert.match(failed.stdout, /AB-01.*有证据未通过/);
  write('semantic/issues/Q-0002.md', [
    '---', 'id: Q-0002', 'kind: 规范缺口', 'refs: [AB-01]', 'found_by: 开发', 'status: 未解决',
    '---', '# Shared issue',
  ].join('\n'));
  save(nativeFile, 'pass');
  const outstanding = affected();
  assert.equal(outstanding.status, 1, outstanding.stdout + outstanding.stderr);
  assert.match(outstanding.stdout, /1 blockers:\n- open issue Q-0002/);
}

test('Windows deferral preserves current failures, missing shared evidence, and strict defaults', t => nativeDeferral(t, {
  native: 'win32', label: 'windows', title: 'Windows', key: 'windows_native_evidence', flag: '--defer-windows', header: 'Windows native evidence deferred',
}));

test('POSIX deferral preserves current failures, missing shared evidence, and strict defaults', t => nativeDeferral(t, {
  native: 'posix', label: 'posix', title: 'POSIX', key: 'posix_native_evidence', flag: '--defer-posix', header: 'POSIX native evidence deferred',
}))

/* A constraint that is reviewed and tested, and proven by native files alone (N-02's shape). The deferral
 * must put it off like a test-only one and never list it as a blocker; what is kept here decides whether
 * anything is left to block. A review that is due again, a review that was never recorded, or a failing
 * gate blocks on every host. Run for both declarations: the code path is one, the flag and host are not. */
function reviewedNativeDeferral(t, { native, label, title, key, flag, header }) {
  const f = fixture(t);
  const { root, config } = f;
  const write = (file, contents) => {
    mkdirSync(join(root, file, '..'), { recursive: true });
    writeFileSync(join(root, file), contents);
  };
  write('semantic/specs/01-probe/README.md', [
    '# Probe', '## Rules', '- **AB-01** Reviewed native behavior.', '- **AB-02** Reviewed again later.',
    '- **AB-03** Gated native behavior.', '- **AB-04** Never reviewed native behavior.', '## 术语表',
    '- Native: real platform execution.',
  ].join('\n'));
  write('semantic/specs/01-probe/contracts/invariants.json', JSON.stringify({
    title: 'fixture', format_version: 1,
    items: [
      { id: 'AB-01', owner: 'probe', checks: ['review', 'test'], status: '有效',
        reviewed: { by: 'fixture-reviewer', digest: lib.sha('Reviewed native behavior.') } },
      // Signed against other text: the review is due again.
      { id: 'AB-02', owner: 'probe', checks: ['review', 'test'], status: '有效',
        reviewed: { by: 'fixture-reviewer', digest: '0'.repeat(16) } },
      { id: 'AB-03', owner: 'probe', checks: ['gate', 'test'], status: '有效' },
      { id: 'AB-04', owner: 'probe', checks: ['review', 'test'], status: '有效' },
    ],
  }));
  write('src/implementation.mjs', '');
  const nativeFile = 'tests/native-' + label + '.test.mjs';
  // One native file proves all four; the check that reads the registry is the real one, reached through a
  // re-export, and the gate passes.
  write(nativeFile, '// @' + 'proves AB-01 AB-02 AB-03 AB-04\n');
  const coverage = new URL('../../../../semantic/checks/coverage.mjs', import.meta.url).href;
  write('semantic/checks/coverage.mjs', 'export { default } from ' + JSON.stringify(coverage));
  write('semantic/checks/gate.mjs', 'export const proves = ["AB-03"]; export default () => "Gate passed";');
  Object.assign(config, {
    tests: ['tests'],
    evidence: {},
    results: 'evidence',
    extensions: [{ module: 'coverage.mjs' }, { module: 'gate.mjs' }],
    [key]: { scenarios: [], tests: [nativeFile], constraints: ['AB-01', 'AB-02', 'AB-03', 'AB-04'], issues: [] },
  });
  write('semantic/config.json', JSON.stringify(config));
  const run = (script, ...args) => spawnSync(process.execPath, [
    fileURLToPath(new URL('../scripts/' + script, import.meta.url)), ...args,
  ], { cwd: root, encoding: 'utf8', timeout: 15000 });
  // The four are proven, so the strict consistency check passes; only the affected-area gate can block.
  assert.equal(run('check.mjs').status, 0, run('check.mjs').stderr);
  const deferredHere = native === 'win32' ? process.platform !== 'win32' : process.platform === 'win32';
  // Without the flag nothing is deferred: every one of the four is a blocker. The three with evidence keep
  // what they have (a failing review, a 未运行 test); the one never reviewed has no review evidence at all.
  const strict = run('map.mjs', '--changed', 'src/implementation.mjs');
  assert.equal(strict.status, 1, strict.stdout + strict.stderr);
  assert.doesNotMatch(strict.stdout, /deferred/);
  assert.match(strict.stdout, /4 blockers:/);
  for (const [id, state] of [['AB-01', '有证据未通过'], ['AB-02', '有证据未通过'], ['AB-03', '有证据未通过'], ['AB-04', '缺证据']]) {
    assert.ok(strict.stdout.includes(`- ${id} (probe) ${state}\n`), `${id} blocks with ${state}:\n${strict.stdout}`);
  }
  if (!deferredHere) return;
  const scoped = run('map.mjs', '--changed', flag, 'src/implementation.mjs');
  assert.equal(scoped.status, 1, scoped.stdout + scoped.stderr);
  // Every one of the four had its native test evidence deferred, so each is on the deferred list, under
  // the contract header (the same spelling check.mjs prints, colon included).
  assert.match(scoped.stdout, new RegExp(`${header}:\\n(?:- .*\\n)*?- AB-01 \\(probe\\) ${title} native evidence pending`));
  for (const id of ['AB-02', 'AB-03', 'AB-04']) assert.ok(scoped.stdout.includes(`- ${id} (probe) ${title} native evidence pending`), `${id} deferred`);
  // Only what is kept here and does not pass still blocks: the review that is due again, and the review
  // that was never recorded. Both read as 缺证据 once their test evidence is put off (stateOf names the
  // missing check before the failing one); what matters is that neither is put off. A current review and
  // a passing gate leave nothing to block.
  const lines = scoped.stdout.split('\n');
  assert.deepEqual(lines.slice(lines.findIndex((line) => /^\d+ blockers:$/.test(line))),
    ['2 blockers:', '- AB-02 (probe) 缺证据', '- AB-04 (probe) 缺证据', '']);
}

test('Windows deferral puts off a reviewed constraint proven only by Windows-native files, and keeps a due review blocking', t => reviewedNativeDeferral(t, {
  native: 'win32', label: 'windows', title: 'Windows', key: 'windows_native_evidence', flag: '--defer-windows', header: 'Windows native evidence deferred',
}))

test('POSIX deferral puts off a reviewed constraint proven only by POSIX-native files, and keeps a due review blocking', t => reviewedNativeDeferral(t, {
  native: 'posix', label: 'posix', title: 'POSIX', key: 'posix_native_evidence', flag: '--defer-posix', header: 'POSIX native evidence deferred',
}))

function sdkCheck(source) {
  const root = resolve(import.meta.dirname, '../../../..');
  const sem = join(root, 'semantic');
  const specDir = join(sem, 'specs/05-sdk');
  const contractPath = join(specDir, 'contracts/openapi.json');
  const contract = JSON.parse(readFileSync(contractPath, 'utf8'));
  contract['x-errors'].catalog = [{ code: 'KNOWN' }];
  // This fixture varies the error catalogue. The request configuration check
  // still validates the real, read-only contract and generated SDK files.
  const clientPath = join(root, 'packages/engine-sdk/src/client.ts');
  const errorsPath = join(root, 'packages/engine-sdk/src/errors.ts');
  // The Device-egress reverse check reads the engine's Device HTTP egress, the real catalogue on disk
  // and the SDK's open-code tables. None varies with the catalogue this fixture replaces, so the
  // tables are carried with the fixture source and the check keeps its own real references.
  const tables = readOpenCodeTables(readFileUnchanged(errorsPath, 'utf8'));
  assert.equal(tables.split('\n').length, OPEN_CODE_TABLES.length, 'the real errors.ts declares every open-code table');
  const failures = [];
  checkSdk({ root, sem, options: {},
    specs: [{ name: '服务接口', dir: specDir }],
    read(path) {
      if (path === contractPath) return JSON.stringify(contract);
      if (path === errorsPath) return `${source}\n${tables}`;
      assert.equal(path, clientPath);
      return readFileSync(path, 'utf8');
    },
    fail: (...args) => failures.push(args.join(': ')),
  });
  return failures;
}

test('SDK error catalogue rejects unknown and missing codes independently of other literals/comments', () => {
  assert.deepEqual(sdkCheck('export const ERROR_CODES = ["KNOWN"] as const; const unrelated = "OTHER";'), []);
  assert.ok(sdkCheck('export const ERROR_CODES = ["KNOWN", "NEW_2"] as const;').some(x => x.includes('NEW_2')));
  assert.ok(sdkCheck('/* KNOWN */ export const ERROR_CODES = []; const unrelated = "KNOWN";').some(x => x.includes('KNOWN')));
  assert.deepEqual(sdkCheck("export const ERROR_CODES = [/* OTHER */ 'KNOWN',] as const;"), []);
});
