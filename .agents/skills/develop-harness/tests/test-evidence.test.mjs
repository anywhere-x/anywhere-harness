import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { chmodSync, cpSync, existsSync, mkdtempSync, mkdirSync, readdirSync, readFileSync, realpathSync, rmSync, statSync, truncateSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { test } from 'node:test';
import { parseFrontMatter, scenarioBindingDigest, sha, verificationInputDigest } from '../scripts/lib.mjs';
import { resolveCargo } from '../../../../scripts/with-cargo.mjs';
import {
  collectRustEvidence, recordNodeEvidence, recordRustEvidence, recordSuiteEvidence, runNodeTests, runRustTests,
} from '../scripts/test-evidence.mjs';

const story = `---
id: test-evidence-fixture
proves: [T-01]
---
# Fixture

## 经过

Run the real Node test file.

## 应该看到

Only completed cases can satisfy the binding.
`;
const binding = scenarioBindingDigest(parseFrontMatter(story));
const scenario = 'scenario:test-evidence-fixture';
const pass = 'test("executed", () => assert.equal(2 + 2, 4));';
const skip = 'test.skip("unavailable", () => assert.fail("must not run"));';
const exeSuffix = process.platform === 'win32' ? '.exe' : '';

function rustOutput(summary, { artifact = true } = {}) {
  const source = '/fixture/packages/engine/crates/example/tests/contract.rs';
  const executable = '/fixture/packages/engine/target/debug/deps/contract-1234';
  return [
    ...(artifact ? [JSON.stringify({ reason: 'compiler-artifact', profile: { test: true },
      executable, target: { src_path: source } })] : []),
    `     Running tests/contract.rs (${executable})`,
    'running 2 tests',
    'test root_case ... ok',
    'test support::module_case ... ok',
    summary,
  ].join('\n');
}

function rustEvidence(output, exitCode = 0) {
  return collectRustEvidence({ root: '/fixture', cwd: '/fixture/packages/engine', output, exitCode,
    watched: new Set(['packages/engine/crates/example/tests/contract.rs',
      'packages/engine/crates/example/tests/support.rs']),
    readDependency: () => 'crates/example/tests/contract.rs:\ncrates/example/tests/support.rs:\n',
    readSource: path => path.endsWith('support.rs')
      ? '#[tokio::test]\n// Scenario marker before the function.\nasync fn module_case() {}'
      : '#[test] fn root_case() {}',
  });
}

test('Rust harness receipts attribute executed tests to the Cargo entry point and compiled modules', () => {
  const output = rustOutput('test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s');
  for (const transcript of [output, output.replace('Running tests/contract.rs', 'Running tests\\contract.rs')]) {
    const result = rustEvidence(transcript);
    assert.equal(result.status, 'collected');
    assert.equal(result.passed, true);
    assert.equal(Object.keys(result.files).length, 2);
    for (const file of Object.values(result.files)) {
      assert.equal(file.status, 'pass');
      assert.equal(file.counts.passed, 2);
    }
  }
});

test('Rust ignored, filtered, failed, empty and incomplete harnesses cannot prove a file', () => {
  for (const [summary, expected] of [
    ['ok. 1 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out;', 'fail'],
    ['ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out;', 'fail'],
    ['FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out;', 'fail'],
    ['ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;', 'no_executed_tests'],
  ]) {
    const result = rustEvidence(rustOutput(`test result: ${summary}`));
    assert.ok(Object.values(result.files).every(file => file.status === expected));
    assert.equal(result.passed, false);
  }
  assert.ok(Object.values(rustEvidence(rustOutput('')).files).every(file => file.status === 'uncollected'));
  assert.deepEqual(rustEvidence(rustOutput('test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;', { artifact: false })).files, {});
});

test('Rust single-thread libtest output with inherited child stdout is still attributed per case', () => {
  // With --test-threads=1 an Engine child inherits the libtest stdout fd, so its
  // JSON lines land between "test NAME ... " and the status line libtest prints.
  // The status belongs to the one started case that has no status yet.
  const source = '/fixture/packages/engine/crates/example/tests/contract.rs';
  const executable = '/fixture/packages/engine/target/debug/deps/contract-1234';
  const output = [
    JSON.stringify({ reason: 'compiler-artifact', profile: { test: true }, executable, target: { src_path: source } }),
    `     Running tests/contract.rs (${executable})`,
    'running 2 tests',
    'test root_case ... {"caller":"status-owner","op":"mkdir","result":"PATH_EXISTS"}',
    '{"caller":"status-owner","op":"write","result":"FILE_CONFLICT"}',
    'ok',
    '',
    'test support::module_case ... ',
    'FAILED',
    '',
    'failures:',
    '',
    'test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out;',
  ].join('\n');
  const result = collectRustEvidence({ root: '/fixture', cwd: '/fixture/packages/engine', output, exitCode: 101,
    watched: new Set(['packages/engine/crates/example/tests/contract.rs']),
    readDependency: () => 'crates/example/tests/contract.rs:\n',
    readSource: () => '#[test] fn root_case() {}' });
  assert.equal(result.passed, false);
  assert.deepEqual(result.harnesses[0].tests, [
    { name: 'root_case', status: 'ok' },
    { name: 'support::module_case', status: 'FAILED' },
  ]);
  // root_case is attributable; the failing summary keeps the file from passing.
  assert.equal(result.files['packages/engine/crates/example/tests/contract.rs'].status, 'fail');
});

test('Rust multi-thread libtest output is unaffected by the single-thread status fallback', () => {
  // A case body that prints a bare "ok" on a captured line must not be consumed
  // as a status when the real status already followed on the "test ... ok" line.
  const output = rustOutput('test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;')
    .replace('test root_case ... ok', 'test root_case ... ok\nok');
  const result = rustEvidence(output);
  assert.equal(result.passed, true);
  assert.equal(result.harnesses[0].tests.length, 2);
});

test('a failing Rust harness remains failed when another harness shares a compiled test source', () => {
  const pass = rustOutput('test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;');
  const failed = rustOutput('test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out;');
  for (const output of [pass + '\n' + failed, failed + '\n' + pass]) {
    assert.ok(Object.values(rustEvidence(output, 1).files).every(file => file.status === 'fail'));
  }
});

test('compilation alone does not prove a Rust helper or a cfg-disabled test module', () => {
  const result = collectRustEvidence({ root: '/fixture', cwd: '/fixture/packages/engine',
    output: rustOutput('test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;'),
    exitCode: 0, watched: new Set(['packages/engine/crates/example/tests/support.rs']),
    readDependency: () => 'crates/example/tests/support.rs:\n',
    readSource: () => '#[test] fn not_executed_on_this_platform() {}',
  });
  assert.deepEqual(result.files, {});
});

test('Rust recording rejects input drift even when the child reports a completed passing harness', t => {
  const project = fixture(t, { unused: pass });
  const source = join(project.root, 'tests', 'contract.rs');
  writeFileSync(source, '#[test] fn root_case() {}\n');
  const executable = join(project.root, 'target', 'contract-1234');
  const output = [JSON.stringify({ reason: 'compiler-artifact', profile: { test: true },
    executable, target: { src_path: source } }),
  `Running tests/contract.rs (${executable})`,
  'test root_case ... ok',
  'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;',
  ].join('\n');
  const child = join(project.root, 'cargo-fixture.cjs');
  writeFileSync(child, `process.stdout.write(${JSON.stringify(output)}); require('node:fs').writeFileSync('input.txt', 'changed');`);
  const { evidence, exitCode } = recordRustEvidence({ root: project.root, config: project.config,
    scope: 'synthetic-rust-child', cargo: process.execPath, cargoArgs: [child],
    spawnOptions: { cwd: project.root, env: process.env },
  });
  assert.equal(exitCode, 1);
  assert.equal(evidence.scope_outcome, 'fail');
  assert.notEqual(evidence.digest, evidence.end_digest);
  assert.deepEqual(evidence.results, {});
  assert.equal(evidence.files['tests/contract.rs'].status, 'stale');
  assert.equal(evidence.outcome, 'fail');
});

function fixture(t, sources) {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'aw-evidence-')));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const config = { specs: [], sources: ['input.txt'], tests: ['tests'], results: '.harness/results.json' };
  function put(path, text) {
    const target = join(root, path);
    mkdirSync(dirname(target), { recursive: true });
    writeFileSync(target, text);
  }
  put('semantic/config.json', JSON.stringify(config));
  put('semantic/scenarios/fixture.md', story);
  put('input.txt', 'original\n');
  const files = Object.entries(sources).map(([name, body]) => {
    const file = `tests/${name}.test.mjs`;
    const mark = '// @' + `scenario test-evidence-fixture@${binding}\n`;
    put(file, mark + 'import assert from "node:assert/strict";\nimport { test } from "node:test";\n' + body + '\n');
    return file;
  });
  return { root, config, files, scope: 'temporary-node-fixture' };
}

async function record(project) {
  const result = await recordNodeEvidence(project);
  assert.deepEqual(JSON.parse(readFileSync(join(project.root, project.config.results), 'utf8')), result.evidence);
  assert.equal(result.evidence.outcome, 'fail', 'the full standard suite was not evaluated');
  return result;
}

test('one real completed file and matching digest prove the bound scenario', async t => {
  const project = fixture(t, { pass });
  const { evidence, exitCode } = await record(project);
  assert.equal(exitCode, 0);
  assert.equal(evidence.scope_outcome, 'pass');
  assert.match(evidence.digest, /^[a-f0-9]{16}$/);
  assert.equal(evidence.end_digest, evidence.digest);
  assert.deepEqual(evidence.results, { 'test:tests/pass.test.mjs': 'pass', [scenario]: 'pass' });
  assert.equal(evidence.files['tests/pass.test.mjs'].counts.passed, 1);
});

test('zero cases, absent platform and skipped cases cannot prove files or scenes', async t => {
  const project = fixture(t, {
    empty: '',
    platform: 'if (process.platform === "not-a-platform") ' + pass,
    skipped: skip,
  });
  const { evidence, exitCode } = await record(project);
  assert.equal(exitCode, 1);
  assert.deepEqual(evidence.results, {});
  assert.equal(evidence.scope_outcome, 'fail');
  for (const file of project.files) {
    assert.equal(evidence.files[file].exit_code, 0, `${file} exits zero in Node`);
  }
  assert.equal(evidence.files['tests/empty.test.mjs'].status, 'uncollected');
  assert.equal(evidence.files['tests/platform.test.mjs'].status, 'uncollected');
  assert.equal(evidence.files['tests/skipped.test.mjs'].status, 'no_executed_tests');
  assert.equal(evidence.files['tests/skipped.test.mjs'].counts.skipped, 1);
});

test('actual failure survives alongside a passed file and a partially skipped file', async t => {
  const project = fixture(t, {
    pass,
    failed: 'test("required fixture", () => assert.ok(false, "fixture unavailable"));',
    mixed: `${pass}\n${skip}`,
    unseen: 'throw new Error("module failed before collection");',
  });
  const { evidence, exitCode } = await record(project);
  assert.equal(exitCode, 1);
  assert.equal(evidence.scope_outcome, 'fail');
  assert.deepEqual(evidence.results, {
    'test:tests/pass.test.mjs': 'pass',
    'test:tests/failed.test.mjs': 'fail',
    'test:tests/mixed.test.mjs': 'fail',
    [scenario]: 'fail',
  });
  assert.equal(evidence.files['tests/failed.test.mjs'].exit_code, 1);
  assert.equal(evidence.files['tests/mixed.test.mjs'].exit_code, 0);
  assert.equal(evidence.files['tests/unseen.test.mjs'].exit_code, 1);
  assert.equal(evidence.files['tests/unseen.test.mjs'].status, 'uncollected');
});

test('changing a watched input during the real test invalidates file and scenario verdicts', async t => {
  const project = fixture(t, { drift: `import { writeFileSync } from 'node:fs';
    test('mutates the fixture input', () => writeFileSync('input.txt', 'changed\\n'));` });
  const { evidence, exitCode } = await record(project);
  assert.equal(exitCode, 1);
  assert.equal(evidence.scope_outcome, 'fail');
  assert.notEqual(evidence.end_digest, evidence.digest);
  assert.equal(evidence.files['tests/drift.test.mjs'].counts.passed, 1);
  assert.deepEqual(evidence.results, {});
});

test('a per-target run keeps evidence for targets it did not execute', async t => {
  const project = fixture(t, { pass });
  project.config.evidence = { global_impact: ['input.txt'] };
  project.config.results = '.harness/evidence';
  writeFileSync(join(project.root, 'semantic/config.json'), JSON.stringify(project.config));
  const kept = join(project.root, '.harness/evidence', 'kept.json');
  mkdirSync(join(project.root, '.harness/evidence'), { recursive: true });
  writeFileSync(kept, '{"target":"test:tests/other.test.mjs","file":"tests/other.test.mjs","digest":"aaaaaaaaaaaaaaaa","outcome":"pass"}\n');
  const { evidence, exitCode } = await recordSuiteEvidence({ ...project, stages: [
    { name: 'node', run: () => runNodeTests({ root: project.root, cwd: project.root, patterns: ['tests/*.test.mjs'] }) },
  ] });
  assert.equal(exitCode, 0);
  assert.equal(evidence.outcome, 'pass');
  assert.equal(evidence.digest, verificationInputDigest(project.root, project.config));
  assert.equal(evidence.end_digest, evidence.digest);
  assert.deepEqual(JSON.parse(readFileSync(join(project.root, '.harness/results.json'), 'utf8')), evidence);
  assert.equal(readFileSync(kept, 'utf8').includes('tests/other.test.mjs'), true);
  const written = readdirSync(join(project.root, '.harness/evidence')).filter(name => name.endsWith('.json') && name !== 'kept.json');
  assert.equal(written.length, 1);
});

test('target evidence records the test runtime when it differs from the collector host', async t => {
  const project = fixture(t, { pass });
  const file = 'tests/pass.test.mjs';
  project.config.evidence = { global_impact: ['input.txt'] };
  project.config.results = '.harness/evidence';
  writeFileSync(join(project.root, 'semantic/config.json'), JSON.stringify(project.config));
  const runtime = { platform: process.platform === 'linux' ? 'win32' : 'linux', arch: 'x64' };
  const { evidence, exitCode } = await recordSuiteEvidence({ ...project, stages: [{
    name: 'remote-runtime-fixture',
    run: () => ({ runtime, exit_code: 0, passed: true, files: { [file]: { status: 'pass' } } }),
  }] });
  assert.equal(exitCode, 0);
  assert.equal(evidence.platform, process.platform);
  assert.deepEqual(evidence.stages[0].runtime, runtime);
  const recordPath = join(project.root, project.config.results, `${sha('test:' + file)}.json`);
  const receipt = JSON.parse(readFileSync(recordPath, 'utf8'));
  assert.equal(receipt.platform, runtime.platform);
  assert.equal(receipt.arch, runtime.arch);
});

test('a cluster-only file gets evidence only from an explicitly declared cluster stage', async t => {
  const project = fixture(t, { pass });
  const file = 'tests/pass.test.mjs';
  project.config.evidence = { global_impact: ['input.txt'], cluster_files: { postgres: [file] } };
  project.config.results = '.harness/evidence';
  writeFileSync(join(project.root, 'semantic/config.json'), JSON.stringify(project.config));
  const stage = { name: 'real-node', run: () => runNodeTests({
    root: project.root, cwd: project.root, patterns: [file],
  }) };
  const recordPath = join(project.root, project.config.results, `${sha('test:' + file)}.json`);
  const regular = await recordSuiteEvidence({ ...project, stages: [stage] });
  assert.equal(regular.exitCode, 0);
  assert.equal(existsSync(recordPath), false);
  const cluster = await recordSuiteEvidence({ ...project, stages: [{ ...stage, lane: 'cluster' }] });
  assert.equal(cluster.exitCode, 0);
  const receipt = JSON.parse(readFileSync(recordPath, 'utf8'));
  assert.equal(receipt.outcome, 'pass');
  assert.equal(receipt.database, 'postgres');
  assert.equal(receipt.lane, 'cluster');
});

test('standalone cluster evidence shares the target directory and keeps its scoped report', t => {
  const project = fixture(t, { pass });
  const file = 'tests/contract.rs';
  const source = join(project.root, file);
  const executable = join(project.root, 'target', 'contract');
  writeFileSync(source, '#[test] fn root_case() {}\n');
  const targetConfig = { ...project.config, results: '.harness/evidence',
    evidence: { global_impact: ['input.txt'], cluster_files: { postgres: [file] } } };
  writeFileSync(join(project.root, 'semantic/config.json'), JSON.stringify(targetConfig));
  const output = [
    JSON.stringify({ reason: 'compiler-artifact', profile: { test: true }, executable, target: { src_path: source } }),
    `Running tests/contract.rs (${executable})`, 'test root_case ... ok',
    'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;',
  ].join('\n');
  const result = recordRustEvidence({ ...project, targetConfig, scope: 'cluster-fixture',
    cargo: process.execPath, cargoArgs: ['-e', `console.log(${JSON.stringify(output)})`], spawnOptions: { cwd: project.root } });
  assert.equal(result.exitCode, 0);
  assert.equal(result.evidence.scope_outcome, 'pass');
  assert.equal(result.evidence.outcome, 'fail');
  const recordPath = join(project.root, targetConfig.results, `${sha('test:' + file)}.json`);
  const receipt = JSON.parse(readFileSync(recordPath, 'utf8'));
  assert.equal(receipt.outcome, 'pass');
  assert.equal(receipt.database, 'postgres');
  assert.equal(receipt.lane, 'cluster');
});

test('the suite combines observed Rust and Node receipts before resolving a shared scenario', async t => {
  const project = fixture(t, { pass });
  const source = join(project.root, 'tests', 'contract.rs');
  const executable = join(project.root, 'target', 'contract-1234');
  writeFileSync(source, `// @${'scenario'} test-evidence-fixture@${binding}\n#[test] fn root_case() {}\n`);
  const output = [
    JSON.stringify({ reason: 'compiler-artifact', profile: { test: true }, executable, target: { src_path: source } }),
    `Running tests/contract.rs (${executable})`, 'test root_case ... ok',
    'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;',
    'Doc-tests contract', 'test src/lib.rs - demo (line 2) ... ok',
    'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;',
  ].join('\n');
  const stages = [
    { name: 'rust', run: watched => runRustTests({ root: project.root, watched, cargo: process.execPath,
      cargoArgs: ['-e', `console.log(${JSON.stringify(output)})`], spawnOptions: { cwd: project.root } }) },
    { name: 'node', run: () => runNodeTests({ root: project.root, cwd: project.root, patterns: ['tests/*.test.mjs'] }) },
  ];
  const { evidence, exitCode } = await recordSuiteEvidence({ ...project, stages });
  assert.equal(exitCode, 0);
  assert.equal(evidence.outcome, 'pass');
  assert.deepEqual(evidence.results, { 'test:tests/contract.rs': 'pass', 'test:tests/pass.test.mjs': 'pass', [scenario]: 'pass' });
  assert.equal(evidence.stages[0].harnesses[1].tests[0].name, 'src/lib.rs - demo (line 2)');
  assert.equal(evidence.stages[1].files['tests/pass.test.mjs'].tests[0].name, 'executed');
  assert.equal(evidence.digest, evidence.end_digest);
  assert.deepEqual(JSON.parse(readFileSync(join(project.root, project.config.results), 'utf8')), evidence);
});

function cargoFixture(t) {
  const project = fixture(t, { pass });
  const checkout = resolve(import.meta.dirname, '../../../..');
  const found = resolveCargo(checkout, { ...process.env, RUSTUP_AUTO_INSTALL: '0' });
  assert.ok(found, 'Run npm run doctor to locate the pinned Cargo toolchain');
  const { cargo, env } = found;
  const options = { cwd: project.root, env: { ...env } };
  delete options.env.CARGO_BUILD_TARGET;
  delete options.env.CARGO_BUILD_BUILD_DIR;
  delete options.env.RUSTC_WORKSPACE_WRAPPER;
  delete options.env.CARGO_ENCODED_RUSTFLAGS;
  delete options.env.RUSTFLAGS;
  Object.assign(options.env, { CARGO_TARGET_DIR: join(project.root, 'target'), RUST_TEST_THREADS: '2',
    CARGO_TERM_COLOR: 'never', RUST_TEST_NOCAPTURE: '0' });
  const cargoArgs = ['test', '--workspace', '--locked', '--offline', '--message-format=json-render-diagnostics'];
  const put = (file, body) => {
    const path = join(project.root, file);
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, body);
  };
  const config = { ...project.config, sources: ['input.txt', 'Cargo.toml', 'Cargo.lock', '*/Cargo.toml', '*/src/**', '*/build.rs'],
    tests: ['alpha/tests', 'beta/tests'] };
  put('semantic/config.json', JSON.stringify(config));
  put('Cargo.toml', '[workspace]\nmembers = ["alpha", "beta", "gamma"]\nresolver = "3"\n');
  put('gamma/Cargo.toml', '[package]\nname = "gamma"\nversion = "0.1.0"\nedition = "2024"\n');
  put('gamma/src/main.rs', 'fn main() {}\n#[test] fn binary_case() {}');
  for (const name of ['alpha', 'beta']) {
    const gated = name === 'alpha' ? '\n[features]\nfixture-opt-in = []\n[[test]]\nname = "gated"\nrequired-features = ["fixture-opt-in"]\n' : '';
    put(`${name}/Cargo.toml`, `[package]\nname = "${name}"\nversion = "0.1.0"\nedition = "2024"\n${gated}`);
    put(`${name}/build.rs`, `fn main() { println!("cargo:rustc-env=DELIVERY_FIXTURE=${name}"); }`);
    put(`${name}/src/lib.rs`, `/// \`\`\`
/// assert!(true);
/// \`\`\`
pub fn public_api() {}
#[cfg(test)] mod tests {
    use std::sync::{Mutex, Condvar};
    use std::time::Duration;
    static READY: (Mutex<u8>, Condvar) = (Mutex::new(0), Condvar::new());
    fn rendezvous() {
        let mut ready = READY.0.lock().unwrap();
        *ready += 1;
        READY.1.notify_all();
        let (_ready, timed_out) = READY.1.wait_timeout_while(ready, Duration::from_secs(10), |n| *n != 2).unwrap();
        assert!(!timed_out.timed_out(), "one libtest process must keep both test threads");
    }
    #[test] fn first() { rendezvous(); }
    #[test] fn second() { rendezvous(); }
}`);
    put(`${name}/tests/same.rs`, `#[test] fn cargo_runtime_context() {
        assert!(std::env::current_dir().unwrap().ends_with("${name}"));
        assert_eq!(std::env::var("DELIVERY_FIXTURE").unwrap(), "${name}");
    }`);
  }
  put('alpha/examples/compile_only.rs', 'fn main() { panic!("default cargo test only builds this example"); }');
  put('alpha/tests/gated.rs', 'compile_error!("an inactive required feature excludes this entire target");');
  const rustMark = '// @' + `scenario test-evidence-fixture@${binding}\n`;
  const overlap = name => `${name === 'a' ? rustMark : ''}#[test] fn independent_target() {
      if std::env::var_os("TEST_TARGET_OVERLAP").is_none() { return; }
      let state = std::env::current_dir().unwrap().join("../target");
      let peer = if "${name}" == "a" { "b" } else { "a" };
      std::fs::write(state.join("started-${name}"), "active").unwrap();
      let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
      while !state.join(format!("started-{peer}")).exists() {
          assert!(std::time::Instant::now() < until, "whole targets must overlap");
          std::thread::sleep(std::time::Duration::from_millis(10));
      }
  }`;
  put('alpha/tests/overlap_a.rs', overlap('a'));
  put('beta/tests/overlap_b.rs', overlap('b'));
  const lock = spawnSync(cargo, ['generate-lockfile', '--offline'], options);
  assert.equal(lock.status, 0, lock.stderr?.toString() || lock.error?.message);
  return { ...project, config, cargo, cargoArgs, spawnOptions: options, put, rustMark,
    watched: new Set(['alpha/tests/same.rs', 'beta/tests/same.rs', 'alpha/tests/overlap_a.rs', 'beta/tests/overlap_b.rs']) };
}

function rustReceipts({ harnesses, files }) {
  return {
    harnesses: harnesses.map(({ executable, doctest, counts, tests }) => ({
      target: executable ?? doctest, counts, tests: [...tests].sort((a, b) => a.name.localeCompare(b.name)),
    })).sort((a, b) => a.target.localeCompare(b.target)),
    files,
  };
}

function runCargoSuite(project, jobs, after = () => ({ exit_code: 0 })) {
  return recordSuiteEvidence({ ...project, stages: [
    { name: 'rust', run: (watched, assertUnchanged) => runRustTests({ ...project, watched, assertUnchanged, jobs }) },
    { name: 'subsequent standard stage', run: after },
  ] });
}

if (process.platform !== 'win32') {
  test('Cargo target pool keeps stderr out of the libtest case receipts', async t => {
    const project = cargoFixture(t);
    project.put('alpha/tests/overlap_a.rs', project.rustMark + `
      #[test] fn logs_without_trailing_newline() {
        use std::io::{Write, stderr};
        stderr().write_all(b"child stderr").unwrap();
      }`);
    project.spawnOptions.env.ANYWHERE_RUST_TARGET_WEIGHTS = '--lib=2';
    project.spawnOptions.env.RUST_TEST_THREADS = '1';
    const { evidence, exitCode } = await runCargoSuite(project, 2);
    assert.equal(exitCode, 0, evidence.stages[0].error);
    assert.equal(evidence.outcome, 'pass');
    assert.equal(evidence.results['test:alpha/tests/overlap_a.rs'], 'pass');
  });

  test('Cargo target pool matches serial receipts and retains Cargo cwd, env, doctests and libtest threads', async t => {
    const project = cargoFixture(t);
    const baseline = await runCargoSuite(project, 1);
    assert.equal(baseline.exitCode, 0);
    const [serial] = baseline.evidence.stages;
    assert.equal(serial.harnesses.length, 9);
    assert.equal(serial.harnesses.filter(harness => harness.doctest).length, 2);
    assert.deepEqual(Object.keys(serial.files).sort(), [...project.watched].sort());
    assert.equal(baseline.evidence.results[scenario], 'pass');
    project.spawnOptions.env.TEST_TARGET_OVERLAP = '1';
    const parallel = await runCargoSuite(project, 2);
    assert.equal(parallel.exitCode, 0, parallel.evidence.stages[0].error);
    assert.equal(parallel.evidence.outcome, 'pass');
    assert.deepEqual(rustReceipts(parallel.evidence.stages[0]), rustReceipts(serial));
    assert.deepEqual(parallel.evidence.results, baseline.evidence.results);
    assert.equal(parallel.evidence.digest, baseline.evidence.digest);
    assert.equal(parallel.evidence.end_digest, parallel.evidence.digest);
  });

  test('parallel Cargo tests can reopen the same workspace binary for their entire run', async t => {
    const project = cargoFixture(t);
    project.put('alpha/src/main.rs', 'fn main() {}');
    const wait = `fn wait_for(marker: &str) {
        let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !std::path::Path::new(marker).exists() {
            assert!(std::time::Instant::now() < until, "missing test marker {marker}");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }`;
    project.put('alpha/tests/stable_a.rs', wait + `
      #[test] fn dependency_stays_published() {
        use std::os::unix::fs::MetadataExt;
        let binary = env!("CARGO_BIN_EXE_alpha");
        let first = std::fs::metadata(binary).unwrap().ino();
        std::fs::write("../target/read-first-binary", "").unwrap();
        wait_for("../target/started-peer-test");
        assert_eq!(std::fs::metadata(binary).unwrap().ino(), first,
            "Cargo replaced a running test's companion binary");
        assert!(std::process::Command::new(binary).status().unwrap().success());
      }`);
    project.put('alpha/tests/stable_b.rs', wait + `
      #[test] fn peer_test_uses_binary() {
        wait_for("../target/read-first-binary");
        assert!(std::process::Command::new(env!("CARGO_BIN_EXE_alpha")).status().unwrap().success());
        std::fs::write("../target/started-peer-test", "").unwrap();
      }`);
    // With separate Cargo shards, hold the peer build until the first test
    // has observed the companion binary. This makes the race repeatable.
    project.put('cargo-wrapper', `#!${process.execPath}
      const { spawnSync } = require('node:child_process');
      const { existsSync } = require('node:fs');
      const args = process.argv.slice(2);
      const selector = args.indexOf('--test');
      if (selector !== -1 && args[selector + 1] === 'stable_b') {
        const deadline = Date.now() + 10000;
        while (!existsSync('target/read-first-binary')) {
          if (Date.now() > deadline) process.exit(2);
          Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 10);
        }
      }
      const child = spawnSync(${JSON.stringify(project.cargo)}, args, { stdio: 'inherit' });
      process.exit(child.status ?? 1);`);
    project.cargo = join(project.root, 'cargo-wrapper');
    chmodSync(project.cargo, 0o700);
    const { evidence, exitCode } = await runCargoSuite(project, 2);
    assert.equal(exitCode, 0, evidence.stages[0].error);
    assert.equal(evidence.outcome, 'pass');
  });

  test('Cargo records actual group spans and can prioritize matching groups from a previous receipt', async t => {
    const project = cargoFixture(t);
    const hint = join(project.root, 'timings.json');
    const baseline = await runCargoSuite(project, 2);
    assert.equal(baseline.exitCode, 0);
    const original = baseline.evidence.stages[0].cargo_targets;
    const cargoOrder = ['--lib', '--test overlap_a', '--test same', '--test overlap_b', '--bin gamma'];
    const order = timing => timing.groups.map(group => group.args.join(' '));
    assert.deepEqual(order(original), cargoOrder);
    assert.equal(original.jobs, 2);
    for (const [i, group] of original.groups.entries()) {
      assert.equal(group.exit_code, 0);
      assert.ok(group.started_ms >= 0 && group.ended_ms >= group.started_ms);
      assert.ok(original.groups.slice(0, i).filter(prior => prior.ended_ms > group.started_ms).length < 2);
    }
    const byName = name => original.groups.find(group => group.args.join(' ') === name);
    const weight = (group, duration) => ({ ...group, ended_ms: group.started_ms + duration });
    const hints = [weight(byName('--test overlap_a'), 1000), weight(byName('--test overlap_b'), 1000),
      weight(byName('--lib'), 900), weight(byName('--lib'), 800), // ambiguous receipt
      { ...weight(byName('--test same'), 800), sources: ['alpha/tests/same.rs'] }, // only half the group
      { ...weight(byName('--test same'), 700), args: ['--test', 'unknown'] }];
    const old = structuredClone(baseline.evidence);
    old.stages[0].cargo_targets.groups = hints;
    old.results[scenario] = 'fail'; // Only timings may affect the current run.
    project.spawnOptions.env.ANYWHERE_RUST_TARGET_TIMINGS = hint;
    writeFileSync(hint, JSON.stringify(old));
    const prioritized = await runCargoSuite(project, 2);
    assert.equal(prioritized.exitCode, 0);
    assert.deepEqual(order(prioritized.evidence.stages[0].cargo_targets),
      ['--test overlap_a', '--test overlap_b', '--lib', '--test same', '--bin gamma']);
    assert.deepEqual(rustReceipts(prioritized.evidence.stages[0]), rustReceipts(baseline.evidence.stages[0]));
    assert.deepEqual(prioritized.evidence.results, baseline.evidence.results);
    for (const previous of [{ ...old, digest: 'stale' }, null]) {
      if (previous) writeFileSync(hint, JSON.stringify(previous));
      else rmSync(hint);
      const current = await runCargoSuite(project, 2);
      assert.equal(current.exitCode, 0);
      assert.deepEqual(order(current.evidence.stages[0].cargo_targets), cargoOrder);
    }
  });

  test('Cargo failure keeps the serial exit code and bound failure evidence', async t => {
    const project = cargoFixture(t);
    project.put('alpha/tests/overlap_a.rs', project.rustMark + '#[test] fn example_failure() { panic!("required failure"); }');
    const serial = await runCargoSuite(project, 1, () => assert.fail('must retain Rust stage failure'));
    const parallel = await runCargoSuite(project, 2, () => assert.fail('must retain Rust stage failure'));
    assert.equal(serial.exitCode, 101);
    assert.equal(parallel.exitCode, serial.exitCode);
    assert.equal(parallel.evidence.results[scenario], 'fail');
    assert.equal(parallel.evidence.stages[1].status, 'not_run');
    const [stage] = parallel.evidence.stages;
    assert.equal(stage.exit_code, 101);
    assert.equal(stage.harnesses.some(harness => harness.doctest), false);
    assert.deepEqual(stage.files['alpha/tests/overlap_a.rs'].tests, [{ name: 'example_failure', status: 'FAILED' }]);
  });

  test('a successful Cargo child that omits a planned target fails the suite', async t => {
    const project = cargoFixture(t);
    project.put('cargo-wrapper', `#!${process.execPath}
      const { spawnSync } = require('node:child_process');
      const args = process.argv.slice(2);
      if (args.includes('--tests')) process.exit(0);
      const child = spawnSync(${JSON.stringify(project.cargo)}, args, { stdio: 'inherit' });
      process.exit(child.status ?? 1);`);
    project.cargo = join(project.root, 'cargo-wrapper');
    chmodSync(project.cargo, 0o700);
    const { evidence, exitCode } = await runCargoSuite(project, 2);
    assert.equal(exitCode, 1);
    const [stage] = evidence.stages;
    assert.equal(stage.exit_code, 0);
    assert.equal(stage.status, 'fail');
    assert.match(stage.error, /recorded a different executable set/);
    assert.equal(stage.harnesses.some(harness => harness.doctest), false);
    for (const file of ['alpha/tests/same.rs', 'beta/tests/same.rs']) {
      assert.equal(evidence.results['test:' + file], undefined);
    }
  });

  test('without target weights jobs keeps meaning concurrent groups and libtest threads are left alone', async t => {
    const project = cargoFixture(t);
    // Deliberately leave RUST_TEST_THREADS unset: libtest picks its own default
    // and the runner must neither charge nor override it.
    delete project.spawnOptions.env.RUST_TEST_THREADS;
    for (const name of ['alpha', 'beta']) {
      project.put(`${name}/src/lib.rs`, `#[cfg(test)] mod tests {
        #[test] fn records_threads() {
            let set = std::env::var_os("RUST_TEST_THREADS").is_some();
            std::fs::write(std::env::current_dir().unwrap().join("../target/threads-${name}"), if set {"set"} else {"unset"}).unwrap();
        }
        #[test] fn second() {}
    }`);
    }
    const { evidence, exitCode } = await runCargoSuite(project, 2);
    assert.equal(exitCode, 0, evidence.stages[0].error);
    const targets = evidence.stages[0].cargo_targets;
    assert.equal(targets.jobs, 2);
    // Two groups really ran at once: that is the original meaning of jobs.
    assert.ok(targets.groups.some((group, i) => targets.groups.slice(0, i)
      .some(prior => prior.ended_ms > group.started_ms)));
    for (const name of ['alpha', 'beta']) assert.equal(readFileSync(join(project.root, `target/threads-${name}`), 'utf8'), 'unset');
    for (const group of targets.groups) assert.equal(group.weight, undefined, 'no weight is charged without a weight spec');
    assert.equal(targets.peak_charge, 2);
  });

  test('Cargo weights charge one shared libtest case budget and pass each group its own thread count', async t => {
    const project = cargoFixture(t);
    // Each lib test records the thread count it actually received so the
    // assertion checks the real libtest environment, not the scheduler's intent.
    for (const name of ['alpha', 'beta']) {
      project.put(`${name}/src/lib.rs`, `#[cfg(test)] mod tests {
        #[test] fn records_threads() {
            let n: usize = std::env::var("RUST_TEST_THREADS").unwrap().parse().unwrap();
            std::fs::write(std::env::current_dir().unwrap().join("../target/threads-${name}"), n.to_string()).unwrap();
        }
        #[test] fn second() {}
    }`);
    }
    project.spawnOptions.env.ANYWHERE_RUST_TARGET_WEIGHTS = '--lib=4';
    project.spawnOptions.env.RUST_TEST_THREADS = '1';
    const { evidence, exitCode } = await recordSuiteEvidence({ ...project, stages: [
      { name: 'rust', run: (watched, assertUnchanged) => runRustTests({ ...project, watched, assertUnchanged, jobs: 6 }) },
    ] });
    assert.equal(evidence.stages[0].cargo_targets.jobs, 6, 'jobs is the case-thread budget in weighted mode');
    assert.equal(exitCode, 0, evidence.stages[0].error);
    const groups = evidence.stages[0].cargo_targets.groups;
    const byName = Object.fromEntries(groups.map(group => [group.args.join(' '), group]));
    assert.equal(byName['--lib'].weight, 4);
    for (const name of ['--test overlap_a', '--test overlap_b', '--test same', '--bin gamma']) {
      assert.equal(byName[name].weight, 1, name);
    }
    // The weighted group actually ran libtest with 4 case threads; the rest with 1.
    assert.equal(readFileSync(join(project.root, 'target/threads-alpha'), 'utf8'), '4');
    assert.equal(readFileSync(join(project.root, 'target/threads-beta'), 'utf8'), '4');
    // Total charge never exceeded the shared budget of 6.
    assert.equal(evidence.stages[0].cargo_targets.peak_charge, 6);
    for (const group of groups) {
      const live = groups.filter(other => other.started_ms <= group.started_ms && other.ended_ms > group.started_ms);
      assert.ok(live.reduce((sum, other) => sum + other.weight, 0) <= 6, `budget exceeded at ${group.args.join(' ')}`);
    }
    // Same Cargo target set as the unweighted run: nothing dropped, nothing added.
    assert.deepEqual(groups.map(group => group.args.join(' ')).sort(),
      ['--bin gamma', '--lib', '--test overlap_a', '--test overlap_b', '--test same']);
  });

  test('Cargo weights reject impossible or unmatched specs before launching anything', async t => {
    for (const [weights, threads, pattern] of [
      ['--lib=7', '1', /must be 1–6/],
      ['--test no_such_target=2', '1', /matches no Cargo target: --test no_such_target/],
      ['--lib=4', undefined, /Set RUST_TEST_THREADS to 1–6/],
    ]) await t.test(`${weights} / threads=${threads}`, async t => {
      const project = cargoFixture(t);
      project.spawnOptions.env.ANYWHERE_RUST_TARGET_WEIGHTS = weights;
      if (threads) project.spawnOptions.env.RUST_TEST_THREADS = threads;
      else delete project.spawnOptions.env.RUST_TEST_THREADS;
      const { evidence, exitCode } = await recordSuiteEvidence({ ...project, stages: [
        { name: 'rust', run: (watched, assertUnchanged) => runRustTests({ ...project, watched, assertUnchanged, jobs: 6 }) },
      ] });
      assert.equal(exitCode, 1);
      assert.equal(evidence.stages[0].status, 'fail');
      assert.match(evidence.stages[0].error, pattern);
      assert.equal(evidence.stages[0].harnesses.length, 0, 'no target may start with an invalid weight spec');
    });
  });

  test('a weight on a multi-target group charges once and Cargo runs that group in order', async t => {
    const project = cargoFixture(t);
    project.spawnOptions.env.ANYWHERE_RUST_TARGET_WEIGHTS = '--test same=3';
    // The unweighted --lib group needs 2 case threads for its in-process rendezvous.
    project.spawnOptions.env.RUST_TEST_THREADS = '2';
    for (const name of ['alpha', 'beta']) {
      project.put(`${name}/tests/same.rs`, `#[test] fn cargo_runtime_context() {
        let n: usize = std::env::var("RUST_TEST_THREADS").unwrap().parse().unwrap();
        std::fs::write(std::env::current_dir().unwrap().join("../target/same-threads-${name}"), n.to_string()).unwrap();
    }`);
    }
    const { evidence, exitCode } = await recordSuiteEvidence({ ...project, stages: [
      { name: 'rust', run: (watched, assertUnchanged) => runRustTests({ ...project, watched, assertUnchanged, jobs: 6 }) },
    ] });
    assert.equal(exitCode, 0, evidence.stages[0].error);
    const same = evidence.stages[0].cargo_targets.groups.find(group => group.args.join(' ') === '--test same');
    // One group = one charge, even though it spans two package executables.
    assert.equal(same.weight, 3);
    for (const name of ['alpha', 'beta']) assert.equal(readFileSync(join(project.root, `target/same-threads-${name}`), 'utf8'), '3');
    // Both package executables inside the group ran, and the ledger never charged
    // the group twice even though it spans two executables.
    assert.equal(evidence.stages[0].harnesses.filter(h => h.executable?.includes('/same-')).length, 2);
    assert.ok(evidence.stages[0].cargo_targets.peak_charge <= 6);
  });

  test('in weighted mode a failure stops new launches while in-flight groups drain', async t => {
    const project = cargoFixture(t);
    project.spawnOptions.env.ANYWHERE_RUST_TARGET_WEIGHTS = '--test overlap_a=2';
    // Unweighted groups (including --lib with its in-process rendezvous) need
    // 2 threads, so budget 2 is fully taken by any single running group.
    project.spawnOptions.env.RUST_TEST_THREADS = '2';
    // The weighted group fails after a short delay; a barrier file proves whether
    // later groups were still allowed to start after the failure was observed.
    project.put('alpha/tests/overlap_a.rs', project.rustMark + `#[test] fn fails_slowly() {
        std::thread::sleep(std::time::Duration::from_millis(300));
        panic!("weighted failure");
    }`);
    project.put('beta/tests/overlap_b.rs', `#[test] fn later_group() {
        std::fs::write(std::env::current_dir().unwrap().join("../target/later-group-started"), "yes").unwrap();
    }`);
    const { evidence, exitCode } = await recordSuiteEvidence({ ...project, stages: [
      { name: 'rust', run: (watched, assertUnchanged) => runRustTests({ ...project, watched, assertUnchanged, jobs: 2 }) },
    ] });
    assert.equal(exitCode, 101);
    const [stage] = evidence.stages;
    assert.equal(stage.exit_code, 101);
    assert.ok(stage.files['alpha/tests/overlap_a.rs'].tests.some(test => test.status === 'FAILED'));
    // Budget 2 is fully taken by the weighted group, so nothing else could start
    // before it; after its failure the runner must not launch the rest.
    assert.equal(existsSync(join(project.root, 'target/later-group-started')), false,
      'no new group may launch once a weighted group has failed');
    assert.ok(stage.cargo_targets.groups.every(group => group.ended_ms >= group.started_ms));
  });

  test('Cargo build input drift prevents target launch and withholds all scenario evidence', async t => {
    const project = cargoFixture(t);
    project.put('alpha/build.rs', 'fn main() { std::fs::write("../input.txt", "during build").unwrap(); }');
    const { evidence, exitCode } = await runCargoSuite(project, 2, () => assert.fail('must stop after build drift'));
    assert.equal(exitCode, 1);
    assert.equal(evidence.stages[0].status, 'stale');
    assert.equal(evidence.stages[1].status, 'not_run');
    assert.deepEqual(evidence.stages[0].harnesses, []);
    assert.notEqual(evidence.end_digest, evidence.digest);
    assert.deepEqual(evidence.results, {});
  });

  test('SIGTERM preserves a failed suite receipt and cleans same-group and detached Cargo descendants', { timeout: 15000 }, async t => {
    const project = cargoFixture(t);
    project.spawnOptions.env.ANYWHERE_FIXTURE_NODE = process.execPath;
    const children = `const { spawn } = require('node:child_process');
      for (const detached of [false, true]) {
        spawn('/bin/sh', ['-ec', 'trap "" TERM INT; mkfifo "$1.hold"; printf "%s" $$ > "$1.tmp"; mv "$1.tmp" "$1"; read line < "$1.hold"',
          'fixture', '../target/child-' + detached], { detached, stdio: 'ignore' });
      }`;
    project.put('alpha/tests/overlap_a.rs', `#[test] fn starts_long_lived_children() {
        let status = std::process::Command::new(std::env::var("ANYWHERE_FIXTURE_NODE").unwrap())
          .args(["-e", ${JSON.stringify(children)}]).status().unwrap();
        assert!(status.success());
    }`);
    const source = `import { runRustTests, recordSuiteEvidence } from ${JSON.stringify(new URL('../scripts/test-evidence.mjs', import.meta.url).href)};
      const { cargo, cargoArgs, config } = JSON.parse(process.argv[1]);
      const root = process.cwd();
      const { exitCode } = await recordSuiteEvidence({ root, config, stages: [
        { name: 'rust', run: (watched, assertUnchanged) => runRustTests({ root, watched, assertUnchanged, cargo, cargoArgs,
          spawnOptions: { cwd: root, env: process.env }, jobs: 2 }) }
      ] });
      process.exitCode = exitCode;`;
    const { cargo, cargoArgs, config } = project;
    const driver = spawn(process.execPath, ['--input-type=module', '-e', source, JSON.stringify({ cargo, cargoArgs, config })],
      { ...project.spawnOptions, stdio: 'ignore' });
    const closed = once(driver, 'close');
    const descendants = [];
    const live = pid => {
      const check = spawnSync('ps', ['-o', 'stat=', '-p', String(pid)], { encoding: 'utf8' });
      return check.status === 0 && /^\s*[^Z\s]/.test(check.stdout);
    };
    t.after(() => {
      if (driver.exitCode === null && driver.signalCode === null) driver.kill('SIGTERM');
      for (const child of descendants.filter(live)) process.kill(child, 'SIGKILL');
    });
    for (const detached of [false, true]) {
      const marker = join(project.root, 'target/child-' + detached);
      await waitUntil(() => existsSync(marker), 'Cargo test descendant did not start');
      const pid = Number(readFileSync(marker, 'utf8'));
      assert.ok(Number.isSafeInteger(pid) && pid > 1 && live(pid));
      descendants.push(pid);
    }
    assert.ok(driver.kill('SIGTERM'));
    assert.deepEqual(await closed, [143, null]);
    await waitUntil(() => descendants.every(pid => !live(pid)), 'Cargo test descendant is still alive');
    const resultsPath = join(project.root, config.results);
    const evidence = JSON.parse(readFileSync(resultsPath, 'utf8'));
    assert.equal(evidence.outcome, 'fail');
    assert.equal(evidence.stages[0].signal, 'SIGTERM');
    assert.equal(evidence.stages[0].exit_code, 143);
    assert.equal(existsSync(resultsPath + '.lock'), false);
  });
}

async function waitUntil(predicate, message) {
  const until = performance.now() + 10000;
  while (!predicate()) {
    assert.ok(performance.now() < until, message);
    await new Promise(fulfill => setTimeout(fulfill, 25));
  }
}

test('the formal driver builds a fresh SDK once before Rust reverse tests load it', async t => {
  for (const stale of [false, true]) await t.test(stale ? 'stale SDK dist' : 'no SDK dist', t => {
    const { root, config } = fixture(t, { pass });
    function put(file, body) {
      const path = join(root, file);
      mkdirSync(dirname(path), { recursive: true });
      writeFileSync(path, body);
    }
    const driver = 'scripts/test-engine.mjs';
    mkdirSync(join(root, 'scripts'));
    for (const path of [driver, 'scripts/with-cargo.mjs', 'scripts/test-engine-select.mjs', 'scripts/machine.mjs', 'scripts/rust-test-scheduling.mjs', 'scripts/rust-test-scheduling.test.mjs', 'scripts/rust-target-cache.mjs']) {
      cpSync(new URL(`../../../../${path}`, import.meta.url), join(root, path));
    }
    cpSync(new URL('../scripts', import.meta.url), join(root, '.agents/skills/develop-harness/scripts'), { recursive: true });
    const productDeviceFile = 'packages/engine/crates/engine-server/src/product_device/ws_smoke.mjs';
    const nativeProduct = ['darwin', 'linux', 'win32'].includes(process.platform);
    put('semantic/config.json', JSON.stringify({ ...config, tests: ['packages/*/tests/**', dirname(productDeviceFile), 'scripts/rust-test-scheduling.test.mjs'] }));
    mkdirSync(join(root, 'packages/engine'), { recursive: true });
    if (stale) {
      put('packages/engine-sdk/dist/index.js', 'export const sdk = "stale";');
      put('packages/engine-sdk/dist/obsolete.js', 'throw new Error("obsolete SDK")');
    }
    const passingTest = 'import { test } from "node:test";\ntest("executed", () => {});';
    const reverseFiles = ['rust', 'sdk'].map(name => `packages/engine-sdk/tests/reverse-device-${name}.test.mjs`);
    for (const file of reverseFiles) put(file, `import { sdk } from '../dist/index.js';
      import assert from 'node:assert/strict';
      import { basename } from 'node:path';
      import { test } from 'node:test';
      test('the reverse fixture gets a fresh SDK and the built Device in its own workspace', () => {
        assert.equal(sdk, 'fresh');
        assert.equal(basename(process.cwd()), 'engine-sdk');
        assert.equal(basename(process.env.ANYWHERE_TEST_DEVICE_BIN), 'anywhere-device${exeSuffix}');
      });`);
    put(productDeviceFile, `import assert from 'node:assert/strict';
      import { readFileSync } from 'node:fs';
      import { basename } from 'node:path';
      import { test } from 'node:test';
      import { pathToFileURL } from 'node:url';
      test('product Device smoke uses the paired SDK and Rust artifacts', async () => {
        const { sdk } = await import(pathToFileURL(process.env.PRODUCT_DEVICE_SDK_ENTRY));
        assert.equal(sdk, 'fresh');
        assert.equal(basename(process.env.PRODUCT_DEVICE_ENGINE_BIN), 'anywhere-engine${exeSuffix}');
        assert.equal(basename(process.env.PRODUCT_DEVICE_RUST_DEVICE_BIN), 'anywhere-device${exeSuffix}');
        assert.equal(readFileSync(process.env.PRODUCT_DEVICE_ENGINE_BIN, 'utf8'), 'anywhere-engine');
        assert.equal(readFileSync(process.env.PRODUCT_DEVICE_RUST_DEVICE_BIN, 'utf8'), 'anywhere-device');
      });`);
    for (const testPath of [
      'packages/device-protocol/tests/protocol.test.mjs', 'packages/engine-sdk/tests/sdk.test.ts',
      'packages/engine-sdk/tests/sdk.test.mjs', 'packages/engine-runtime/tests/runtime.test.ts',
      'packages/engine-runtime/tests/launcher-isolation.test.ts', 'packages/engine-runtime/tests/spawn-error.test.ts',
      'packages/engine-runtime/tests/trusted-seed.test.ts', 'packages/engine-runtime/tests/rust-engine.integration.test.ts',
      'packages/engine-runtime/tests/package-cold.test.ts', 'packages/engine-runtime/tests/sync-engine.test.ts',
      'packages/engine-runtime/tests/platform-fallback.test.ts',
      'packages/engine-runtime/tests/archive-config.test.ts',
      'packages/engine-runtime/tests/windows-packed-runtime.test.ts',
      ...['lane_a', 'lane_b', 'media_revoked', 'media_ws', 'media_http'].map(
        name => `packages/engine/crates/engine-server/tests/fixed_http_mcp_reverse_${name}.test.mjs`),
      'packages/engine/crates/device-executor/tests/http_mcp_loopback.test.mjs',
      'packages/diagnostic-platform/tests/host.test.mjs', 'packages/mock-model/tests/mock.test.mjs',
      'packages/engine/tests/resolve.test.mjs',
      'scripts/stage-native-artifacts.test.mjs', 'scripts/pack-device-platform.test.mjs', 'scripts/pack-engine-platform.test.mjs', 'scripts/benchmark-engine.test.mjs',
      'scripts/with-cargo.test.mjs', 'scripts/rust-target-cache.test.mjs',
      'scripts/test-engine-env.test.mjs',
      'scripts/benchmark.test.mjs', 'scripts/cluster-selection.test.mjs', 'scripts/test-engine-select.test.mjs',
      'scripts/worktree.test.mjs',
    ]) put(testPath, passingTest);
    put('packages/engine-sdk/tests/sdk.test.ts', `
      import assert from 'node:assert/strict';
      import { basename } from 'node:path';
      import { test } from 'node:test';
      test('SDK tests use native executables reported by Cargo', () => {
        assert.equal(basename(process.env.ANYWHERE_TEST_ENGINE_BIN), 'anywhere-engine${exeSuffix}');
        assert.equal(basename(process.env.ANYWHERE_TEST_DEVICE_BIN), 'anywhere-device${exeSuffix}');
      });`);
    // Run the real suite driver and evidence collector, substituting only build tools.
    put('fake-cargo.mjs', `import childProcess from 'node:child_process';
      import { appendFileSync, mkdirSync, rmSync, writeFileSync, writeSync } from 'node:fs';
      import { syncBuiltinESMExports } from 'node:module';
      import { basename, resolve } from 'node:path';
      const original = childProcess.spawnSync;
      childProcess.spawnSync = (command, args, options) => {
        if (command === process.execPath && args[0]?.endsWith('rust-target-cache.mjs')) {
          [command, ...args] = args.slice(4);
        }
        if (!/^cargo(?:[.]exe)?$/i.test(basename(command))) return original(command, args, options);
        if (args[0] === '--version') return { status: 0 };
        if (args[0] === 'test') {
          const executable = resolve('target/test${exeSuffix}');
          if (args.includes('--workspace')) {
            for (const binary of ['anywhere-device', 'anywhere-engine']) rmSync(resolve('target', binary + '${exeSuffix}'), { force: true });
          }
          const event = { reason: 'compiler-artifact', profile: { test: true }, executable,
            target: { src_path: resolve('packages/engine/lib.rs') } };
          writeSync(options.stdio[1], [JSON.stringify(event), 'Running unittests lib.rs (' + executable + ')',
            'test complete_case ... ok', 'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;', ''].join('\\n'));
          return { status: 0 };
        }
        const selection = args.includes('--example') ? '--example' : '--bin';
        const name = args[args.indexOf(selection) + 1];
        appendFileSync('calls.log', name + '\\n');
        mkdirSync(resolve('target'), { recursive: true });
        const executable = resolve('target', name + '${exeSuffix}');
        writeFileSync(executable, name, { mode: 0o755 });
        const event = { reason: 'compiler-artifact', target: { name, kind: ['bin'] }, executable };
        return { status: 0, stdout: JSON.stringify(event) };
      };
      syncBuiltinESMExports();`);
    put('fake-npm.mjs', `import assert from 'node:assert/strict';
      import { appendFileSync, mkdirSync, rmSync, writeFileSync } from 'node:fs';
      const [, script, , workspace] = process.argv.slice(2);
      appendFileSync('calls.log', workspace + ' ' + script + '\\n');
      if (workspace === '@anywhere-x/engine-sdk') {
        const dist = 'packages/engine-sdk/dist';
        rmSync(dist, { recursive: true, force: true });
        mkdirSync(dist, { recursive: true });
        writeFileSync(dist + '/index.js', 'export const sdk = "fresh";');
      }`);
    const run = spawnSync(process.execPath, ['--import', './fake-cargo.mjs', driver, 'suite'], {
      cwd: root, encoding: 'utf8', timeout: 15000,
      env: { ...process.env, NODE_OPTIONS: '', NODE_TEST_CONTEXT: '', ENGINE_TEST_REDIS_SERVER: process.execPath, ANYWHERE_RUST_TARGET_JOBS: '1', ANYWHERE_DRIVER_TARGET_DIR: join(root, 'driver-target'), npm_execpath: join(root, 'fake-npm.mjs') },
    });
    assert.equal(run.status, 0, run.stdout + run.stderr);
    assert.deepEqual(readFileSync(join(root, 'calls.log'), 'utf8').trim().split('\n'), [
      '@anywhere-x/device-protocol build', '@anywhere-x/engine-sdk build', '@anywhere-x/engine-runtime build',
      'anywhere-device',
      'anywhere-engine',
      ...(process.platform === 'darwin' ? ['http-shell-fixture'] : []),
    ]);
    const evidence = JSON.parse(readFileSync(join(root, config.results), 'utf8'));
    assert.equal(evidence.outcome, 'pass');
    assert.equal(evidence.end_digest, evidence.digest);
    assert.ok(!evidence.stages.some(stage => stage.name === 'engine-server:sqlite-long-session'));
    if (nativeProduct) assert.equal(evidence.results['test:' + productDeviceFile], 'pass');
    for (const file of reverseFiles) {
      assert.equal(evidence.results['test:' + file], 'pass');
      assert.deepEqual(evidence.stages.filter(stage => stage.files?.[file]).map(stage => stage.name),
        ['engine-sdk:rust-reverse:test']);
    }
  });
});

test('Rust test entry reuses and reclaims only its own cache', t => {
  const { root } = fixture(t, { pass });
  mkdirSync(join(root, 'scripts'));
  mkdirSync(join(root, 'packages/engine'), { recursive: true });
  for (const path of ['scripts/test-engine.mjs', 'scripts/with-cargo.mjs', 'scripts/test-engine-select.mjs', 'scripts/machine.mjs', 'scripts/rust-test-scheduling.mjs', 'scripts/rust-target-cache.mjs']) {
    cpSync(new URL(`../../../../${path}`, import.meta.url), join(root, path));
  }
  cpSync(new URL('../scripts', import.meta.url), join(root, '.agents/skills/develop-harness/scripts'), { recursive: true });
  writeFileSync(join(root, 'fake-cargo.mjs'), `
    import childProcess from 'node:child_process';
    import { mkdirSync, truncateSync, writeFileSync, writeSync } from 'node:fs';
    import { syncBuiltinESMExports } from 'node:module';
    import { basename, resolve } from 'node:path';
    const original = childProcess.spawnSync;
    childProcess.spawnSync = (command, args, options) => {
      if (command === process.execPath && args[0]?.endsWith('rust-target-cache.mjs')) {
        [command, ...args] = args.slice(4);
      }
      if (!/^cargo(?:[.]exe)?$/i.test(basename(command))) return original(command, args, options);
      if (args?.[0] === '--version') return { status: 0, stdout: 'cargo 1.95.0\\n' };
      const { CARGO_TARGET_DIR, CARGO_BUILD_BUILD_DIR, CARGO_INCREMENTAL,
        CARGO_PROFILE_DEV_DEBUG, CARGO_PROFILE_TEST_DEBUG } = options.env;
      writeFileSync(resolve('cargo-env.json'), JSON.stringify([CARGO_TARGET_DIR,
        CARGO_BUILD_BUILD_DIR, CARGO_INCREMENTAL, CARGO_PROFILE_DEV_DEBUG, CARGO_PROFILE_TEST_DEBUG]));
      if (process.env.FIXTURE_GROW_CACHE) {
        mkdirSync(CARGO_BUILD_BUILD_DIR, { recursive: true });
        const artifact = resolve(CARGO_BUILD_BUILD_DIR, 'large-build');
        writeFileSync(artifact, '');
        truncateSync(artifact, 32);
      }
      const executable = resolve(CARGO_TARGET_DIR, 'test${exeSuffix}');
      const event = { reason: 'compiler-artifact', profile: { test: true }, executable,
        target: { src_path: resolve('packages/engine/lib.rs') } };
      writeSync(options.stdio[1], [JSON.stringify(event), 'Running unittests lib.rs (' + executable + ')',
        'test complete_case ... ok', 'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;', ''].join('\\n'));
      return { status: Number(process.env.FIXTURE_CARGO_EXIT ?? 0) };
    };
    syncBuiltinESMExports();`);
  const env = { ...process.env, NODE_OPTIONS: '', ENGINE_TEST_REDIS_SERVER: process.execPath };
  for (const key of ['CARGO_TARGET_DIR', 'CARGO_BUILD_TARGET_DIR', 'CARGO_BUILD_BUILD_DIR',
    'CARGO_INCREMENTAL', 'CARGO_PROFILE_DEV_DEBUG', 'CARGO_PROFILE_TEST_DEBUG', 'ANYWHERE_RUST_EVIDENCE_PATH']) {
    delete env[key];
  }
  const run = (overrides = {}) => spawnSync(process.execPath,
    ['--import', './fake-cargo.mjs', 'scripts/test-engine.mjs', 'test'],
    { cwd: root, env: { ...env, ...overrides }, encoding: 'utf8', timeout: 10000 });
  const cache = join(root, 'driver-target');
  const lock = join(cache, '.access', 'reclaim-999999-fixture');
  const artifact = join(cache, 'previous-build');
  env.ANYWHERE_DRIVER_TARGET_DIR = cache;
  env.ANYWHERE_DRIVER_TARGET_LIMIT = String(1024 ** 3);
  mkdirSync(cache, { recursive: true });
  writeFileSync(join(cache, '.anywhere-test-cache'), 'nope\n');
  writeFileSync(artifact, 'unowned');
  const unowned = run();
  assert.equal(unowned.status, 1, unowned.stdout + unowned.stderr);
  assert.equal(readFileSync(artifact, 'utf8'), 'unowned');
  rmSync(cache, { recursive: true });

  let result = run();
  assert.equal(result.status, 0, result.stdout + result.stderr);
  const cargoPaths = JSON.parse(readFileSync(join(root, 'cargo-env.json'), 'utf8'));
  const [target, buildDir, ...profile] = cargoPaths;
  assert.equal(dirname(dirname(dirname(target))), cache);
  assert.equal(buildDir, process.platform === 'win32' ? target : cache);
  assert.deepEqual(profile, ['0', '1', '1']);
  writeFileSync(artifact, 'cached');
  result = run();
  assert.equal(result.status, 0, result.stdout + result.stderr);
  assert.equal(readFileSync(artifact, 'utf8'), 'cached');
  assert.deepEqual(readdirSync(join(root, '.harness')).sort(), ['results-rust.json']);
  result = run({ ANYWHERE_RUST_EVIDENCE_PATH: '.harness/results-one-off.json' });
  assert.equal(result.status, 1, result.stdout + result.stderr);
  assert.match(result.stderr, /put the custom output outside .harness/);
  assert.equal(existsSync(join(root, '.harness/results-one-off.json')), false);
  result = run({ ANYWHERE_RUST_EVIDENCE_PATH: join(root, 'one-off.json') });
  assert.equal(result.status, 0, result.stdout + result.stderr);
  assert.ok(existsSync(join(root, 'one-off.json')));
  mkdirSync(lock);
  result = run();
  assert.equal(result.status, 0, result.stdout + result.stderr);
  assert.equal(existsSync(lock), false);
  assert.equal(readFileSync(artifact, 'utf8'), 'cached');

  result = run({ CARGO_TARGET_DIR: join(root, 'custom-target') });
  assert.equal(result.status, 0, result.stdout + result.stderr);
  assert.deepEqual(JSON.parse(readFileSync(join(root, 'cargo-env.json'), 'utf8')),
    cargoPaths);
  assert.equal(existsSync(join(root, 'custom-target')), false);
  for (const exitCode of [0, 7]) {
    result = run({ FIXTURE_GROW_CACHE: '1', FIXTURE_CARGO_EXIT: String(exitCode), ANYWHERE_DRIVER_TARGET_LIMIT: '1' });
    assert.equal(result.status, exitCode, result.stdout + result.stderr);
    assert.match(result.stdout, /Reclaimed /);
    assert.equal(existsSync(artifact), false);
    assert.equal(existsSync(join(buildDir, 'large-build')), false);
    assert.ok(existsSync(join(cache, '.anywhere-test-cache')));
    assert.deepEqual(readdirSync(join(root, '.harness')).sort(), ['results-rust.json']);
  }
});

test('the cluster suite records the complete macOS SQLite target before starting cloud fixtures', t => {
  const { root, config } = fixture(t, { pass });
  const driver = 'scripts/test-engine.mjs';
  const sqliteFile = 'tests/dispatch_subagent.rs';
  const targetDir = join(root, 'shared-target');
  mkdirSync(join(root, 'scripts'));
  mkdirSync(join(root, 'packages/engine'), { recursive: true });
  for (const path of [driver, 'scripts/with-cargo.mjs', 'scripts/test-engine-select.mjs', 'scripts/machine.mjs', 'scripts/rust-test-scheduling.mjs', 'scripts/rust-target-cache.mjs']) {
    cpSync(new URL(`../../../../${path}`, import.meta.url), join(root, path));
  }
  cpSync(new URL('../scripts', import.meta.url), join(root, '.agents/skills/develop-harness/scripts'), { recursive: true });
  writeFileSync(join(root, sqliteFile), '#[test] fn sqlite_case() {}\n');
  writeFileSync(join(root, 'fake-cargo.mjs'), `
    import assert from 'node:assert/strict';
    import childProcess from 'node:child_process';
    import { writeSync } from 'node:fs';
    import { syncBuiltinESMExports } from 'node:module';
    import { basename, resolve } from 'node:path';
    const original = childProcess.spawnSync;
    childProcess.spawnSync = (command, args, options) => {
      if (command === process.execPath && args[0]?.endsWith('rust-target-cache.mjs')) {
        [command, ...args] = args.slice(4);
      }
      if (basename(command) === 'cluster-cargo-proxy.mjs') return { status: 7 };
      if (!/^cargo(?:[.]exe)?$/i.test(basename(command))) return original(command, args, options);
      if (args[0] === '--version') return { status: 0 };
      assert.equal(resolve(options.env.CARGO_TARGET_DIR, '../../..'), process.env.CARGO_TARGET_DIR);
      const sqlite = args.includes('dispatch_subagent');
      if (sqlite) assert.deepEqual(args, ['test', '--locked', '--offline', '-p', 'anywhere-engine-server',
        '--features', 'database-contract-tests', '--test', 'dispatch_subagent',
        '--message-format=json-render-diagnostics', '--', '--test-threads=1', '--show-output']);
      const executable = resolve(options.env.CARGO_TARGET_DIR, sqlite ? 'dispatch_subagent${exeSuffix}' : 'workspace${exeSuffix}');
      const event = { reason: 'compiler-artifact', profile: { test: true }, executable,
        target: { src_path: resolve(sqlite ? '${sqliteFile}' : 'packages/engine/lib.rs') } };
      writeSync(options.stdio[1], [JSON.stringify(event), 'Running tests/fixture.rs (' + executable + ')',
        sqlite ? 'test sqlite_case ... ok' : 'test workspace_case ... ok',
        'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;', ''].join('\\n'));
      return { status: 0 };
    };
    syncBuiltinESMExports();
  `);
  const run = spawnSync(process.execPath, ['--import', './fake-cargo.mjs', driver, 'suite', '--with-cluster'], {
    cwd: root, encoding: 'utf8', timeout: 15000,
    env: { ...process.env, NODE_OPTIONS: '', NODE_TEST_CONTEXT: '', ENGINE_TEST_REDIS_SERVER: process.execPath, ANYWHERE_RUST_TARGET_JOBS: '1',
      ANYWHERE_RUST_TARGET_WEIGHTS: '', RUST_TEST_THREADS: '1', CARGO_TARGET_DIR: targetDir,
      ANYWHERE_DRIVER_TARGET_DIR: targetDir, npm_execpath: process.execPath },
  });
  assert.equal(run.status, 7, run.stdout + run.stderr);
  const evidence = JSON.parse(readFileSync(join(root, config.results), 'utf8'));
  const macos = process.platform === 'darwin';
  const [workspace, ...afterWorkspace] = evidence.stages;
  assert.equal(workspace.status, 'pass');
  if (macos) {
    const stage = afterWorkspace.shift();
    assert.equal(stage.name, 'engine-server:sqlite-long-session');
    assert.equal(stage.status, 'pass');
    assert.equal(stage.files[sqliteFile].status, 'pass');
    assert.equal(evidence.results['test:' + sqliteFile], 'pass');
  }
  assert.equal(afterWorkspace[0].name, 'cluster:store-contracts');
  assert.equal(afterWorkspace[0].status, 'fail');
  assert.equal(evidence.stages.find(stage => stage.name === 'engine-sdk:build').status, 'not_run');
});

test('regenerating identical Device contracts keeps both Cargo feature graphs fresh', t => {
  const project = cargoFixture(t);
  const repo = resolve(import.meta.dirname, '../../../..');
  const generator = 'packages/device-protocol/scripts/build-contracts.mjs';
  const contracts = [
    'semantic/specs/04-device/contracts/device-operations.schema.json',
    'semantic/specs/04-device/contracts/device-authorization.schema.json',
    'semantic/specs/05-sdk/contracts/deployment-identity.schema.json',
    'semantic/specs/05-sdk/contracts/device-endpoints.schema.json',
    'semantic/specs/04-device/contracts/device-local-frame.schema.json',
  ];
  for (const file of [generator, ...contracts]) project.put(file, readFileSync(join(repo, file)));
  cpSync(join(repo, 'node_modules/json-canonicalize'), join(project.root, 'node_modules/json-canonicalize'), { recursive: true });
  const manifest = 'packages/device-protocol/contracts/manifest.json';
  project.put('alpha/src/lib.rs', 'pub fn test_feature() -> bool { cfg!(feature = "fixture-opt-in") }');
  project.put('gamma/Cargo.toml', `[package]
name = "gamma"
version = "0.1.0"
edition = "2024"
[dependencies]
alpha = { path = "../alpha" }
[dev-dependencies]
alpha = { path = "../alpha", features = ["fixture-opt-in"] }
`);
  project.put('gamma/src/main.rs', `fn main() { println!("{} {}", alpha::test_feature(), include_str!("../../${manifest}").trim()); }`);
  project.put('gamma/tests/native.rs', '#[test] fn paired_binary_exists() { assert!(std::path::Path::new(env!("CARGO_BIN_EXE_gamma")).is_file()); }');
  // Gamma's dev-dependency now activates alpha's gated target in the workspace.
  project.put('alpha/tests/gated.rs', '#[test] fn feature_fixture() {}');
  const { cargo, spawnOptions, cargoArgs } = project;
  const env = { ...spawnOptions.env, CARGO_LOG: 'cargo::core::compiler::fingerprint=info' };
  const run = (command, args) => {
    const child = spawnSync(command, args, { ...spawnOptions, env, encoding: 'utf8', timeout: 15000 });
    assert.equal(child.status, 0, child.stderr || child.error?.message);
    return child;
  };
  run(cargo, ['generate-lockfile', '--offline']);
  const generate = () => run(process.execPath, [generator]);
  function build(workspace) {
    const args = workspace ? [...cargoArgs, '--no-run'] : ['build', '--locked', '--offline', '-p', 'gamma', '--bin', 'gamma', '--message-format=json-render-diagnostics'];
    const child = run(cargo, args);
    const artifacts = child.stdout.trim().split('\n').map(JSON.parse).filter(event => event.reason === 'compiler-artifact');
    const binary = artifacts.find(event => event.target.name === 'gamma' && event.target.kind.includes('bin') && !event.profile.test);
    const lib = artifacts.find(event => event.target.name === 'alpha' && event.target.kind.includes('lib') && !event.profile.test);
    assert.ok(binary?.executable && lib);
    assert.deepEqual(lib.features, workspace ? ['fixture-opt-in'] : []);
    const output = run(binary.executable, []).stdout;
    assert.equal(output, `${workspace} ${readFileSync(join(project.root, manifest), 'utf8').trim()}\n`);
    return { binary, stderr: child.stderr };
  }
  const outputs = ['device-operations.schema.json', 'device-authorization.schema.json',
    'deployment-identity.schema.json', 'device-endpoints.schema.json', 'device-local-frame.schema.json', 'manifest.json']
    .map(file => join(project.root, 'packages/device-protocol/contracts', file));
  outputs.push(join(project.root, 'packages/device-protocol/src/generated.ts'));
  mkdirSync(dirname(outputs.at(-1)), { recursive: true });
  assert.ok(outputs.every(file => !existsSync(file)));
  generate();
  const initial = outputs.map(file => {
    utimesSync(file, 1700000000, 1700000000);
    return { bytes: readFileSync(file), mtime: statSync(file, { bigint: true }).mtimeNs };
  });
  const testBuild = build(true);
  const runtimeBuild = build(false);
  assert.equal(runtimeBuild.binary.executable, testBuild.binary.executable);
  assert.deepEqual(runtimeBuild.binary.profile, testBuild.binary.profile);
  generate();
  for (const workspace of [true, false]) {
    const { binary, stderr } = build(workspace);
    assert.equal(binary.fresh, true, stderr);
  }
  generate();
  for (const [i, file] of outputs.entries()) {
    assert.deepEqual(readFileSync(file), initial[i].bytes);
    assert.equal(statSync(file, { bigint: true }).mtimeNs, initial[i].mtime, file);
  }
  const authority = JSON.parse(readFileSync(join(project.root, contracts[0]), 'utf8'));
  project.put(contracts[0], JSON.stringify({ ...authority, description: 'changed in regression fixture' }));
  generate();
  assert.notDeepEqual(readFileSync(outputs[0]), initial[0].bytes);
  assert.notDeepEqual(readFileSync(join(project.root, manifest)), initial[5].bytes);
  for (const workspace of [true, false]) {
    const { binary } = build(workspace);
    assert.equal(binary.fresh, false, 'Cargo must rebuild when the embedded contract changes');
  }
  rmSync(outputs[1]);
  generate();
  assert.deepEqual(readFileSync(outputs[1]), initial[1].bytes);
});

test('a missing receipt cannot pass the suite and a real nonzero exit leaves subsequent stages pending', async t => {
  const project = fixture(t, { empty: '', pass });
  const stages = [
    { name: 'node', run: () => runNodeTests({ root: project.root, cwd: project.root, patterns: ['tests/*.test.mjs'] }) },
    { name: 'build', run() {
      const child = spawnSync(process.execPath, ['-e', 'process.exit(7)']);
      return { exit_code: child.status };
    } },
    { name: 'blocked', run: () => assert.fail('must respect the failed prerequisite') },
  ];
  const { evidence, exitCode } = await recordSuiteEvidence({ ...project, stages });
  assert.equal(exitCode, 7);
  assert.equal(evidence.outcome, 'fail');
  assert.deepEqual(evidence.results, { 'test:tests/pass.test.mjs': 'pass' });
  assert.deepEqual(evidence.stages.map(({ status, exit_code }) => [status, exit_code]),
    [['fail', 0], ['fail', 7], ['not_run', null]]);
  assert.equal(evidence.stages[0].files['tests/empty.test.mjs'].status, 'uncollected');
});

test('input drift after a build discards earlier evidence and blocks later test launch', async t => {
  const project = fixture(t, { pass });
  let launched = false;
  const stages = [
    { name: 'node', run: () => runNodeTests({ root: project.root, cwd: project.root, patterns: project.files }) },
    { name: 'build', run() {
      const child = spawnSync(process.execPath, ['-e', 'require("node:fs").writeFileSync("input.txt", "drift")'],
        { cwd: project.root });
      return { exit_code: child.status };
    } },
    { name: 'blocked', run() { launched = true; } },
  ];
  const { evidence, exitCode } = await recordSuiteEvidence({ ...project, stages });
  assert.equal(launched, false);
  assert.equal(exitCode, 1);
  assert.equal(evidence.outcome, 'fail');
  assert.notEqual(evidence.digest, evidence.end_digest);
  assert.deepEqual(evidence.results, {});
  assert.deepEqual(evidence.stages.map(({ status, exit_code }) => [status, exit_code]),
    [['pass', 0], ['stale', 0], ['not_run', null]]);
  assert.equal(evidence.stages[0].files['tests/pass.test.mjs'].status, 'stale');
});
