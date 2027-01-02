import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { chmodSync, cpSync, existsSync, mkdtempSync, mkdirSync, readdirSync, readFileSync, realpathSync, rmSync, statSync, truncateSync, utimesSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative, resolve } from 'node:path';
import { test } from 'node:test';
import { globToRegex, parseFrontMatter, scenarioBindingDigest, sha, verificationInputDigest } from '../scripts/lib.mjs';
import { resolveCargo } from '../../../../scripts/with-cargo.mjs';
import {
  collectRustEvidence, publishTimings, receiptTail, recordNodeEvidence, recordRustEvidence, recordSuiteEvidence, runNodeTests,
  runRustTests, scenarioEvidenceGaps,
} from '../scripts/test-evidence.mjs';
import { CASES as REDACTION_CASES } from './fixtures/redaction-cases.mjs';
import { ANCHORS as GATE_ANCHORS } from './fixtures/gate-anchors.mjs';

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
/* Every script the suite driver imports. A fixture that copies the driver must copy all of them:
 * a copy that misses one fails to load, and the failure looks like a driver bug rather than a
 * fixture gap. `test-engine.mjs` is the first entry. */
const driverScripts = ['scripts/test-engine.mjs', 'scripts/with-cargo.mjs', 'scripts/test-engine-select.mjs',
  'scripts/machine.mjs', 'scripts/rust-test-scheduling.mjs', 'scripts/rust-target-cache.mjs', 'scripts/lockfile-platforms.mjs'];
/* What a driver script reads as it loads, beside the scripts: lockfile-platforms.mjs derives its platform
 * list from the entry packages' manifests when it is imported, resolved from its own location, so a fixture
 * that copies the driver without these two files fails to load it (ENOENT on packages/engine/package.json). */
const driverInputs = ['packages/engine/package.json', 'packages/device/package.json'];
function copyDriver(root, extra = []) {
  for (const path of [...driverScripts, ...extra, ...driverInputs]) {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    cpSync(new URL(`../../../../${path}`, import.meta.url), join(root, path));
  }
  cpSync(new URL('../scripts', import.meta.url), join(root, '.agents/skills/develop-harness/scripts'), { recursive: true });
}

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

/* A file that mixes always-present tests with tests the producer gated behind a
 * configuration. A build without that configuration honestly lacks the gated
 * cases, so the file is attributed on its always-present tests alone; an ungated
 * case that did not run still withholds the file. */
function mixedSource(gate, { ran, wrapper = '', targetCfg }) {
  const result = collectRustEvidence({ targetCfg, root: '/fixture', cwd: '/fixture/packages/engine',
    output: rustOutput(`test result: ok. ${ran.length} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;`)
      .replace('running 2 tests', `running ${ran.length} tests`)
      .replace(/test root_case \.\.\. ok\ntest support::module_case \.\.\. ok/, ran.map(name => `test ${name} ... ok`).join('\n')),
    exitCode: 0, watched: new Set(['packages/engine/crates/example/tests/contract.rs']),
    readDependency: () => 'crates/example/tests/contract.rs:\n',
    readSource: () => [
      wrapper,
      '#[test] fn always_present() {}',
      `${gate}#[tokio::test]`,
      'async fn behind_the_feature() {}',
      '#[test] fn second_always_present() {}',
    ].join('\n'),
  });
  return result.files['packages/engine/crates/example/tests/contract.rs'];
}

test('a single test fn gated behind a cfg feature does not withhold its file from a build without it', () => {
  // engine-store/start_queue.rs and tests/approval_config.rs gate one fn at a
  // time. The standard build compiles only the always-present cases; requiring
  // the gated name left these files with no record at all.
  const record = mixedSource('#[cfg(feature = "database-contract-tests")]\n',
    { ran: ['always_present', 'second_always_present'] });
  assert.equal(record?.status, 'pass');
  assert.deepEqual(record.tests.map(({ name }) => name), ['always_present', 'second_always_present']);
  // `cfg(all(test, feature = …))` nests parentheses; the gate is still read, so
  // the same two always-present cases still prove the file.
  assert.equal(mixedSource('#[cfg(all(test, feature = "database-contract-tests"))]\n',
    { ran: ['always_present', 'second_always_present'] })?.status, 'pass');
});

test('an ungated test that did not run still withholds a file that also has gated cases', () => {
  // second_always_present is not gated and is absent: the file cannot pass.
  assert.equal(mixedSource('#[cfg(feature = "database-contract-tests")]\n',
    { ran: ['always_present'] }), undefined);
  // `#[cfg(test)]` is the module every test lives in, not a gate on one case.
  assert.equal(mixedSource('#[cfg(test)]\n', { ran: ['always_present'] }), undefined);
});

test('a cfg-gated module block keeps withholding only the fns declared inside it', () => {
  const block = [
    '#[cfg(feature = "database-contract-tests")]',
    'mod counters {',
    '    use super::*;',
    '    #[test]',
    '    fn gated_helper_case() {}',
    '}',
    '',
  ].join('\n');
  const record = mixedSource('#[cfg(feature = "database-contract-tests")]\n',
    { ran: ['always_present', 'second_always_present'], wrapper: block });
  assert.equal(record?.status, 'pass');
  // The inline form `#[cfg(…)] mod x { … }` on one line is gated as well, and a
  // case outside any gated block that did not run is still required.
  const inline = '#[cfg(feature = "database-contract-tests")] mod probes {\n    #[test] fn inner() {}\n}\n';
  assert.equal(mixedSource('#[cfg(feature = "database-contract-tests")]\n',
    { ran: ['always_present', 'second_always_present'], wrapper: inline })?.status, 'pass');
  assert.equal(mixedSource('', { ran: ['always_present'], wrapper: inline }), undefined);
});

test('without compiler target facts, a platform test must still be reported', () => {
  const platformGates = [
    '#[cfg(not(windows))]\n',
    '#[cfg(unix)]\n',
    '#[cfg(all(test, unix))]\n',
    '#[cfg(all(test, not(target_os = "windows")))]\n',
    '#[cfg(any(target_os = "macos", target_os = "linux"))]\n',
    '#[cfg(target_os = "macos")]\n',
    '#[cfg(all(target_arch = "aarch64", target_pointer_width = "64"))]\n',
    '#[cfg(not(target_family = "windows"))]\n',
    '#[cfg(any(unix, target_os = "android"))]\n',
  ];
  for (const gate of platformGates) {
    // The platform case ran, so it is simply one of the declared tests.
    const ran = ['always_present', 'behind_the_feature', 'second_always_present'];
    assert.equal(mixedSource(gate, { ran })?.status, 'pass', gate.trim());
    assert.equal(mixedSource(gate, { ran })?.tests.length, 3, gate.trim());
    // A platform case that did NOT run still withholds the file: the file
    // claims a test the harness did not report, and that is not a pass.
    assert.equal(mixedSource(gate, { ran: ['always_present', 'second_always_present'] }), undefined, gate.trim());
  }
  // A feature gate remains a gate, alone and inside a platform combination.
  for (const gate of ['#[cfg(feature = "database-contract-tests")]\n', '#[cfg(all(unix, feature = "database-contract-tests"))]\n']) {
    assert.equal(mixedSource(gate, { ran: ['always_present', 'second_always_present'] })?.status, 'pass', gate.trim());
  }
  // The whole test module behind a platform condition is not a gate either.
  const block = '#[cfg(all(test, unix))]\nmod tests {\n    #[test] fn gated_helper_case() {}\n}\n';
  assert.equal(mixedSource('#[cfg(feature = "database-contract-tests")]\n',
    { ran: ['always_present', 'gated_helper_case', 'second_always_present'], wrapper: block })?.status, 'pass');
});

test('a mixed Rust file requires every case enabled on the reported target, including the Redis port test', () => {
  const unix = new Set(['unix', 'target_family="unix"', 'target_os="macos"']);
  const windows = new Set(['windows', 'target_family="windows"', 'target_os="windows"']);
  const ran = ['always_present', 'second_always_present'];
  for (const [condition, active, inactive] of [
    ['not(unix)', windows, unix], ['windows', windows, unix], ['unix', unix, windows],
    ['target_os = "macos"', unix, windows], ['target_family = "windows"', windows, unix],
    ['all(test, not(windows))', unix, windows], ['any(windows, feature = "extra")', windows, unix],
  ]) {
    const gate = `#[cfg(${condition})]\n`;
    assert.deepEqual(mixedSource(gate, { ran, targetCfg: inactive })?.tests.map(t => t.name), ran, condition);
    assert.equal(mixedSource(gate, { ran, targetCfg: active }), undefined, condition);
    assert.equal(mixedSource(gate, { ran: [...ran, 'behind_the_feature'], targetCfg: active })?.status, 'pass');
    assert.equal(mixedSource(gate, { ran: ['always_present'], targetCfg: inactive }), undefined);
  }
  for (const gate of ['#[cfg(miri)]\n', '#[cfg(any(windows, custom))]\n',
    '#[cfg(not(unix))] use std::io;\n', '#[cfg(not(unix))] fn helper() {}\n']) {
    assert.equal(mixedSource(gate, { ran, targetCfg: unix }), undefined, gate);
  }
  const wrapper = '#[cfg(not(unix))]\nmod remote {\n    #[test] fn port() {}\n}\n';
  const all = [...ran, 'behind_the_feature'];
  assert.equal(mixedSource('', { ran: all, targetCfg: unix, wrapper })?.status, 'pass');
  assert.equal(mixedSource('', { ran: all, targetCfg: windows, wrapper }), undefined);
  // An inactive module cannot excuse a missing active case with the same short name.
  assert.equal(mixedSource('', { ran, targetCfg: unix, wrapper: wrapper.replace('port', 'behind_the_feature') }), undefined);
});

test('a condition that holds in the standard build is no gate, whatever shape it is written in', () => {
  // A gate is a condition that is FALSE with `test` on and every feature off.
  // These are TRUE there, so the case exists and a harness that does not report
  // it has failed. Asking whether a feature is merely mentioned read all of
  // them for gates and let such a harness pass the file.
  const holds = [
    '#[cfg(any(test, feature = "database-contract-tests"))]\n',
    '#[cfg(not(all(feature = "a", feature = "b")))]\n',
    '#[cfg(all(not(feature = "a"), not(feature = "b")))]\n',
    '#[cfg(not(feature = "database-contract-tests"))]\n',
    '#[cfg(all(test, not(feature = "database-contract-tests")))]\n',
    '#[cfg(any(test, feature = "a", feature = "b"))]\n',
    '#[cfg(not(any(feature = "a", feature = "b")))]\n',
  ];
  for (const gate of holds) {
    // The case exists and ran: an ordinary pass.
    assert.equal(mixedSource(gate, { ran: ['always_present', 'behind_the_feature', 'second_always_present'] })?.status, 'pass', gate.trim());
    // The case exists and was not reported: a real failure, not an excused absence.
    assert.equal(mixedSource(gate, { ran: ['always_present', 'second_always_present'] }), undefined, gate.trim());
  }
  // These are FALSE in the standard build: the case is honestly absent, so the
  // file is proven by its always-present tests and the gated name is not required.
  const absent = [
    '#[cfg(feature = "database-contract-tests")]\n',
    '#[cfg(all(test, feature = "database-contract-tests"))]\n',
    '#[cfg(any(feature = "a", feature = "b"))]\n',
    '#[cfg(not(test))]\n',
    '#[cfg(all(test, any(feature = "a", feature = "b")))]\n',
    // A feature that is off makes the whole `all` false, whatever the platform member is.
    '#[cfg(all(unix, feature = "a"))]\n',
  ];
  for (const gate of absent) {
    assert.equal(mixedSource(gate, { ran: ['always_present', 'second_always_present'] })?.status, 'pass', gate.trim());
  }
  // A predicate this does not know never decides on its own: on its own, or
  // beside a feature in `any`, the condition is `unknown` and the case stays
  // required — `any(unix, feature = "a")` may well hold here, so its absence
  // is a harness that did not report it, not a build that lacks it.
  for (const gate of ['#[cfg(unix)]\n', '#[cfg(debug_assertions)]\n', '#[cfg(any(unix, feature = "a"))]\n',
    '#[cfg(not(unix))]\n', '#[cfg(any(unix, windows))]\n', '#[cfg(miri)]\n']) {
    assert.equal(mixedSource(gate, { ran: ['always_present', 'second_always_present'] }), undefined, gate.trim());
    assert.equal(mixedSource(gate, { ran: ['always_present', 'behind_the_feature', 'second_always_present'] })?.status, 'pass', gate.trim());
  }
});

/* The regression this guards against was found on real files, so it is locked on
 * real files: each anchor is read from this checkout and attributed from a
 * harness that ran exactly the functions the standard lane ran for it. The
 * anchors mix always-present cases with platform-gated ones, and only the
 * compiler's facts for the host tell the collector which of the two a
 * declaration is: the gate-anchors fixture holds a macOS run, the mixed anchors
 * below a Windows one, so each names the facts of the host its run came from. */
const CRATES = 'packages/engine/crates/';
const MACOS = new Set(['unix', 'target_family="unix"', 'target_os="macos"', 'target_arch="aarch64"', 'target_pointer_width="64"']);
const WINDOWS = new Set(['windows', 'target_family="windows"', 'target_os="windows"', 'target_arch="x86_64"', 'target_pointer_width="64"']);
function attributeFromCheckout(file, names, targetCfg = MACOS) {
  const source = join(rootOfCheckout, CRATES, file);
  const executable = '/fixture/target/anchor';
  const output = [
    JSON.stringify({ reason: 'compiler-artifact', profile: { test: true }, executable, target: { src_path: source } }),
    `     Running unittests anchor (${executable})`, `running ${names.length} tests`,
    ...names.map(name => `test anchor::${name} ... ok`),
    `test result: ok. ${names.length} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;`,
  ].join('\n');
  const result = collectRustEvidence({ root: rootOfCheckout, cwd: join(rootOfCheckout, 'packages/engine'), output, exitCode: 0,
    watched: new Set([CRATES + file]), readDependency: () => '', targetCfg });
  return result.files[CRATES + file];
}
const rootOfCheckout = resolve(import.meta.dirname, '../../../..');

test('every anchor file is attributed from the tests the standard lane really ran for it', () => {
  // Eight files carry a platform condition and lost their record when that was
  // read as a feature gate; four carry a single feature-gated test and had no
  // record at all before the gate rule. Both must come out as a pass.
  for (const [file, names] of GATE_ANCHORS) {
    const record = attributeFromCheckout(file, names, MACOS);
    assert.equal(record?.status, 'pass', `${file}: ${record ? record.status : 'not attributed'}`);
    assert.deepEqual(record.tests.map(({ name }) => name).sort(),
      names.map(name => `anchor::${name}`).sort(), `${file}: exactly the cases that ran are attributed`);
  }
});

/* The two real files the mixed-file regression was found on, read from this
 * checkout. Each mixes always-present cases with a `#[cfg(unix)]` case; the
 * transcript is the one a Windows host produces — the former ran, the latter was
 * never compiled. The names are read from the file, so a case added later is
 * covered without editing this test; the shape each file must keep is the
 * `#[cfg(unix)]` line directly above the test attribute of the case it gates. */
const MIXED_ANCHORS = ['engine-server/src/device_tools/local/resource_lifecycle.rs',
  'engine-server/src/redis_observation/connection/tests.rs'];
function unixGatedCases(lines) {
  const gated = [];
  for (let i = 0; i < lines.length; i++) {
    if (!/^\s*#\[cfg\(unix\)\]\s*$/.test(lines[i])) continue;
    // The item the gate applies to: its attributes, then the fn.
    let test = false, name;
    for (let k = i + 1; k < lines.length && !name; k++) {
      const line = lines[k].trim();
      if (/^#\[(?:tokio::)?test/.test(line)) test = true;
      else if (line.startsWith('#[') || !line || line.startsWith('//')) continue;
      else if (test) name = /^(?:pub\s+)?(?:async\s+)?fn\s+(\w+)/.exec(line)?.[1];
      else break;
    }
    if (name) gated.push(name);
  }
  return gated;
}
test('a real mixed file gets its record on a host that does not compile its #[cfg(unix)] case', () => {
  for (const file of MIXED_ANCHORS) {
    const text = readFileSync(join(rootOfCheckout, CRATES, file), 'utf8');
    const declared = [...text.matchAll(/#\[(?:tokio::)?test(?:\([^]*?\))?\]\s*(?:(?:#\[[^]*?\]|\/\/[^\r\n]*)\s*)*(?:pub\s+)?(?:async\s+)?fn\s+(\w+)/g)]
      .map(match => match[1]);
    const gated = unixGatedCases(text.split(/\r?\n/));
    assert.ok(gated.length > 0, `${file}: no #[cfg(unix)] case directly above a test attribute any more; re-point this anchor`);
    assert.ok(declared.some(name => !gated.includes(name)), `${file}: no always-present case left`);
    const windows = declared.filter(name => !gated.includes(name));
    const record = attributeFromCheckout(file, windows, WINDOWS);
    assert.equal(record?.status, 'pass', `${file}: ${record ? record.status : 'not attributed'}`);
    assert.deepEqual(record.tests.map(({ name }) => name).sort(), windows.map(name => `anchor::${name}`).sort(),
      `${file}: exactly the cases a Windows harness ran are attributed`);
    // An always-present case the harness did not report still withholds the file.
    assert.equal(attributeFromCheckout(file, windows.slice(1), WINDOWS), undefined, `${file}: a missing always-present case`);
    // Without the compiler's target facts the unix case is not known to be absent,
    // so it stays required and the same transcript withholds the file.
    assert.equal(attributeFromCheckout(file, windows, null), undefined, `${file}: no target facts, the unix case required`);
  }
});

test('a gate is still found across a long doc comment and a stack of attributes', () => {
  // A case carries its explanation between the gate and the `fn`. The scan
  // that ties a gate to its test must stop at the first line that is neither
  // an attribute nor a comment, not at a fixed count of lines: a six-line doc
  // comment used to hide the gate and leave the case required when absent.
  const doc = [
    '/// W9: each member leaves the queue with the shape of the physical',
    '/// batch it belongs to. The leader is the only executor; a peer carries',
    '/// the same batch identity and member count and no phase of its own.',
    '///',
    '/// A fourth line, and a fifth, and a sixth, so that the attribute sits',
    '/// further from the gate than any fixed window would have looked.',
  ].join('\n');
  const source = [
    '#[test] fn always_present() {}',
    '#[cfg(feature = "database-contract-tests")]',
    doc,
    '#[allow(clippy::too_many_lines)]',
    '#[tokio::test(flavor = "multi_thread")]',
    'async fn behind_the_feature() {}',
    '#[test] fn second_always_present() {}',
  ].join('\n');
  const collect = text => collectRustEvidence({ root: '/fixture', cwd: '/fixture/packages/engine',
    // The harness ran the two always-present cases and not the gated one.
    output: rustOutput('test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;')
      .replace(/test root_case \.\.\. ok\ntest support::module_case \.\.\. ok/, 'test always_present ... ok\ntest second_always_present ... ok'),
    exitCode: 0, watched: new Set(['packages/engine/crates/example/tests/contract.rs']),
    readDependency: () => 'crates/example/tests/contract.rs:\n', readSource: () => text });
  const file = 'packages/engine/crates/example/tests/contract.rs';
  assert.equal(collect(source).files[file]?.status, 'pass');
  // The stop is a real boundary: one line of code between the gate and the test
  // means the gate belongs to something else, so the case stays required.
  const separated = source.replace(doc, 'const BOUNDARY: u8 = 0;\n' + doc);
  assert.equal(collect(separated).files[file], undefined);
  // The same, downward from a gate that stands alone above a module.
  const module = [
    '#[cfg(feature = "database-contract-tests")]',
    '// Why this module is gated:',
    '// ' + doc.replace(/\n/g, '\n// '),
    'mod late_module {',
    '    #[test] fn inner() {}',
    '}',
    '#[test] fn always_present() {}',
    '',
    '#[test] fn second_always_present() {}',
  ].join('\n');
  assert.equal(collect(module).files[file]?.status, 'pass');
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

/* The adversarial corpus, one test per case, so a failure names the exact
 * shape that regressed instead of stopping at the first. */
// E16 and R1 are the two shapes the first audit left uncovered. N0 joins them from the second
// audit: excusing a bare number behind a bare colon (so `key: 3` and `token.rs:42:10` survive)
// also leaves a numeric password in that exact shape alone.
const DELIBERATELY_UNCOVERED = new Set(['E16 no-separator', 'R1 cargo registry token', 'N0 numeric credential behind a bare colon']);
const recordedFailure = (transcript) => collectRustEvidence({ root: '/fixture', cwd: '/fixture',
  output: transcript, exitCode: 1, watched: new Set(), readDependency: () => '', readSource: () => '' }).failure ?? '';

for (const [id, transcript, secrets, keep] of REDACTION_CASES) {
  if (DELIBERATELY_UNCOVERED.has(id)) continue;
  test(`recorded failure redacts: ${id}`, () => {
    const failure = recordedFailure(transcript);
    for (const secret of secrets) assert.equal(failure.includes(secret), false, `leaked ${JSON.stringify(secret)}: ${JSON.stringify(failure)}`);
    for (const text of [keep ?? []].flat()) assert.ok(failure.includes(text), `lost ${JSON.stringify(text)}: ${JSON.stringify(failure)}`);
    assert.doesNotMatch(failure, /\x1b/, 'no terminal escape survives');
  });
}

test('the uncovered shapes are left alone on purpose, because covering them damages real reasons', () => {
  // A key and a value separated only by whitespace look exactly like a sentence
  // that mentions a credential word. Covering `password hunter2x` would redact
  // the next word of `password authentication failed for user "cluster"`, which
  // is the reason a reader needs. A credential in the middle of a sentence with
  // no key beside it and no issuer prefix has no structure to recognise at all.
  // A number behind a bare colon is the shape of a compared value and of a `line:column`
  // position (`assertion failed: key: 3`, `src/auth/token.rs:42:10`); taking it would remove
  // the value that was compared and the line the failure is on. Behind `=`, in quotes, or
  // starting with a letter it is still taken (N8, N9).
  for (const id of DELIBERATELY_UNCOVERED) {
    const [, transcript, secrets] = REDACTION_CASES.find(([caseId]) => caseId === id);
    assert.ok(secrets.some(secret => recordedFailure(transcript).includes(secret)),
      `${id} is now covered: if that is by a new rule, prove it does not redact ordinary sentences, then move it out of this set`);
  }
  // The sentences that made the whitespace separator unusable stay intact.
  for (const sentence of [
    'FATAL: password authentication failed for user "cluster"',
    'mysql: [Warning] Using a password on the command line interface can be insecure.',
    'missing field `password` at line 3 column 5',
    'the token was rejected by the registry',
    'session established in 12ms',
    'key rotation completed',
  ]) {
    assert.equal(recordedFailure(sentence), sentence);
  }
});

test('the recorded failure carries no credential and no terminal control sequence', () => {
  // The result file is committed to the repository's evidence directory and
  // read back by people and tools, so a fixture that echoes its connection
  // string or a token on failure must not have that copied into the file.
  const secrets = ['Sup3rS3cret', 'hunter2', 'sk-live-abcdef0123456789', 'ZXCVBNMQWERTYUIOPASDF', 'eyJhbGciOi.payload.sig'];
  const output = [
    'postgres-init 启动失败 (SIGABRT)',
    `DATABASE_URL=postgres://cluster_ab12:${secrets[0]}@127.0.0.1:5432/postgres?sslmode=disable`,
    `mysql://root:${secrets[0]}@127.0.0.1:3306/mysql`,
    `error: failed to connect: PASSWORD=${secrets[1]} token=${secrets[2]}`,
    `api_key: ${secrets[3]}  Authorization: Bearer ${secrets[4]}`,
    'secret = "quoted-value-42"  api-key=\x27single-quoted-7\x27',
    'x-api_key=hunter2  client_secret: tucked-away-9',
    // Shapes an adversarial probe found open at first: a URL with an empty user
    // name, a token in a query string, and an environment-style key.
    'redis://:p%40ssw0rd%21x@127.0.0.1:6379/7',
    'https://h/x?access_token=QUERYSECRET&x=1',
    'export GITHUB_TOKEN=ghp_abcdefghijklmnop',
    // Not credentials: these must survive so the message stays readable.
    'error: could not open file "tokens/mod.rs"',
    'passwordless auth is not enabled for user "cluster_ab12"',
    'tokens issued: 42  password policy: minimum 12 characters',
    'private_key_path: /etc/tls/key.pem is readable',
    'postgres://app@127.0.0.1:5432/db (no password)',
    '\x1b[2K\x1b[?25lclearing line\x1b[0m and \x1b]0;window title\x07 title',
    '   {"reason":"compiler-message","level":"warning","message":{"rendered":"noise"}}',
    '\x1b[31merror\x1b[0m\x1b[1m: \x1b[0mlibpq: connection refused',
  ].join('\n');
  const result = collectRustEvidence({ root: '/fixture', cwd: '/fixture', output, exitCode: 1,
    watched: new Set(), readDependency: () => '', readSource: () => '' });
  assert.equal(typeof result.failure, 'string');
  const failure = result.failure;
  for (const secret of secrets) assert.equal(failure.includes(secret), false, `leaked ${secret}`);
  for (const quoted of ['quoted-value-42', 'single-quoted-7', 'tucked-away-9',
    'p%40ssw0rd%21x', 'QUERYSECRET', 'ghp_abcdefghijklmnop']) {
    assert.equal(failure.includes(quoted), false, `leaked ${quoted}`);
  }
  // The value goes; the key and the shape of the message stay, so the line is
  // still readable as "a password was rejected here".
  assert.match(failure, /PASSWORD=<redacted>/);
  assert.match(failure, /token=<redacted>/);
  // The whole user information of a URL goes, not only the password: a token
  // may be the user name (`https://ghp_…@github.com/…`). Host, port and path stay.
  assert.match(failure, /postgres:\/\/<redacted>@127\.0\.0\.1:5432\/postgres\?sslmode=disable/);
  assert.match(failure, /mysql:\/\/<redacted>@127\.0\.0\.1:3306\/mysql/);
  assert.match(failure, /Authorization: Bearer <redacted>/);
  assert.match(failure, /api_key: <redacted>/);
  assert.match(failure, /redis:\/\/<redacted>@127\.0\.0\.1:6379\/7/);
  assert.match(failure, /access_token=<redacted>&x=1/);
  assert.match(failure, /export GITHUB_TOKEN=<redacted>/);
  // Words that merely start like a credential key are not credentials.
  assert.match(failure, /could not open file "tokens\/mod\.rs"/);
  assert.match(failure, /passwordless auth is not enabled/);
  assert.match(failure, /^tokens issued: 42  password policy: minimum 12 characters$/m);
  // Accepted over-redaction, the price of the rule above: a key with a
  // credential word anywhere in its name is redacted even when it names a path
  // (`private_key_path`), and the user information of a URL goes even when it
  // holds no password (`postgres://app@host`), since a user name may be a token.
  assert.match(failure, /^private_key_path: <redacted> is readable$/m);
  assert.match(failure, /^postgres:\/\/<redacted>@127\.0\.0\.1:5432\/db \(no password\)$/m);
  // No escape sequence of any kind, no JSON compiler event, even when indented.
  assert.doesNotMatch(failure, /\x1b/);
  assert.doesNotMatch(failure, /^\s*\{/m);
  assert.match(failure, /^error: libpq: connection refused$/m);
  assert.match(failure, /clearing line and {2}title$/m);
  // The reason the lane failed is still the first thing a reader sees.
  assert.match(failure, /^postgres-init 启动失败 \(SIGABRT\)$/m);
});

test('a Rust scope that ran no harness records why it failed in its result file', t => {
  // A cluster lane whose fixture never starts (initdb aborted because its
  // dynamic libraries were gone) exits 1 before Cargo prints a single
  // "Running" line. The result file used to hold `harnesses: []` and nothing
  // else, so the failure could not be read back from the evidence at all.
  const project = fixture(t, { pass });
  const file = 'tests/contract.rs';
  const targetConfig = { ...project.config, results: '.harness/evidence',
    evidence: { global_impact: ['input.txt'], cluster_files: { postgres: [file] } } };
  writeFileSync(join(project.root, 'semantic/config.json'), JSON.stringify(targetConfig));
  const reason = 'postgres-init 启动失败 (SIGABRT)';
  const scoped = { ...project.config, results: '.harness/results-cluster-postgres.json' };
  const result = recordRustEvidence({ root: project.root, config: scoped, targetConfig, scope: 'cluster-postgres',
    expectedFiles: [file],
    cargo: process.execPath,
    cargoArgs: ['-e', `console.error(${JSON.stringify(reason)}); process.exit(1)`],
    spawnOptions: { cwd: project.root } });
  assert.equal(result.exitCode, 1);
  const evidence = JSON.parse(readFileSync(join(project.root, scoped.results), 'utf8'));
  assert.equal(evidence.scope_outcome, 'fail');
  assert.equal(evidence.exit_code, 1);
  assert.deepEqual(evidence.harnesses, []);
  assert.equal(typeof evidence.failure, 'string', 'the result file names the failure');
  assert.match(evidence.failure, /SIGABRT/, 'the reason from the transcript is kept');
  assert.doesNotMatch(evidence.failure, /\x1b\[/, 'terminal colour codes are stripped');
  // A passing scope has no failure to record.
  const passing = fixture(t, { pass });
  const target = { ...passing.config, results: '.harness/evidence',
    evidence: { global_impact: ['input.txt'], cluster_files: { postgres: [file] } } };
  writeFileSync(join(passing.root, 'semantic/config.json'), JSON.stringify(target));
  writeFileSync(join(passing.root, file), '#[test] fn root_case() {}\n');
  const executable = join(passing.root, 'target', 'contract');
  const output = [
    JSON.stringify({ reason: 'compiler-artifact', profile: { test: true }, executable, target: { src_path: join(passing.root, file) } }),
    `Running tests/contract.rs (${executable})`, 'test root_case ... ok',
    'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;',
  ].join('\n');
  const ok = recordRustEvidence({ root: passing.root, config: { ...passing.config, results: scoped.results },
    targetConfig: target, scope: 'cluster-postgres', expectedFiles: [file],
    cargo: process.execPath, cargoArgs: ['-e', `console.log(${JSON.stringify(output)})`], spawnOptions: { cwd: passing.root } });
  assert.equal(ok.exitCode, 0);
  assert.equal(Object.hasOwn(ok.evidence, 'failure'), false);
});

/* A configuration shaped like the repository's: cluster files per database, the
 * command that produces each database's evidence, and the Windows-native files. */
const gapConfig = {
  evidence: {
    cluster_files: {
      postgres: ['store/src/providers/postgres/run.rs', 'store/src/providers/postgres/other.rs'],
      mysql: ['store/src/providers/mysql/run.rs'],
      shared: ['server/tests/cluster_process.rs'],
    },
    cluster_commands: { postgres: 'npm test -- --with-cluster=pg', mysql: 'npm test -- --with-cluster=mysql' },
  },
  windows_native_evidence: {
    scenarios: ['windows-only', 'windows-plus-regular', 'windows-plus-regular-gap'],
    tests: ['device/tests/windows_http_run.rs', 'device-job/src/sandbox_token.rs'],
  },
};
const passAll = files => Object.fromEntries(files.map(file => [`test:${file}`, 'pass']));

test('a scenario is a gap only when a bound file has no passing record, and the gap names its lane', () => {
  const regular = 'engine/tests/run.rs';
  const unrun = 'engine/tests/never_ran.rs';
  const held = new Map([
    ['settled', [regular, 'store/src/providers/postgres/run.rs']],
    ['standard-gap', [regular, unrun]],
    ['pg-gap', ['store/src/providers/postgres/other.rs']],
    ['mysql-gap', ['store/src/providers/mysql/run.rs', regular]],
    ['shared-gap', ['server/tests/cluster_process.rs']],
    ['two-lanes', ['store/src/providers/mysql/run.rs', 'server/tests/cluster_process.rs']],
  ]);
  const results = {
    ...passAll([regular, 'store/src/providers/postgres/run.rs']),
    'test:store/src/providers/mysql/run.rs': 'fail',
  };
  const { gaps, undeclared } = scenarioEvidenceGaps({ held, results, config: gapConfig, platform: 'darwin' });
  // This fixture binds no declared Windows scenario, so both declared Windows
  // files are dead entries here: the gap kinds above are unaffected by them,
  // and the dead entries are reported separately (covered by the next tests).
  assert.deepEqual(undeclared, ['device/tests/windows_http_run.rs', 'device-job/src/sandbox_token.rs']);
  assert.deepEqual(gaps.map(({ scenario, kind, lanes }) => ({ scenario, kind, lanes })), [
    // `settled` is absent: every bound file passed.
    { scenario: 'standard-gap', kind: 'lane', lanes: ['npm test'] },
    { scenario: 'pg-gap', kind: 'lane', lanes: ['npm test -- --with-cluster=pg'] },
    // The regular file passed, so only the failed MySQL file is in the gap.
    { scenario: 'mysql-gap', kind: 'lane', lanes: ['npm test -- --with-cluster=mysql'] },
    { scenario: 'shared-gap', kind: 'lane', lanes: ['npm test -- --with-cluster'] },
    // Neither file passed, so both of their lanes are named, sorted, once each.
    { scenario: 'two-lanes', kind: 'lane', lanes: ['npm test -- --with-cluster', 'npm test -- --with-cluster=mysql'] },
  ]);
  // Only the files that did not pass are listed, so the message says what to run.
  assert.deepEqual(gaps.find(({ scenario }) => scenario === 'mysql-gap').files, ['store/src/providers/mysql/run.rs']);
  // The files whose record failed are told apart from the ones with no record,
  // with the lanes that produced them, so a deferral can be refused for them.
  const mysqlGap = gaps.find(({ scenario }) => scenario === 'mysql-gap');
  assert.deepEqual([mysqlGap.failed, mysqlGap.failedLanes], [['store/src/providers/mysql/run.rs'], ['npm test -- --with-cluster=mysql']]);
  // Only the failed file's lane is named for it: the regular file of the
  // two-lane gap has no record, which is not a failure.
  const twoLanes = gaps.find(({ scenario }) => scenario === 'two-lanes');
  assert.deepEqual([twoLanes.failed, twoLanes.failedLanes, twoLanes.lanes], [
    ['store/src/providers/mysql/run.rs'], ['npm test -- --with-cluster=mysql'],
    ['npm test -- --with-cluster', 'npm test -- --with-cluster=mysql'],
  ]);
  // A gap with no failed record says so with an empty list, rather than leaving the field out.
  assert.deepEqual(gaps.find(({ scenario }) => scenario === 'standard-gap').failed, []);
  // A failed record is a gap like a missing one; it is never read as a pass.
  assert.equal(gaps.some(({ scenario }) => scenario === 'settled'), false);
  // Nothing bound is nothing to prove.
  assert.deepEqual(scenarioEvidenceGaps({ held: new Map([['empty', []]]), results, config: gapConfig }).gaps, []);
});

test('a scenario whose whole gap is declared Windows-native blocks off Windows unless their evidence is deferred', () => {
  // Its regular file passes here; only the Windows-native files are missing.
  const held = new Map([
    ['windows-only', ['device/tests/windows_http_run.rs', 'device-job/src/sandbox_token.rs']],
    ['windows-plus-regular', ['engine/src/policy.rs', 'device-job/src/sandbox_token.rs']],
    // A regular file is missing too, so the Windows declaration covers only part.
    ['windows-plus-regular-gap', ['engine/src/missing.rs', 'device-job/src/sandbox_token.rs']],
  ]);
  const results = { 'test:engine/src/policy.rs': 'pass' };
  // Off Windows and without --defer-windows these are gaps like any other: the
  // declarations say where the evidence comes from, not that it may be absent.
  const { gaps: off } = scenarioEvidenceGaps({ held, results, config: gapConfig, platform: 'darwin' });
  assert.deepEqual(off.map(({ scenario, kind, deferred }) => ({ scenario, kind, deferred })), [
    { scenario: 'windows-only', kind: 'windows', deferred: false },
    { scenario: 'windows-plus-regular', kind: 'windows', deferred: false },
    { scenario: 'windows-plus-regular-gap', kind: 'lane', deferred: false },
  ]);
  // With the deferral chosen, only the whole-Windows gaps are put off; a gap
  // that also has an ordinary file is not covered by the Windows declaration.
  const { gaps: putOff } = scenarioEvidenceGaps({ held, results, config: gapConfig, platform: 'darwin', deferWindows: true });
  assert.deepEqual(putOff.map(({ scenario, kind, deferred, lanes }) => ({ scenario, kind, deferred, lanes })), [
    { scenario: 'windows-only', kind: 'windows', deferred: true, lanes: ['npm test'] },
    { scenario: 'windows-plus-regular', kind: 'windows', deferred: true, lanes: ['npm test'] },
    { scenario: 'windows-plus-regular-gap', kind: 'lane', deferred: false, lanes: ['npm test'] },
  ]);
  // The same records on a Windows host: the declared evidence must exist there.
  const { gaps: on } = scenarioEvidenceGaps({ held, results, config: gapConfig, platform: 'win32', deferWindows: true });
  assert.deepEqual(on.map(({ scenario, deferred }) => ({ scenario, deferred })), [
    { scenario: 'windows-only', deferred: false },
    { scenario: 'windows-plus-regular', deferred: false },
    { scenario: 'windows-plus-regular-gap', deferred: false },
  ]);
});

test('a scenario whose whole gap is declared POSIX-native blocks on Windows unless their evidence is deferred', () => {
  // The mirror of the Windows declaration: bash, sandbox-exec and macOS tests, plus a file of the
  // complete cluster lane, which only a macOS host runs.
  const posixConfig = {
    ...gapConfig,
    posix_native_evidence: {
      scenarios: ['posix-only', 'posix-plus-regular', 'posix-plus-regular-gap'],
      tests: ['engine/tests/bash_device_process.rs', 'server/tests/cluster_process.rs'],
    },
  };
  const held = new Map([
    ['posix-only', ['engine/tests/bash_device_process.rs', 'server/tests/cluster_process.rs']],
    ['posix-plus-regular', ['engine/src/policy.rs', 'engine/tests/bash_device_process.rs']],
    // A regular file is missing too, so the POSIX declaration covers only part.
    ['posix-plus-regular-gap', ['engine/src/missing.rs', 'engine/tests/bash_device_process.rs']],
  ]);
  const results = { 'test:engine/src/policy.rs': 'pass' };
  // On Windows and without --defer-posix these are gaps like any other: the
  // declarations say where the evidence comes from, not that it may be absent.
  const { gaps: on, undeclaredPosix } = scenarioEvidenceGaps({ held, results, config: posixConfig, platform: 'win32' });
  assert.deepEqual(undeclaredPosix, []);
  assert.deepEqual(on.map(({ scenario, kind, deferred }) => ({ scenario, kind, deferred })), [
    { scenario: 'posix-only', kind: 'posix', deferred: false },
    { scenario: 'posix-plus-regular', kind: 'posix', deferred: false },
    { scenario: 'posix-plus-regular-gap', kind: 'lane', deferred: false },
  ]);
  // With the deferral chosen, only the whole-POSIX gaps are put off, and each
  // names the lanes its files run in, the complete cluster lane among them.
  const { gaps: putOff } = scenarioEvidenceGaps({ held, results, config: posixConfig, platform: 'win32', deferPosix: true });
  assert.deepEqual(putOff.map(({ scenario, kind, deferred, lanes }) => ({ scenario, kind, deferred, lanes })), [
    { scenario: 'posix-only', kind: 'posix', deferred: true, lanes: ['npm test', 'npm test -- --with-cluster'] },
    { scenario: 'posix-plus-regular', kind: 'posix', deferred: true, lanes: ['npm test'] },
    { scenario: 'posix-plus-regular-gap', kind: 'lane', deferred: false, lanes: ['npm test'] },
  ]);
  // The same records off Windows: the declared evidence must exist there, so
  // --defer-posix defers nothing, asked or not.
  const { gaps: off } = scenarioEvidenceGaps({ held, results, config: posixConfig, platform: 'darwin', deferPosix: true });
  assert.deepEqual(off.map(({ scenario, kind, deferred }) => ({ scenario, kind, deferred })), [
    { scenario: 'posix-only', kind: 'posix', deferred: false },
    { scenario: 'posix-plus-regular', kind: 'posix', deferred: false },
    { scenario: 'posix-plus-regular-gap', kind: 'lane', deferred: false },
  ]);
  // A gap that is whole-Windows stays Windows to the gaps even if a Windows
  // declaration and a POSIX one both name its file; the check refuses that
  // declaration, and nothing here reads it as deferrable on Windows.
  const both = {
    ...posixConfig,
    windows_native_evidence: { scenarios: ['posix-only'], tests: ['engine/tests/bash_device_process.rs', 'server/tests/cluster_process.rs'] },
  };
  const { gaps: mixed } = scenarioEvidenceGaps({ held, results, config: both, platform: 'win32', deferPosix: true });
  assert.deepEqual(mixed.map(({ scenario, kind, deferred }) => ({ scenario, kind, deferred })), [
    { scenario: 'posix-only', kind: 'windows', deferred: false },
    // The bash file is declared both ways, so the gap it leaves whole is Windows's, not deferrable here.
    { scenario: 'posix-plus-regular', kind: 'windows', deferred: false },
    { scenario: 'posix-plus-regular-gap', kind: 'lane', deferred: false },
  ]);
  // A declared POSIX-native file that no declared POSIX scenario binds exempts
  // nothing and is reported on its own, the way a dead Windows entry is.
  const dead = { ...posixConfig, posix_native_evidence: { scenarios: ['posix-plus-regular'], tests: ['engine/tests/bash_device_process.rs', 'engine/tests/nowhere_bound.rs'] } };
  assert.deepEqual(scenarioEvidenceGaps({ held, results: {}, config: dead, platform: 'win32', deferPosix: true }).undeclaredPosix,
    ['engine/tests/nowhere_bound.rs']);
  // And the POSIX-only scenario is then a lane gap again: its cluster file is no longer declared.
  const { gaps: narrowed } = scenarioEvidenceGaps({ held, results, config: dead, platform: 'win32', deferPosix: true });
  assert.deepEqual(narrowed.map(({ scenario, kind, deferred }) => ({ scenario, kind, deferred })), [
    { scenario: 'posix-only', kind: 'lane', deferred: false },
    { scenario: 'posix-plus-regular', kind: 'posix', deferred: true },
    { scenario: 'posix-plus-regular-gap', kind: 'lane', deferred: false },
  ]);
  // A declared POSIX scenario that does not exist as a bound scenario exempts nothing.
  const ghost = { ...posixConfig, posix_native_evidence: { scenarios: ['no-such-scenario'], tests: ['engine/tests/bash_device_process.rs'] } };
  assert.deepEqual(scenarioEvidenceGaps({ held, results: {}, config: ghost, platform: 'win32' }).undeclaredPosix, ['engine/tests/bash_device_process.rs']);
});

test('a declared-native file whose record failed is never deferred, whichever host runs and whichever deferral was chosen', () => {
  // A deferral is for a record this host cannot write. A `fail` record is one it
  // did write: the test ran here and failed. The declaration says nothing about
  // that, so --defer-windows and --defer-posix must not hide it.
  const shape = ({ scenario, kind, files, failed, failedLanes, deferred, lanes }) => ({ scenario, kind, files, failed, failedLanes, deferred, lanes });
  // The Windows kind, off Windows with --defer-windows chosen: one declared file
  // failed, the other has no record; the regular file passed.
  const windowsHeld = new Map([
    ['windows-only', ['device/tests/windows_http_run.rs', 'device-job/src/sandbox_token.rs']],
    ['windows-regular', ['engine/src/policy.rs', 'device/tests/windows_http_run.rs']],
  ]);
  const windowsFailed = scenarioEvidenceGaps({ held: windowsHeld, results: {
    'test:engine/src/policy.rs': 'pass', 'test:device/tests/windows_http_run.rs': 'fail',
  }, config: gapConfig, platform: 'darwin', deferWindows: true });
  assert.deepEqual(windowsFailed.gaps.map(shape), [
    // The kind stays, to say where the declaration expected the record; the
    // deferral does not. Only the failed file's lane is named for it.
    { scenario: 'windows-only', kind: 'windows', files: ['device/tests/windows_http_run.rs', 'device-job/src/sandbox_token.rs'],
      failed: ['device/tests/windows_http_run.rs'], failedLanes: ['npm test'], deferred: false, lanes: ['npm test'] },
    { scenario: 'windows-regular', kind: 'windows', files: ['device/tests/windows_http_run.rs'],
      failed: ['device/tests/windows_http_run.rs'], failedLanes: ['npm test'], deferred: false, lanes: ['npm test'] },
  ]);
  // The control: with the same record merely missing, these gaps are the ones the deferral covers.
  const windowsMissing = scenarioEvidenceGaps({ held: windowsHeld, results: { 'test:engine/src/policy.rs': 'pass' },
    config: gapConfig, platform: 'darwin', deferWindows: true });
  assert.deepEqual(windowsMissing.gaps.map(({ scenario, failed, failedLanes, deferred }) => ({ scenario, failed, failedLanes, deferred })), [
    { scenario: 'windows-only', failed: [], failedLanes: [], deferred: true },
    { scenario: 'windows-regular', failed: [], failedLanes: [], deferred: true },
  ]);
  // The POSIX kind, on Windows with --defer-posix chosen: the cluster file of a
  // two-lane gap failed, the bash file has no record.
  const posixConfig = { ...gapConfig, posix_native_evidence: {
    scenarios: ['posix-only', 'posix-regular'], tests: ['engine/tests/bash_device_process.rs', 'server/tests/cluster_process.rs'],
  } };
  const posixHeld = new Map([
    ['posix-only', ['engine/tests/bash_device_process.rs', 'server/tests/cluster_process.rs']],
    ['posix-regular', ['engine/src/policy.rs', 'engine/tests/bash_device_process.rs']],
  ]);
  const posixFailed = scenarioEvidenceGaps({ held: posixHeld, results: {
    'test:engine/src/policy.rs': 'pass', 'test:server/tests/cluster_process.rs': 'fail',
  }, config: posixConfig, platform: 'win32', deferPosix: true });
  assert.deepEqual(posixFailed.gaps.map(shape), [
    { scenario: 'posix-only', kind: 'posix', files: ['engine/tests/bash_device_process.rs', 'server/tests/cluster_process.rs'],
      failed: ['server/tests/cluster_process.rs'], failedLanes: ['npm test -- --with-cluster'], deferred: false,
      lanes: ['npm test', 'npm test -- --with-cluster'] },
    // The same deferral still covers the gap that has no failed record.
    { scenario: 'posix-regular', kind: 'posix', files: ['engine/tests/bash_device_process.rs'],
      failed: [], failedLanes: [], deferred: true, lanes: ['npm test'] },
  ]);
  // On the host native to the declaration nothing is deferred anyway, failed or not.
  const onNative = scenarioEvidenceGaps({ held: windowsHeld, results: { 'test:device/tests/windows_http_run.rs': 'fail' },
    config: gapConfig, platform: 'win32', deferWindows: true });
  assert.deepEqual(onNative.gaps.map(({ scenario, failed, deferred }) => ({ scenario, failed, deferred })), [
    { scenario: 'windows-only', failed: ['device/tests/windows_http_run.rs'], deferred: false },
    { scenario: 'windows-regular', failed: ['device/tests/windows_http_run.rs'], deferred: false },
  ]);
});

test('a declared Windows-native file must be bound by a declared Windows scenario', () => {
  // The exemption is read from `windows_native_evidence.tests`, which is a list
  // of paths anyone can extend. A file in that list that no declared Windows
  // scenario binds exempts nothing and only widens the escape hatch, so it is
  // reported on its own and the check blocks on it.
  const held = new Map([
    ['windows-only', ['device/tests/windows_http_run.rs']],
    ['ordinary', ['engine/src/run.rs']],
  ]);
  const config = {
    ...gapConfig,
    windows_native_evidence: {
      scenarios: ['windows-only'],
      tests: ['device/tests/windows_http_run.rs', 'device-job/src/sandbox_token.rs', 'device/tests/nowhere_bound.rs'],
    },
  };
  const { gaps, undeclared } = scenarioEvidenceGaps({ held, results: {}, config, platform: 'darwin', deferWindows: true });
  // sandbox_token is bound by a scenario here, but not by a *declared* one.
  assert.deepEqual(undeclared, ['device-job/src/sandbox_token.rs', 'device/tests/nowhere_bound.rs']);
  // The gaps themselves are unaffected by the dead declarations.
  assert.deepEqual(gaps.map(({ scenario, kind }) => ({ scenario, kind })), [
    { scenario: 'windows-only', kind: 'windows' },
    { scenario: 'ordinary', kind: 'lane' },
  ]);
  // Remove the dead entries and the violation disappears.
  const clean = { ...config, windows_native_evidence: { scenarios: ['windows-only'], tests: ['device/tests/windows_http_run.rs'] } };
  assert.deepEqual(scenarioEvidenceGaps({ held, results: {}, config: clean, platform: 'darwin', deferWindows: true }).undeclared, []);
  // A declared Windows scenario that does not exist as a bound scenario exempts
  // nothing: its id is simply not in `held`, so its files stay undeclared.
  const ghost = { ...config, windows_native_evidence: { scenarios: ['no-such-scenario'], tests: ['device/tests/windows_http_run.rs'] } };
  assert.deepEqual(scenarioEvidenceGaps({ held, results: {}, config: ghost, platform: 'darwin' }).undeclared, ['device/tests/windows_http_run.rs']);
  // A broken cluster command is an error, never a silent fall back to `npm test`.
  const pgGap = { held: new Map([['pg', ['store/src/providers/postgres/run.rs']]]), results: {} };
  const withCommands = cluster_commands => ({ ...gapConfig, evidence: { ...gapConfig.evidence, cluster_commands } });
  assert.throws(() => scenarioEvidenceGaps({ ...pgGap, config: withCommands({ postgres: null }) }), /cluster_commands\.postgres/);
  assert.throws(() => scenarioEvidenceGaps({ ...pgGap, config: withCommands({ postgres: '' }) }), /cluster_commands\.postgres/);
  assert.throws(() => scenarioEvidenceGaps({ ...pgGap, config: withCommands({ postgres: '   ' }) }), /cluster_commands\.postgres/);
  assert.throws(() => scenarioEvidenceGaps({ ...pgGap, config: withCommands({ postgres: 42 }) }), /cluster_commands\.postgres/);
  // The whole table may be mis-declared too: a string or an array is not a
  // table of commands, and reading a property of it must not look like a lookup.
  for (const broken of ['npm test', ['npm test'], 7, true]) {
    assert.throws(() => scenarioEvidenceGaps({ ...pgGap, config: withCommands(broken) }), /cluster_commands must be an object/);
  }
  // An absent table is a project with no cluster lanes; that is not an error.
  assert.deepEqual(scenarioEvidenceGaps({ ...pgGap, config: withCommands(undefined) }).gaps.map(({ lanes }) => lanes),
    [['npm test -- --with-cluster=pg']]);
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

test('a real Cargo run attributes a mixed Unix and non-Unix file to the cases it compiled', async t => {
  const project = cargoFixture(t);
  project.put('alpha/tests/overlap_a.rs', project.rustMark + `
    #[test] fn shared() {}
    #[cfg(unix)]
    #[test] fn unix_case() {}
    #[cfg(not(unix))]
    #[test] fn other_case() {}
  `);
  project.cargoArgs = ['test', '--locked', '--offline', '--message-format=json-render-diagnostics', '-p', 'alpha', '--test', 'overlap_a'];
  const { evidence, exitCode } = await runCargoSuite(project, 1);
  assert.equal(exitCode, 0);
  const record = evidence.stages[0].files['alpha/tests/overlap_a.rs'];
  assert.equal(record?.status, 'pass');
  assert.deepEqual(record.tests.map(t => t.name).sort(), ['shared', process.platform === 'win32' ? 'other_case' : 'unix_case'].sort());
  assert.equal(evidence.results[scenario], 'pass');
});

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

/* Every file pattern a Node stage of the real driver selects, plus the three
 * diagnostic modules the instrumented bin filters to. A pattern that matches
 * nothing here makes the driver refuse its stage ("No files match"), so both
 * driver tests seed each of them; a test that needs a particular body for one
 * of them writes that body on top. The cluster tier runs the same Node stages
 * in its Rust window, before any cluster lane, so it needs them too. */
const stageInputFiles = [
  // The SDK-build test writes these three with particular bodies; they are in
  // the list so the cluster test, which runs the same stages first, has a
  // file for each of their patterns.
  'scripts/rust-test-scheduling.test.mjs',
  'packages/engine-sdk/tests/reverse-device-rust.test.mjs', 'packages/engine-sdk/tests/reverse-device-sdk.test.mjs',
  'packages/engine/crates/engine-server/src/product_device/ws_smoke.mjs',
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
      'packages/mock-model/tests/mock.test.mjs',
      'packages/engine/tests/resolve.test.mjs',
      // The diagnostics stage requires a complete receipt from each of these modules.
      ...['bench_trace/tests.rs', 'maintenance/delivery/tests.rs', 'scheduler.rs'].map(
        module => `packages/engine/crates/engine-server/src/${module}`),
      'scripts/stage-native-artifacts.test.mjs', 'scripts/build-native.test.mjs', 'scripts/pack-device-platform.test.mjs', 'scripts/pack-engine-platform.test.mjs', 'scripts/benchmark-engine.test.mjs',
      'scripts/with-cargo.test.mjs', 'scripts/rust-target-cache.test.mjs',
      'scripts/test-engine-env.test.mjs',
      'scripts/benchmark.test.mjs', 'scripts/cluster-selection.test.mjs', 'scripts/test-engine-select.test.mjs',
      'scripts/worktree.test.mjs',
      // Every pattern a stage of the real driver selects must match a file here, or the driver
      // refuses the stage with `No files match`. The conversation lane and the publish script
      // test were added to the driver without being added to this list.
      'packages/conversation-data/tests/observation.test.mjs', 'packages/conversation-skeleton/tests/classic.test.mjs',
      'scripts/publish-packages.test.mjs', 'scripts/release-bundle.test.mjs', 'scripts/publish-registry.test.mjs',
      // The library pack script and the lockfile audit ride in the same stage.
      'scripts/pack-library-packages.test.mjs', 'scripts/lockfile-platforms.test.mjs',
      // The standalone Device package's tests join the product-Device stage.
      'packages/device/tests/device.test.mjs',
      // The harness's own tests and the extension checks' tests ride in this lane too.
      '.agents/skills/develop-harness/tests/fixture.test.mjs', 'semantic/checks/fixture.test.mjs',
      // The Engine image build script test and the bilingual documentation pairing gate
      // (`npm run test:i18n`) ride in the same lane.
      'scripts/build-engine-image.test.mjs', '.agents/skills/bilingual-docs/tests/fixture.test.mjs',
      // The cluster tier selects the cross-platform install case from this one file by name.
      '.agents/skills/develop-harness/tests/workspace-platforms.test.mjs',
];
const passingNodeTest = 'import { test } from "node:test";\ntest("executed", () => {});';
function seedStageInputs(put) {
  for (const testPath of stageInputFiles) put(testPath, testPath.endsWith('.rs') ? '#[test] fn diagnostic_case() {}\n' : passingNodeTest);
}

/* Every Node stage the real driver selects must be covered by `stageInputFiles`.
 * The list is hand-written and has now been left behind twice (the conversation
 * lane and the publish script test; then the Engine image test and the bilingual
 * pairing gate), and each time the whole `npm test` went red on "No files match"
 * in some unrelated fixture-driven test. So the list is checked against the
 * driver itself, the way `runNodeTests` selects: each pattern expanded on its
 * own against the stage's directory, refusing any that matches nothing. */
function driverNodeStages(source) {
  // `tests("name", "directory", ...patterns)` and `cases(tests(...), option, pattern)`
  // both; arguments are string literals, possibly across lines. Line comments go
  // first: an apostrophe in one ("the harness's own tests") would otherwise be read
  // as the opening quote of a pattern.
  const uncommented = source.replace(/^\s*\/\/.*$/gm, '');
  const stages = [];
  const call = /\btests\(\s*(["'])(.*?)\1\s*,\s*(["'])(.*?)\3\s*,([\s\S]*?)\)\s*[;,)]/g;
  for (const match of uncommented.matchAll(call)) {
    const literals = [...match[5].matchAll(/(["'])(.*?)\1/g)].map(([, , text]) => text);
    stages.push({ name: match[2], directory: match[4], patterns: literals });
  }
  return stages;
}

/* The driver stage patterns that no file of `seeded` satisfies. `seeded` lists
 * repository-relative files the fixture writes; a stage runs with its directory
 * as `cwd`, so a pattern is satisfied when it matches some seeded file taken as a
 * path from that directory. This is a pure string match, deliberately: the seeded
 * files exist only in the fixture's temporary root, so the real tree must not be
 * consulted (a name that exists in the fixture and not in the repository is the
 * normal case here). */
function unseededDriverPatterns(stages, seeded) {
  const missing = [];
  for (const { name, directory, patterns } of stages) {
    for (const pattern of patterns) {
      const matcher = globToRegex(pattern);
      const satisfied = seeded.some((file) => matcher.test(relative(directory, file)));
      if (!satisfied) missing.push(`${name}: ${pattern}`);
    }
  }
  return missing;
}

test('every Node stage pattern the real driver selects is seeded by stageInputFiles', t => {
  const repo = resolve(import.meta.dirname, '../../../..');
  const source = readFileSync(join(repo, 'scripts/test-engine.mjs'), 'utf8');
  const stages = driverNodeStages(source);
  // The parser found the stages, not nothing: a silent zero would pass vacuously.
  // The pattern total is pinned too, not only the stage count: a stage whose
  // patterns arrive through a variable, a template string, a spread or a
  // concatenation yields no literals, so it would drop out of the total while
  // the stage count still cleared its bound. Both numbers are what the driver
  // selects today; when a change to the driver moves them, move them here.
  assert.ok(stages.length >= 4, `found ${stages.length} tests() calls in the driver`);
  const patternCount = stages.reduce((sum, stage) => sum + stage.patterns.length, 0);
  assert.ok(patternCount >= 35, `parsed ${patternCount} stage patterns in the driver`);
  for (const stage of stages) {
    assert.ok(stage.patterns.length > 0, `${stage.name}: no patterns parsed`);
    // A real pattern never carries whitespace; a fragment scraped out of prose
    // would. Patterns are repository paths or relative to the stage's directory.
    for (const pattern of stage.patterns) {
      assert.doesNotMatch(pattern, /\s/,
        `${stage.name}: "${pattern}" is not a file pattern; the parser mis-split a literal`);
    }
  }
  const missing = unseededDriverPatterns(stages, stageInputFiles);
  assert.deepEqual(missing, [], `stageInputFiles does not seed a file for these driver patterns:\n${missing.join('\n')}`);
});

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
    copyDriver(root, ['scripts/rust-test-scheduling.test.mjs']);
    const productDeviceFile = 'packages/engine/crates/engine-server/src/product_device/ws_smoke.mjs';
    const nativeProduct = ['darwin', 'linux', 'win32'].includes(process.platform);
    put('semantic/config.json', JSON.stringify({ ...config, tests: ['packages/*/tests/**', dirname(productDeviceFile), 'scripts/rust-test-scheduling.test.mjs'] }));
    mkdirSync(join(root, 'packages/engine'), { recursive: true });
    if (stale) {
      put('packages/engine-sdk/dist/index.js', 'export const sdk = "stale";');
      put('packages/engine-sdk/dist/obsolete.js', 'throw new Error("obsolete SDK")');
    }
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
    seedStageInputs(put);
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
      import { appendFileSync, mkdirSync, readFileSync, rmSync, writeFileSync, writeSync } from 'node:fs';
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
          const separator = args.indexOf('--');
          if (args.includes('--bin') && separator >= 0 && args.slice(separator + 1).some(arg => arg.endsWith('::tests::'))) {
            // The diagnostics stage: one libtest harness per diagnostic module, each reporting the
            // cases that module's source declares.
            const modules = ['bench_trace/tests.rs', 'maintenance/delivery/tests.rs', 'scheduler.rs'];
            const lines = modules.flatMap(module => {
              const source = resolve('packages/engine/crates/engine-server/src', module);
              const names = [...readFileSync(source, 'utf8').matchAll(/#\\[(?:tokio::)?test\\]\\s*(?:async\\s+)?fn\\s+(\\w+)/g)].map(match => match[1]);
              // Cargo links one executable per test target, and the collector attributes a harness by
              // its executable, so each module reports its own.
              const moduleExecutable = resolve('target', 'diagnostic-' + module.replaceAll('/', '-'));
              return [JSON.stringify({ reason: 'compiler-artifact', profile: { test: true }, executable: moduleExecutable, target: { src_path: source } }),
                'Running tests/' + module + ' (' + moduleExecutable + ')', 'running ' + names.length + ' tests',
                ...names.map(name => 'test ' + name + ' ... ok'),
                'test result: ok. ' + names.length + ' passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;', ''];
            });
            writeSync(options.stdio[1], lines.join('\\n'));
            return { status: 0 };
          }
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
      '@anywhere-x/conversation-data build', '@anywhere-x/conversation-skeleton build',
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
  copyDriver(root);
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
    // The driver reports a reclaim on stderr: it is a diagnostic about the shared cache, not a
    // test result, so it must not pollute the Rust harness transcript on stdout.
    assert.match(result.stderr, /Reclaimed /);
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
  copyDriver(root);
  writeFileSync(join(root, sqliteFile), '#[test] fn sqlite_case() {}\n');
  writeFileSync(join(root, 'fake-cargo.mjs'), `
    import assert from 'node:assert/strict';
    import childProcess from 'node:child_process';
    import { mkdirSync, writeFileSync, writeSync } from 'node:fs';
    import { syncBuiltinESMExports } from 'node:module';
    import { basename, dirname, resolve } from 'node:path';
    const original = childProcess.spawnSync;
    childProcess.spawnSync = (command, args, options) => {
      if (command === process.execPath && args[0]?.endsWith('rust-target-cache.mjs')) {
        [command, ...args] = args.slice(4);
      }
      if (basename(command) === 'cluster-cargo-proxy.mjs') return { status: 7 };
      if (!/^cargo(?:[.]exe)?$/i.test(basename(command))) return original(command, args, options);
      if (args[0] === '--version') return { status: 0 };
      if (args[0] === 'build') {
        // A default build: report a stand-in executable. The cluster layout now
        // builds before any cluster lane runs, so this is reached.
        const name = args[args.indexOf('--bin') + 1];
        const executable = resolve(options.env.CARGO_TARGET_DIR, name + '${exeSuffix}');
        // The driver freezes each default build into a private copy, so the
        // file has to exist.
        mkdirSync(dirname(executable), { recursive: true });
        writeFileSync(executable, name, { mode: 0o755 });
        return { status: 0, stdout: JSON.stringify({ reason: 'compiler-artifact', target: { name, kind: ['bin'] }, executable }) };
      }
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
    // The cluster tier runs the standard Node stages in its Rust window, before
    // any cluster lane; each needs a file to run, or its stage is refused.
    const put = (file, body) => {
      const path = join(root, file);
      mkdirSync(dirname(path), { recursive: true });
      writeFileSync(path, body);
    };
    seedStageInputs(put);
    writeFileSync(join(root, 'fake-npm.mjs'), `
      import { writeFileSync } from 'node:fs';
      // A build is a no-op here: this test is about the order of the recorded
      // stages around a failed cluster lane, not about build products.
      if (process.argv[2] === 'run' && process.argv[3] === 'build') process.exit(0);
      writeFileSync('unexpected-npm-call.log', process.argv.join(' ') + '\\n', { flag: 'a' });
      process.exit(1);
    `);
  const run = spawnSync(process.execPath, ['--import', './fake-cargo.mjs', driver, 'suite', '--with-cluster'], {
    cwd: root, encoding: 'utf8', timeout: 15000,
    env: { ...process.env, NODE_OPTIONS: '', NODE_TEST_CONTEXT: '', ENGINE_TEST_REDIS_SERVER: process.execPath, ANYWHERE_RUST_TARGET_JOBS: '1',
      ANYWHERE_RUST_TARGET_WEIGHTS: '', RUST_TEST_THREADS: '1', CARGO_TARGET_DIR: targetDir,
      ANYWHERE_DRIVER_TARGET_DIR: targetDir, npm_execpath: join(root, 'fake-npm.mjs') },
  });
  assert.equal(run.status, 7, run.stdout + run.stderr);
  const evidence = JSON.parse(readFileSync(join(root, config.results), 'utf8'));
  const macos = process.platform === 'darwin';
  const names = evidence.stages.map(stage => stage.name);
  const at = name => names.indexOf(name);
  // The order that matters: the Rust window, then the complete SQLite target,
  // then the first cluster lane. Nothing that starts a cloud fixture may be
  // recorded before the SQLite target has passed.
  const workspace = evidence.stages[at('rust-workspace:test')];
  assert.equal(workspace.status, 'pass');
  const storeContracts = at('cluster:store-contracts');
  assert.ok(storeContracts > at('rust-workspace:test'));
  if (macos) {
    const stage = evidence.stages[at('engine-server:sqlite-long-session')];
    assert.ok(at('engine-server:sqlite-long-session') < storeContracts);
    assert.equal(stage.status, 'pass');
    assert.equal(stage.files[sqliteFile].status, 'pass');
    assert.equal(evidence.results['test:' + sqliteFile], 'pass');
  }
  assert.equal(evidence.stages[storeContracts].status, 'fail');
  // The tier stops at that failure: nothing after the store-contracts group
  // runs, so the sequence that rewrites the Engine executable and the private
  // HTTP stage are never started.
  assert.equal(evidence.stages.find(stage => stage.name === 'engine-server:diagnostics').status, 'not_run');
  assert.equal(evidence.stages.find(stage => stage.name === 'cluster:admin').status, 'not_run');
  assert.ok(!evidence.stages.some(stage => stage.name === 'cluster:device-endpoint' && stage.status !== 'not_run'));
  assert.equal(evidence.outcome, 'fail');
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
    'semantic/specs/04-device/contracts/reverse-host-ipc.schema.json',
  ];
  for (const file of [generator, ...contracts]) project.put(file, readFileSync(join(repo, file)));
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
  // `reverse-host-ipc.schema.json` is slotted after `manifest.json` on purpose: the assertions
  // below read the manifest as `outputs[5]`/`initial[5]` and the generated module as
  // `outputs.at(-1)`, and both keep their meaning with the new file placed there.
  const outputs = ['device-operations.schema.json', 'device-authorization.schema.json',
    'deployment-identity.schema.json', 'device-endpoints.schema.json', 'device-local-frame.schema.json', 'manifest.json',
    'reverse-host-ipc.schema.json']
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
  // On an MSVC target cargo gives a path package's executable one artifact slot (the PDB path is
  // embedded in it, so its name carries no metadata hash), and both feature graphs share gamma's
  // fingerprint there: each switch of graph rebuilds gamma for its dependency's sake alone,
  // identical contracts or not. Elsewhere the slot is hashed per graph and each stays fresh. Cargo
  // is asked which holds, and a freshness is then measured only after a build of the same graph.
  const sharedSlot = !build(true).binary.fresh;
  // Builds `workspace` once more where the graphs share gamma's slot, applies `change`, and
  // returns the build that follows: what it reports was caused by `change` and nothing before it.
  const changed = (workspace, change) => { if (sharedSlot) build(workspace); change(); return build(workspace); };
  for (const workspace of [true, false]) {
    const { binary, stderr } = changed(workspace, generate);
    assert.equal(binary.fresh, true, stderr);
  }
  generate();
  for (const [i, file] of outputs.entries()) {
    assert.deepEqual(readFileSync(file), initial[i].bytes);
    assert.equal(statSync(file, { bigint: true }).mtimeNs, initial[i].mtime, file);
  }
  const authority = JSON.parse(readFileSync(join(project.root, contracts[0]), 'utf8'));
  // The manifest carries version facts only, because pairing is decided by the version alone
  // (DV-26): a wording change reaches the schema, not the manifest, so the binary that embeds the
  // manifest stays fresh and a wording change cannot pass for a protocol change.
  const wordingOnly = JSON.stringify({ ...authority, description: 'changed in regression fixture' });
  project.put(contracts[0], wordingOnly);
  for (const workspace of [true, false]) {
    const { binary } = changed(workspace, generate);
    assert.notDeepEqual(readFileSync(outputs[0]), initial[0].bytes);
    assert.deepEqual(readFileSync(join(project.root, manifest)), initial[5].bytes,
      'a wording change must not change the manifest');
    assert.equal(binary.fresh, true, 'a wording change does not reach the embedded manifest');
  }
  // The operation list is a version fact: one more operation changes the manifest the binary
  // embeds, so both feature graphs rebuild. On a shared slot the first build after that is not
  // the measurement (the switch of graph rebuilds gamma there whatever the manifest says), so
  // each graph is settled on the new manifest and the previous manifest is then put back under it.
  const beforeOperations = JSON.parse(readFileSync(join(project.root, manifest), 'utf8'));
  const withProbe = JSON.stringify({ ...authority, description: 'changed in regression fixture',
    $defs: { ...authority.$defs, operation: { ...authority.$defs.operation,
      enum: [...authority.$defs.operation.enum, 'fixture.probe'] } } });
  const extended = { ...beforeOperations, operation_count: beforeOperations.operation_count + 1 };
  const authorities = [[wordingOnly, beforeOperations], [withProbe, extended]];
  const manifestNow = () => JSON.parse(readFileSync(join(project.root, manifest), 'utf8'));
  for (const workspace of [true, false]) {
    project.put(contracts[0], withProbe);
    generate();
    assert.deepEqual(manifestNow(), extended);
    assert.equal(build(workspace).binary.fresh, false, 'Cargo must rebuild when the operation list changes');
    const settled = build(workspace);
    assert.equal(settled.binary.fresh, true, settled.stderr);
    for (const [source, expected] of authorities) {
      project.put(contracts[0], source);
      generate();
      assert.deepEqual(manifestNow(), expected);
      assert.equal(build(workspace).binary.fresh, false, 'Cargo must rebuild when the operation list changes');
    }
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

test('the receipt tail reads a multi-byte file name whole when the writer is caught mid-character', () => {
  // One summary line for a CJK-named file, as the reporter writes it. The split is placed
  // inside a multi-byte character (文 is U+6587, three bytes in UTF-8), which is where a
  // 50 ms sample of a child's write can land.
  const file = join(tmpdir(), '文测试一.test.mjs');
  const line = JSON.stringify({ file, success: true,
    counts: { tests: 1, suites: 0, pass: 1, fail: 0, cancelled: 0, skipped: 0, todo: 0 } }) + '\n';
  const whole = Buffer.from(line, 'utf8');
  const split = Buffer.from(line.slice(0, line.indexOf('文')), 'utf8').length + 1; // one byte into 文
  assert.ok(split > 0 && split < whole.length && (whole[split] & 0xc0) === 0x80, 'the split is inside a continuation byte');
  let written = Buffer.alloc(0);
  const next = receiptTail(() => written);
  written = whole.subarray(0, split);
  assert.deepEqual(next(), [], 'a line that is not complete yet yields nothing');
  written = whole;
  assert.deepEqual(next(), [file], 'the completed line yields the exact path, first byte included');
  // A second line appended afterwards is read once, and the carried bytes are not re-read.
  const second = Buffer.from(JSON.stringify({ file: join(tmpdir(), 'b.test.mjs'), success: true,
    counts: { tests: 1, suites: 0, pass: 1, fail: 0, cancelled: 0, skipped: 0, todo: 0 } }) + '\n', 'utf8');
  written = Buffer.concat([whole, second]);
  assert.deepEqual(next(), [join(tmpdir(), 'b.test.mjs')]);
  // An unreadable receipt (not created yet) is an empty read, not a throw.
  assert.deepEqual(receiptTail(() => { throw new Error('ENOENT'); })(), []);
});

test('a timing history that cannot be written is reported and does not fail the run', t => {
  const directory = mkdtempSync(join(tmpdir(), 'anywhere-timing-history-blocked-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const timingPath = join(directory, 'rust-target-timings.json');
  // The history path is a directory, so its staged rename cannot land: this is the
  // EISDIR/EACCES shape a read-only or mis-shaped .harness produces.
  const history = join(directory, 'rust-target-timings-history.jsonl');
  mkdirSync(history);
  const warnings = [];
  t.mock.method(console, 'warn', (...args) => warnings.push(args.join(' ')));
  const cargoTargets = { platform: 'darwin', arch: 'arm64', digest: '0'.repeat(16), groups: [] };
  assert.doesNotThrow(() => publishTimings(timingPath, cargoTargets));
  // The latest timings — the scheduler's input — were still overwritten.
  assert.deepEqual(JSON.parse(readFileSync(timingPath, 'utf8')), cargoTargets);
  assert.equal(warnings.length, 1);
  assert.match(warnings[0], /timing history not updated/);
  assert.equal(existsSync(`${history}.tmp`), false, 'no staging file is left behind');
  // With the directory gone the same call appends normally, so one blocked run loses one
  // entry and nothing more.
  rmSync(history, { recursive: true });
  assert.doesNotThrow(() => publishTimings(timingPath, cargoTargets));
  assert.equal(readFileSync(history, 'utf8').split('\n').filter(Boolean).length, 1);
  assert.equal(warnings.length, 1);
});
