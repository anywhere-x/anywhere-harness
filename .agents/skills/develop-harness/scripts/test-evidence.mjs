import { spawn, spawnSync } from 'node:child_process';
import { closeSync, globSync, mkdirSync, mkdtempSync, openSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { allFiles, clusterDatabase, digest as inputDigest, filesUnder, loadMarks, loadScenarios, scenarioResult, scenarioTests, sha, targetDigestForFile, verificationInputDigest, withDigestMemo } from './lib.mjs';
import { runCargoTargets } from './parallel-rust-tests.mjs';

const countFields = ['tests', 'passed', 'failed', 'cancelled', 'skipped', 'todo'];
const reporter = import.meta.url;

/** Cargo identifies each test executable and its source. A libtest summary is
 * required for that executable; compilation or a zero-case harness cannot pass a file.
 * Dependency files include out-of-line test modules, so their marks receive the
 * same conservative verdict as the harness that actually compiled and ran them.
 */
/* The fn names a source file declares inside `#[cfg(...)] mod` blocks: the producer's
 * own statement that those fns are conditionally compiled, so a build without the
 * configuration honestly lacks them. Requiring them would silently drop every file
 * sharing source with a gated module. Brace counting finds the module's end; fns
 * nested deeper inside keep the gate by construction. */
const gatedFnsOf = (() => {
  const cache = new Map();
  return (source) => {
    if (cache.has(source)) return cache.get(source);
    const gated = new Set();
    let text;
    try { text = readFileSync(source, 'utf8'); } catch { cache.set(source, gated); return gated; }
    const lines = text.split('\n');
    for (let i = 0; i < lines.length; i++) {
      const inline = /^\s*#\[cfg\((?!test\))[^)]*\)\]\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{/.test(lines[i]);
      const attribute = /^\s*#\[cfg\((?!test\))[^)]*\)\]\s*$/.test(lines[i])
        && (/^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{/.test(lines[i + 1] || ''));
      if (!inline && !attribute) continue;
      if (attribute) i += 1;
      // Find the module's opening brace, then its matching close.
      const opensAt = lines[i].lastIndexOf('{');
      let depth = 0, end = i;
      for (; end < lines.length; end++) {
        for (const ch of lines[end]) { if (ch === '{') depth++; else if (ch === '}') depth--; }
        if (end === i ? depth === 0 && opensAt >= 0 : depth <= 0) { if (end > i || opensAt >= 0) break; }
      }
      for (let k = i; k <= end && k < lines.length; k++) {
        // Only a #[test] attribute on the fn makes it a test this parser requires;
        // helpers inside the gated module are compiled with it and never required.
        const fn = /(?:pub\s+)?(?:async\s+)?fn\s+(\w+)/.exec(lines[k]);
        const before = lines.slice(Math.max(0, k - 3), k).join('\n');
        if (fn && /#\[(?:tokio::)?test/.test(before)) gated.add(fn[1]);
      }
      i = end;
    }
    cache.set(source, gated);
    return gated;
  };
})();

export function collectRustEvidence({ root, cwd, output, exitCode, watched,
  allowFiltered = false,
  readDependency = path => readFileSync(path, 'utf8'), readSource = path => readFileSync(path, 'utf8') }) {
  const artifacts = new Map();
  const harnesses = [];
  let current;
  let pending;
  for (const raw of output.split(/\r?\n/)) {
    const line = raw.replace(/\x1b\[[0-9;]*m/g, '');
    if (line.startsWith('{')) {
      let event;
      try { event = JSON.parse(line); } catch { continue; }
      if (event.reason === 'compiler-artifact' && event.profile?.test && typeof event.executable === 'string') {
        artifacts.set(resolve(event.executable), event);
      }
      continue;
    }
    const running = /^\s*Running (?:unittests|tests[\\/][^ ]+) .*?\((.+)\)\s*$/.exec(line);
    if (running) {
      current = { executable: resolve(cwd, running[1]), counts: null, tests: [] };
      harnesses.push(current);
      pending = undefined;
      continue;
    }
    const doc = /^\s*Doc-tests (\S+)\s*$/.exec(line);
    if (doc) {
      current = { doctest: doc[1], counts: null, tests: [] };
      harnesses.push(current);
      pending = undefined;
      continue;
    }
    const test = /^test (.+?) \.\.\. (ok|FAILED|ignored)(?: .*)?$/.exec(line);
    if (test && current) {
      current.tests.push({ name: test[1], status: test[2] });
      pending = undefined;
      continue;
    }
    // With one libtest thread the harness does not capture case output, so the
    // status lands on its own line after the case's interleaved stdout. Only a
    // started case without a status may consume it; a stray "ok" printed by a
    // case body cannot be attributed to a later case.
    const started = /^test (.+?) \.\.\. /.exec(line);
    if (started && current) {
      pending = { name: started[1], harness: current };
      continue;
    }
    const settled = /^(ok|FAILED|ignored)$/.exec(line);
    if (settled && pending?.harness === current) {
      current.tests.push({ name: pending.name, status: settled[1] });
      pending = undefined;
    }
    const summary = /^test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out;/.exec(line);
    if (summary && current) {
      current.counts = {
        passed: Number(summary[2]), failed: Number(summary[3]), skipped: Number(summary[4]),
        measured: Number(summary[5]), filtered: Number(summary[6]),
      };
      current.success = summary[1] === 'ok';
      current = undefined;
      pending = undefined;
    }
  }
  const files = {};
  for (const harness of harnesses) {
    if (harness.doctest) continue;
    const artifact = artifacts.get(harness.executable);
    if (!artifact) continue;
    harness.source = relative(root, artifact.target.src_path).split(sep).join('/');
    const counts = harness.counts;
    const status = !counts ? 'uncollected'
      : counts.passed + counts.failed === 0 ? 'no_executed_tests'
      : harness.success && counts.failed === 0 && counts.skipped === 0 && (allowFiltered || counts.filtered === 0) ? 'pass' : 'fail';
    const sources = new Set([artifact.target.src_path]);
    const dependencyPath = harness.executable.replace(/\.exe$/, '') + '.d';
    try {
      // Cargo's dep-info lists every source again as an empty make rule. Reading
      // these rules avoids splitting escaped spaces in the dependency list.
      for (const line of readDependency(dependencyPath).split(/\r?\n/)) {
        const dependency = /^(.+):$/.exec(line);
        if (dependency) sources.add(resolve(cwd, dependency[1].replace(/\\([ #:\\])/g, '$1')));
      }
    } catch {
      // The entry point is still attributable when dep-info is unavailable.
    }
    for (const source of sources) {
      const file = relative(root, source).split(sep).join('/');
      if (!watched.has(file)) continue;
      let declared;
      try {
        declared = [...readSource(source).matchAll(/#\[(?:tokio::)?test(?:\([^]*?\))?\]\s*(?:(?:#\[[^]*?\]|\/\/[^\r\n]*)\s*)*(?:pub\s+)?(?:async\s+)?fn\s+(\w+)/g)]
          .map(match => match[1]);
      } catch { continue; }
      // A compiled helper or a cfg-disabled test module does not prove execution.
      // Attribute only source files whose declared tests all appeared in libtest.
      // A test fn inside a `#[cfg(...)]` module is the producer's own statement that
      // the fn is absent from builds without that configuration; requiring it here
      // would silently drop every file sharing source with a gated module, so the
      // requirement covers the tests this build actually declares as always-present.
      const required = declared.filter(name => !gatedFnsOf(source).has(name));
      if (!required.length || !required.every(name => harness.tests.some(test =>
        test.name === name || test.name.endsWith('::' + name)))) continue;
      const record = { status, counts, executable: harness.executable, tests: harness.tests.filter(test =>
        declared.some(name => test.name === name || test.name.endsWith('::' + name))) };
      const previous = files[file];
      if (!previous || previous.status === 'pass' || status === 'fail') files[file] = record;
    }
  }
  return {
    exit_code: exitCode,
    harnesses,
    status: exitCode === 0 && harnesses.length > 0 && harnesses.every(harness => harness.counts)
      ? 'collected' : 'uncollected',
    passed: exitCode === 0 && harnesses.some(harness => harness.executable && harness.counts?.passed > 0) && harnesses.every(harness =>
      (harness.doctest || artifacts.has(harness.executable)) && harness.success && harness.counts
      && harness.counts.failed === 0 && harness.counts.skipped === 0 && (allowFiltered || harness.counts.filtered === 0)
      && harness.tests.filter(test => test.status === 'ok').length === harness.counts.passed),
    files,
  };
}

function displayRustOutput(output, diagnostics = new Set()) {
  for (const line of output.split(/\r?\n/)) {
    if (!line.startsWith('{')) process.stdout.write(line + '\n');
    else {
      try {
        const event = JSON.parse(line);
        const rendered = event.message?.rendered;
        if (event.reason === 'compiler-message' && typeof rendered === 'string' && !diagnostics.has(rendered)) {
          diagnostics.add(rendered);
          process.stderr.write(rendered);
        }
      } catch { process.stdout.write(line + '\n'); }
    }
  }
}

/** Use Cargo's artifact, test case and harness receipts in either schedule. */
export function runRustTests({ root, watched, cargo, cargoArgs, spawnOptions, jobs = 1, assertUnchanged, timingPath, allowFiltered, docPackages, slots, onReady }) {
  if (!Number.isSafeInteger(jobs) || jobs < 1) throw new Error('Rust target jobs must be a positive integer');
  if (jobs > 1 && process.platform === 'win32') throw new Error('Rust target jobs require POSIX process groups');
  const directory = mkdtempSync(resolve(tmpdir(), 'anywhere-rust-tests-'));
  const cleanup = () => rmSync(directory, { recursive: true, force: true });
  const collect = (output, exitCode) => collectRustEvidence({ root, cwd: spawnOptions.cwd, output, exitCode, watched, allowFiltered });
  if (jobs > 1) {
    const diagnostics = new Set();
    // An explicit performance history outlives the result file that a suite
    // rewrites at start; the statement only hints at earlier spans and never
    // decides a verdict.
    const history = timingPath ?? spawnOptions.env?.ANYWHERE_RUST_TARGET_TIMINGS;
    return runCargoTargets({ cargo, cargoArgs, spawnOptions, directory, jobs, assertUnchanged, docPackages, slots, onReady,
      timingPath: history ? resolve(root, history) : undefined,
      publishTimings: timingPath ? cargo_targets => publish(resolve(root, timingPath), cargo_targets) : undefined,
      display: output => displayRustOutput(output, diagnostics) }).then(({ output, exit_code, signal, error, cargo_targets }) => {
      const collected = collect(output, exit_code);
      return { ...collected, passed: collected.passed && !error, signal, error, cargo_targets };
    }).finally(cleanup);
  }
  const transcript = resolve(directory, 'cargo.log');
  try {
    const log = openSync(transcript, 'wx', 0o600);
    let child;
    try {
      child = (spawnOptions.spawnSync ?? spawnSync)(cargo, cargoArgs, { ...spawnOptions, stdio: ['ignore', log, log] });
    } finally { closeSync(log); }
    const output = readFileSync(transcript, 'utf8');
    displayRustOutput(output);
    return { ...collect(output, child.status), signal: child.signal ?? null, error: child.error };
  } finally { cleanup(); }
}

export function recordRustEvidence({ root, config, scope, cargo, cargoArgs, spawnOptions, targetConfig, expectedFiles }) {
  if (typeof config.results !== 'string' || !config.results) throw new Error('no semantic results path');
  const path = resolve(root, config.results);
  mkdirSync(dirname(path), { recursive: true });
  const lock = path + '.lock';
  const fd = openSync(lock, 'wx', 0o600);
  const targetDirectory = targetConfig?.evidence ? resolve(root, targetConfig.results) : null;
  const targetLock = targetDirectory && join(targetDirectory, '.lock');
  let targetFd;
  try {
    if (targetDirectory) {
      mkdirSync(targetDirectory, { recursive: true });
      targetFd = openSync(targetLock, 'wx', 0o600);
    }
    const digest = targetDirectory ? verificationInputDigest(root, targetConfig) : digestOf(root);
    if (!/^[0-9a-f]{16}$/.test(digest)) throw new Error('invalid verification input digest');
    const base = { digest, platform: process.platform, arch: process.arch, scope, outcome: 'fail' };
    publish(path, { ...base, scope_outcome: 'running', results: {} });
    const watched = new Set(expectedFiles ?? filesUnder(root, config.tests || [], undefined, allFiles(root)));
    const targetDigests = targetDirectory
      ? withDigestMemo(() => new Map([...watched]
          .filter(file => clusterDatabase(targetConfig, file))
          .map(file => [file, targetDigestForFile(root, targetConfig, file)])))
      : null;
    const collected = runRustTests({ root, watched, cargo, cargoArgs, spawnOptions, allowFiltered: Boolean(expectedFiles) });
    const results = Object.fromEntries(Object.entries(collected.files)
      .filter(([, record]) => record.status === 'pass' || record.status === 'fail')
      .map(([file, record]) => ['test:' + file, record.status]));
    const derived = scenarioVerdicts(root, { results });
    const endDigest = targetDirectory ? verificationInputDigest(root, targetConfig) : derived.digest;
    const unchanged = endDigest === digest;
    const missing = expectedFiles?.filter(file => collected.files[file]?.status !== 'pass') ?? [];
    if (missing.length) console.error(`Cluster targets without passing receipts:\n${missing.join('\n')}`);
    const scopePassed = unchanged && collected.passed && missing.length === 0;
    if (unchanged && targetDigests && (!expectedFiles || scopePassed)) {
      for (const [file, targetDigest] of targetDigests) {
        const status = collected.files[file]?.status;
        if (status === 'pass' || status === 'fail') {
          writeTargetEvidence(targetConfig, targetDirectory, file, { status, lane: 'cluster' }, targetDigest);
        }
      }
    }
    const evidence = { ...base, end_digest: endDigest,
      scope_outcome: scopePassed ? 'pass' : 'fail',
      exit_code: collected.exit_code, signal: collected.signal,
      results: unchanged ? { ...results, ...derived.results } : {}, files: collected.files,
      harnesses: collected.harnesses };
    if (!unchanged) for (const record of Object.values(evidence.files)) record.status = 'stale';
    publish(path, evidence);
    return { evidence, exitCode: scopePassed ? 0 : (collected.exit_code || 1),
      error: collected.error, signal: collected.signal };
  } finally {
    if (targetFd !== undefined) {
      closeSync(targetFd);
      rmSync(targetLock);
    }
    closeSync(fd);
    rmSync(lock);
  }
}

// With process isolation, node:test emits a child's summary with its file path.
// The outer runner also emits a summary. It can count an empty file as a test.
export default async function* reportFile(stream) {
  for await (const { type, data } of stream) {
    if (type === 'test:complete' && data.file && data.details.type === 'test') {
      const { file, name, line, column, nesting } = data;
      const status = data.skip ? 'skipped' : data.todo ? 'todo' : data.details.passed ? 'passed'
        : data.details.error?.failureType === 'cancelledByParent' ? 'cancelled' : 'failed';
      yield JSON.stringify({ file, name, line, column, nesting, status,
        exit_code: data.details.error?.exitCode, signal: data.details.error?.signal }) + '\n';
    }
    if (type !== 'test:summary' || !data.file) continue;
    const counts = Object.fromEntries(countFields.map(key => [key, data.counts[key]]));
    yield JSON.stringify({ file: data.file, success: data.success, counts }) + '\n';
  }
}

function nodeEnv(source = process.env) {
  const env = { ...source };
  // Inherit ordinary fixture variables, but run the declared files without
  // test filters, preloads or an enclosing node:test worker's reporter settings.
  delete env.NODE_OPTIONS;
  delete env.NODE_TEST_CONTEXT;
  return env;
}

async function runFile(root, file) {
  const run = await runNodeTests({ root, cwd: root, patterns: [file], quiet: true });
  return { exit_code: run.exit_code, signal: run.signal, ...run.files[file] };
}

/** Run one Node test child over `paths`, returning its receipt-derived file
 * records. `testArguments` may replace the whole command line, which is how a
 * stage wraps its files in a cluster runner. */
async function runNodeGroup({ root, cwd, paths, env, quiet, testArguments, receiptPrefix, spawnChild = spawn, concurrency }) {
  const directory = mkdtempSync(resolve(tmpdir(), 'anywhere-node-tests-'));
  const receipt = resolve(directory, `${receiptPrefix}receipt.jsonl`);
  try {
    const args = [`--test-reporter=${reporter}`, `--test-reporter-destination=${receipt}`];
    if (concurrency !== undefined) args.push(`--test-concurrency=${concurrency}`);
    if (quiet) args.push('--test-timeout=60000');
    else args.push('--test-reporter=spec', '--test-reporter-destination=stdout');
    const command = testArguments ? testArguments(args, paths) : ['--test', ...args, ...paths];
    // Asynchronous on purpose: a synchronous child would block the event loop
    // and make a multi-group run sequential again.
    const child = await new Promise(fulfill => {
      const spawned = spawnChild(process.execPath, command, { cwd, env: nodeEnv(env), stdio: 'inherit' });
      let error;
      spawned.once('error', value => { error = value; });
      spawned.once('close', (code, signal) => fulfill({ status: code, signal, error }));
      // A suite interrupted by a signal must reap its children, not leave a
      // cluster of node:test processes writing into their temporary receipts.
      // Each child owns its own pair of handlers, so concurrent groups never
      // remove a sibling's.
      const stop = () => { try { spawned.kill('SIGTERM'); } catch {} };
      process.once('SIGINT', stop);
      process.once('SIGTERM', stop);
      spawned.once('close', () => {
        process.off('SIGINT', stop);
        process.off('SIGTERM', stop);
      });
    });
    const cases = new Map(paths.map(path => [path, []]));
    const summaries = new Map();
    const wrappers = new Map();
    let valid = true;
    try {
      for (const line of readFileSync(receipt, 'utf8').split('\n').filter(Boolean)) {
        const { file, ...data } = JSON.parse(line);
        const path = resolve(cwd, file);
        if (!cases.has(path)) continue;
        if (typeof data.name === 'string') {
          // The parent runner adds a wrapper for each test file at 1:1.
          if (data.nesting === 0 && data.line === 1 && data.column === 1 && resolve(cwd, data.name) === path) {
            if (wrappers.has(path)) valid = false;
            wrappers.set(path, data);
          } else cases.get(path).push(data);
        } else if (summaries.has(path) || typeof data.success !== 'boolean' ||
          !countFields.every(key => Number.isSafeInteger(data.counts?.[key]) && data.counts[key] >= 0)) {
          valid = false;
        } else summaries.set(path, data);
      }
    } catch {
      valid = false;
    }
    const files = Object.fromEntries(paths.map(path => {
      const summary = valid ? summaries.get(path) : undefined;
      const wrapper = valid ? wrappers.get(path) : undefined;
      let status = 'uncollected';
      if (summary && wrapper) {
        const { counts, success } = summary;
        status = counts.passed + counts.failed === 0 ? 'no_executed_tests'
          : wrapper.status === 'passed' && success && counts.tests === counts.passed && counts.failed === 0 && counts.cancelled === 0
            && counts.skipped === 0 && counts.todo === 0 ? 'pass' : 'fail';
      }
      const record = { status, tests: cases.get(path) };
      if (summary) record.counts = summary.counts;
      if (wrapper) {
        record.exit_code = wrapper.status === 'passed' ? 0 : (wrapper.exit_code ?? null);
        record.signal = wrapper.signal ?? null;
      }
      return [relative(root, path).split(sep).join('/'), record];
    }));
    return { exit_code: child.status, signal: child.signal ?? null, error: child.error, files };
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

/** Every requested file runs exactly once, either in the single child or in the
 * caller's declared partition of files. A partition that drops, repeats or adds
 * a selected file is a collection error, never a silently smaller run. */
export async function runNodeTests({ root, cwd, patterns, env, quiet = false, testArguments, groups, spawnChild, slots, concurrency = 1 }) {
  // Expand each pattern individually so one empty selector cannot silently
  // disappear when the same stage has another selector with matching files.
  const matches = patterns.map(pattern => globSync(pattern, { cwd }));
  const missing = patterns.filter((_, i) => !matches[i].length);
  if (missing.length || !patterns.length) {
    return { exit_code: null, passed: false, files: {},
      error: new Error(missing.length ? `No files match: ${missing.join(', ')}` : 'No Node test selectors supplied') };
  }
  const paths = [...new Set(matches.flat().map(file => resolve(cwd, file)))].sort();
  const runGroup = (paths, receiptPrefix) => {
    const count = Math.min(concurrency, paths.length);
    const run = () => spawnGroup({ root, cwd, paths, env, quiet, testArguments, spawnChild, receiptPrefix,
      ...(slots && { concurrency: count }) });
    return slots ? slots.run(count, run) : run();
  };
  if (!groups) {
    const run = await runGroup(paths, '');
    return { ...run, passed: run.exit_code === 0 && paths.length > 0 &&
      Object.values(run.files).every(file => file.status === 'pass') };
  }
  const partition = groups.files.map(group => group.map(file => resolve(cwd, file)));
  const covered = partition.flat().sort();
  if (JSON.stringify(covered) !== JSON.stringify(paths)) {
    return { exit_code: null, passed: false, files: {}, error: new Error(
      `Node test partition must cover every selected file exactly once (${covered.length} of ${paths.length})`) };
  }
  // Each group is an independent child with its own real fixture; only the
  // files assigned to it run there. Groups start together after their order is
  // fixed: the caller lists the heaviest shard first, so the longest child is
  // never the one still running when every other child has drained.
  const results = await Promise.all(partition.map((paths, index) => runGroup(paths, `g${index}-`)));
  const files = Object.assign({}, ...results.map(result => result.files));
  const failed = results.find(result => result.exit_code !== 0 || result.error);
  return { exit_code: failed?.exit_code ?? 0, signal: failed?.signal ?? null, error: failed?.error ?? null, files,
    passed: !failed && Object.values(files).every(file => file.status === 'pass') };
}

function spawnGroup(options) {
  return runNodeGroup(options).catch(error => ({ exit_code: null, error, files: {} }));
}

/** The two map readings this module needs, computed in this process instead of
 * one Node start each (a suite asks for the input digest before and after
 * every stage). The values are the same functions map.mjs calls, over the
 * same repo root, so the published receipts keep their exact shape. */
function semanticRoot(root) {
  const config = JSON.parse(readFileSync(resolve(root, 'semantic', 'config.json'), 'utf8'));
  return config;
}

function digestOf(root) {
  return inputDigest(root, semanticRoot(root));
}

function scenarioVerdicts(root, { results, not_applicable: notApplicable }) {
  const config = semanticRoot(root);
  const inventory = allFiles(root);
  const held = scenarioTests(loadMarks(root, config, inventory), loadScenarios(root, inventory));
  const scenarios = {};
  for (const [id, files] of held) {
    const verdict = scenarioResult(files, results, notApplicable);
    if (verdict) scenarios[`scenario:${id}`] = verdict;
  }
  return { digest: inputDigest(root, config), results: scenarios };
}

function writeTargetEvidence(config, directory, file, { status, lane, runtime }, digest) {
  const record = {
    target: `test:${file}`,
    file,
    digest,
    outcome: status,
    lane,
    database: clusterDatabase(config, file),
    duration_ms: 0,
    platform: runtime?.platform ?? process.platform,
    arch: runtime?.arch ?? process.arch,
  };
  publish(join(directory, `${sha(record.target)}.json`), record);
}

function publish(path, value) {
  // Each writer holds the result lock, so successive runs reuse one staging slot.
  const temporary = `${path}.tmp`;
  rmSync(temporary, { force: true });
  try {
    writeFileSync(temporary, JSON.stringify(value, null, 2) + '\n', { flag: 'wx', mode: 0o600 });
    renameSync(temporary, path);
  } finally {
    rmSync(temporary, { force: true });
  }
}

function stageGroups(stages) {
  const flat = [];
  const groups = [];
  for (const stage of stages) {
    const members = Array.isArray(stage?.parallel) ? stage.parallel : [stage];
    if (!members.length) continue;
    const indexes = [];
    for (const member of members) {
      if (!member?.name || typeof member.run !== 'function') throw new Error('a suite stage needs a name and a run function');
      indexes.push(flat.length);
      flat.push(member);
    }
    groups.push(indexes);
  }
  return { flat, groups };
}

export async function recordSuiteEvidence({ root, config, stages, report = ".harness/results.json", lane: defaultLane = "regular" }) {
  if (!config.results || !stages.length) throw new Error('a result path and test stages are required');
  const perTarget = Boolean(config.evidence);
  const path = resolve(root, config.results);
  if (perTarget) mkdirSync(path, { recursive: true });
  else mkdirSync(dirname(path), { recursive: true });
  const lock = perTarget ? join(path, '.lock') : path + '.lock';
  const fd = openSync(lock, 'wx', 0o600);
  try {
    const digest = digestOf(root);
    const snapshot = perTarget ? verificationInputDigest(root, config) : digest;
    // Per-target records drive the map. The whole-suite report independently
    // binds the gate outcome to every verification input.
    const reportPath = perTarget ? resolve(root, report) : path;
    mkdirSync(dirname(reportPath), { recursive: true });
    const { flat, groups } = stageGroups(stages);
    const evidence = { digest: snapshot, platform: process.platform, arch: process.arch,
      scope: 'rust-and-node', outcome: 'fail', results: {}, stages: flat.map(({ name }) => ({
        name, status: 'not_run', exit_code: null,
      })) };
    publish(reportPath, evidence);
    const watched = new Set(filesUnder(root, config.tests || [], undefined, allFiles(root)));
    const targetDigests = perTarget
      ? withDigestMemo(() => new Map([...watched].map(file => [file, targetDigestForFile(root, config, file)])))
      : null;
    const results = {};
    const receipts = new Map();
    let exitCode = 0;
    let unchanged = true;
    const assertUnchanged = () => {
      if (digestOf(root) !== digest) {
        unchanged = false;
        throw new Error('Verification inputs changed before starting test targets');
      }
      return digest;
    };
  const recordExecution = (index, name, started, execution, ended, endDigest) => {
      const stage = evidence.stages[index];
      const { exit_code, signal, error, passed, files, harnesses, cargo_targets, runtime } = execution;
      if (runtime && (!/^[a-z0-9]+$/.test(runtime.platform ?? '') || !/^[a-z0-9]+$/.test(runtime.arch ?? ''))) {
        throw new Error('Invalid test execution runtime');
      }
      Object.assign(stage, { exit_code, signal: signal ?? null, duration_ms: Math.round((ended ?? performance.now()) - started) });
      if (runtime) stage.runtime = { platform: runtime.platform, arch: runtime.arch };
      if (error) stage.error = error.message;
      if (files) stage.files = files;
      if (harnesses) stage.harnesses = harnesses;
      if (cargo_targets) stage.cargo_targets = cargo_targets;
      stage.end_digest = endDigest;
      unchanged &&= stage.end_digest === digest;
      stage.status = !unchanged ? 'stale' : exit_code === 0 && passed !== false ? 'pass' : 'fail';
      if (error) console.error(`[test-engine] ${name}: ${error.message}`);
      console.log(`[test-engine] ${name}: ${stage.status} (exit ${exit_code}, ${stage.duration_ms} ms)`);
      const accepted = Object.entries(files ?? {}).filter(([file, record]) =>
        watched.has(file) && (record.status === 'pass' || record.status === 'fail'));
      const lane = flat[index].lane ?? defaultLane;
      for (const [file, { status }] of accepted) {
        if (perTarget && clusterDatabase(config, file) && lane !== 'cluster') continue;
        const key = 'test:' + file;
        if (results[key] !== 'fail') {
          results[key] = status;
          receipts.set(file, { status, lane, runtime: stage.runtime });
        }
      }
      return (!unchanged || exit_code !== 0) ? (exit_code || 1) : 0;
    };
    for (const indexes of groups) {
      for (const index of indexes) evidence.stages[index].status = 'running';
      publish(reportPath, evidence);
      const finished = await Promise.all(indexes.map(async (index) => {
        const { name, run } = flat[index];
        const started = performance.now();
        let execution;
        try {
          execution = await run(watched, assertUnchanged);
        } catch (error) {
          execution = { exit_code: null, error };
        }
        return { index, name, started, ended: performance.now(), execution };
      }));
      let groupCode = 0;
      const endDigest = digestOf(root);
      for (const item of finished) {
        const code = recordExecution(item.index, item.name, item.started, item.execution, item.ended, endDigest);
        if (code && !groupCode) groupCode = code;
      }
      publish(reportPath, evidence);
      // A failed member stops the next group. Members already running in this group finish.
      if (groupCode) {
        exitCode = groupCode;
        break;
      }
    }
    const derived = scenarioVerdicts(root, { results });
    evidence.end_digest = perTarget ? verificationInputDigest(root, config) : derived.digest;
    unchanged &&= evidence.end_digest === snapshot && derived.digest === digest;
    if (unchanged) {
      if (perTarget) for (const [file, receipt] of receipts) {
        writeTargetEvidence(config, path, file, receipt, targetDigests.get(file));
      }
      evidence.results = { ...results, ...derived.results };
      if (evidence.stages.every(stage => stage.status === 'pass')) evidence.outcome = 'pass';
    } else {
      for (const stage of evidence.stages) {
        for (const file of Object.values(stage.files ?? {})) file.status = 'stale';
      }
    }
    publish(reportPath, evidence);
    return { evidence, exitCode: evidence.outcome === 'pass' ? 0 : (exitCode || 1) };
  } finally {
    closeSync(fd);
    rmSync(lock);
  }
}

export async function recordNodeEvidence({ root, config, files, scope }) {
  if (typeof config.results !== 'string' || !config.results) throw new Error('no semantic results path');
  const path = resolve(root, config.results);
  mkdirSync(dirname(path), { recursive: true });
  const lock = `${path}.lock`;
  const fd = openSync(lock, 'wx', 0o600);
  try {
    const digest = digestOf(root);
    if (!/^[0-9a-f]{16}$/.test(digest)) throw new Error('invalid verification input digest');
    const base = { digest, platform: process.platform, arch: process.arch, scope, outcome: 'fail' };
    publish(path, { ...base, scope_outcome: 'running', results: {} });

    let evidence;
    let failed;
    try {
      const watched = new Set(filesUnder(root, config.tests || [], undefined, allFiles(root)));
      if (!files.length || new Set(files).size !== files.length || files.some(file => !watched.has(file))) {
        throw new Error('each evidence file must be unique and included in semantic test inputs');
      }
      const collected = Object.fromEntries(await Promise.all(
        files.map(async file => [file, await runFile(root, file)])));
      const results = Object.fromEntries(Object.entries(collected)
        .filter(([, record]) => record.status === 'pass' || record.status === 'fail')
        .map(([file, record]) => [`test:${file}`, record.status]));
      const derived = scenarioVerdicts(root, { results });
      const unchanged = derived.digest === digest;
      const scopePassed = unchanged && Object.values(collected).every(record => record.status === 'pass');
      if (!unchanged) {
        for (const record of Object.values(collected)) record.status = 'stale';
      }
      evidence = {
        ...base,
        end_digest: derived.digest,
        scope_outcome: scopePassed ? 'pass' : 'fail',
        results: unchanged ? { ...results, ...derived.results } : {},
        files: collected,
      };
      failed = Object.values(collected).find(record => record.exit_code !== 0);
    } catch (error) {
      publish(path, { ...base, scope_outcome: 'fail', results: {} });
      throw error;
    }
    publish(path, evidence);
    return { evidence, exitCode: failed?.exit_code ?? (evidence.scope_outcome === 'pass' ? 0 : 1) };
  } finally {
    closeSync(fd);
    rmSync(lock);
  }
}
