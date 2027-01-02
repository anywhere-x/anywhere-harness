import { spawn, spawnSync } from 'node:child_process';
import { chmodSync, closeSync, mkdirSync, mkdtempSync, openSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { constants } from 'node:os';
import { relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

// A POSIX shell script, not a Node program: Cargo launches the runner once per
// test executable (126 targets), and a Node startup cost more than the whole
// discovery pass. The script writes one NUL-separated frame per launch.
const recorder = fileURLToPath(new URL('./cargo-test-recorder.sh', import.meta.url));

const lines = output => output.split(/\r?\n/).map(line => line.replace(/\x1b\[[0-9;]*m/g, ''));

function artifacts(output) {
  const result = [];
  for (const line of lines(output)) {
    if (!line.startsWith('{')) continue;
    let event;
    try { event = JSON.parse(line); } catch { continue; }
    if (event.reason === 'compiler-artifact') result.push(event);
  }
  return result;
}

function executableArtifacts(cwd, output) {
  return new Map(artifacts(output).filter(({ executable }) => typeof executable === 'string')
    .map(event => [resolve(cwd, event.executable), event]));
}

function executables(cwd, output, verb) {
  const pattern = new RegExp(`^\\s*${verb} .*? \\((.+)\\)\\s*$`);
  return lines(output).flatMap(line => {
    const match = pattern.exec(line);
    return match ? [resolve(cwd, match[1])] : [];
  });
}

function planTargets(cwd, discovery, listing) {
  const emitted = executableArtifacts(cwd, discovery.output);
  const planned = executables(cwd, listing, 'Executable');
  if (!planned.length || new Set(planned).size !== planned.length) {
    throw new Error('Cargo did not report a nonempty, unique test executable plan');
  }
  const running = new Set(executables(cwd, discovery.output, 'Running'));
  const commands = new Map();
  for (const payload of discovery.commands) {
    const command = parseFrame(payload);
    const path = resolve(command.cwd, command.executable);
    // Cargo launches the recorder once per executable with that executable as
    // argv[0]. A frame naming anything else, twice, was not Cargo's launch.
    if (!running.has(path) || commands.has(path)) {
      throw new Error('Cargo runner reported a different executable than Cargo launched');
    }
    commands.set(path, command);
  }
  if (running.size !== planned.length || planned.some(path => !commands.has(path))) {
    throw new Error('Cargo runner recorded a different executable set than Cargo planned');
  }
  const groups = new Map();
  for (const path of planned) {
    const artifact = emitted.get(path);
    if (!artifact?.profile?.test) throw new Error(`Cannot attribute planned Cargo test executable: ${path}`);
    const { kind, name } = artifact.target;
    let args;
    if (kind.some(value => ['lib', 'rlib', 'dylib', 'cdylib', 'staticlib', 'proc-macro'].includes(value))) {
      args = ['--lib'];
    } else if (kind.length === 1 && ['bin', 'test', 'example', 'bench'].includes(kind[0]) && /^[\w.-]+$/.test(name)) {
      // A selector matches every workspace package using this name. Keep the
      // corresponding executables together, but verify each path separately.
      args = [`--${kind[0]}`, name];
    } else throw new Error(`Unsupported Cargo test target: ${kind.join(',')} ${name}`);
    const key = args.join(' ');
    if (!groups.has(key)) groups.set(key, { args, paths: new Map(), commands: [] });
    const group = groups.get(key);
    group.paths.set(path, artifact);
    group.commands.push(commands.get(path));
  }
  return [...groups.values()];
}

function groupSources(cwd, group) {
  return [...group.paths.values()].map(({ target }) => relative(cwd, target.src_path).split(sep).join('/')).sort();
}

/** Per-group libtest thread weights. A weight is the number of libtest case
 * threads that group may run at once, charged against the same total budget
 * as every other group. It is a concurrency unit, not a CPU percentage. */
export function parseWeights(spec, budget) {
  const weights = new Map();
  if (!spec) return weights;
  for (const entry of spec.split(';').map(item => item.trim()).filter(Boolean)) {
    const match = /^(.+?)=(\d+)$/.exec(entry);
    if (!match) throw new Error(`Invalid Rust target weight: ${entry}`);
    const selector = match[1].trim();
    const weight = Number(match[2]);
    if (!Number.isSafeInteger(weight) || weight < 1 || weight > budget) {
      throw new Error(`Rust target weight for "${selector}" must be 1–${budget}`);
    }
    weights.set(selector, weight);
  }
  return weights;
}

function weightFor(group, weights, defaultWeight) {
  return weights.get(group.args.join(' ')) ?? defaultWeight;
}

/** Earlier target spans, keyed by selector and sources. Two shapes are read:
 * a suite receipt (stages…), whose digest must still describe these inputs,
 * and the standalone performance history a suite writes beside its result
 * file so that rewriting the receipt cannot erase what the schedule learns. */
function priorDurations(path, digest) {
  const durations = new Map();
  if (!path) return durations;
  let evidence;
  try { evidence = JSON.parse(readFileSync(path, 'utf8')); }
  catch { return durations; }
  if (!evidence || evidence.platform !== process.platform || evidence.arch !== process.arch) return durations;
  let groups;
  if (Array.isArray(evidence.groups)) groups = evidence.groups;
  else if (digest && evidence.digest === digest && evidence.end_digest === digest && evidence.outcome === 'pass' &&
    Array.isArray(evidence.stages)) {
    groups = evidence.stages.find(stage => stage?.status === 'pass' && stage.cargo_targets)?.cargo_targets.groups;
  }
  if (!Array.isArray(groups)) return durations;
  const seen = new Set();
  for (const group of groups) {
    if (!Array.isArray(group?.args)) continue;
    // A history entry without sources still names its selector; it cannot
    // distinguish two packages sharing one target name, so keep it keyed by
    // the sources the entry carries.
    const sources = Array.isArray(group.sources) ? group.sources : [];
    const key = JSON.stringify([group.args, sources]);
    if (seen.has(key)) {
      durations.delete(key);
      continue;
    }
    seen.add(key);
    if (group.exit_code === 0 && !group.signal && Number.isFinite(group.started_ms) &&
      Number.isFinite(group.ended_ms) && group.started_ms >= 0 && group.ended_ms >= group.started_ms) {
      durations.set(key, group.ended_ms - group.started_ms);
    }
  }
  return durations;
}

/** Decode one recorder frame: an argv count, that many argv fields, the
 * working directory, then the raw (`env -0`) environment block. The count is
 * what makes a value containing NUL-safe text unambiguous — `env -0` ends with
 * its own trailing NUL, so field positions alone cannot name the boundary. */
function parseFrame(buffer) {
  const nul = buffer.indexOf(0);
  const newline = buffer.indexOf(0x0a);
  if (nul >= 0 && (newline < 0 || nul < newline)) throw new Error('Cargo runner reported an invalid command');
  if (newline < 0) throw new Error('Cargo runner reported an invalid command');
  const head = buffer.subarray(0, newline).toString('utf8').trim();
  if (!/^[1-9]\d*$/.test(head)) throw new Error('Cargo runner reported an invalid command');
  const fields = [];
  for (let start = newline + 1; start <= buffer.length;) {
    const end = buffer.indexOf(0, start);
    if (end < 0) { fields.push(buffer.subarray(start)); break; }
    fields.push(buffer.subarray(start, end));
    start = end + 1;
  }
  const count = Number(head);
  if (fields.length < count + 2) throw new Error('Cargo runner reported an invalid command');
  const text = field => field.toString('utf8');
  const [executable, ...args] = fields.slice(0, count).map(text);
  const cwd = text(fields[count]);
  if (!executable || !cwd) throw new Error('Cargo runner reported an invalid command');
  const block = fields.slice(count + 1).map(text).join('\0');
  // `env -0` emits NAME=value\0…; a value can hold newlines and '=' but never
  // NUL, so splitting at the first '=' of each entry is exact.
  const env = {};
  for (const entry of block.split('\0')) {
    if (!entry) continue;
    const at = entry.indexOf('=');
    if (at > 0) env[entry.slice(0, at)] = entry.slice(at + 1);
  }
  return { executable, args, cwd, env };
}

async function discoverCommands(run) {
  // macOS limits a Unix socket address to 103 bytes. Use a short private
  // directory even when TMPDIR points deep inside the user's cache.
  const directory = mkdtempSync('/tmp/anywhere-cargo-');
  const frames = resolve(directory, 'commands');
  mkdirSync(frames);
  try {
    chmodSync(recorder, 0o755);
    const runner = `target."cfg(all())".runner = ${JSON.stringify(['/bin/sh', recorder, frames])}`;
    const result = await run('--config', runner);
    return { ...result, commands: readdirSync(frames).sort().map(name => readFileSync(resolve(frames, name))) };
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

function verifyDoctests(expected, fullBuild, output) {
  const running = lines(output).flatMap(line => /^\s*Doc-tests (\S+)\s*$/.exec(line)?.[1] ?? []).sort();
  if (JSON.stringify(running) !== JSON.stringify(expected.map(({ name }) => name).sort())) {
    throw new Error('Cargo ran a different doctest target set');
  }
  const artifactKey = ({ package_id, target }) => JSON.stringify([package_id, target.src_path]);
  const libs = transcript => new Map(artifacts(transcript).filter(event => event.target?.doctest && !event.profile?.test)
    .map(artifact => [artifactKey(artifact), artifact]));
  const baseline = libs(fullBuild);
  const docs = libs(output);
  for (const { key, name } of expected) {
    const artifact = docs.get(key);
    const original = baseline.get(key);
    if (!artifact || (original && JSON.stringify(original.filenames) !== JSON.stringify(artifact.filenames))) {
      throw new Error(`Cargo doctest used a different library build for ${name}`);
    }
  }
}

function processTable() {
  const ps = spawnSync('ps', ['-A', '-o', 'pid=', '-o', 'ppid=', '-o', 'pgid=', '-o', 'lstart='], {
    encoding: 'utf8', timeout: 2000, maxBuffer: 4 * 1024 * 1024, env: { ...process.env, LC_ALL: 'C' },
  });
  if (ps.status !== 0) throw new Error('Could not inspect Cargo descendants on cancellation');
  const table = new Map();
  for (const line of ps.stdout.split('\n')) {
    const match = /^\s*(\d+)\s+(\d+)\s+(\d+)\s+(.+?)\s*$/.exec(line);
    if (!match) continue;
    const [, pid, parent, group, started] = match;
    table.set(Number(pid), { parent: Number(parent), group: Number(group), started });
  }
  return table;
}

function detachedDescendants(table, roots) {
  const result = new Map();
  for (const [pid, { parent, group, started }] of table) {
    if (roots.has(group)) continue;
    for (let ancestor = parent; ancestor > 1; ancestor = table.get(ancestor)?.parent) {
      if (!roots.has(ancestor)) continue;
      result.set(pid, started);
      break;
    }
  }
  return result;
}

function sendSignal(pid, signal) {
  try { process.kill(pid, signal); }
  catch (error) { if (error.code !== 'ESRCH') throw error; }
}

export async function runCargoTargets({ cargo, cargoArgs, spawnOptions, directory, jobs, assertUnchanged, display,
  timingPath, publishTimings, docPackages, slots, onReady }) {
  const origin = performance.now();
  const elapsed = () => Math.round(performance.now() - origin);
  const active = new Set();
  const output = [];
  const cargo_targets = { jobs, matched_hints: 0, groups: [] };
  let interrupted;
  let cancellation;
  let cleanupError;
  let sequence = 0;
  function cancel(signal) {
    if (interrupted) return;
    interrupted = signal;
    if (!active.size) return;
    let detached = new Map();
    try {
      // A target can start its own session (e.g. Device shell). Resolve its
      // ancestry before signaling parents, while links are still intact.
      detached = detachedDescendants(processTable(), active);
    } catch (error) { cleanupError = error; }
    function stop(pid, signum) {
      try { sendSignal(pid, signum); } catch (error) { cleanupError ??= error; }
    }
    for (const pid of detached.keys()) stop(pid, signal);
    for (const pid of active) stop(-pid, signal);
    cancellation = new Promise(resolve => setTimeout(() => {
      for (const pid of active) stop(-pid, 'SIGKILL');
      try {
        if (detached.size) {
          const table = processTable();
          for (const [pid, started] of detached) {
            if (table.get(pid)?.started === started) stop(pid, 'SIGKILL');
          }
        }
      } catch (error) { cleanupError ??= error; }
      resolve();
    }, 500));
  }
  const onInt = () => cancel('SIGINT');
  const onTerm = () => cancel('SIGTERM');
  process.on('SIGINT', onInt);
  process.on('SIGTERM', onTerm);

  function run(executable, args, { cwd = spawnOptions.cwd, env = spawnOptions.env,
    separateStdout = false } = {}) {
    if (interrupted) return Promise.resolve({ code: null, signal: interrupted, output: '' });
    const path = resolve(directory, `cargo-${sequence++}.log`);
    const fd = openSync(path, 'wx', 0o600);
    let child;
    let stdoutFd;
    try {
      if (separateStdout) stdoutFd = openSync(path + '.stdout', 'wx', 0o600);
      child = (spawnOptions.spawn ?? spawn)(executable, args, { ...spawnOptions, cwd, env, detached: true,
        stdio: ['ignore', stdoutFd ?? fd, fd] });
    } finally {
      closeSync(fd);
      if (stdoutFd !== undefined) closeSync(stdoutFd);
    }
    if (child.pid) active.add(child.pid);
    return new Promise((fulfill, reject) => {
      let error;
      child.once('error', value => { error = value; });
      child.once('close', (code, signal) => {
        try {
          if (child.pid) {
            // The direct Cargo child has been reaped. Also terminate any
            // descendants it left in the dedicated process group. This is a
            // best-effort group signal: a reaped leader or an already-empty
            // group makes the kernel answer EPERM/ESRCH, which is not a test
            // failure and must not turn a passing target into a suite error.
            active.delete(child.pid);
            try { sendSignal(-child.pid, 'SIGKILL'); }
            catch (error) { if (error.code !== 'EPERM') cleanupError ??= error; }
          }
          const stdout = separateStdout ? readFileSync(path + '.stdout', 'utf8') : undefined;
          fulfill({ code, signal, error, stdout, output: readFileSync(path, 'utf8') });
        } catch (cause) { reject(cause); }
      });
    });
  }
  function retainTestOutput(transcript) {
    output.push(lines(transcript).filter(line => !line.startsWith('{')).join('\n'));
  }
  async function finish(receipt = {}) {
    await cancellation;
    const signal = interrupted ?? receipt.signal ?? null;
    return {
      output: output.join('\n'),
      exit_code: interrupted ? 128 + constants.signals[interrupted] : (receipt.code ?? null),
      signal, error: cleanupError ?? receipt.error, cargo_targets,
    };
  }
  try {
    const listing = await run(cargo, [...cargoArgs.filter(arg => !arg.startsWith('--message-format=')),
      '--message-format=human', '--no-run']);
    if (interrupted || listing.code !== 0) {
      display(listing.output);
      return finish(listing);
    }
    const digest = assertUnchanged?.();
    // Cargo publishes the same companion executable paths from every shard.
    // Capture a single workspace invocation, then run its tests without Cargo
    // while those paths are in use.
    const testArgs = docPackages?.length === 0 ? cargoArgs : [...cargoArgs, '--tests'];
    const discovery = await discoverCommands((...args) => run(cargo, [...testArgs, ...args]));
    if (interrupted || discovery.code !== 0 || discovery.error) {
      display(discovery.output);
      return finish(discovery);
    }
    display(discovery.output.replace(/^ *Running .*$/gm, ''));
    let groups;
    try { groups = planTargets(spawnOptions.cwd, discovery, listing.output); }
    catch (error) { return finish({ ...discovery, error }); }
    for (const { paths } of groups) for (const artifact of paths.values()) output.push(JSON.stringify(artifact));
    const metadata = await run(cargo, ['metadata', '--no-deps', '--locked', '--offline', '--format-version=1'], { separateStdout: true });
    if (metadata.output) display(metadata.output);
    if (interrupted || metadata.code !== 0) return finish(metadata);
    const workspace = JSON.parse(metadata.stdout);
    const members = new Set(workspace.workspace_members);
    const expectedDocs = workspace.packages.filter(pkg => members.has(pkg.id) &&
      (docPackages === undefined || docPackages.includes(pkg.name))).flatMap(pkg =>
      pkg.targets.filter(target => target.doctest).map(target => ({
        name: target.name.replaceAll('-', '_'), key: JSON.stringify([pkg.id, target.src_path]),
      })));
    assertUnchanged?.();
    const durations = priorDurations(timingPath, digest);
    for (const group of groups) {
      group.sources = groupSources(spawnOptions.cwd, group);
      group.estimate = durations.get(JSON.stringify([group.args, group.sources]));
      if (group.estimate === undefined && docPackages !== undefined) {
        // A scoped run may execute only part of a workspace group. Its
        // workspace span is an upper bound for scheduling, never evidence.
        const estimates = [...durations].flatMap(([key, estimate]) => {
          const [args, sources] = JSON.parse(key);
          return JSON.stringify(args) === JSON.stringify(group.args) &&
            group.sources.every(source => sources.includes(source)) ? [estimate] : [];
        });
        if (estimates.length === 1) [group.estimate] = estimates;
      }
      if (group.estimate !== undefined) cargo_targets.matched_hints++;
    }
    if (timingPath) console.log(`[test-engine] Matched prior timing for ${cargo_targets.matched_hints}/${groups.length} Cargo groups.`);
    // Two scheduling modes with distinct meanings for `jobs`:
    //   - No ANYWHERE_RUST_TARGET_WEIGHTS: `jobs` is the number of Cargo target
    //     groups that run at once. libtest thread counts are whatever the caller
    //     passed (or libtest's own default); nothing is charged or overridden.
    //   - With ANYWHERE_RUST_TARGET_WEIGHTS: `jobs` is the total budget of
    //     libtest case threads. Every group is charged its real thread count,
    //     so RUST_TEST_THREADS must be set explicitly for the unweighted groups.
    const weights = parseWeights(spawnOptions.env?.ANYWHERE_RUST_TARGET_WEIGHTS, jobs);
    const weighted = weights.size > 0;
    if (weighted) {
      const requested = Number(spawnOptions.env?.RUST_TEST_THREADS);
      if (!Number.isSafeInteger(requested) || requested < 1 || requested > jobs) {
        throw new Error(`Set RUST_TEST_THREADS to 1–${jobs} for unweighted groups when ANYWHERE_RUST_TARGET_WEIGHTS shares a budget of ${jobs}`);
      }
      const unknown = [...weights.keys()].filter(selector => !groups.some(group => group.args.join(' ') === selector));
      if (unknown.length) throw new Error(`ANYWHERE_RUST_TARGET_WEIGHTS matches no Cargo target: ${unknown.join(', ')}`);
      for (const group of groups) group.weight = weightFor(group, weights, requested);
    }
    if (cargo_targets.matched_hints) {
      const cost = group => (group.estimate ?? 0) * Math.sqrt(group.weight ?? 1);
      groups.sort((a, b) => cost(b) - cost(a));
    }
    const total = groups.reduce((n, group) => n + group.paths.size, 0);
    console.log(weighted
      ? `[test-engine] Cargo scheduled ${total} targets in ${groups.length} groups against a shared budget of ${jobs} libtest case threads; ${expectedDocs.length} doctest targets follow.`
      : `[test-engine] Cargo scheduled ${total} targets in ${groups.length} groups, up to ${jobs} at a time; ${expectedDocs.length} doctest targets follow.`);
    onReady?.();
    let failure;
    let running = 0;
    async function launch(group, envOverride, release) {
      running++;
      if (weighted) {
        available -= group.weight;
        // Ledger of case threads actually charged at this instant.
        peakCharge = Math.max(peakCharge, jobs - available);
      }
      const timing = { args: group.args, sources: group.sources, ...(weighted ? { weight: group.weight } : {}), started_ms: elapsed() };
      cargo_targets.groups.push(timing);
      let result;
      try {
        for (const { executable, args, cwd, env } of group.commands) {
          if (interrupted) break;
          const heading = `     Running unittests (${executable})\n`;
          result = await run(executable, args, {
            cwd, env: { ...env, ...envOverride }, separateStdout: true,
          });
          display(heading + (result.stdout ?? '') + '\n' + result.output);
          retainTestOutput(heading + (result.stdout ?? ''));
          if (result.error || result.code !== 0) {
            if (!result.error) result.code = 101;
            break;
          }
        }
      } catch (error) {
        result = { code: result?.code ?? null, error };
      } finally {
        timing.ended_ms ??= elapsed();
        timing.exit_code = result?.code ?? null;
        timing.signal = result?.signal ?? null;
        if (weighted) available += group.weight;
        running--;
        release?.();
        released();
      }
      if (result && (result.error || result.code !== 0) && (!failure || failure.code === 0)) failure = result;
    }
    let available = jobs;
    let peakCharge = 0;
    let wake;
    const released = () => { wake?.(); wake = undefined; };
    if (!weighted) {
      // Original semantics: a fixed pool of `jobs` workers each take one group.
      let next = 0;
      async function worker() {
        while (!interrupted && !failure && next < groups.length) {
          // `jobs` is the number of concurrent groups; no thread budget applies.
          peakCharge = Math.max(peakCharge, running + 1);
          const group = groups[next++];
          if (slots) {
            await slots.run(Number(spawnOptions.env.RUST_TEST_THREADS), () => {
              if (!interrupted && !failure) return launch(group);
            });
          } else {
            await launch(group);
          }
        }
      }
      await Promise.all(Array.from({ length: Math.min(jobs, groups.length) }, worker));
    } else {
      let next = 0;
      while (!interrupted && !failure && (next < groups.length || running)) {
        // Start every group that fits; a heavier group waits for enough budget
        // instead of blocking lighter ones behind it.
        let progressed = true;
        while (progressed && !interrupted && !failure) {
          progressed = false;
          for (let i = next; i < groups.length; i++) {
            if (groups[i].weight <= available) {
              const release = slots?.tryTake(groups[i].weight);
              if (slots && !release) continue;
              const [group] = groups.splice(i, 1);
              void launch(group, { RUST_TEST_THREADS: String(group.weight) }, release);
              progressed = true;
              break;
            }
          }
          next = 0;
        }
        if (slots && (running || groups.length)) await slots.whenReleased();
        else if (running && !interrupted && !failure) await new Promise(fulfill => { wake = fulfill; });
      }
      while (running) await new Promise(fulfill => { wake = fulfill; });
    }
    cargo_targets.peak_charge = peakCharge;
    // Publish observed spans even after a failure: a failed group is recorded
    // with its exit code, and every reader ignores those entries.
    if (publishTimings) {
      try {
        publishTimings({ platform: process.platform, arch: process.arch,
          // The input digest the run was checked against, so a history reader can tell
          // two runs of different inputs apart (and skip a failed one's neighbours).
          ...(digest && { digest }),
          groups: cargo_targets.groups.filter(group => group.started_ms !== undefined) });
      } catch (error) { cleanupError ??= error; }
    }
    if (interrupted || failure) return finish(failure);
    if (!expectedDocs.length) return finish({ code: 0 });
    const docThreads = spawnOptions.env?.RUST_TEST_THREADS;
    const docArgs = docThreads ? ['--', `--test-threads=${docThreads}`] : [];
    const runDocs = () => run(cargo, [...cargoArgs, '--doc', ...docArgs]);
    const docs = slots ? await slots.run(Number(docThreads), runDocs) : await runDocs();
    display(docs.output);
    if (!interrupted && docs.code === 0) {
      try { verifyDoctests(expectedDocs, discovery.output, docs.output); }
      catch (error) { return finish({ ...docs, error }); }
    }
    retainTestOutput(docs.output);
    return finish(docs);
  } catch (error) {
    return finish({ error });
  } finally {
    await cancellation;
    process.off('SIGINT', onInt);
    process.off('SIGTERM', onTerm);
  }
}
