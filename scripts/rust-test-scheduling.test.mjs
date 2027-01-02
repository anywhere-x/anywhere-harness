import assert from 'node:assert/strict';
import { basename } from 'node:path';
import test from 'node:test';
import { parseWeights } from '../.agents/skills/develop-harness/scripts/parallel-rust-tests.mjs';
import { curatedTargetWeights, isolatedHeavyGroups, lptShards, partitionNodeStage, rustTestBudget, rustTestScheduling, testSlots } from './rust-test-scheduling.mjs';

test('the default Rust schedule uses 80% of available CPUs with no overrides', () => {
  for (const [cpus, platform, budget] of [[15, 'darwin', 12], [4, 'linux', 3], [64, 'linux', 51], [1, 'linux', 1]]) {
    assert.deepEqual(rustTestScheduling({}, cpus, platform), {
      budget, jobs: budget, threads: 1, weighted: false,
    });
  }
});

test('manual scheduling counts every libtest thread across active targets', () => {
  const override = { ANYWHERE_RUST_TARGET_JOBS: '4', RUST_TEST_THREADS: '3' };
  assert.equal(rustTestScheduling(override, 15, 'darwin').jobs, 4);
  assert.throws(() => rustTestScheduling({ ...override, RUST_TEST_THREADS: '4' }, 15, 'darwin'), /exceeds/);
  assert.throws(() => rustTestScheduling({ RUST_TEST_THREADS: 'NaN' }, 15, 'darwin'), /RUST_TEST_THREADS/);
});

test('weighted target scheduling uses one shared case budget', () => {
  const weighted = { ANYWHERE_RUST_TARGET_WEIGHTS: '--bin anywhere-engine=4' };
  assert.deepEqual(rustTestScheduling(weighted, 15, 'darwin'), {
    budget: 12, jobs: 12, threads: 1, weighted: true,
  });
  assert.throws(() => rustTestScheduling({ ...weighted, RUST_TEST_THREADS: '5', ANYWHERE_RUST_TARGET_JOBS: '4' }, 15, 'darwin'), /exceeds/);
});

test('empty weight entries leave the unweighted schedule in effect', () => {
  assert.deepEqual(rustTestScheduling({ ANYWHERE_RUST_TARGET_WEIGHTS: ' ; ; ' }, 15, 'darwin'),
    rustTestScheduling({}, 15, 'darwin'));
});

test('explicit target or case thread limits still apply', () => {
  assert.deepEqual(rustTestScheduling({ ANYWHERE_RUST_TARGET_JOBS: '1' }, 15, 'darwin'), {
    budget: 12, jobs: 1, threads: 1, weighted: false,
  });
  assert.deepEqual(rustTestScheduling({ RUST_TEST_THREADS: '2' }, 15, 'darwin'), {
    budget: 12, jobs: 6, threads: 2, weighted: false,
  });
});

test('Windows uses the same CPU budget for case threads within each Cargo target', () => {
  assert.deepEqual(rustTestScheduling({}, 15, 'win32'), {
    budget: 12, jobs: 1, threads: 12, weighted: false,
  });
  assert.throws(() => rustTestScheduling({ ANYWHERE_RUST_TARGET_JOBS: '2' }, 15, 'win32'), /ANYWHERE_RUST_TARGET_JOBS/);
});

test('the curated plan is empty on Windows and on a one-job budget', () => {
  // Windows runs one Cargo target at a time, so a weight of 2–3 can never be
  // charged: the parser rejects it and the suite used to exit 2. The plan must
  // stay empty there, leaving HEAD's {jobs: 1, threads: budget} in effect.
  for (const cpus of [1, 4, 15, 64]) {
    assert.equal(curatedTargetWeights({}, rustTestBudget(cpus), 'win32'), '');
    assert.deepEqual(rustTestScheduling({}, cpus, 'win32'), {
      budget: rustTestBudget(cpus), jobs: 1, threads: rustTestBudget(cpus), weighted: false,
    });
  }
  assert.equal(curatedTargetWeights({}, 1, 'linux'), '');
  // POSIX keeps the curated plan, and it parses against the same budget.
  const plan = curatedTargetWeights({}, 12, 'darwin');
  assert.ok(plan.length > 0);
  assert.deepEqual(rustTestScheduling({ ANYWHERE_RUST_TARGET_WEIGHTS: plan }, 15, 'darwin').weighted, true);
  for (const [selector] of isolatedHeavyGroups) assert.ok(plan.includes(selector + '='));
});

test('delivery_scenarios runs three isolated case threads and the plan still fits the budget', () => {
  // Its 18 cases each own an Engine process, a temporary root and port 0, so
  // they are independent. Two of them wait for the pump's fault report, a
  // period the fixture now shortens, and that made the target short (6.0 s
  // measured). Weight 4 needs four contiguous free slots, so the target started
  // last and finished the window; weight 3 is the most that still runs all 18
  // cases without queuing (18 / 3 = 6 whole rounds).
  assert.equal(isolatedHeavyGroups.get('--test delivery_scenarios'), 3);
  // The "no case queues" claim: the case count divides by the weight.
  assert.equal(18 % isolatedHeavyGroups.get('--test delivery_scenarios'), 0);
  // A weight of 4 would leave two cases queued behind a finished thread.
  assert.notEqual(18 % 4, 0);
  const plan = curatedTargetWeights({}, 12, 'darwin');
  assert.ok(plan.split(';').includes('--test delivery_scenarios=3'));
  // A weight above the budget cannot be charged in full, but the target must not
  // lose its scheduling note on a small machine: it is clamped to the budget,
  // not dropped. Dropping it sent the slowest targets back to one case at a
  // time exactly where there are the fewest slots to spare.
  const clamp = (budget) => Object.fromEntries(curatedTargetWeights({}, budget, 'linux').split(';')
    .filter(Boolean).map(entry => entry.split('=')));
  assert.equal(clamp(3)['--test bash_device_process'], '3');
  assert.equal(clamp(2)['--test delivery_scenarios'], '2');
  // Weights within the budget are unchanged, and every entry is still parseable
  // against that budget (the parser rejects anything above it).
  assert.equal(clamp(3)['--test delivery_scenarios'], '3');
  assert.equal(clamp(3)['--test dispatch_subagent'], '3');
  assert.equal(clamp(3)['--lib'], '2');
  assert.equal(clamp(3)['--test execution'], '2');
  const heavy = isolatedHeavyGroups.size;
  for (const budget of [2, 3, 4, 5, 9, 12]) {
    const entries = curatedTargetWeights({}, budget, 'linux');
    assert.equal(entries.split(';').filter(Boolean).length, heavy, `budget ${budget}: every heavy target keeps its entry`);
    assert.doesNotThrow(() => parseWeights(entries, budget), `budget ${budget}: the plan parses`);
  }
});

test('Node and Rust reclaim slots from the same 80 percent limit', async () => {
  const slots = testSlots(rustTestBudget(15));
  const releaseRust = slots.tryTake(9);
  const releaseHttp = slots.tryTake(3);
  assert.ok(releaseRust && releaseHttp);
  assert.equal(slots.tryTake(1), null);
  let started = false;
  const waiting = slots.run(3, () => { started = true; });
  assert.equal(started, false);
  releaseHttp();
  await waiting;
  assert.equal(started, true);
  assert.equal(slots.peak, 12);
  releaseRust();
});

test('a two-shard Node stage splits by longest-first on the previous run\u0027s case counts', () => {
  // The parity split this replaces, measured on `18368af`: 165 cases in one
  // child and 214 in the other, so the second child carried the stage alone
  // for the difference. Case count is the weight because the result file
  // records each file\u0027s cases and not its duration.
  const files = ['a', 'b', 'c', 'd', 'e', 'f'];
  const weights = { a: 49, b: 45, c: 44, d: 29, e: 28, f: 24 };
  const shards = lptShards(files, weights, 2);
  const load = shard => shard.reduce((sum, file) => sum + weights[file], 0);
  // By hand: a→0 (49), b→1 (45), c→1 (89), d→0 (78), e→0 (106), f→1 (113). The
  // total is 219, and no subset sums to 110 or 109, so 7 is the smallest gap.
  assert.deepEqual(shards, [['b', 'c', 'f'], ['a', 'd', 'e']]);
  assert.deepEqual(shards.map(load), [113, 106]);
  // Heaviest shard first, which is the order `runNodeTests` asks for.
  assert.ok(load(shards[0]) >= load(shards[1]));
  // Exactly once, every file, nothing invented.
  assert.deepEqual(shards.flat().sort(), files);
  assert.equal(new Set(shards.flat()).size, files.length);
  // The same input gives the same split, whatever order it arrives in.
  assert.deepEqual(lptShards([...files].reverse(), weights, 2), shards);
  // The input is not reordered by the sort.
  assert.deepEqual(files, ['a', 'b', 'c', 'd', 'e', 'f']);
  // A weight of 0 is a real count (a file whose run collected no case); the
  // split still covers it and does not fall back.
  assert.deepEqual(lptShards(files, { ...weights, f: 0 }, 2).flat().sort(), files);
});

test('the longest-first split declines when the history is incomplete, so the caller keeps its parity split', () => {
  const files = ['a', 'b'];
  // No history at all: a first run, or a result file that could not be read.
  assert.equal(lptShards(files, {}, 2), null);
  assert.equal(lptShards(files, undefined, 2), null);
  // One file the history does not know: a new test file. Balancing the rest
  // would be a split made on half a picture, so it declines as a whole.
  assert.equal(lptShards(files, { a: 10 }, 2), null);
  // A count that is not a natural number is not a case count.
  for (const bad of [-1, 1.5, NaN, '10', null]) {
    assert.equal(lptShards(files, { a: 10, b: bad }, 2), null, String(bad));
  }
  // Fewer files than shards leaves a shard empty; the caller drops it.
  assert.deepEqual(lptShards(['a'], { a: 3 }, 2), [['a'], []]);
  assert.throws(() => lptShards(files, { a: 1, b: 1 }, 0), /positive shard count/);
});

// Two ordinary lanes and one serial media chain cover the fixed-MCP files.
const fixedMcp = name => `packages/engine/crates/engine-server/tests/fixed_http_mcp_reverse_${name}.test.mjs`;
const laneA = fixedMcp('lane_a'), laneB = fixedMcp('lane_b');
const mediaWs = fixedMcp('media_ws'), mediaHttp = fixedMcp('media_http'), mediaRevoked = fixedMcp('media_revoked');
const loopback = 'packages/engine/crates/device-executor/tests/http_mcp_loopback.test.mjs';
const fixedMcpDeclaration = {
  shards: [[laneA, loopback], [laneB, mediaRevoked]],
  serial: [[mediaWs], [mediaHttp]],
  remainder: true,
};

test('a Node stage partitions its six files into two parallel lanes and a two-link serial chain', () => {
  const selected = [loopback, mediaRevoked, laneB, mediaHttp, laneA, mediaWs];
  const { concurrent, serial, rest } = partitionNodeStage({ selected, ...fixedMcpDeclaration });
  assert.deepEqual(concurrent, [[laneA, loopback], [laneB, mediaRevoked]]);
  assert.deepEqual(serial, [[mediaWs], [mediaHttp]]);
  assert.deepEqual(rest, []);
  // Exactly once, all six: nothing runs twice and nothing vanishes.
  const all = [...concurrent, ...serial, rest].flat();
  assert.deepEqual([...all].sort(), [...selected].sort());
  assert.equal(new Set(all).size, all.length);
});

test('a shard given as a Set still claims its files', () => {
  // The regression this locks: `flatMap` flattens arrays, not Sets. A shard left as a Set
  // resolved to no file, claimed nothing, and every file fell into the remainder — the whole
  // stage back in one process, with the lanes and the serial chain silently gone.
  const selected = [laneA, laneB, mediaWs];
  const asSets = partitionNodeStage({
    selected,
    shards: [new Set([laneA]), new Set([laneB])],
    serial: [new Set([mediaWs])],
    remainder: true,
  });
  assert.deepEqual(asSets, { concurrent: [[laneA], [laneB]], serial: [[mediaWs]], rest: [] });
  // Mixed Set and array inputs resolve the same way.
  const mixed = partitionNodeStage({
    selected, shards: [new Set([laneA]), [laneB]], serial: [[mediaWs]], remainder: true,
  });
  assert.deepEqual(mixed, asSets);
});

test('a declared shard that selected nothing here is dropped and its files fall to the remainder', () => {
  // An older tree ships one file for the whole fixture: no lane or media file was selected.
  const single = 'packages/engine/crates/engine-server/tests/fixed_http_mcp_reverse.test.mjs';
  const { concurrent, serial, rest } = partitionNodeStage({ selected: [single, loopback], ...fixedMcpDeclaration });
  assert.deepEqual(concurrent, [[loopback]]);
  assert.deepEqual(serial, []);
  assert.deepEqual(rest, [single]);
  // Without a remainder the uncovered files are simply not in any shard; the runner's
  // exactly-once check is what turns that into an error.
  const strict = partitionNodeStage({ selected: [single], shards: [[laneA]], serial: [], remainder: false });
  assert.deepEqual(strict, { concurrent: [], serial: [], rest: [] });
});

test('a file claimed by a serial shard is taken out of the concurrent shards', () => {
  // The serial shards are resolved first, so a payload shard never also runs as a lane.
  const { concurrent, serial, rest } = partitionNodeStage({
    selected: [laneA, mediaWs],
    shards: [[laneA, mediaWs]],
    serial: [[mediaWs]],
    remainder: true,
  });
  assert.deepEqual(concurrent, [[laneA]]);
  assert.deepEqual(serial, [[mediaWs]]);
  assert.deepEqual(rest, []);
  // A file two shards list is claimed by the first one only.
  const twice = partitionNodeStage({ selected: [laneA], shards: [[laneA], [laneA]], remainder: true });
  assert.deepEqual(twice, { concurrent: [[laneA]], serial: [], rest: [] });
});

test('the Node stage partition is pure: it reads no files and changes nothing it is given', () => {
  const selected = Object.freeze([laneA, laneB]);
  const shard = new Set([laneA]);
  const before = [...shard];
  const { concurrent, serial, rest } = partitionNodeStage({ selected, shards: [shard, [laneB]], serial: [], remainder: true });
  assert.deepEqual(concurrent, [[laneA], [laneB]]);
  assert.deepEqual(serial, []);
  assert.deepEqual(rest, []);
  assert.deepEqual([...shard], before, 'the caller’s shard is not consumed');
  assert.deepEqual(selected, [laneA, laneB], 'the caller’s selection is not changed');
});

// The same partition through real globs over this checkout, the way scripts/test-engine.mjs
// expands a stage: each declared shard's patterns are matched against the tree, then handed
// to `partitionNodeStage`. This covers the expansion the pure function leaves to the caller.
// It never skips: a skipped case fails the suite's evidence. On a checkout without the
// sharded layout it locks the other side of the same rule instead.
test('the fixed-MCP stage as this checkout ships it partitions into two lanes and a serial chain', async () => {
  const { globSync } = await import('node:fs');
  const { resolve } = await import('node:path');
  const root = resolve(import.meta.dirname, '..');
  const server = 'packages/engine/crates/engine-server/tests';
  const device = 'packages/engine/crates/device-executor/tests';
  const tests = [`${server}/fixed_http_mcp_reverse*.test.mjs`, `${device}/http_mcp_loopback.test.mjs`];
  const groups = [
    [`${server}/fixed_http_mcp_reverse_lane_a.test.mjs`, `${device}/http_mcp_loopback.test.mjs`],
    [`${server}/fixed_http_mcp_reverse_lane_b.test.mjs`, `${server}/fixed_http_mcp_reverse_media_revoked.test.mjs`],
    '*',
  ];
  const serial = [
    [`${server}/fixed_http_mcp_reverse_media_ws.test.mjs`],
    [`${server}/fixed_http_mcp_reverse_media_http.test.mjs`],
  ];
  // What scripts/test-engine.mjs `shardMatches` does: expand, resolve, deduplicate.
  const expand = patterns => [...new Set([patterns].flat().flatMap(entry => globSync(entry, { cwd: root })).map(file => resolve(root, file)))];
  const selected = expand(tests);
  const { concurrent, serial: chain, rest } = partitionNodeStage({
    selected, shards: groups.filter(group => group !== '*').map(expand), serial: serial.map(expand), remainder: groups.includes('*'),
  });
    const name = file => basename(file);
  // In every layout the selection is covered exactly once.
  const all = [...concurrent, ...chain, rest].flat();
  assert.equal(new Set(all).size, selected.length, 'every selected file exactly once');
  assert.deepEqual([...all].sort(), [...selected].sort());
  const sharded = selected.some(file => name(file) === 'fixed_http_mcp_reverse_lane_a.test.mjs');
  if (sharded) {
    assert.deepEqual(concurrent.map(shard => shard.map(name)), [
      ['fixed_http_mcp_reverse_lane_a.test.mjs', 'http_mcp_loopback.test.mjs'],
      ['fixed_http_mcp_reverse_lane_b.test.mjs', 'fixed_http_mcp_reverse_media_revoked.test.mjs'],
    ]);
    assert.deepEqual(rest, []);
    assert.deepEqual(chain.map(shard => shard.map(name)), [
      ['fixed_http_mcp_reverse_media_ws.test.mjs'],
      ['fixed_http_mcp_reverse_media_http.test.mjs'],
    ]);
  } else {
    // A checkout that still ships the one file: no lane or media shard matched, so the file
    // runs in the remainder and no shard is invented for it.
    const single = selected.filter(file => name(file).startsWith('fixed_http_mcp_reverse'));
    assert.deepEqual(concurrent.map(shard => shard.map(name)), [['http_mcp_loopback.test.mjs']]);
    assert.deepEqual(chain, []);
    assert.deepEqual(single.map(name), ['fixed_http_mcp_reverse.test.mjs']);
    assert.ok(single.every(file => rest.includes(file)), 'the one file runs in the remainder');
  }
});
