import { availableParallelism } from 'node:os';
import { parseWeights } from '../.agents/skills/develop-harness/scripts/parallel-rust-tests.mjs';

export function rustTestBudget(cpuCount = availableParallelism()) {
  return Math.max(1, Math.floor(cpuCount * 4 / 5));
}

/** Shared by overlapping Node files and Cargo test groups. A slot remains
 * charged until the child exits. */
export function testSlots(limit) {
  let used = 0;
  let peak = 0;
  let changed = Promise.withResolvers();
  function tryTake(count) {
    if (used + count > limit) return null;
    used += count;
    peak = Math.max(peak, used);
    return () => {
      used -= count;
      changed.resolve();
      changed = Promise.withResolvers();
    };
  }
  return {
    tryTake,
    whenReleased: () => changed.promise,
    get peak() { return peak; },
    async run(count, run) {
      let release;
      while (!(release = tryTake(count))) await changed.promise;
      try { return await run(); }
      finally { release(); }
    },
  };
}

export function rustTestScheduling(env, cpuCount = availableParallelism(), platform = process.platform, reservedThreads = 0) {
  const budget = Math.max(1, rustTestBudget(cpuCount) - reservedThreads);
  const windows = platform === 'win32';
  const maxJobs = windows ? 1 : budget;
  const weightSpec = env.ANYWHERE_RUST_TARGET_WEIGHTS;
  const weighted = parseWeights(weightSpec, maxJobs).size > 0;
  const read = (key, fallback, limit) => {
    const value = env[key] ?? String(fallback);
    if (!/^[1-9]\d*$/.test(value) || Number(value) > limit) {
      throw new Error(`${key} must be an integer from 1 to ${limit}`);
    }
    return Number(value);
  };
  // The target runner uses POSIX process groups. Windows uses libtest threads in a single Cargo target.
  const defaultThreads = windows ? budget : 1;
  const requestedThreads = read('RUST_TEST_THREADS', defaultThreads, budget);
  const defaultJobs = weighted ? maxJobs : Math.min(maxJobs, Math.floor(budget / requestedThreads));
  const jobs = read('ANYWHERE_RUST_TARGET_JOBS', defaultJobs, maxJobs);
  const threadLimit = weighted ? jobs : Math.floor(budget / jobs);
  const threads = env.RUST_TEST_THREADS === undefined ? Math.min(defaultThreads, threadLimit) : requestedThreads;
  if (threads > threadLimit) {
    const layout = weighted ? `${jobs} shared case threads` : `${jobs} target groups on a ${budget}-thread budget`;
    throw new Error(`RUST_TEST_THREADS=${threads} exceeds the per-target limit of ${threadLimit} with ${layout}; lower RUST_TEST_THREADS or change ANYWHERE_RUST_TARGET_JOBS`);
  }
  if (weighted) parseWeights(weightSpec, jobs);
  return { budget, jobs, threads, weighted };
}

/** Case threads for slow Cargo targets with independent temporary roots,
 * listeners and test processes. Each active target charges its weight to the
 * shared Rust budget. Other targets start one case at a time. */
export const isolatedHeavyGroups = new Map([
  ['--test bash_device_process', 4],
  ['--lib', 2],
  // 18 cases (17 under delivery_scenarios/ plus one in the shared fixture
  // tests/support/delivery_engine.rs), each with its own Engine process,
  // temporary root and port 0, so four may run at once. Two of them wait for
  // the pump's fault report, a period the fixture now shortens (it used to be
  // the production 30 s, which made this target 75 s long); with two threads
  // the other sixteen drained early and left the slots idle.
  ['--test delivery_scenarios', 4],
  ['--test dispatch_subagent', 3],
  ['--test local_ipc', 3],
  ['--bin anywhere-engine', 3],
  ['--test execution', 2],
  ['--test product_mcp_http', 2],
  ['--test cross_product_mutation', 2],
  ['--test device_approval', 2],
  ['--test background_process_abandon', 2],
]);

/** The curated plan, or '' when the caller already stated its own scheduling.
 * An explicit ANYWHERE_RUST_TARGET_JOBS or RUST_TEST_THREADS is a manual
 * choice, and the derived plan must not quietly replace it.
 *
 * Windows runs one Cargo target at a time (`maxJobs` is 1 there, see
 * `rustTestScheduling`), so no weight can be charged: every weight is ≥ 1 and
 * the parser rejects anything above `maxJobs`. Returning '' keeps the HEAD
 * layout `{jobs: 1, threads: budget}` instead of exiting on a weight that can
 * never be scheduled. The same holds for any host whose budget is one. */
export function curatedTargetWeights(env, budget = rustTestBudget(), platform = process.platform) {
  if (platform === 'win32' || budget < 2) return '';
  if (env.ANYWHERE_RUST_TARGET_WEIGHTS !== undefined || env.ANYWHERE_RUST_TARGET_JOBS !== undefined ||
    env.RUST_TEST_THREADS !== undefined) return '';
  // A weight above the budget is clamped to it, never dropped: the parser
  // rejects a weight above the budget, so dropping was what kept the plan
  // parseable, and it took the slowest targets' entry away on the machines with
  // the fewest slots. Be plain about what clamping buys there: the entry
  // survives and the plan parses, but at a budget of 2 or 3 every weight clamps
  // to the budget itself, so the weights no longer tell the targets apart and
  // one heavy target runs at a time. That is the most a budget that small can
  // express; the isolation note each weight documents still holds.
  return [...isolatedHeavyGroups]
    .map(([selector, weight]) => `${selector}=${Math.min(weight, budget)}`).join(';');
}

/** Resolve a Node stage's declared process partition into the shards it runs, from what this
 * checkout selected. Pure: the caller expands every pattern, this only partitions.
 *
 * `serial` and `shards` are the declared shards in order, each the files its patterns
 * matched — a `Set` or an array. The serial shards are resolved first, as the stage declares
 * them: a file one of them claims is taken out of every concurrent shard. A shard that
 * matched nothing here (an older tree, or a fixture that still ships one file) is dropped,
 * and a file is claimed by the first shard that lists it. With `remainder`, every selected
 * file no shard claimed joins one last group.
 *
 * Returns `{ concurrent, serial, rest }`. Their union is exactly the selected files when the
 * declaration covers them, which the runner checks again against the real selection.
 *
 * A shard may be given as a `Set`. It must be spread into an array before it is flattened:
 * `flatMap` flattens arrays, not Sets, so a shard left as a Set resolves to no file at all and
 * claims nothing — every file then falls to the remainder and runs in one process. */
export function partitionNodeStage({ selected, shards = [], serial = [], remainder = false }) {
  const isSelected = new Set(selected);
  const claimed = new Set();
  // Each shard is resolved and claimed before the next is read, so a file two shards list
  // belongs to the first alone.
  const resolve = declared => declared.flatMap(shard => {
    const files = [...new Set([...shard])].filter(file => isSelected.has(file) && !claimed.has(file));
    for (const file of files) claimed.add(file);
    return files.length ? [files] : [];
  });
  const serialShards = resolve(serial);
  const concurrent = resolve(shards);
  const rest = remainder ? [...new Set(selected)].filter(file => !claimed.has(file)) : [];
  return { concurrent, serial: serialShards, rest };
}
