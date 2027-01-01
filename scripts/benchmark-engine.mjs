import { runClosedLoop, sustainedWindows } from './benchmark-engine-sustained.mjs';
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { mkdtemp, realpath, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { parseArgs } from 'node:util';

import {
  AGENT, BenchmarkError, FixtureCommandError, REQUEST_HEADER, SESSION_ID, binarySettings, counterDelta, createProduct, externalFixtures,
  fixtureSettings, sqliteFixtures, nodeResources, pinBinary, startEngine, startMockWorker, startResourceSampler, traceKey,
} from './benchmark-engine-fixture.mjs';
import { mysqlStatementDelta, storeTimingIssue, summarizeBatchShape, summarizeLeaseReadCounts, summarizeMysqlStatementCounts, summarizeSqlSamples, validateLeaseReadCounts, validateSqlSamples } from './benchmark-engine-sql.mjs';
import {
  COORDINATION_PROMPT, COORDINATION_TOOLS, coordinationConfig, validateCoordinationJournal, validateCoordinationMock,
  PARENT_TOOLS, WORKFLOW_PROMPT, environmentInput, expectedEnvironment, matchesEnvironmentNotice,
  summarizeWorkflowAttempts, summarizeWorkflowHandoff, validateWorkflowFile, validateWorkflowHandoff,
  summarizeWorkflowModelCalls, validateWorkflowJournal, validateWorkflowMock, workflowConfig,
} from './benchmark-engine-workflow.mjs';

import {
  defaultStepCount, deviceIndex, groupMetrics, matrixLevels, mixedTools, sharedDevices, statementTotals, stepCounters, stepScenario,
  validateStepCalls, validateStepFile, validateSteps,
} from './benchmark-engine-matrix.mjs';

const SCENARIO = 'one-run-basic';
const MODEL = 'benchmark-responses-v1';
// Keep the catalogue fixed at one definition. The mock replies with text,
// and the journal validator checks that no tool was called.
const TOOL_ALLOWLIST = ['Read'];
export const PROMPT = 'anywhere-engine-benchmark-v1 fixed input.';
const ANSWER = 'Hello, how can I help you?';
const REASONING = 'The user just said hello. Answer directly.';
// Release gate: end-to-end p95 of the stress level over the 2-way baseline, per SSE mode.
// End-to-end runs from the client sending the message until a read-only observer sees the
// durable terminal state, model and tool waits included. The engine-only ratio (external
// waits subtracted) is still computed and reported as a diagnostic, never judged.
const comparisonLimit = 1.20;
const comparisonLimits = { 32: 1.10, 120: comparisonLimit };
const publicErrorCodes = new Set([
  'DEVICE_UNAVAILABLE', 'UNAUTHORIZED', 'FORBIDDEN', 'INVALID_ARGUMENT', 'INVALID_CONFIG',
  'REQUEST_CONFLICT', 'SESSION_ARCHIVED', 'AGENT_NOT_FOUND',
  'SESSION_NOT_FOUND', 'ENGINE_UNAVAILABLE', 'NOT_FOUND',
]);

export function benchmarkRunConfig(baseUrl, requestId) {
  return {
    agent: { name: 'assistant', tools: TOOL_ALLOWLIST, model_policy: { model_id: MODEL } },
    permission: { preset: 'workspace_default' },
    models: [{
      id: MODEL,
      provider: 'openai-responses',
      name: MODEL,
      base_url: baseUrl,
      max_retries: 0,
      extra_headers: { 'x-mock-scenario': SCENARIO, [REQUEST_HEADER]: requestId },
    }],
  };
}

export function publicErrorCode(value) {
  const code = typeof value?.error === 'string' ? value.error : value?.error?.code;
  return publicErrorCodes.has(code) ? code : null;
}

const help = `Usage: node scripts/benchmark-engine.mjs --backend postgres|mysql|sqlite [options]

Run two loads (2 and 120 sessions), each without SSE and with one ready SSE
subscription per session. The same cluster-mode engine PID and real Responses
Mock serve all loads. Output is JSON. Exit 0 means both measured ratios pass,
1 means measured failure, and 2 means evidence is incomplete.

The judged ratio is end-to-end: client send until a read-only SQL observer sees
the durable terminal state, model and tool waits included. 120-way p95 must be
at most 1.20x the 2-way p95; 32-way (in a staircase) at most 1.10x. The
engine-only ratio with external waits subtracted is reported as engine_ratio
for diagnosis and is never the gate.

A comparison's "missing" lists only acceptance evidence and blocks the ratio:
complete waves, proven concurrency, complete client-observed latency, one node,
and an unchanged node allocation. "engine_missing" (gaps or a malformed line in
the engine trace) and "diagnostic_missing" (incomplete --sample-* output) are
reported and blank engine_ratio, but never block the end-to-end verdict. One
node is proven by this run starting a single engine on a fixed endpoint; a
trace that observed two distinct node_ids contradicts that and blocks.

"release_evidence.complete" says whether a pass may be read as a release pass:
the workflow load at about 1000 ms per model round, with 32 and 120 each passing
its limit in both SSE modes. "status" keeps its meaning for every workload and
CLI, so diagnostic runs still exit 0 when their measurements are complete.

On the allocated benchmark host set these variables before launching:
  ANYWHERE_BENCH_ISOLATED=1         Disposable, exclusive SQL + Redis fixtures
  ANYWHERE_BENCH_ENGINE_BIN         Absolute path to the verified current cloud binary
  ANYWHERE_BENCH_ENGINE_SHA256      SHA-256 from verification of that build
  ANYWHERE_BENCH_ENGINE_BUILD       Verified source/build identifier
  ANYWHERE_BENCH_POSTGRES_URL       postgres://user:pass@127.0.0.1:PORT/bench_DB
  ANYWHERE_BENCH_MYSQL_URL          mysql://user:pass@127.0.0.1:PORT/bench_DB
  ANYWHERE_BENCH_REDIS_URL          redis://:pass@127.0.0.1:PORT/DB (empty; omit :pass@ if unused)

Set only the SQL URL for the selected backend. Use lowercase bench_* database
names and the corresponding psql or mysql CLI plus redis-cli. The driver
creates and drops a new SQL schema/database. The fixture owner disposes of Redis.
The engine child inherits this host's OS CPU and memory allocation. Reserve the
same allocation for all four cells. The Mock runs in a separate Node process.

  --scale-out            Workflow or coordination. Compare one session on one node to 400 on
                         three nodes. Fixed 1000 ms Mock. Both SSE modes must
                         meet 1.20x p95 with verified workflow and peak overlap.
  --baseline-waves N     Default 30; 60 baseline samples per SSE mode
  --sustain-seconds N    With --workload coordination --scale-out, replace each SQL-observed
                         terminal with a fresh session for 30 to 180 seconds per SSE mode.
                         One continuous run per mode. Session replenishment counts as load.
  --stress-waves N       Default 3 per level and SSE mode
  --warmup-waves N       Default 1 per level and SSE mode, run before the measured
                         waves and excluded from every statistic. The first waves
                         otherwise pay cold start-up, which with 8-16 baseline
                         samples sets the baseline p95 directly. 0 disables.
  --concurrency-staircase 2,16,32
                         Run these levels in ascending order. Exit 0 means
                         all diagnostic waves have valid measurements. A
                         staircase that includes 32 or 120 also judges those
                         levels against their limits; other levels are
                         diagnostic only.
  --mock-delay-ms N      Default 500 per model HTTP call (1000 for steps).
                         With steps and 0, instant_diagnostic reports overlap
                         from first to last model call per session. This never
                         replaces the HTTP concurrency gate or its exit code.
  --workload steps       Mixed parent/child flow, shared pool of 100 HTTP Devices.
                         Diagnostic only. Defaults to 1,10,100,200,400 in both modes,
                         one wave each, no warmup, 1000 ms Mock, max-active-runs 512.
                         Override with a staircase starting at 1 (maximum 400).
                         Requires the verified Device binary/hash. For PG run via
                         benchmark-engine-local.mjs with pg_stat_statements installed.
                         SQLite uses an isolated file and in-process bus; build the
                         engine with database-contract-tests to count statements.
  --steps-per-session N  Total model rounds, including two for the child: 10 (default)
                         for diagnosis, 20 for confirmation. Only with --workload steps.
  --concurrency N        Single diagnostic level (1..400) in both subscription modes,
                         no baseline or ratio. Replaces the steps staircase.
  --workload coordination
                         No Device. Read the child directory, dispatch a review,
                         wait for it and read the directory again. Six Mock calls.
                         Requires --scale-out.
  --workload workflow    Write, delegate, wait for the child to read and
                         return, then finish the original parent Run.
                         Each wave starts distinct HTTP Device processes before timing.
                         Requires ANYWHERE_BENCH_DEVICE_BIN and
                         ANYWHERE_BENCH_DEVICE_SHA256 for the file Device.
  --min-pool-size N      Default 1; connections opened at readiness
  --pool-size N          Default 16; upper cap for the same business pool
  --max-active-runs N    Default 256 (range 1..512); the engine's
                         server.max_active_runs. In-flight Run advancement tasks
                         per node. A Run holds its slot while it waits, so the
                         workflow workload needs about 2 x concurrency.
  --secret-slots N       Default 8 (range 1..32); the engine's
                         server.secret_preparation_slots. Configurations
                         decrypted and resealed at once at the session entry.
  --timeout-ms N         Default 90000; per-wave terminal budget
  --sample-sql-pool      Add read-only DB-side activity samples for diagnosis
  --sample-store-phases  Measure checkout, connection hold and transaction phases
  --sample-mysql-statements
                         Read normalized MySQL statement counters at wave boundaries

Engine timing requires feature database-contract-tests and ENGINE_BENCH_V1.
The driver enables the test trace in its engine child. Timing is integer
nanoseconds on one process-monotonic clock, from HTTP entry before auth/SQL
through successful terminal COMMIT, with complete external network waits.
The trace joins to fixture identity via SHA-256 of JSON string arrays.
An unavailable measurement is reported as null.
`;

function check(condition, message) {
  if (!condition) throw new BenchmarkError(message);
}

function options(argv) {
  let values;
  try {
    ({ values } = parseArgs({ args: argv, options: Object.fromEntries([
      ['help', { type: 'boolean' }],
      ['scale-out', { type: 'boolean' }],
      ['sample-sql-pool', { type: 'boolean', default: false }],
      ['sample-store-phases', { type: 'boolean', default: false }],
      ['sample-mysql-statements', { type: 'boolean', default: false }],
      ...['sustain-seconds', 'backend', 'baseline-waves', 'stress-waves', 'mock-delay-ms', 'pool-size',
        'min-pool-size', 'timeout-ms', 'concurrency-staircase', 'workload', 'warmup-waves',
        'max-active-runs', 'secret-slots', 'steps-per-session', 'concurrency'].map(key => [key, { type: 'string' }]),
    ]) }));
  } catch { throw new BenchmarkError('invalid benchmark arguments (see --help)'); }
  if (values.help) return null;
  function integer(key, fallback, min, max) {
    const raw = values[key] ?? String(fallback), value = Number(raw);
    check(/^\d+$/.test(raw) && Number.isSafeInteger(value) && value >= min && value <= max, `invalid --${key}`);
    return value;
  }
  const steps = values.workload === 'steps';
  const scaleOut = values['scale-out'];
  check(!scaleOut || (['workflow', 'coordination'].includes(values.workload) && !values['concurrency-staircase']
    && integer('mock-delay-ms', 1000, 1000, 1000) === 1000), '--scale-out requires workflow or coordination with a fixed 1000 ms Mock and no staircase');
  const sustainSeconds = values['sustain-seconds'] === undefined ? null : integer('sustain-seconds', 120, 30, 180);
  check(!sustainSeconds || (scaleOut && values.workload === 'coordination' && values['stress-waves'] === undefined),
    '--sustain-seconds requires coordination with --scale-out and no --stress-waves');
  const singleLevel = values.concurrency !== undefined;
  check(steps || (!singleLevel && values['steps-per-session'] === undefined),
    '--concurrency and --steps-per-session require --workload steps');
  const stepsPerSession = integer('steps-per-session', defaultStepCount, 10, 20);
  check([10, 20].includes(stepsPerSession), '--steps-per-session requires 10 or 20');
  check(!singleLevel || (values['concurrency-staircase'] === undefined && values['baseline-waves'] === undefined),
    '--concurrency excludes --concurrency-staircase and --baseline-waves');
  const levels = singleLevel ? [integer('concurrency', 1, 1, 400)] : values['concurrency-staircase'] === undefined
    ? (steps ? matrixLevels : null) : parseStaircase(values['concurrency-staircase']);
  check(singleLevel || steps === (levels?.[0] === 1), 'only --workload steps uses a staircase starting at 1');
  check(values.backend !== 'sqlite' || steps, 'sqlite requires --workload steps');
  const poolSize = integer('pool-size', steps ? 32 : 16, 1, 256);
  const minPoolSize = integer('min-pool-size', steps ? Math.min(8, poolSize) : 1, 0, poolSize);
  check(!(steps && values['sample-store-phases'] && !(singleLevel && levels[0] <= 2)), 'store phases for step workloads require --concurrency 1 or 2');
  check(!(values.backend === 'sqlite' && (values['sample-sql-pool'] || values['min-pool-size'] !== undefined || values['pool-size'] !== undefined)),
    'SQLite has no server pool');
  const sampleMysqlStatements = values['sample-mysql-statements'] || ((steps || scaleOut) && values.backend === 'mysql');
  check(!sampleMysqlStatements || values.backend === 'mysql', '--sample-mysql-statements requires --backend mysql');
  const workload = values.workload;
  check(workload === undefined || workload === 'workflow' || steps || (scaleOut && workload === 'coordination'), '--workload requires workflow, steps or coordination with --scale-out');
  return { backend: values.backend, ...(workload && { workload }), ...(steps && { stepsPerSession }),
    baselineWaves: integer('baseline-waves', steps ? 1 : 30, 1, 120), stressWaves: sustainSeconds ? 1 : integer('stress-waves', steps ? 1 : 3, 1, 24),
    ...(sustainSeconds && { sustainSeconds }),
    warmupWaves: integer('warmup-waves', steps ? 0 : 1, 0, 10),
    mockDelayMs: integer('mock-delay-ms', steps || scaleOut ? 1000 : 500, 0, 10_000), ...(values.backend === 'sqlite' ? {} : { poolSize, minPoolSize }),
    timeoutMs: integer('timeout-ms', steps ? 1_800_000 : 90_000, 2_000, steps ? 1_800_000 : 180_000),
    sampleSqlPool: values['sample-sql-pool'] || (steps && values.backend !== 'sqlite'), sampleStorePhases: values['sample-store-phases'],
    ...(sampleMysqlStatements && { sampleMysqlStatements }),
    // Deployment limits (EW-01), written to the engine's server configuration only when
    // given. The ranges are the engine loader's own, so an invalid value fails here first.
    ...((steps || values['max-active-runs'] !== undefined) && { maxActiveRuns: integer('max-active-runs', steps ? 512 : 256, 1, 512) }),
    ...(values['secret-slots'] !== undefined && { secretSlots: integer('secret-slots', 8, 1, 32) }),
    ...(scaleOut ? { scaleOut, concurrencyStaircase: [1, 400] } : levels && { concurrencyStaircase: levels }) };
}

export function parseStaircase(raw) {
  check(/^[12](?:,[1-9][0-9]{0,2}){1,6}$/.test(raw), 'invalid --concurrency-staircase');
  const levels = raw.split(',').map(Number);
  check(levels.every((level, index) => level <= (levels[0] === 1 ? 400 : 120) && (index === 0 || level > levels[index - 1])),
    '--concurrency-staircase requires strictly increasing levels through 120 (400 for step diagnostics)');
  return levels;
}

export function percentiles(values) {
  const sorted = values.slice().sort((a, b) => a - b);
  const at = p => sorted.length ? sorted[Math.ceil(p * sorted.length) - 1] : null;
  return { samples: sorted.length, p50: at(0.50), p95: at(0.95), p99: at(0.99) };
}

function distinctNodeIds(ids) {
  return Array.isArray(ids) && Array.from(ids).every(id => typeof id === 'string' && id.trim() === id && id.length > 0)
    && new Set(ids).size === ids.length;
}

// The cluster driver supplies verified deployment IDs and per-wave execution evidence.
// Both loads use the same deployment. A 2-way wave may execute on a subset of it.
export function judgeThreeNode300(input) {
  const { workload, same_spec, node_ids, waves } = input ?? {};
  const missing = new Set();
  if (workload !== 'workflow') missing.add('workflow_unproven');
  if (same_spec !== true) missing.add('same_spec_unproven');
  if (!distinctNodeIds(node_ids) || node_ids.length !== 3) missing.add('three_node_deployment_unproven');

  const waveList = Array.isArray(waves) ? Array.from(waves) : [];
  if (waveList.some(w => !w || typeof w.sse !== 'boolean' || ![2, 300].includes(w.requested))) {
    missing.add('unexpected_wave');
  }

  const comparisons = [false, true].map(sse => {
    const gaps = new Set(missing);
    function group(requested) {
      const selected = waveList.filter(w => w?.sse === sse && w.requested === requested);
      if (!selected.length) gaps.add('wave_missing');
      const samples = [];
      let failed = 0;
      for (const wave of selected) {
        if (wave.actual_peak !== requested) gaps.add('requested_concurrency_unproven');
        if (wave.active_subscription_terminals !== (sse ? requested : 0)) {
          gaps.add('subscription_terminal_coverage_unproven');
        }
        const ids = wave.execution_node_ids;
        if (!distinctNodeIds(ids) || !ids.length || ids.length > requested ||
            !Array.isArray(node_ids) || ids.some(id => !node_ids.includes(id)) ||
            (requested === 300 && ids.length !== 3)) {
          gaps.add('execution_nodes_unproven');
        }
        if (Number.isSafeInteger(wave.failed) && wave.failed >= 0 && wave.failed <= requested) {
          failed += wave.failed;
        } else {
          gaps.add('failure_count_unproven');
        }
        const timings = wave.end_to_end_ms;
        if (!Array.isArray(timings) || timings.length !== requested ||
            Array.from(timings).some(ms => !Number.isFinite(ms) || ms <= 0)) {
          gaps.add('client_timing_incomplete');
        } else {
          samples.push(...timings);
        }
      }
      return { waves: selected.length, failed, ...percentiles(samples) };
    }
    const baseline = group(2);
    const stress = group(300);
    const failed = baseline.failed > 0 || stress.failed > 0;
    const ratio = failed || gaps.size ? null : stress.p95 / baseline.p95;
    const status = failed ? 'fail' : ratio === null ? 'incomplete' : ratio <= comparisonLimit ? 'pass' : 'fail';
    return { sse, baseline, stress, limit: comparisonLimit, ratio, missing: [...gaps], status };
  });
  const status = comparisons.some(c => c.status === 'fail') ? 'fail' :
    comparisons.every(c => c.status === 'pass') ? 'pass' : 'incomplete';
  return { comparisons, status };
}

// Half-open intervals. Ends at a given instant are removed before starts.
// One actual node for the baseline, then grow that deployment to three nodes.
// The timing clock and concurrency evidence stay in the driver and Mock respectively.
// Count all top-level executions during the wave (including control statements
// and background activity). Only completed, independently verified steps count.
function scaleOutCost(waves) {
  if (!waves.length || waves.some(w => w.runs.length !== w.requested ||
      w.workflow_chains_verified !== w.requested ||
      w.runs.some(r => r.errors.length || r.completed_steps !== 6))) return null;
  const steps = waves.reduce((n, w) => n + w.runs.reduce((s, r) => s + r.completed_steps, 0), 0);
  function perStep(counter) {
    const counts = waves.map(counter);
    return steps && counts.every(n => Number.isSafeInteger(n) && n >= 0)
      ? counts.reduce((sum, n) => sum + n, 0) / steps : null;
  }
  const sql = perStep(w => w.statements?.total);
  return { completed_steps: steps, sql_per_step: sql, commits_per_step: perStep(w => w.statements?.commits),
    redis_commands_per_step: perStep(w => w.redis?.delta?.total_commands_processed),
    redis_evalsha_per_step: perStep(w => w.redis?.delta?.cmdstat_evalsha),
    sql_limit: 10, sql_status: sql === null ? 'incomplete' : sql <= 10 ? 'pass' : 'fail' };
}

export function judgeSustained(waves, { baselineWaves, sustainSeconds }, changed = false) {
  const comparisons = [false, true].map(sse => {
    const initial = waves.filter(w => w.sse === sse && w.requested === 1);
    const loads = waves.filter(w => w.sse === sse && w.sustained);
    const missing = new Set();
    if (changed) missing.add('allocation_changed');
    if (initial.length !== baselineWaves || loads.length !== 1 || waves.length !== 2 * (baselineWaves + 1))
      missing.add('wave_count');
    for (const wave of [...initial, ...loads]) {
      const load = wave.sustained;
      const nodes = load ? 3 : 1;
      if (wave.node_count !== nodes || !distinctNodeIds(wave.lease_holders) || wave.lease_holders.length !== nodes ||
          wave.runs.some(row => row.timing?.node_id && !wave.lease_holders.includes(row.timing.node_id)))
        missing.add('execution_nodes');
      if (wave.workflow_chains_verified !== wave.requested || wave.runs.length !== wave.requested ||
          wave.undrained || wave.unattributed_model_http || wave.model_http_requests !== 6 * wave.requested ||
          wave.runs.some(row => row.errors.length || row.completed_steps !== 6 ||
            !(row.sent_to_sql_observed_ms > 0) || !Number.isFinite(row.sent_to_sql_observed_ms))) missing.add('workflows');
      if (wave.observers?.ready !== (sse ? wave.requested : 0) || wave.observers?.broken !== 0 ||
          wave.observers?.completed !== (sse ? wave.requested : 0) ||
          (sse && wave.runs.some(row => !row.sse_observation?.terminal_matched))) missing.add('subscriptions');
      if (!load) continue;
      if (load.capacity !== 400 || load.failure || load.seconds !== sustainSeconds || wave.requested <= 400 ||
          load.windows?.length !== Math.ceil(sustainSeconds / 30) ||
          load.leases?.some(({ holders }) => holders.some(h => !wave.lease_holders.includes(h.id) ||
            !Number.isSafeInteger(h.count) || h.count <= 0) || holders.reduce((n, h) => n + h.count, 0) > 400) ||
          load.windows.some(w => w.mean_in_flight < 399 || w.mean_in_flight > 400.001 || !w.completions ||
            !w.issued || w.errors || !w.three_node_samples)) missing.add('continuous_load');
    }
    const load = loads[0];
    const cohort = load?.runs.filter(row => row.offset_ms >= 0 && row.offset_ms < sustainSeconds * 1000) ?? [];
    const baseline = { ...percentiles(initial.flatMap(w => w.runs.map(r => r.sent_to_sql_observed_ms))), cost: scaleOutCost(initial) };
    const stress = { ...percentiles(cohort.map(r => r.sent_to_sql_observed_ms)), cost: scaleOutCost(loads) };
    if (!baseline.p95 || !stress.p95) missing.add('latency');
    const ratio = missing.size ? null : stress.p95 / baseline.p95;
    return { sse, baseline, stress, ratio, limit: comparisonLimit, missing: [...missing],
      status: missing.size ? 'incomplete' : ratio <= comparisonLimit ? 'pass' : 'fail' };
  });
  return { comparisons, status: comparisons.some(c => c.status === 'fail') ? 'fail'
    : comparisons.every(c => c.status === 'pass') ? 'pass' : 'incomplete' };
}

export function judgeScaleOut(waves, { baselineWaves, stressWaves }, changed = false) {
  const comparisons = [false, true].map(sse => {
    const missing = new Set();
    if (changed) missing.add('allocation_changed');
    if (waves.length !== 2 * (baselineWaves + stressWaves)) missing.add('wave_count');
    function group(size, count, nodes) {
      const selected = waves.filter(w => w.sse === sse && w.requested === size);
      if (selected.length !== count) missing.add('wave_count');
      const latencies = [];
      for (const wave of selected) {
        const holders = wave.lease_holders;
        const traced = new Set(wave.runs.map(r => r.timing?.node_id).filter(Boolean));
        if (wave.node_count !== nodes || !distinctNodeIds(holders) || holders.length !== nodes ||
            [...traced].some(id => !holders.includes(id)) ||
            (wave.runs.every(r => r.timing) && traced.size !== nodes))
          missing.add('execution_nodes');
        if (wave.mock_peak_distinct !== size) missing.add('concurrency');
        const expected = sse ? size : 0;
        if (wave.observers?.ready !== expected || wave.observers?.completed !== expected || wave.observers?.broken !== 0)
          missing.add('subscriptions');
        if (wave.runs.length !== size || wave.workflow_chains_verified !== size || wave.unattributed_model_http)
          missing.add('workflows');
        for (const row of wave.runs) {
          if (row.errors.length || (sse && !row.sse_observation?.terminal_matched)) missing.add('terminal');
          if (Number.isFinite(row.sent_to_sql_observed_ms) && row.sent_to_sql_observed_ms > 0)
            latencies.push(row.sent_to_sql_observed_ms);
          else missing.add('latency');
        }
      }
      return { ...percentiles(latencies), cost: selected.length === count ? scaleOutCost(selected) : null };
    }
    const baseline = group(1, baselineWaves, 1);
    const stress = group(400, stressWaves, 3);
    const ratio = missing.size ? null : stress.p95 / baseline.p95;
    return { sse, baseline, stress, ratio, limit: comparisonLimit, missing: [...missing],
      status: missing.size ? 'incomplete' : ratio <= comparisonLimit ? 'pass' : 'fail' };
  });
  return { comparisons, status: comparisons.some(c => c.status === 'fail') ? 'fail'
    : comparisons.every(c => c.status === 'pass') ? 'pass' : 'incomplete' };
}

export function peakDistinct(intervals) {
  const edges = [];
  for (const { id, start, end } of intervals) {
    if (Number.isFinite(start) && Number.isFinite(end) && end > start) edges.push([start, 1, id], [end, -1, id]);
  }
  edges.sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  const active = new Map();
  let peak = 0;
  for (const [, delta, id] of edges) {
    const count = (active.get(id) ?? 0) + delta;
    if (count) active.set(id, count);
    else active.delete(id);
    peak = Math.max(peak, active.size);
  }
  return peak;
}

function unionNs(waits) {
  let total = 0, end = 0;
  for (const span of waits.slice().sort((a, b) => a.start_ns - b.start_ns)) {
    total += Math.max(0, span.end_ns - Math.max(span.start_ns, end));
    end = Math.max(end, span.end_ns);
  }
  return total;
}

export function validateTiming(entries, identity, requireStorePhases = false) {
  if (entries.length !== 1) return { timing: null, reason: entries.length ? 'duplicate_trace' : 'missing_trace' };
  const t = entries[0];
  if (t.type !== 'run' || t.admission !== traceKey(identity.session_id, AGENT, identity.request_id) ||
    t.execution !== traceKey(identity.session_id, AGENT, identity.run_id) ||
    typeof t.node_id !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/.test(t.node_id)) {
    return { timing: null, reason: 'trace_identity' };
  }
  if (t.waits_complete !== true) return { timing: null, reason: 'external_wait_incomplete' };
  const { admitted_ns: start, terminal_ns: end, external_waits: waits, admission_committed_ns, run_bound_ns } = t;
  if (!Number.isSafeInteger(start) || start < 0 || !Number.isSafeInteger(end) || end <= start ||
    !Array.isArray(waits) || !waits.length || waits.length > 32 || waits.some(span => !span ||
      !['model', 'tool'].includes(span.kind) || !Number.isSafeInteger(span.start_ns) || !Number.isSafeInteger(span.end_ns) ||
      span.start_ns <= start || span.start_ns >= span.end_ns || span.end_ns >= end) ||
    (admission_committed_ns !== undefined && (!Number.isSafeInteger(admission_committed_ns) || admission_committed_ns < start)) ||
    (run_bound_ns !== undefined && (!Number.isSafeInteger(run_bound_ns) || run_bound_ns < start ||
      waits.some(span => span.start_ns < run_bound_ns)))) {
    return { timing: null, reason: 'trace_clock_or_spans' };
  }
  // The workload has one real model request and no tools. A streaming model may have multiple I/O waits.
  if (waits.some(span => span.kind !== 'model')) return { timing: null, reason: 'unexpected_tool_wait' };
  const sqlSamples = validateSqlSamples(t.sql_samples);
  const sqlIssue = storeTimingIssue(sqlSamples, t.sql_samples_truncated, requireStorePhases);
  if (sqlIssue === 'invalid_store_samples') return { timing: null, reason: sqlIssue };
  const leaseReads = validateLeaseReadCounts(t.lease_status_reads);
  if (leaseReads === null) return { timing: null, reason: 'invalid_store_samples' };
  const external = unionNs(waits);
  return { timing: { node_id: t.node_id, admitted_ns: start, terminal_ns: end,
    admission_committed_ns: admission_committed_ns ?? null, run_bound_ns: run_bound_ns ?? null,
    external_waits: waits.map(span => ({ kind: span.kind, start_ns: span.start_ns, end_ns: span.end_ns })),
    admitted_to_commit_ms: (end - start) / 1e6, external_wait_ms: external / 1e6,
    engine_ms: (end - start - external) / 1e6,
    ...(leaseReads && { lease_status_reads: leaseReads }),
    ...(sqlIssue === 'store_samples_truncated' ? { sql_samples_truncated: true }
      : sqlSamples.length ? { sql_samples: sqlSamples } : {}) }, reason: null,
    ...(sqlIssue && { storeTimingMissing: sqlIssue }) };
}

export function validateWorkflowTiming(entries, identity, requireStorePhases = false, expectDevice = true) {
  if (entries.length !== 1) return { timing: null, reason: entries.length ? 'duplicate_trace' : 'missing_trace' };
  const trace = entries[0];
  if (trace.type !== 'run' || trace.admission !== traceKey(identity.session_id, AGENT, identity.request_id) ||
      trace.execution !== traceKey(identity.session_id, AGENT, identity.run_id) ||
      typeof trace.node_id !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/.test(trace.node_id)) {
    return { timing: null, reason: 'trace_identity' };
  }
  const { admitted_ns: start, terminal_ns: end, run_bound_ns: bound, external_waits: waits, children } = trace;
  if (![start, end, bound].every(Number.isSafeInteger) || start < 0 || start > bound || bound >= end) {
    return { timing: null, reason: 'trace_clock_or_spans' };
  }
  const child = identity.child;
  const childTiming = Array.isArray(children) && children.length === 1 ? children[0] : null;
  const joinedChild = child && childTiming?.execution === traceKey(identity.session_id, child.agent_id, child.run_id) &&
    Number.isSafeInteger(childTiming.run_bound_ns) && Number.isSafeInteger(childTiming.terminal_ns) &&
    childTiming.run_bound_ns >= bound && childTiming.run_bound_ns < end && childTiming.terminal_ns > childTiming.run_bound_ns;
  const validSpans = Array.isArray(waits) && waits.length > 0 && waits.length <= 256 && waits.every(span => span &&
    ['model', 'device'].includes(span.kind) && Number.isSafeInteger(span.start_ns) && Number.isSafeInteger(span.end_ns) &&
    span.start_ns >= bound && span.end_ns > span.start_ns && span.end_ns < end);
  const handoff = validateWorkflowHandoff(joinedChild ? childTiming : null, identity, bound, end, validSpans ? waits : []);
  const complete = joinedChild && handoff.resultComplete && validSpans && trace.waits_complete === true &&
    waits.some(span => span.kind === 'model') && waits.some(span => span.kind === 'device') === expectDevice;
  const sqlSamples = validateSqlSamples(trace.sql_samples);
  const sqlIssue = storeTimingIssue(sqlSamples, trace.sql_samples_truncated, requireStorePhases);
  const leaseReads = validateLeaseReadCounts(trace.lease_status_reads);
  if (leaseReads === null) return { timing: null, reason: 'invalid_store_samples' };
  const external = complete ? unionNs(waits) : null;
  return {
    timing: { node_id: trace.node_id, admitted_ns: start, terminal_ns: end, run_bound_ns: bound,
      admitted_to_commit_ms: (end - start) / 1e6, engine_ms: external === null ? null : (end - start - external) / 1e6,
      external_wait_ms: external === null ? null : external / 1e6,
      external_waits: validSpans ? waits.map(({ kind, start_ns, end_ns }) => ({ kind, start_ns, end_ns })) : [],
      handoff_segments_ms: handoff.segments,
      ...(joinedChild && {
        child_execution: childTiming.execution,
        child_run_bound_ns: childTiming.run_bound_ns,
        child_terminal_ns: childTiming.terminal_ns,
      }),
      ...(leaseReads && { lease_status_reads: leaseReads }),
      ...(sqlIssue === 'store_samples_truncated' ? { sql_samples_truncated: true }
        : sqlIssue !== 'invalid_store_samples' && sqlSamples.length ? { sql_samples: sqlSamples } : {}) },
    reason: complete ? null : 'workflow_external_wait_incomplete',
    ...(sqlIssue && { storeTimingMissing: sqlIssue }),
  };
}

// Only process-monotonic endpoints from a validated run. These can also recheck an earlier report.
export function timingSegments(timing) {
  if (Number.isSafeInteger(timing?.child_run_bound_ns)) return workflowTimingSegments(timing);
  const { admitted_ns: entry, terminal_ns: terminal, external_waits: waits,
    admission_committed_ns: receipt, run_bound_ns: bound } = timing;
  const firstPending = Math.min(...waits.map(wait => wait.start_ns));
  const lastWake = Math.max(...waits.map(wait => wait.end_ns));
  const pending = unionNs(waits);
  return {
    entry_to_model_pending: (firstPending - entry) / 1e6,
    model_pending_union: pending / 1e6,
    between_model_waits: (lastWake - firstPending - pending) / 1e6,
    final_model_wake_to_commit: (terminal - lastWake) / 1e6,
    entry_to_admission_commit_receipt: receipt == null ? null : (receipt - entry) / 1e6,
    admission_receipt_to_run_binding: receipt == null || bound == null || bound < receipt ? null : (bound - receipt) / 1e6,
    run_binding_to_model_pending: bound == null ? null : (firstPending - bound) / 1e6,
  };
}

const BASIC_ENGINE_SEGMENTS = [
  'entry_to_model_pending', 'model_pending_union', 'between_model_waits', 'final_model_wake_to_commit',
  'entry_to_admission_commit_receipt', 'admission_receipt_to_run_binding', 'run_binding_to_model_pending',
];

function summarizeSegments(rows) {
  const bySegment = Object.fromEntries(BASIC_ENGINE_SEGMENTS.map(segment => [segment, []]));
  for (const row of rows) {
    if (!row.timing?.external_waits?.length || !basicTiming(row.timing)) continue;
    for (const [segment, value] of Object.entries(timingSegments(row.timing))) {
      if (value != null) bySegment[segment].push(value);
    }
  }
  return Object.fromEntries(Object.entries(bySegment).map(([segment, values]) => [segment, percentiles(values)]));
}

// A workflow run carries the child's declared binding; the basic load has no child.
function basicTiming(timing) {
  return !Number.isSafeInteger(timing?.child_run_bound_ns);
}

export const WORKFLOW_ENGINE_SEGMENTS = [
  'entry_to_parent_binding', 'parent_binding_to_first_external_wait', 'first_external_wait_to_child_binding',
  'child_binding_to_child_terminal', 'child_terminal_to_last_external_wait', 'last_external_wait_to_parent_terminal',
];

// Union of external waits inside `[from, to)`. Each nanosecond of the union is attributed to
// exactly one window, so a wait that straddles a boundary is not deducted twice and the six
// windows add back to `engine_ms`.
function unionWithin(waits, from, to) {
  let total = 0, end = from;
  for (const span of waits) {
    if (span.end_ns <= from || span.start_ns >= to) continue;
    const start = Math.max(span.start_ns, from);
    const stop = Math.min(span.end_ns, to);
    if (stop > end) total += stop - Math.max(start, end);
    end = Math.max(end, stop);
  }
  return total;
}

// The workflow's six checkpoints, each declared by the engine trace (PERFORMANCE-architecture
// §15): admission, parent execution binding, first external wait, child execution binding,
// child terminal, last external wait end, parent terminal. Only the parent-plus-child wait
// union is removed; parent and child overlap is not two engine costs.
export function workflowTimingSegments(timing) {
  const { admitted_ns: entry, run_bound_ns: bound, terminal_ns: terminal,
    child_run_bound_ns: childBound, child_terminal_ns: childTerminal, external_waits: waits } = timing;
  if (![entry, bound, terminal, childBound, childTerminal].every(Number.isSafeInteger) ||
      !Array.isArray(waits) || !waits.length) return null;
  const firstWait = Math.min(...waits.map(wait => wait.start_ns));
  const lastWake = Math.max(...waits.map(wait => wait.end_ns));
  const points = [entry, bound, firstWait, childBound, childTerminal, lastWake, terminal];
  if (points.some((at, index) => index && at < points[index - 1])) return null;
  const sorted = waits.slice().sort((a, b) => a.start_ns - b.start_ns);
  const values = WORKFLOW_ENGINE_SEGMENTS.map((_, index) =>
    (points[index + 1] - points[index] - unionWithin(sorted, points[index], points[index + 1])) / 1e6);
  return {
    ...Object.fromEntries(WORKFLOW_ENGINE_SEGMENTS.map((segment, index) => [segment, values[index]])),
    engine_time_sum: values.reduce((sum, value) => sum + value, 0),
    engine_time: timing.engine_ms,
  };
}

// `engine_timing_segments_ms` is filled for every workload. The basic load keeps its
// single-model split; the workflow load publishes the six-checkpoint split above, plus
// `engine_time_sum` and `engine_time` so a reader can check the six add back to the total.
function engineTimingSummary(rows, workload) {
  // Rows decide by their declared shape: a workflow run is never read with the basic split,
  // even when the caller omits the workload. The workload only matters when no row carries a
  // child binding, which keeps the basic summary for the single-model load.
  const workflowRows = rows.filter(row => !basicTiming(row.timing));
  if (workload !== 'workflow' && !workflowRows.length) return { engine_timing_segments_ms: summarizeSegments(rows) };
  const bySegment = Object.fromEntries([...WORKFLOW_ENGINE_SEGMENTS, 'engine_time_sum', 'engine_time']
    .map(segment => [segment, []]));
  let missing = 0;
  for (const row of rows) {
    if (!row.timing || basicTiming(row.timing)) {
      missing += 1;
      continue;
    }
    const segments = workflowTimingSegments(row.timing);
    if (!segments) {
      missing += 1;
      continue;
    }
    for (const [segment, value] of Object.entries(segments)) bySegment[segment].push(value);
  }
  return {
    engine_timing_segments_ms: Object.fromEntries(Object.entries(bySegment)
      .map(([segment, values]) => [segment, percentiles(values)])),
    engine_timing_segments_missing: missing,
  };
}

function workflowSegments(rows) {
  const submitToChild = [], childRun = [], childToParentTerminal = [];
  for (const { timing } of rows) {
    if (!timing?.child_execution) continue;
    submitToChild.push((timing.child_run_bound_ns - timing.admitted_ns) / 1e6);
    childRun.push((timing.child_terminal_ns - timing.child_run_bound_ns) / 1e6);
    if (timing.child_terminal_ns < timing.terminal_ns) {
      childToParentTerminal.push((timing.terminal_ns - timing.child_terminal_ns) / 1e6);
    }
  }
  return {
    entry_to_child_binding_ms: percentiles(submitToChild),
    child_binding_to_terminal_ms: percentiles(childRun),
    child_terminal_to_parent_terminal_ms: percentiles(childToParentTerminal),
  };
}

// Responses projects sources onto role + content. This fixture runs a main
// agent with no custom persona, skills, or subagents, so only engine and
// persona precede the user input. Read the same frozen prompt assets as Rust.
const promptDirectory = new URL('../packages/engine/crates/engine-runtime/src/prompts/', import.meta.url);
const engineRules = ['system.md', 'sub_agent.md']
  .map(name => readFileSync(new URL(name, promptDirectory), 'utf8').trim()).join('\n\n');
const expectedModelInput = [
  { role: 'system', content: engineRules },
  { role: 'system', content: '<\\user-defined-system-prompt>\n\n<\\/user-defined-system-prompt>' },
  { role: 'user', content: PROMPT },
];
const basicEnvironment = expectedEnvironment(
  MODEL, 'execute freely inside all configured workspace roots on the target device; writes outside them need confirmation', undefined, [{ id: MODEL }],
);

export function validateMock(calls, requestId) {
  if (calls.length !== 1) return calls.length ? 'duplicate_model_http' : 'missing_model_http';
  const c = calls[0];
  const matchesInput = Array.isArray(c.input) &&
    c.input.length === expectedModelInput.length + basicEnvironment.reminders.length &&
    expectedModelInput.every(({ role, content }, index) => {
      const item = c.input[index];
      if (item?.role !== role) return false;
      if (role === 'system') return item.content === content;
      const user = /^<user received_at="\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}">([\s\S]*)<\/user>$/.exec(item.content);
      return user?.[1] === content;
    }) &&
    environmentInput(c.input, basicEnvironment, true)?.start === expectedModelInput.length;
  if (c.request_id !== requestId || c.method !== 'POST' || c.path !== '/v1/responses' || c.scenario !== SCENARIO ||
    c.turn !== null || c.authorization_present || !c.finished || c.status !== 200 || c.model !== MODEL ||
    c.stream !== true || c.tool_count !== TOOL_ALLOWLIST.length ||
    !Array.isArray(c.tool_names) || c.tool_names.length !== TOOL_ALLOWLIST.length ||
    TOOL_ALLOWLIST.some((name, index) => c.tool_names[index] !== name) || !matchesInput ||
    !Number.isFinite(c.body_end_ms) || !Number.isFinite(c.response_write_ms) || !Number.isFinite(c.response_end_ms) ||
    c.response_write_ms < c.body_end_ms || c.response_end_ms < c.response_write_ms) {
    return 'incorrect_model_http';
  }
  return null;
}

export function validateJournal(facts, requestId) {
  const expected = ['run.started', 'input.received', 'input.received', 'step.started', 'model.call', 'step.ended', 'run.ended'];
  const relevant = facts.filter(row => row.run_id != null || row.kind === 'input.received' || /^(run|step|model|tool)\./.test(row.kind));
  if (relevant.length !== expected.length || relevant.some((row, i) => row.kind !== expected[i] ||
      !Number.isSafeInteger(row.seq) || (i > 0 && row.seq <= relevant[i - 1].seq))) return { error: 'journal_sequence' };
  const [started, intake, notice, opened, model, closed, terminal] = relevant;
  const id = started.run_id;
  if (typeof id !== 'string' || !id || relevant.some(row => row.run_id !== id)) return { error: 'journal_run_identity' };
  if (started.content?.trigger?.kind !== 'user_message' || started.content.trigger.request_id !== requestId ||
    intake.content?.request_id !== requestId || intake.content.messages?.length !== 1 ||
    intake.content.messages[0]?.role !== 'user' || intake.content.messages[0]?.content !== PROMPT) return { error: 'journal_input' };
  if (!matchesEnvironmentNotice(notice, id, basicEnvironment)) return { error: 'journal_environment_notice' };
  if (opened.step !== 1 || model.step !== 1 || closed.step !== 1 || closed.content?.outcome !== 'completed') {
    return { error: 'journal_step' };
  }
  const reply = model.content?.message;
  const usage = model.content?.usage;
  if (model.content?.outcome !== 'completed' || model.content.attempts !== 1 || model.content.retries?.length !== 0 ||
    reply?.role !== 'assistant' || reply.content !== ANSWER || reply.reasoning !== REASONING ||
    (reply.tool_calls != null && (!Array.isArray(reply.tool_calls) || reply.tool_calls.length !== 0)) ||
    usage?.prompt_tokens !== 8 || usage.completion_tokens !== 6 || usage.total_tokens !== 14) return { error: 'journal_model' };
  if (terminal.content?.outcome !== 'completed' || terminal.content.stop_reason?.kind !== 'model_completed') return { error: 'journal_terminal' };
  return { run_id: id, terminal_seq: terminal.seq };
}

// SSE framing preserves partial UTF-8 and handles CRLF and comments. Application frames use JSON.
export async function* sseEvents(body) {
  const decoder = new TextDecoder('utf-8', { fatal: true });
  let pending = '';
  for await (const bytes of body) {
    pending += decoder.decode(bytes, { stream: true });
    let boundary;
    while ((boundary = /\r?\n\r?\n/.exec(pending))) {
      const frame = pending.slice(0, boundary.index);
      pending = pending.slice(boundary.index + boundary[0].length);
      let type, id;
      const lines = [];
      for (const line of frame.split(/\r?\n/)) {
        const field = /^(event|id|data): ?(.*)$/.exec(line);
        if (field?.[1] === 'event') type = field[2];
        else if (field?.[1] === 'id') id = field[2];
        else if (field?.[1] === 'data') lines.push(field[2]);
      }
      if (lines.length) yield { type, id, data: JSON.parse(lines.join('\n')) };
    }
    check(pending.length <= 1024 * 1024, 'SSE frame exceeds fixture bound');
  }
  check(!pending && !decoder.decode(), 'truncated SSE frame');
}

function observedMainAgent(snapshot, sessionId) {
  check(snapshot?.session_id === sessionId && snapshot.main_agent_id === AGENT &&
    snapshot.lifecycle === 'active' && Array.isArray(snapshot.agents), 'invalid SSE snapshot identity');
  const main = snapshot.agents.find(agent => agent?.agent_id === AGENT);
  check(Number.isSafeInteger(main?.rev) && main.rev >= 0, 'invalid SSE snapshot revision');
  return main;
}

function observationId(id) {
  return typeof id === 'string' && id.trim().length > 0;
}

function previewItem(item) {
  return item?.agent_id === AGENT && observationId(item.item_id) && observationId(item.kind);
}

function count(value) {
  return Number.isSafeInteger(value) && value >= 0;
}

function record(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function previewEvent(event) {
  if (event?.agent_id !== AGENT || !count(event.rev) || event.rev === 0 || !record(event.op)) return false;
  const entries = Object.entries(event.op);
  if (entries.length !== 1) return false;
  const [[kind, operation]] = entries;
  if (!record(operation)) return false;
  if (kind === 'put') return previewItem(operation.item);
  if (!observationId(operation.key)) return false;
  if (kind === 'append') {
    return ['text', 'arguments'].includes(operation.field) && count(operation.offset) &&
      typeof operation.text === 'string' && (operation.dropped === undefined || count(operation.dropped));
  }
  return kind === 'patch' && record(operation.set) && Object.entries(operation.set).every(([field, value]) =>
    field === 'ended_at' ? Number.isFinite(value) : field === 'remaining_s' && count(value));
}

export function stream(base, token, sessionId) {
  const abort = new AbortController();
  const opened = Promise.withResolvers();
  const completion = Promise.withResolvers();
  const state = { updates: 0, live: 0, first: null, latest: null, completedRun: null, broken: false, bytes: 0 };
  let failureCategory = 'opening_snapshot';
  let reader;
  const task = (async () => {
    const opening = await requestJson(base, token, '/sessions/timeline/read', { session_id: sessionId, limit: 1 }, abort.signal);
    let cursor = opening?.observation_cursor;
    const main = observedMainAgent(opening?.snapshot, sessionId);
    check(observationId(cursor) && Array.isArray(opening.items) &&
      opening.items.every(item => item?.kind !== 'run') && opening.snapshot?.activity === 'idle' &&
      main.status === 'idle' && main.last_completed == null, 'invalid opening snapshot for a fresh session');
    state.latest = state.first = main.rev;

    failureCategory = 'transport';
    const response = await fetch(`${base}/sessions/updates/subscribe`, {
      method: 'POST', redirect: 'error', signal: abort.signal,
      headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
      body: JSON.stringify({ session_id: sessionId, observation_cursor: cursor }),
    });
    if (!response.ok || !response.headers.get('content-type')?.startsWith('text/event-stream') || !response.body) {
      failureCategory = 'invalid_response';
      await response.body?.cancel();
      throw new BenchmarkError('SSE connection failed');
    }
    failureCategory = 'invalid_event';
    let ready = false;
    reader = response.body.getReader();
    async function* countBytes() {
      try {
        while (true) {
          const { value, done } = await reader.read();
          if (done) break;
          state.bytes += value.length;
          yield value;
        }
      } catch (error) {
        failureCategory = 'transport';
        throw error;
      } finally {
        reader.releaseLock();
        reader = undefined;
      }
    }
    for await (const { type, id, data } of sseEvents(countBytes())) {
      if (type === 'live_snapshot') {
        check(id === undefined && Array.isArray(data?.items) && data.items.every(previewItem), 'invalid SSE preview snapshot');
        if (!ready) opened.resolve(true);
        ready = true;
        continue;
      }
      check(ready, 'SSE update preceded the opening preview');
      if (type === 'update') {
        check(observationId(id) && id !== cursor && (data?.snapshot !== undefined || Array.isArray(data?.upsert_items)),
          'invalid SSE update');
        const items = data.upsert_items === undefined ? [] : data.upsert_items;
        check(Array.isArray(items), 'invalid SSE items');
        const snapshot = data.snapshot;
        const main = snapshot === undefined ? undefined : observedMainAgent(snapshot, sessionId);
        const revision = main?.rev ?? state.latest;
        check(revision >= state.latest, 'SSE snapshot revision moved backwards');
        const terminal = items.find(item => item?.kind === 'run' && item.agent_id === AGENT && item.outcome === 'completed');
        if (terminal) {
          check(observationId(terminal.run_id) && Number.isSafeInteger(terminal.rev) && terminal.rev > 0 &&
            Number.isFinite(terminal.ended_at), 'invalid SSE terminal Run');
          const hasReply = items.some(item => item?.kind === 'assistant_message' && item.agent_id === AGENT &&
            item.run_id === terminal.run_id && observationId(item.item_id) && observationId(item.text));
          check(snapshot?.activity === 'idle' && main?.status === 'idle' && hasReply,
            'SSE terminal Run must include its formal reply and idle snapshot');
          check(!state.completedRun || (state.completedRun.id === terminal.run_id && state.completedRun.rev === terminal.rev),
            'conflicting SSE terminal Run');
          state.completedRun = { id: terminal.run_id, rev: terminal.rev };
          completion.resolve(true);
        }
        cursor = id;
        state.latest = revision;
        state.updates += 1;
      } else if (type === 'live') {
        check(id === undefined && previewEvent(data), 'invalid SSE live event');
        state.live += 1;
      } else if (type === 'live_remove') {
        check(id === undefined && Array.isArray(data?.item_ids) && data.item_ids.length > 0 &&
          data.item_ids.every(observationId), 'invalid SSE preview removal');
        state.live += 1;
      } else {
        // Keep only declared public terminal reasons. Never copy arbitrary
        // event payloads into the benchmark report, or treat a reset as success.
        if (id === undefined && (
          (type === 'closed' && ['stream_unavailable', 'access_revoked', 'protocol_error',
            'storage_corrupted', 'journal_format_unsupported'].includes(data?.reason)) ||
          (type === 'reset' && ['history_changed', 'history_gap'].includes(data?.reason))
        )) failureCategory = `${type}_${data.reason}`;
        throw new BenchmarkError('SSE closed or invalid event');
      }
    }
    failureCategory = 'eof';
    check(abort.signal.aborted, 'SSE disconnected');
  })().catch(() => {
    if (!abort.signal.aborted) {
      state.broken = true;
      state.failure = { category: failureCategory, observed_ms: performance.now() };
    }
    opened.resolve(false);
    completion.resolve(false);
  });
  return {
    state, opened: opened.promise, completed: completion.promise,
    async close() {
      // A live response may remain idle after the final frame. Cancel the
      // pending body read as well as the request so cleanup is bounded by I/O.
      const cancelled = reader?.cancel().catch(() => {});
      abort.abort();
      await task;
      await cancelled;
    },
  };
}

async function bounded(promise, ms) {
  const controller = new AbortController();
  try { return await Promise.race([promise, delay(ms, false, { signal: controller.signal })]); }
  finally { controller.abort(); }
}

function request(base, token, path, body, timeoutMs = 15_000, signal) {
  const timeout = AbortSignal.timeout(timeoutMs);
  return fetch(`${base}${path}`, { method: body === undefined ? 'GET' : 'POST', redirect: 'error',
    signal: signal ? AbortSignal.any([timeout, signal]) : timeout, headers: { ...(token ? { authorization: `Bearer ${token}` } : {}),
      ...(body === undefined ? {} : { 'content-type': 'application/json' }) },
    body: body === undefined ? undefined : JSON.stringify(body) });
}

async function requestJson(base, token, path, body, signal) {
  try {
    const result = await request(base, token, path, body, undefined, signal);
    if (!result.ok) {
      const failure = new BenchmarkError(`${path} HTTP ${result.status}`);
      failure.httpStatus = result.status;
      const length = Number(result.headers.get('content-length'));
      if (length > 0 && length <= 4096 && result.headers.get('content-type')?.startsWith('application/json')) {
        failure.publicCode = publicErrorCode(await result.json().catch(() => null));
      } else await result.body?.cancel();
      throw failure;
    }
    return await result.json();
  } catch (error) {
    throw error instanceof BenchmarkError ? error : new BenchmarkError(`${path} failed`);
  }
}

async function waitReady(engine, backend) {
  const deadline = performance.now() + 30_000;
  let ready;
  while (performance.now() < deadline) {
    const res = await request(engine.baseUrl, null, '/readyz');
    const value = await res.json();
    if (res.ok && value.ok === true && value.checks?.store === true && value.checks?.realtime === true &&
      value.checks?.patrol === true && value.checks?.recovery === true) { ready = value; break; }
    await delay(100);
  }
  check(ready, 'private cloud engine did not become ready');
  const health = await requestJson(engine.baseUrl, null, '/healthz');
  check(health.ok === true && health.components?.store === backend &&
    ready.configuration?.local_devices?.allowed === false &&
    Number.isSafeInteger(ready.diagnostics?.tokio_worker_threads) && ready.diagnostics.tokio_worker_threads > 0,
  'engine did not report the requested cloud backend and Tokio workers');
  return ready.diagnostics.tokio_worker_threads;
}

async function loadCounter(read) {
  try { return { value: await read(), missing: null }; }
  catch { return { value: null, missing: 'fixture counter probe unavailable' }; }
}

function usageBetween(before, after) {
  if (!before.value || !after.value) return { delta: null, missing: before.missing ?? after.missing };
  const a = before.value, b = after.value;
  if (a.reset !== b.reset || b.gauge.uptime_s < a.gauge.uptime_s) return { delta: null, missing: 'counter source restarted or reset' };
  const start = { ...a.counters };
  // Redis does not emit a commandstats key until its first use.
  for (const name of Object.keys(b.counters)) if (name.startsWith('cmdstat_') && !Object.hasOwn(start, name)) start[name] = 0;
  return { delta: counterDelta(start, b.counters), before: a.gauge, after: b.gauge, missing: null };
}

export function waveStatements(settings, fixtures, delta, digests) {
  if (!settings.sampleMysqlStatements) {
    return ['steps', 'workflow', 'coordination'].includes(settings.workload) ? fixtures.statementCounts(delta) : null;
  }
  // The isolated MySQL fixture has only one binary-protocol client (the engine).
  // MySQL 8.4 omits COM_STMT_EXECUTE from schema digests. Count those executions
  // once, regardless of whether the server also emits EXECUTE digest rows.
  const totals = statementTotals(digests);
  const binary = delta?.Com_stmt_execute;
  if (!totals || !Number.isSafeInteger(binary) || binary < 0) return null;
  const visible = digests.reduce((n, row) => n + (row.statement.startsWith('EXECUTE ') ? row.count : 0), 0);
  if (visible > binary) return null;
  const unclassified = binary - visible;
  if (!unclassified) return totals;
  return { ...totals, total: totals.total + unclassified, unclassified,
    reads: null, writes: null, with_statements: null };
}

export function publicationDelta(before, after) {
  const delta = {};
  for (const channel of ['docs', 'live', 'hints']) {
    delta[channel] = {};
    for (const field of ['count', 'bytes', 'unconfirmed']) {
      const a = before?.[channel]?.[field], b = after?.[channel]?.[field];
      if (!Number.isSafeInteger(a) || !Number.isSafeInteger(b) || a < 0 || a > b) return null;
      delta[channel][field] = b - a;
    }
  }
  return delta;
}

// The wait counters the engine's trace declares (slow-wave diagnosis, W13:
// the delivery pump's own counters). A name is a declaration by the producer;
// a reader that meets any other name, or misses one, has an unknown vocabulary
// on one side of the wave and reports the whole difference unknown rather than
// guess. The pump names, in the order the engine declares them:
//   deliver_admission  a delivery waiting for its session's local admission gate
//   deliver_apply     the whole apply call: routing read, group wait, group write
//   deliver_resolve   the separate wait-resolution write transaction
//   deliver_whole     one delivery end to end, from entering `deliver` to its effect
//   hint_forward      one hint waiting for the single bus publish and its publish
const WAIT_COUNTERS = ['redis_slot', 'redis_capacity', 'wake_queue', 'live_join',
  'deliver_admission', 'deliver_apply', 'deliver_resolve', 'deliver_whole', 'hint_forward'];

// The dispatcher and delivery-pump gauges, a second closed vocabulary. Each is
// a high-water mark since the previous probe read. An engine or probe without
// them, or one reporting a name this reader does not know, leaves the evidence
// absent (`null`) rather than partly read.
const QUEUE_DEPTHS = ['pending_wakes', 'active', 'deferred_wakes', 'pump_active', 'pump_pending'];
const PUMP_FIELDS = ['count', 'total_ns', 'max_ns', 'rows', 'max_rows'];

export function queueDepthWave(queue) {
  if (!queue || typeof queue !== 'object' || Array.isArray(queue)
    || Object.keys(queue).length !== QUEUE_DEPTHS.length) return null;
  for (const name of QUEUE_DEPTHS) {
    const value = queue[name];
    if (!Number.isSafeInteger(value) || value < 0) return null;
  }
  return Object.fromEntries(QUEUE_DEPTHS.map(name => [name, queue[name]]));
}

// Each counter is monotonic for the life of one engine process, so one wave's
// waits are the difference between the probe before and after it. `max_ns` is
// a high-water mark: the wave reports the ending mark, and a reader treats it
// as the longest wait so far, not necessarily inside this wave. A counter that
// moved backwards, a total below its count, or a missing probe is `null`.
export function waitCounterDelta(before, after) {
  if (!before || !after) return null;
  if (Object.keys(before).length !== WAIT_COUNTERS.length || Object.keys(after).length !== WAIT_COUNTERS.length) return null;
  const delta = {};
  for (const name of WAIT_COUNTERS) {
    const a = before[name], b = after[name];
    if (!a || !b || Object.keys(a).length !== 3 || Object.keys(b).length !== 3) return null;
    const sample = {};
    for (const field of ['count', 'total_ns', 'max_ns']) {
      if (!Number.isSafeInteger(a[field]) || !Number.isSafeInteger(b[field]) || a[field] < 0 || b[field] < 0) return null;
      sample[field] = field === 'max_ns' ? b[field] : b[field] - a[field];
    }
    if (sample.count < 0 || sample.total_ns < 0) return null;
    // Every sample is at least one nanosecond, so a wave cannot report more
    // waits than nanoseconds. (An idle wave reports 0 and 0.)
    if (sample.count > sample.total_ns) return null;
    delta[name] = sample;
  }
  return delta;
}

// W13: the delivery pump's page reads, a third closed vocabulary on the probe
// line. `count` pages were read for `total_ns` in all, the slowest taking
// `max_ns`; they returned `rows` reserved rows, the largest page `max_rows`.
// The totals reset on every probe read, so the "after" snapshot alone is the
// wave. Every field is a non-negative integer and the totals are consistent;
// anything else leaves the evidence absent, never partly read.
export function pumpPageWave(pump) {
  if (!pump || typeof pump !== 'object' || Array.isArray(pump)
    || Object.keys(pump).length !== PUMP_FIELDS.length) return null;
  for (const name of PUMP_FIELDS) {
    const value = pump[name];
    if (!Number.isSafeInteger(value) || value < 0) return null;
  }
  const { count, total_ns, max_ns, rows, max_rows } = pump;
  if (total_ns < max_ns || rows > count * max_rows) return null;
  return Object.fromEntries(PUMP_FIELDS.map(name => [name, pump[name]]));
}

function startSqlPoolSampler(sample, waveStarted, poolSize, steps) {
  const abort = new AbortController();
  const samples = [];
  let misses = 0;
  const intervalMs = steps ? 400 : 35;
  const task = (async () => {
    while (!abort.signal.aborted && samples.length + misses < (steps ? 4500 : 512)) {
      const sent = performance.now();
      try {
        const value = await sample();
        samples.push({ probe_sent_ms: sent - waveStarted, probe_received_ms: performance.now() - waveStarted, ...value });
      } catch { misses += 1; }
      await delay(intervalMs, undefined, { signal: abort.signal }).catch(() => {});
    }
  })();
  return { async finish() {
    abort.abort();
    await task;
    return { sample_delay_ms: intervalMs, misses,
      samples_with_all_connections_active: samples.filter(row => row.active === poolSize).length,
      max_connected: samples.length ? Math.max(...samples.map(row => row.connected)) : null,
      max_active: samples.length ? Math.max(...samples.map(row => row.active)) : null,
      over_configured_capacity_samples: samples.filter(row => row.connected > poolSize).length,
      samples };
  } };
}

async function runWave(context, size, withSse, number, sustainSeconds) {
  const diagnosticStarted = performance.now();
  const { engine, mock, fixtures, product, settings, root, device } = context;
  const steps = settings.workload === 'steps';
  const coordination = settings.workload === 'coordination';
  const workflow = coordination || settings.workload === 'workflow';
  const token = product.token(), base = engine.baseUrl;
  const nodes = context.nodes ?? [engine];
  const endpoint = i => nodes[i % nodes.length].baseUrl;
  const runs = Array.from({ length: size }, () => ({ request_id: `bench-${randomUUID()}`, errors: [] }));
  const projects = new Map();
  const create = async (row, ordinal) => {
    if (device) {
      const workspace = await realpath(await mkdtemp(join(root, 'project-')));
      const config = device.configFor(workspace, steps ? deviceIndex(ordinal) : ordinal);
      projects.set(row.request_id, { workspace, config, deviceId: config.devices.list[0].device_id });
    }
    try {
      const result = await requestJson(endpoint(ordinal), token, '/sessions/create', {
        request_id: row.request_id, main_agent_id: AGENT,
      });
      check(result.status === 'created' && result.request_id === row.request_id &&
        result.main_agent_id === AGENT && SESSION_ID.test(result.session_id), 'session creation mismatch');
      row.session_id = result.session_id;
    } catch (error) {
      row.errors.push('create_session');
      if (Number.isInteger(error.httpStatus)) row.create_http_status = error.httpStatus;
      if (error.publicCode) row.create_public_error = error.publicCode;
    }
  };
  // Provisioning is not the submission burst. Do not measure SQLite's create queue as Run capacity.
  const width = steps ? 12 : Math.min(size, 120);
  for (let i = 0; i < size; i += width) {
    await Promise.all(runs.slice(i, i + width).map((row, j) => create(row, i + j)));
  }
  const pending = runs.filter(row => row.session_id);
  if (sustainSeconds) check(pending.length === size, 'initial continuous sessions unavailable');
  const streams = [];
  const report = { number, node_count: nodes.length, requested: size, sse: withSse, runs, terminal_poll_queries: 0 };
  function recordSseFailures() {
    for (const [index, { state }] of streams.entries()) {
      if (state.failure) pending[index].sse_failure = { category: state.failure.category,
        wave_elapsed_ms: state.failure.observed_ms - diagnosticStarted };
    }
  }
  if (withSse) for (let i = 0; i < pending.length; i += width) {
    const batch = pending.slice(i, i + width).map((row, j) => stream(endpoint(i + j), token, row.session_id));
    streams.push(...batch);
    const opened = await bounded(Promise.all(batch.map(s => s.opened)), 35_000);
    if (!opened || !opened.every(Boolean)) {
      report.subscriptions_ready = streams.length - batch.length + (opened?.filter(Boolean).length ?? 0);
      break;
    }
    report.subscriptions_ready = streams.length;
  }
  if (withSse && (report.subscriptions_ready !== size || streams.some(s => s.state.broken))) {
    await Promise.all(streams.map(s => s.close()));
    recordSseFailures();
    for (const row of pending) row.errors.push('sse_snapshot_barrier');
    return report;
  }
  // Health probes run outside the SQL window so they do not inflate the step cost.
  async function probes() {
    // The private counter channel is sequential. Complete one probe before starting the next.
    const results = [];
    for (const node of nodes) results.push((await loadCounter(() => fixtures.publicationStats?.(node.baseUrl))).value);
    return results;
  }
  const beforeNodes = await probes();
  const [sqlBefore, redisBefore, statementsBefore] = await Promise.all([
    loadCounter(() => fixtures.sqlStats(base)), fixtures.redisStats ? loadCounter(fixtures.redisStats) : { missing: 'in-process bus' },
    settings.sampleMysqlStatements ? loadCounter(fixtures.mysqlStatements) : null,
  ]);
  const samplers = nodes.map(node => startResourceSampler(node.pid, root, steps ? 400 : 100));
  await Promise.all(samplers.map(s => s.ready));
  const waveStarted = performance.now();
  const driverElu = performance.eventLoopUtilization();
  const poolSampler = settings.sampleSqlPool ? startSqlPoolSampler(fixtures.sqlPoolSample, waveStarted, settings.poolSize * nodes.length, steps || !!sustainSeconds) : null;
  try {
    const submit = async (row, i) => {
      row.sent_ms = performance.now();
      try {
        const ack = await requestJson(endpoint(i), token, '/sessions/inputs/submit', {
          session_id: row.session_id, request_id: row.request_id,
          input: { kind: 'message', text: coordination ? COORDINATION_PROMPT : workflow || steps ? WORKFLOW_PROMPT : PROMPT },
          config: coordination ? coordinationConfig(mock.baseUrl, row.request_id) : workflow || steps
            ? workflowConfig(mock.baseUrl, row.request_id, projects.get(row.request_id).config, steps ? stepScenario : undefined)
            : benchmarkRunConfig(mock.baseUrl, row.request_id),
        });
        check(ack.status === 'accepted' && ack.request_id === row.request_id, 'message was not accepted');
        row.ack_ms = performance.now() - row.sent_ms;
      } catch (error) {
        row.errors.push('send_message');
        if (Number.isInteger(error.httpStatus)) row.message_http_status = error.httpStatus;
        if (error.publicCode) row.message_public_error = error.publicCode;
      }
    };
    if (sustainSeconds) {
      const slots = pending.map((row, i) => ({ id: row.session_id, row, ordinal: i, index: i, observer: streams[i] }));
      const load = await runClosedLoop({
        slots, seconds: sustainSeconds, timeoutMs: settings.timeoutMs,
        probe: ids => fixtures.terminals(ids),
        sample: ids => fixtures.executionHolders(ids, true),
        async prepare(ordinal) {
          const row = { request_id: 'bench-' + randomUUID(), errors: [] };
          await create(row, ordinal);
          check(row.session_id, 'replacement session unavailable');
          const observer = withSse ? stream(endpoint(ordinal), token, row.session_id) : null;
          if (observer && !await bounded(observer.opened, 15000)) {
            await observer.close();
            throw new BenchmarkError('replacement subscription unavailable');
          }
          return { id: row.session_id, row, ordinal, observer };
        },
        async launch(slot) {
          if (slot.index === undefined) {
            slot.index = pending.push(slot.row) - 1;
            runs.push(slot.row);
            if (withSse) streams.push(slot.observer);
          }
          await submit(slot.row, slot.ordinal);
          check(!slot.row.errors.length, 'continuous submission failed');
        },
        async retire({ observer, index }) {
          if (!observer) return;
          await bounded(observer.completed, 3000);
          await observer.close();
          streams[index] = { state: observer.state, completed: Promise.resolve(), close: async () => {} };
        },
        dispose: slot => slot.observer?.close(),
      });
      report.terminal_poll_queries = load.terminal_polls;
      report.lease_poll_queries = load.leases.length;
      report.lease_holders = load.leases.find(entry => entry.holders.length === nodes.length)?.holders.map(h => h.id) ?? [];
      report.undrained = load.undrained;
      report.requested = runs.length;
      report.sustained = load;
    } else {
      await Promise.all(pending.map(submit));
      // A rejected burst must not spend the entire long-run timeout waiting for Runs
      // that were never accepted. Stop after this wave when the outcome is ambiguous.
      const accepted = steps ? pending.filter(row => !row.errors.includes('send_message')) : pending;
      const remaining = new Map(accepted.map(row => [row.session_id, row]));
      while (remaining.size && performance.now() < waveStarted + settings.timeoutMs) {
        const exit = engine.exit();
        if (exit) {
          report.engine_exit = exit;
          break;
        }
        report.terminal_poll_queries += 1;
        let seen;
        try {
          const ids = [...remaining.keys()];
          if (settings.scaleOut && (report.lease_holders?.length ?? 0) < nodes.length &&
              report.terminal_poll_queries <= 8) {
            // No union across probes. Node changes across time do not prove overlap.
            report.lease_poll_queries = (report.lease_poll_queries ?? 0) + 1;
            [seen, report.lease_holders] = await Promise.all([fixtures.terminals(ids), fixtures.executionHolders(ids)]);
          } else {
            seen = await fixtures.terminals(ids);
          }
        }
        catch (error) {
          const wave_elapsed_ms = performance.now() - diagnosticStarted;
          const exit = engine.exit();
          report.terminal_probe = 'unavailable';
          report.terminal_probe_diagnostic = {
            ...(error instanceof FixtureCommandError ? error.diagnostic : { category: 'probe_failed', code: null, signal: null }),
            wave_elapsed_ms, engine_exit: exit,
          };
          if (exit) report.engine_exit = exit;
          break;
        }
        const observed = performance.now();
        for (const id of seen) {
          const row = remaining.get(id);
          if (!row) continue;
          row.sent_to_sql_observed_ms = observed - row.sent_ms;
          remaining.delete(id);
        }
        if (remaining.size) await delay(75);
      }
      for (const row of remaining.values()) row.errors.push('durable_terminal_unobserved');
      // Later waves cannot share the same node with a cohort that may still be running.
      report.undrained = remaining.size + pending.length - accepted.length;
    }
    report.driver_window_ms = performance.now() - waveStarted;
    report.generator_event_loop_utilization = performance.eventLoopUtilization(driverElu).utilization;
    // Include delivery of SSE terminal revisions in usage. Client latency still ends at the independent SQL read.
    if (withSse) await bounded(Promise.all(streams.map(s => s.completed)), steps ? 15_000 : 3_000);
    report.counter_window_ms = performance.now() - waveStarted;
    const [resources, poolActivity] = await Promise.all([Promise.all(samplers.map(s => s.finish())), poolSampler?.finish()]);
    report.resources = resources[0];
    if (settings.scaleOut) report.node_resources = resources;
    if (poolActivity) report.sql_pool_activity = poolActivity;
    const [sqlAfter, redisAfter, statementsAfter] = await Promise.all([
      loadCounter(() => fixtures.sqlStats(base)), fixtures.redisStats ? loadCounter(fixtures.redisStats) : { missing: 'in-process bus' },
      settings.sampleMysqlStatements ? loadCounter(fixtures.mysqlStatements) : null,
    ]);
    report.sql = usageBetween(sqlBefore, sqlAfter);
    report.redis = usageBetween(redisBefore, redisAfter);
    const afterNodes = await probes();
    const telemetry = nodes.map(({ pid }, i) => ({ pid,
      publications: publicationDelta(beforeNodes[i], afterNodes[i]),
      waits: waitCounterDelta(beforeNodes[i]?.waits, afterNodes[i]?.waits),
      queue: queueDepthWave(afterNodes[i]?.queue), pump: pumpPageWave(afterNodes[i]?.pump),
    }));
    if (settings.scaleOut) report.nodes = telemetry;
    report.redis.publications = telemetry.every(n => n.publications)
      ? Object.fromEntries(['docs', 'live', 'hints'].map(k => [k, Object.fromEntries(
        ['count', 'bytes', 'unconfirmed'].map(f => [f, telemetry.reduce((s, n) => s + n.publications[k][f], 0)]))]))
      : null;
    // Slow-wave diagnosis. Wait counters are monotonic, so the wave is the
    // difference of the two probe snapshots the driver already takes. The
    // dispatcher gauges are high-water marks that each probe read resets, so
    // the "after" snapshot alone is the wave's maximum: no extra probe runs
    // inside the timing window. Absent on an engine or probe without them,
    // which is `null`, never a guess.
    if (nodes.length === 1) {
      report.wait_counters = telemetry[0].waits;
      report.queue_depth = telemetry[0].queue;
      report.pump_pages = telemetry[0].pump;
    }
    if (settings.sampleMysqlStatements) {
      report.mysql_statement_deltas = mysqlStatementDelta(statementsBefore.value, statementsAfter.value);
    }
    report.statements = waveStatements(settings, fixtures, report.sql.delta, report.mysql_statement_deltas);
    report.observers = { ready: streams.length, updated: streams.filter(s => s.state.updates > 0).length,
      completed: streams.filter(s => s.state.completedRun !== null).length,
      broken: streams.filter(s => s.state.broken).length, updates: streams.reduce((n, s) => n + s.state.updates, 0),
      live: streams.reduce((n, s) => n + s.state.live, 0), bytes: streams.reduce((n, s) => n + s.state.bytes, 0) };
    let facts = [];
    try { if (!sustainSeconds && pending.length) facts = steps ? await fixtures.stepFacts(pending.map(row => row.session_id))
      : await fixtures.facts(pending.map(row => row.session_id), workflow); }
    catch { report.journal_probe = 'unavailable'; }
    const calls = mock.calls.splice(0);
    if (steps) {
      const responses = calls.filter(c => c.finished && c.status === 200 && Number.isFinite(c.response_end_ms));
      const elapsed = responses.map(c => c.response_end_ms - c.body_end_ms);
      report.model_stream = { requests: calls.length,
        first_frame_ms: percentiles(responses.filter(c => Number.isFinite(c.first_frame_ms)).map(c => c.first_frame_ms - c.body_end_ms)),
        finish_ms: percentiles(elapsed), over_one_second: elapsed.filter(t => t > 1000).length,
        max_ms: elapsed.length ? Math.max(...elapsed) : null,
        incremental: responses.filter(c => c.stream_completed && c.deltas >= 2 && c.frames >= 6).length };
    }
    const ids = new Set(pending.map(row => row.request_id));
    report.unattributed_model_http = calls.filter(call => !ids.has(call.request_id)).length;
    const intervals = [];
    const childIntervals = [];
    const byRequest = Map.groupBy(calls, call => call.request_id);
    let bySession = Map.groupBy(facts, fact => fact.session_id);
    for (const [index, row] of pending.entries()) {
      if (sustainSeconds && index % 32 === 0) {
        // Bound live journal data independently of the sustained duration.
        bySession = Map.groupBy(await fixtures.facts(pending.slice(index, index + 32).map(r => r.session_id), true),
          fact => fact.session_id);
      }
      const cohort = byRequest.get(row.request_id) ?? [];
      const sessionFacts = bySession.get(row.session_id) ?? [];
      if (!report.journal_probe) row.completed_steps = sessionFacts.filter(f => f.kind === 'step.ended' &&
        (steps ? f.outcome : f.content?.outcome) === 'completed').length;
      const project = projects.get(row.request_id);
      const journal = coordination ? validateCoordinationJournal(sessionFacts, row)
        : steps ? validateSteps(sessionFacts, row.request_id, settings.stepsPerSession) : workflow
        ? validateWorkflowJournal(sessionFacts, row, project, nodes.length > 1) : validateJournal(sessionFacts, row.request_id);
      const mockError = coordination ? validateCoordinationMock(cohort, row.request_id, journal.child?.agent_id)
        : steps ? validateStepCalls(cohort, settings.mockDelayMs, settings.stepsPerSession) : workflow
        ? validateWorkflowMock(cohort, row.request_id, journal.child?.agent_id, project, journal.coldChild, journal.coldResume) : validateMock(cohort, row.request_id);
      if (mockError) {
        row.errors.push(mockError);
        if (workflow) {
          row.mock_http_attempts = summarizeWorkflowAttempts(cohort);
          row.model_call_outcomes = summarizeWorkflowModelCalls(sessionFacts);
        }
      } else {
        const { body_end_ms, response_write_ms, bytes } = cohort[0];
        const response_end_ms = cohort[0].response_end_ms;
        row.mock_http = { request_bytes: bytes, body_end_ms, response_write_ms, response_end_ms,
          body_end_to_write_ms: response_write_ms - body_end_ms, body_end_to_finish_ms: response_end_ms - body_end_ms };
        if (workflow || steps) {
          row.mock_http.rounds = cohort.length;
          const modelSpans = cohort.map(call => ({ id: row.session_id, start: call.body_end_ms, end: call.response_end_ms }));
          if (steps && settings.mockDelayMs === 0) {
            row.mock_http.first_ms = Math.min(...modelSpans.map(span => span.start));
            row.mock_http.last_ms = Math.max(...modelSpans.map(span => span.end));
          }
          intervals.push(...modelSpans);
          childIntervals.push(...modelSpans.filter((_, i) => cohort[i].scenario === (coordination ? 'benchmark-coordination-child' : 'benchmark-workflow-child')));
        } else intervals.push({ id: row.session_id, start: body_end_ms, end: response_end_ms });
      }
      if (journal.error) {
        row.errors.push(journal.error);
        if (journal.diagnostic) row.workflow_journal_outcomes = journal.diagnostic;
      } else {
        row.run_id = journal.run_id;
        row.terminal_seq = journal.terminal_seq;
        if (workflow) {
          row.child = journal.child;
          if (settings.scaleOut && !sustainSeconds) {
            const ordered = sessionFacts.toSorted((a, b) => a.seq - b.seq);
            const start = ordered[0].occurred_at;
            row.journal_ms = ordered.map(f => [f.kind, f.agent_id === AGENT ? 'parent' : 'child', f.step,
              Math.round((f.occurred_at - start) * 1000)]);
          }
          if (journal.coldChild) row.child_cold_device = true;
          if (journal.coldResume) row.resumed_cold_device = true;
          row.child_result_seq = journal.return_seq;
          row.handoff_fact = journal.handoff_fact;
        }
      }
      if (steps && !await validateStepFile(project.workspace, settings.stepsPerSession)) row.errors.push('step_file_bytes');
      if (workflow && !coordination && !await validateWorkflowFile(project.workspace)) row.errors.push('workflow_file_bytes');
      if (withSse) {
        const observer = streams[index].state;
        // A failed intermediate tool must fail the wave, but does not by itself prove an SSE loss.
        const ends = steps ? sessionFacts.filter(f => f.agent_id === AGENT && f.kind === 'run.ended') : [];
        const terminal = steps && ends.length === 1 ? ends[0] : null;
        const terminalMatched = observer.completedRun !== null && observer.completedRun.id === (terminal?.run_id ?? row.run_id) &&
          observer.completedRun.rev === (terminal?.seq ?? row.terminal_seq);
        row.sse_observation = { opening_revision: observer.first, latest_revision: observer.latest,
          terminal_revision: observer.completedRun?.rev ?? null, terminal_matched: terminalMatched, disconnected: observer.broken };
        if (!terminalMatched || observer.broken) row.errors.push('sse_terminal_unproven');
      }
      if (sustainSeconds) {
        row.offset_ms = row.sent_ms - report.sustained.start_ms;
        delete row.mock_http;
      } else delete row.sent_ms;
    }
    if (sustainSeconds) {
      const load = report.sustained;
      load.windows = sustainedWindows(pending, load, percentiles);
      for (const row of pending) delete row.sent_ms;
      delete load.start_ms;
    }
    report.mock_peak_distinct = peakDistinct(intervals);
    if (workflow) {
      report.child_model_peak_distinct = peakDistinct(childIntervals);
      report.model_http_requests = calls.length;
      report.workflow_chains_verified = pending.filter(row => row.errors.length === 0).length;
    }
    return report;
  } finally {
    await Promise.all(streams.map(s => s.close()));
    recordSseFailures();
    if (!report.resources) await Promise.all(samplers.map(s => s.finish()));
    if (poolSampler && !report.sql_pool_activity) await poolSampler.finish();
  }
}

export function unboundEngineTrace(entries) {
  if (!Array.isArray(entries)) return null;
  return entries.filter(entry => entry?.type === 'run'
    && /^[a-f0-9]{64}$/.test(entry?.admission) && /^[a-f0-9]{64}$/.test(entry?.execution));
}

export function schedule(baselineWaves, stressWaves, staircase) {
  const waves = [];
  if (staircase) {
    for (const size of staircase) {
      const count = staircase.length > 1 && size === staircase[0] ? baselineWaves : stressWaves;
      for (let i = 0; i < count; i += 1) {
        const order = i % 2 ? [true, false] : [false, true];
        for (const sse of order) waves.push({ size, sse });
      }
    }
    return waves;
  }
  // Spread 120-way waves across the repeated 2-way waves. Rotate SSE order.
  for (let i = 0; i < baselineWaves; i += 1) {
    const stress = Math.floor((i + 1) * stressWaves / baselineWaves) - Math.floor(i * stressWaves / baselineWaves);
    const order = i % 2 ? [true, false] : [false, true];
    for (const sse of order) waves.push({ size: 2, sse });
    for (let j = 0; j < stress; j += 1) for (const sse of order.slice().reverse()) waves.push({ size: 120, sse });
  }
  return waves;
}

/// Warm-up waves: every level in each SSE mode, N times, before the measured schedule.
/// They are never part of `schedule()`: `summarize()` checks the measured waves against
/// that plan, so warm-up must stay outside it. Without a staircase only the 2-way level
/// is warmed, matching the level every later wave starts from.
export function warmupSchedule(warmupWaves, staircase) {
  const waves = [];
  const levels = staircase ?? [2];
  for (let i = 0; i < warmupWaves; i += 1) {
    const order = i % 2 ? [true, false] : [false, true];
    for (const size of levels) for (const sse of order) waves.push({ size, sse });
  }
  return waves;
}

// The instant Mock ends each response in one write. Multiple Run lifetimes
// can overlap even when no two HTTP calls do. Both endpoints below come from
// the same Mock process clock; this is not a CPU or HTTP concurrency measure.
function instantDiagnostic(waves, stepCount, completePlan) {
  const peaks = waves.map(w => peakDistinct(w.runs.flatMap(row => row.session_id && row.mock_http ?
    [{ id: row.session_id, start: row.mock_http.first_ms, end: row.mock_http.last_ms }] : [])));
  const complete = completePlan && waves.length > 0 && waves.every((w, i) =>
    w.runs.length === w.requested && peaks[i] === w.requested && w.undrained === 0 &&
    w.unattributed_model_http === 0 && w.model_stream?.requests === w.requested * stepCount &&
    w.observers?.ready === (w.sse ? w.requested : 0) && w.observers.broken === 0 &&
    w.runs.every(row => !row.errors.length && row.completed_steps === stepCount && row.mock_http?.rounds === stepCount &&
      row.sent_to_sql_observed_ms > 0 && (!w.sse || (row.sse_observation?.terminal_matched && !row.sse_observation.disconnected))));
  const steps = complete ? waves.reduce((n, w) => n + w.requested * stepCount, 0) : null;
  return { session_span_min_wave_peak: peaks.length ? Math.min(...peaks) : null, ...stepCounters(waves, steps) };
}

// `engine` is `{ pids, endpoint_fixed }`: the engine processes this run itself started and
// whether they kept one fixed endpoint. Callers that omit it make no single-process claim, so
// a missing engine trace then cannot be backed by independent proof and still blocks.
export function summarize(waves, malformedTrace = 0, allocationChanged = false, staircase, plan, engine) {
  const enginePids = engine?.pids?.length ?? 0;
  const endpointFixed = engine?.endpoint_fixed === true;
  const configuration = engine?.configuration;
  const missingWave = plan && (waves.length !== plan.length || plan.some(({ size, sse }, index) => {
    const wave = waves[index];
    return wave.number !== index + 1 || wave.requested !== size || wave.sse !== sse || wave.runs.length !== size;
  }));
  const nodeIds = [...new Set(waves.flatMap(w => w.runs).flatMap(row => row.timing ? [row.timing.node_id] : []))].sort();
  const groups = [];
  const comparisons = [];
  for (const sse of [false, true]) {
    const cells = (staircase ?? [2, 120]).map(requested => {
      const selected = waves.filter(w => w.sse === sse && w.requested === requested);
      const rows = selected.flatMap(w => w.runs);
      const good = rows.filter(row => row.errors.length === 0);
      const peaks = selected.map(w => w.mock_peak_distinct).filter(Number.isSafeInteger);
      return { sse, requested, waves: selected.length, sessions: rows.length, failed: rows.length - good.length,
        unexpected_model_http: selected.reduce((n, w) => n + (w.unattributed_model_http ?? 0), 0),
        incomplete_store_runs: good.filter(row => row.store_timing_missing).length,
        incomplete_mysql_statement_waves: selected.filter(w => w.mysql_statement_deltas === null).length,
        actual_concurrency_waves_measured: peaks.length,
        actual_concurrency_peak: peaks.length ? Math.max(...peaks) : null,
        actual_concurrency_min_wave_peak: peaks.length ? Math.min(...peaks) : null,
        throughput_sessions_per_second: selected.every(w => w.driver_window_ms > 0) && selected.length
          ? 1000 * good.length / selected.reduce((n, w) => n + w.driver_window_ms, 0) : null,
        client_send_to_observed_sql_ms: percentiles(good.flatMap(row => row.sent_to_sql_observed_ms == null ? [] : [row.sent_to_sql_observed_ms])),
        client_send_to_ack_ms: percentiles(good.flatMap(row => row.ack_ms == null ? [] : [row.ack_ms])),
        engine_admission_to_durable_ms: percentiles(good.flatMap(row => row.timing ? [row.timing.admitted_to_commit_ms] : [])),
        engine_excluding_external_wait_ms: percentiles(good.flatMap(row =>
          Number.isFinite(row.timing?.engine_ms) ? [row.timing.engine_ms] : [])),
        ...engineTimingSummary(good, configuration?.workload),
        ...(selected.some(wave => Object.hasOwn(wave, 'workflow_chains_verified')) && {
          workflow_chains_verified: selected.reduce((count, wave) => count + (wave.workflow_chains_verified ?? 0), 0),
          model_http_requests: selected.reduce((count, wave) => count + (wave.model_http_requests ?? 0), 0),
          child_model_peak_distinct: Math.max(...selected.map(wave => wave.child_model_peak_distinct ?? 0)),
          child_model_min_wave_peak: Math.min(...selected.map(wave => wave.child_model_peak_distinct ?? 0)),
          workflow_timing_segments_ms: { ...workflowSegments(good), ...summarizeWorkflowHandoff(selected, percentiles) },
          external_wait_union_ms: percentiles(good.flatMap(row =>
            Number.isFinite(row.timing?.external_wait_ms) ? [row.timing.external_wait_ms] : [])),
        }),
        store_call_timings: summarizeSqlSamples(good, percentiles),
        // One physical commit, start or read, counted once by its leader, for every workload.
        batch_shape: summarizeBatchShape(good, percentiles),
        mysql_statement_counts: summarizeMysqlStatementCounts(selected),
        metrics: groupMetrics(selected),
        ...(configuration?.workload === 'steps' && configuration.mockDelayMs === 0 && {
          instant_diagnostic: instantDiagnostic(selected, configuration.stepsPerSession,
            !missingWave && !allocationChanged && enginePids === 1 && endpointFixed),
        }),
        lease_status_reads: summarizeLeaseReadCounts(good),
      };
    });
    groups.push(...cells);
    const [base, ...stressCells] = cells;
    // A targeted diagnostic still needs the full correctness and coverage checks.
    const standalone = cells.length === 1;
    for (const stress of standalone ? [base] : stressCells) {
      const pair = standalone ? [base] : [base, stress];
      // Acceptance evidence. Every item here is required before an end-to-end ratio may be
      // judged, and each is proven independently of the engine bench trace: execution from the
      // journal, mock and SSE validation; concurrency from Mock HTTP intervals; latency from the
      // driver clock and the read-only SQL observer; one node from the single engine PID.
      const missing = [];
      // Engine-only timing gaps. These blank the diagnostic engine_ratio but never block the
      // end-to-end gate: engine timing is no longer a release gate.
      const engineMissing = [];
      // Optional --sample-* diagnostics that were requested but incomplete.
      const diagnosticMissing = [];
      if (configuration?.workload === 'steps') {
        if (pair.some(c => !c.metrics.sql_per_step)) missing.push('statement_counts_incomplete');
        if (pair.some(c => c.metrics.engine.avg_cpu_cores === null || c.metrics.engine.peak_rss_bytes === null)) {
          missing.push('engine_resources_incomplete');
        }
        if (configuration.backend !== 'sqlite' && pair.some(c => !c.metrics.pool || !c.metrics.redis_per_step)) {
          missing.push('server_counters_incomplete');
        }
      }
      if (pair.some(c => !c.waves) || missingWave) missing.push('wave_missing');
      if (pair.some(c => c.actual_concurrency_waves_measured !== c.waves || c.actual_concurrency_min_wave_peak !== c.requested)) {
        missing.push('requested_concurrency_unproven');
      }
      if (pair.some(c => c.engine_excluding_external_wait_ms.samples !== c.sessions)) engineMissing.push('trace_incomplete');
      if (malformedTrace) engineMissing.push('malformed_trace');
      if (pair.some(c => c.incomplete_store_runs)) diagnosticMissing.push('store_phases_incomplete');
      if (pair.some(c => c.incomplete_mysql_statement_waves)) diagnosticMissing.push('mysql_statements_incomplete');
      // One engine process serves every wave. The trace's node_id is a cross-check on that fact,
      // so a trace that names more than one node contradicts it and blocks, while a trace that is
      // simply absent leaves the single-PID proof standing — but only when this run started
      // exactly one engine and it kept one fixed endpoint.
      if (nodeIds.length > 1 || !(enginePids === 1 && endpointFixed)) missing.push('one_trace_node_unproven');
      if (allocationChanged) missing.push('node_resource_allocation_changed');
      if (!(base.engine_excluding_external_wait_ms.p95 > 0)) engineMissing.push('baseline_p95_unavailable');
      // The gate compares end-to-end p95. The client-observed interval covers every validated
      // success, so its sample count must equal the session count before a ratio may be judged.
      if (pair.some(c => c.client_send_to_observed_sql_ms.samples !== c.sessions)) missing.push('client_timing_incomplete');
      if (!(base.client_send_to_observed_sql_ms.p95 > 0)) missing.push('baseline_client_p95_unavailable');
      const failed = pair.some(c => c.failed || c.unexpected_model_http);
      const engineRatio = !standalone && !failed && missing.length === 0 && engineMissing.length === 0
        ? stress.engine_excluding_external_wait_ms.p95 / base.engine_excluding_external_wait_ms.p95 : null;
      const ratio = !standalone && !failed && missing.length === 0
        ? stress.client_send_to_observed_sql_ms.p95 / base.client_send_to_observed_sql_ms.p95 : null;
      // Diagnostic staircases have no gate. Levels 32 and 120 carry the published limits so a
      // staircase that includes them reports pass/fail like the dedicated 2/120 run does.
      const limit = base.requested !== 2 ? null : staircase ? comparisonLimits[stress.requested] ?? null : comparisonLimit;
      const status = failed ? 'fail' : ratio === null ? 'incomplete' : limit === null || ratio <= limit ? 'pass' : 'fail';
      if (standalone) {
        base.missing = missing;
        base.status = failed ? 'fail' : missing.length ? 'incomplete' : 'pass';
        continue;
      }
      comparisons.push({ sse, ...(staircase && { requested: stress.requested }), limit, ratio, engine_ratio: engineRatio,
        missing, engine_missing: engineMissing, diagnostic_missing: diagnosticMissing, status });
    }
  }
  const judgments = staircase?.length === 1 ? groups : comparisons;
  return { groups, comparisons, node_ids_from_trace: nodeIds, malformed_trace_lines: malformedTrace,
    ...releaseEvidence(comparisons, { configuration }),
    status: judgments.some(c => c.status === 'fail') ? 'fail' : judgments.length && judgments.every(c => c.status === 'pass') ? 'pass' : 'incomplete' };
}

// Whether a run may be read as release evidence for the published gate. This is a declaration,
// not a second verdict: `status` keeps its meaning for every workload and CLI, and diagnostic
// runs still exit 0 when their measurements are complete. `complete` is true only when the run
// used the published load and every published level passed its limit in BOTH SSE modes. It never
// overrides `status`; a release claim needs `release_evidence.complete` on top of `status: pass`.
export function releaseEvidence(comparisons, { configuration, staircase } = {}) {
  const workload = configuration?.workload ?? 'basic';
  const mockDelayMs = configuration?.mockDelayMs ?? null;
  const gaps = [];
  if (workload !== 'workflow') gaps.push('workload_not_workflow');
  // The published load is the workflow with about one second per model round.
  if (mockDelayMs !== 1000) gaps.push('mock_delay_not_1000ms');
  const levels = Object.keys(comparisonLimits).map(Number).sort((a, b) => a - b);
  const levelsJudged = [];
  for (const level of levels) {
    // A dedicated 2/120 run judges 120 for every SSE mode; a staircase names its levels.
    const cells = comparisons.filter(c => (c.requested ?? 120) === level && c.limit !== null);
    if (!cells.length) { gaps.push(`level_${level}_not_judged`); continue; }
    levelsJudged.push(level);
    // Both published SSE modes must exist and pass at this level.
    const sseModes = [false, true];
    if (sseModes.some(sse => !cells.some(c => c.sse === sse && c.status === 'pass'))) {
      gaps.push(`level_${level}_not_pass_in_both_sse_modes`);
    }
  }
  return { release_evidence: { workload, mock_delay_ms: mockDelayMs, levels_judged: levelsJudged,
    complete: gaps.length === 0, gaps } };
}

const attribution = {
  model: 'One real Responses HTTP call per session. The same prompt, scenario, model and delay are used in every wave. The fixed-length request header joins HTTP to the journal. The request allows only Read and declares no Device or workspace, so the model receives no tool definitions.',
  end_to_end: 'The release gate. Client send to read-only SQL observer receipt, model and tool waits included with nothing subtracted. It also includes client scheduling, HTTP, terminal polling and the observer SQL round trip. The latter is an upper bound for the server interval. Reported p50/p95/p99 over fully validated successes.',
  engine: 'Diagnostic only, not a gate. HTTP entry through durable COMMIT less the union of external waits on the same monotonic clock. Response-head and response-body waits are intervals when model HTTP is pending, through first wake or the next poll or cancellation if no wake was observed. Pending connection and transport I/O are assigned to the model. Time from wake to the next Run poll, request serialization, response parsing, SQL pool/queries and commit remain included. Transport work before a wake is not separately attributable. Journal sequence establishes order independently of timing.',
  concurrency: 'Lower bound from distinct validated sessions with overlapping Mock intervals from complete request body to the Mock finishing the streamed response. No response is held waiting for peers. Clock is local to the Mock process; these spans are never subtracted from engine timing.',
  windows: 'Session creation, SSE opening, and full journal validation are outside latency timing. Both SSE modes include read-only terminal probes. Resource and counter windows include terminal SSE delivery when enabled. Process RSS is sampled.',
  timing_segments: 'Admission commit means the engine receipt before the wake hint. Run binding means the engine sees the newly Started receipt and binds the Run. Patrol can bind it before the admission task observes its receipt. That order leaves receipt-to-binding duration unavailable. Entry, binding, HTTP and commit sections include any work and queueing within their named endpoints.',
  sql: 'PostgreSQL database counters or MySQL server-wide counters on a dedicated fixture, including the terminal observer and engine patrol. Flush lag (PostgreSQL) and probe overhead can affect wave attribution. Step SQL counts use private PG top-level statements excluding driver SQL, or MySQL namespace digests plus undigested binary executions. Unknown read/write splits are null. These are not wire round trips.',
  sql_pool_activity: 'Optional diagnostic traffic samples client connections and active statements for the engine SQL namespace. The PostgreSQL sample counts heavyweight lock waits and MySQL counts InnoDB data-lock waits. Sample timestamps bracket the SQL read using the driver clock.',
  store_calls: 'Optional Store measurements use the engine clock. Checkout includes pool wait and connection preparation. Hold overlaps Begin, Lock, Work and Commit. On MySQL it stops at handoff to connection cleanup, while later checkouts can still wait for cleanup and the pool return ping. Lock measures client await time for the indicated lock queries. Counts are sampled spans, not SQL statement counts.',
  redis: 'Dedicated server INFO command counts and network bytes including observer INFO and background work. EVALSHA counts script invocations, not wire round trips. Private publisher snapshots report confirmed docs/live/hints payload bytes and unconfirmed attempts separately, never inferred from SSE.',
  percentile: 'Nearest rank over fully validated successes. For groups with missing timing the trace-based percentiles describe only the reported sample count. The gate ratio uses the end-to-end p95 and requires complete client coverage, concurrent-peak evidence in every wave, and one node proven by the single engine this run started; a trace that names two nodes contradicts that and blocks. The engine ratio is diagnostic and additionally requires complete engine trace coverage.',
};

async function benchmark(settings, options) {
  const root = await mkdtemp(join(tmpdir(), 'anywhere-engine-bench-'));
  const cleanup = [];
  let report;
  try {
    const binary = await pinBinary(settings, root);
    const sqlite = settings.backend === 'sqlite';
    const fixtures = sqlite ? await sqliteFixtures(root) : externalFixtures(settings, root, options);
    cleanup.push(() => fixtures.close());
    await fixtures.prepare();
    const sqlLimits = sqlite ? { value: null, missing: 'SQLite has no server pool' } : await loadCounter(fixtures.sqlLimits);
    if (!sqlite && options.minPoolSize > 1) {
      check(sqlLimits.value?.server_max_connections >= options.poolSize + 2,
        'SQL max_connections needs room for the business pool and both readiness and fixture probes');
    }
    const product = createProduct();
    const engine = await startEngine(binary, fixtures, root, options);
    let engineExit;
    const stopEngine = () => engineExit ??= engine.close();
    cleanup.push(async () => check((await stopEngine()).code === 0, 'cluster engine did not shut down cleanly'));
    const threads = await waitReady(engine, settings.backend);
    const sqlPoolAtReady = !sqlite && options.minPoolSize > 1 ? await fixtures.sqlPoolSample() : null;
    if (sqlPoolAtReady) {
      check(sqlPoolAtReady.connected >= options.minPoolSize && sqlPoolAtReady.connected <= options.poolSize,
        'the observed business pool at readiness does not match the declared minimum and cap');
    }
    await fixtures.seed(product.publicKey);
    const steps = options.workload === 'steps';
    const mock = await startMockWorker(options.mockDelayMs, root, options.stepsPerSession);
    cleanup.push(async () => check((await mock.close()).code === 0, 'Mock worker did not shut down cleanly'));
    const staircase = options.concurrencyStaircase;
    const order = schedule(options.baselineWaves, options.stressWaves, staircase);
    const workflow = options.workload === 'workflow';
    const deviceFixture = workflow || steps ? await import('./benchmark-engine-device.mjs') : null;
    const deviceSettings = deviceFixture?.deviceBinarySettings(process.env);
    const environment = await nodeResources(engine.pid);
    const nodes = [engine];
    const ctx = { engine, nodes, mock, fixtures, product, settings: options, root };
    const stops = [stopEngine];
    async function expandCluster() {
      while (nodes.length < 3) {
        const directory = await mkdtemp(join(root, 'peer-'));
        const peer = await startEngine(binary, fixtures, directory, options);
        let closing;
        const stop = () => closing ??= peer.close();
        cleanup.push(async () => check((await stop()).code === 0, 'peer did not shut down cleanly'));
        stops.push(stop);
        check(await waitReady(peer, settings.backend) === threads, 'node worker allocation differs');
        nodes.push(peer);
      }
    }
    if (steps) {
      ctx.device = await deviceFixture.startBenchmarkDevice(deviceSettings, root, engine.baseUrl, sharedDevices);
      cleanup.push(() => ctx.device.close());
      check(new Set(ctx.device.pids).size === sharedDevices, 'step matrix requires 100 distinct Devices');
    }
    // The engine caches verified HTTP Device facts by route and credential.
    // Each wave starts fresh listeners with fresh random credentials (even if
    // the OS recycles a port), then reaps them after its timing window.
    const runIsolatedWave = async (size, sse, number, sustained) => {
      if (options.scaleOut && size === 400) await expandCluster();
      let waveDevice;
      try {
        if (workflow) {
          waveDevice = await deviceFixture.startBenchmarkDevice(deviceSettings, root, engine.baseUrl, size);
          check(new Set(waveDevice.pids).size === size,
            'benchmark needs one fresh Device process per concurrent session in every wave');
        }
        const wave = await runWave({ ...ctx, device: waveDevice ?? ctx.device }, size, sse, number, sustained);
        if (steps) {
          wave.device_pool = 'shared';
          wave.device_count = sharedDevices;
          wave.distinct_devices_assigned = new Set(Array.from({ length: size }, (_, i) => deviceIndex(i))).size;
        }
        if (waveDevice) {
          wave.device_pool = 'cold_per_wave';
          wave.device_count = waveDevice.count;
          wave.device_pids = waveDevice.pids.slice();
        }
        return wave;
      } finally {
        if (waveDevice) await waveDevice.close();
      }
    };

    const waves = [];
    // Warm-up runs the same wave code on the same engine and is reported, never summarised.
    const warmupPlan = warmupSchedule(options.warmupWaves, options.scaleOut ? [1] : staircase);
    const warmup = [];
    let warmupFailed = false;
    for (const { size, sse } of warmupPlan) {
      const wave = await runIsolatedWave(size, sse, warmup.length + 1);
      const sseFailures = wave.runs.flatMap((row, index) => row.sse_failure ? [{ run: index + 1, ...row.sse_failure }] : []);
      warmup.push({ requested: size, sse, sessions: wave.runs.length,
        failed: wave.runs.filter(row => row.errors.length).length, undrained: wave.undrained,
        wall_ms: wave.driver_window_ms, ...(wave.device_pool && { device_pool: wave.device_pool,
          device_count: wave.device_count, device_pids: wave.device_pids }),
        ...(wave.engine_exit && { engine_exit: wave.engine_exit }),
        ...(wave.terminal_probe_diagnostic && { terminal_probe_diagnostic: wave.terminal_probe_diagnostic }),
        ...(sseFailures.length && { sse_failures: sseFailures }) });
      if (wave.undrained || (options.scaleOut && wave.workflow_chains_verified !== size)) { warmupFailed = true; break; }
    }
    if (!warmupFailed) for (const { size, sse } of order) {
      if (options.scaleOut && size === 400 && nodes.length === 1) {
        await expandCluster();
        for (const warm of warmupSchedule(options.warmupWaves, [400])) {
          const trial = await runIsolatedWave(400, warm.sse, warmup.length + 1);
          warmup.push({ requested: 400, sse: warm.sse, failed: 400 - trial.workflow_chains_verified,
            wall_ms: trial.driver_window_ms, undrained: trial.undrained });
          if (trial.workflow_chains_verified !== 400) { warmupFailed = true; break; }
        }
        if (warmupFailed) break;
      }
      const wave = await runIsolatedWave(size, sse, waves.length + 1, size === 400 && options.sustainSeconds);
      waves.push(wave);
      if (wave.undrained || (workflow && !options.scaleOut && wave.workflow_chains_verified !== size)) break;
    }
    const allocationChanged = (await Promise.all(nodes.map(n => nodeResources(n.pid))))
      .some(allocation => JSON.stringify(environment) !== JSON.stringify(allocation));
    // Child close drains both trace pipes, including late and duplicate records.
    await Promise.all(stops.map(stop => stop()));
    for (const wave of waves) {
      const engineWaits = [];
      for (const row of wave.runs) {
        if (steps) continue;
        const admission = row.session_id ? traceKey(row.session_id, AGENT, row.request_id) : null;
        const entries = admission ? nodes.flatMap(n => n.trace.get(admission) ?? []) : [];
        if (!row.run_id) {
          const trace = unboundEngineTrace(entries);
          if (trace) row.engine_trace = trace;
          continue;
        }
        const result = options.workload === 'workflow' || options.workload === 'coordination'
          ? validateWorkflowTiming(entries, row, options.sampleStorePhases, options.workload !== 'coordination')
          : validateTiming(entries, row, options.sampleStorePhases);
        row.timing = result.timing;
        row.timing_missing = result.reason;
        if (result.storeTimingMissing) row.store_timing_missing = result.storeTimingMissing;
        for (const span of row.timing?.external_waits ?? []) {
          if (span.kind === 'model') engineWaits.push({ id: admission, start: span.start_ns, end: span.end_ns });
        }
      }
      // Per-process monotonic clocks cannot be compared across engines.
      wave.engine_model_pending_peak = wave.node_count === 1 && engineWaits.length ? peakDistinct(engineWaits) : null;
    }
    report = { version: 1, backend: settings.backend, deployment: sqlite ? 'single' : 'cluster', build: settings.build,
      resource_allocation_changed: allocationChanged, skipped_waves: order.length - waves.length,
      binary_sha256: settings.sha256, configuration: { ...options,
        ...(options.workload === 'coordination' && { deviceCount: 0, childToolAllowlist: ['WaitMailbox'] }),
        toolAllowlist: options.workload === 'coordination' ? COORDINATION_TOOLS : steps ? mixedTools : workflow ? PARENT_TOOLS : TOOL_ALLOWLIST,
        ...(steps && { childToolAllowlist: ['Read'], deviceCount: sharedDevices, devicePool: 'shared', deviceTransport: 'http' }),
        ...(workflow && { childToolAllowlist: ['Read'], deviceCount: Math.max(...order.map(wave => wave.size)),
          devicePool: 'cold_per_wave', deviceTransport: 'http' }) },
      warmup: { waves: options.warmupWaves, excluded_from_statistics: true, runs: warmup,
        ...(warmupFailed && { error: 'warm-up failed; measurements incomplete' }) },
      resource_allocation: environment,
      engine_pid: engine.pid, tokio_worker_threads: threads, mock_pid: mock.pid,
      ...(steps && { device_binary_sha256: deviceSettings.sha256, device_pids: ctx.device.pids }),
      ...(workflow && { device_binary_sha256: deviceSettings.sha256,
        device_pids: [...new Set([...warmup, ...waves].flatMap(wave => wave.device_pids ?? []))] }),
      sql_connection_limits: sqlLimits.value, sql_connection_limits_missing: sqlLimits.missing,
      sql_pool_at_ready: sqlPoolAtReady,
      attribution: options.workload === 'coordination' ? {
        model: 'Five parent calls and one child call. The parent verifies the child directory before dispatch and after receiving the result. No Device is configured.',
        latency: 'Client submit until a read-only observer sees durable main Run termination. No waits are subtracted.',
        concurrency: 'Distinct sessions with overlapping Mock HTTP calls. One baseline node, then three execution nodes.',
      } : workflow ? {
        ...attribution,
        ...(options.scaleOut && { percentile: 'Nearest rank across validated waves, with execution on all three stress nodes.' }),
        model: 'Four parent and two child Responses requests with the fixed delay on each. The parent writes one project file, dispatches one child, waits for its return, and completes after consuming that result in the same Run. The child reads the file through the selected real Device and completes.',
        concurrency: 'Distinct sessions with overlapping Mock body-end to response-finish spans from either role. Child overlap is reported independently. The driver does not hold replies waiting for peers.',
        engine: 'Diagnostic only, not a gate. Parent HTTP entry through its durable terminal receipt less the union of verified parent and child model and Device HTTP pending intervals on one clock. WaitMailbox and delivery are internal. If complete wait evidence is unavailable, engine-only latency is null; the end-to-end gate does not depend on it.',
        workflow_handoff: 'Each segment uses one engine monotonic clock. ReturnResult matches its durable delivery ID and input coordinate. The original parent claim must restore the resolved Inbox wait. Legacy patrol observes wait.ended on its page receipt. P4 ends the last segment at its first ResponseHead HTTP pending interval. Reordered, tied, missing, duplicate, and invalid observations contribute no samples. Slow waves show the largest valid duration per wave ranked for each segment.',
      } : steps ? { ...attribution,
        ...(options.mockDelayMs === 0 && { instant_diagnostic: 'Mock sends all frames together. Session spans overlap from first request body end through last response finish. Cost counters use only complete spans and validated runs. Not HTTP concurrency or release evidence.' }),
        model: `${options.stepsPerSession} streamed rounds including two child calls. Alternating writes and reads, a delegated review and a mailbox wait. 100 shared Devices started before the first wave.`,
        sql: 'Execution window excludes setup. Includes transaction control. MySQL: engine namespace digests plus binary executions missing from digests (dedicated server). Private PG: top-level pg_stat_statements calls excluding driver probes. SQLite: engine PROFILE callbacks. Reads and writes classify top-level SELECT and DML only; WITH statements are separate and can write. Missing counters or unverified waves produce null averages.',
        engine: 'Long sessions are outside the short-run trace budget; use measured client latency and process resources.',
      } : attribution,
      ...(options.scaleOut && { scale_out_metrics: {
        ...(options.sustainSeconds && { replenishment: '400 closed-loop slots, rolling fresh sessions, up to 96 staged replacements. Mean in-flight uses client send to observed SQL terminal. Latency uses submissions within the plateau, throughput uses completions within it. Cost includes ramp, drain and staged session creation, SSE opening and closing. Mock overlap and valid main leases are measured separately.' }),
        nodes: 'Each wave must show live main-agent leases on all expected nodes in one SQL snapshot. Any engine trace must agree with the observed holders.',
        latency: 'Nearest rank p95 of client send through SQL-observed terminal across validated waves. The ratio uses one baseline node and three stress nodes with no subtraction of external waits.',
        cost: 'SQL includes transaction control and background work. Redis total includes Lua subcommands. EVALSHA counts script invocations separately. Divisor is the number of committed completed parent and child steps. The SQL budget is assessed separately from latency.',
      } }),
      redis_engine_category_counters: waves.length && waves.every(w => w.redis?.publications)
        ? waves.map(w => ({ wave: w.number, ...w.redis.publications })) : null,
      ...(options.scaleOut ? { ...(options.sustainSeconds ? judgeSustained : judgeScaleOut)(waves, options, allocationChanged),
        engine_pids: nodes.map(n => n.pid), malformed_traces: nodes.reduce((sum, n) => sum + n.malformed(), 0) }
        : summarize(waves, engine.malformed(), allocationChanged, staircase, order,
        { pids: [engine.pid], endpoint_fixed: true, configuration: { backend: settings.backend, workload: options.workload, mockDelayMs: options.mockDelayMs, stepsPerSession: options.stepsPerSession } })),
      waves: waves.map(wave => ({
        ...wave, runs: wave.runs.map(({ session_id, request_id, run_id, child, handoff_fact: _handoffFact, sent_ms: _sentMs, ...row }) => ({
          ...row, admission: session_id ? traceKey(session_id, AGENT, request_id) : null,
          execution: run_id ? traceKey(session_id, AGENT, run_id) : null,
          ...(child && { child_execution: traceKey(session_id, child.agent_id, child.run_id), child_terminal_seq: child.terminal_seq }),
        })),
      })) };
  } catch (error) {
    report = { version: 1, backend: settings.backend, build: settings.build, status: 'incomplete',
      reason: error instanceof BenchmarkError ? error.message : 'benchmark fixture failed' };
  } finally {
    const failures = [];
    for (const dispose of cleanup.reverse()) {
      try { await dispose(); } catch (error) { failures.push(error instanceof BenchmarkError ? error.message : 'benchmark fixture cleanup failed'); }
    }
    await rm(root, { recursive: true, force: true }).catch(() => failures.push('benchmark scratch directory cleanup failed'));
    if (report && failures.length) {
      if (report.status === 'pass') report.status = 'incomplete';
      report.cleanup_errors = failures;
    }
  }
  return report;
}

if (import.meta.main) {
  try {
    const args = options(process.argv.slice(2));
    if (args === null) process.stdout.write(help);
    else {
      const settings = args.backend === 'sqlite' ? { ...binarySettings(process.env), backend: 'sqlite' } : fixtureSettings(process.env, args.backend);
      const report = await benchmark(settings, args);
      process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
      process.exitCode = { pass: 0, fail: 1, incomplete: 2 }[report.status];
    }
  } catch (error) {
    process.stdout.write(`${JSON.stringify({ version: 1, status: 'incomplete', reason: error instanceof BenchmarkError ? error.message : 'benchmark could not start' })}\n`);
    process.exitCode = 2;
  }
}
