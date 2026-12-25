import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import parent from '../packages/mock-model/scenarios/benchmark-workflow-parent.json' with { type: 'json' };
import child from '../packages/mock-model/scenarios/benchmark-workflow-child.json' with { type: 'json' };

export const matrixLevels = [1, 10, 100, 200, 400];
export const sharedDevices = 100;
export const defaultStepCount = 10;
export const stepScenario = 'benchmark-mixed-steps';
export const mixedTools = ['Write', 'Read', 'DispatchSubagent', 'WaitMailbox'];
// TL-16: the Write grant exposes both function tools to these non-custom
// Responses models. The grant itself is not the wire declaration.
export function matchesFunctionTools(actual, grants) {
  const expected = grants.includes('Write') ? [...grants, 'Edit'] : grants;
  return Array.isArray(actual) && actual.length === expected.length &&
    expected.every(name => actual.includes(name));
}

function profile(count) {
  if (count !== 10 && count !== 20) throw new RangeError('expected 10 or 20 total steps');
  return { parentCount: count - child.turns.length, reviewStep: count === 10 ? 4 : 10 };
}
const draft = step => `bench ${step}\n`;

// The first N sessions always see the same assignments at every level and on every backend.
export function deviceIndex(ordinal) {
  return createHash('sha256').update(`20261215/${ordinal}`).digest().readUInt32BE(0) % sharedDevices;
}

export function stepTurns(count = defaultStepCount) {
  const { parentCount, reviewStep } = profile(count);
  // Reuse the same scripted dispatch, mailbox and child as the release workflow.
  return Array.from({ length: parentCount }, (_, i) => {
    const step = i + 1;
    if (step === reviewStep) return parent.turns[1];
    if (step === reviewStep + 1) return parent.turns[2];
    if (step === parentCount) return parent.turns[3];
    const write = step % 2 === 1;
    return { ...(step === reviewStep + 2 && { required_subagent_result: parent.turns[3].required_subagent_result }),
      response: { tool_calls: [{ id: `step-${step}`, name: write ? 'Write' : 'Read',
        arguments: { path: 'draft.txt', ...(write && { content: draft(step) }) } }] } };
  });
}

export function validateStepCalls(calls, delayMs, stepCount) {
  const { parentCount } = profile(stepCount);
  if (calls.length !== stepCount) return 'step_model_calls';
  for (const [scenario, count] of [[stepScenario, parentCount], ['benchmark-workflow-child', child.turns.length]]) {
    const role = calls.filter(call => call.scenario === scenario);
    if (role.length !== count || role.some((call, i) =>
      call.turn !== (i ? `${scenario}.${i + 1}` : null) || call.status !== 200 || !call.finished ||
      !Number.isFinite(call.body_end_ms) || !Number.isFinite(call.response_end_ms) ||
      !(call.body_end_ms <= call.response_write_ms && call.response_write_ms < call.response_end_ms))) return 'step_model_calls';
    const grants = scenario === stepScenario ? mixedTools : ['Read'];
    if (role.some(call => !matchesFunctionTools(call.tool_names, grants))) return 'step_model_tools';
  }
  if (delayMs > 0 && calls.some(c => !c.stream_completed || !(c.frames >= 6 && c.deltas >= 2) ||
      !(c.first_frame_ms >= c.response_write_ms && c.first_frame_ms < c.response_end_ms))) return 'step_stream_incomplete';
  if (delayMs === 1000 && calls.some(c => c.response_end_ms - c.body_end_ms > 1000)) return 'step_model_over_budget';
  return null;
}

export async function validateStepFile(workspace, count) {
  const { parentCount } = profile(count);
  try { return await readFile(join(workspace, 'draft.txt'), 'utf8') === draft(parentCount - 1); }
  catch { return false; }
}

function validateRole(rows, turns, requestId, expected) {
  const run = rows[0]?.run_id;
  if (!run || rows[0].kind !== 'run.started' || rows[0].request_id !== requestId ||
      rows.some(row => row.run_id !== run)) return 'step_identity';
  let at = 1;
  for (const [i, turn] of turns.entries()) {
    const tool = turn.response.tool_calls?.[0];
    const kinds = ['step.started', 'model.call'];
    if (tool) {
      kinds.push('tool.dispatched');
      if (tool.name === 'WaitMailbox') {
        // A result already in the mailbox can also resolve without parking.
        if (rows[at + 3]?.kind === 'wait.started') kinds.push('wait.started', 'wait.ended');
      }
      kinds.push('tool.ended');
    }
    kinds.push('step.ended');
    for (const kind of kinds) {
      const row = rows[at++];
      if (row?.kind !== kind || row.step !== i + 1) return 'step_sequence';
      if ((kind.startsWith('tool.') || kind.startsWith('wait.')) && row.call_id !== tool.id) return 'step_tool_identity';
      if (kind === 'wait.ended' && (!row.block || row.block !== rows[at - 2].block || row.outcome !== 'resolved')) return 'step_wait';
      if (['model.call', 'step.ended', 'tool.ended'].includes(kind) && row.outcome !== 'completed') {
        return kind === 'tool.ended' ? 'tool_outcome' : 'step_outcome';
      }
      if (kind === 'tool.dispatched' && ['Read', 'Write'].includes(tool.name) && row.mode !== tool.name.toLowerCase()) {
        return 'step_file_mode';
      }
      if (kind === 'tool.ended' && tool.name === 'Read' && row.read !== expected) return 'step_read_bytes';
    }
    if (tool?.name === 'Write') expected = tool.arguments.content;
  }
  const end = rows[at];
  if (at + 1 !== rows.length || end?.kind !== 'run.ended' || end.outcome !== 'completed' || end.stop !== 'model_completed') {
    return 'step_terminal';
  }
  return null;
}

export function validateSteps(facts, requestId, count) {
  const { reviewStep } = profile(count);
  const session = facts[0]?.session_id;
  if (!session || facts.some((row, i) => row.session_id !== session || !Number.isSafeInteger(row.seq) ||
      (i && row.seq <= facts[i - 1].seq))) return { error: 'step_identity' };
  const returned = facts.filter(r => r.kind === 'input.received');
  const main = facts.filter(r => r.agent_id === 'm' && r.kind !== 'input.received');
  const review = facts.filter(r => r.agent_id !== 'm');
  const error = validateRole(main, stepTurns(count), requestId);
  if (error) return { error };
  const dispatch = main.find(r => r.kind === 'tool.dispatched' && r.step === reviewStep);
  const id = dispatch.child;
  if (!id || !review.length || review.some(r => r.agent_id !== id) || review[0].seq <= dispatch.seq) {
    return { error: 'step_child_identity' };
  }
  const childError = validateRole(review, child.turns, `d-${session}-m-${dispatch.seq}-create_subagent`, draft(reviewStep - 1));
  if (childError) return { error: childError };
  const [result] = returned;
  if (returned.length !== 1 || result.origin !== id || result.run_id !== main[0].run_id ||
      result.request_id !== `d-${session}-${id}-${review.at(-1).seq}-return_result` ||
      !(review.at(-1).seq < result.seq && result.seq < main.find(r => r.kind === 'model.call' && r.step === reviewStep + 2).seq)) {
    return { error: 'step_return_identity' };
  }
  return { run_id: main[0].run_id, terminal_seq: main.at(-1).seq };
}

const valid = n => Number.isFinite(n) && n >= 0;
const sum = values => values.length && values.every(valid) ? values.reduce((a, b) => a + b, 0) : null;
const peak = values => values.length && values.every(valid) ? Math.max(...values) : null;

export function groupMetrics(waves) {
  const runs = waves.flatMap(w => w.runs);
  const failures = {};
  for (const row of runs) for (const error of new Set(row.errors)) failures[error] = (failures[error] ?? 0) + 1;
  const steps = sum(runs.map(row => row.completed_steps));
  const free = waves.map(w => w.resources?.host?.min_free_bytes);
  // A partially observed wave may contain SQL from failed sessions. Never credit that SQL
  // to the remaining sessions or treat a disconnected SSE cohort as a cheaper success.
  const complete = steps > 0 && waves.every(w => w.runs.length === w.requested && !w.unattributed_model_http &&
    w.mock_peak_distinct === w.requested && w.runs.every(r => !r.errors.length && r.completed_steps > 0));
  const cpu = sum(waves.map(w => w.resources?.cpu_seconds));
  const wall = sum(waves.map(w => w.resources?.wall_ms_including_endpoint_samples));
  const samples = waves.flatMap(w => w.sql_pool_activity?.samples ?? []);
  return {
    completed_steps: steps, failures,
    host: { cpu_busy_peak_percent: peak(waves.map(w => w.resources?.host?.cpu_busy_peak_percent)),
      min_free_bytes: free.length && free.every(valid) ? Math.min(...free) : null },
    matched_terminals: runs.filter(r => r.sse_observation?.terminal_matched && !r.sse_observation.disconnected).length,
    engine: { cpu_seconds: cpu, avg_cpu_cores: cpu !== null && wall > 0 ? cpu * 1000 / wall : null,
      peak_cpu_cores: peak(waves.map(w => w.resources?.cpu_peak_cores)),
      peak_rss_bytes: peak(waves.map(w => w.resources?.peak_rss_bytes)),
      samples: sum(waves.map(w => w.resources?.samples)), missed: sum(waves.map(w => w.resources?.missed)) },
    pool: samples.length && waves.every(w => w.sql_pool_activity?.samples.length) ? {
      samples: samples.length, missed: sum(waves.map(w => w.sql_pool_activity.misses)),
      peak_connected: peak(samples.map(s => s.connected)), peak_active: peak(samples.map(s => s.active)),
      peak_lock_waiting: peak(samples.map(s => s.lock_waiting)),
    } : null,
    ...stepCounters(waves, complete ? steps : null),
  };
}

// Callers validate coverage for their own metric; missing measurements never
// become zero or get credited to only the remaining successful sessions.
export function stepCounters(waves, steps) {
  const perStep = read => {
    const total = sum(waves.map(read));
    return steps > 0 && total !== null ? total / steps : null;
  };
  const statements = perStep(w => w.statements?.total);
  const commands = perStep(w => w.redis?.delta?.total_commands_processed);
  return {
    sql_per_step: statements === null ? null : { total: statements, reads: perStep(w => w.statements.reads),
      writes: perStep(w => w.statements.writes), commits: perStep(w => w.statements.commits),
      with_statements: perStep(w => w.statements.with_statements) },
    redis_per_step: commands === null ? null : { commands,
      evalsha: perStep(w => w.redis.delta.cmdstat_evalsha),
      publications: waves.every(w => w.redis.publications) ? Object.fromEntries(
        ['docs', 'live', 'hints'].map(channel => [channel, Object.fromEntries(
          ['count', 'bytes', 'unconfirmed'].map(field => [field, perStep(w => w.redis.publications[channel][field])]))])) : null,
      input_bytes: perStep(w => w.redis.delta.total_net_input_bytes),
      output_bytes: perStep(w => w.redis.delta.total_net_output_bytes) },
  };
}

// Classify only the top-level command. A WITH can modify multiple tables; do not
// guess a read/write split from its text. A cache prepare is not an execution.
export function statementTotals(deltas) {
  if (!deltas?.length) return null;
  const totals = { total: 0, reads: 0, writes: 0, commits: 0, with_statements: 0 };
  for (const { statement, count } of deltas) {
    if (!Number.isSafeInteger(count) || count < 0) return null;
    const command = statement.replace(/^EXECUTE /, '').split(/\s+/, 1)[0];
    if (command === 'PREPARE' || command === 'DEALLOCATE') continue;
    totals.total += count;
    if (command === 'SELECT') totals.reads += count;
    if (['INSERT', 'UPDATE', 'DELETE', 'REPLACE'].includes(command)) totals.writes += count;
    if (command === 'COMMIT') totals.commits += count;
    if (command === 'WITH') totals.with_statements += count;
  }
  return totals.total && totals.commits ? totals : null;
}
