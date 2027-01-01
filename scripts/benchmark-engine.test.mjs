import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtemp, open, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import * as benchmark from './benchmark-engine.mjs';
import { runClosedLoop, sustainedWindows } from './benchmark-engine-sustained.mjs';
import { setTimeout as delay } from 'node:timers/promises';

import { acceptParentSend, counterDelta, deliverParentMessage, fixtureSettings, mockErrorCode, parseMysqlDigests, parseTraceLine, pinBinary, REQUEST_HEADER, startMockWorker, traceKey } from './benchmark-engine-fixture.mjs';
import { collectDriverReport, parseSqlTuning, sqlTuningServerArgs } from './benchmark-engine-local.mjs';
import { hasRunSqlPhases, mysqlStatementDelta, summarizeBatchShape, summarizeLeaseReadCounts, summarizeMysqlStatementCounts, validateLeaseReadCounts, validateSqlSamples } from './benchmark-engine-sql.mjs';
import { summarizeWorkflowAttempts, summarizeWorkflowModelCalls, WORKFLOW_PROMPT, workflowConfig, validateWorkflowJournal, validateWorkflowMock } from './benchmark-engine-workflow.mjs';
import { PROMPT, parseStaircase, peakDistinct, percentiles, publicErrorCode, schedule, sseEvents, stream, summarize, timingSegments, unboundEngineTrace, validateJournal, validateMock, validateTiming, validateWorkflowTiming, waitCounterDelta, warmupSchedule, queueDepthWave, pumpPageWave } from './benchmark-engine.mjs';

function clusterInput() {
  const node_ids = ['a', 'b', 'c'];
  return {
    workload: 'workflow', same_spec: true, node_ids,
    waves: [false, true].flatMap(sse => [2, 300].map(requested => ({
      sse, requested, end_to_end_ms: Array(requested).fill(requested === 2 ? 5000 : 6000),
      actual_peak: requested, active_subscription_terminals: sse ? requested : 0,
      execution_node_ids: requested === 2 ? ['a', 'b'] : node_ids, failed: 0,
    }))),
  };
}

test('three-node gate compares each SSE mode against its own pooled baseline', () => {
  const input = clusterInput();
  input.waves[2].end_to_end_ms.fill(6000);
  input.waves.push({ ...input.waves[3], end_to_end_ms: Array(300).fill(7200) });
  const passing = benchmark.judgeThreeNode300(input);
  assert.equal(passing.status, 'pass');
  assert.deepEqual(passing.comparisons.map(c => c.ratio), [1.2, 1.2]);
  assert.equal(passing.comparisons[1].stress.samples, 600);
  input.waves[1].end_to_end_ms.fill(6001);
  assert.deepEqual(benchmark.judgeThreeNode300(input).comparisons.map(c => c.status), ['fail', 'pass']);
});

test('three-node gate rejects incomplete waves, topology and configuration evidence', () => {
  for (const damage of [
    input => input.waves.pop(),
    input => input.waves.push({ ...input.waves[1], actual_peak: 299 }),
    input => { input.waves[0].actual_peak = 1; },
    input => { input.waves[3].active_subscription_terminals = 299; },
    input => { input.waves[1].active_subscription_terminals = 1; },
    input => { input.waves[1].end_to_end_ms.pop(); },
    input => { delete input.waves[1].end_to_end_ms[0]; },
    input => { input.waves[1].end_to_end_ms[0] = Infinity; },
    input => { input.waves[0].end_to_end_ms.fill(0); },
    input => { input.waves[1].execution_node_ids = ['a']; },
    input => { input.node_ids = ['a', 'a', 'a']; },
    input => { input.same_spec = false; },
    input => { input.workload = 'basic'; },
    input => { input.waves[0].sse = 'false'; },
  ]) {
    const input = clusterInput();
    damage(input);
    assert.equal(benchmark.judgeThreeNode300(input).status, 'incomplete', damage.toString());
  }
  const input = clusterInput();
  input.waves[3].failed = 1;
  assert.equal(benchmark.judgeThreeNode300(input).status, 'fail');
});

test('failed HTTP reports retain a public code and omit arbitrary text', () => {
  assert.equal(publicErrorCode({ error: 'DEVICE_UNAVAILABLE', detail: 'private detail' }), 'DEVICE_UNAVAILABLE');
  assert.equal(publicErrorCode({ error: 'private value' }), null);
  assert.equal(publicErrorCode(null), null);
});

const identity = { session_id: 's-0000000000000001', request_id: 'bench-1', run_id: 'r-1' };
const project = { workspace: '/fixture/project', deviceId: 'fixture-device' };
const environmentTime = '2026-11-25 09:30:00';
const workspaceChangeTime = '2026-11-25 09:30:01';
const fixtureDeviceOs = { darwin: 'darwin', linux: 'linux', win32: 'windows' }[process.platform] ?? 'posix';

const parentSubagentModels = [
  { id: 'benchmark-workflow-parent', label: 'benchmark-workflow-parent-v1' },
  { id: 'benchmark-workflow-child', label: 'benchmark-workflow-child-v1' },
];
const basicSubagentModels = [{ id: 'benchmark-responses-v1', label: 'benchmark-responses-v1' }];

function environmentFixture(model, withWorkspace = false, subagentModels, deviceOs = '') {
  const os = deviceOs || 'Unspecified';
  const posix = deviceOs === 'linux' || deviceOs === 'darwin';
  const shell = posix ? '/bin/sh' : '';
  const syntax = posix ? 'Native /bin/sh syntax; command arguments are passed with -c.' : '';
  const permission = withWorkspace ? 'Allow file reads and writes in the benchmark workspace.'
    : 'execute freely inside all configured workspace roots on the target device; writes outside them need confirmation';
  const workspace = withWorkspace ? [
    '### Device ID: `fixture-device`',
    `- OS: \`${os}\``, `- Shell: \`${shell || 'Unspecified'}\``, `- Shell syntax: \`${syntax || 'Unspecified'}\``,
    '- Primary workspace ID: `benchmark`',
    '  - Current Working Directory: `/fixture/project` (workspace root)', '',
    "Relative paths and commands use the primary workspace's current directory.",
  ] : [
    '- Primary workspace: Unspecified', '- Device ID: Unspecified',
    '- Current Working Directory: Unspecified', '',
    'The primary workspace is unavailable; relative file and command tools have no default location. You can still reply.',
  ];
  const modelInit = [`- Model: \`${model}\``, '- Input capability: text input'];
  if (subagentModels) modelInit.push(
    '', '### Available models for subagents', '',
    "For automatic selection, use a listed `model:level` choice.", '',
    ...subagentModels.flatMap(({ id, label }) => [
      `- **\`${label}\`**`, '  - Model choices: none available for explicit selection',
    ]),
  );
  const messages = [
    ['model_init', 'Current Model', modelInit.join('\n')],
    ['permission_init', 'Current Permission', permission],
    ['workspace_init', 'Current Workspace', workspace.join('\n')],
  ].map(([kind, title, body]) => ({ role: 'system-reminder', kind, title, content: `## ${title}\n\n${body}`,
    timestamp: 0, metadata: {}, payload: {} }));
  return {
    kind: 'system_notice', source: 'environment', title: 'Environment Notice', messages,
    tool_state_update: { environment: {
      version: 1, model: { identity: model, key: `id:${withWorkspace ? model.slice(0, -3) : model}`, capability: 'text input',
        catalogue_format: subagentModels ? 1 : 0,
        ...(subagentModels && { subagent_models: subagentModels.map(item => ({ ...item, reference: item.label })) }) }, permission,
      workspaces: withWorkspace ? { benchmark: { name: '', path: project.workspace, device_id: project.deviceId,
        device: { name: '', description: '', os: deviceOs, shell, shell_syntax: syntax } } } : {},
      location: withWorkspace ? { workspace_id: 'benchmark', device_id: project.deviceId, cwd: project.workspace, available: true }
        : { workspace_id: '', device_id: '', cwd: '', available: false },
      workspace_fallback_request_id: null, unavailable: {},
    } },
  };
}

function workspaceChangeFixture() {
  const fixture = environmentFixture('benchmark-workflow-parent-v1', true, parentSubagentModels, fixtureDeviceOs);
  const title = 'Available Workspaces Changed';
  const workspace = fixture.messages[2].content.slice('## Current Workspace\n\n'.length);
  return { ...fixture, title, messages: [{ role: 'system-reminder', kind: 'workspace_list_change', title,
    content: `## ${title}\n\n${workspace}`, timestamp: 0, metadata: {}, payload: {} }] };
}

function wireEnvironment({ messages }, occurredAt = environmentTime) {
  return messages.map(({ kind, title, content }) => ({ role: 'user',
    content: `<system-reminder kind="${kind}" title="${title}" occurred_at="${occurredAt}">${content
      .replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;')}</system-reminder>`,
  }));
}

const trace = {
  type: 'run', node_id: 'node-1', admitted_ns: 10_000_000, terminal_ns: 110_000_000,
  admission: '0be698f8a257d2e24ef01c679e3a64f40fbc5232a2f14bbf60180a3fbddcc877',
  execution: '65e47ce848f6ec7319f8a050117d5ebdbf131a7efeaf8ae8bb1521967b560011',
  waits_complete: true, external_waits: [
    { kind: 'model', start_ns: 40_000_000, end_ns: 70_000_000 },
    { kind: 'model', start_ns: 20_000_000, end_ns: 50_000_000 },
    { kind: 'model', start_ns: 80_000_000, end_ns: 90_000_000 },
  ],
};

test('trace parsing accepts only the digest identity form and the expected wire prefix', () => {
  assert.equal(traceKey(identity.session_id, 'm', identity.request_id), trace.admission);
  assert.equal(traceKey(identity.session_id, 'm', identity.run_id), trace.execution);
  assert.deepEqual(parseTraceLine(`ENGINE_BENCH_V1 ${JSON.stringify(trace)}`), trace);
  assert.equal(parseTraceLine(`ENGINE_BENCH_V1 ${JSON.stringify({ ...trace, session_id: identity.session_id })}`), null);
  assert.equal(parseTraceLine(`ENGINE_BENCH_V1 ${JSON.stringify({ ...trace, execution: identity.run_id })}`), null);
  assert.equal(parseTraceLine('unrelated engine diagnostic'), undefined);
});

// The engine's trace whitelist is exact. A diagnostic counter never rides a Run
// record: the Run wire stays what it was, and the new evidence stays on the
// process-level probe line. A reader that finds an unknown key on a Run line
// must still reject it, not learn to ignore it.
test('a run record stays closed: an unknown top-level key is still rejected', () => {
  assert.equal(parseTraceLine(`ENGINE_BENCH_V1 ${JSON.stringify({ ...trace, waits: {} })}`), null);
});

// Slow-wave diagnosis: the engine's process-local wait counters are monotonic,
// so one wave's waits are the difference between the probe before and after it.
// The vocabulary is the one the engine declares (W13 adds the delivery pump's
// five counters to the four slow-wave ones): nine counters, three fields.
const waits = (slot, capacity, wake, live, pump = {}) => ({
  redis_slot: slot, redis_capacity: capacity, wake_queue: wake, live_join: live,
  deliver_admission: pump.admission ?? c(0, 0, 0), deliver_apply: pump.apply ?? c(0, 0, 0),
  deliver_resolve: pump.resolve ?? c(0, 0, 0), deliver_whole: pump.whole ?? c(0, 0, 0), hint_forward: pump.forward ?? c(0, 0, 0),
});
const c = (count, total_ns, max_ns) => ({ count, total_ns, max_ns });

test('wait counters subtract per wave and refuse an unknown vocabulary or a reset', () => {
  const before = waits(c(10, 1_000, 50), c(4, 400, 100), c(0, 0, 0), c(2, 20, 12));
  const after = waits(c(13, 1_320, 90), c(4, 400, 100), c(5, 250, 80), c(2, 20, 12));
  // count and total are differences; max is the ending high-water mark.
  assert.deepEqual(waitCounterDelta(before, after), waits(c(3, 320, 90), c(0, 0, 100), c(5, 250, 80), c(0, 0, 12)));
  // A wave difference is only complete when both ends report exactly the declared vocabulary.
  assert.equal(waitCounterDelta(before, { ...after, extra: c(1, 1, 1) }), null);
  assert.equal(waitCounterDelta({ ...before, extra: c(1, 1, 1) }, after), null);
  assert.equal(waitCounterDelta(before, { ...after, live_join: undefined }), null);
  // Counters only move forward. A reset is reported as "unknown", never as a negative wait.
  assert.equal(waitCounterDelta(before, waits(c(9, 900, 50), c(4, 400, 100), c(0, 0, 0), c(2, 20, 12))), null);
  assert.equal(waitCounterDelta(before, waits(c(13, 900, 90), c(4, 400, 100), c(0, 0, 0), c(2, 20, 12))), null);
  // Each sample is at least one nanosecond: a wave cannot report more waits than nanoseconds.
  assert.equal(waitCounterDelta(before, waits(c(13, 1_002, 90), c(4, 400, 100), c(0, 0, 0), c(2, 20, 12))), null);
  // A field that is not a non-negative safe integer is not a sample.
  assert.equal(waitCounterDelta(before, waits(c(13, 1_320, -1), c(4, 400, 100), c(0, 0, 0), c(2, 20, 12))), null);
  assert.equal(waitCounterDelta(before, waits(c(13, 1_320, 1.5), c(4, 400, 100), c(0, 0, 0), c(2, 20, 12))), null);
  // An engine without the counters, or a probe that never answered, leaves the evidence absent.
  assert.equal(waitCounterDelta(undefined, after), null);
  assert.equal(waitCounterDelta(before, undefined), null);
  assert.equal(waitCounterDelta(null, null), null);
});

// W13: the delivery pump's counters are declared by the engine and ride the
// same probe line. A driver that still declares only the four slow-wave names
// refuses the whole difference when an engine reports nine: an unknown
// vocabulary on either side of a wave is "unknown", never a partial guess.
test('a probe line with an undeclared waits key or queue_depths key is refused whole, not partly read', () => {
  const four = { redis_slot: c(1, 1, 1), redis_capacity: c(0, 0, 0), wake_queue: c(0, 0, 0), live_join: c(0, 0, 0) };
  const nineBefore = waits(c(10, 1_000, 50), c(4, 400, 100), c(0, 0, 0), c(2, 20, 12),
    { admission: c(3, 300, 120), apply: c(3, 9_000, 4_000) });
  const nineAfter = waits(c(13, 1_320, 90), c(4, 400, 100), c(5, 250, 80), c(2, 20, 12),
    { admission: c(7, 900, 200), apply: c(7, 30_000, 9_000), resolve: c(2, 40, 30), whole: c(1, 50, 50), forward: c(4, 8, 5) });
  // The four-name reader rejects a nine-name line outright: it must not drop the
  // unknown names and return the rest.
  const { waitCounterDelta: strictFour } = fourNameReader();
  assert.equal(strictFour(nineBefore, nineAfter), null);
  // The declared reader subtracts every pump counter like the others.
  assert.deepEqual(waitCounterDelta(nineBefore, nineAfter), waits(c(3, 320, 90), c(0, 0, 100), c(5, 250, 80), c(0, 0, 12),
    { admission: c(4, 600, 200), apply: c(4, 21_000, 9_000), resolve: c(2, 40, 30), whole: c(1, 50, 50), forward: c(4, 8, 5) }));
  // Any tenth name, on either side, is still refused.
  assert.equal(waitCounterDelta(nineBefore, { ...nineAfter, deliver_member: c(1, 1, 1) }), null);
  assert.equal(waitCounterDelta({ ...nineBefore, deliver_member: c(1, 1, 1) }, nineAfter), null);
  // A missing pump name is the same unknown vocabulary as an extra one.
  const { deliver_apply: _dropped, ...missingApply } = nineAfter;
  assert.equal(waitCounterDelta(nineBefore, missingApply), null);

  // The queue gauges are the second whitelist. A reader that copies `queue`
  // through unchecked would accept anything; the declared reader validates.
  assert.deepEqual(queueDepthWave({ pending_wakes: 2, active: 4, deferred_wakes: 0, pump_active: 24, pump_pending: 31 }),
    { pending_wakes: 2, active: 4, deferred_wakes: 0, pump_active: 24, pump_pending: 31 });
  assert.deepEqual(queueDepthWave({ pending_wakes: 2, active: 4, deferred_wakes: 0 }), null);
  assert.deepEqual(queueDepthWave({ pending_wakes: 2, active: 4, deferred_wakes: 0, pump_active: 24, pump_pending: 31, extra: 1 }), null);
  assert.deepEqual(queueDepthWave({ pending_wakes: -1, active: 4, deferred_wakes: 0, pump_active: 24, pump_pending: 31 }), null);
  assert.deepEqual(queueDepthWave({ pending_wakes: 2, active: 4.5, deferred_wakes: 0, pump_active: 24, pump_pending: 31 }), null);
  assert.deepEqual(queueDepthWave(null), null);
  assert.deepEqual(queueDepthWave(undefined), null);
});

// W13: the pump's page reads are a third closed vocabulary on the same probe
// line. Five fields, all non-negative integers; `rows` cannot exceed
// `max_rows * count` (every page is at most the largest page). A reader that
// meets any other shape leaves the evidence absent rather than partly read.
test('pump page reads are validated whole: five integer fields, rows bounded by the largest page', () => {
  const page = { count: 9, total_ns: 40_000, max_ns: 9_000, rows: 240, max_rows: 32 };
  assert.deepEqual(pumpPageWave(page), page);
  assert.deepEqual(pumpPageWave(null), null);
  assert.deepEqual(pumpPageWave(undefined), null);
  assert.deepEqual(pumpPageWave({ ...page, extra: 1 }), null);
  const { rows: _r, ...missing } = page;
  assert.deepEqual(pumpPageWave(missing), null);
  assert.deepEqual(pumpPageWave({ ...page, count: -1 }), null);
  assert.deepEqual(pumpPageWave({ ...page, max_ns: 1.5 }), null);
  assert.deepEqual(pumpPageWave({ ...page, max_ns: '9000' }), null);
  // 240 rows over 9 pages cannot exceed 9 pages of 32 rows; 300 can.
  assert.deepEqual(pumpPageWave({ ...page, rows: 288 }), { ...page, rows: 288 });
  assert.deepEqual(pumpPageWave({ ...page, rows: 289 }), null);
  // A duration is never below the largest single page, nor below the page count.
  assert.deepEqual(pumpPageWave({ ...page, total_ns: 8_999 }), null);
  assert.deepEqual(pumpPageWave({ count: 0, total_ns: 0, max_ns: 0, rows: 0, max_rows: 0 }),
    { count: 0, total_ns: 0, max_ns: 0, rows: 0, max_rows: 0 });
});

// Stands in for a driver built before W13: exactly the four slow-wave names.
function fourNameReader() {
  const NAMES = ['redis_slot', 'redis_capacity', 'wake_queue', 'live_join'];
  const waitCounterDelta = (before, after) => {
    if (!before || !after) return null;
    if (Object.keys(before).length !== NAMES.length || Object.keys(after).length !== NAMES.length) return null;
    return Object.fromEntries(NAMES.map(name => [name, { count: after[name].count - before[name].count }]));
  };
  return { waitCounterDelta };
}

function workflowTrace() {
  const child = { agent_id: 'c-review', run_id: 'r-review', terminal_seq: 12 };
  const deliveryId = `d-${identity.session_id}-${child.agent_id}-${child.terminal_seq}-return_result`;
  const delivery = traceKey(identity.session_id, 'return_result', deliveryId);
  const block = traceKey(identity.session_id, 'm', 'mailbox-fixture');
  const observed = value => ({ status: 'observed', value });
  const withChild = { ...identity, child, child_result_seq: 19,
    handoff_fact: { delivery, wait: observed({ seq: 16, block }) } };
  const handoff = {
    delivery: observed(delivery), intake_seq: observed(19), wait_block: observed(block),
    inbox: observed({ at_ns: 91_000_000, revision: 24 }),
    wait_ended: observed({ at_ns: 95_000_000, journal_seq: 16, revision: 25 }),
    parent_claim: observed({ at_ns: 97_000_000, journal_seq: 16, revision: 25 }),
    p4_response_head_pending_ns: 100_000_000,
  };
  const complete = {
    ...trace,
    run_bound_ns: 15_000_000,
    children: [{ execution: traceKey(identity.session_id, child.agent_id, child.run_id),
      run_bound_ns: 35_000_000, terminal_ns: 89_000_000, handoff }],
    external_waits: [...trace.external_waits, { kind: 'device', start_ns: 60_000_000, end_ns: 85_000_000 },
      { kind: 'model', start_ns: 100_000_000, end_ns: 105_000_000 }],
  };
  return { withChild, complete, handoff, deliveryId };
}

test('workflow Journal proves both environments and links the original wait and delivery', () => {
  const { withChild } = workflowTrace();
  const { child, session_id } = withChild;
  const { workspace, deviceId } = project;
  const deliveryId = `d-${session_id}-${child.agent_id}-${child.terminal_seq + 1}-return_result`;
  const facts = [];
  const versions = new Map();
  function put(agent_id, kind, step, content) {
    const seq = (versions.get(agent_id) ?? 0) + 1;
    versions.set(agent_id, seq);
    const fact = { session_id, agent_id, seq, kind, step, content, occurred_at: 1795599000.125,
      run_id: agent_id === 'm' ? identity.run_id : child.run_id };
    facts.push(fact);
    return fact;
  }
  const parent = (...args) => put('m', ...args);
  const review = (...args) => put(child.agent_id, ...args);
  const model = (row, step, answer) => {
    row('step.started', step, {});
    row('model.call', step, { outcome: 'completed', attempts: 1, message: { content: answer } });
  };
  const close = (row, step, call_id, content) => {
    if (call_id) row('tool.ended', step, { outcome: 'completed', call_id, message: { content } });
    row('step.ended', step, { outcome: 'completed' });
  };
  const finish = row => row('run.ended', null, { outcome: 'completed', stop_reason: { kind: 'model_completed' } });
  const resolveFile = (mode, call_id) => ({ call_id, allow_basis: { remote_device_id: deviceId },
    resolved_file: { producer: 'file_tool', mode, resolved_path: join(workspace, 'draft.txt'),
      workspace_path: mode === 'write' ? workspace : null } });

  parent('run.started', 0, { trigger: { kind: 'user_message', request_id: identity.request_id } });
  parent('input.received', 0, { request_id: identity.request_id, messages: [{ content: WORKFLOW_PROMPT }] });
  const parentNotice = parent('input.received', 0, environmentFixture('benchmark-workflow-parent-v1', true, parentSubagentModels));
  model(parent, 1);
  parent('tool.dispatched', 1, resolveFile('write', 'bench-write'));
  close(parent, 1, 'bench-write');
  const parentChange = parent('input.received', 1, workspaceChangeFixture());
  model(parent, 2);
  const dispatch = parent('tool.dispatched', 2, { call_id: 'bench-dispatch', child_agent_id: child.agent_id });
  close(parent, 2, 'bench-dispatch');
  model(parent, 3);
  const wait = { block_id: 'mailbox-fixture', call_id: 'bench-wait' };
  parent('wait.started', 3, { ...wait, awaiting: 'inbox' });
  const waitEnd = parent('wait.ended', 3, { ...wait, outcome: 'resolved', result: { awaiting: 'inbox' } });
  close(parent, 3, 'bench-wait');
  const result = parent('input.received', 4, { kind: 'subagent_result', origin: { agent_id: child.agent_id },
    request_id: deliveryId, messages: [{ content: 'benchmark review complete' }] });
  model(parent, 4, 'benchmark workflow complete');
  close(parent, 4);
  finish(parent);

  const childRequest = `d-${session_id}-m-${dispatch.seq}-create_subagent`;
  review('session.created', 0, { parent_agent_id: 'm', parent_call_id: 'bench-dispatch', name: 'bench-review',
    workspaces: { current_workspace_id: 'benchmark', list: [{ id: 'benchmark', cwd: workspace }] } });
  review('run.started', 0, { trigger: { request_id: childRequest } });
  review('input.received', 0, { request_id: childRequest, origin: { agent_id: 'm' } });
  const childNotice = review('input.received', 0, environmentFixture('benchmark-workflow-child-v1', true, undefined, fixtureDeviceOs));
  model(review, 1);
  review('tool.dispatched', 1, resolveFile('read', 'bench-read'));
  close(review, 1, 'bench-read', 'benchmark workflow draft\n');
  model(review, 2, 'benchmark review complete');
  close(review, 2);
  assert.equal(finish(review).seq, child.terminal_seq + 1);

  const validate = rows => validateWorkflowJournal(rows, withChild, project);
  const failedStart = { ...facts.find(row => row.kind === 'run.ended'),
    content: { outcome: 'failed', stop_reason: { kind: 'failed', text: 'private failure details' } } };
  assert.deepEqual(validate([facts[0], failedStart]), {
    error: 'workflow_child_identity',
    diagnostic: { parent: { terminal: ['failed'], stop_reasons: ['failed'], steps_started: 0,
      steps: [], model: [], tools: [] } },
  });
  const journal = validate(facts);
  assert.equal(journal.return_seq, result.seq);
  assert.deepEqual(journal.handoff_fact, {
    delivery: traceKey(session_id, 'return_result', deliveryId),
    wait: { status: 'observed', value: { seq: waitEnd.seq, block: withChild.handoff_fact.wait.value.block } },
  });
  assert.equal(validate(facts.filter(row => row !== waitEnd)).handoff_fact.wait.status, 'missing');
  assert.equal(validate([...facts, { ...waitEnd }]).handoff_fact.wait.status, 'duplicate');
  assert.equal(validate(facts.map(row => row === waitEnd ? { ...row, content: { ...row.content, block_id: 'wrong' } } : row))
    .handoff_fact.wait.status, 'invalid_identity');
  const wrongReturn = { ...result.content, request_id: `d-${session_id}-${child.agent_id}-${child.terminal_seq}-return_result` };
  assert.deepEqual(validate(facts.map(row => row === result ? { ...row, content: wrongReturn } : row)),
    { error: 'workflow_delivery_chain' });
  for (const rows of [
    facts.filter(row => row !== parentNotice),
    facts.filter(row => row !== parentChange),
    facts.filter(row => row !== childNotice),
    facts.map(row => row === parentChange ? { ...row, step: 2 } : row),
    facts.map(row => row === parentChange ? { ...row, seq: row.seq - 1 } : row),
    facts.map(row => row === parentChange ? { ...row, seq: row.seq + 1 } : row),
    facts.map(row => row === parentChange ? { ...row, content: { ...row.content, title: 'Environment Notice' } } : row),
    facts.map(row => row === parentChange ? { ...row, content: { ...row.content,
      tool_state_update: parentNotice.content.tool_state_update } } : row),
    facts.map(row => row === childNotice
      ? { ...row, content: environmentFixture('benchmark-workflow-child-v1', true) } : row),
    facts.map(row => row === parentNotice
      ? { ...row, content: environmentFixture('benchmark-workflow-parent-v1', true) } : row),
    facts.map(row => row === childNotice
      ? { ...row, content: environmentFixture('benchmark-workflow-child-v1', true, parentSubagentModels) } : row),
    [...facts, { ...parentNotice, seq: result.seq + 1, step: 3 }],
    facts.map(row => row === childNotice ? { ...row, content: parentNotice.content } : row),
    facts.map(row => row === childNotice ? { ...row, seq: row.seq + 2 } : row),
    facts.map(row => row === childNotice ? { ...row, run_id: parentNotice.run_id } : row),
  ]) assert.deepEqual(validate(rows), { error: 'workflow_environment_notice' });
  const poisoned = facts.map(row => row.kind === 'model.call' && row.agent_id !== 'm' && row.step === 1
    ? { ...row, content: { outcome: 'failed', failure_kind: 'retryable', reason: 'network',
      message: { content: 'private draft text' } } }
    : row);
  const failed = validate(poisoned);
  assert.equal(failed.error, 'workflow_terminal_or_steps');
  assert.deepEqual(failed.diagnostic.child.model[0], {
    outcome: 'failed', failure_kind: 'retryable', reason: 'network',
  });
  assert.equal(JSON.stringify(failed).includes('private draft text'), false);
  const leaked = facts.map(row => row.kind === 'model.call' && row.agent_id !== 'm' && row.step === 1
    ? { ...row, content: { outcome: 'failed', failure_kind: 'provider said private', reason: 'private provider body' } }
    : row);
  assert.deepEqual(validate(leaked).diagnostic.child.model[0], {
    outcome: 'failed', failure_kind: null, reason: null,
  });
});

test('workflow failure reports keep the mock error code and a hashed trace without a run id', () => {
  assert.equal(mockErrorCode(400, JSON.stringify({
    error: { type: 'invalid_request_error', code: 'MOCK_SUBAGENT_RESULT_MISSING', message: 'private body' },
  })), 'MOCK_SUBAGENT_RESULT_MISSING');
  assert.equal(mockErrorCode(400, JSON.stringify({ error: { code: 'private body' } })), null);
  assert.equal(mockErrorCode(200, JSON.stringify({ error: { code: 'MOCK_TURN_INVALID' } })), null);
  const attempts = summarizeWorkflowAttempts([
    { scenario: 'benchmark-workflow-parent', turn: 'benchmark-workflow-parent.4', status: 400,
      tool_names: ['Write'], mock_error_code: 'MOCK_SUBAGENT_RESULT_MISSING' },
    { scenario: 'benchmark-workflow-child', turn: null, status: 400, tool_names: ['Read'],
      mock_error_code: 'not a code' },
  ]);
  assert.equal(attempts[0].error_code, 'MOCK_SUBAGENT_RESULT_MISSING');
  assert.equal(attempts[1].error_code, undefined);
  assert.equal(JSON.stringify(attempts).includes('not a code'), false);
  const row = {};
  const kept = unboundEngineTrace([trace, { type: 'run', admission: 'nope', execution: trace.execution, secret: 'k' }]);
  assert.deepEqual(kept, [trace]);
  row.engine_trace = kept;
  assert.equal(row.run_id, undefined);
  const state = { pending: [] };
  assert.equal(deliverParentMessage(state, () => false, { call: { status: 400 } }), undefined);
  assert.equal(state.pending.length, 1);
  const sent = [];
  deliverParentMessage(state, message => { sent.push(message); return true; });
  assert.deepEqual(sent, [{ call: { status: 400 } }]);
  const queued = [];
  assert.equal(acceptParentSend(true, message => queued.push(message) && false, { n: 1 }), true);
  assert.deepEqual(queued, [{ n: 1 }]);
  assert.equal(acceptParentSend(false, () => { throw new Error('closed'); }, { n: 2 }), false);
  assert.deepEqual(summarizeWorkflowModelCalls([
    { kind: 'model.call', content: { outcome: 'completed', message: { content: 'private answer' } } },
    { kind: 'model.call', content: { outcome: 'failed', failure_kind: 'retryable', reason: 'network',
      message: { content: 'private body' } } },
  ]), { observed: 2, failed: [{ failure_kind: 'retryable', reason: 'network' }] });
  assert.equal(JSON.stringify(summarizeWorkflowModelCalls([
    { kind: 'model.call', content: { outcome: 'failed', failure_kind: 'raw', reason: 'private provider text' } },
  ])).includes('private'), false);
});

const handoffSegments = [
  'child_terminal_to_parent_inbox_receipt_ms',
  'parent_inbox_receipt_to_wait_ended_receipt_ms',
  'wait_ended_receipt_to_parent_claim_ms',
  'parent_claim_to_p4_response_head_pending_ms',
];

test('coordination accepts a model-only trace and rejects device spans', () => {
  const { withChild, complete } = workflowTrace();
  const modelOnly = { ...complete, external_waits: complete.external_waits.filter(s => s.kind === 'model') };
  assert.equal(validateWorkflowTiming([modelOnly], withChild, false, false).reason, null);
  assert.ok(validateWorkflowTiming([complete], withChild, false, false).reason);
  assert.ok(validateWorkflowTiming([modelOnly], withChild).reason);
});

test('workflow timing joins the committed child and subtracts overlapping external waits only once', () => {
  const { withChild, complete } = workflowTrace();
  const { timing, reason } = validateWorkflowTiming([complete], withChild);
  assert.equal(reason, null);
  assert.equal(timing.admitted_to_commit_ms, 100);
  assert.equal(timing.external_wait_ms, 75);
  assert.equal(timing.engine_ms, 25);
  assert.equal(timing.child_run_bound_ns, 35_000_000);
  assert.equal(timing.child_terminal_ns, 89_000_000);
  assert.deepEqual(handoffSegments.map(key => timing.handoff_segments_ms[key]),
    [2, 4, 2, 3].map(elapsed_ms => ({ status: 'observed', elapsed_ms })));
  assert.equal(validateWorkflowTiming([complete], withChild, true).storeTimingMissing, 'store_phases_incomplete');
  for (const mutation of [{ waits_complete: false }, { children: [] }, { external_waits: trace.external_waits }]) {
    const result = validateWorkflowTiming([{ ...complete, ...mutation }], withChild);
    assert.equal(result.reason, 'workflow_external_wait_incomplete');
    assert.equal(result.timing.admitted_to_commit_ms, 100);
    assert.equal(result.timing.engine_ms, null);
  }
});

test('Ready and WakeInline count in engine p95 without manufacturing a parent claim', () => {
  const { withChild, complete, handoff } = workflowTrace();
  const missing = { status: 'missing' };
  const readyIdentity = { ...withChild, handoff_fact: { ...withChild.handoff_fact, wait: missing } };
  const fastPaths = [
    [readyIdentity, { ...handoff, wait_block: missing, wait_ended: missing, parent_claim: missing },
      ['observed', 'missing', 'missing', 'missing']],
    [withChild, { ...handoff, parent_claim: missing }, ['observed', 'observed', 'missing', 'missing']],
  ];
  const runs = fastPaths.map(([scope, points, statuses]) => {
    const { timing, reason } = validateWorkflowTiming([{ ...complete, children: [{ ...complete.children[0], handoff: points }] }], scope);
    assert.equal(reason, null);
    assert.equal(timing.engine_ms, 25);
    assert.deepEqual(handoffSegments.map(key => timing.handoff_segments_ms[key].status), statuses);
    return { errors: [], timing };
  });
  const { groups: [group] } = summarize([{ ...wave(2, false, 25), number: 1, runs, workflow_chains_verified: 2 }]);
  assert.equal(group.engine_excluding_external_wait_ms.samples, 2);
  assert.equal(group.engine_excluding_external_wait_ms.p95, 25);
  for (const key of handoffSegments.slice(2)) {
    assert.equal(group.workflow_timing_segments_ms[key].samples, 0);
    assert.equal(group.workflow_timing_segments_ms[key].p95, null);
    assert.equal(group.workflow_timing_segments_ms[key].missing, 2);
  }
});

test('handoff ignores unknown, duplicate, tied, and reordered endpoints without inventing zero durations', () => {
  const { withChild, complete, handoff } = workflowTrace();
  const [toInbox, toWait, toClaim, toModel] = handoffSegments;
  function measured(changes, childChanges = {}) {
    return validateWorkflowTiming([{ ...complete, children: [{ ...complete.children[0], ...childChanges,
      handoff: { ...handoff, ...changes } }] }], withChild);
  }
  const raced = measured({ wait_ended: { ...handoff.wait_ended, value: { ...handoff.wait_ended.value, at_ns: 101_000_000 } } },
    { terminal_ns: 112_000_000 });
  assert.equal(raced.reason, null);
  assert.deepEqual(raced.timing.handoff_segments_ms[toInbox], { status: 'receipt_reordered' });
  assert.deepEqual(raced.timing.handoff_segments_ms[toClaim], { status: 'receipt_reordered' });
  assert.deepEqual(raced.timing.handoff_segments_ms[toWait], { status: 'observed', elapsed_ms: 10 });
  assert.deepEqual(raced.timing.handoff_segments_ms[toModel], { status: 'observed', elapsed_ms: 3 });
  const tied = measured({}, { terminal_ns: 91_000_000 });
  assert.deepEqual(tied.timing.handoff_segments_ms[toInbox], { status: 'same_clock_tick' });
  for (const [changes, segment, expected] of [
    [{ inbox: { status: 'missing' } }, toInbox, 'missing'],
    [{ inbox: { status: 'duplicate' } }, toWait, 'duplicate'],
    [{ wait_ended: { status: 'duplicate' } }, toClaim, 'duplicate'],
    [{ wait_ended: { ...handoff.wait_ended, value: { ...handoff.wait_ended.value, revision: 24 } } }, toWait, 'invalid_identity'],
    [{ wait_ended: { ...handoff.wait_ended, value: { ...handoff.wait_ended.value, journal_seq: 17 } } }, toClaim, 'invalid_identity'],
    [{ parent_claim: { ...handoff.parent_claim, value: { ...handoff.parent_claim.value, journal_seq: 15 } } }, toModel, 'invalid_identity'],
    [{ p4_response_head_pending_ns: 101_000_000 }, toModel, 'invalid_clock'],
    [{ p4_response_head_pending_ns: null }, toModel, 'missing'],
  ]) {
    const result = measured(changes);
    assert.equal(result.timing.admitted_to_commit_ms, 100);
    assert.deepEqual(result.timing.handoff_segments_ms[segment], { status: expected });
  }
  const wrongDelivery = traceKey(identity.session_id, 'return_result', `d-${identity.session_id}-c-review-13-return_result`);
  for (const changes of [{ delivery: { status: 'observed', value: wrongDelivery } },
    { intake_seq: { status: 'observed', value: 20 } }, { intake_seq: { status: 'duplicate' } }]) {
    const result = measured(changes);
    assert.equal(result.reason, 'workflow_external_wait_incomplete');
    assert.equal(result.timing.engine_ms, null);
    assert.ok(Object.values(result.timing.handoff_segments_ms).every(point => point.elapsed_ms === undefined));
  }
});

test('workflow engine segments split each run at declared points and sum back to engine time', () => {
  const { withChild, complete } = workflowTrace();
  // The fixture trace: parent bound at 15, first wait starts 20, child bound 35, child
  // terminal 89, last wait ends 105, parent terminal 110. Model waits 20→50 and 40→70 cover
  // the whole 20→70 stretch and the device wait 60→85 covers 70→85, so both middle windows
  // are entirely external. Expected values are a 1 ms grid count of uncovered time.
  const { timing, reason } = validateWorkflowTiming([complete], withChild);
  assert.equal(reason, null);
  const segments = timingSegments(timing);
  assert.deepEqual(segments, {
    entry_to_parent_binding: 5, parent_binding_to_first_external_wait: 5,
    first_external_wait_to_child_binding: 0, child_binding_to_child_terminal: 0,
    child_terminal_to_last_external_wait: 10, last_external_wait_to_parent_terminal: 5,
    engine_time_sum: 25, engine_time: 25,
  });
  assert.equal(segments.engine_time_sum, segments.engine_time);
});

test('a wait straddling the child binding is deducted from exactly one side of the boundary', () => {
  const { withChild, complete } = workflowTrace();
  // Real v46 shape: the parent P3 model wait starts before the child binds and ends after.
  const straddling = { ...complete, external_waits: [
    { kind: 'model', start_ns: 20_000_000, end_ns: 50_000_000 },
    { kind: 'device', start_ns: 60_000_000, end_ns: 85_000_000 },
    { kind: 'model', start_ns: 70_000_000, end_ns: 90_000_000 },
    { kind: 'model', start_ns: 100_000_000, end_ns: 105_000_000 },
  ], children: [{ ...complete.children[0], run_bound_ns: 80_000_000 }] };
  const { timing, reason } = validateWorkflowTiming([straddling], withChild);
  assert.equal(reason, null);
  const segments = timingSegments(timing);
  // Before the child binds: 20→80 is covered by 20→50 and 60→80 = 50, leaving 10. After
  // the bind: 80→89 is covered by the 70→90 wait, leaving 0. The straddling 60→85 wait is
  // external on both sides of the boundary and never charged to engine time. The 10 ms is
  // the uncovered 50→60 gap, which is a 1 ms grid count.
  assert.equal(segments.first_external_wait_to_child_binding, 10);
  assert.equal(segments.child_binding_to_child_terminal, 0);
  assert.equal(segments.engine_time_sum, segments.engine_time);
  assert.equal(segments.engine_time, timing.engine_ms);
});

test('workflow groups publish engine segments for every completed parent run', () => {
  const { withChild, complete } = workflowTrace();
  const { timing } = validateWorkflowTiming([complete], withChild);
  const measured = { errors: [], timing };
  const unmeasured = { errors: [], timing: null, timing_missing: 'workflow_external_wait_incomplete' };
  const failed = { errors: ['workflow_delivery_chain'], timing: null, timing_missing: 'workflow_external_wait_incomplete' };
  // One failed run leaves `good`; one run with no usable trace stays and is counted missing.
  const runs = [measured, measured, unmeasured, failed];
  const waves = [{ ...wave(4, false, 25), number: 1, runs, workflow_chains_verified: 3 }];
  const configuration = { backend: 'postgres', workload: 'workflow', mockDelayMs: 1000 };
  const { groups: [group] } = summarize(waves, 0, false, [4], undefined, { ...oneEngine, configuration });
  const segments = group.engine_timing_segments_ms;
  assert.deepEqual(Object.keys(segments).sort(), [...Object.keys(timingSegments(timing))].sort());
  for (const [segment, value] of Object.entries(timingSegments(timing))) {
    assert.deepEqual(segments[segment], { samples: 2, p50: value, p95: value, p99: value }, segment);
  }
  assert.equal(group.sessions, 4);
  assert.equal(group.failed, 1);
  // Only the run without a usable trace is missing; the failed run is excluded beforehand.
  assert.equal(group.engine_timing_segments_missing, 1);
  // The basic load keeps its own single-model segments; they are not workflow segments.
  const basic = summarize([{ requested: 2, sse: false, runs: [{ errors: [], timing: { node_id: 'node-1',
    engine_ms: 25, admitted_to_commit_ms: 110, admitted_ns: 10_000_000, terminal_ns: 110_000_000,
    external_waits: trace.external_waits } }] }], 0, false, undefined, undefined,
  { ...oneEngine, configuration: { workload: 'basic' } }).groups[0];
  assert.ok(Object.hasOwn(basic.engine_timing_segments_ms, 'entry_to_model_pending'));
  assert.ok(!Object.hasOwn(basic.engine_timing_segments_ms, 'entry_to_parent_binding'));
  assert.ok(!Object.hasOwn(basic, 'engine_timing_segments_missing'));
  // Omitting the workload keeps the earlier basic summary rather than guessing.
  const undeclared = summarize([{ requested: 2, sse: false, runs: [{ errors: [], timing: measured.timing }] }],
    0, false, undefined, undefined, oneEngine).groups[0];
  assert.ok(Object.hasOwn(undeclared.engine_timing_segments_ms, 'entry_to_parent_binding'));
});

test('the metric retains admission-to-commit time outside unioned waits', () => {
  const { timing, reason } = validateTiming([trace], identity);
  assert.equal(reason, null);
  assert.equal(timing.admitted_to_commit_ms, 100);
  assert.equal(timing.external_wait_ms, 60);
  assert.equal(timing.engine_ms, 40);
  assert.equal(timing.node_id, 'node-1');
  assert.deepEqual(timingSegments(timing), {
    entry_to_model_pending: 10, model_pending_union: 60, between_model_waits: 10, final_model_wake_to_commit: 20,
    entry_to_admission_commit_receipt: null, admission_receipt_to_run_binding: null, run_binding_to_model_pending: null,
  });
});

test('the receipt and binding segments use real endpoints and preserve the patrol race', () => {
  const enriched = { ...trace, admission_committed_ns: 12_000_000, run_bound_ns: 15_000_000 };
  const { timing } = validateTiming([parseTraceLine(`ENGINE_BENCH_V1 ${JSON.stringify(enriched)}`)], identity);
  assert.equal(timing.engine_ms, 40);
  const phases = timingSegments(timing);
  assert.equal(phases.entry_to_admission_commit_receipt, 2);
  assert.equal(phases.admission_receipt_to_run_binding, 3);
  assert.equal(phases.run_binding_to_model_pending, 5);
  const raced = validateTiming([{ ...enriched, admission_committed_ns: 120_000_000 }], identity);
  assert.equal(timingSegments(raced.timing).admission_receipt_to_run_binding, null);
  assert.equal(raced.timing.engine_ms, 40);
  const invalid = validateTiming([{ ...enriched, run_bound_ns: 25_000_000 }], identity);
  assert.deepEqual(invalid, { timing: null, reason: 'trace_clock_or_spans' });
});

test('optional Store timing distinguishes transaction phases and combined Run claims', () => {
  const sql_samples = [{ call: 'commit_model', elapsed_ns: 8_000_000, phases: [
    { phase: 'checkout', count: 1, elapsed_ns: 2_000_000 },
    { phase: 'hold', count: 1, elapsed_ns: 6_000_000 },
    { phase: 'commit', count: 1, elapsed_ns: 3_000_000 },
    { phase: 'work', count: 1, elapsed_ns: 3_000_000 },
    { phase: 'replay_anchor', count: 1, elapsed_ns: 500_000 },
    { phase: 'journal_batch', count: 1, elapsed_ns: 1_000_000 },
    { phase: 'timeline_projection', count: 2, elapsed_ns: 500_000 },
  ] }, { call: 'claim_and_open_run', elapsed_ns: 9_000_000, phases: [
    { phase: 'checkout', count: 1, elapsed_ns: 4_000_000 },
    { phase: 'begin', count: 1, elapsed_ns: 1_000_000 },
    { phase: 'commit', count: 1, elapsed_ns: 2_000_000 },
  ] }];
  const { timing, reason } = validateTiming([{ ...trace, sql_samples }], identity);
  assert.equal(reason, null);
  assert.equal(timing.engine_ms, 40);
  const { groups } = summarize([{ requested: 2, sse: true, runs: [{ errors: [], timing }] }], 0, false);
  const { runs, by_call } = groups.find(group => group.sse && group.requested === 2).store_call_timings;
  assert.equal(runs, 1);
  assert.equal(by_call.commit_model.phases.checkout.elapsed_ms_per_call.p95, 2);
  assert.equal(by_call.commit_model.phases.hold.elapsed_ms_per_call.p95, 6);
  assert.equal(by_call.commit_model.phases.commit.elapsed_ms_per_call.p95, 3);
  assert.equal(by_call.commit_model.phases.replay_anchor.elapsed_ms_per_call.p95, 0.5);
  assert.equal(by_call.commit_model.phases.journal_batch.elapsed_ms_per_call.p95, 1);
  assert.equal(by_call.commit_model.phases.timeline_projection.count, 2);
  const claim = by_call.claim_and_open_run;
  assert.equal(claim.phases.checkout.count, 1);
  assert.equal(claim.phases.begin.count, 1);
  assert.equal(claim.phases.commit.count, 1);
  assert.equal(validateTiming([{ ...trace, sql_samples: [{ ...sql_samples[0], elapsed_ns: 1 }] }], identity).reason,
    'invalid_store_samples');
});

test('Store phase evidence covers combined and separate model completion', () => {
  const sample = (call, phases) => ({ call, elapsed_ns: 10,
    phases: phases.map(phase => ({ phase, count: 1, elapsed_ns: 1 })) });
  const read = call => sample(call, ['checkout', 'hold']);
  const transaction = call => sample(call, ['checkout', 'hold', 'begin', 'lock', 'work', 'commit']);
  const common = [transaction('admit'), transaction('claim_and_open_run'), read('intake_step')];
  const combined = [...common, transaction('commit_model_terminal')];
  assert.deepEqual(validateSqlSamples(combined), combined);
  assert.equal(hasRunSqlPhases(combined), true);
  assert.equal(hasRunSqlPhases([...common, transaction('commit_model'),
    read('compaction_check'), transaction('commit_terminal')]), true);
  assert.equal(hasRunSqlPhases([...common, transaction('commit_terminal')]), false);
  assert.equal(hasRunSqlPhases([...common, read('commit_model_terminal')]), false);
});

// Slow-wave diagnosis: the engine reports a checkout's two waits, `checkout_queue`
// (the ordinary FIFO before a turn) and `checkout_slot` (the pool slot itself),
// as phases nested inside `checkout`. They are part of the transaction's
// evidence, so they must pass the whitelist and must not disturb the
// "complete transaction" check that only names the outer phases. This is the
// exact shape the diagnostic build writes on every claim.
test('a checkout may carry its queue and slot sub-waits as phases without invalidating the sample', () => {
  const transaction = call => ({ call, elapsed_ns: 10, phases: [
    { phase: 'checkout', count: 1, elapsed_ns: 6 },
    { phase: 'checkout_queue', count: 1, elapsed_ns: 4 },
    { phase: 'checkout_slot', count: 1, elapsed_ns: 2 },
    ...['hold', 'begin', 'lock', 'work', 'commit'].map(phase => ({ phase, count: 1, elapsed_ns: 1 })),
  ] });
  const read = call => ({ call, elapsed_ns: 10, phases: [
    { phase: 'checkout', count: 1, elapsed_ns: 1 }, { phase: 'hold', count: 1, elapsed_ns: 1 },
  ] });
  const samples = [transaction('admit'), transaction('claim_and_open_run'), read('intake_step'), transaction('commit_model_terminal')];
  assert.deepEqual(validateSqlSamples(samples), samples, 'the diagnostic shape is valid Store evidence');
  assert.equal(hasRunSqlPhases(samples), true, 'the sub-waits do not replace the outer checkout phase');
  // An old engine that writes a bare checkout is still exactly as valid as before.
  const bare = samples.map(s => ({ ...s, phases: s.phases.filter(p => !p.phase.startsWith('checkout_')) }));
  assert.deepEqual(validateSqlSamples(bare), bare);
  // Both sub-waits sit inside checkout, so neither may exceed it.
  const outside = samples.map(s => ({ ...s, phases: s.phases.map(p => p.phase === 'checkout_queue' ? { ...p, elapsed_ns: 9 } : p) }));
  // (per-phase elapsed is only bounded by the sample total, so this stays valid: 9 <= 10)
  assert.deepEqual(validateSqlSamples(outside), outside);
  // The bound is still one phase per name: a repeated sub-wait is not evidence.
  const repeated = [transaction('admit')].map(s => ({ ...s, phases: [...s.phases, { phase: 'checkout_slot', count: 1, elapsed_ns: 1 }] }));
  assert.equal(validateSqlSamples(repeated), null);
});

test('truncated Store evidence is excluded without losing Run timing', () => {
  const sample = call => ({ call, elapsed_ns: 10,
    phases: [{ phase: 'checkout', count: 1, elapsed_ns: 1 }] });
  const sql_samples = [sample('renew_lease'), sample('lease_status')];
  const sampled = { ...trace, sql_samples };
  assert.deepEqual(validateTiming([sampled], identity).timing.sql_samples, sql_samples);

  const shortened = parseTraceLine(`ENGINE_BENCH_V1 ${JSON.stringify({ ...sampled, sql_samples_truncated: true })}`);
  const result = validateTiming([shortened], identity, true);
  assert.equal(result.reason, null);
  assert.equal(result.timing.engine_ms, 40);
  assert.equal(result.timing.sql_samples, undefined);
  assert.equal(result.timing.sql_samples_truncated, true);
  assert.equal(result.storeTimingMissing, 'store_samples_truncated');
  assert.equal(validateTiming([{ ...shortened, sql_samples_truncated: 1 }], identity).reason, 'invalid_store_samples');

  const { complete, withChild } = workflowTrace();
  const workflow = validateWorkflowTiming([{ ...complete, sql_samples, sql_samples_truncated: true }], withChild, true);
  assert.equal(workflow.reason, null);
  assert.equal(workflow.timing.engine_ms, 25);
  assert.equal(workflow.timing.sql_samples, undefined);
  assert.equal(workflow.storeTimingMissing, 'store_samples_truncated');
});

test('missing Store phases fail the diagnostic without discarding valid engine timings', () => {
  const present = { call: 'intake_step', elapsed_ns: 10, phases: [{ phase: 'checkout', count: 1, elapsed_ns: 1 }] };
  for (const sql_samples of [undefined, [], [present]]) {
    const result = validateTiming([{ ...trace, sql_samples }], identity, true);
    assert.equal(result.reason, null);
    assert.equal(result.timing.engine_ms, 40);
    assert.equal(result.storeTimingMissing, 'store_phases_incomplete');
  }
  const waves = [wave(2, false, 10), wave(120, false, 10), wave(2, true, 10), wave(120, true, 10)];
  waves[0].runs[0].store_timing_missing = 'store_phases_incomplete';
  const report = judge(waves);
  // A requested-but-incomplete optional --sample-* diagnostic is reported, not a gate failure.
  assert.equal(report.status, 'pass');
  assert.equal(report.groups[0].engine_excluding_external_wait_ms.samples, 2);
  assert.deepEqual(report.comparisons[0].missing, []);
  assert.deepEqual(report.comparisons[0].diagnostic_missing, ['store_phases_incomplete']);
});

test('MySQL staircase keeps a 533-digest snapshot intact and rejects a truncated sample', () => {
  const rows = Array.from({ length: 1025 }, (_, i) =>
    [i.toString(16).padStart(64, '0'), '53454C454354203F', '17', '240', '0', '21'].join('\t'));
  const snapshot = n => parseMysqlDigests(rows.slice(0, n).join('\n'));
  const delta = mysqlStatementDelta(snapshot(483), snapshot(533));
  assert.equal(delta.length, 50);
  assert.equal(delta.at(-1).count, 17);
  assert.equal(snapshot(1024).size, 1024);
  assert.throws(() => snapshot(1025), /exceeds its bound/);
  assert.throws(() => parseMysqlDigests([rows[0], rows[0]].join('\n')), /invalid MySQL digest sample/);
});

test('MySQL digest counters subtract by identity and reject lost digests or resets', () => {
  const row = (count, elapsed, lock = 0n, examined = 0n) => ({ statement: 'SELECT ? ', count, elapsed, lock, examined });
  const before = new Map([['query', row(14n, 9_000_000_000n, 0n, 40n)]]);
  const after = new Map([['query', row(17n, 10_500_000_000n, 1_000_000n, 46n)]]);
  assert.deepEqual(mysqlStatementDelta(before, after), [{
    digest: 'query', statement: 'SELECT ? ', count: 3, elapsed_ms: 1.5, lock_ms: 0.001, rows_examined: 6,
  }]);
  assert.equal(mysqlStatementDelta(after, before), null);
  assert.equal(mysqlStatementDelta(before, new Map()), null);
  assert.equal(mysqlStatementDelta(before, null), null);
});

// The four budget categories, in the normalized shape Performance Schema reports
// (see ~/bench-runs/mysql-pool16-slots256.json sampleMysqlStatements deltas).
const budgetStatements = {
  lease: 'SELECT `expires_at` - ( ( `UNIX_TIMESTAMP` ( UTC_TIMESTAMP (?) ) + ? ) + ( COALESCE ( @?, ... ) + ? ) ) FROM `lease` WHERE `session_id` = ? AND `agent_id` = ? AND `token` = ?',
  parent: 'SELECT `parent` . `agent_id` COLLATE `utf8mb4_0900_ai_ci` AS `agent_id` , `parent` . `rev` FROM `view_agent` AS `child` JOIN `view_agent` AS `parent` ON `parent` . `session_id` = `child` . `session_id` WHERE `child` . `session_id` = ?',
  auth: 'SELECT `a` . `source_principal` , `p` . `product_auth_version` , `p` . `product_key_version` FROM `view_agent` `a` JOIN `products` `p` ON `p` . `id` = `a` . `product_id` WHERE `a` . `session_id` = ?',
  boundary: 'SELECT `a` . `rev` , `a` . `folded_through` , `a` . `config_seq` , `a` . `context_used` , `l` . `expires_at` - ( ( `UNIX_TIMESTAMP` ( UTC_TIMESTAMP (?) ) + ? ) ) FROM `view_agent` AS `a` JOIN `lease` AS `l` USING ( `product_id` , `session_id` , `agent_id` ) WHERE `a` . `session_id` = ?',
};

test('per-session MySQL counts divide the digest deltas by the sessions in the sampled waves', () => {
  const statement = (text, count) => ({ digest: text, statement: text, count, elapsed_ms: 1, lock_ms: 0, rows_examined: 1 });
  const deltas = [
    statement('START TRANSACTION', 60),
    statement('START TRANSACTION WITH CONSISTENT SNAPSHOT , READ ONLY', 20),
    statement('COMMIT AND NO CHAIN NO RELEASE', 80),
    statement(`EXECUTE ${budgetStatements.lease}`, 30),
    statement(`PREPARE ${budgetStatements.lease}`, 5),
    statement(`DEALLOCATE ${budgetStatements.lease}`, 5),
    statement(`EXECUTE ${budgetStatements.parent}`, 18),
    statement(`EXECUTE ${budgetStatements.auth}`, 12),
    statement(`EXECUTE ${budgetStatements.boundary}`, 12),
    statement(budgetStatements.lease, 4),
    statement('SELECT `arrival` , `received_at` FROM `inbox_receipt` WHERE `arrival` = `LAST_INSERT_ID` ( )', 4),
  ];
  const runs = [{ errors: [] }, { errors: [] }];
  const counts = summarizeMysqlStatementCounts([
    { runs, mysql_statement_deltas: deltas },
    { runs, mysql_statement_deltas: null },
  ]);
  assert.equal(counts.waves, 1);
  assert.equal(counts.sessions, 2);
  // Statements: 60+20+80+30+18+12+12+4+4 = 240 over 2 sessions; PREPARE/DEALLOCATE stay separate.
  assert.equal(counts.statements_per_session, 120);
  assert.equal(counts.cache_management_per_session, 5);
  assert.equal(counts.write_transactions_per_session, 30);
  assert.equal(counts.read_only_transactions_per_session, 10);
  assert.equal(counts.lease_remaining_reads_per_session, 17);
  assert.equal(counts.parent_revision_reads_per_session, 9);
  assert.equal(counts.device_auth_reads_per_session, 6);
  assert.equal(counts.step_boundary_reads_per_session, 6);
  assert.ok(counts.basis.includes('PREPARE/DEALLOCATE'));
  assert.equal(summarizeMysqlStatementCounts([{ runs, mysql_statement_deltas: null }]), null);
  assert.equal(summarizeMysqlStatementCounts([]), null);
});

test('summarize publishes per-session statement counts next to the store timings', () => {
  const statement = (text, count) => ({ digest: text, statement: text, count, elapsed_ms: 1, lock_ms: 0, rows_examined: 1 });
  const waves = [wave(2, false, 10), wave(120, false, 10), wave(2, true, 10), wave(120, true, 10)];
  waves[0].mysql_statement_deltas = [statement('START TRANSACTION', 62),
    statement(`EXECUTE ${budgetStatements.lease}`, 30)];
  const report = judge(waves);
  assert.equal(report.groups[0].mysql_statement_counts.statements_per_session, 46);
  assert.equal(report.groups[0].mysql_statement_counts.write_transactions_per_session, 31);
  assert.equal(report.groups[0].mysql_statement_counts.lease_remaining_reads_per_session, 15);
  assert.equal(report.groups[1].mysql_statement_counts, null);
  // A per-session count is diagnostic only; it never blocks the gate.
  assert.equal(report.status, 'pass');
});

test('lease purpose labels validate strictly and summarize per session', () => {
  const reads = { receipt_coverable: 6, independent: 9 };
  assert.deepEqual(validateLeaseReadCounts(reads), reads);
  assert.equal(validateLeaseReadCounts(undefined), undefined);
  for (const invalid of [null, {}, { receipt_coverable: 0, independent: 0 },
    { receipt_coverable: 1, independent: 1, other: 0 },
    { receipt_coverable: -1, independent: 2 }, { receipt_coverable: 1.5, independent: 1 },
    { receipt_coverable: '1', independent: 1 }]) {
    assert.equal(validateLeaseReadCounts(invalid), null);
  }
  assert.deepEqual(validateLeaseReadCounts({ receipt_coverable: 1 }), { receipt_coverable: 1, independent: 0 });
  const rows = [
    { timing: { lease_status_reads: { receipt_coverable: 6, independent: 8 } } },
    { timing: { lease_status_reads: { receipt_coverable: 6, independent: 10 } } },
    { timing: {} },
  ];
  assert.deepEqual(summarizeLeaseReadCounts(rows), { runs: 2,
    receipt_coverable_per_session: 6, independent_per_session: 9 });
  assert.equal(summarizeLeaseReadCounts([{ timing: {} }]), null);
});

test('lease purpose labels ride validated run timing and reject malformed counts', () => {
  const reads = { receipt_coverable: 6, independent: 9 };
  const result = validateTiming([{ ...trace, lease_status_reads: reads }], identity);
  assert.equal(result.reason, null);
  assert.deepEqual(result.timing.lease_status_reads, reads);
  assert.equal(validateTiming([{ ...trace, lease_status_reads: { receipt_coverable: 'x' } }], identity).reason,
    'invalid_store_samples');
  const parsed = parseTraceLine(`ENGINE_BENCH_V1 ${JSON.stringify({ ...trace, lease_status_reads: reads })}`);
  assert.deepEqual(parsed.lease_status_reads, reads);
  const group = summarize([
    { ...wave(2, false, 10), runs: wave(2, false, 10).runs.map(row => ({ ...row,
      timing: { ...row.timing, lease_status_reads: reads } })) },
    wave(120, false, 10), wave(2, true, 10), wave(120, true, 10),
  ], 0, false, undefined, undefined, oneEngine).groups[0];
  assert.deepEqual(group.lease_status_reads, { runs: 2,
    receipt_coverable_per_session: 6, independent_per_session: 9 });
});

test('timing is not inferred if trace is missing, ambiguous, invalid, or incomplete', () => {
  for (const [records, reason] of [
    [[], 'missing_trace'],
    [[trace, trace], 'duplicate_trace'],
    [[{ ...trace, admission: '0'.repeat(64) }], 'trace_identity'],
    [[{ ...trace, execution: '1'.repeat(64) }], 'trace_identity'],
    [[{ ...trace, waits_complete: undefined }], 'external_wait_incomplete'],
    [[{ ...trace, waits_complete: false }], 'external_wait_incomplete'],
    [[{ ...trace, terminal_ns: '110000000' }], 'trace_clock_or_spans'],
    [[{ ...trace, external_waits: [{ kind: 'model', start_ns: 1, end_ns: 2 }] }], 'trace_clock_or_spans'],
    [[{ ...trace, external_waits: [{ ...trace.external_waits[0], kind: 'tool' }] }], 'unexpected_tool_wait'],
  ]) assert.deepEqual(validateTiming(records, identity), { timing: null, reason });
});

test('concurrency counts distinct qualified sessions and excludes touching endpoints', () => {
  assert.equal(peakDistinct([
    { id: 'a', start: 0, end: 2 }, { id: 'a', start: 1, end: 3 },
    { id: 'b', start: 2, end: 4 }, { id: 'c', start: 3, end: 4 },
    { id: 'd', start: 3, end: 3 }, { id: 'e', start: undefined, end: 4 },
  ]), 2);
  assert.equal(peakDistinct([]), 0);
});

test('repeated 2/120 waves preserve sample counts and report nearest rank', () => {
  const waves = schedule(30, 3);
  assert.equal(waves.length, 66);
  for (const sse of [false, true]) {
    assert.equal(waves.filter(w => w.sse === sse && w.size === 2).length, 30);
    assert.equal(waves.filter(w => w.sse === sse && w.size === 120).length, 3);
  }
  assert.deepEqual(percentiles([40, 10, 30, 20]), { samples: 4, p50: 20, p95: 40, p99: 40 });
  assert.deepEqual(percentiles([]), { samples: 0, p50: null, p95: null, p99: null });
});

test('workflow groups publish phase percentiles and bounded slow-wave spots with coverage', () => {
  const { withChild, complete, handoff } = workflowTrace();
  const [toInbox] = handoffSegments;
  function measured(at_ns) {
    const inbox = { ...handoff.inbox, value: { ...handoff.inbox.value, at_ns } };
    const { timing } = validateWorkflowTiming([{ ...complete, children: [{ ...complete.children[0],
      handoff: { ...handoff, inbox } }] }], withChild);
    return { errors: [], timing };
  }
  const diagnosticWave = (number, runs) => ({ ...wave(2, false, 25), number, runs, workflow_chains_verified: runs.length });
  const waves = [
    diagnosticWave(1, [measured(90_000_000), measured(93_000_000)]),
    diagnosticWave(3, [measured(92_000_000), { errors: [], timing: null, timing_missing: 'duplicate_trace' }]),
    diagnosticWave(5, [measured(94_000_000), { errors: [], timing: null, timing_missing: 'missing_trace' }]),
    diagnosticWave(7, [measured(91_000_000), measured(89_000_000)]),
    diagnosticWave(9, [measured(88_000_000), { errors: ['workflow_delivery_chain'] }]),
  ];
  const group = summarize(waves, 0, false, [2, 16, 32]).groups[0];
  assert.deepEqual(group.workflow_timing_segments_ms[toInbox], {
    samples: 5, p50: 3, p95: 5, p99: 5, missing: 1, duplicate: 1,
    invalid_identity: 0, invalid_clock: 0, receipt_reordered: 1, same_clock_tick: 1,
    slow_waves: [
      { wave: 5, run_ordinal: 1, elapsed_ms: 5 },
      { wave: 1, run_ordinal: 2, elapsed_ms: 4 },
      { wave: 3, run_ordinal: 1, elapsed_ms: 3 },
    ],
  });
});

// `engineMs` is the diagnostic engine-only latency. `e2eMs` is the gated end-to-end
// latency (client send → observer sees the durable terminal state); it defaults to a
// fixed multiple so tests that only care about engine coverage stay unchanged.
function wave(requested, sse, engineMs, e2eMs = 200) {
  return { requested, sse, mock_peak_distinct: requested, driver_window_ms: 100,
    runs: Array.from({ length: requested }, () => ({ errors: [], sent_to_sql_observed_ms: e2eMs,
      timing: { node_id: 'node-1', engine_ms: engineMs, admitted_to_commit_ms: 110 } })) };
}

// The engine this run started: one process, one fixed endpoint for every wave. This is the
// independent proof that lets an absent engine trace leave the end-to-end gate judgeable.
const oneEngine = { pids: [4242], endpoint_fixed: true };
const releaseEngine = { ...oneEngine, configuration: { workload: 'workflow', mockDelayMs: 1000 } };
// Gate a 2/120 pair the way the driver does, with the single-engine proof supplied.
const judge = (waves, malformed = 0, allocationChanged = false, staircase, plan) =>
  summarize(waves, malformed, allocationChanged, staircase, plan, oneEngine);

// `release_evidence.complete` is the only thing that lets a pass be read as a release pass.
// `status` keeps its meaning for every workload: these cases all still exit 0, they just say
// whether the run used the published load and judged every published level in both SSE modes.
test('release evidence requires the published workload, delay, and both levels passing in both SSE modes', () => {
  const e2e = { 2: 5000, 32: 5500, 120: 6000 };
  const cell = (n, sse, ms = e2e[n]) => wave(n, sse, n, ms);
  const both120 = [cell(2, false), cell(120, false), cell(2, true), cell(120, true)];
  const levels = parseStaircase('2,32,120');
  // Build the staircase waves in the exact order the driver schedules them, numbered the same
  // way, since summarize checks every measured wave against the plan.
  const both = schedule(1, 1, levels).map(({ size, sse }, index) => ({ number: index + 1, ...cell(size, sse) }));
  const gate = (waves, configuration, staircase) =>
    summarize(waves, 0, false, staircase, staircase ? schedule(1, 1, staircase) : undefined,
      { ...oneEngine, configuration });
  const workflow1000 = { workload: 'workflow', mockDelayMs: 1000 };

  // The one shape that is complete release evidence: workflow, 1000 ms, 32 and 120 both judged
  // and passing, with and without SSE.
  let report = gate(both, workflow1000, levels);
  assert.equal(report.status, 'pass');
  assert.deepEqual(report.release_evidence, { workload: 'workflow', mock_delay_ms: 1000,
    levels_judged: [32, 120], complete: true, gaps: [] });

  // A dedicated 2/120 run passes its own gate but never judged 32, so it is not complete.
  report = gate(both120, workflow1000, undefined);
  assert.equal(report.status, 'pass');
  assert.equal(report.release_evidence.complete, false);
  assert.deepEqual(report.release_evidence.gaps, ['level_32_not_judged']);

  // Default load is basic and default delay is 500 ms: neither is the published load.
  assert.deepEqual(gate(both, { workload: undefined, mockDelayMs: 500 }, levels).release_evidence.gaps,
    ['workload_not_workflow', 'mock_delay_not_1000ms']);
  assert.deepEqual(gate(both, { workload: 'workflow', mockDelayMs: 500 }, levels).release_evidence.gaps,
    ['mock_delay_not_1000ms']);
  assert.deepEqual(gate(both, { workload: 'basic', mockDelayMs: 1000 }, levels).release_evidence.gaps,
    ['workload_not_workflow']);
  // An omitted configuration makes no claim at all.
  assert.deepEqual(gate(both, undefined, levels).release_evidence.gaps,
    ['workload_not_workflow', 'mock_delay_not_1000ms']);

  // One SSE mode failing a level is enough: 120 with SSE at 1.201x. Keep the wave's number so
  // the plan still matches; only the measurement changes.
  const oneSseFails = both.map(w => w.requested === 120 && w.sse ? { ...w,
    runs: cell(120, true, 6005).runs } : w);
  report = gate(oneSseFails, workflow1000, levels);
  assert.equal(report.status, 'fail');
  assert.equal(report.release_evidence.complete, false);
  assert.deepEqual(report.release_evidence.gaps, ['level_120_not_pass_in_both_sse_modes']);

  // A staircase that dropped a wave it had scheduled is not a narrower-but-valid run: the
  // 32/SSE cell has no wave, so the driver refuses to judge it rather than inventing a pass.
  const twoLevels = parseStaircase('2,32');
  const twoLevelWaves = schedule(1, 1, twoLevels).map(({ size, sse }, index) => ({ number: index + 1, ...cell(size, sse) }));
  const dropped = twoLevelWaves.filter(w => !(w.requested === 32 && w.sse));
  dropped.forEach((w, index) => { w.number = index + 1; });
  report = summarize(dropped, 0, false, twoLevels, schedule(1, 1, twoLevels), { ...oneEngine, configuration: workflow1000 });
  assert.equal(report.status, 'incomplete');
  assert.deepEqual(report.comparisons.find(c => c.requested === 32 && c.sse).missing.sort(),
    ['requested_concurrency_unproven', 'wave_missing']);
  assert.equal(report.release_evidence.complete, false);
  assert.deepEqual(report.release_evidence.gaps, ['level_32_not_pass_in_both_sse_modes', 'level_120_not_judged']);

  // One SSE mode failing at a level is caught even when the other mode passes it: 32 with SSE
  // at 1.11x while 32 without SSE sits at 1.10x.
  const thirtyTwoFails = twoLevelWaves.map(w => w.requested === 32 && w.sse ? { ...w,
    runs: cell(32, true, 5550).runs } : w);
  report = summarize(thirtyTwoFails, 0, false, twoLevels, schedule(1, 1, twoLevels), { ...oneEngine, configuration: workflow1000 });
  assert.equal(report.status, 'fail');
  assert.deepEqual(report.release_evidence.gaps, ['level_32_not_pass_in_both_sse_modes', 'level_120_not_judged']);

  // A diagnostic staircase that judges neither level stays a clean diagnostic pass.
  const diagnostic = parseStaircase('2,16');
  const diagnosticWaves = schedule(1, 1, diagnostic)
    .map(({ size, sse }, index) => ({ number: index + 1, ...cell(size, sse) }));
  report = gate(diagnosticWaves, workflow1000, diagnostic);
  assert.equal(report.status, 'pass');
  assert.deepEqual(report.release_evidence, { workload: 'workflow', mock_delay_ms: 1000,
    levels_judged: [], complete: false, gaps: ['level_32_not_judged', 'level_120_not_judged'] });
});

test('the release gate judges the end-to-end p95 ratio and keeps the engine ratio as a diagnostic', () => {
  // 2 → 120: end-to-end 1.10x passes 1.20x even though the engine ratio is 5x.
  // The other SSE mode sits exactly on 1.20x and still passes.
  const [base, stress] = [wave(2, false, 100, 5000), wave(120, false, 500, 5500)];
  let result = judge([base, stress, wave(2, true, 100, 5000), wave(120, true, 500, 6000)]);
  assert.deepEqual(result.comparisons.map(c => [c.limit, c.ratio, c.engine_ratio, c.status]), [
    [1.2, 1.1, 5, 'pass'], [1.2, 1.2, 5, 'pass'],
  ]);
  assert.equal(result.status, 'pass');
  // 1.201x end-to-end fails; the engine ratio no longer rescues or condemns the run.
  result = judge([wave(2, false, 100, 5000), wave(120, false, 100, 6005),
    wave(2, true, 100, 5000), wave(120, true, 500, 6000)]);
  assert.deepEqual(result.comparisons.map(c => [c.ratio, c.engine_ratio, c.status]), [
    [1.201, 1, 'fail'], [1.2, 5, 'pass'],
  ]);
  assert.equal(result.status, 'fail');
});

test('a staircase judges the 32-way level at 1.10x and the 120-way level at 1.20x', () => {
  const levels = parseStaircase('2,16,32,120');
  const order = schedule(2, 1, levels);
  // End-to-end p95: 2→5000, 16→5000, 32→5500 (exactly 1.10x), 120→6000 (exactly 1.20x).
  const e2e = { 2: 5000, 16: 5000, 32: 5500, 120: 6000 };
  const waves = order.map(({ size, sse }, index) =>
    ({ ...wave(size, sse, size, e2e[size]), number: index + 1 }));
  const { comparisons, status } = judge(waves, 0, false, levels, order);
  assert.deepEqual(comparisons.map(c => [c.requested, c.limit, c.ratio, c.status]), [
    [16, null, 1, 'pass'], [32, 1.1, 1.1, 'pass'], [120, 1.2, 1.2, 'pass'],
    [16, null, 1, 'pass'], [32, 1.1, 1.1, 'pass'], [120, 1.2, 1.2, 'pass'],
  ]);
  assert.equal(status, 'pass');
  // 32-way at 1.11x fails the gate while every diagnostic wave is still complete.
  const index = order.findIndex(({ size, sse }) => size === 32 && !sse);
  waves[index] = { ...wave(32, false, 32, 5550), number: index + 1 };
  const failed = judge(waves, 0, false, levels, order);
  assert.deepEqual(failed.comparisons.map(c => [c.requested, c.ratio, c.status]), [
    [16, 1, 'pass'], [32, 1.11, 'fail'], [120, 1.2, 'pass'],
    [16, 1, 'pass'], [32, 1.1, 'pass'], [120, 1.2, 'pass'],
  ]);
  assert.equal(failed.status, 'fail');
  assert.ok(failed.comparisons.every(c => c.missing.length === 0));
});

test('the gate requires complete end-to-end coverage but not complete engine trace coverage', () => {
  // One session never reached a durable terminal state the observer could see.
  const incomplete = [wave(2, false, 10), wave(120, false, 11), wave(2, true, 10), wave(120, true, 11)];
  incomplete[1].runs[0].sent_to_sql_observed_ms = null;
  let result = judge(incomplete);
  assert.deepEqual(result.comparisons.map(c => [c.status, c.ratio, c.engine_ratio]), [['incomplete', null, null], ['pass', 1, 1.1]]);
  assert.equal(result.comparisons[0].missing.includes('client_timing_incomplete'), true);
  assert.equal(result.groups[1].client_send_to_observed_sql_ms.samples, 119);
  assert.equal(result.status, 'incomplete');
  // An engine trace gap leaves the end-to-end gate judgeable and only blanks the diagnostic.
  const gap = [wave(2, false, 10), wave(120, false, 11), wave(2, true, 10), wave(120, true, 11)];
  gap[1].runs[0].timing.engine_ms = null;
  gap[1].runs[1].timing = null;
  result = judge(gap);
  assert.deepEqual(result.comparisons.map(c => [c.status, c.ratio, c.engine_ratio]), [['pass', 1, null], ['pass', 1, 1.1]]);
  assert.equal(result.groups[1].engine_excluding_external_wait_ms.samples, 118);
  assert.deepEqual(result.comparisons[0].missing, []);
  assert.deepEqual(result.comparisons[0].engine_missing, ['trace_incomplete']);
  assert.equal(result.status, 'pass');
  // The whole engine trace may be absent: execution, concurrency and latency are all proven
  // from the journal, the Mock and the SQL observer, none of which read the engine trace.
  const noTrace = [wave(2, false, 10), wave(120, false, 11), wave(2, true, 10), wave(120, true, 11)];
  for (const w of noTrace) for (const row of w.runs) row.timing = null;
  result = judge(noTrace);
  assert.deepEqual(result.comparisons.map(c => [c.status, c.ratio]), [['pass', 1], ['pass', 1]]);
  assert.deepEqual(result.comparisons[0].engine_missing.sort(), ['baseline_p95_unavailable', 'trace_incomplete']);
  assert.equal(result.comparisons[0].engine_ratio, null);
  // A malformed trace line is still a defect worth reporting, but of the diagnostic only.
  assert.deepEqual(judge(noTrace, 1).comparisons[0].engine_missing,
    ['trace_incomplete', 'malformed_trace', 'baseline_p95_unavailable']);
  assert.equal(judge(noTrace, 1).status, 'pass');
});

test('the single-engine proof that covers an absent trace is held to the run that started it', () => {
  const noTrace = [wave(2, false, 10), wave(120, false, 11), wave(2, true, 10), wave(120, true, 11)];
  for (const w of noTrace) for (const row of w.runs) row.timing = null;
  const statuses = engine => summarize(noTrace, 0, false, undefined, undefined, engine).comparisons.map(c => c.status);
  // No proof supplied: the absent trace cannot be covered, so the gate stays incomplete.
  assert.deepEqual(statuses(undefined), ['incomplete', 'incomplete']);
  assert.deepEqual(statuses({ pids: [], endpoint_fixed: true }), ['incomplete', 'incomplete']);
  // More than one engine process, or an endpoint that was not held fixed, is not one node.
  assert.deepEqual(statuses({ pids: [1, 2], endpoint_fixed: true }), ['incomplete', 'incomplete']);
  assert.deepEqual(statuses({ pids: [4242], endpoint_fixed: false }), ['incomplete', 'incomplete']);
  assert.ok(summarize(noTrace, 0, false, undefined, undefined, { pids: [1, 2], endpoint_fixed: true })
    .comparisons[0].missing.includes('one_trace_node_unproven'));
  assert.deepEqual(statuses(oneEngine), ['pass', 'pass']);
});

test('the diagnostic staircase runs each level in order and checks every measured group', () => {
  const levels = parseStaircase('2,16,32');
  const order = schedule(2, 1, levels);
  assert.deepEqual(order.map(w => w.size), [2, 2, 2, 2, 16, 16, 32, 32]);
  assert.deepEqual(order.map(w => w.sse), [false, true, true, false, false, true, false, true]);
  for (const input of ['16,32', '2', '2,16,16', '2,32,16', '2,121', '2, 16']) {
    assert.throws(() => parseStaircase(input), /concurrency-staircase/);
  }
  // Warm-up covers every level in both SSE modes and stays outside the measured plan.
  assert.deepEqual(warmupSchedule(0, levels), []);
  assert.deepEqual(warmupSchedule(1, levels).map(w => [w.size, w.sse]),
    [[2, false], [2, true], [16, false], [16, true], [32, false], [32, true]]);
  assert.deepEqual(warmupSchedule(2, levels).map(w => w.sse),
    [false, true, false, true, false, true, true, false, true, false, true, false]);
  assert.deepEqual(warmupSchedule(1, undefined), [{ size: 2, sse: false }, { size: 2, sse: true }]);
  assert.equal(warmupSchedule(1, levels).length + order.length, 14);
  const waves = order.map(({ size, sse }, index) => ({ ...wave(size, sse, size * 5), number: index + 1 }));
  const report = judge(waves, 0, false, levels, order);
  // 16 and 32 are diagnostic levels here only because this staircase stops before 120:
  // end-to-end is flat (200 → 200) so neither gated level (32 at 1.10x) can fail.
  assert.deepEqual(report.comparisons.map(c => [c.requested, c.ratio, c.limit, c.engine_ratio]), [
    [16, 1, null, 8], [32, 1, 1.1, 16], [16, 1, null, 8], [32, 1, 1.1, 16],
  ]);
  assert.equal(report.status, 'pass');
  assert.equal(judge(waves.slice(0, -1), 0, false, levels, order).status, 'incomplete');
  const substituted = waves.slice();
  substituted[0] = waves[4];
  assert.equal(judge(substituted, 0, false, levels, order).status, 'incomplete');
  waves[4].mock_peak_distinct = 15;
  assert.equal(judge(waves, 0, false, levels, order).status, 'incomplete');
});

test('the 120-way test may pass, fail, or lack evidence independently of SSE mode', () => {
  // End-to-end p95: 2-way 5000, 120-way 5500 (exactly 1.10x) and 6005 (just over 1.20x).
  const waves = [wave(2, false, 10, 5000), wave(120, false, 11, 5500), wave(2, true, 10, 5000), wave(120, true, 11.01, 6005)];
  let result = judge(waves);
  assert.deepEqual(result.comparisons.map(c => c.status), ['pass', 'fail']);
  assert.equal(result.comparisons[0].ratio, 1.1);
  assert.equal(result.comparisons[0].engine_ratio, 1.1);
  assert.equal(result.status, 'fail');
  assert.equal(result.groups[1].client_send_to_observed_sql_ms.p99, 5500);

  // Lost concurrency proof in the stress cell and a missing client observation both
  // make the end-to-end ratio unjudgeable; neither may be reported as a pass or a fail.
  waves[1].mock_peak_distinct = 119;
  waves[3].runs[0].sent_to_sql_observed_ms = null;
  result = judge(waves);
  assert.deepEqual(result.comparisons.map(c => [c.status, c.ratio, c.engine_ratio]), [
    ['incomplete', null, null], ['incomplete', null, null],
  ]);
  assert.equal(result.groups[1].actual_concurrency_peak, 119);
  assert.equal(result.groups[3].client_send_to_observed_sql_ms.samples, 119);
  assert.ok(result.comparisons[1].missing.includes('client_timing_incomplete'));
  assert.equal(result.status, 'incomplete');
});

test('session validation failures and multiple engine identities cannot pass', () => {
  const waves = [wave(2, false, 10), wave(120, false, 10), wave(2, true, 10), wave(120, true, 10)];
  assert.equal(judge(waves).status, 'pass');
  // A malformed trace line is reported on the diagnostic; it does not by itself block the gate.
  assert.equal(judge(waves, 1).status, 'pass');
  assert.deepEqual(judge(waves, 1).comparisons[0].engine_missing, ['malformed_trace']);
  const changed = judge(waves, 0, true);
  assert.equal(changed.status, 'incomplete');
  assert.equal(changed.comparisons[0].ratio, null);
  assert.equal(changed.comparisons[0].engine_ratio, null);
  assert.ok(changed.comparisons[0].missing.includes('node_resource_allocation_changed'));
  // A trace that actually observed two distinct nodes contradicts "one node": that is
  // counter-evidence and blocks the end-to-end gate even with single-engine proof supplied.
  waves[1].runs[0].timing.node_id = 'node-2';
  const twoNodes = judge(waves);
  assert.equal(twoNodes.status, 'incomplete');
  assert.equal(twoNodes.comparisons[0].ratio, null);
  assert.deepEqual(twoNodes.comparisons[0].missing, ['one_trace_node_unproven']);
  waves[3].runs[0].errors.push('journal_terminal');
  assert.equal(judge(waves).status, 'fail');
  assert.equal(judge(waves).groups[3].failed, 1);
});

function journal() {
  return [
    ['session.created', null, {}],
    ['run.started', null, { trigger: { kind: 'user_message', request_id: identity.request_id } }],
    ['input.received', 0, { request_id: identity.request_id, messages: [{ role: 'user', content: PROMPT }] }],
    ['input.received', 0, environmentFixture('benchmark-responses-v1', false, basicSubagentModels)],
    ['step.started', 1, {}],
    ['model.call', 1, { attempts: 1, retries: [], outcome: 'completed', message: {
      role: 'assistant', content: 'Hello, how can I help you?', reasoning: 'The user just said hello. Answer directly.', tool_calls: [],
    }, usage: { prompt_tokens: 8, completion_tokens: 6, total_tokens: 14 } }],
    ['step.ended', 1, { outcome: 'completed' }],
    ['run.ended', null, { outcome: 'completed', stop_reason: { kind: 'model_completed' } }],
  ].map(([kind, step, content], i) => ({
    kind, step, content, occurred_at: 1795599000.125, seq: i + 1, run_id: i ? identity.run_id : null,
  }));
}

test('persisted journal facts prove the environment, each step, and exactly one completed run', () => {
  assert.deepEqual(validateJournal(journal(), identity.request_id), { run_id: identity.run_id, terminal_seq: 8 });
  const cases = [
    [rows => rows.pop(), 'journal_sequence'],
    [rows => rows.push(rows.at(-1)), 'journal_sequence'],
    [rows => { [rows[5], rows[6]] = [rows[6], rows[5]]; }, 'journal_sequence'],
    [rows => { rows[6].run_id = 'other'; }, 'journal_run_identity'],
    [rows => { rows[2].content.messages[0].content = 'different'; }, 'journal_input'],
    [rows => { rows[6].step = 2; }, 'journal_step'],
    [rows => { rows[5].content.message.content = 'different'; }, 'journal_model'],
    [rows => { rows[7].content.stop_reason.kind = 'user_stopped'; }, 'journal_terminal'],
    [rows => rows.splice(3, 1), 'journal_sequence'],
    [rows => rows.push({ ...rows[3], run_id: null, seq: 9 }), 'journal_sequence'],
    [rows => { rows[3].step = 1; }, 'journal_environment_notice'],
    [rows => { rows[3].content.source = 'inbox'; }, 'journal_environment_notice'],
    [rows => { rows[3].content.messages.reverse(); }, 'journal_environment_notice'],
    [rows => { rows[3].occurred_at = 0; }, 'journal_environment_notice'],
    [rows => { rows[3].content.messages[0].timestamp = 1795599000.125; }, 'journal_environment_notice'],
    [rows => { rows[3].content.messages[0].payload = { unexpected: true }; }, 'journal_environment_notice'],
    [rows => { rows[3].content.tool_state_update.environment.version = 2; }, 'journal_environment_notice'],
    [rows => { rows[3].content.tool_state_update.environment.location.available = true; }, 'journal_environment_notice'],
  ];
  for (const [modify, error] of cases) {
    const rows = journal();
    modify(rows);
    assert.deepEqual(validateJournal(rows, identity.request_id), { error });
  }
});

test('SSE handles split UTF-8, CRLF, joins JSON data, and ignores heartbeats', async () => {
  const bytes = Buffer.from(':ping\r\n\r\nevent: docs\r\nid: k\r\ndata: {"name":\r\ndata: "引擎"}\r\n\r\n');
  async function* byteByByte() { for (const byte of bytes) yield Uint8Array.of(byte); }
  assert.deepEqual(await Array.fromAsync(sseEvents(byteByByte())), [{ type: 'docs', id: 'k', data: { name: '引擎' } }]);
  await assert.rejects(Array.fromAsync(sseEvents([Buffer.from('event: docs\ndata: {')])), /truncated SSE/);
});

test('the session observer opens with the first-page cursor and proves the committed Run', { timeout: 10_000 }, async t => {
  const snapshot = rev => ({ session_id: identity.session_id, lifecycle: 'active', activity: 'idle',
    main_agent_id: 'm', agents: [{ agent_id: 'm', rev, status: 'idle' }] });
  const run = { kind: 'run', item_id: identity.run_id, agent_id: 'm', run_id: identity.run_id,
    rev: 7, ended_at: 1795599000.125, outcome: 'completed' };
  const reply = { kind: 'assistant_message', item_id: 'reply', agent_id: 'm', run_id: identity.run_id,
    rev: 6, text: 'The final reply.' };
  const completeFrame = { snapshot: snapshot(3), upsert_items: [reply, run] };
  const incompleteFrames = [
    ['missing reply', { ...completeFrame, upsert_items: [run] }],
    ['reply owned by a different agent', { ...completeFrame, upsert_items: [{ ...reply, agent_id: 'child' }, run] }],
    ['reply for a different Run', { ...completeFrame, upsert_items: [{ ...reply, run_id: 'other' }, run] }],
    ['missing snapshot', { upsert_items: completeFrame.upsert_items }],
    ['session still running', { ...completeFrame, snapshot: { ...snapshot(3), activity: 'running' } }],
    ['main agent still running', { ...completeFrame, snapshot: { ...snapshot(3),
      agents: [{ agent_id: 'm', rev: 3, status: 'running', run_id: identity.run_id }] } }],
  ];

  for (const [name, frame, completed = false, event = 'update', failure = 'invalid_event'] of [
    ['complete terminal frame', completeFrame, true], ...incompleteFrames,
    ['declared stream closure', { reason: 'stream_unavailable' }, false, 'closed', 'closed_stream_unavailable'],
    ['declared history reset', { reason: 'history_gap' }, false, 'reset', 'reset_history_gap'],
    ['unknown reason is not reflected', { reason: 'private data' }, false, 'closed'],
  ]) {
    await t.test(name, async subtest => {
      const requests = [];
      const subscribed = Promise.withResolvers();
      const server = createServer(async (request, response) => {
        const chunks = await Array.fromAsync(request);
        requests.push({ path: request.url, method: request.method, body: JSON.parse(Buffer.concat(chunks)) });
        if (request.url === '/sessions/timeline/read') {
          response.writeHead(200, { 'content-type': 'application/json' });
          response.end(JSON.stringify({ snapshot: snapshot(1), items: [], before: null, observation_cursor: 'obs_open' }));
        } else if (request.url === '/sessions/updates/subscribe') {
          response.writeHead(200, { 'content-type': 'text/event-stream' });
          response.write('event: live_snapshot\ndata: {"items":[]}\n\n');
          subscribed.resolve(response);
        } else response.writeHead(404).end();
      });
      await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
      subtest.after(() => new Promise(resolve => server.close(resolve)));
      const observer = stream(`http://127.0.0.1:${server.address().port}`, 'fixture', identity.session_id);
      try {
        assert.equal(await observer.opened, true);
        assert.deepEqual(requests, [
          { path: '/sessions/timeline/read', method: 'POST', body: { session_id: identity.session_id, limit: 1 } },
          { path: '/sessions/updates/subscribe', method: 'POST', body: { session_id: identity.session_id, observation_cursor: 'obs_open' } },
        ]);
        assert.equal(observer.state.first, 1);
        assert.equal(observer.state.completedRun, null);
        const response = await subscribed.promise;
        if (completed) {
          const item = { agent_id: 'm', item_id: 'preview', kind: 'thinking',
            run_id: identity.run_id, step: 1, started_at: 1, attempt: 1, text: '', stats: {} };
          for (const [index, op] of [
            { put: { item } },
            { append: { key: item.item_id, field: 'text', offset: 0, text: 'Thinking' } },
            { patch: { key: item.item_id, set: { ended_at: 2 } } },
          ].entries()) {
            response.write(`event: live\ndata: ${JSON.stringify({ agent_id: 'm', rev: index + 1, op })}\n\n`);
          }
        }
        response.write(`event: ${event}\n${event === 'update' ? 'id: obs_end\n' : ''}data: ${JSON.stringify(frame)}\n\n`);
        assert.equal(await observer.completed, completed);
        assert.deepEqual(observer.state.completedRun, completed ? { id: identity.run_id, rev: 7 } : null);
        assert.equal(observer.state.latest, completed ? 3 : 1);
        assert.equal(observer.state.broken, !completed);
        if (!completed) assert.equal(observer.state.failure.category, failure);
        assert.equal(observer.state.live, completed ? 3 : 0);
      } finally {
        await observer.close();
      }
    });
  }
});

test('the real loopback Responses Mock validates system sources, user input and the ordered environment', { timeout: 10_000 }, async t => {
  const root = await mkdtemp(join(tmpdir(), 'benchmark-mock-test-'));
  const mock = await startMockWorker(15, root);
  t.after(async () => {
    assert.deepEqual(await mock.close(), { code: 0, signal: null });
    await rm(root, { recursive: true, force: true });
  });
  const promptDirectory = new URL('../packages/engine/crates/engine-runtime/src/prompts/', import.meta.url);
  const ruleFiles = ['system.md', 'sub_agent.md'];
  const rules = await Promise.all(ruleFiles.map(name => readFile(new URL(name, promptDirectory), 'utf8')));
  const engine = { role: 'system', content: rules.map(text => text.trim()).join('\n\n') };
  const persona = { role: 'system', content: '<\\user-defined-system-prompt>\n\n<\\/user-defined-system-prompt>' };
  const user = { role: 'user', content: `<user received_at="2026-01-01 00:00:01">${PROMPT}</user>` };
  const reminders = wireEnvironment(environmentFixture('benchmark-responses-v1', false, basicSubagentModels));
  const input = [engine, persona, user, ...reminders];
  const response = await fetch(`${mock.baseUrl}/responses`, { method: 'POST',
    headers: { 'content-type': 'application/json', 'x-mock-scenario': 'one-run-basic', [REQUEST_HEADER]: identity.request_id },
    body: JSON.stringify({ model: 'benchmark-responses-v1', stream: true, input,
      tools: [{ type: 'function', name: 'Read' }] }),
    signal: t.signal });
  assert.equal(response.status, 200);
  assert.match(await response.text(), /response\.completed/);
  const until = performance.now() + 5000;
  while (!mock.calls.length && performance.now() < until) await delay(20, undefined, { signal: t.signal });
  assert.equal(validateMock(mock.calls, identity.request_id), null);
  const [call] = mock.calls;
  assert.ok(call.response_write_ms > call.body_end_ms);
  assert.ok(call.first_frame_ms >= call.response_write_ms && call.first_frame_ms < call.response_end_ms);
  assert.ok(call.frames >= 6);
  assert.ok(call.deltas >= 2);
  assert.equal(call.stream_completed, true);
  assert.equal(validateMock([...mock.calls, ...mock.calls], identity.request_id), 'duplicate_model_http');
  assert.equal(validateMock([{ ...mock.calls[0], turn: 'one-run-basic.2' }], identity.request_id), 'incorrect_model_http');
  assert.equal(validateMock([{ ...mock.calls[0], tool_names: ['Write'] }], identity.request_id), 'incorrect_model_http');
  for (const invalidInput of [
    [user, ...reminders], [engine, { ...persona, content: 'substituted system prompt' }, user, ...reminders],
    [persona, engine, user, ...reminders], [engine, user, persona, ...reminders], [engine, persona, user, user, ...reminders],
    [engine, persona, { ...user, content: PROMPT }, ...reminders],
    [engine, persona, { ...user, role: 'assistant' }, ...reminders],
    [engine, persona, user], [engine, persona, user, ...reminders.toReversed()],
    [...input, reminders[0]], [engine, persona, ...reminders, user],
    input.map(item => item === reminders[1] ? { ...item, role: 'system' } : item),
    input.map(item => item === reminders[1] ? { ...item, content: item.content.replace('writes outside them need confirmation', 'outside denied') } : item),
    input.map(item => item === reminders[1] ? { ...item, content: item.content.replace(environmentTime, 'unknown') } : item),
  ]) {
    assert.equal(validateMock([{ ...mock.calls[0], input: invalidInput }], identity.request_id), 'incorrect_model_http');
  }
});

test('the benchmark declares function tools for the scripted Write instead of custom patches', () => {
  const config = workflowConfig('http://127.0.0.1', 'fixture', {});
  assert.deepEqual(config.agent.tools, ['Write', 'DispatchSubagent', 'WaitMailbox']);
  assert.equal(config.models.find(m => m.id === config.agent.model_policy.model_id).supports_custom_tools, false);
});

test('workflow Mock proves the cold parent, the post-Write change, and the warm child on every round', () => {
  const parent = 'benchmark-workflow-parent';
  const child = 'benchmark-workflow-child';
  const childId = 'c-review';
  const turns = (scenario, tool_names, prompt, outputs, isParent) => {
    const model = `${scenario}-v1`;
    const prefix = [
      ...Array.from({ length: isParent ? 3 : 2 }, () => ({ role: 'system', content: 'fixture' })),
      { role: 'user', content: `<user received_at="2026-01-01 00:00:01">${prompt}</user>` },
      ...wireEnvironment(environmentFixture(model, true, isParent ? parentSubagentModels : undefined,
        isParent ? '' : fixtureDeviceOs)),
    ];
    return Array.from({ length: outputs.length + 1 }, (_, index) => ({
      request_id: identity.request_id, scenario, turn: index ? `${scenario}.${index + 1}` : null,
      method: 'POST', path: '/v1/responses', authorization_present: false, finished: true, status: 200,
      model, stream: true, tool_names, body_end_ms: 1, response_write_ms: 2, response_end_ms: 3,
      input: [...prefix, ...outputs.slice(0, index).flatMap(([call_id, output], round) => [
        { type: 'function_call', call_id, name: tool_names[round], arguments: '{}' },
        { type: 'function_call_output', call_id, output },
        ...(isParent && round === 0 ? wireEnvironment(workspaceChangeFixture(), workspaceChangeTime) : []),
      ]), ...(isParent && index === outputs.length ? [{ role: 'user',
          content: '<system-reminder kind="subagent_result">benchmark review complete</system-reminder>' }] : [])],
    }));
  };
  const calls = [
    ...turns(parent, ['Write', 'DispatchSubagent', 'WaitMailbox', 'Edit'], WORKFLOW_PROMPT, [
      ['bench-write', 'done'], ['bench-dispatch', `<tool-result ended_at="2026-01-01 00:00:01" duration_ms="1">{"status":"dispatched","agent_id":"${childId}"}</tool-result>`],
      ['bench-wait', 'done'],
    ], true),
    ...turns(child, ['Read'], 'Read draft.txt and report the synthetic review result.', [['bench-read', 'benchmark workflow draft\n']]),
  ];
  assert.equal(validateWorkflowMock(calls, identity.request_id, childId, project), null);
  const wrong = structuredClone(calls);
  wrong[0].tool_names = ['apply_patch', 'DispatchSubagent', 'WaitMailbox'];
  assert.equal(validateWorkflowMock(wrong, identity.request_id, childId, project), 'workflow_model_http');
  for (const mutate of [
    changed => changed[0].input.splice(4, 3),
    changed => changed[3].input.push(changed[3].input[4]),
    changed => { changed[0].input[4] = wireEnvironment(environmentFixture('benchmark-workflow-parent-v1', true))[0]; },
    changed => {
      changed[4].input[3] = wireEnvironment(environmentFixture('benchmark-workflow-child-v1', true, parentSubagentModels, fixtureDeviceOs))[0];
    },
    changed => changed[4].input.splice(2, 0, changed[4].input.pop()),
    changed => { changed[4].input[3] = changed[0].input[4]; },
    changed => { changed[5].input[5] = { role: 'user', content: changed[5].input[5].content.replace('`benchmark`', '`other`') }; },
    changed => { changed[4].input[5] = wireEnvironment(environmentFixture('benchmark-workflow-child-v1', true))[2]; },
    changed => changed[1].input.pop(),
    changed => { changed[2].input.splice(7, 0, changed[2].input.splice(9, 1)[0]); },
    changed => changed[5].input.push(changed[1].input[9]),
    changed => { changed[2].input[9].content = changed[2].input[9].content.replace(`OS: \`${fixtureDeviceOs}\``, 'OS: `Unspecified`'); },
    changed => { changed[3].input[9] = wireEnvironment(workspaceChangeFixture(), '2026-11-25 09:30:10')[0]; },
    changed => { changed[1].input[9] = wireEnvironment(workspaceChangeFixture(), '2026-11-25 09:29:59')[0]; },
    changed => { changed[3].input = changed[3].input.map((item, index) => index >= 4 && index < 7
      ? { ...item, content: item.content.replace(environmentTime, workspaceChangeTime) } : item); },
  ]) {
    const changed = structuredClone(calls);
    mutate(changed);
    assert.equal(validateWorkflowMock(changed, identity.request_id, childId, project), 'workflow_model_environment');
  }
});

const privateEnv = { ANYWHERE_BENCH_ISOLATED: '1', ANYWHERE_BENCH_ENGINE_BIN: '/tmp/engine-candidate',
  ANYWHERE_BENCH_ENGINE_SHA256: 'a'.repeat(64), ANYWHERE_BENCH_ENGINE_BUILD: 'verified-fixture',
  ANYWHERE_BENCH_POSTGRES_URL: 'postgres://fixture:sensitive@127.0.0.1:55432/bench_example',
  ANYWHERE_BENCH_MYSQL_URL: 'mysql://fixture:sensitive@127.0.0.1:53306/bench_example',
  ANYWHERE_BENCH_REDIS_URL: 'redis://:sensitive@127.0.0.1:56379/1' };

test('cluster-only guard requires a pinned build and a dedicated named loopback fixture', () => {
  assert.equal(fixtureSettings(privateEnv, 'postgres').sql.pathname, '/bench_example');
  assert.equal(fixtureSettings(privateEnv, 'mysql').sql.pathname, '/bench_example');
  const cases = [
    [{ ...privateEnv, ANYWHERE_BENCH_ISOLATED: undefined }, 'postgres', /ISOLATED/],
    [{ ...privateEnv, ANYWHERE_BENCH_ENGINE_SHA256: undefined }, 'postgres', /SHA256/],
    [{ ...privateEnv, ANYWHERE_BENCH_POSTGRES_URL: 'postgres://fixture:sensitive@127.0.0.1:55432/product' }, 'postgres', /bench_\*/],
    [{ ...privateEnv, ANYWHERE_BENCH_REDIS_URL: 'redis://:sensitive@redis.example:56379/1' }, 'postgres', /127\.0\.0\.1/],
    [{ ...privateEnv, ANYWHERE_BENCH_MYSQL_URL: `${privateEnv.ANYWHERE_BENCH_MYSQL_URL}?socket=/tmp/user` }, 'mysql', /no URL options/],
    [privateEnv, 'sqlite', /postgres or mysql/],
  ];
  for (const [env, backend, match] of cases) assert.throws(() => fixtureSettings(env, backend), error => {
    assert.match(error.message, match);
    assert.doesNotMatch(error.message, /sensitive/);
    return true;
  });
});

test('pool validation rejects a minimum above the maximum before starting the benchmark', () => {
  const result = spawnSync(process.execPath, ['scripts/benchmark-engine.mjs', '--backend', 'mysql',
    '--min-pool-size', '30', '--pool-size', '8'], { env: privateEnv, encoding: 'utf8', timeout: 5000 });
  assert.equal(result.status, 2);
  assert.equal(result.stderr, '');
  assert.equal(JSON.parse(result.stdout).reason, 'invalid --min-pool-size');
});

test('a digest mismatch blocks startup before any engine or fixture command', async t => {
  const root = await mkdtemp(join(tmpdir(), 'benchmark-digest-test-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const binary = join(root, 'original');
  const fixture = Buffer.from('test bytes only');
  await writeFile(binary, fixture);
  const copy = await pinBinary({ binary, sha256: createHash('sha256').update(fixture).digest('hex') }, root);
  assert.deepEqual(await readFile(copy), fixture);
  const result = spawnSync(process.execPath, ['scripts/benchmark-engine.mjs', '--backend', 'postgres'], {
    env: { ...privateEnv, ANYWHERE_BENCH_ENGINE_BIN: binary }, encoding: 'utf8', timeout: 5000,
  });
  assert.equal(result.status, 2);
  assert.equal(result.stderr, '');
  assert.equal(JSON.parse(result.stdout).reason, 'cloud binary SHA-256 mismatch');
});

test('the local launcher records a binary mismatch and protects existing report files', async t => {
  const root = await mkdtemp(join(tmpdir(), 'benchmark-launcher-test-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const binary = join(root, 'candidate');
  const report = join(root, 'report.json');
  await writeFile(binary, 'test bytes only');
  const run = () => spawnSync(process.execPath, ['scripts/benchmark-engine-local.mjs', 'both', '--report', report], {
    env: {
      ANYWHERE_BENCH_ENGINE_BIN: binary,
      ANYWHERE_BENCH_ENGINE_SHA256: '0'.repeat(64),
      ANYWHERE_BENCH_ENGINE_BUILD: 'verified-fixture',
    }, encoding: 'utf8', timeout: 5000,
  });
  const result = run();
  assert.equal(result.status, 2);
  assert.equal(result.stderr, '');
  assert.equal(JSON.parse(result.stdout).report_path, report);
  const contents = await readFile(report, 'utf8');
  assert.equal(JSON.parse(contents).reason, 'cloud binary SHA-256 mismatch');
  const repeat = run();
  assert.equal(repeat.status, 2);
  assert.equal(JSON.parse(repeat.stdout).reason, 'could not create a new benchmark report file');
  assert.equal(await readFile(report, 'utf8'), contents);
});

test('the local launcher collects a full driver report above the old 32 MiB limit', async t => {
  const root = await mkdtemp(join(tmpdir(), 'benchmark-driver-test-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'driver.json');
  const file = await open(path, 'wx', 0o600);
  const report = await collectDriverReport(spawn(process.execPath, ['-e', `
    process.stderr.write('private fixture diagnostic');
    process.stdout.write(JSON.stringify({ status: 'pass', samples: 'x'.repeat(33 * 1024 * 1024) }));
  `], { stdio: ['ignore', 'pipe', 'pipe'] }), file, path, AbortSignal.timeout(15_000));
  assert.equal(report.status, 'pass');
  assert.equal(report.samples.length, 33 * 1024 * 1024);
  assert.equal(report.driver_transport.stage, 'complete');
  assert.equal(report.driver_transport.exit_code, 0);
  assert.equal(report.driver_transport.stderr_bytes, Buffer.byteLength('private fixture diagnostic'));
  assert.equal(JSON.stringify(report.driver_transport).includes('private fixture diagnostic'), false);
});

test('counter deltas do not invent missing or reset values', () => {
  assert.deepEqual(counterDelta({ one: 3, reset: 100, unmeasured: null, gone: 4 }, { one: 4, reset: 0, unmeasured: 9 }),
    { one: 1, reset: null, unmeasured: null, gone: null });
});

test('SQL fixture tuning tiers stay explicit and launch only matching backends', () => {
  // The default tier passes no server arguments so reports stay comparable.
  assert.deepEqual(sqlTuningServerArgs('postgres', 'default'), []);
  assert.deepEqual(sqlTuningServerArgs('mysql', 'default'), []);
  assert.deepEqual(sqlTuningServerArgs('mysql', 'cached'), ['--innodb_buffer_pool_size=1g']);
  assert.deepEqual(parseSqlTuning('mysql', ['--mysql-cached']), { tier: { postgres: 'default', mysql: 'cached' }, args: [] });
  assert.throws(() => parseSqlTuning('mysql', ['--mysql-cached', '--mysql-tuned']), /choose one MySQL fixture tier/);
  assert.throws(() => parseSqlTuning('mysql', ['--mysql-tuned', '--mysql-cached']), /choose one MySQL fixture tier/);
  assert.deepEqual(sqlTuningServerArgs('postgres', 'tuned'), ['-c', 'shared_buffers=1GB', '-c', 'max_wal_size=4GB']);
  assert.deepEqual(sqlTuningServerArgs('mysql', 'tuned'), [
    '--innodb_flush_log_at_trx_commit=2',
    '--innodb_buffer_pool_size=1g',
    '--innodb_redo_log_capacity=1g',
  ]);
  for (const [backend, tier] of [['sqlite', 'tuned'], ['mysql', 'turbo'], ['postgres', ''], ['mysql', undefined]]) {
    assert.throws(() => sqlTuningServerArgs(backend, tier), /choose a supported SQL fixture tier/);
  }
  // Launcher flags are consumed before the benchmark driver sees the rest.
  assert.deepEqual(parseSqlTuning('both', ['--pg-tuned', '--mock-delay-ms', '5', '--mysql-tuned']),
    { tier: { postgres: 'tuned', mysql: 'tuned' }, args: ['--mock-delay-ms', '5'] });
  assert.deepEqual(parseSqlTuning('mysql', ['--mysql-tuned']), { tier: { postgres: 'default', mysql: 'tuned' }, args: [] });
  assert.deepEqual(parseSqlTuning('postgres', ['--sample-sql-pool']),
    { tier: { postgres: 'default', mysql: 'default' }, args: ['--sample-sql-pool'] });
  for (const [backend, argv, match] of [
    ['mysql', ['--pg-tuned'], /--pg-tuned requires the postgres or both backend/],
    ['postgres', ['--mysql-tuned'], /--mysql-tuned requires the mysql or both backend/],
    ['both', ['--pg-tuned', '--pg-tuned'], /supply --pg-tuned at most once/],
    ['sqlite', ['--mysql-tuned'], /choose postgres, mysql or both/],
  ]) assert.throws(() => parseSqlTuning(backend, argv), match);
});

test('the local launcher documents and validates tuning flags without starting fixtures', () => {
  const help = spawnSync(process.execPath, ['scripts/benchmark-engine-local.mjs', '--help'], { encoding: 'utf8', timeout: 5000 });
  assert.equal(help.status, 0);
  for (const token of ['--pg-tuned', '--mysql-tuned', 'sql_fixture_tuning', 'innodb_flush_log_at_trx_commit=2',
    'shared_buffers=1GB']) assert.match(help.stdout, new RegExp(token.replaceAll('/', '\\/')));
  // A backend mismatch fails before any binary, mysqld, or postgres is touched.
  const run = spawnSync(process.execPath, ['scripts/benchmark-engine-local.mjs', 'postgres', '--mysql-tuned'],
    { encoding: 'utf8', timeout: 5000 });
  assert.equal(run.status, 2);
  assert.equal(run.stderr, '');
  assert.equal(JSON.parse(run.stdout).reason, '--mysql-tuned requires the mysql or both backend');
});

test('the step matrix uses one session as its baseline, never as release evidence', () => {
  const levels = parseStaircase('1,10,100,200,400');
  assert.deepEqual(levels, [1, 10, 100, 200, 400]);
  assert.deepEqual(schedule(2, 1, levels).map(w => w.size), [1,1,1,1,10,10,100,100,200,200,400,400]);
  for (const raw of ['1,401', '1,10,10', '1,0', '1,400,100']) assert.throws(() => parseStaircase(raw));
  const plan = parseStaircase('1,32,120');
  const measured = plan.flatMap(n => [false,true].map(sse => wave(n, sse, 10)));
  const result = summarize(measured, 0, false, plan, undefined, releaseEngine);
  assert.equal(result.release_evidence.complete, false);
  assert.ok(result.comparisons.every(c => c.limit === null));
});

test('matrix totals use verified steps and time-weighted CPU, not an average of wave ratios', () => {
  function sample(seconds, wall, rss, count) {
    const w = wave(1, false, 10);
    w.resources = { cpu_seconds: seconds, wall_ms_including_endpoint_samples: wall, peak_rss_bytes: rss,
      samples: 2, missed: 0, cpu_peak_cores: 2 };
    w.runs[0].completed_steps = 100;
    w.statements = { total: count, commits: 50, writes: 215, reads: 300 };
    w.redis = { delta: { total_commands_processed: 600, total_net_input_bytes: 3000, total_net_output_bytes: 5000 } };
    w.sql_pool_activity = { samples: [{connected: 8, active: 5, lock_waiting: 2}], misses: 0 };
    return w;
  }
  const waves = [sample(1,1000,100,700),sample(2,5000,200,800)];
  const group = () => summarize(waves, 0, false, [1,10]).groups[0];
  const metrics = group().metrics;
  assert.equal(metrics.completed_steps, 200);
  assert.equal(metrics.engine.avg_cpu_cores, 0.5);
  assert.equal(metrics.engine.peak_rss_bytes, 200);
  assert.equal(metrics.sql_per_step.total, 7.5);
  assert.equal(metrics.sql_per_step.commits, 0.5);
  assert.equal(metrics.sql_per_step.writes, 2.15);
  assert.equal(metrics.redis_per_step.commands, 6);
  assert.equal(metrics.pool.peak_lock_waiting, 2);
  waves[1].statements = null;
  assert.equal(group().metrics.sql_per_step, null);
  waves[1].resources.cpu_seconds = null;
  assert.equal(group().metrics.engine.avg_cpu_cores, null);
  waves[1].runs[0].errors.push('tool_outcome');
  assert.equal(group().metrics.redis_per_step, null);
  assert.deepEqual(group().metrics.failures, { tool_outcome: 1 });
});

test('instant Mock separates overlapping session spans from concurrent HTTP requests and keeps the original gate', () => {
  const plan = schedule(1, 2, [2]);
  const engine = { ...oneEngine, configuration: { backend: 'postgres', workload: 'steps', mockDelayMs: 0, stepsPerSession: 10 } };
  const waves = plan.map(({ size, sse }, i) => ({
    ...wave(size, sse, 10), number: i + 1, mock_peak_distinct: 1, undrained: 0, unattributed_model_http: 0,
    statements: { total: i < 2 ? 120 : 160, commits: 10 },
    redis: { delta: { total_commands_processed: 400, total_net_input_bytes: 800, total_net_output_bytes: 200 } },
    model_stream: { requests: 20 }, observers: { ready: sse ? size : 0, broken: 0 },
    runs: [0,1].map(j => ({ session_id: `test-${j}`, errors: [], completed_steps: 10, sent_to_sql_observed_ms: 200,
      mock_http: { rounds: 10, first_ms: j * 10, last_ms: j * 10 + 100 },
      ...(sse && { sse_observation: { terminal_matched: true, disconnected: false } }) })),
  }));
  const report = () => summarize(waves, 0, false, [2], plan, engine);
  const original = report();
  assert.equal(original.status, 'incomplete');
  assert.equal(original.release_evidence.complete, false);
  for (const group of original.groups) {
    assert.equal(group.actual_concurrency_peak, 1);
    assert.equal(group.metrics.sql_per_step, null);
    assert.equal(group.instant_diagnostic.session_span_min_wave_peak, 2);
    assert.equal(group.instant_diagnostic.sql_per_step.total, 7);
    assert.equal(group.instant_diagnostic.redis_per_step.commands, 20);
  }
  waves[0].runs[0].mock_http.last_ms = 10; // touching endpoints do not overlap
  assert.equal(report().groups[0].instant_diagnostic.session_span_min_wave_peak, 1);
  assert.equal(report().groups[0].instant_diagnostic.sql_per_step, null);
  waves[1].runs[1].sse_observation.terminal_matched = false;
  assert.equal(report().groups[1].instant_diagnostic.redis_per_step, null);
  waves[1].runs[1].sse_observation.terminal_matched = true;
  waves[2].runs[1].errors.push('tool_outcome');
  assert.equal(report().groups[1].instant_diagnostic.sql_per_step, null);
  assert.equal(report().status, 'fail');
  engine.configuration.mockDelayMs = 1000;
  assert.equal(report().groups[0].instant_diagnostic, undefined);
});

test('one target wave per subscription mode needs complete evidence even without a ratio', () => {
  const plan = schedule(1, 1, [200]);
  assert.deepEqual(plan, [{ size: 200, sse: false }, { size: 200, sse: true }]);
  const engine = { pids: [1], endpoint_fixed: true, configuration: { backend: 'sqlite', workload: 'steps' } };
  const run = waves => summarize(waves, 0, false, [200], plan, engine);
  assert.equal(run([]).status, 'incomplete');
  const waves = plan.map(({ sse }, i) => {
    const w = wave(200, sse, 10);
    w.number = i + 1;
    w.resources = { cpu_seconds: 1, wall_ms_including_endpoint_samples: 10000, peak_rss_bytes: 10 };
    w.statements = { total: 100, commits: 1 };
    for (const row of w.runs) row.completed_steps = 10;
    return w;
  });
  assert.equal(run(waves).status, 'pass');
  assert.equal(run(waves).release_evidence.complete, false);
  assert.deepEqual(run(waves).comparisons, []);
  waves[1].runs[0].errors.push('tool_outcome');
  assert.equal(run(waves).status, 'fail');
});

for (const count of [10, 20]) test(`mixed ${count}-step flow validates both Runs and all intermediate tools`, async () => {
  const { stepTurns, validateStepCalls, validateSteps, stepScenario } = await import('./benchmark-engine-matrix.mjs');
  const turns = stepTurns(count);
  const review = count === 10 ? 4 : 10;
  assert.equal(turns.length, count - 2);
  assert.deepEqual(turns.slice(review - 2, review + 2).map(t => t.response.tool_calls[0].name),
    ['Write', 'DispatchSubagent', 'WaitMailbox', 'Read']);
  assert.equal(turns[review + 1].required_subagent_result, 'benchmark review complete');
  const facts = [];
  function add(kind, fields, agent_id = 'm') {
    facts.push({ kind, session_id: 's', agent_id, run_id: agent_id === 'm' ? 'run' : 'review', seq: facts.length + 1, ...fields });
  }
  function round(step, call_id, mode, agent = 'm') {
    add('step.started', { step }, agent);
    add('model.call', { step, outcome: 'completed' }, agent);
    if (call_id) {
      add('tool.dispatched', { step, call_id, child: mode === 'DispatchSubagent' ? 'c' : null,
        mode: mode.toLowerCase() }, agent);
      if (mode === 'WaitMailbox') {
        add('wait.started', { step, call_id, block: 'block' });
        add('wait.ended', { step, call_id, block: 'block', outcome: 'resolved' });
      }
      add('tool.ended', { step, call_id, outcome: 'completed', read: mode === 'Read'
        ? `bench ${agent === 'c' || step === review + 2 ? review - 1 : step - 1}\n` : undefined }, agent);
    }
    add('step.ended', { step, outcome: 'completed' }, agent);
  }
  add('run.started', { request_id: 'input' });
  for (const [i, turn] of turns.entries()) {
    const tool = turn.response.tool_calls?.[0];
    round(i + 1, tool?.id, tool?.name);
    if (tool?.name === 'DispatchSubagent') {
      const seq = facts.at(-3).seq;
      add('run.started', { request_id: `d-s-m-${seq}-create_subagent` }, 'c');
      round(1, 'bench-read', 'Read', 'c');
    }
    if (tool?.name === 'WaitMailbox') {
      round(2, null, null, 'c');
      add('run.ended', { outcome: 'completed', stop: 'model_completed' }, 'c');
      add('input.received', { origin: 'c', request_id: `d-s-c-${facts.at(-1).seq}-return_result` });
    }
  }
  add('run.ended', { outcome: 'completed', stop: 'model_completed' });
  assert.deepEqual(validateSteps(facts, 'input', count), { run_id: 'run', terminal_seq: facts.length });
  assert.equal(validateSteps(facts, 'other', count).error, 'step_identity');
  assert.equal(validateSteps(facts.toSpliced(3, 1), 'input', count).error, 'step_sequence');
  for (const [kind, patch] of [['wait.ended', { block: 'other' }], ['input.received', { origin: 'other' }],
    ['run.started', { request_id: 'wrong' }], ['tool.ended', { read: 'wrong' }]]) {
    const altered = structuredClone(facts);
    Object.assign(altered.find(r => r.kind === kind && (!kind.startsWith('wait') && kind !== 'input.received' ? r.agent_id === 'c' : true)), patch);
    assert.ok(validateSteps(altered, 'input', count).error);
  }
  facts[4].outcome = 'interrupted';
  assert.equal(validateSteps(facts, 'input', count).error, 'tool_outcome');
  const calls = turns.map((_, i) => ({ tool_names: ['Write', 'Read', 'Edit', 'DispatchSubagent', 'WaitMailbox'],
    scenario: stepScenario, turn: i ? `${stepScenario}.${i + 1}` : null,
    finished: true, status: 200, body_end_ms: 1, response_write_ms: 2, response_end_ms: 952,
    first_frame_ms: 160, frames: 6, deltas: 2, stream_completed: true }));
  calls.splice(review, 0, ...[null, 'benchmark-workflow-child.2'].map(turn =>
    ({ ...calls[0], tool_names: ['Read'], scenario: 'benchmark-workflow-child', turn })));
  assert.equal(validateStepCalls(calls, 1000, count), null);
  for (const index of [0, review, calls.length - 1]) {
    const bad = structuredClone(calls);
    bad[index].tool_names = ['apply_patch'];
    assert.equal(validateStepCalls(bad, 1000, count), 'step_model_tools');
  }
  assert.ok(validateStepCalls(calls.slice(1), 1000, count));
  for (const invalid of [{ first_frame_ms: 952 }, { stream_completed: false }, { deltas: 1 }, { response_end_ms: 1002 }]) {
    assert.ok(validateStepCalls([{ ...calls[0], ...invalid }, ...calls.slice(1)], 1000, count));
  }
  calls.at(-1).turn = calls.at(-2).turn;
  assert.equal(validateStepCalls(calls, 1000, count), 'step_model_calls');
});

test('statement totals count only executions', async () => {
  const { statementTotals } = await import('./benchmark-engine-matrix.mjs');
  const digest = statement => ({ statement, count: 2 });
  assert.deepEqual(statementTotals(['PREPARE SELECT', 'EXECUTE SELECT', 'WITH', 'INSERT', 'BEGIN', 'COMMIT', 'DEALLOCATE X'].map(digest)),
    { total: 10, reads: 2, writes: 2, commits: 2, with_statements: 2 });
  assert.equal(statementTotals(null), null);
});

test('workflow counts private PG statements and MySQL binary executions exactly once', () => {
  const pg = { statementCounts: delta => delta?.dealloc === 0 ? { total: delta.statements } : null };
  const settings = { workload: 'workflow' };
  assert.deepEqual(benchmark.waveStatements(settings, pg, { statements: 68, dealloc: 0 }), { total: 68 });
  assert.equal(benchmark.waveStatements(settings, pg, { statements: 68, dealloc: 1 }), null);
  const text = [{ statement: 'START TRANSACTION', count: 3 }, { statement: 'COMMIT', count: 3 }];
  const mysql = (delta, rows = text) => benchmark.waveStatements({ ...settings, sampleMysqlStatements: true }, {}, delta, rows);
  const binary = { Com_stmt_execute: 27, Com_stmt_prepare: 5 };
  const totals = mysql(binary);
  assert.equal(totals.total, 33);
  assert.equal(totals.reads, null);
  assert.equal(totals.writes, null);
  assert.equal(totals.commits, 3);
  assert.equal(mysql(binary, [...text, { statement: 'EXECUTE SELECT ?', count: 27 }]).total, 33);
  assert.equal(mysql(null), null);
  assert.equal(mysql({ Com_stmt_execute: null }), null);
  assert.equal(mysql(binary, null), null);
  const counts = summarizeMysqlStatementCounts([{ runs: [{}], mysql_statement_deltas: text, statements: totals }]);
  assert.equal(counts.statements_per_session, 33);
  assert.equal(counts.parent_revision_reads_per_session, null);
});

test('Redis publication samples distinguish zero, unavailable, unconfirmed and counter reset', () => {
  const channel = { count: 1, bytes: 44, unconfirmed: 0 };
  const snap = changes => ({ docs: channel, live: channel, hints: channel, ...changes });
  const a = snap({}), b = snap({ hints: { count: 3, bytes: 142, unconfirmed: 1 } });
  const diff = benchmark.publicationDelta(a, b);
  assert.deepEqual(diff.docs, { count: 0, bytes: 0, unconfirmed: 0 });
  assert.deepEqual(diff.hints, { count: 2, bytes: 98, unconfirmed: 1 });
  assert.equal(benchmark.publicationDelta(b, a), null);
  assert.equal(benchmark.publicationDelta(null, a), null);
  assert.equal(benchmark.publicationDelta(a, snap({ live: {} })), null);
  const w = wave(1, false, 10);
  w.runs[0].completed_steps = 2;
  w.redis = { delta: { total_commands_processed: 30, cmdstat_evalsha: 6 }, publications: diff };
  const metrics = () => summarize([w], 0, false, [1,10]).groups[0].metrics.redis_per_step;
  assert.equal(metrics().evalsha, 3);
  assert.equal(metrics().publications.hints.count, 1);
  assert.equal(metrics().publications.docs.bytes, 0);
  w.redis.publications = null;
  assert.equal(metrics().publications, null);
});


// ---- W9: batch shape on the Store sample -----------------------------------------
// A physical commit, start or read names itself on every member's Sample:
// `batch = { id, role, members, queue }`. The leader is the one member that ran
// the SQL and carries phases; each peer only waited and carries no phase. This
// is what lets a report separate "one commit" from "several sessions in one commit".

const batch = (id, role, members, queue = 'commit') => ({ id, role, members, queue });
const leader = (id, members, queue) => ({ call: 'commit_model', elapsed_ns: 8_000_000, batch: batch(id, 'leader', members, queue),
  phases: [{ phase: 'checkout', count: 1, elapsed_ns: 2_000_000 }] });
const peer = (id, members, queue) => ({ call: 'commit_model', elapsed_ns: 3_000_000, batch: batch(id, 'peer', members, queue), phases: [] });
const plain = () => ({ call: 'commit_model', elapsed_ns: 8_000_000,
  phases: [{ phase: 'checkout', count: 1, elapsed_ns: 2_000_000 }] });
// One Run record whose Store samples are exactly the given ones.
const shapeOf = (...samples) => summarizeBatchShape([{ timing: { sql_samples: samples } }], percentiles);
// One Run record per argument, each holding that argument's samples.
const shapeOfRecords = (...records) => summarizeBatchShape(records.map(sql_samples => ({ timing: { sql_samples } })), percentiles);

test('a batch sample validates its declared shape and lets a peer carry no phase', () => {
  assert.deepEqual(validateSqlSamples([leader(1, 2), peer(1, 2)]), [leader(1, 2), peer(1, 2)]);
  assert.deepEqual(validateSqlSamples([leader(2, 1, 'start'), peer(3, 4, 'read')]),
    [leader(2, 1, 'start'), peer(3, 4, 'read')]);
  // A grouped read executes on a task of its own, so its leader legitimately carries no
  // phase on the sealing caller's task. It is still the executor and still carries its wait.
  // (Found on the real fixture: rejecting this shape dropped every sample of every run.)
  const groupedReadLeader = { call: 'lease_status', elapsed_ns: 5, phases: [], batch: batch(41, 'leader', 3, 'read') };
  assert.deepEqual(validateSqlSamples([groupedReadLeader]), [groupedReadLeader]);
  // A peer ran no SQL: a phase on a peer is the one contradiction the role rule catches.
  assert.equal(validateSqlSamples([{ ...peer(1, 2), phases: [{ phase: 'checkout', count: 1, elapsed_ns: 1 }] }]), null);
  // The batch key is validated as strictly as the rest of the sample.
  for (const invalid of [null, {}, 'x', { id: 1, role: 'leader', members: 2 },
    { id: 1, role: 'peer', members: 2, queue: 'other' }, { id: 0, role: 'peer', members: 2, queue: 'commit' },
    { id: 1, role: 'peer', members: 1, queue: 'commit' }, { id: 1, role: 'peer', members: '2', queue: 'commit' },
    { id: 1.5, role: 'peer', members: 2, queue: 'commit' }, { id: 1, role: 'Peer', members: 2, queue: 'commit' },
    { id: 1, role: 'peer', members: 2, queue: 'commit', session_id: 's-1' }]) {
    assert.equal(validateSqlSamples([{ ...peer(1, 2), batch: invalid }]), null, JSON.stringify(invalid));
  }
  // An old engine line without the key keeps the shape it always had.
  assert.deepEqual(validateSqlSamples([plain()]), [plain()]);
  // A phaseless sample is evidence only when a queue labelled whose wait it is.
  assert.equal(validateSqlSamples([{ call: 'commit_model', elapsed_ns: 5, phases: [] }]), null);
});

test('the trace whitelist admits a batch sample and still rejects any unknown record key', () => {
  const sample = { ...trace, sql_samples: [leader(1, 2), peer(1, 2)] };
  const parsed = parseTraceLine(`ENGINE_BENCH_V1 ${JSON.stringify(sample)}`);
  assert.deepEqual(parsed.sql_samples, [leader(1, 2), peer(1, 2)]);
  // The whitelist guards the Run record's own keys. `batch` rides a nested
  // Sample, so a top-level `batch` is still an unknown key and voids the line.
  assert.equal(parseTraceLine(`ENGINE_BENCH_V1 ${JSON.stringify({ ...sample, batch: { id: 1 } })}`), null);
  const { timing, reason } = validateTiming([parsed], identity);
  assert.equal(reason, null);
  assert.equal(timing.sql_samples.length, 2, 'a peer Sample reaches the report instead of being dropped');
  assert.equal(validateTiming([{ ...trace, sql_samples: [{ ...peer(1, 2), batch: { id: 1 } }] }], identity).reason,
    'invalid_store_samples');
});

test('batch_shape counts each physical batch once by its leader, per queue', () => {
  const shape = shapeOf(leader(1, 2), peer(1, 2), leader(2, 1));
  assert.equal(shape.batch_unlabeled, 0);
  // Member sizes are [1, 2]: nearest-rank p50 is the lower one, as in every other percentile here.
  assert.deepEqual(shape.commit, { single: 1, group: 1, batches: 2, members_total: 3, members_p50: 1, members_p95: 2,
    members_max: 2, leader_samples: 2, peer_samples: 1 });
  assert.equal(shape.commit.single + shape.commit.group, shape.commit.batches);
  assert.equal(shape.commit.members_total, 2 + 1, 'the leaders\' declared members add up');
  // Queues are reported separately and only when a sample names them.
  const mixed = shapeOf(leader(3, 1, 'start'), leader(4, 1, 'start'), peer(5, 3, 'read'), peer(5, 3, 'read'), peer(5, 3, 'read'));
  assert.deepEqual(mixed.start, { single: 2, group: 0, batches: 2, members_total: 2, members_p50: 1, members_p95: 1,
    members_max: 1, leader_samples: 2, peer_samples: 0 });
  assert.equal(mixed.commit, undefined);
  // Peers are visible but are never counted as batches: a queue with only peers
  // reports the peers and no batch statistics, not a zeroed shape.
  assert.deepEqual(shapeOf(peer(9, 2)), { commit: { leader_samples: 0, peer_samples: 1 }, batch_unlabeled: 0 });
  assert.equal(shapeOf(peer(9, 2)).batch_unlabeled, 0);
  // Each member leaves its own sample on its own record: three records, one group of three.
  const records = [[leader(7, 3)], [peer(7, 3)], [peer(7, 3)]].map(sql_samples => ({ timing: { sql_samples } }));
  assert.deepEqual(summarizeBatchShape(records, percentiles).commit, { single: 0, group: 1, batches: 1, members_total: 3,
    members_p50: 3, members_p95: 3, members_max: 3, leader_samples: 1, peer_samples: 2 });
});

test('batch_shape refuses a contradiction instead of guessing', () => {
  // Two leaders naming one physical batch on one record.
  assert.equal(shapeOf(leader(1, 2), leader(1, 2)), null);
  // A leader of another queue is a different batch and no contradiction.
  assert.ok(shapeOf(leader(1, 2, 'commit'), leader(1, 2, 'start')));
  // A peer on the same record may not disagree with its leader's member count.
  assert.equal(shapeOf(leader(1, 2), peer(1, 3)), null);
  assert.ok(shapeOf(leader(1, 2), peer(1, 2)));
  // A peer whose leader is on another record is a truncated view, not a contradiction.
  assert.ok(shapeOf(peer(1, 3)));
});

test('batch_shape is published per group for every workload and an old engine leaves it null', () => {
  const rows = samples => wave(2, false, 10).runs.map(row => ({ ...row, timing: { ...row.timing, sql_samples: samples() } }));
  const tagged = [
    { ...wave(2, false, 10), runs: [rows(() => [leader(1, 2)])[0], rows(() => [peer(1, 2)])[0]] },
    wave(120, false, 10), wave(2, true, 10), wave(120, true, 10),
  ];
  const { groups, comparisons } = judge(tagged);
  const group = (report, requested) => report.groups.find(group => !group.sse && group.requested === requested);
  assert.deepEqual(group({ groups }, 2).batch_shape, { commit: { single: 0, group: 1, batches: 1, members_total: 2, members_p50: 2,
    members_p95: 2, members_max: 2, leader_samples: 1, peer_samples: 1 }, batch_unlabeled: 0 });
  assert.equal(group({ groups }, 120).batch_shape, null, 'no labelled sample leaves no batch_shape');
  assert.equal(comparisons[0].status, 'pass', 'batch_shape is a diagnostic and never gates');
  // A workflow run publishes it under the same key. Each Run is its own record, so two
  // runs each holding one leader sample are two physical batches, not one.
  const workflowRuns = rows(() => [leader(1, 2)]);
  const workflow = summarize([{ ...wave(2, false, 10), sse: true, workflow_chains_verified: 2, runs: workflowRuns },
    { ...wave(120, false, 10), sse: true, workflow_chains_verified: 120 }], 0, false,
  undefined, undefined, { ...oneEngine, configuration: { workload: 'workflow' } });
  const workflowShape = workflow.groups.find(group => group.sse && group.requested === 2).batch_shape;
  assert.equal(workflowShape.commit.group, 2);
  assert.equal(workflowShape.commit.batches, 2);
  assert.equal(workflowShape.commit.single + workflowShape.commit.group, workflowShape.commit.batches);
  // A line with no batch key, from an engine built before this field, is counted, not dropped, and not a failure.
  const old = [{ ...wave(2, false, 10), runs: rows(() => [plain()]) }, wave(120, false, 10), wave(2, true, 10), wave(120, true, 10)];
  const oldReport = judge(old);
  assert.deepEqual(group(oldReport, 2).batch_shape, { batch_unlabeled: 2 });
  assert.equal(oldReport.status, 'pass');
  // A group with no Store sample at all has no batch_shape, as before this field existed.
  assert.equal(group(oldReport, 120).batch_shape, null);
  const mixed = [{ ...wave(2, false, 10), runs: [{ ...rows(() => [leader(1, 2), plain()])[0] }, rows(() => [peer(1, 2)])[0]] },
    wave(120, false, 10), wave(2, true, 10), wave(120, true, 10)];
  assert.equal(group(judge(mixed), 2).batch_shape.batch_unlabeled, 1);
});

test('scale-out requires all 400 workflows, actual three-node overlap and matching SSE terminals', () => {
  const waves = [false, true].flatMap(sse => [1, 400].map(requested => ({
    requested, sse, mock_peak_distinct: requested, workflow_chains_verified: requested,
    statements: { total: requested === 1 ? 61 : 24000 }, redis: { delta: { total_commands_processed: 12 * requested } },
    node_count: requested === 1 ? 1 : 3, observers: { ready: sse ? requested : 0, completed: sse ? requested : 0, broken: 0 },
    lease_holders: requested === 1 ? ['0'] : ['0', '1', '2'],
    runs: Array.from({ length: requested }, (_, i) => ({
      completed_steps: 6, errors: [], sent_to_sql_observed_ms: requested === 1 ? 5000 : 6000,
      timing: { node_id: String(i % 3) }, ...(sse && { sse_observation: { terminal_matched: true } }),
    })),
  })));
  const judge = () => benchmark.judgeScaleOut(waves, { baselineWaves: 1, stressWaves: 1 });
  assert.equal(judge().status, 'pass');
  const { baseline, stress } = judge().comparisons[0];
  assert.equal(baseline.cost.sql_status, 'fail');
  assert.equal(stress.cost.sql_per_step, 10);
  assert.equal(stress.cost.sql_status, 'pass');
  assert.equal(stress.cost.redis_commands_per_step, 2);
  waves[1].runs[0].completed_steps--;
  assert.equal(judge().comparisons[0].stress.cost, null);
  waves[1].runs[0].completed_steps++;
  waves[1].runs.forEach(row => { row.sent_to_sql_observed_ms++; });
  assert.equal(judge().status, 'fail');
  waves[1].runs.forEach(row => { row.sent_to_sql_observed_ms--; });
  waves[3].mock_peak_distinct--;
  assert.equal(judge().status, 'incomplete');
  waves[3].mock_peak_distinct++;
  waves[3].runs[0].sse_observation.terminal_matched = false;
  assert.equal(judge().status, 'incomplete');
  waves[3].runs[0].sse_observation.terminal_matched = true;
  // A normal release has no trace sink. Require a simultaneous lease sample
  // from the wave, even if instrumentation is available.
  waves.forEach(w => w.runs.forEach(row => { row.timing = null; }));
  assert.equal(judge().status, 'pass');
  waves[1].lease_holders = ['0', '1', '1'];
  assert.equal(judge().status, 'incomplete');
  waves[1].lease_holders = ['0', '1', '2'];
  waves[1].runs[0].timing = { node_id: 'outside' };
  assert.equal(judge().status, 'incomplete');
  waves[1].runs.forEach((row, i) => { row.timing = { node_id: String(i % 3) }; });
  delete waves[1].lease_holders;
  assert.equal(judge().status, 'incomplete');
});


test('sustained slots replace only observed terminals and drain each accepted session', async () => {
  let clock = 0;
  const active = new Map(), retired = new Set(), unused = [];
  const slot = i => ({ id: String(i), row: {} });
  const load = await runClosedLoop({
    slots: [slot(0), slot(1)], reserve: 2, seconds: 1, timeoutMs: 500, rampMs: 0, pollMs: 100,
    now: () => clock, sleep: async ms => { clock += ms; },
    async prepare(i) { return slot(i); },
    async launch(item) {
      assert.ok(clock < 1000);
      assert.ok(!active.has(item.id) && !retired.has(item.id));
      item.row.sent_ms = clock;
      active.set(item.id, clock);
      assert.ok(active.size <= 2);
    },
    async probe(ids) {
      assert.deepEqual(ids, [...active.keys()]);
      return ids.filter(id => clock - active.get(id) >= (id === '0' ? 100 : 300));
    },
    async sample() { return []; },
    async retire(item) {
      assert.ok(active.delete(item.id));
      assert.ok(item.row.sent_to_sql_observed_ms >= 100);
      retired.add(item.id);
    },
    async dispose(item) { unused.push(item.id); },
  });
  assert.equal(load.failure, undefined);
  assert.equal(load.undrained, 0);
  assert.equal(active.size, 0);
  assert.ok(retired.size > 4);
  assert.equal(load.extra_created + 2, retired.size + unused.length);
  assert.ok(load.drain_ms > 0);
});

test('sustained windows count initial occupancy, late drains and only verified completions', () => {
  const rows = [
    { sent_ms: 0, sent_to_sql_observed_ms: 2000, errors: [] },
    { sent_ms: 1000, sent_to_sql_observed_ms: 1000, errors: ['failed'] },
    { sent_ms: 2000, sent_to_sql_observed_ms: 1500, errors: [] },
  ];
  const [first, second] = sustainedWindows(rows, { seconds: 2, start_ms: 1000, leases: [] }, percentiles, 1);
  assert.equal(first.mean_in_flight, 2);
  assert.equal(first.errors, 1);
  assert.equal(first.completions, 0);
  assert.equal(second.mean_in_flight, 1);
  assert.equal(second.completions, 1);
  assert.equal(second.latency_ms.p95, 1500);
});

test('sustained admission needs full occupancy, three holders per window and matching terminals', () => {
  const waves = [false, true].flatMap(sse => [1, 400].map(capacity => {
    const requested = capacity === 1 ? 1 : 2400;
    return { sse, requested, workflow_chains_verified: requested, model_http_requests: 6 * requested,
      node_count: capacity === 1 ? 1 : 3, lease_holders: capacity === 1 ? ['a'] : ['a', 'b', 'c'],
      observers: { ready: sse ? requested : 0, completed: sse ? requested : 0, broken: 0 },
      runs: Array.from({ length: requested }, (_, i) => ({
        completed_steps: 6, sent_to_sql_observed_ms: 5000, offset_ms: i * 12, errors: [],
        ...(sse && { sse_observation: { terminal_matched: true } }),
      })),
      ...(capacity === 400 && { sustained: { capacity, seconds: 30,
        windows: [{ issued: requested, completions: requested, mean_in_flight: 400, three_node_samples: 30 }] } }),
    };
  }));
  const judge = () => benchmark.judgeSustained(waves, { baselineWaves: 1, sustainSeconds: 30 });
  assert.equal(judge().status, 'pass');
  const window = waves[1].sustained.windows[0];
  window.mean_in_flight = 280;
  assert.equal(judge().status, 'incomplete');
  window.mean_in_flight = 400;
  window.three_node_samples = 0;
  assert.equal(judge().status, 'incomplete');
  window.three_node_samples = 30;
  waves[3].runs[0].sse_observation.terminal_matched = false;
  assert.equal(judge().status, 'incomplete');
});

test('a timeout drains the load without replacing a potentially live session', async () => {
  let time = 0, launches = 0;
  const row = { errors: [] };
  const result = await runClosedLoop({
    slots: [{ id: 'a', row }], reserve: 1, seconds: 1, timeoutMs: 120,
    now: () => time, sleep: async ms => { time += ms; }, rampMs: 0, pollMs: 50,
    async prepare() { return { id: 'b', row: {} }; },
    async launch() { launches++; }, async retire() { throw new Error('unexpected terminal'); },
    async probe() { return []; }, async sample() { return []; }, async dispose() {},
  });
  assert.equal(result.failure, 'terminal_timeout');
  assert.equal(result.undrained, 1);
  assert.equal(launches, 1);
  assert.deepEqual(row.errors, ['durable_terminal_unobserved']);
});
