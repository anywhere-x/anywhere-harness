import { readFile, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';

import { matchesFunctionTools, mixedTools, stepScenario } from './benchmark-engine-matrix.mjs';
import { AGENT, REQUEST_HEADER, traceKey } from './benchmark-engine-fixture.mjs';

export const WORKFLOW_PROMPT = 'Write the project draft, have a subagent read it, and finish after its review returns.';
export const PARENT_TOOLS = ['Write', 'DispatchSubagent', 'WaitMailbox'];
const CHILD_TOOLS = ['Read'];
const PARENT = 'benchmark-workflow-parent';
const CHILD = 'benchmark-workflow-child';
const REVIEW = 'bench-review';
const WORKFLOW_SUBAGENT_MODELS = [PARENT, CHILD].map(id => ({ id, label: `${id}-v1` }));
const DRAFT = 'draft.txt';
const DRAFT_BYTES = 'benchmark workflow draft\n';
const CHILD_ANSWER = 'benchmark review complete';
const PARENT_ANSWER = 'benchmark workflow complete';
const PARENT_CALLS = ['bench-write', 'bench-dispatch', 'bench-wait'];
const CHILD_CALLS = ['bench-read'];
const WORKSPACE_ID = 'benchmark';
const WORKFLOW_PERMISSION = 'Allow file reads and writes in the benchmark workspace.';
const environmentKinds = new Set([
  'model_init', 'permission_init', 'workspace_init', 'model_switch', 'permission_switch',
  'workspace_list_change', 'workspace_switch', 'tool_unavailable', 'tool_recovered',
]);

function codeSpan(value) {
  const text = value.replaceAll('\r', '\\r').replaceAll('\n', '\\n');
  const longest = (text.match(/`+/g) ?? []).reduce((max, run) => Math.max(max, run.length), 0);
  const fence = '`'.repeat(longest + 1);
  const pad = longest || text.startsWith(' ') || text.endsWith(' ') ? ' ' : '';
  return `${fence}${pad}${text}${pad}${fence}`;
}

// The native protocol HTTP Device used by the fixture provides these facts on
// Linux and macOS. Before first contact, all three fields remain unknown.
function deviceShell(os) {
  return os === 'linux' || os === 'darwin'
    ? { shell: '/bin/sh', shell_syntax: 'Native /bin/sh syntax; command arguments are passed with -c.' }
    : { shell: '', shell_syntax: '' };
}

function deviceDetails(os) {
  const { shell, shell_syntax } = deviceShell(os);
  return [`OS: ${codeSpan(os || 'Unspecified')}`, `Shell: ${codeSpan(shell || 'Unspecified')}`,
    `Shell syntax: ${codeSpan(shell_syntax || 'Unspecified')}`];
}

// The fixture declares one unnamed workspace on one unnamed Device, with
// the effective working directory equal to its configured workspace root.
function workspaceText(project, deviceOs) {
  if (!project) return [
    '- Primary workspace: Unspecified',
    '- Device ID: Unspecified',
    '- Current Working Directory: Unspecified',
    '',
    'The primary workspace is unavailable; relative file and command tools have no default location. You can still reply.',
  ].join('\n');
  return [
    `### Device ID: ${codeSpan(project.deviceId)}`,
    ...deviceDetails(deviceOs).map(detail => `- ${detail}`),
    `- Primary workspace ID: ${codeSpan(WORKSPACE_ID)}`,
    `  - Current Working Directory: ${codeSpan(project.workspace)} (workspace root)`,
    '',
    "Relative paths and commands use the primary workspace's current directory.",
  ].join('\n');
}

function reminder(kind, title, body) {
  return { kind, title, content: `## ${title}\n\n${body}` };
}

// CF-19 golden values derived from the fixed benchmark inputs, independently of either observed receipt.
export function expectedEnvironment(model, permission, project, subagentModels = [], deviceOs = '', isMain = true, modelId = model) {
  const identity = model;
  const capability = 'text input';
  const modelInit = `- Model: ${codeSpan(identity)}\n- Input capability: ${capability}`;
  const catalogue = subagentModels.map(({ id, label = id }) => ({ id, label, reference: label }));
  const directory = [
    '### Available models for subagents',
    '',
    'For automatic selection, use a listed `model:level` choice.',
    '',
    ...catalogue.flatMap(({ label }) => [
      `- **${codeSpan(label)}**`,
      '  - Model choices: none available for explicit selection',
    ]),
  ].join('\n');
  const modelDirectory = isMain
    ? '\n\n' + (catalogue.length ? directory : 'No models are available for subagents.')
    : '';
  return {
    snapshot: {
      version: 1, model: { identity, key: `id:${modelId}`, capability, catalogue_format: catalogue.length ? 1 : 0,
        ...(catalogue.length && { subagent_models: catalogue }) }, permission,
      workspaces: project ? { [WORKSPACE_ID]: { name: '', path: project.workspace, device_id: project.deviceId,
        device: { name: '', description: '', os: deviceOs, ...deviceShell(deviceOs) } } } : {},
      location: project ? { workspace_id: WORKSPACE_ID, device_id: project.deviceId, cwd: project.workspace, available: true }
        : { workspace_id: '', device_id: '', cwd: '', available: false },
      workspace_fallback_request_id: null, unavailable: {},
    },
    reminders: [
      reminder('model_init', 'Current Model', modelInit + modelDirectory),
      reminder('permission_init', 'Current Permission', permission),
      reminder('workspace_init', 'Current Workspace', workspaceText(project, deviceOs)),
    ],
  };
}

function workflowEnvironment(scenario, project, coldChild = false, coldResume = false) {
  // The launcher starts a private native HTTP file Device for each session in
  // each wave. Its platform is the driver's platform, not an observed output.
  // On a single node the parent's Write makes these facts available to P2
  // and to the child before the child's baseline.
  const os = { darwin: 'darwin', linux: 'linux', win32: 'windows' }[process.platform] ?? 'posix';
  const parent = scenario === PARENT;
  const catalogue = parent ? WORKFLOW_SUBAGENT_MODELS : [];
  const baseline = expectedEnvironment(`${scenario}-v1`, WORKFLOW_PERMISSION, project, catalogue, parent || coldChild ? '' : os, parent, scenario);
  if (!parent && !coldChild) return [{ step: 0, ...baseline }];
  const { snapshot } = expectedEnvironment(`${scenario}-v1`, WORKFLOW_PERMISSION, project, catalogue, os, parent, scenario);
  const notices = [{ step: 0, ...baseline }, { step: 1, snapshot, reminders: [
    reminder('workspace_list_change', 'Available Workspaces Changed', workspaceText(project, os)),
  ] }];
  // The parent can resume after WaitMailbox on a third node with no local Device facts.
  if (parent && coldResume) notices.push({ step: 3, snapshot: baseline.snapshot, reminders: [
    reminder('workspace_list_change', 'Available Workspaces Changed', workspaceText(project, '')),
  ] });
  return notices;
}

function isEnvironmentNotice(row) {
  return row.kind === 'input.received' && row.content?.kind === 'system_notice' && row.content.source === 'environment';
}

export function matchesEnvironmentNotice(row, runId, { snapshot, reminders, step = 0 }) {
  if (!isEnvironmentNotice(row) || row.run_id !== runId || row.step !== step) return false;
  return Number.isFinite(row.occurred_at) && row.occurred_at > 0 && isDeepStrictEqual(row.content, {
    kind: 'system_notice', source: 'environment', title: reminders.length === 1 ? reminders[0].title : 'Environment Notice',
    messages: reminders.map(reminder => ({ ...reminder, role: 'system-reminder', timestamp: 0, metadata: {}, payload: {} })),
    tool_state_update: { environment: snapshot },
  });
}

// Responses carries each reminder as a user item stamped with the committed row time.
export function environmentInput(input, { reminders }, firstTurn, change, firstCall = PARENT_CALLS[0]) {
  if (!Array.isArray(input)) return null;
  const positions = [];
  for (const [index, item] of input.entries()) {
    if (typeof item?.content !== 'string') continue;
    const kind = /^<system-reminder\b[^>]*\bkind\s*=\s*["']([^"']+)["']/.exec(item.content)?.[1];
    if (environmentKinds.has(kind)) positions.push(index);
  }
  const start = positions[0], end = start + reminders.length;
  if (positions.length !== reminders.length + Number(Boolean(change)) || start < 1 ||
      input[start - 1]?.role !== 'user' || input.slice(0, start - 1).some(item => item?.role !== 'system') ||
      (firstTurn && end !== input.length) ||
      reminders.some((_, index) => positions[index] !== start + index)) return null;
  const occurredAt = reminderTime(input[start]);
  if (!occurredAt || !reminders.every((expected, index) =>
    matchesWireReminder(input[start + index], expected, occurredAt))) return null;
  if (!change) return { start, occurredAt };

  // Device discovery follows the first Write (parent) or Read (remote child).
  const changeIndex = end + 2;
  if (positions.at(-1) !== changeIndex || input[end]?.type !== 'function_call' ||
      input[end].call_id !== firstCall || input[end + 1]?.type !== 'function_call_output' ||
      input[end + 1].call_id !== firstCall) return null;
  const changeOccurredAt = reminderTime(input[changeIndex]);
  if (!changeOccurredAt || !matchesWireReminder(input[changeIndex], change, changeOccurredAt)) return null;
  return { start, occurredAt, changeIndex, changeOccurredAt };
}

function reminderTime(item) {
  return / occurred_at="(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})">/.exec(item?.content)?.[1];
}

function matchesWireReminder(item, { kind, title, content }, occurredAt) {
  const body = content.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
  return isDeepStrictEqual(item, { role: 'user',
    content: `<system-reminder kind="${kind}" title="${title}" occurred_at="${occurredAt}">${body}</system-reminder>`,
  });
}

export function workflowConfig(baseUrl, requestId, deviceConfig, parentScenario = PARENT) {
  function model(scenario) {
    return {
      id: scenario, provider: 'openai-responses', name: `${scenario}-v1`, base_url: baseUrl, max_retries: 0,
      extra_headers: { 'x-mock-scenario': scenario, [REQUEST_HEADER]: requestId },
      response_header_forwarding: { 'x-mock-next-turn': 'x-mock-turn' },
    };
  }
  const parent = model(PARENT);
  // The scripted parent sends function_call Write, never a custom patch.
  parent.supports_custom_tools = false;
  parent.extra_headers['x-mock-scenario'] = parentScenario;
  return {
    ...deviceConfig,
    agent: { name: 'assistant', tools: parentScenario === stepScenario ? mixedTools : PARENT_TOOLS, model_policy: { model_id: PARENT } },
    models: [parent, model(CHILD)],
    subagents: [{
      name: REVIEW, label: 'Draft review', description: 'Read the draft in the current workspace and report the review.',
      model_policy: { model_id: CHILD }, tools: CHILD_TOOLS,
    }],
  };
}

function hasInput(input, text) {
  return input.some(item => typeof item?.content === 'string' && item.content.includes(text));
}

export function summarizeWorkflowAttempts(calls) {
  const phases = new Map([[PARENT, 4], [CHILD, 2], [coordinator, 5], [reviewer, 1]]);
  const knownTools = new Set([...PARENT_TOOLS, ...CHILD_TOOLS, ...COORDINATION_TOOLS, 'Edit', 'apply_patch']);
  return calls.slice(0, 12).map(({ scenario, turn, status, tool_names: names, mock_error_code }) => {
    const count = phases.get(scenario);
    const index = turn === null ? 1 : Array.from({ length: count ?? 0 }, (_, i) => i + 2)
      .find(i => i <= count && turn === `${scenario}.${i}`);
    const errorCode = /^[A-Z][A-Z0-9_]{0,63}$/.test(mock_error_code) ? mock_error_code : null;
    return {
      role: [PARENT, coordinator].includes(scenario) ? 'parent' : [CHILD, reviewer].includes(scenario) ? 'child' : 'unknown',
      turn: count ? index ?? null : null,
      status: Number.isInteger(status) && status >= 100 && status <= 599 ? status : null,
      ...(errorCode && { error_code: errorCode }),
      tools: Array.isArray(names) ? names.slice(0, 8).map(name => knownTools.has(name) ? name : 'unknown') : null,
    };
  });
}

export function validateWorkflowMock(calls, requestId, childId, project, coldChild = false, coldResume = false) {
  if (calls.length !== 6) return 'workflow_model_count';
  for (const [scenario, names, callIds] of [[PARENT, PARENT_TOOLS, PARENT_CALLS], [CHILD, CHILD_TOOLS, CHILD_CALLS]]) {
    const turns = calls.filter(call => call.scenario === scenario);
    if (turns.length !== callIds.length + 1) return 'workflow_model_role_count';
    if (!project?.workspace || !project.deviceId) return 'workflow_model_environment';
    const [baseline, change, resume] = workflowEnvironment(scenario, project, coldChild, coldResume);
    let firstEnvironment, postWriteEnvironment;
    for (const [index, call] of turns.entries()) {
      const outputs = Array.isArray(call.input) && call.input.filter(item => item.type === 'function_call_output');
      if (call.request_id !== requestId || call.method !== 'POST' || call.path !== '/v1/responses' ||
          call.turn !== (index === 0 ? null : `${scenario}.${index + 1}`) ||
          call.authorization_present || !call.finished || call.status !== 200 ||
          call.model !== `${scenario}-v1` || call.stream !== true ||
          !matchesFunctionTools(call.tool_names, names) ||
          !Array.isArray(outputs) || outputs.length !== index ||
          !callIds.slice(0, index).every(id => outputs.some(item => item.call_id === id && typeof item.output === 'string')) ||
          !Number.isFinite(call.body_end_ms) || !Number.isFinite(call.response_write_ms) ||
          !Number.isFinite(call.response_end_ms) || call.response_write_ms < call.body_end_ms ||
          call.response_end_ms < call.response_write_ms) {
        return 'workflow_model_http';
      }
      let input = call.input;
      if (resume && index === 3) {
        const item = input.at(-1), time = reminderTime(item);
        if (!time || !matchesWireReminder(item, resume.reminders[0], time)) return 'workflow_model_environment';
        input = input.slice(0, -1);
      }
      const environment = environmentInput(input, baseline, index === 0, index > 0 && change?.reminders[0], callIds[0]);
      if (!environment) return 'workflow_model_environment';
      const { start, occurredAt, changeIndex, changeOccurredAt } = environment;
      if (index === 0) firstEnvironment = { start, occurredAt };
      else if (!isDeepStrictEqual({ start, occurredAt }, firstEnvironment)) return 'workflow_model_environment';
      if (changeOccurredAt) {
        const receipt = { changeIndex, changeOccurredAt };
        if (index === 1) postWriteEnvironment = receipt;
        else if (!isDeepStrictEqual(receipt, postWriteEnvironment)) return 'workflow_model_environment';
      }
    }
    if (scenario === PARENT) {
      const final = turns.at(-1).input;
      const dispatch = final.find(item => item.type === 'function_call_output' && item.call_id === PARENT_CALLS[1]);
      const reply = /^<tool-result ended_at="[^"]+" duration_ms="[^"]+">(.+)<\/tool-result>$/.exec(dispatch?.output ?? '');
      let dispatched;
      if (reply) {
        try { dispatched = JSON.parse(reply[1]); } catch { return 'workflow_dispatch_output'; }
      }
      if (dispatched?.status !== 'dispatched' || (childId && dispatched.agent_id !== childId)) return 'workflow_dispatch_output';
      const reminders = final.filter(item => item.role === 'user' && typeof item.content === 'string' &&
        /^<system-reminder kind="subagent_result"(?: [a-z_]+="[^"<>]*")*>benchmark review complete<\/system-reminder>$/.test(item.content));
      if (!hasInput(turns[0].input, WORKFLOW_PROMPT) || reminders.length !== 1) return 'workflow_parent_result_input';
    } else {
      const output = turns.at(-1).input.find(item => item.type === 'function_call_output' && item.call_id === CHILD_CALLS[0]);
      if (!output?.output.includes(DRAFT_BYTES.trimEnd())) return 'workflow_read_output';
    }
  }
  return null;
}

function terminal(rows, calls, answer) {
  const runs = rows.filter(row => row.kind === 'run.started' || row.kind === 'run.ended');
  if (runs.length !== 2 || runs[0].kind !== 'run.started' || runs[1].kind !== 'run.ended') return null;
  const [start, end] = runs;
  const models = rows.filter(row => row.kind === 'model.call');
  const count = calls.length + 1;
  if (!start.run_id || end.run_id !== start.run_id || models.length !== count ||
      end.content?.outcome !== 'completed' || end.content.stop_reason?.kind !== 'model_completed' ||
      models.at(-1)?.content?.message?.content !== answer ||
      models.some((row, index) => row.run_id !== start.run_id || row.step !== index + 1 ||
        row.content?.outcome !== 'completed' || row.content.attempts !== 1)) return null;
  const startedSteps = rows.filter(row => row.kind === 'step.started' && row.run_id === start.run_id);
  const endedSteps = rows.filter(row => row.kind === 'step.ended' && row.run_id === start.run_id);
  if (startedSteps.length !== count || endedSteps.length !== count || models.some((model, index) =>
    startedSteps[index].step !== model.step || endedSteps[index].step !== model.step ||
    !(startedSteps[index].seq < model.seq && model.seq < endedSteps[index].seq) ||
    endedSteps[index].content?.outcome !== 'completed')) return null;
  const tools = rows.filter(row => row.kind === 'tool.ended');
  if (tools.length !== calls.length || tools.some((row, index) => row.run_id !== start.run_id ||
      row.step !== index + 1 || row.content?.call_id !== calls[index] || row.content.outcome !== 'completed')) return null;
  return { start, end, startedSteps, endedSteps, models, tools };
}

function hasWorkflowEnvironment(rows, intake, run, scenario, project, coldChild = false, coldResume = false) {
  const expected = workflowEnvironment(scenario, project, coldChild, coldResume);
  const notices = rows.filter(isEnvironmentNotice);
  return notices.length === expected.length && expected.every((notice, index) => {
    const row = notices[index];
    const before = notice.step === 0 ? intake : run.endedSteps[notice.step - 1];
    const after = run.startedSteps[notice.step];
    return Number.isSafeInteger(row.seq) && run.start.seq < before.seq && before.seq < row.seq && row.seq < after.seq &&
      (notice.step !== 1 || (run.tools[0].seq < row.seq && row.seq < run.models[1].seq)) && matchesEnvironmentNotice(row, run.start.run_id, notice);
  });
}

export function validateWorkflowJournal(facts, { session_id: session, request_id: requestId }, { workspace, deviceId }, cluster = false) {
  const main = facts.filter(row => row.agent_id === AGENT);
  const children = facts.filter(row => row.agent_id !== AGENT);
  const id = children[0]?.agent_id;
  if (!id || children.some(row => row.agent_id !== id)) {
    return { error: 'workflow_child_identity', diagnostic: { parent: factOutcomes(main, PARENT_CALLS) } };
  }
  const parent = terminal(main, PARENT_CALLS, PARENT_ANSWER);
  const child = terminal(children, CHILD_CALLS, CHILD_ANSWER);
  if (!parent || !child) return { error: 'workflow_terminal_or_steps', diagnostic: {
    parent: factOutcomes(main, PARENT_CALLS), child: factOutcomes(children, CHILD_CALLS),
  } };
  const inputs = main.filter(row => row.kind === 'input.received' && !isEnvironmentNotice(row));
  const initial = inputs[0];
  if (inputs.length !== 2 || initial.content?.request_id !== requestId ||
      initial.content.messages?.[0]?.content !== WORKFLOW_PROMPT ||
      parent.start.content?.trigger?.request_id !== requestId || parent.start.content.trigger.kind !== 'user_message') {
    return { error: 'workflow_initial_input' };
  }
  const file = join(workspace, DRAFT);
  // Only Write's {workspace} permission expands the workspace on the Device.
  // Read reports the resolved file, while session.created proves its inherited cwd.
  for (const [rows, callId, mode, workspaceFact] of [
    [main, PARENT_CALLS[0], 'write', workspace], [children, CHILD_CALLS[0], 'read', null],
  ]) {
    const dispatches = rows.filter(row => row.kind === 'tool.dispatched' && row.content?.call_id === callId);
    const resolved = dispatches[0]?.content.resolved_file;
    if (dispatches.length !== 1 || resolved?.producer !== 'file_tool' || resolved.mode !== mode ||
        resolved.resolved_path !== file || resolved.workspace_path !== workspaceFact) {
      return { error: 'workflow_resolved_file', diagnostic: { mode, dispatched: dispatches.length } };
    }
    if (dispatches[0].content.allow_basis.remote_device_id !== deviceId) {
      return { error: 'workflow_device_identity', diagnostic: { mode } };
    }
  }
  if (child.tools[0].content?.message?.content !== DRAFT_BYTES) return { error: 'workflow_read_fact' };
  const created = children.filter(row => row.kind === 'session.created');
  const task = children.filter(row => row.kind === 'input.received' && !isEnvironmentNotice(row));
  const returned = inputs[1];
  const dispatch = main.filter(row => row.kind === 'tool.dispatched' && row.content?.call_id === PARENT_CALLS[1]);
  if (created.length !== 1 || task.length !== 1 || dispatch.length !== 1 ||
      created[0].content?.parent_agent_id !== AGENT || created[0].content.parent_call_id !== PARENT_CALLS[1] ||
      created[0].content.name !== REVIEW || task[0].content?.origin?.agent_id !== AGENT ||
      created[0].content.workspaces?.current_workspace_id !== 'benchmark' ||
      !created[0].content.workspaces.list?.some(item => item.id === 'benchmark' && item.cwd === workspace) ||
      task[0].run_id !== child.start.run_id ||
      task[0].content?.request_id !== `d-${session}-${AGENT}-${dispatch[0].seq}-create_subagent` ||
      child.start.content?.trigger?.request_id !== task[0].content?.request_id || dispatch[0].content.child_agent_id !== id ||
      returned.run_id !== parent.start.run_id || returned.content?.kind !== 'subagent_result' ||
      returned.content.origin?.agent_id !== id ||
      returned.content.request_id !== `d-${session}-${id}-${child.end.seq}-return_result` ||
      !JSON.stringify(returned.content.messages ?? []).includes(CHILD_ANSWER) ||
      !(parent.tools[0].seq < dispatch[0].seq && dispatch[0].seq < returned.seq && returned.seq < parent.models.at(-1).seq)) {
    return { error: 'workflow_delivery_chain' };
  }
  const project = { workspace, deviceId };
  // A remote child may learn Device facts on its first Read. Require both
  // committed notices and bind the Mock validation to that exact sequence.
  const coldChild = cluster && children.filter(isEnvironmentNotice).length === 2;
  const coldResume = cluster && main.filter(isEnvironmentNotice).length === 3;
  if (!hasWorkflowEnvironment(main, initial, parent, PARENT, project, false, coldResume) ||
      !hasWorkflowEnvironment(children, task[0], child, CHILD, project, coldChild)) {
    return { error: 'workflow_environment_notice' };
  }
  return {
    ...(coldChild && { coldChild }), ...(coldResume && { coldResume }), run_id: parent.start.run_id, terminal_seq: parent.end.seq,
    child: { agent_id: id, run_id: child.start.run_id, request_id: task[0].content.request_id, terminal_seq: child.end.seq },
    return_seq: returned.seq,
    handoff_fact: {
      delivery: traceKey(session, 'return_result', returned.content.request_id),
      wait: workflowWaitFact(main, parent, returned, session),
    },
  };
}

function workflowWaitFact(rows, parent, returned, session) {
  const waitRows = kind => rows.filter(row => row.kind === kind && row.run_id === parent.start.run_id);
  const starts = waitRows('wait.started');
  const ends = waitRows('wait.ended');
  if (starts.length > 1 || ends.length > 1) return { status: 'duplicate' };
  if (starts.length !== 1 || ends.length !== 1) return { status: 'missing' };
  const [start] = starts;
  const [end] = ends;
  const call = PARENT_CALLS[2];
  const block = start.content?.block_id;
  if (typeof block !== 'string' || !block || start.content?.call_id !== call || start.content?.awaiting !== 'inbox' ||
      end.content?.block_id !== block || end.content?.call_id !== call || end.content?.outcome !== 'resolved' ||
      end.content?.result?.awaiting !== 'inbox' || start.step !== 3 || end.step !== 3 ||
      !Number.isSafeInteger(start.seq) || !Number.isSafeInteger(end.seq) ||
      !(parent.models[2].seq < start.seq && start.seq < end.seq && end.seq < parent.tools[2].seq && end.seq < returned.seq)) {
    return { status: 'invalid_identity' };
  }
  return { status: 'observed', value: { seq: end.seq, block: traceKey(session, AGENT, block) } };
}

const HANDOFF_SEGMENTS = [
  'child_terminal_to_parent_inbox_receipt_ms',
  'parent_inbox_receipt_to_wait_ended_receipt_ms',
  'wait_ended_receipt_to_parent_claim_ms',
  'parent_claim_to_p4_response_head_pending_ms',
];

const missing = { status: 'missing' };
const invalidIdentity = { status: 'invalid_identity' };
const invalidClock = { status: 'invalid_clock' };

function checkedPoint(point, valid) {
  if (point == null || point.status === 'missing') return missing;
  if (point.status === 'duplicate') return { status: 'duplicate' };
  return point.status === 'observed' && valid(point.value) ? point : invalidIdentity;
}

function pointIssue(points) {
  for (const status of ['duplicate', 'invalid_identity', 'invalid_clock', 'missing']) {
    const issue = points.find(point => point.status === status);
    if (issue) return issue;
  }
  return null;
}

function elapsed(first, last) {
  const issue = pointIssue([first, last]);
  if (issue) return issue;
  // An independent transaction can see a COMMIT before the previous task
  // receives its acknowledgment. Keep such observations out of percentiles.
  if (last.value < first.value) return { status: 'receipt_reordered' };
  if (last.value === first.value) return { status: 'same_clock_tick' };
  return { status: 'observed', elapsed_ms: (last.value - first.value) / 1e6 };
}

export function validateWorkflowHandoff(child, identity, bound, end, waits) {
  const facts = identity.handoff_fact;
  const trace = child?.handoff;
  const delivery = checkedPoint(trace?.delivery, key => typeof key === 'string' && key === facts?.delivery);
  const intake = checkedPoint(trace?.intake_seq, seq => Number.isSafeInteger(seq) && seq > 0 && seq === identity.child_result_seq);
  const resultIssue = pointIssue([delivery, intake]);
  const resultComplete = resultIssue === null;
  const validVersion = version => Number.isSafeInteger(version) && version > 0;
  const validPoint = point => point != null && validVersion(point.revision) && Number.isSafeInteger(point.at_ns);
  const time = ns => ({ status: 'observed', value: ns });
  const inbox = checkedPoint(trace?.inbox, validPoint);
  const block = checkedPoint(trace?.wait_block, id => typeof id === 'string' && id === facts?.wait?.value?.block);
  const waitFact = facts?.wait ?? missing;
  const blockIssue = pointIssue([waitFact, block]);
  const waitEnd = checkedPoint(trace?.wait_ended, point => validPoint(point) && point.journal_seq === waitFact.value?.seq);
  const claim = checkedPoint(trace?.parent_claim, point => validPoint(point) &&
    Number.isSafeInteger(point.journal_seq) && point.journal_seq >= waitFact.value?.seq &&
    point.journal_seq < identity.child_result_seq &&
    (waitEnd.status !== 'observed' || point.revision >= waitEnd.value.revision));
  const waitOrderIssued = waitEnd.status === 'observed' && inbox.status === 'observed' &&
    waitEnd.value.revision <= inbox.value.revision;
  function receiptTime(point, beforeTerminal = false) {
    if (point.status !== 'observed') return point;
    const ns = point.value.at_ns;
    return ns < bound || (beforeTerminal && ns >= end) ? invalidClock : time(ns);
  }
  const childTerminal = resultIssue ?? (child ? time(child.terminal_ns) : missing);
  const inboxAt = resultIssue ?? receiptTime(inbox);
  const waitEndedAt = resultIssue ?? blockIssue ?? (waitOrderIssued ? invalidIdentity : receiptTime(waitEnd));
  const claimAt = resultIssue ?? blockIssue ?? (waitOrderIssued ? invalidIdentity : receiptTime(claim, true));
  const p4 = trace?.p4_response_head_pending_ns;
  const p4At = p4 == null ? missing : Number.isSafeInteger(p4) && p4 >= bound && p4 < end &&
    waits.some(span => span.kind === 'model' && span.start_ns === p4) ? time(p4) : invalidClock;
  const endpoints = [childTerminal, inboxAt, waitEndedAt, claimAt, p4At];
  return { resultComplete, segments: Object.fromEntries(HANDOFF_SEGMENTS.map((segment, index) =>
    [segment, elapsed(endpoints[index], endpoints[index + 1])])) };
}

export function summarizeWorkflowHandoff(waves, percentiles) {
  return Object.fromEntries(HANDOFF_SEGMENTS.map(segment => {
    const durations = [];
    const peaks = [];
    const coverage = { missing: 0, duplicate: 0, invalid_identity: 0, invalid_clock: 0, receipt_reordered: 0, same_clock_tick: 0 };
    for (const wave of waves) {
      let peak = null;
      for (const [index, row] of wave.runs.entries()) {
        if (row.errors.length) continue;
        const sample = row.timing?.handoff_segments_ms?.[segment];
        if (sample?.status === 'observed' && Number.isFinite(sample.elapsed_ms) && sample.elapsed_ms > 0) {
          durations.push(sample.elapsed_ms);
          if (!peak || sample.elapsed_ms > peak.elapsed_ms) {
            peak = { wave: wave.number, run_ordinal: index + 1, elapsed_ms: sample.elapsed_ms };
          }
        } else {
          const fallback = row.timing_missing === 'duplicate_trace' ? 'duplicate' : 'missing';
          coverage[Object.hasOwn(coverage, sample?.status) ? sample.status : fallback] += 1;
        }
      }
      if (peak) peaks.push(peak);
    }
    peaks.sort((a, b) => b.elapsed_ms - a.elapsed_ms || a.wave - b.wave);
    return [segment, { ...percentiles(durations), ...coverage, slow_waves: peaks.slice(0, 3) }];
  }));
}

const failureKinds = new Set(['retryable', 'fatal', 'context_overflow']);
const failureReasons = new Set([
  'secret_unavailable', 'secret_open_failed', 'tool_preparation_failed', 'forwarding_needs_sealing',
  'forwarding_open_failed', 'forwarding_seal_failed', 'invalid_forwarding_scope',
  'mock_forwarding_requires_loopback', 'review_stopped', 'invalid_config', 'client_setup', 'network',
  'network_timeout', 'output_idle_timeout', 'redirect', 'http_status', 'invalid_stream',
  'missing_terminal', 'provider_error',
]);

function closedFailureKind(value) {
  return failureKinds.has(value) ? value : null;
}

function closedFailureReason(value) {
  if (typeof value !== 'string' || value.length > 160) return null;
  if (value === 'Agent role was not bound from the Run snapshot') return value;
  if (/^invalid model (?:HTTP )?configuration at [a-z0-9_.]+$/.test(value)) return value;
  const match = /^([a-z_]+)(?: at ([a-z0-9_.]+))?(?: \(HTTP ([1-5][0-9]{2})\))?$/.exec(value);
  if (!match || !failureReasons.has(match[1])) return null;
  const field = match[2] ? ` at ${match[2]}` : '';
  const status = match[3] ? ` (HTTP ${match[3]})` : '';
  return `${match[1]}${field}${status}`;
}

export function summarizeWorkflowModelCalls(facts) {
  const calls = (facts ?? []).filter(row => row.kind === 'model.call');
  return {
    observed: calls.length,
    failed: calls.filter(row => row.content?.outcome === 'failed').map(row => ({
      failure_kind: closedFailureKind(row.content?.failure_kind),
      reason: closedFailureReason(row.content?.reason),
    })),
  };
}

function factOutcomes(rows, calls) {
  const status = value => ['completed', 'failed', 'denied', 'invalid_params', 'interrupted', 'suspended'].includes(value)
    ? value : null;
  const stopReasons = ['model_completed', 'compaction_done', 'max_steps_reached', 'max_wall_s_reached',
    'failed', 'user_stopped', 'parent_stopped'];
  return {
    terminal: rows.filter(row => row.kind === 'run.ended').map(row => status(row.content?.outcome)),
    stop_reasons: rows.filter(row => row.kind === 'run.ended').map(row => {
      const reason = row.content?.stop_reason?.kind;
      return stopReasons.includes(reason) ? reason : null;
    }),
    steps_started: rows.filter(row => row.kind === 'step.started').length,
    steps: rows.filter(row => row.kind === 'step.ended').map(row => status(row.content?.outcome)),
    model: rows.filter(row => row.kind === 'model.call').map(row => {
      const outcome = status(row.content?.outcome);
      if (outcome !== 'failed') return { outcome };
      return { outcome, failure_kind: closedFailureKind(row.content?.failure_kind),
        reason: closedFailureReason(row.content?.reason) };
    }),
    tools: rows.filter(row => row.kind === 'tool.ended' && calls.includes(row.content?.call_id)).map(row => ({
      call: row.content.call_id, outcome: status(row.content.outcome),
      ...(row.content.deny_basis?.source === 'authorization' && { denied_at: 'authorization' }),
    })),
  };
}

export async function validateWorkflowFile(workspace) {
  try {
    const files = await readdir(workspace, { withFileTypes: true });
    if (files.length !== 1 || !files[0].isFile() || files[0].name !== DRAFT) return false;
    return (await readFile(join(workspace, DRAFT))).equals(Buffer.from(DRAFT_BYTES));
  } catch {
    return false;
  }
}

// A full coordination workflow without a configured Device. Both directory
// reads are real Store operations. The second must resolve the returned child.
export const COORDINATION_PROMPT = 'List existing reviewers, delegate one review, await the result and verify the reviewer.';
export const COORDINATION_TOOLS = ['ListSubagents', 'DispatchSubagent', 'WaitMailbox'];
const coordinator = 'benchmark-coordination-parent';
const reviewer = 'benchmark-coordination-child';
const coordinationCalls = ['bench-before', 'bench-dispatch', 'bench-wait', 'bench-after'];

export function coordinationConfig(url, request) {
  const config = workflowConfig(url, request, { permission: { preset: 'workspace_default' } });
  config.agent.tools = COORDINATION_TOOLS;
  config.subagents[0].tools = ['WaitMailbox'];
  config.subagents[0].description = 'Review the supplied text and return your result.';
  config.models[0].extra_headers['x-mock-scenario'] = coordinator;
  config.models[1].extra_headers['x-mock-scenario'] = reviewer;
  return config;
}

function coordinationEnvironment(main) {
  const id = main ? PARENT : CHILD;
  return expectedEnvironment(`${id}-v1`, 'execute freely inside all configured workspace roots on the target device; writes outside them need confirmation',
    undefined, main ? WORKFLOW_SUBAGENT_MODELS : [], '', main, id);
}

export function validateCoordinationMock(calls, request, childId) {
  if (calls.length !== 6) return 'coordination_call_count';
  for (const main of [true, false]) {
    const name = main ? coordinator : reviewer;
    const turns = calls.filter(c => c.scenario === name);
    const tools = main ? COORDINATION_TOOLS : ['WaitMailbox'];
    if (turns.length !== (main ? 5 : 1)) return 'coordination_role_count';
    for (const [i, call] of turns.entries()) {
      if (call.request_id !== request || call.method !== 'POST' || call.path !== '/v1/responses' ||
          call.turn !== (i ? `${name}.${i + 1}` : null) || call.authorization_present ||
          call.model !== `${main ? PARENT : CHILD}-v1` || call.stream !== true ||
          !call.finished || call.status !== 200 || !matchesFunctionTools(call.tool_names, tools) ||
          !Number.isFinite(call.body_end_ms) || !(call.body_end_ms <= call.response_write_ms &&
            call.response_write_ms <= call.response_end_ms)) return 'coordination_http';
      if (!environmentInput(call.input, coordinationEnvironment(main), i === 0)) return 'coordination_environment';
      const outputs = call.input.filter(item => item.type === 'function_call_output');
      if (outputs.length !== i || outputs.some((item, j) => item.call_id !== coordinationCalls[j] ||
          typeof item.output !== 'string')) return 'coordination_outputs';
      if (main && (!hasInput(call.input, COORDINATION_PROMPT) ||
          (i >= 2 && !outputs[1].output.includes(childId)) ||
          (i >= 3 && !hasInput(call.input, CHILD_ANSWER)) ||
          (i === 4 && !outputs[3].output.includes(childId)))) return 'coordination_result';
    }
  }
  return null;
}

export function validateCoordinationJournal(facts, row) {
  const main = facts.filter(f => f.agent_id === AGENT);
  const children = facts.filter(f => f.agent_id !== AGENT);
  const id = children[0]?.agent_id;
  const parent = terminal(main, coordinationCalls, PARENT_ANSWER);
  const child = terminal(children, [], CHILD_ANSWER);
  if (!parent || !child || !id || children.some(f => f.agent_id !== id)) return { error: 'coordination_steps' };
  const inputs = rows => rows.filter(f => f.kind === 'input.received' && !isEnvironmentNotice(f));
  const [initial, returned] = inputs(main);
  const [task] = inputs(children);
  const dispatches = main.filter(f => f.kind === 'tool.dispatched');
  const created = children.filter(f => f.kind === 'session.created');
  const childRequest = `d-${row.session_id}-m-${dispatches[1]?.seq}-create_subagent`;
  const delivery = `d-${row.session_id}-${id}-${child.end.seq}-return_result`;
  if (inputs(main).length !== 2 || inputs(children).length !== 1 || created.length !== 1 ||
      initial.content.request_id !== row.request_id || initial.content.messages?.[0]?.content !== COORDINATION_PROMPT ||
      parent.start.content.trigger?.request_id !== row.request_id || initial.run_id !== parent.start.run_id ||
      child.start.content.trigger?.request_id !== childRequest || task.content.request_id !== childRequest ||
      task.content.origin?.agent_id !== AGENT || task.run_id !== child.start.run_id ||
      created[0].content.parent_agent_id !== AGENT || created[0].content.parent_call_id !== coordinationCalls[1] ||
      dispatches.length !== 4 || dispatches.some((f, i) => f.content.call_id !== coordinationCalls[i] ||
        f.step !== i + 1 || f.seq >= parent.tools[i].seq) || dispatches[1].content.child_agent_id !== id ||
      children.some(f => f.kind === 'tool.dispatched') || returned.content.kind !== 'subagent_result' ||
      returned.content.origin?.agent_id !== id || returned.content.request_id !== delivery ||
      returned.run_id !== parent.start.run_id || !JSON.stringify(returned.content.messages).includes(CHILD_ANSWER) ||
      !(dispatches[1].seq < child.start.seq && child.end.seq < returned.seq && returned.seq < parent.models[3].seq))
    return { error: 'coordination_delivery' };
  for (const [rows, run, mainAgent] of [[main, parent, true], [children, child, false]]) {
    const notices = rows.filter(isEnvironmentNotice);
    if (notices.length !== 1 || !matchesEnvironmentNotice(notices[0], run.start.run_id, coordinationEnvironment(mainAgent)))
      return { error: 'coordination_environment_notice' };
  }
  try {
    const before = JSON.parse(parent.tools[0].content.message.content);
    const after = JSON.parse(parent.tools[3].content.message.content);
    if (before.total !== 0 || before.agents.length || after.total !== 1 || after.agents.length !== 1 ||
        after.agents[0].agent_id !== id) return { error: 'coordination_directory' };
  } catch { return { error: 'coordination_directory' }; }
  const wait = workflowWaitFact(main, parent, returned, row.session_id);
  if (wait.status !== 'observed' && !(wait.status === 'missing' && !main.some(f => f.kind.startsWith('wait.')) &&
      child.end.seq < parent.tools[2].seq)) return { error: 'coordination_wait' };
  return { run_id: parent.start.run_id, terminal_seq: parent.end.seq,
    child: { agent_id: id, run_id: child.start.run_id, request_id: childRequest, terminal_seq: child.end.seq },
    return_seq: returned.seq, handoff_fact: { wait, delivery: traceKey(row.session_id, 'return_result', delivery) } };
}
