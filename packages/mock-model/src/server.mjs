import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { parseArgs } from 'node:util';

const HOST = '127.0.0.1';
const SCENARIO_NAMES = ['one-run-basic', 'tool-loop', 'benchmark-workflow-parent', 'benchmark-workflow-child',
  'benchmark-coordination-parent', 'benchmark-coordination-child'];
const MAX_REQUEST_BYTES = 2 * 1024 * 1024;
const SUBAGENT_RESULT_ENVELOPE = /^<system-reminder kind="subagent_result"(?: [a-z_]+="[^"<>]*")*>([^<]*)<\/system-reminder>$/;

class MockRequestError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

async function readInput(request) {
  const chunks = [];
  let bytes = 0;
  for await (const chunk of request.iterator({ destroyOnReturn: false })) {
    bytes += chunk.length;
    if (bytes > MAX_REQUEST_BYTES) {
      throw new MockRequestError(413, 'MOCK_REQUEST_TOO_LARGE', 'Request body exceeds 2 MiB');
    }
    chunks.push(chunk);
  }

  const receivedAt = performance.now();
  let body;
  try {
    body = JSON.parse(Buffer.concat(chunks, bytes).toString('utf8'));
  } catch {
    throw new MockRequestError(400, 'MOCK_REQUEST_INVALID', 'Expected a JSON request body');
  }
  if (typeof body?.model !== 'string' || !body.model || body.stream !== true || !Array.isArray(body.input)) {
    throw new MockRequestError(400, 'MOCK_REQUEST_INVALID', 'Expected model, stream=true and an input array');
  }
  return { input: body.input, receivedAt };
}

function splitDelta(value) {
  let midpoint = Math.floor(value.length / 2);
  const code = value.charCodeAt(midpoint);
  // Keep a surrogate pair together so each delta carries valid Unicode text.
  if (code >= 0xdc00 && code <= 0xdfff) midpoint++;
  return midpoint > 0 && midpoint < value.length
    ? [value.slice(0, midpoint), value.slice(midpoint)]
    : [value];
}

function markedDeltas(value, marker) {
  const parts = value.split(marker).filter(Boolean);
  return parts.length === 1 ? splitDelta(parts[0]) : parts;
}

function renderStream(id, reply, marker) {
  const frames = [];
  const output = [];
  const emit = (type, fields) => {
    const data = { type, sequence_number: frames.length, ...fields };
    frames.push(`event: ${type}\ndata: ${JSON.stringify(data)}\n\n`);
  };
  const identity = { id, object: 'response' };
  emit('response.created', { response: { ...identity, status: 'in_progress', output: [] } });

  function emitItem(draft, item, deltas) {
    const output_index = output.length;
    emit('response.output_item.added', { output_index, item: draft });
    for (const [type, fields] of deltas) {
      emit(type, { item_id: item.id, output_index, ...fields });
    }
    emit('response.output_item.done', { output_index, item });
    output.push(item);
  }

  if (reply.reasoning) {
    const parts = markedDeltas(reply.reasoning, marker);
    const draft = { id: `${id}-reasoning`, type: 'reasoning', summary: [] };
    const item = { ...draft, summary: [{ type: 'summary_text', text: parts.join('') }] };
    const deltas = parts.map((delta) => ['response.reasoning_summary_text.delta', { summary_index: 0, delta }]);
    emitItem(draft, item, deltas);
  }
  if (reply.text) {
    const parts = markedDeltas(reply.text, marker);
    const draft = { id: `${id}-message`, type: 'message', role: 'assistant', status: 'in_progress', content: [] };
    const content = [{ type: 'output_text', text: parts.join(''), annotations: [] }];
    const deltas = parts.map((delta) => ['response.output_text.delta', { content_index: 0, delta }]);
    emitItem(draft, { ...draft, status: 'completed', content }, deltas);
  }
  for (const call of reply.tool_calls ?? []) {
    const draft = {
      id: `${id}-tool-${output.length}`,
      type: 'function_call',
      call_id: call.id,
      name: call.name,
      status: 'in_progress',
      arguments: '',
    };
    const args = JSON.stringify(call.arguments);
    const deltas = splitDelta(args).map((delta) => ['response.function_call_arguments.delta', { delta }]);
    emitItem(draft, { ...draft, status: 'completed', arguments: args }, deltas);
  }

  const usage = reply.usage ?? {};
  emit('response.completed', {
    response: {
      ...identity,
      status: 'completed',
      output,
      usage: {
        input_tokens: usage.prompt_tokens ?? 0,
        output_tokens: usage.completion_tokens ?? 0,
        total_tokens: usage.total_tokens ?? 0,
      },
    },
  });
  return frames;
}

async function loadScenario(name) {
  const scenarioUrl = new URL(`../scenarios/${name}.json`, import.meta.url);
  const { turns, delta_marker = '^' } = JSON.parse(await readFile(scenarioUrl, 'utf8'));
  return compileScenario(name, turns, delta_marker);
}

function compileScenario(name, turns, delta_marker) {
  const callIds = turns.map(({ response }) => (response.tool_calls ?? []).map(({ id }) => id));
  const steps = turns.map(({ response, required_subagent_result }, index) => ({
    frames: renderStream(`mock-${name}-${index + 1}`, response, delta_marker),
    next: index + 1 < turns.length ? `${name}.${index + 2}` : null,
    requiredCalls: callIds.slice(0, index).flat(),
    pendingCalls: callIds.slice(index).flat(),
    requiredSubagentResult: required_subagent_result,
  }));
  const followups = new Map(steps.slice(1).map((step, index) => [`${name}.${index + 2}`, step]));
  return [name, { first: steps[0], followups }];
}

function selectStep(scenarios, headers, input) {
  const scenario = scenarios.get(headers['x-mock-scenario']);
  if (!scenario) {
    throw new MockRequestError(400, 'MOCK_SCENARIO_UNKNOWN', 'Select a supported x-mock-scenario');
  }
  const marker = headers['x-mock-turn'];
  const step = marker === undefined ? scenario.first : scenario.followups.get(marker);
  if (!step) {
    throw new MockRequestError(400, 'MOCK_TURN_INVALID', 'x-mock-turn does not match this scenario');
  }

  const results = new Set();
  for (const item of input) {
    if (item?.type !== 'function_call_output') continue;
    if (typeof item.call_id !== 'string' || !item.call_id || typeof item.output !== 'string') {
      throw new MockRequestError(400, 'MOCK_TOOL_RESULT_INVALID', 'Expected a call ID and a string tool output');
    }
    results.add(item.call_id);
  }
  if (step.pendingCalls.some((id) => results.has(id))) {
    throw new MockRequestError(400, 'MOCK_TURN_INVALID', 'x-mock-turn does not match the tool results');
  }
  if (step.requiredCalls.some((id) => !results.has(id))) {
    throw new MockRequestError(400, 'MOCK_TOOL_RESULT_MISSING', 'Expected all tool results from earlier turns');
  }
  if (step.requiredSubagentResult !== undefined && !input.some((item) =>
    item?.role === 'user' && item.type === undefined && typeof item.content === 'string' &&
    SUBAGENT_RESULT_ENVELOPE.exec(item.content)?.[1] === step.requiredSubagentResult
  )) {
    throw new MockRequestError(400, 'MOCK_SUBAGENT_RESULT_MISSING', 'Expected the scripted subagent result in the input');
  }
  return step;
}

async function respond(request, response, scenarios, delayMs) {
  try {
    if (request.method !== 'POST' || request.url !== '/v1/responses') {
      throw new MockRequestError(404, 'MOCK_ROUTE_UNKNOWN', 'Use POST /v1/responses');
    }
    const { input, receivedAt } = await readInput(request);
    const step = selectStep(scenarios, request.headers, input);
    if (response.destroyed) return;
    if (step.next) response.setHeader('x-mock-next-turn', step.next);
    response.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8' });
    if (delayMs === 0) {
      response.end(step.frames.join(''));
      return;
    }

    // Use absolute send times so a late timer doesn't shift subsequent frames.
    // Leave 5% of the budget for the event loop and socket writes.
    const interval = delayMs * 0.95 / step.frames.length;
    const abort = new AbortController();
    const onClose = () => abort.abort();
    response.once('close', onClose);
    try {
      for (const [index, frame] of step.frames.entries()) {
        const remaining = receivedAt + (index + 1) * interval - performance.now();
        if (remaining > 0) await delay(Math.ceil(remaining), undefined, { ref: false, signal: abort.signal });
        if (response.destroyed) return;
        if (index === step.frames.length - 1) {
          response.end(frame);
        } else if (!response.write(frame)) {
          await once(response, 'drain', { signal: abort.signal });
        }
      }
    } finally {
      response.off('close', onClose);
    }
  } catch (error) {
    if (response.destroyed) return;
    if (!(error instanceof MockRequestError)) {
      response.destroy(error);
      return;
    }
    if (!request.readableEnded) response.setHeader('connection', 'close');
    response.writeHead(error.status, { 'content-type': 'application/json' });
    response.end(JSON.stringify({ error: { type: 'invalid_request_error', code: error.code, message: error.message } }));
  }
}

export async function startMockModel({ delayMs = 0, extraScenario } = {}) {
  if (!Number.isSafeInteger(delayMs) || delayMs < 0 || delayMs > 10_000) {
    throw new RangeError('delayMs must be an integer between 0 and 10000');
  }
  const scenarios = new Map(await Promise.all(SCENARIO_NAMES.map(loadScenario)));
  if (extraScenario) {
    const [name, scenario] = compileScenario(extraScenario.name, extraScenario.turns, '^');
    if (scenarios.has(name)) throw new Error('duplicate Mock scenario');
    scenarios.set(name, scenario);
  }
  const server = createServer({ requestTimeout: 15_000 }, (request, response) => {
    void respond(request, response, scenarios, delayMs);
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, HOST, () => {
      server.off('error', reject);
      resolve();
    });
  });
  return {
    baseUrl: `http://${HOST}:${server.address().port}/v1`,
    close: () => new Promise((resolve, reject) => {
      server.close((error) => error ? reject(error) : resolve());
      server.closeAllConnections();
    }),
  };
}

if (import.meta.main) {
  const { values } = parseArgs({ options: { 'delay-ms': { type: 'string', default: '0' } } });
  const mock = await startMockModel({ delayMs: Number(values['delay-ms']) });
  process.stdout.write(`${mock.baseUrl}\n`);
}
