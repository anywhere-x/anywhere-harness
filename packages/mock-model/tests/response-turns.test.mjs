import assert from 'node:assert/strict';
import { once } from 'node:events';
import { Agent, request as httpRequest } from 'node:http';
import { test } from 'node:test';
import { startMockModel } from '../src/server.mjs';

const model = {
  name: 'same-mock-model',
  extra_headers: { 'x-mock-scenario': 'tool-loop' },
  response_header_forwarding: { 'x-mock-next-turn': 'x-mock-turn' },
};

async function request(mock, sessionId, headers = {}, input = [], modelName = model.name) {
  const response = await fetch(`${mock.baseUrl}/responses`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-session-id': sessionId,
      ...model.extra_headers,
      ...headers,
    },
    body: JSON.stringify({ model: modelName, stream: true, input }),
    signal: AbortSignal.timeout(10_000),
  });
  const text = await response.text();
  if (!response.ok) return { status: response.status, error: JSON.parse(text).error };

  assert.match(response.headers.get('content-type'), /^text\/event-stream\b/);
  const forwarded = {};
  for (const [source, target] of Object.entries(model.response_header_forwarding)) {
    const value = response.headers.get(source);
    if (value !== null) forwarded[target] = value;
  }
  const events = text.trim().split('\n\n').map(parseFrame);
  assert.equal(events[0].type, 'response.created');
  assert.equal(events.at(-1).type, 'response.completed');
  return { status: response.status, events, forwarded };
}

function parseFrame(frame) {
  const [eventLine, dataLine, ...rest] = frame.split('\n');
  assert.deepEqual(rest, []);
  assert.match(dataLine, /^data: /);
  const data = JSON.parse(dataLine.slice('data: '.length));
  assert.equal(eventLine, `event: ${data.type}`);
  return data;
}

function toolResult(callId) {
  return { type: 'function_call_output', call_id: callId, output: 'fixture result' };
}

function calledTools(reply) {
  return reply.events
    .filter(({ type, item }) => type === 'response.output_item.done' && item.type === 'function_call')
    .map(({ item }) => [item.call_id, item.name, JSON.parse(item.arguments)]);
}

function answer(reply) {
  return reply.events
    .filter(({ type }) => type === 'response.output_text.delta')
    .map(({ delta }) => delta).join('');
}

test('the model request header selects the script for the same model name', async (t) => {
  const mock = await startMockModel();
  t.after(mock.close);

  const tools = await request(mock, 'tools');
  assert.deepEqual(calledTools(tools), [['c1', 'Bash', { command: 'ls' }]]);
  const plain = await request(mock, 'plain', { 'x-mock-scenario': 'one-run-basic' });
  assert.equal(answer(plain), 'Hello, how can I help you?');
  assert.deepEqual(calledTools(plain), []);
  assert.deepEqual(plain.forwarded, {});
  assert.equal((await request(mock, 'unknown', { 'x-mock-scenario': 'missing' })).status, 400);
});

test('120 sessions follow their response headers independently through three HTTP turns', async (t) => {
  const mock = await startMockModel();
  t.after(mock.close);

  await Promise.all(Array.from({ length: 120 }, async (_, index) => {
    const session = `bench-${index}`;
    const first = await request(mock, session);
    assert.deepEqual(calledTools(first), [['c1', 'Bash', { command: 'ls' }]]);
    assert.deepEqual(first.forwarded, { 'x-mock-turn': 'tool-loop.2' });

    const second = await request(mock, session, first.forwarded, [toolResult('c1')]);
    assert.deepEqual(calledTools(second), [['c2', 'Read', { path: 'a.py' }]]);
    assert.deepEqual(second.forwarded, { 'x-mock-turn': 'tool-loop.3' });

    const last = await request(mock, session, second.forwarded, [toolResult('c1'), toolResult('c2')]);
    assert.equal(answer(last), 'both tools finished');
    assert.deepEqual(last.forwarded, {});
  }));
});

test('the benchmark parent waits for the returned child result across four plus two HTTP turns', async (t) => {
  const mock = await startMockModel();
  t.after(mock.close);
  const send = (scenario) => (headers, input) => request(mock, 'workflow', {
    'x-mock-scenario': scenario,
    ...headers,
  }, input, `${scenario}-v1`);
  const parent = send('benchmark-workflow-parent');
  const child = send('benchmark-workflow-child');
  function checkError(reply, code) {
    assert.equal(reply.status, 400);
    assert.equal(reply.error.code, code);
  }

  const first = await parent();
  assert.equal(first.status, 200, JSON.stringify(first.error));
  assert.deepEqual(calledTools(first), [['bench-write', 'Write', {
    path: 'draft.txt', content: 'benchmark workflow draft\n',
  }]]);
  assert.deepEqual(first.forwarded, { 'x-mock-turn': 'benchmark-workflow-parent.2' });
  checkError(await parent(first.forwarded), 'MOCK_TOOL_RESULT_MISSING');

  const written = { ...toolResult('bench-write'), output: '<tool-result>written</tool-result>' };
  const second = await parent(first.forwarded, [written]);
  assert.deepEqual(calledTools(second), [['bench-dispatch', 'DispatchSubagent', {
    template: 'bench-review',
    task_title: 'Review benchmark draft',
    task: 'Read draft.txt and report the synthetic review result.',
  }]]);
  assert.deepEqual(second.forwarded, { 'x-mock-turn': 'benchmark-workflow-parent.3' });
  checkError(await child(second.forwarded), 'MOCK_TURN_INVALID');

  const read = await child();
  assert.deepEqual(calledTools(read), [['bench-read', 'Read', { path: 'draft.txt' }]]);
  assert.deepEqual(read.forwarded, { 'x-mock-turn': 'benchmark-workflow-child.2' });
  checkError(await child(read.forwarded), 'MOCK_TOOL_RESULT_MISSING');
  checkError(await child(read.forwarded, [{ ...toolResult('bench-read'), output: null }]), 'MOCK_TOOL_RESULT_INVALID');

  const dispatched = { ...toolResult('bench-dispatch'), output: '<tool-result>{"agent_id":"c-001122334455","status":"dispatched"}</tool-result>' };
  const third = await parent(second.forwarded, [written, dispatched]);
  assert.deepEqual(calledTools(third), [['bench-wait', 'WaitMailbox', {
    wait_for: 'Await file review', timeout_ms: 15000,
  }]]);
  assert.equal(answer(third), '');
  assert.deepEqual(third.forwarded, { 'x-mock-turn': 'benchmark-workflow-parent.4' });

  const readResult = { ...toolResult('bench-read'), output: '<tool-result>benchmark workflow draft\n</tool-result>' };
  const review = await child(read.forwarded, [readResult]);
  assert.equal(answer(review), 'benchmark review complete');
  assert.deepEqual(calledTools(review), []);
  assert.deepEqual(review.forwarded, {});

  const childReturn = {
    role: 'user',
    content: '<system-reminder kind="subagent_result" title="Review benchmark draft" occurred_at="2026-01-01 00:00:00">benchmark review complete</system-reminder>',
  };
  checkError(await parent(third.forwarded, [written, dispatched, childReturn]), 'MOCK_TOOL_RESULT_MISSING');
  const waited = { ...toolResult('bench-wait'), output: '<tool-result>{"status":"resolved"}</tool-result>' };
  const receipts = [written, dispatched, waited];
  for (const noReturn of [
    [],
    [{ role: 'user', content: '<user>benchmark review complete</user>' }],
    [{ ...waited, output: childReturn.content }],
    [{ ...childReturn, content: childReturn.content.replace('subagent_result', 'subagent_message') }],
    [{ ...childReturn, content: childReturn.content.replace('benchmark review complete', 'review failed') }],
  ]) {
    checkError(await parent(third.forwarded, [...receipts, ...noReturn]), 'MOCK_SUBAGENT_RESULT_MISSING');
  }
  const completed = await parent(third.forwarded, [...receipts, childReturn]);
  assert.equal(answer(completed), 'benchmark workflow complete');
  assert.deepEqual(calledTools(completed), []);
  assert.deepEqual(completed.forwarded, {});
});

test('a replay keeps its turn and a marker cannot skip a tool result or change scripts', async (t) => {
  const mock = await startMockModel();
  t.after(mock.close);

  const first = await request(mock, 'replay');
  const second = await request(mock, 'replay', first.forwarded, [toolResult('c1')]);
  const last = await request(mock, 'replay', second.forwarded, [toolResult('c1'), toolResult('c2')]);
  assert.equal(answer(last), 'both tools finished');
  assert.deepEqual(await request(mock, 'replay', first.forwarded, [toolResult('c1')]), second);

  const missingResult = await request(mock, 'replay', first.forwarded, [toolResult('other')]);
  assert.equal(missingResult.status, 400);
  assert.equal(missingResult.error.code, 'MOCK_TOOL_RESULT_MISSING');

  const missingMarker = await request(mock, 'replay', {}, [toolResult('c1')]);
  assert.equal(missingMarker.status, 400);
  assert.equal(missingMarker.error.code, 'MOCK_TURN_INVALID');

  const mismatched = await request(mock, 'replay', { ...first.forwarded, 'x-mock-scenario': 'one-run-basic' });
  assert.equal(mismatched.status, 400);
  assert.equal(mismatched.error.code, 'MOCK_TURN_INVALID');
});

test('the last turn requires tool results from both earlier turns', async (t) => {
  const mock = await startMockModel();
  t.after(mock.close);

  const first = await request(mock, 'history');
  const second = await request(mock, 'history', first.forwarded, [toolResult('c1')]);
  const lostHistory = await request(mock, 'history', second.forwarded, [toolResult('c2')]);
  assert.equal(lostHistory.status, 400);
  assert.equal(lostHistory.error.code, 'MOCK_TOOL_RESULT_MISSING');
});

test('a tool result must carry a string output', async (t) => {
  const mock = await startMockModel();
  t.after(mock.close);

  const first = await request(mock, 'invalid-output');
  const reply = await request(mock, 'invalid-output', first.forwarded, [{ ...toolResult('c1'), output: null }]);
  assert.equal(reply.status, 400);
  assert.equal(reply.error.code, 'MOCK_TOOL_RESULT_INVALID');
});

test('an oversized chunked request receives 413 and closes before the upload ends', async (t) => {
  const mock = await startMockModel();
  t.after(mock.close);
  const agent = new Agent({ keepAlive: true });
  t.after(() => agent.destroy());
  const signal = AbortSignal.timeout(10_000);
  const upload = httpRequest(`${mock.baseUrl}/responses`, {
    method: 'POST',
    headers: { 'transfer-encoding': 'chunked' },
    agent,
    signal,
  });
  const received = once(upload, 'response', { signal });
  upload.write(Buffer.alloc(2 * 1024 * 1024 + 1));
  // Leave the chunked request open until the server settles the response.
  const [response] = await received;
  assert.equal(response.statusCode, 413);
  assert.equal(response.headers.connection, 'close');
  const settled = Promise.all([
    once(response, 'end', { signal }),
    once(response.socket, 'close', { signal }),
  ]);
  response.resume();
  await settled;
});

test('the Mock distributes real Responses deltas within a one-second HTTP response', async (t) => {
  const name = 'paced-deltas';
  const args = { path: '草稿.txt', content: '你好 😀 ^ marker and "quotes"\n' };
  const mock = await startMockModel({ delayMs: 1000, extraScenario: { name, turns: [{
    response: {
      text: '甲😀^乙',
      reasoning: '推理😀',
      tool_calls: [{ id: 'write-1', name: 'Write', arguments: args }],
    },
  }] } });
  t.after(mock.close);

  const started = performance.now();
  const response = await fetch(`${mock.baseUrl}/responses`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'x-mock-scenario': name },
    body: JSON.stringify({ model: model.name, stream: true, input: [] }),
    signal: AbortSignal.timeout(10_000),
  });
  assert.equal(response.status, 200);
  assert.match(response.headers.get('content-type'), /^text\/event-stream\b/);

  const decoder = new TextDecoder('utf-8', { fatal: true });
  const frames = [];
  let pending = '';
  for await (const chunk of response.body) {
    pending += decoder.decode(chunk, { stream: true });
    let end;
    while ((end = pending.indexOf('\n\n')) !== -1) {
      frames.push({ ...parseFrame(pending.slice(0, end)), arrived: performance.now() - started });
      pending = pending.slice(end + 2);
    }
  }
  const elapsed = performance.now() - started;
  assert.equal(pending + decoder.decode(), '');
  assert.ok(elapsed >= 875 && elapsed < 1000, `HTTP response took ${elapsed.toFixed(1)} ms`);
  assert.deepEqual(frames.map(frame => frame.sequence_number), frames.map((_, index) => index));
  assert.equal(frames[0].type, 'response.created');
  const terminal = frames.at(-1);
  assert.equal(terminal.type, 'response.completed');
  assert.equal(terminal.response.status, 'completed');

  for (const [index, type, value] of [
    [0, 'response.reasoning_summary_text.delta', '推理😀'],
    [1, 'response.output_text.delta', '甲😀乙'],
    [2, 'response.function_call_arguments.delta', JSON.stringify(args)],
  ]) {
    const item = terminal.response.output[index];
    const deltas = frames.filter(frame => frame.type === type);
    assert.ok(deltas.length >= 2);
    assert.ok(deltas.every(frame => frame.item_id === item.id && frame.output_index === index && frame.delta));
    assert.equal(deltas.map(frame => frame.delta).join(''), value);
    assert.ok(deltas.at(-1).arrived - deltas[0].arrived > 10, `${type} must arrive incrementally`);
    const added = frames.find(frame => frame.type === 'response.output_item.added' && frame.output_index === index);
    const done = frames.find(frame => frame.type === 'response.output_item.done' && frame.output_index === index);
    assert.ok(added.sequence_number < deltas[0].sequence_number);
    assert.ok(deltas.at(-1).sequence_number < done.sequence_number);
    assert.deepEqual(done.item, item);
  }
  assert.deepEqual(frames.filter(frame => frame.type === 'response.output_text.delta').map(frame => frame.delta), ['甲😀', '乙']);
  assert.deepEqual(JSON.parse(terminal.response.output[2].arguments), args);
});

test('a client can cancel after the first Responses frame and still reach the Mock', async (t) => {
  const mock = await startMockModel({ delayMs: 1000 });
  t.after(mock.close);
  const signal = AbortSignal.timeout(10_000);
  const upload = httpRequest(`${mock.baseUrl}/responses`, {
    method: 'POST',
    agent: false,
    signal,
    headers: { 'content-type': 'application/json', 'x-mock-scenario': 'tool-loop' },
  });
  const received = once(upload, 'response', { signal });
  upload.end(JSON.stringify({ model: model.name, stream: true, input: [] }));
  const [response] = await received;
  assert.equal(response.statusCode, 200);
  const closed = new Promise(resolve => response.once('close', resolve));
  const [chunk] = await once(response, 'data', { signal });
  response.destroy();
  await closed;
  assert.match(chunk.toString('utf8'), /^event: response\.created\n/);
  assert.equal(response.complete, false);

  const subsequent = await request(mock, 'after-cancel', { 'x-mock-scenario': 'missing' });
  assert.equal(subsequent.error.code, 'MOCK_SCENARIO_UNKNOWN');
});
