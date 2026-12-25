// @scenario conversation-data-read@fd1282b34b4fcef4
import assert from 'node:assert/strict';
import test from 'node:test';
import { applyObservationFrame, emptyObservation, observationTimeline } from '@anywhere-x/engine-sdk/browser';
import { projectConversation, inboxNodeKey, sessionTimelineEntries } from '@anywhere-x/conversation-data';
import { projectSessionLive, startSessionObservation } from '@anywhere-x/conversation-data/observation';

test('a committed input takes over only its arrival, not a reused request id', () => {
  const inbox = [1, 2].map(arrival => ({ arrival, requestId: 'same', kind: 'user_message', content: String(arrival) }));
  const entries = [{ kind: 'input.received', entry_key: 'first', seq: 1, idx: 0, rev: 1,
    payload: { inbox_arrival: 1, request_id: 'same', messages: [{ content: '1' }] } }];
  const nodes = projectConversation({ entries, live: { rev: 0, items: {} }, inbox, completeRunIds: new Set() });
  assert.deepEqual(nodes.map(n => n.key), ['first', inboxNodeKey(2)]);
  assert.ok(nodes[0].replaces.includes(inboxNodeKey(1)));
});

// @scenario conversation-live-reconnect-order@3d6ee6d440bc25a2
test('reconnecting during an answer preserves the thinking and answer order through commit', () => {
  const priorAnswer = { item_id: 'prior-answer', kind: 'assistant_message', agent_id: 'a',
    run_id: 'r', step: 1, seq: 2, idx: 0, rev: 2, content: 'previous answer' };
  let state = { ...emptyObservation('s'), snapshot: { session_id: 's', agent_id: 'a' },
    items: new Map([[priorAnswer.item_id, priorAnswer]]) };
  const scope = { agent_id: 'a', run_id: 'r', step: 2 };
  const preview = { ...scope, attempt: 1, started_at: 100 };
  const thinking = { ...preview, item_id: 'live:r:2:thinking', kind: 'thinking',
    text: 'current thought', ended_at: 101 };
  const answer = { ...preview, item_id: 'live:r:2:text', kind: 'assistant_text', text: 'current answer' };
  const apply = frame => {
    const result = applyObservationFrame(state, frame);
    assert.ok(result.applied, result.reason);
    state = result.state;
  };
  let renderRevision = 0;
  const project = (previous = []) => projectConversation({
    entries: sessionTimelineEntries(observationTimeline(state)),
    live: projectSessionLive(state, 'a', ++renderRevision),
    inbox: [], completeRunIds: new Set(),
  }, previous);
  const expected = [['answer', 'previous answer'], ['thinking', 'current thought'], ['answer', 'current answer']];
  const rows = nodes => nodes.map(node => [node.kind, node.text]);

  for (const [index, item] of [thinking, answer].entries()) {
    apply({ event: 'live', data: { agent_id: 'a', rev: index + 1, op: { put: { item } } } });
  }
  const before = project();
  assert.deepEqual(rows(before), expected);

  apply({ event: 'live_snapshot', data: { items: [answer, thinking] } });
  const reconnected = project(before);
  assert.deepEqual(rows(reconnected), expected);
  assert.deepEqual(reconnected.map(node => node.key), before.map(node => node.key));

  apply({ event: 'update', data: { upsert_items: [
    { ...scope, item_id: 'answer', kind: 'assistant_message', seq: 3, idx: 1, rev: 3,
      content: answer.text, replaces: [answer.item_id] },
    { ...scope, item_id: 'thinking', kind: 'model.call.reasoning', seq: 3, idx: 0, rev: 3,
      reasoning: thinking.text, replaces: [thinking.item_id] },
  ] } });
  const committed = project(reconnected);
  assert.deepEqual(rows(committed), expected);
  assert.ok(committed[1].replaces.includes(reconnected[1].key));
  assert.ok(committed[2].replaces.includes(reconnected[2].key));
});

test('join in-flight reads and reject obsolete detail without advancing the cursor', async () => {
  const first = Promise.withResolvers(), second = Promise.withResolvers(), refresh = Promise.withResolvers();
  const finish = Promise.withResolvers(), result = Promise.withResolvers();
  const run = rev => ({ item_id: 'r', kind: 'run', run_id: 'r', agent_id: 'a', rev, outcome: 'completed', seq: 1, idx: 0 });
  const snapshot = rev => ({ ...emptyObservation('s'), epoch: 1, snapshot: { agent_id: 'a' },
    cursor: 'confirmed', items: new Map([['r', run(rev)]]) });
  async function* states() { yield snapshot(1); await refresh.promise; yield snapshot(2); await finish.promise; }
  let calls = 0, latest;
  const handle = startSessionObservation({ sessionId: 's', agentId: 'a' }, () => ({
    states: states(), readRun: () => ++calls === 1 ? result.promise : Promise.resolve({ run: run(2), items: [] }),
  }), {
    onState(state, complete) { latest = { state, complete }; (state.items.get('r').rev === 1 ? first : second).resolve(); },
    onFailure(error) { throw error; },
  });
  try {
    await first.promise;
    const pending = handle.loadRun('r');
    assert.equal(handle.loadRun('r'), pending);
    refresh.resolve(); await second.promise;
    result.resolve({ run: run(1), items: [] });
    assert.equal(await pending, 'cancelled');
    assert.equal(latest.complete.size, 0);
    assert.equal(await handle.loadRun('r'), 'loaded');
    assert.equal(calls, 2);
    assert.ok(latest.complete.has('r'));
    assert.equal(latest.state.cursor, 'confirmed');
  } finally { finish.resolve(); handle.close(); await handle.done; }
});

test('output matches the run and step even when the model reuses a call id', () => {
  const entries = [1, 2].map(step => ({ entry_key: `call:${step}`, kind: 'tool.dispatched',
    seq: step, idx: 0, step, run_id: 'r', rev: 1, payload: { call_id: 'same', name: 'Bash' } }));
  const live = { rev: 1, items: { output: { kind: 'tool_output', key: 'output', call_id: 'same',
    run_id: 'r', step: 1, text: 'first' } } };
  const nodes = projectConversation({ entries, live, inbox: [], completeRunIds: new Set() });
  assert.deepEqual(nodes.map(node => node.result), ['first', undefined]);
});
