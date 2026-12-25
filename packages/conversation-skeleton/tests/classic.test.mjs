// @scenario conversation-classic@cbedfb1b1d50fc7e
import assert from 'node:assert/strict';
import test from 'node:test';
import { projectEntries } from '@anywhere-x/conversation-data';
import { ConversationStore, deriveRows } from '@anywhere-x/conversation-skeleton';
import { classic } from '@anywhere-x/conversation-skeleton/classic';

test('classic keeps the input, group and final answer separate without rewriting flat data', () => {
  const entries = [
    ['run', { trigger_entry_key: '1', outcome: 'completed' }],
    ['input.received', { messages: [{ content: 'question' }] }],
    ['tool.ended', { name: 'WaitMailbox', outcome: 'completed' }],
    ['tool.ended', { name: 'Read', outcome: 'completed' }],
    ['tool.ended', { name: 'Read', outcome: 'completed' }],
    ['model.call.content', { content: 'answer' }],
    ['tool.ended', { name: 'Read', outcome: 'completed' }],
  ].map(([kind, payload], seq) => ({ entry_key: String(seq), seq, idx: 0, kind, payload, run_id: '0', rev: 1 }));
  const flat = Object.freeze(projectEntries(entries.slice(0, -1)).map(Object.freeze));
  const store = new ConversationStore('test');
  assert.ok(store.reconcile(classic.project(flat)));
  const nodes = store.state.nodes;
  assert.deepEqual(nodes.map(n => n.key), ['1', '0', '3', '4', '5']);
  assert.equal(nodes.at(-1).pin, true);
  const rows = deriveRows(nodes);
  assert.deepEqual(rows[1].rows[0].items.map(n => n.key), ['3','4']);
  assert.equal(store.reconcile(classic.project(flat)), false);
  assert.equal(store.state.nodes.at(-1), nodes.at(-1));
  assert.deepEqual(flat.map(n => n.key), ['0','1','2','3','4','5']);
  assert.ok(flat.every(n => !('gate' in n || 'pin' in n || 'cluster' in n)));
  store.reconcile(classic.project(projectEntries(entries)));
  assert.equal('pin' in store.state.nodes.find(n => n.key === '5'), false);
});
