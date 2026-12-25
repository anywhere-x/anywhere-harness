import type { RunCardPayload } from '../dist/index.js';

const reasons: NonNullable<RunCardPayload['stop_reason']>[] = [
  { kind: 'model_completed', text: 'done' },
  { kind: 'compaction_done', text: 'compacted' },
  { kind: 'max_steps_reached', text: 'step budget' },
  { kind: 'max_wall_s_reached', text: 'time budget' },
  { kind: 'failed', text: 'failed' },
  { kind: 'user_stopped', text: 'user stopped' },
  { kind: 'parent_stopped', text: 'parent stopped' },
];
const card: RunCardPayload = { rewind_to_seq: null, fork_to_seq: null, stop_reason: reasons[0] };
const kind: string | undefined = card.stop_reason?.kind;
const text: string | undefined = card.stop_reason?.text;
// @ts-expect-error End reasons are structured objects, never the obsolete string shape.
const obsolete: RunCardPayload['stop_reason'] = 'model_completed';
// @ts-expect-error The independent legacy reason field is not part of the protocol.
card.reason = 'legacy reason';
void [kind, text, obsolete];

import type { AgentModel } from '../dist/index.js';
const declaredModel: AgentModel = { id: 'product-model', name: 'actual-model', provider: 'openai-responses' };
const missingModelIdentity: AgentModel = { id: null, name: 'actual-model', provider: 'openai-chat' };
// @ts-expect-error Product identity is opaque string metadata, never numeric.
const invalidModelIdentity: AgentModel = { id: 42, name: 'actual-model', provider: 'openai-chat' };
void [declaredModel, missingModelIdentity, invalidModelIdentity];
