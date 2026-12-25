const calls = new Set([
  'admit', 'acquire_lease', 'renew_lease', 'lease_status', 'open_run', 'claim_and_open_run', 'intake_step',
  'compaction_check', 'commit_model', 'commit_terminal', 'commit_model_terminal', 'commit_other',
]);
const phases = new Set([
  'checkout', 'hold', 'begin', 'lock', 'work', 'commit',
  'replay_anchor', 'agent_fence', 'journal_batch', 'timeline_projection', 'final_fence',
  // A checkout's two waits, reported apart (slow-wave diagnosis). Both sit
  // inside `checkout`; an engine may write a bare `checkout` without them.
  'checkout_queue', 'checkout_slot',
]);

const batchQueues = new Set(['commit', 'start', 'read']);
const batchRoles = new Set(['leader', 'peer', 'peer_read']);
// Phases only the executor of a write transaction may carry.
const transactionPhases = new Set(['begin', 'lock', 'commit']);

// `batch` is declared by the scheduling queue that formed the physical batch
// (W9): `{ id, role, members, queue }`. `id` is a bounded number inside one
// engine process and `members` the batch's member count, so a peer is never
// alone. The role is a declaration; whether phases are present is a fact, not
// a property of the role. A peer waited for the leader's receipt and ran no
// SQL, so a peer with a phase is a contradiction. `peer_read` waited for the
// same batch (`id`, `members` match its leader) but ran a point read of its own
// on its task before it joined, so it carries exactly the read phases and never
// `begin`/`lock`/`commit`. A leader may legitimately
// have no phase: a grouped read executes on a task of its own, so the sealing
// caller's own task measured only its wait. That leader is still the executor
// and still carries `elapsed_ns`.
function validBatch(sample) {
  const value = sample.batch;
  if (value === undefined) return true;
  if (!value || typeof value !== 'object' || Array.isArray(value)
    || Object.keys(value).length !== 4
    || !Number.isSafeInteger(value.id) || value.id <= 0
    || !batchRoles.has(value.role) || !batchQueues.has(value.queue)
    || !Number.isSafeInteger(value.members) || value.members < 1
    || (value.role === 'peer' && value.members < 2)
    || (value.role === 'peer' && sample.phases.length !== 0)
    || (value.role === 'peer_read' && (value.members < 2 || sample.phases.length === 0
      || sample.phases.some(item => transactionPhases.has(item.phase))))) {
    return false;
  }
  return true;
}

export function validateSqlSamples(samples) {
  if (samples === undefined) return [];
  if (!Array.isArray(samples) || samples.length > 32) return null;
  for (const sample of samples) {
    if (!sample || Object.keys(sample).length !== (sample.batch === undefined ? 3 : 4) || !calls.has(sample.call)
      || !Number.isSafeInteger(sample.elapsed_ns) || sample.elapsed_ns < 0
      || !Array.isArray(sample.phases) || sample.phases.length > phases.size
      // A sample with no phase is only evidence when a queue labelled it: the
      // label says whose wait this is. An unlabelled phaseless sample is noise.
      || (!sample.phases.length && sample.batch === undefined)) {
      return null;
    }
    if (!validBatch(sample)) return null;
    const seen = new Set();
    for (const item of sample.phases) {
      if (!item || Object.keys(item).length !== 3 || !phases.has(item.phase) || seen.has(item.phase)
        || !Number.isSafeInteger(item.count) || item.count <= 0
        || !Number.isSafeInteger(item.elapsed_ns) || item.elapsed_ns < 0 || item.elapsed_ns > sample.elapsed_ns) {
        return null;
      }
      seen.add(item.phase);
    }
  }
  return samples;
}

export function storeTimingIssue(samples, truncated, requirePhases) {
  if (samples === null || (truncated !== undefined && typeof truncated !== 'boolean')) {
    return 'invalid_store_samples';
  }
  if (truncated) return 'store_samples_truncated';
  if (requirePhases && !hasRunSqlPhases(samples)) return 'store_phases_incomplete';
  return null;
}

export function hasRunSqlPhases(samples) {
  const timed = (call, ...required) => samples.some(sample => sample.call === call
    && required.every(phase => sample.phases.some(item => item.phase === phase)));
  const transaction = call => timed(call, 'checkout', 'hold', 'begin', 'lock', 'work', 'commit');
  const separateClose = timed('compaction_check', 'checkout', 'hold')
    && transaction('commit_model') && transaction('commit_terminal');
  return transaction('admit') && timed('intake_step', 'checkout', 'hold')
    && (separateClose || transaction('commit_model_terminal'))
    && (transaction('claim_and_open_run')
      || (timed('acquire_lease', 'checkout', 'hold') && transaction('open_run')));
}

// Compare cumulative Performance Schema counters around one completed wave.
// A lost digest or reset makes the sample incomplete.
export function mysqlStatementDelta(before, after) {
  if (!before || !after) return null;
  for (const digest of before.keys()) if (!after.has(digest)) return null;
  const rows = [];
  for (const [digest, current] of after) {
    const previous = before.get(digest);
    if (previous && current.statement !== previous.statement) return null;
    const count = current.count - (previous?.count ?? 0n);
    const elapsed = current.elapsed - (previous?.elapsed ?? 0n);
    const lock = current.lock - (previous?.lock ?? 0n);
    const examined = current.examined - (previous?.examined ?? 0n);
    if (count < 0n || elapsed < 0n || lock < 0n || examined < 0n || count > BigInt(Number.MAX_SAFE_INTEGER)) return null;
    if (count > 0n) rows.push({
      digest, statement: current.statement, count: Number(count),
      elapsed_ms: Number(elapsed) / 1e9, lock_ms: Number(lock) / 1e9, rows_examined: Number(examined),
    });
  }
  return rows.length && rows.some(row => row.elapsed_ms > 0) ? rows : null;
}

// Per-session statement counts from the already-collected digest deltas
// (commit-round-trips step 0.2). Basis: one EXECUTE or one non-prepared
// statement is one statement; PREPARE/DEALLOCATE are connection-local
// statement-cache management and are reported separately, never mixed in.
// A write transaction is one `START TRANSACTION`; a read-only transaction is
// one `START TRANSACTION WITH CONSISTENT SNAPSHOT , READ ONLY`. Divisor is the
// number of sessions (runs) in the sampled waves, so every figure is a mean
// per session over those waves, including engine patrol work in the window.
const statementCategories = {
  lease_remaining_reads: /^SELECT `expires_at` - .* FROM `lease` WHERE `session_id` = \? AND `agent_id` = \? AND `token` = \?$/,
  parent_revision_reads: /^SELECT `parent` \. `agent_id` .* , `parent` \. `rev` FROM `view_agent` AS `child` JOIN `view_agent` AS `parent` /,
  device_auth_reads: /^SELECT `a` \. `source_principal` , `p` \. `product_auth_version` , `p` \. `product_key_version` FROM `view_agent` /,
  step_boundary_reads: /^SELECT `a` \. `rev` , `a` \. `folded_through` , `a` \. `config_seq` , `a` \. `context_used` , `l` \. `expires_at` - /,
};

export function summarizeMysqlStatementCounts(waves) {
  const sampled = waves.filter(wave => Array.isArray(wave.mysql_statement_deltas) && wave.mysql_statement_deltas.length);
  const sessions = sampled.reduce((n, wave) => n + wave.runs.length, 0);
  if (!sampled.length || !sessions) return null;
  const totals = { statements: 0, cache_management: 0, write_transactions: 0, read_only_transactions: 0,
    ...Object.fromEntries(Object.keys(statementCategories).map(kind => [kind, 0])) };
  for (const wave of sampled) {
    for (const row of wave.mysql_statement_deltas) {
      const text = row.statement;
      if (text.startsWith('PREPARE ') || text.startsWith('DEALLOCATE ')) {
        totals.cache_management += row.count;
        continue;
      }
      totals.statements += row.count;
      if (text === 'START TRANSACTION') totals.write_transactions += row.count;
      if (text === 'START TRANSACTION WITH CONSISTENT SNAPSHOT , READ ONLY') totals.read_only_transactions += row.count;
      const body = text.startsWith('EXECUTE ') ? text.slice(8) : text;
      for (const [kind, pattern] of Object.entries(statementCategories)) {
        if (pattern.test(body)) totals[kind] += row.count;
      }
    }
  }
  const perSession = value => value / sessions;
  const incomplete = sampled.some(w => w.statements === null);
  const missingKinds = incomplete || sampled.some(w => w.statements?.unclassified > 0);
  const binary = sampled.reduce((n, w) => n + (w.statements?.unclassified ?? 0), 0);
  return {
    basis: 'Mean per session over waves with complete digest deltas. Binary executions absent from schema digests are included in total only; incomplete category breakdowns are null; PREPARE/DEALLOCATE are counted separately as cache_management. Write transactions are START TRANSACTION statements, read-only transactions are START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY. lease_remaining_reads counts the standalone remaining-time SELECT on lease, which the database-contract-tests build also issues after acquire and renew; the trace-side lease_status_reads counts only lease_status calls by purpose. The window includes engine patrol and delivery work; the fixture observer queries another schema and is outside the digest scope.',
    waves: sampled.length, sessions,
    statements_per_session: incomplete ? null : perSession(totals.statements + binary),
    cache_management_per_session: perSession(totals.cache_management),
    write_transactions_per_session: perSession(totals.write_transactions),
    read_only_transactions_per_session: perSession(totals.read_only_transactions),
    ...Object.fromEntries(Object.keys(statementCategories).map(kind => [`${kind}_per_session`, missingKinds ? null : perSession(totals[kind])])),
  };
}

// The engine labels every lease_status read `receipt_coverable` (a dispatch
// confirmation a fresh commit receipt could cover) or `independent` (no
// adjacent commit of the Run). Counts ride the bench trace per session;
// child-agent reads land on the parent session's record (step 0.4).
export function validateLeaseReadCounts(value) {
  if (value === undefined) return undefined;
  if (!value || typeof value !== 'object' || Array.isArray(value)) return null;
  const keys = Object.keys(value);
  if (!keys.length || keys.length > 2 || !keys.every(key => ['receipt_coverable', 'independent'].includes(key))
    || !keys.every(key => Number.isSafeInteger(value[key]) && value[key] >= 0)
    || keys.every(key => value[key] === 0)) {
    return null;
  }
  return { receipt_coverable: value.receipt_coverable ?? 0, independent: value.independent ?? 0 };
}

export function summarizeLeaseReadCounts(rows) {
  const sampled = rows.filter(row => row.timing?.lease_status_reads);
  if (!sampled.length) return null;
  const totals = sampled.reduce((sum, row) => ({
    receipt_coverable: sum.receipt_coverable + row.timing.lease_status_reads.receipt_coverable,
    independent: sum.independent + row.timing.lease_status_reads.independent,
  }), { receipt_coverable: 0, independent: 0 });
  return { runs: sampled.length,
    receipt_coverable_per_session: totals.receipt_coverable / sampled.length,
    independent_per_session: totals.independent / sampled.length };
}

export function summarizeSqlSamples(rows, percentiles) {
  const groups = new Map();
  let runs = 0;
  for (const row of rows) {
    const samples = row.timing?.sql_samples;
    if (!samples?.length) continue;
    runs += 1;
    for (const sample of samples) {
      if (!groups.has(sample.call)) groups.set(sample.call, { elapsed: [], phases: new Map() });
      const current = groups.get(sample.call);
      current.elapsed.push(sample.elapsed_ns / 1e6);
      for (const item of sample.phases) {
        if (!current.phases.has(item.phase)) current.phases.set(item.phase, { count: 0, ms: [] });
        const detail = current.phases.get(item.phase);
        detail.count += item.count;
        detail.ms.push(item.elapsed_ns / 1e6);
      }
    }
  }
  if (!runs) return null;
  const by_call = Object.fromEntries([...groups].map(([kind, group]) => [kind, {
    elapsed_ms: percentiles(group.elapsed),
    phases: Object.fromEntries([...group.phases].map(([phase, detail]) => [phase, {
      count: detail.count, elapsed_ms_per_call: percentiles(detail.ms),
    }])),
  }]));
  return { runs, by_call };
}

// Batch shape per scheduling queue (W9). A physical batch is counted once, by
// its leader: `batches = single + group`, and `members_total` is the sum of the
// leaders' declared member counts. Every member of a batch leaves its own
// sample on its own Run record, so peers are counted and never added as batches.
//
// The result is keyed by queue (`commit`, `start`, `read`); a queue with no
// labelled sample is absent. `batch_unlabeled` counts Store samples that carry
// no batch, which is every sample from an engine built before this field.
//
// A batch id is unique only inside one engine process and one trace record, so
// consistency is checked per record: one id has at most one leader there, and a
// peer on the same record names exactly the member count its leader declared.
// A contradiction returns null: the shape is then unknown, never a guess.
export function summarizeBatchShape(rows, percentiles) {
  const shapes = new Map();
  const shapeFor = queue => {
    if (!shapes.has(queue)) shapes.set(queue, { queue, single: 0, group: 0, batches: 0, members_total: 0,
      sizes: [], leader_samples: 0, peer_samples: 0 });
    return shapes.get(queue);
  };
  let unlabeled = 0;
  for (const row of rows) {
    const samples = row.timing?.sql_samples;
    if (!Array.isArray(samples)) continue;
    const leaders = new Map();
    for (const sample of samples) {
      if (!sample.batch) { unlabeled += 1; continue; }
      const { id, role, members, queue } = sample.batch;
      if (role === 'leader') {
        // One physical batch has exactly one executor on one record.
        const key = `${queue}:${id}`;
        if (leaders.has(key)) return null;
        leaders.set(key, { queue, members });
      } else {
        // A waiter is a waiter whether or not it ran a point read first: both
        // count as the batch's non-executing members.
        shapeFor(queue).peer_samples += 1;
      }
    }
    for (const sample of samples) {
      const batch = sample.batch;
      // Every non-executing member (`peer`, `peer_read`) names the member
      // count its leader declared. An unlabelled sample belongs to no batch.
      if (!batch || batch.role === 'leader') continue;
      const leader = leaders.get(`${batch.queue}:${batch.id}`);
      if (leader && leader.members !== batch.members) return null;
    }
    for (const { queue, members } of leaders.values()) {
      const shape = shapeFor(queue);
      shape.leader_samples += 1;
      shape.batches += 1;
      if (members >= 2) shape.group += 1; else shape.single += 1;
      shape.members_total += members;
      shape.sizes.push(members);
    }
  }
  if (!shapes.size) return unlabeled ? { batch_unlabeled: unlabeled } : null;
  const shape = {};
  for (const [queue, current] of shapes) {
    const sizes = percentiles(current.sizes);
    // Batch counts come from leaders only. A queue where only peers were seen
    // reports its peers and no batch statistics, rather than a zeroed shape that
    // would read as "no batches happened".
    shape[queue] = current.batches
      ? { single: current.single, group: current.group, batches: current.batches,
        members_total: current.members_total, members_p50: sizes.p50, members_p95: sizes.p95,
        members_max: Math.max(...current.sizes),
        leader_samples: current.leader_samples, peer_samples: current.peer_samples }
      : { leader_samples: 0, peer_samples: current.peer_samples };
  }
  return { ...shape, batch_unlabeled: unlabeled };
}
