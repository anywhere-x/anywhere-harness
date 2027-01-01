// Closed-loop load. A slot is occupied from submit until the independent
// SQL observer sees the main Run end. It is never recycled on timeout.
import { setTimeout as delay } from 'node:timers/promises';

export async function runClosedLoop({ slots, seconds, timeoutMs, prepare, launch, retire, probe, sample, dispose,
  now = () => performance.now(), sleep = delay, rampMs = 4200, pollMs = 75, reserve = 96 }) {
  const capacity = slots.length;
  const active = new Map(), ready = [], tasks = new Set(), leases = [];
  let failure, preparing = 0, samples = 0, depleted = 0, created = 0;
  const track = action => {
    const task = action().catch(() => { failure ??= 'client_operation'; }).finally(() => tasks.delete(task));
    tasks.add(task);
  };
  const refill = () => {
    while (!failure && ready.length + preparing < reserve) {
      const ordinal = capacity + created++;
      preparing++;
      track(async () => {
        try { ready.push(await prepare(ordinal)); }
        finally { preparing--; }
      });
    }
  };
  const start = slot => {
    if (active.has(slot.id) || active.size >= capacity) throw new Error('duplicate or excess active session');
    active.set(slot.id, slot);
    slot.started = now();
    track(() => launch(slot));
  };
  const ramp = now();
  let begin, end, finish;
  try {
    // Spread the first submissions across most of one workflow. Replacements
    // thereafter are driven by completions, never a fixed arrival timer.
    refill();
    await Promise.all(slots.map(async (slot, i) => {
      await sleep(Math.max(0, ramp + i * rampMs / capacity - now()));
      start(slot);
    }));
    begin = now();
    end = begin + seconds * 1000;
    let nextSample = begin;
    while (active.size || (!failure && now() < end)) {
      const ids = [...active.keys()];
      const profile = now() >= nextSample && now() < end && ids.length > 0;
      const [ended, held] = ids.length
        ? await Promise.all([probe(ids), profile ? sample(ids) : null]) : [[], null];
      samples += Number(ids.length > 0);
      const at = now();
      if (profile) {
        leases.push({ at_ms: at - begin, holders: held });
        nextSample += 1000;
      }
      for (const id of ended) {
        const slot = active.get(id);
        if (!slot) continue;
        active.delete(id);
        slot.row.sent_to_sql_observed_ms = at - slot.row.sent_ms;
        track(() => retire(slot));
      }
      if ([...active.values()].some(slot => at - slot.started > timeoutMs)) {
        failure ??= 'terminal_timeout';
        break;
      }
      if (!failure && at < end) {
        while (ready.length && active.size < capacity && now() < end) start(ready.shift());
        if (active.size < capacity) depleted++;
        refill();
      }
      if (active.size || (!failure && now() < end)) await sleep(pollMs);
    }
    finish = now();
  } finally {
    await Promise.allSettled([...tasks]);
    await Promise.all(ready.map(dispose));
  }
  for (const slot of active.values()) slot.row.errors.push('durable_terminal_unobserved');
  return { capacity, seconds, start_ms: begin, ramp_ms: begin - ramp, drain_ms: Math.max(0, finish - end),
    failure, terminal_polls: samples, undrained: active.size, leases, reserve, extra_created: created,
    unused_prepared: ready.length, depleted_polls: depleted };
}

export function sustainedWindows(runs, { seconds, start_ms, leases }, percentiles, width = 30) {
  const windows = [];
  for (let t = 0; t < seconds; t += width) {
    const from = start_ms + 1000 * t, until = start_ms + 1000 * Math.min(t + width, seconds);
    const elapsed = [], holders = [];
    let area = 0, issued = 0, completions = 0, errors = 0;
    for (const row of runs) {
      const sent = row.sent_ms, end = sent + row.sent_to_sql_observed_ms;
      if (sent >= from && sent < until) {
        issued++;
        if (row.errors.length) errors++;
        else if (Number.isFinite(end)) elapsed.push(end - sent);
      }
      if (Number.isFinite(end)) {
        if (end >= from && end < until && !row.errors.length) completions++;
        area += Math.max(0, Math.min(until, end) - Math.max(from, sent));
      }
    }
    for (const entry of leases) {
      if (entry.at_ms >= from - start_ms && entry.at_ms < until - start_ms) holders.push(entry.holders);
    }
    const counts = holders.map(items => items.reduce((sum, { count }) => sum + count, 0));
    windows.push({ from_s: t, to_s: (until - start_ms) / 1000, issued, errors, completions,
      sessions_per_second: completions * 1000 / (until - from), mean_in_flight: area / (until - from),
      latency_ms: percentiles(elapsed), lease_samples: counts.length,
      three_node_samples: holders.filter(list => list.length === 3 && new Set(list.map(h => h.id)).size === 3).length,
      leased_mains: percentiles(counts) });
  }
  return windows;
}
