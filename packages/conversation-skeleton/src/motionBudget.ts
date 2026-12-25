/**
 * Exit rhythm: **dwell time is decided by "how much content follows"**, while the speed of the
 * motion itself is fixed.
 *
 * These two must be kept apart, otherwise the rhythm falls apart:
 *
 *   `durationMs`  how fast the fade itself is — **fixed** (default 120ms), never part of rhythm
 *                 decisions.
 *   `delayMs`     the **dwell time** before the fade starts — decided by "how much content
 *                 follows": nothing follows → longer dwell (default 140ms) so the change looks
 *                 continuous without a jarring gap; a lot pours in → dwell approaches 0, **make
 *                 room immediately**, otherwise things pile up.
 *
 * Within one batch there must also be ordering: several cards exit one after another across the
 * dwell window (those closest to the target go first) instead of all vanishing at once. The total
 * window is this batch's dwell budget.
 *
 * Feel calibration (adjusted 2026-06, because "each entry lingers too long and multiple entries
 * look queued"): a single entry takes 140 + 120 ≈ 260ms from "gone from the data" to "visually
 * gone". It used to be 300 + 160 = 460ms, the first 300ms of which were completely static — the
 * impression was "freeze, then collapse". With multiple entries **the start gap between
 * neighbours must not exceed 60% of the fade duration** (see `MAX_STAGGER_RATIO`): without that
 * rule two entries run fully serially (the second only starts once the first has faded), turning
 * the whole batch into "one piece after another".
 */

export interface ExitTiming {
  key: string;
  /** Dwell time before the fade starts (ms). */
  delayMs: number;
  /** Fade duration (ms; uniform across the batch, fixed). */
  durationMs: number;
}

export interface ExitBudget {
  /** Duration of the fade itself (fixed, independent of how much content there is). */
  durationMs?: number;
  /** Upper bound of the dwell when nothing follows (ms). */
  maxDwellMs?: number;
  /** Lower bound of the dwell when a lot follows (ms). */
  minDwellMs?: number;
  /** How much content after this batch brings the dwell down to the lower bound. */
  saturation?: number;
  /** How much content remains after this batch (0 = nothing follows → longest dwell). */
  remainingAfter?: number;
}

const DEFAULTS = {
  durationMs: 120,
  maxDwellMs: 140,
  minDwellMs: 0,
  saturation: 4,
};

/**
 * Upper bound on the start gap between two neighbours = fade duration × this ratio.
 *
 * 0.6 means **at least 40% of the fade time still overlaps**: visually the entries are "sucked
 * away in succession" rather than "this one finishes, then the next one starts". The effect is
 * most noticeable with few entries (clearest with 2).
 */
const MAX_STAGGER_RATIO = 0.6;

/** One exiting entry: (key, visual distance to the target). */
export interface ExitCandidate {
  key: string;
  /** Distance to the target (px): the closer, the earlier it leaves. Defaults to input order. */
  distance?: number;
}

/**
 * Dwell time: the emptier the tail, the longer it is (visual continuity); the fuller the tail, the
 * shorter (no pile-up).
 *
 *   remainingAfter: 0 → 140ms (a relaxed departure, but no longer a "freeze")
 *                   1 → 105ms
 *                   2 → 70ms
 *                   3 → 35ms
 *                   4+ → 0ms (yield immediately)
 */
export function exitDwellFor(remainingAfter: number, budget: ExitBudget = {}): number {
  const max = Math.max(0, budget.maxDwellMs ?? DEFAULTS.maxDwellMs);
  const min = Math.max(0, Math.min(max, budget.minDwellMs ?? DEFAULTS.minDwellMs));
  const saturation = Math.max(1, budget.saturation ?? DEFAULTS.saturation);
  const ratio = Math.min(1, Math.max(0, remainingAfter) / saturation);
  return Math.round(max - (max - min) * ratio);
}

/**
 * Plan the exit timing for a whole batch.
 *
 * The returned order matches the input (look up by key); `delayMs` is distributed by "dwell window
 * + visual distance": the whole batch starts within `dwell` milliseconds, closest first; with few
 * entries the window narrows automatically to one step of `durationMs × MAX_STAGGER_RATIO`, which
 * guarantees neighbouring fades overlap.
 */
export function planExitTimings(
  candidates: ExitCandidate[],
  budget: ExitBudget = {},
): ExitTiming[] {
  const count = candidates.length;
  if (!count) return [];

  const durationMs = Math.max(0, budget.durationMs ?? DEFAULTS.durationMs);
  const dwell = exitDwellFor(Math.max(0, budget.remainingAfter ?? 0), budget);

  // Sort by visual distance (closest first); equal distances keep input order, keeping it stable
  const ranked = candidates
    .map((candidate, index) => ({ ...candidate, index, distance: candidate.distance ?? 0 }))
    .sort((a, b) => (a.distance - b.distance) || (a.index - b.index));

  const timings = new Map<string, ExitTiming>();
  // Spread the dwell window across the entries, but **one step never exceeds a fraction of the
  // fade duration**: otherwise, with few entries (2~3), the step stretches to the whole window and
  // degrades into a fully serial sequence.
  const step = count > 1
    ? Math.min(dwell / (count - 1), durationMs * MAX_STAGGER_RATIO)
    : 0;

  ranked.forEach((candidate, rank) => {
    timings.set(candidate.key, {
      key: candidate.key,
      // Single entry: the whole dwell is its own holding time; multiple entries: they start in turn within the dwell window
      delayMs: count > 1 ? Math.round(step * rank) : dwell,
      durationMs,
    });
  });

  return candidates.map((candidate) =>
    timings.get(candidate.key) ?? { key: candidate.key, delayMs: dwell, durationMs });
}
