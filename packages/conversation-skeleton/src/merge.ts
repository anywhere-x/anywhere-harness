/** Group membership and counting use the structural fields declared by the host. */

import { isRunNode, type TimelineNode } from "./model.js";

/** Default gate (used when an entry declares no `gate`). */
export const DEFAULT_GATE = 2;

export function isFoldable(item: TimelineNode): boolean {
  return !isRunNode(item) && !item.pin && typeof item.cluster === "string" && item.cluster.length > 0;
}

/** Whether final (default true: entries with no "in progress" concept are final by nature). */
export function isTerminal(item: TimelineNode): boolean {
  return item.terminal !== false;
}

/** Resolve a candidate's family, checking that all fixed members agree. */
export function foldCluster(items: readonly TimelineNode[]): string | undefined {
  let fixed: string | undefined;
  let fallback: string | undefined;
  let mixedFallbacks = false;
  for (const item of items) {
    if (!isFoldable(item) || !isTerminal(item)) return undefined;
    fallback ??= item.cluster;
    if (item.cluster !== fallback) mixedFallbacks = true;
    if (item.clusterAffinity === "adjacent") continue;
    if (fixed !== undefined && fixed !== item.cluster) return undefined;
    fixed = item.cluster;
  }
  return fixed ?? (mixedFallbacks ? undefined : fallback);
}

/** At least one counting category has to reach its gate within this segment. */
export function shouldFold(segment: readonly TimelineNode[]): boolean {
  if (foldCluster(segment) === undefined) return false;

  const countsByKind = new Map<string, { count: number; gate: number }>();
  const countsByKey = new Map<string, { count: number; gate: number }>();
  for (const item of segment) {
    const counts = item.gateKey === undefined ? countsByKind : countsByKey;
    const key = item.gateKey ?? item.kind;
    const category = counts.get(key);
    const gate = typeof item.gate === "number" ? item.gate : DEFAULT_GATE;
    if (category) {
      category.count += 1;
      category.gate = Math.max(category.gate, gate);
    } else {
      counts.set(key, { count: 1, gate });
    }
  }
  for (const category of [...countsByKind.values(), ...countsByKey.values()]) {
    if (category.count >= category.gate) return true;
  }
  return false;
}
