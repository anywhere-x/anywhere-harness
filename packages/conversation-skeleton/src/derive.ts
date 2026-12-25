/**
 * Derivation: flat nodes → render rows. **No second data structure is introduced.**
 *
 * There are only two row kinds:
 *   - `runBlock`: the scope of one run (from its run card up to the next run card) plus the
 *     content rows inside it;
 *   - `single` / `fold`: entries outside blocks, and groups folded out of in-block entries by
 *     the merge rules.
 *
 * Grouping is "computed by a single scan", not a stored structure — which is why "the user
 * message stays outside the group" holds naturally: it simply is the node before the run card.
 */

import type { TimelineNode, TimelineRun } from "./model.js";
import { isRunNode } from "./model.js";
import { foldCluster, isFoldable, isTerminal, shouldFold } from "./merge.js";

export type ContentRow =
  | { kind: "single"; key: string; item: TimelineNode;
      /** Whether to render with in-group indentation: a fold group already exists above and
       *  this row is a foldable process entry (it will end up in that group). Its position does
       *  not jump when it joins the group. */
      indent?: boolean }
  | { kind: "fold"; key: string; cluster: string; items: TimelineNode[] };

export type Row =
  | { kind: "runBlock"; key: string; run: TimelineRun; rows: ContentRow[] }
  | ContentRow;

/** Derive consecutive completed groups within one ordered scope. */
function deriveContent(nodes: TimelineNode[]): ContentRow[] {
  const rows: ContentRow[] = [];
  let segment: TimelineNode[] = [];
  let fixedCluster: string | undefined;

  const emit = (items: TimelineNode[]): void => {
    const cluster = foldCluster(items);
    if (cluster !== undefined && shouldFold(items)) {
      rows.push({ kind: "fold", key: `fold:${items[0].key}`, cluster, items });
    } else {
      for (const item of items) rows.push({ kind: "single", key: item.key, item });
    }
  };
  const flush = (): void => {
    if (fixedCluster !== undefined) {
      emit(segment);
    } else {
      // With no fixed neighbor, retain the original family of each adjacent member.
      let start = 0;
      for (let end = 1; end <= segment.length; end++) {
        if (end === segment.length || segment[end].cluster !== segment[start].cluster) {
          emit(segment.slice(start, end));
          start = end;
        }
      }
    }
    segment = [];
    fixedCluster = undefined;
  };

  for (const node of nodes) {
    if (!isFoldable(node) || !isTerminal(node)) {
      flush();
      rows.push({ kind: "single", key: node.key, item: node });
      continue;
    }
    if (node.clusterAffinity !== "adjacent") {
      if (fixedCluster !== undefined && fixedCluster !== node.cluster) flush();
      fixedCluster = node.cluster;
    }
    segment.push(node);
  }
  flush();
  return rows;
}

/**
 * Flat nodes → render rows.
 *
 * **Ownership follows the node's own `runKey`**, not "attach to the nearest preceding run
 * card": older entries inserted by history pagination can land before the current round's
 * input, and positional ownership would misassign "this round's user message" to the previous
 * round's block.
 *
 * Nodes without a `runKey` (session-level content) get a row each, keeping their order in the
 * stream.
 */
/**
 * Inside a block, sort by the engine-declared `(seq, idx)`; nodes without a `seq` (live content
 * not yet persisted) go last and keep their relative order.
 *
 * Pagination, expand-backfilled process, and live fragments all arrive in different orders;
 * only `seq` decides the order, otherwise "tools revealed by expanding" would sort after
 * "answers that arrived earlier".
 */
function sortBySeq(nodes: TimelineNode[]): TimelineNode[] {
  const coord = (node: TimelineNode, field: "seq" | "idx"): number =>
    typeof node[field] === "number" ? (node[field] as number) : Number.POSITIVE_INFINITY;

  const indexed = nodes.map((node, index) => ({ node, index }));
  indexed.sort((a, b) => {
    // The `pin` row always sits at the block tail (spec: a pin must be at the block tail to
    // avoid being folded). Live entries have no engine coordinates, and only this rule keeps
    // them from being ordered after the final answer.
    const ap = a.node.pin ? 1 : 0;
    const bp = b.node.pin ? 1 : 0;
    if (ap !== bp) return ap - bp;
    const as = coord(a.node, "seq");
    const bs = coord(b.node, "seq");
    if (as !== bs) return as < bs ? -1 : 1;
    const ai = coord(a.node, "idx");
    const bi = coord(b.node, "idx");
    if (ai !== bi) return ai < bi ? -1 : 1;
    return a.index - b.index;
  });
  return indexed.map((entry) => entry.node);
}

/** Align eligible unfinished rows with the preceding group while their type still matches. */
function markIndent(rows: ContentRow[]): ContentRow[] {
  let cluster: string | undefined;
  return rows.map((row) => {
    if (row.kind === "fold") {
      cluster = row.cluster;
      return row;
    }
    if (!isFoldable(row.item) || (row.item.clusterAffinity !== "adjacent" && row.item.cluster !== cluster)) {
      cluster = undefined;
      return row;
    }
    return cluster === undefined ? row : { ...row, indent: true };
  });
}

export function deriveRows(nodes: TimelineNode[]): Row[] {
  const blocks = new Map<string, { run: TimelineRun; items: TimelineNode[]; at: number }>();
  /** A **contiguous segment** not belonging to any run: (position index, node list) — only contiguity allows grouping. */
  const looseSegments: Array<{ at: number; nodes: TimelineNode[] }> = [];
  let currentLoose: { at: number; nodes: TimelineNode[] } | null = null;

  nodes.forEach((node, index) => {
    if (isRunNode(node)) {
      currentLoose = null;                      // a run card breaks the out-of-block contiguous segment
      const existing = blocks.get(node.runId);
      if (existing) {
        // Card update for the same run (rev grew): swap the run in place instead of opening a new block
        existing.run = { ...existing.run, ...node } as TimelineRun;
      } else {
        blocks.set(node.runId, { run: node, items: [], at: index });
      }
      return;
    }
    const runKey = node.runKey;
    const block = runKey ? blocks.get(runKey) : undefined;
    if (block) {
      block.items.push(node);
      currentLoose = null;                      // being claimed by a block also breaks the out-of-block segment
      return;
    }
    if (!currentLoose) {
      currentLoose = { at: index, nodes: [] };
      looseSegments.push(currentLoose);
    }
    currentLoose.nodes.push(node);
  });

  // Output order: blocks by the position of their run card, out-of-block nodes inserted by their own position
  const entries: Array<{ at: number; row: Row }> = [];
  for (const block of blocks.values()) {
    entries.push({
      at: block.at,
      row: {
        kind: "runBlock",
        key: block.run.runId,
        run: block.run,
        rows: markIndent(deriveContent(sortBySeq(block.items))),
      },
    });
  }
  for (const segment of looseSegments) {
    // Contiguous out-of-block nodes are derived **as one whole segment** (otherwise adjacent tools/thinking could never form a group)
    for (const row of deriveContent(segment.nodes)) entries.push({ at: segment.at, row });
  }
  entries.sort((a, b) => a.at - b.at);
  return entries.map((entry) => entry.row);
}
