import type { ConversationEntry, RunEntry } from "@anywhere-x/conversation-data";
import type { TimelineNode, TimelineRun } from "./model.js";

export interface ClassicExtras {
  /** Product interactions with their own controls must stay accessible outside process folds. */
  standalone?: ReadonlySet<string>;
  /** Additional business cards attached after final-answer selection. */
  footers?: readonly (TimelineNode & { runKey: string })[];
}

const SUBAGENT_MERGE = { cluster: "subagent", gate: 2, gateKey: "subagent" } as const;

export const MERGE = {
  cluster: "process",
  toolGate: 2,
  thinkingGate: 3,
} as const;


function liftTriggerInputs(items: TimelineNode[]): TimelineNode[] {
  const inputs = new Map<string, TimelineNode>();
  for (const node of items) {
    if (node.kind === "run" || !node.runKey) continue;
    if (typeof node.sourceEntryKey === "string") inputs.set(node.sourceEntryKey, node);
  }
  const lifted = new Map<TimelineNode, TimelineNode>();
  for (const node of items) {
    if (node.kind !== "run") continue;
    const run = node as RunEntry;
    const input = run.triggerEntryKey ? inputs.get(run.triggerEntryKey) : undefined;
    if (input?.runKey === run.runId) lifted.set(run, input);
  }
  if (!lifted.size) return items;
  const moved = new Set(lifted.values());
  return items.flatMap(node => {
    if (moved.has(node)) return [];
    const input = lifted.get(node);
    if (!input) return [node];
    const { runKey: _owningRun, ...outsideRun } = input;
    return [outsideRun, node];
  });
}


/** Only an answer already at the tail of a finished run is exposed outside its process. */
function applyPin(items: TimelineNode[]): TimelineNode[] {
  const ended = new Set<string>();
  for (const node of items) {
    if (node.kind === "run" && node.terminal) ended.add((node as TimelineRun).runId);
  }
  const tailOf = new Map<string, TimelineNode>();
  for (const node of items) {
    const runKey = String(node.runKey ?? "");
    if (node.kind !== "run" && runKey && ended.has(runKey)) tailOf.set(runKey, node);
  }
  return items.map(node => {
    const pin = node.kind === "answer" && node.streaming !== true && tailOf.get(String(node.runKey ?? ""))?.key === node.key;
    return pin ? { ...node, pin: true } : node;
  });
}

/** The MCP connection state of each run takes a single row; only services still in the live document are counted. */
function groupNotices(items: TimelineNode[]): TimelineNode[] {
  const initializing = new Map<string, TimelineNode[]>();
  for (const item of items) {
    if (item.noticeKind !== "mcp_prepare") continue;
    const runKey = String(item.runKey ?? "");
    const sources = initializing.get(runKey) ?? [];
    sources.push(item);
    initializing.set(runKey, sources);
  }
  const emitted = new Set<string>();
  return items.flatMap((item) => {
    if (item.noticeKind !== "mcp_prepare") return [item];
    const runKey = String(item.runKey ?? "");
    if (emitted.has(runKey)) return [];
    emitted.add(runKey);
    const sources = initializing.get(runKey)!;
    const names = sources.map((source) => String(source.sourceName ?? source.title ?? "MCP")).sort();
    return [{
      ...item,
      key: `mcp-initialization:${runKey}`,
      sourceCount: sources.length,
      detail: names.join("\n"),
    }];
  });
}

function project(entries: readonly ConversationEntry[], extras: ClassicExtras = {}): TimelineNode[] {
  const nodes: TimelineNode[] = [];
  for (const entry of entries) {
    if (entry.interaction === "wait" && entry.terminal) continue;
    if (extras.standalone?.has(entry.key) || entry.interaction === "aiReview") {
      nodes.push(entry);
    } else if (entry.interaction === "subagent") {
      nodes.push({ ...entry, ...SUBAGENT_MERGE });
    } else if (entry.kind === "toolCall" || entry.interaction === "background") {
      nodes.push({ ...entry, cluster: MERGE.cluster, gate: MERGE.toolGate });
    } else if (entry.kind === "thinking") {
      nodes.push({ ...entry, cluster: MERGE.cluster, clusterAffinity: "adjacent", gate: MERGE.thinkingGate });
    } else {
      nodes.push(entry);
    }
  }
  const result = applyPin(liftTriggerInputs(groupNotices(nodes)));
  for (const footer of extras.footers ?? []) result.push({ ...footer, pin: true });
  return result;
}

export const classic = {
  project,
  entryMotion: { enterMs: 260, exitMs: 260, exitDwellMs: 140 },
  showRunBoundaries: (run: TimelineRun) => run.compactionOnly !== true,
};
