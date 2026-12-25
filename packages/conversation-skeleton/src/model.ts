/**
 * The skeleton's data model: **there is only one kind of node**.
 *
 *   TimelineNode   a regular entry (user message / thinking / answer / tool / reminder …)
 *   TimelineRun    a run card, `extends TimelineNode`, `kind: "run"`
 *
 * `Conversation` is simply one ordered stream of nodes, with no second structural level:
 *   - groups (the scope of one run), fold groups, head/tail — all **derived**, never data shapes;
 *   - a run has exactly one card whose fields accumulate by phase (running → finished → final
 *     answer present); there are no separate runStart/runEnd nodes.
 *
 * The skeleton recognizes the block structure of kind=run; every other kind is only an opaque
 * counting label. It reads only the structural fields declared below; business payloads are
 * passed through verbatim.
 */

/** Fields common to all nodes (the only ones the skeleton understands). */
export interface TimelineNode {
  /** Stable identity (the engine's `entry_key`). */
  key: string;
  /** Display revision: advances when content changes, used for in-place node refresh. */
  rev: number;
  /** Structural category: run means a run block; any other value is only an opaque counting label, passed through as is. */
  kind: string;
  /** Owning run block; not declared means out-of-block content. */
  runKey?: string;
  /** Structural ordering coordinate; nodes without one keep their relative order and sort after positioned nodes. */
  seq?: number;
  idx?: number;
  /** Merge family. Omit to keep the entry outside folds. */
  cluster?: string;
  /** Follow the neighboring fixed family. The declared `cluster` applies if there is none. */
  clusterAffinity?: "adjacent";
  /** Number of entries in the same counting category needed to fold (default 2). */
  gate?: number;
  /** Explicit counting category within a fold. Omit to count by `kind`. */
  gateKey?: string;
  /** Whether final (default true). Non-final entries never merge: anything still running must stay visible. */
  terminal?: boolean;
  /**
   * Whether to **stay visible** when folding (default false = hidden once collapsed).
   *
   * The skeleton does not know "which entry is the final answer" — that is product semantics. It
   * only knows "this row declared that it must be pinned", so it keeps that row and hides the rest
   * when the owning run block collapses.
   */
  pin?: boolean;
  /**
   * Replacement declaration (plan_04): which live rows this node shadows (a list of live keys).
   * When a new node's `replaces` contains the id of an existing row, the skeleton hands that row
   * over to the new key in place (no leave/enter animation) and repaints the content from the new
   * node.
   */
  replaces?: string[];
  /** Product-side fields (text / status / …); the skeleton ignores them. */
  [extra: string]: unknown;
}

/** The structural node of a run block; business title, outcome, timing and so on are declared by the product type. */
export interface TimelineRun extends TimelineNode {
  kind: "run";
  runId: string;
  /** Must be declared explicitly: false while running, true when finished; the adapter layer interprets the source data. */
  terminal: boolean;
  /** Opaque load marker: passed through to the DOM only; the host interprets the actual value and the backfill rules. */
  loadState?: string;
}

/** A conversation = one ordered stream of nodes. */
export interface Conversation {
  key: string;
  nodes: TimelineNode[];
}

/** Display state lives in the host, never in the data (collapsed/expanded is "what I want to see right now", not a fact of the conversation). */
export interface DisplayMemory {
  get(key: string): boolean | undefined;
  set(key: string, expanded: boolean): void;
}

/**
 * Host actions: **the skeleton only passes them through, it does not interpret them**.
 *
 * `type` and all other fields are defined by the host ("resend / undo / fork / answer" are
 * product words the skeleton does not know). The skeleton guarantees exactly one thing: it
 * delivers them verbatim to the host's `onAction`, without dropping or altering anything.
 */
export interface SkeletonAction {
  /** Action name (host-defined). */
  type: string;
  /** Remaining payload (host-defined; the skeleton ignores it). */
  [extra: string]: unknown;
}

export function isRunNode(node: TimelineNode): node is TimelineRun {
  return node.kind === "run";
}
