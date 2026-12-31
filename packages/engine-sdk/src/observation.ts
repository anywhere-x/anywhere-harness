/* The session observation merger: the one pure implementation of the consumption rules in
 * semantic/specs/05-sdk/contracts/next-design-schemas/sessions/observation.schema.json (the session timeline and subscription contract).
 *
 * Why it is a separate module: the engine decides what a fact is and publishes it in explicit fields; the product
 * must only merge by those fields. If every product folded history pages, committed updates and streaming previews
 * on its own, inference would creep back in (taking the later frame as the newer one, advancing the cursor on a
 * preview, letting a stale history page leak into a rebuilt screen). So the rules live in exactly one place:
 *
 *   const { state, applied, reason } = applyObservationFrame(state, { event, data, id })
 *
 * Rules, one to one with the contract:
 * - Committed items merge by `item_id`: a new item is added, an item already in hand only accepts a higher `rev`
 *   (the journal seq that last changed it). An item that is updated keeps its place in the timeline.
 * - The opening screen (snapshot, items, before, observation_cursor) is one commit position and replaces everything.
 *   A history page only holds items older than everything in hand, so its new items go to the front.
 * - The cursor is saved only after a whole `update` frame has been applied. Preview frames never advance it.
 * - Previews are a separate document: `live_snapshot` replaces it whole, one `live` frame is one incremental
 *   operation (put/append/patch) applied by revision and code-point offset, `live_remove` deletes named entries.
 *   An increment that does not match the document in hand is rejected (`preview_gap`): the caller reopens the
 *   preview instead of folding a tear. A formal item's `replaces` filters previews out every time they are shown,
 *   and a `live` frame that arrives late for a replaced preview is dropped by the same rule.
 * - `reset` drops the cursor and the previews; the next opening screen rebuilds the timeline. A history page that
 *   was requested before a rebuild is discarded when it returns (it belongs to the previous screen).
 *
 * Every function here is pure: the input is never mutated, an unapplied input returns the original state object,
 * and nothing throws for any input (a malformed frame counts as not applied, with a `reason` saying why). */
import type {
  AgentModel, AgentPermission, AgentStage, AgentWorkspace, CompletedRun, ContextUsage, DispatchRun,
  InheritedSubagent, McpSourceFailure, ToolSourceResult,
  SessionStatusSummary, LastCall, UsageTotals,
} from "./types.js";
import { applyLiveOp } from "./live.js";
import type { LiveDocument, LiveEvent } from "./types.js";

/** An agent of the session snapshot: a running agent names its open Run, an idle one omits `run_id`. */
export type ObservationAgent = {
  readonly agent_id: string;
  readonly rev: number;
  readonly suspended: boolean;
  readonly stage: Readonly<AgentStage> | null;
  readonly tool_sources: readonly Readonly<ToolSourceResult>[];
  readonly inherited_subagents: readonly Readonly<InheritedSubagent>[];
  readonly model_id?: string;
  readonly thinking_level?: string;
  readonly config_request_id?: string;
  readonly last_title?: string;
  readonly last_outcome?: "completed" | "failed" | "interrupted";
  readonly model?: Readonly<AgentModel>;
  readonly permission?: Readonly<AgentPermission>;
  readonly workspace?: Readonly<AgentWorkspace>;
  readonly last_completed?: Readonly<CompletedRun & { outcome: "completed"; ended_at: number }>;
  readonly last_call?: Readonly<LastCall> | null;
  readonly run_usage?: Readonly<UsageTotals> | null;
  readonly session_usage?: Readonly<UsageTotals> | null;
  readonly context_usage: ObservationAgentContextUsage | null;
} & (
  | {
      readonly status: "running";
      readonly run_id: string;
    }
  | {
      readonly status: "idle";
    }
);

type ObservationAgentContextUsage = Readonly<Required<Omit<ContextUsage, "reason">> & {
  reason: NonNullable<ContextUsage["reason"]> | null;
}>;

/** Committed directory row, shared with the agent observation stream. */
export interface ObservationSubagent {
  readonly agent_id: string;
  readonly name: string;
  readonly label: string | null;
  /** BL-30: the subagent's own name, fixed at dispatch. Absent or null before a name exists or on an older row; fall back to `label`. */
  readonly agent_name?: string | null;
  readonly status: "dispatched" | "idle" | "running";
  readonly run_id: string | null;
  readonly last_title: string | null;
  readonly last_outcome: string | null;
  readonly suspended: boolean;
  readonly parent_call_id: string;
  readonly started_at: number | null;
  readonly finished_at: number | null;
  readonly dispatch_run: Readonly<DispatchRun> | null;
  readonly first_round_started_at?: number | null;
  readonly first_round_finished_at?: number | null;
  readonly last_reason: string | null;
  readonly result_preview: string;
  readonly awaits_product?: boolean;
}

export interface ObservationSnapshot {
  readonly session_id: string;
  readonly agent_id?: string;
  /** Committed observation revision of the selected agent. */
  readonly rev: number;
  readonly lifecycle: "active" | "archived";
  readonly activity: "idle" | "running";
  readonly main_agent_id: string;
  readonly metadata?: Record<string, unknown>;
  readonly agents: readonly ObservationAgent[];
  readonly subagents: readonly ObservationSubagent[];
  readonly subagents_rev: number;
  readonly queued_inputs: readonly Record<string, unknown>[];
  readonly pending_blocks: readonly Record<string, unknown>[];
  readonly status_summary?: SessionStatusSummary;
}

export interface ObservationSubagentPage {
  readonly items: readonly ObservationSubagent[];
  readonly after: string | null;
}

export function subagentPageShape(value: unknown): value is ObservationSubagentPage {
  return isRecord(value) && Array.isArray(value["items"]) && value["items"].length <= 100
    && (value["after"] === null || nonBlank(value["after"]))
    && subagentChangesShape({ upsert: value["items"], remove: [] });
}

/** One committed timeline item. `item_id` and `rev` are the merge identity; the other declared fields are passed through. */
export interface ObservationItem {
  readonly item_id: string;
  /** The journal seq that last changed this item: only a higher value may replace the item in hand. */
  readonly rev: number;
  /** Stable position in the timeline for a persisted card. */
  readonly seq?: number;
  readonly idx?: number;
  readonly step?: number;
  readonly kind: string;
  readonly agent_id?: string;
  readonly run_id?: string;
  /** On a Run card, the committed timeline item that woke this Run. */
  readonly trigger_entry_key?: string;
  /** On an input card, the arrival number of the consumed inbox row. */
  readonly inbox_arrival?: number;
  readonly rewind_checkpoint_id?: string;
  readonly fork_checkpoint_id?: string;
  readonly failed_sources?: McpSourceFailure[];
  /** The preview item ids this formal item supersedes; absent when it supersedes none. */
  readonly replaces?: readonly string[];
  readonly [field: string]: unknown;
}

/** The opening screen of `POST /sessions/timeline/read`: snapshot, items and cursor are aligned to one commit position. */
export interface ObservationOpening {
  readonly snapshot: ObservationSnapshot;
  readonly subagents_after?: string | null;
  readonly items: readonly ObservationItem[];
  readonly complete_run_ids?: readonly string[];
  /** The cursor of the next older page; null when there is nothing older. */
  readonly before: string | null;
  readonly observation_cursor: string;
}

/** A later history page: only items older than everything already in hand, and where to continue. */
export interface ObservationHistoryPage {
  readonly items: readonly ObservationItem[];
  readonly before: string | null;
}

export interface ObservationHistoryReset {
  readonly reset: { readonly reason: "history_changed" };
}

/** The Run card and all committed items belonging to that Run. */
export interface ObservationRunDetail {
  readonly run: ObservationItem & { readonly kind: "run"; readonly run_id: string; readonly agent_id: string };
  readonly items: readonly ObservationItem[];
}

/** The data of an `update` frame: the snapshot replaces whole, items merge by `item_id` and `rev`. */
export interface ObservationUpdate {
  readonly snapshot?: ObservationSnapshot;
  readonly upsert_items?: readonly ObservationItem[];
  readonly subagent_changes?: {
    readonly upsert: readonly ObservationSubagent[];
    readonly remove: readonly string[];
  };
  readonly [field: string]: unknown;
}

/** One streaming preview entry. Its shape is declared by the engine; `item_id` is its identity. */
export interface ObservationPreview {
  readonly item_id: string;
  readonly [field: string]: unknown;
}

/** One SSE frame of `POST /sessions/updates/subscribe`, as the transport decoded it. */
export interface ObservationFrame {
  /** The SSE `event:` name. */
  readonly event: string;
  /** The parsed SSE `data:` JSON. */
  readonly data: unknown;
  /** The SSE `id:` line; on an `update` frame it is the cursor to save once the frame is applied. */
  readonly id?: string;
}

/** The observation state: one immutable value per applied step. Build it with `emptyObservation`. */
export interface ObservationState {
  readonly sessionId: string;
  readonly subagentsAfter?: string | null;
  /**
   * Increments on every `reset` and on every opening screen. A history page is only accepted while the epoch it
   * was requested in is still current, so a page requested before a rebuild cannot pollute the new screen.
   */
  readonly epoch: number;
  /** The session snapshot; absent until the first opening screen and after a `reset`. */
  readonly snapshot?: ObservationSnapshot;
  /** Committed items by `item_id`. */
  readonly items: ReadonlyMap<string, ObservationItem>;
  /** Run revisions whose full history was included in the opening page. */
  readonly openingRunRevisions?: ReadonlyMap<string, number>;
  /** Every preview item id superseded by a formal item currently in hand. */
  readonly replaced: ReadonlySet<string>;
  /** The cursor of the next older history page; null when there is nothing older; absent without a baseline. */
  readonly before?: string | null;
  /** The last confirmed cursor, saved only after a whole `update` was applied; absent until then. */
  readonly cursor?: string;
  /**
   * The current streaming preview document, folded from incremental events. Entries carry the engine's
   * declared item shape with `item_id` as identity; `rev` is the revision of the last folded operation.
   */
  readonly preview: { rev: number; items: Readonly<Record<string, ObservationPreview>> };
  /** True after `reset`, until the next opening screen rebuilds the timeline. */
  readonly reset?: { readonly reason: string };
}

export type ObservationReject =
  | "stale_page" // a history page from a previous screen
  | "no_baseline" // an update or preview arrived after `reset`, before the new opening screen
  | "superseded" // a `live` preview that a formal item in hand already replaces
  | "preview_gap" // an incremental `live` event that does not match the preview document in hand
  | "duplicate_event" // a `live` revision already covered by the preview
  | "unknown_event" // an event name the contract does not declare
  | "malformed"; // the frame does not have its declared shape

/** The result of one step. When `applied` is false `state` is the original object. */
export interface ObservationResult {
  readonly state: ObservationState;
  readonly applied: boolean;
  readonly reason?: ObservationReject;
}

/** An empty observation of one session: no baseline, no cursor, no previews. */
export function emptyObservation(sessionId: string): ObservationState {
  return { sessionId, epoch: 0, items: new Map(), replaced: new Set(), preview: { rev: 0, items: {} } };
}

/** The opening screen replaces everything: timeline, snapshot, cursor and previews all start from it. */
export function applyObservationOpening(state: ObservationState, opening: ObservationOpening): ObservationResult {
  const valid = openingShape(opening);
  if (!valid || opening.snapshot.session_id !== state.sessionId) return rejected(state, "malformed");
  const items = new Map<string, ObservationItem>();
  for (const item of opening.items) if (isNewer(items, item)) items.set(item.item_id, owned(item));
  const openingRunRevisions = new Map<string, number>();
  for (const id of opening.complete_run_ids ?? []) {
    const run = items.get(id);
    if (run?.kind !== "run" || run.run_id !== id
      || run.agent_id !== (opening.snapshot.agent_id ?? opening.snapshot.main_agent_id)
      || !["completed", "failed", "interrupted"].includes(String(run.outcome))) {
      return rejected(state, "malformed");
    }
    openingRunRevisions.set(id, run.rev);
  }
  return {
    state: {
      sessionId: state.sessionId,
      epoch: state.epoch + 1,
      snapshot: opening.snapshot,
      subagentsAfter: opening.subagents_after,
      items,
      openingRunRevisions,
      replaced: replacedSet(items.values()),
      before: opening.before,
      cursor: opening.observation_cursor,
      preview: { rev: 0, items: {} },
    },
    applied: true,
  };
}

/**
 * Merge one older history page. `epoch` is the value of `state.epoch` when the page was requested: a page that
 * returns after a `reset` or a new opening screen belongs to the previous screen and is discarded.
 */
export function applyObservationHistoryPage(
  state: ObservationState,
  page: ObservationHistoryPage,
  epoch: number,
): ObservationResult {
  // A page can only be in flight while an older page was announced; `null` means there is nothing older.
  if (epoch !== state.epoch || state.reset || state.before === undefined || state.before === null) {
    return rejected(state, "stale_page");
  }
  if (!pageShape(page)) return rejected(state, "malformed");
  // Everything in the page is older than everything in hand: new items go to the front, in page order.
  const entries = new Map<string, ObservationItem>();
  for (const item of page.items) {
    if (isNewer(entries, item) && !state.items.has(item.item_id)) entries.set(item.item_id, owned(item));
  }
  let items = state.items;
  if (entries.size) items = new Map([...entries, ...state.items]);
  const replaced = items === state.items ? state.replaced : replacedSet(items.values());
  return { state: { ...state, items, replaced, before: page.before }, applied: true };
}

/** Apply one SSE frame of the subscription. Nothing is applied before there is an opening screen. */
export function applyObservationFrame(state: ObservationState, frame: ObservationFrame): ObservationResult {
  if (!isRecord(frame)) return rejected(state, "malformed");
  switch (frame.event) {
    case "reset": {
      const data = frame.data;
      if (!isRecord(data) || !nonBlank(data["reason"])) return rejected(state, "malformed");
      return {
        state: {
          sessionId: state.sessionId,
          epoch: state.epoch + 1,
          items: new Map(),
          replaced: new Set(),
          preview: { rev: 0, items: {} },
          reset: { reason: data["reason"] },
        },
        applied: true,
      };
    }
    case "update": {
      // No baseline: the frames between `reset` and the rebuilt opening screen describe a screen that is gone.
      if (state.reset || !state.snapshot) return rejected(state, "no_baseline");
      const data = frame.data;
      if (!isRecord(data)) return rejected(state, "malformed");
      const incomingSnapshot = data["snapshot"];
      const upserts = data["upsert_items"];
      if (incomingSnapshot === undefined && upserts === undefined) return rejected(state, "malformed");
      if (incomingSnapshot !== undefined && (!snapshotShape(incomingSnapshot) || incomingSnapshot.session_id !== state.sessionId
        || incomingSnapshot.agent_id !== state.snapshot.agent_id || incomingSnapshot.main_agent_id !== state.snapshot.main_agent_id)) {
        return rejected(state, "malformed");
      }
      let snapshot = incomingSnapshot;
      const directory = data["subagent_changes"];
      if (directory !== undefined) {
        if (!snapshot || snapshot.subagents.length !== 0
          || snapshot.agent_id !== snapshot.main_agent_id || !subagentChangesShape(directory)) {
          return rejected(state, "malformed");
        }
        const previous = state.snapshot;
        if (snapshot.rev <= previous.rev) return rejected(state, "superseded");
        const rows = new Map(previous.subagents.map(row => [row.agent_id, row]));
        for (const id of directory.remove) rows.delete(id);
        for (const row of directory.upsert) rows.set(row.agent_id, owned(row));
        snapshot = { ...snapshot, subagents: [...rows.values()].sort((a, b) =>
          a.agent_id < b.agent_id ? -1 : a.agent_id > b.agent_id ? 1 : 0) };
      }
      const incoming: ObservationItem[] = [];
      if (upserts !== undefined) {
        if (!Array.isArray(upserts)) return rejected(state, "malformed");
        for (const item of upserts) {
          if (!itemShape(item)) return rejected(state, "malformed");
          incoming.push(item);
        }
      }
      // The whole frame applies or nothing does: a malformed item never leaves a half-applied snapshot behind.
      // Copy on first change so an update that only carries a snapshot keeps the items map as is.
      let items: Map<string, ObservationItem> | undefined;
      for (const item of incoming) {
        const target = items ?? state.items;
        if (!isNewer(target, item)) continue;
        (items ??= new Map(state.items)).set(item.item_id, owned(item));
      }
      const merged = items ?? state.items;
      const replaced = items ? replacedSet(items.values()) : state.replaced;
      const cursor = nonBlank(frame.id) ? frame.id : state.cursor;
      return {
        state: { ...state, ...(snapshot === undefined ? {} : { snapshot }), items: merged, replaced, cursor },
        applied: true,
      };
    }
    case "live_snapshot": {
      if (state.reset || !state.snapshot) return rejected(state, "no_baseline");
      const data = frame.data;
      if (!isRecord(data) || !Array.isArray(data["items"])) return rejected(state, "malformed");
      // The snapshot replaces the preview document whole. Its entries arrive in the full
      // item shape (`item_id` identity); the folded document keeps them keyed by identity.
      const items: Record<string, ObservationPreview> = {};
      for (const item of data["items"]) {
        if (!isRecord(item) || !nonBlank(item["item_id"]) || !nonBlank(item["agent_id"]) || !nonBlank(item["kind"])) {
          return rejected(state, "malformed");
        }
        const { item_id, agent_id, ...rest } = item as Record<string, unknown> & { item_id: string };
        items[item_id] = owned({ key: item_id, item_id, agent_id, ...rest } as unknown as ObservationPreview);
      }
      return { state: { ...state, preview: { rev: snapshotRev(state.preview), items } }, applied: true };
    }
    case "live": {
      if (state.reset || !state.snapshot) return rejected(state, "no_baseline");
      // The frame is one incremental operation; the applier validates the revision chain and
      // every append offset, so a wrong or missing increment is rejected instead of folded.
      const event = frame.data;
      if (!isRecord(event) || !nonBlank(event["agent_id"]) || !isCount(event["rev"]) || event["rev"] < 1) {
        return rejected(state, "malformed");
      }
      const wireEvent = toLiveEvent(event);
      if (!wireEvent) return rejected(state, "malformed");
      // A preview that a formal item already superseded is dropped: the same rule as at display time.
      const supersededKey = wireEvent.op === "put" ? wireEvent.item?.["key"]
        : wireEvent.op === "append" || wireEvent.op === "patch" ? wireEvent.key : undefined;
      if (typeof supersededKey === "string" && state.replaced.has(supersededKey)) return rejected(state, "superseded");
      if (wireEvent.rev <= state.preview.rev) return rejected(state, "duplicate_event");
      if ((wireEvent.op === "append" || wireEvent.op === "patch") &&
        !Object.hasOwn(state.preview.items, wireEvent.key)) return rejected(state, "preview_gap");
      // The applier works on the engine's item shape; observation's entries are the same objects
      // with `item_id` as the key spelling, so the document crosses as one structural value.
      const result = applyLiveOp(state.preview as unknown as LiveDocument, wireEvent);
      if (!result.applied) {
        if (wireEvent.op === "append") return rejected(state, "preview_gap");
        return rejected(state, "malformed");
      }
      return { state: { ...state, preview: result.doc as unknown as ObservationState["preview"] }, applied: true };
    }
    case "live_remove": {
      if (state.reset || !state.snapshot) return rejected(state, "no_baseline");
      const data = frame.data;
      if (!isRecord(data) || !Array.isArray(data["item_ids"]) || !data["item_ids"].every(nonBlank)) return rejected(state, "malformed");
      // Removals carry no revision on the wire; they fold as a revision-neutral operation.
      const items: Record<string, ObservationPreview> = { ...state.preview.items };
      for (const id of data["item_ids"] as string[]) delete items[id];
      return { state: { ...state, preview: { ...state.preview, items } }, applied: true };
    }
    default:
      return rejected(state, "unknown_event");
  }
}

/** The request for the next older history page; undefined when there is no older page to read or no baseline. */
export function observationHistoryRequest(
  state: ObservationState,
): { readonly session_id: string; readonly before: string; readonly epoch: number } | undefined {
  const before = state.before;
  if (state.reset || before === undefined || before === null) return undefined;
  return { session_id: state.sessionId, before, epoch: state.epoch };
}

/** The committed timeline in display order. */
export function observationTimeline(state: ObservationState): readonly ObservationItem[] {
  return [...state.items.values()];
}

/** The previews to show: the streaming entries no formal item in hand supersedes, folded from the incremental events. */
export function observationPreviews(state: ObservationState): readonly ObservationPreview[] {
  // The folded document indexes entries by `key` (the applier's identity spelling); the public
  // preview shape carries `item_id` only, so the internal spelling never leaks out.
  const items = Object.entries(state.preview.items).map(([id, item]) => {
    const { key: _key, ...rest } = item as Record<string, unknown>;
    return { ...rest, item_id: item["item_id"] ?? id } as ObservationPreview;
  });
  if (state.replaced.size === 0) return items;
  return items.filter((item) => !state.replaced.has(item.item_id));
}

/** The cursor to pass to the subscription on the next connection: the last one a whole `update` confirmed. */
export function observationCursor(state: ObservationState): string | undefined {
  return state.reset ? undefined : state.cursor;
}

function rejected(state: ObservationState, reason: ObservationReject): ObservationResult {
  return { state, applied: false, reason };
}

/**
 * A shallow copy of an item or preview, so the caller mutating the object it handed over never rewrites the
 * committed timeline or the preview document in hand (the same guarantee `applyLiveOp` gives for live entries).
 * Nested values are shared: the contract's items are treated as immutable once published.
 */
function owned<T extends object>(value: T): T {
  return { ...value };
}

/** A formal item merges only when it is new, or its `rev` is higher than the one in hand. */
function isNewer(items: ReadonlyMap<string, ObservationItem>, item: ObservationItem): boolean {
  const current = items.get(item.item_id);
  return current === undefined || item.rev > current.rev;
}

function replacedSet(items: Iterable<ObservationItem>): ReadonlySet<string> {
  const replaced = new Set<string>();
  for (const item of items) for (const id of item.replaces ?? []) replaced.add(id);
  return replaced;
}

export function openingShape(value: unknown): value is ObservationOpening {
  return isRecord(value)
    && snapshotShape(value["snapshot"])
    && itemsShape(value["items"])
    && (value["complete_run_ids"] === undefined || (Array.isArray(value["complete_run_ids"])
      && value["complete_run_ids"].length <= 100 && value["complete_run_ids"].every(nonBlank)
      && new Set(value["complete_run_ids"]).size === value["complete_run_ids"].length))
    && beforeShape(value["before"])
    && (value["subagents_after"] === undefined || beforeShape(value["subagents_after"]))
    && nonBlank(value["observation_cursor"]);
}

export function pageShape(value: unknown): value is ObservationHistoryPage {
  return isRecord(value) && itemsShape(value["items"]) && beforeShape(value["before"]);
}

export function historyResetShape(value: unknown): value is ObservationHistoryReset {
  return isRecord(value) && Object.keys(value).length === 1
    && isRecord(value.reset) && Object.keys(value.reset).length === 1
    && value.reset.reason === "history_changed";
}

export function runDetailShape(value: unknown, runId: string): value is ObservationRunDetail {
  if (!isRecord(value) || Object.keys(value).length !== 2) return false;
  const { run, items } = value;
  return itemShape(run) && run.kind === "run" && run.run_id === runId && nonBlank(run.agent_id)
    && itemsShape(items) && items.every(item => item.run_id === runId && item.agent_id === run.agent_id);
}

function beforeShape(value: unknown): boolean {
  return value === null || nonBlank(value);
}

function itemsShape(value: unknown): value is ObservationItem[] {
  return Array.isArray(value) && value.every(itemShape);
}

/** The declared identity of a formal item: `item_id`, `rev` (a positive integer) and `kind`. */
function itemShape(value: unknown): value is ObservationItem {
  return isRecord(value) && nonBlank(value["item_id"]) && positiveInteger(value["rev"]) && nonBlank(value["kind"])
    && (value["seq"] === undefined || positiveInteger(value["seq"]))
    && (value["idx"] === undefined || nonnegativeInteger(value["idx"]))
    && (value["step"] === undefined || nonnegativeInteger(value["step"]))
    && (value["trigger_entry_key"] === undefined || (value["kind"] === "run" && nonBlank(value["trigger_entry_key"])))
    && (value["inbox_arrival"] === undefined || (value["kind"] === "input" && positiveInteger(value["inbox_arrival"])))
    && ((value["kind"] !== "tools.resolved" && value["failed_sources"] === undefined)
      || (Array.isArray(value["failed_sources"]) && value["failed_sources"].length > 0
        && value["failed_sources"].every(source => isRecord(source) && Object.keys(source).length === 2 && nonBlank(source["name"]) && nonBlank(source["reason"]))))
    && (value["replaces"] === undefined || (Array.isArray(value["replaces"]) && value["replaces"].every(nonBlank)));
}

function snapshotShape(value: unknown): value is ObservationSnapshot {
  if (!isRecord(value) || !nonBlank(value["session_id"]) || !nonBlank(value["main_agent_id"])
    || !nonnegativeInteger(value["rev"])
    || !(value["lifecycle"] === "active" || value["lifecycle"] === "archived")
    || !(value["activity"] === "idle" || value["activity"] === "running")
    || !Array.isArray(value["agents"]) || !Array.isArray(value["subagents"])
    || !nonnegativeInteger(value["subagents_rev"])
    || !Array.isArray(value["queued_inputs"]) || !Array.isArray(value["pending_blocks"])) {
    return false;
  }
  if (value["agent_id"] !== undefined && (!nonBlank(value["agent_id"])
    || value["agents"].length !== 1 || !isRecord(value["agents"][0])
    || value["agents"][0]["agent_id"] !== value["agent_id"])) return false;
  if (value["status_summary"] !== undefined && (
    value["agent_id"] !== value["main_agent_id"]
    || !statusSummaryShape(value["status_summary"], value["rev"])
  )) return false;
  // The schema's `agent` rule: a running agent must name its open Run; an idle agent omits `run_id`.
  return value["agents"].every((agent) => isRecord(agent) && nonBlank(agent["agent_id"])
    && nonnegativeInteger(agent["rev"]) && typeof agent["suspended"] === "boolean" && agentStageShape(agent["stage"])
    && (agent["last_title"] === undefined || typeof agent["last_title"] === "string")
    && Array.isArray(agent["tool_sources"]) && agent["tool_sources"].every(toolSourceShape)
    && Array.isArray(agent["inherited_subagents"]) && agent["inherited_subagents"].every(inheritedSubagentShape)
    && (agent["status"] === "idle" || agent["status"] === "running")
    && (agent["status"] === "running" ? nonBlank(agent["run_id"]) : agent["run_id"] === undefined)
    && usageShape(agent["run_usage"]) && usageShape(agent["session_usage"])
    && contextUsageShape(agent["context_usage"])
    // CF-23 / PM-25 / PM-26 / PM-28: the effective model and permission summaries are passed
    // through as the engine declared them, so their shape is checked, never normalised.
    && (agent["model"] === undefined || observedModelShape(agent["model"]))
    && (agent["permission"] === undefined || observedPermissionShape(agent["permission"])));
}

/** `observedModel` of observation.schema.json: `id` is null for an automatic selection. */
function observedModelShape(value: unknown): value is ObservationAgent["model"] {
  if (!isRecord(value)) return false;
  const keys = Object.keys(value);
  return keys.every(key => key === "id" || key === "name" || key === "provider" || key === "thinking_level")
    && (value["id"] === null || typeof value["id"] === "string")
    && typeof value["name"] === "string" && typeof value["provider"] === "string"
    && (value["thinking_level"] === undefined || typeof value["thinking_level"] === "string");
}

/** `observedPermission` of observation.schema.json: a preset reference or a product label, both possibly null. */
function observedPermissionShape(value: unknown): value is ObservationAgent["permission"] {
  if (!isRecord(value)) return false;
  const keys = Object.keys(value);
  return keys.every(key => key === "preset" || key === "name" || key === "presence" || key === "attitude")
    && (value["preset"] === null || typeof value["preset"] === "string")
    && (value["name"] === null || typeof value["name"] === "string")
    && (value["presence"] === "attended" || value["presence"] === "unattended")
    && (value["attitude"] === "cautious" || value["attitude"] === "proceed" || value["attitude"] === "ai_review");
}

function subagentChangesShape(value: unknown): value is NonNullable<ObservationUpdate["subagent_changes"]> {
  if (!isRecord(value) || !Array.isArray(value["upsert"]) || !Array.isArray(value["remove"])) return false;
  const identities = new Set<string>();
  const takeIdentity = (id: unknown): boolean => {
    if (!nonBlank(id) || identities.has(id)) return false;
    identities.add(id);
    return true;
  };
  return value["remove"].every(takeIdentity) && value["upsert"].every(row =>
    isRecord(row) && takeIdentity(row["agent_id"]) && nonBlank(row["name"])
    && (row["status"] === "running" || row["status"] === "idle" || row["status"] === "dispatched")
    && typeof row["suspended"] === "boolean" && typeof row["result_preview"] === "string"
    // BL-30: optional; a string or null, never another type.
    && (row["agent_name"] === undefined || row["agent_name"] === null || typeof row["agent_name"] === "string"));
}

function statusSummaryShape(value: unknown, revision: number): boolean {
  if (!isRecord(value) || value["rev"] !== revision || typeof value["working"] !== "boolean"
    || !nonnegativeInteger(value["agent_rev"]) || value["agent_rev"] > revision) return false;
  const outcome = value["last_outcome"];
  const activityAt = value["last_activity_at"];
  const completed = value["last_completed"];
  const attention = value["attention"];
  return (outcome === null || outcome === "completed" || outcome === "failed" || outcome === "interrupted")
    && (activityAt === null || (typeof activityAt === "number" && Number.isFinite(activityAt)))
    && (completed === null || (isRecord(completed) && nonBlank(completed["run_id"])
      && completed["outcome"] === "completed" && typeof completed["ended_at"] === "number"
      && Number.isFinite(completed["ended_at"])))
    && Array.isArray(attention) && attention.every(item => isRecord(item)
      && nonBlank(item["agent_id"]) && nonBlank(item["block_id"])
      && (item["kind"] === "approval" || item["kind"] === "question"));
}

function agentStageShape(value: unknown): boolean {
  return value === null || (isRecord(value) && value["kind"] === "tool"
    && Array.isArray(value["call_ids"]) && value["call_ids"].length > 0 && value["call_ids"].every(nonBlank));
}

function toolSourceShape(value: unknown): boolean {
  return isRecord(value) && nonBlank(value["name"]) && nonBlank(value["kind"])
    && (value["status"] === "ok" || value["status"] === "failed")
    && typeof value["reason"] === "string" && nonnegativeInteger(value["tool_count"]);
}

function inheritedSubagentShape(value: unknown): boolean {
  return isRecord(value) && nonBlank(value["source_session_id"]) && nonBlank(value["agent_id"])
    && nonBlank(value["name"]) && typeof value["task_title"] === "string";
}

function usageShape(value: unknown): boolean {
  if (value == null) return true;
  if (!isRecord(value)) return false;
  const rate = value["cache_hit_rate"];
  return (rate === null || (typeof rate === "number" && rate >= 0 && rate <= 1))
    && ["prompt_tokens", "completion_tokens", "cached_tokens"].every(key =>
      value[key] === null || nonnegativeInteger(value[key]));
}

function contextUsageShape(value: unknown): value is ObservationAgentContextUsage | null {
  if (value === null) return true;
  if (!isRecord(value) || !positiveInteger(value["window"]) || !nonnegativeInteger(value["compact_at"])) {
    return false;
  }
  const { used, basis, complete, reason } = value;
  if (used === null) {
    return basis === "estimate" && complete === false && reason === "projection_unavailable";
  }
  return nonnegativeInteger(used) && reason === null
    && (basis === "usage" ? complete === true : basis === "estimate" && typeof complete === "boolean");
}

/** The wire `live` frame's op member re-shaped into the applier's `LiveEvent`. */
function toLiveEvent(event: Record<string, unknown>): LiveEvent | undefined {
  const rev = event["rev"] as number;
  const op = event["op"];
  if (!isRecord(op)) return undefined;
  const put = op["put"];
  if (isRecord(put)) {
    const item = put["item"];
    if (!isRecord(item) || !nonBlank(item["item_id"]) || !nonBlank(item["kind"])
      || typeof item["run_id"] !== "string" || !isCount(item["step"])
      || typeof item["started_at"] !== "number" || !Number.isFinite(item["started_at"])) return undefined;
    return { rev, op: "put", item: { ...item, key: item["item_id"] } } as unknown as LiveEvent;
  }
  const append = op["append"];
  if (isRecord(append)) {
    const { key, field, offset, text, stats } = append;
    if (!nonBlank(key) || (field !== "text" && field !== "arguments") || !isCount(offset) || typeof text !== "string") {
      return undefined;
    }
    return { rev, op: "append", key, field, offset, text, stats } as unknown as LiveEvent;
  }
  const patch = op["patch"];
  if (isRecord(patch) && nonBlank(patch["key"]) && isRecord(patch["set"])) {
    const set = patch["set"];
    // The scalar fields a patch may carry: `ended_at` (thinking), `remaining_s`
    // (model_retry_wait), `percent` and `label` (tool_progress, SV-13).
    if (Object.entries(set).some(([key, value]) => {
      if (key === "ended_at") return typeof value !== "number" || !Number.isFinite(value);
      if (key === "remaining_s") return !isCount(value);
      if (key === "percent") return !isCount(value) || value > 100;
      if (key === "label") return typeof value !== "string";
      return true;
    })) return undefined;
    return { rev, op: "patch", key: patch["key"], set };
  }
  return undefined;
}

/** The revision to keep for a rebuilt snapshot: never below what the connection already folded. */
function snapshotRev(prior: ObservationState["preview"]): number {
  return isCount(prior.rev) ? prior.rev : 0;
}

function isCount(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function nonBlank(value: unknown): value is string {
  return typeof value === "string" && /\S/.test(value);
}

function positiveInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 1;
}

function nonnegativeInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
