/** Public timeline facts → ordered, layout-independent conversation entries. */
import type { ConversationEntry, RunEntry } from "./entries.js";
import { pendingUserNodes, type PendingInboxRow } from "./pendingUser.js";
export type { ConversationEntry, RunEntry } from "./entries.js";
export { projectInboxItem, pendingUserNodes, type PendingInboxRow } from "./pendingUser.js";
export { inboxNodeKey } from "./nodeKeys.js";
import { parseStopReason } from "./stopReason.js";
import { inboxNodeKey } from "./nodeKeys.js";
import type { ToolCardPayload, InboxMessageCardPayload, EngineReminder, LiveDocument, LiveItem, TimelineItem, TimelinePage, TimelineRun as SdkTimelineRun, TimelineRunGroup } from "@anywhere-x/engine-sdk";
import type { ObservationItem } from "@anywhere-x/engine-sdk/browser";

/** Scope covered by the product read-boundary declaration; not written into engine docs, nor inferred from item content. */
export type TimelineReadOrigin =
  | { kind: "summary"; replaceTimeline?: true }
  | { kind: "incremental" }
  | { kind: "detail"; runId: string; runRev: number };

const LIVE_NOTICE_KINDS = ["model_retry_wait", "mcp_prepare", "compaction"] as const;
const liveNoticeKinds: ReadonlySet<LiveItem["kind"]> = new Set(LIVE_NOTICE_KINDS);
export type LiveNotice = Extract<LiveItem, { kind: typeof LIVE_NOTICE_KINDS[number] }>;
type ModelThinkingItem = Extract<LiveItem, { kind: "model_attempt" | "thinking" }>;

/** The live tool name must use the same canonical spelling as the persisted timeline. */
function canonicalToolName(name: string): string {
  return name.toLowerCase() === "applypatch" ? "apply_patch" : name;
}

function modelThinkingKey(item: ModelThinkingItem): string {
  return `model-thinking:${item.run_id}:${item.step}:${item.attempt}`;
}

/** Match the committed model-call card order using the declared preview kinds (CVD-02). */
function liveModelOrder(kind: ConversationEntry["kind"]): number {
  if (kind === "thinking") return 0;
  if (kind === "answer") return 1;
  return 2; // Tool calls retain their relative order.
}

/** Translate exact built-in identifiers once; a renderer never has to inspect protocol payloads. */
const subagentTools = new Set(["dispatchsubagent", "sendparentmessage", "sendsubagentmessage"]);
export function isWaitToolName(name: string): boolean { return name.toLowerCase() === "waitmailbox"; }
function toolInteraction(name: string, approval?: Record<string, unknown>): Pick<ConversationEntry, "interaction"> {
  if (approval?.reviewer === "ai") return { interaction: "aiReview" };
  if (isWaitToolName(name)) return { interaction: "wait" };
  return subagentTools.has(name.toLowerCase()) ? { interaction: "subagent" } : {};
}

/** Whether the tool is already terminal. Any non-null engine outcome is terminal. */
function toolTerminal(payload: Record<string, unknown>): boolean {
  const outcome = payload.outcome;
  return typeof outcome === "string" && outcome.length > 0;
}

/** Thinking duration: from the first token to the start of the body (or to the end of this call when there is no body). */
function reasoningMs(timing: unknown): number | null {
  const { first_token_ms: first, text_first_ms: text, duration_ms: total } =
    (timing ?? {}) as { first_token_ms?: number | null; text_first_ms?: number | null; duration_ms?: number | null };
  const end = typeof text === "number" ? text : total;
  if (typeof first !== "number" || typeof end !== "number") return null;
  return Math.max(0, Math.round(end - first));
}

/** The item's `replaces` (already promoted to item level when read from the engine; `[]` when absent). */
function replacesOf(entry: TimelineItem): string[] {
  return Array.isArray(entry.replaces) ? entry.replaces : [];
}

/** Message metadata is an opaque JSON object; neither content nor nested message fields supply it. */
function metadataOf(payload: Record<string, unknown>): { metadata: Record<string, unknown> } | Record<string, never> {
  const metadata = payload.metadata;
  return metadata !== null && typeof metadata === "object" && !Array.isArray(metadata)
    ? { metadata: metadata as Record<string, unknown> }
    : {};
}

/** Trigger inputs can be displayed outside their run block. Use the declared trigger or owning run. */
export function findRewindCheckpoint(nodes: readonly ConversationEntry[], entryKey: string) {
  const source = nodes.find(node => node.kind === "userMessage" && node.key === entryKey && node.unread !== true);
  if (!source || typeof source.requestId !== "string") return undefined;
  const run = nodes.find((node): node is RunEntry => {
    if (node.kind !== "run") return false;
    const candidate = node as RunEntry;
    return candidate.triggerEntryKey === entryKey;
  });
  if (!run?.rewindCheckpointId) return undefined;
  return {
    checkpointId: run.rewindCheckpointId,
    requestId: source.requestId,
    rewindToSeq: run.rewindToSeq,
    metadata: source.metadata as Record<string, unknown> | undefined,
  };
}

/** Locate an already-saved edit by the checkpoint coordinate it recorded. */
export function findSavedRewindCheckpoint(
  nodes: readonly ConversationEntry[], requestId: string, rewindToSeq: number | undefined,
) {
  if (rewindToSeq === undefined) return undefined;
  for (const node of nodes) {
    const run = node as RunEntry;
    if (node.kind !== "run" || run.rewindToSeq !== rewindToSeq || !run.triggerEntryKey) continue;
    const boundary = findRewindCheckpoint(nodes, run.triggerEntryKey);
    if (boundary?.requestId === requestId) return boundary;
  }
  return undefined;
}

/** One engine item → zero or one conversation entry. The node carries `replaces` (the skeleton hands the row over by it). */
export function toItem(entry: TimelineItem): ConversationEntry | null {
  const base = {
    key: entry.entry_key,
    sourceEntryKey: entry.entry_key,
    rev: entry.rev,
    seq: entry.seq,
    idx: entry.idx,
    // `step`: which model call this is. A live item and a timeline item are recognized as the same card via `(run_id, step)`.
    ...(typeof entry.step === "number" ? { step: entry.step } : {}),
    ...(entry.run_id ? { runKey: entry.run_id } : {}),
    replaces: replacesOf(entry),
  };

  switch (entry.kind) {
    case "run": {
      const payload = entry.payload as {
        title?: string | null;
        trigger?: { kind: string; request_id?: string };
        trigger_entry_key?: string;
        started_at?: number;
        usage?: RunEntry["usage"];
        outcome?: string;
        ended_at?: number;
        rewind_to_seq?: number | null;
        fork_to_seq?: number | null;
        rewind_checkpoint_id?: string;
        fork_checkpoint_id?: string;
        /** Stop reason (engine R-05: all outcomes are unique, {kind, text}). */
        stop_reason?: { kind?: string; text?: string } | null;
      };
      const ended = typeof payload.outcome === "string" && payload.outcome.length > 0;
      const stopReason = parseStopReason(payload as Record<string, unknown>);
      const run: RunEntry = {
        kind: "run",
        key: entry.entry_key,
        sourceEntryKey: entry.entry_key,
        runId: entry.run_id ?? entry.entry_key,
        rev: entry.rev,
        terminal: ended,
        ...(payload.outcome === "completed" && stopReason?.kind === "compaction_done" ? { compactionOnly: true } : {}),
        seq: entry.seq,
        idx: entry.idx,
        ...(payload.title ? { title: payload.title } : {}),
        ...(typeof payload.started_at === "number" ? { startedAt: payload.started_at } : {}),
        ...(payload.trigger
          ? { trigger: { kind: payload.trigger.kind, ...(payload.trigger.request_id ? { requestId: payload.trigger.request_id } : {}) } }
          : {}),
        ...(typeof payload.trigger_entry_key === "string" && payload.trigger_entry_key
          ? { triggerEntryKey: payload.trigger_entry_key }
          : {}),
        ...(ended
          ? {
              outcome: payload.outcome,
              ...(payload.usage ? { usage: payload.usage } : {}),
              ...(typeof payload.ended_at === "number" ? { endedAt: payload.ended_at } : {}),
              ...(typeof payload.rewind_to_seq === "number" ? { rewindToSeq: payload.rewind_to_seq } : {}),
              ...(typeof payload.fork_to_seq === "number" ? { forkToSeq: payload.fork_to_seq } : {}),
              ...(typeof payload.rewind_checkpoint_id === "string" && payload.rewind_checkpoint_id ? { rewindCheckpointId: payload.rewind_checkpoint_id } : {}),
              ...(typeof payload.fork_checkpoint_id === "string" && payload.fork_checkpoint_id ? { forkCheckpointId: payload.fork_checkpoint_id } : {}),
              ...(stopReason ? { stopReason } : {}),
            }
          : {}),
        // A finished run inside a page yields only an input card + answer card (SV-02): the process has not been fetched yet, so mark it summary
        loadState: ended ? "summary" : "loading",
      };
      return run;
    }

    case "input.received": {
      // User message: the body lives in `messages` (the engine does not provide text separately)
      // Real shape: messages: [{ role, content, attachments, ... }]
      const messages = entry.payload.messages;
      const text = Array.isArray(messages)
        ? messages
            .map((m) => (typeof m === "string" ? m : String((m as { content?: string }).content ?? "")))
            .join("")
        : "";
      const attachments = Array.isArray(messages)
        ? messages.flatMap((m) => (typeof m === "object" && m ? ((m as { attachments?: unknown[] }).attachments ?? []) : []))
        : [];
      const requestId = typeof entry.payload.request_id === "string"
        ? entry.payload.request_id
        : "";
      // Server receipt instant preserved by the engine through intake. Historical missing/zero
      // values stay unknown; no consumption-time or browser-clock fallback is allowed.
      const firstMessage = Array.isArray(messages) ? messages[0] : undefined;
      const rawSentAt = typeof firstMessage === "object" && firstMessage
        ? (firstMessage as { timestamp?: unknown }).timestamp
        : undefined;
      const sentAt = typeof rawSentAt === "number" && Number.isFinite(rawSentAt) && rawSentAt > 0
        && !Number.isNaN(new Date(rawSentAt * 1000).getTime()) ? rawSentAt : undefined;
      return {
        ...base,
        ...(typeof entry.payload.inbox_arrival === "number"
          ? { replaces: [...base.replaces, inboxNodeKey(entry.payload.inbox_arrival)] } : {}),
        kind: "userMessage",
        text,
        compactionIntent: entry.payload.compaction_intent === true,
        ...metadataOf(entry.payload),
        ...(attachments.length ? { attachments: attachments as never } : {}),
        ...(requestId ? { requestId } : {}),
        ...(sentAt !== undefined ? { sentAt } : {}),
      };
    }

    case "model.call.content": {
      const timing = entry.payload.timing as { first_token_ms?: number; text_first_ms?: number } | undefined;
      return {
        ...base,
        kind: "answer",
        text: String(entry.payload.content ?? entry.payload.text ?? ""),
        streaming: false,
        ...((entry.payload.stopped_by === "user" || entry.payload.stopped_by === "parent") ? { stoppedBy: entry.payload.stopped_by } : {}),
        ...(timing
          ? {
              timing: {
                ...(typeof timing.first_token_ms === "number" ? { firstTokenMs: timing.first_token_ms } : {}),
                ...(typeof timing.text_first_ms === "number" ? { textFirstMs: timing.text_first_ms } : {}),
              },
            }
          : {}),
      };
    }

    case "model.call.reasoning": {
      // The engine's thinking body lives in `reasoning`; a thought without a body is not content and yields no node
      const text = String(entry.payload.reasoning ?? "");
      if (!text.trim()) return null;
      const durationMs = reasoningMs(entry.payload.timing);
      return {
        ...base,
        kind: "thinking",
        text,
        ...((entry.payload.stopped_by === "user" || entry.payload.stopped_by === "parent") ? { stoppedBy: entry.payload.stopped_by } : {}),
        ...(durationMs !== null ? { durationMs } : {}),
      };
    }

    // One tool call has exactly one card (`tool:{call_id}`): the model handing over the call, dispatch, end, approval and waiting
    // all land on this card, and `kind` is whatever the last line writing it said.
    case "model.call.tool_call":
    case "tool.dispatched":
    case "tool.ended":
    case "approval.started":
    case "approval.ended":
    case "wait.started":
    case "wait.ended": {
      const payload = entry.payload as {
        call_id?: string;
        name?: string;
        title?: string;
        arguments?: Record<string, unknown>;
        outcome?: string;
        error?: import("@anywhere-x/engine-sdk").ToolFailure;
        message?: Record<string, unknown>;
        file_change?: ToolCardPayload["file_change"];
        file_changes?: ToolCardPayload["file_changes"];
        approval_request?: Record<string, unknown>;
        approval_result?: Record<string, unknown>;
        wait_request?: Record<string, unknown>;
        wait_result?: Record<string, unknown>;
        background_process?: Record<string, unknown>;
        child_agent_id?: string;
        /** Workspace fact the engine declares with tool.ended when switching/setting the working space succeeds (DV-08). */
        workspaces?: { current_workspace_id?: string; list?: Array<{ id?: string; cwd?: string }> };
      };
      const terminal = toolTerminal(entry.payload);
      // Historical entries retain the original spelling; keep their IDs and facts intact.
      const toolName = canonicalToolName(String(payload.name ?? "tool"));
      const title = payload.title?.trim();
      return {
        ...base,
        kind: "toolCall",
        ...toolInteraction(toolName, payload.approval_request),
        terminal,
        ...(payload.call_id ? { callId: payload.call_id } : {}),
        name: toolName,
        ...(title ? { title } : {}),
        arguments: payload.arguments ?? {},
        // Terminal states keep rejection/interruption; other non-null outcomes keep the
        // forward-readable "already wrapped up" semantics.
        // `approval_request` present with no matching `approval_result` means waiting for approval
        // (SV-06: the product takes block_id from the card to answer); waiting works the same way.
        // Looking only at outcome would count a card under approval as dispatched and the
        // approve/reject buttons would never appear.
        status: terminal
          ? (["failed", "denied", "interrupted"].includes(payload.outcome ?? "") ? payload.outcome : "completed")
          : payload.approval_request && !payload.approval_result
            ? "awaitingApproval"
            : payload.wait_request && !payload.wait_result
              ? "awaitingInput"
              : "dispatched",
        // The engine's message dictionary is `{role, content, timestamp, metadata}` — the result text is in
        // `message.content` (not `text`); reading the wrong field shows up as "tool card has inputs but no result".
        ...(typeof payload.message?.content === "string" && payload.message.content
          ? { result: payload.message.content }
          : {}),
        ...(typeof payload.message?.execution_time_ms === "number"
          ? { executionTimeMs: payload.message.execution_time_ms } : {}),
        ...(Array.isArray(payload.message?.attachments) ? { attachments: payload.message.attachments } : {}),
        ...(Array.isArray(payload.message?.system_reminders)
          ? { systemReminders: payload.message.system_reminders as EngineReminder[] } : {}),
        ...(payload.error ? { error: payload.error } : {}),
        ...(payload.background_process ? { backgroundProcess: payload.background_process } : {}),
        ...(typeof payload.child_agent_id === "string" ? { childAgentId: payload.child_agent_id } : {}),
        ...(payload.file_change ? { fileChange: payload.file_change } : {}),
        ...(payload.file_changes ? { fileChanges: payload.file_changes } : {}),
        ...(payload.workspaces ? { workspaces: payload.workspaces } : {}),
        ...(payload.approval_request ? { approvalRequest: payload.approval_request } : {}),
        ...(payload.approval_result ? { approvalResult: payload.approval_result } : {}),
        ...(payload.wait_request ? { waitRequest: payload.wait_request } : {}),
        ...(payload.wait_result ? { waitResult: payload.wait_result } : {}),
      };
    }

    case "session.forked":
      return {
        ...base,
        kind: "fork",
        sourceSessionId: entry.payload.source_session_id,
        copiedToSeq: entry.payload.copied_through_seq,
      };

    case "tools.resolved":
      return {
        ...base,
        kind: "notice",
        noticeKind: "mcp_source_warning",
        failedSources: entry.payload.failed_sources,
      };

    case "context.compaction":
      return {
        ...base,
        kind: "notice",
        noticeKind: "compaction",
        outcome: entry.payload.outcome,
        trigger: entry.payload.trigger,
        summary: entry.payload.summary,
        ...(typeof entry.payload.archive_uri === "string" ? { archiveUri: entry.payload.archive_uri } : {}),
        ...(entry.payload.outcome === "skipped" && typeof entry.payload.reason === "string"
          ? { detail: entry.payload.reason } : {}),
      };

    // Inbox deliveries retain the engine-declared sender identity for display alongside the title/body.
    case "inbox.message": {
      const payload = entry.payload as unknown as InboxMessageCardPayload;
      const inboxKind = String(payload.kind ?? "message");
      const inboxRequestId = typeof payload.request_id === "string" ? payload.request_id : "";
      return {
        ...base,
        kind: "notice",
        ...metadataOf(entry.payload),
        noticeKind: `inbox.${inboxKind}`,
        ...(inboxKind === "subagent_message" || inboxKind === "subagent_result" ? { interaction: "subagent" as const }
          : inboxKind === "background_process" ? { interaction: "background" as const } : {}),
        // Identity is carried down: the machine message that woke a given turn must stay recognizable (SV-01, SV-08)
        ...(inboxRequestId ? { requestId: inboxRequestId } : {}),
        ...(payload.origin && "agent_id" in payload.origin && payload.origin.agent_id
          ? { sourceAgentId: payload.origin.agent_id } : {}),
        ...(payload.title ? { title: String(payload.title) } : {}),
        ...(payload.content ? { detail: String(payload.content) } : {}),
      };
    }

    default:
      // Unknown category: keep it and let the host render it as an "unknown item" instead of dropping it silently
      return { ...base, kind: entry.kind, raw: entry.payload };
  }
}

/**
 * **The single projection**: a set of engine items → skeleton nodes.
 *
 * The history page, expanding one run and event-stream deltas all write into the same item
 * table and then go through this one function — the same item set yields the same nodes,
 * regardless of which path the items came in by or in what order.
 * Ordering follows the engine coordinates `(seq, idx)`, matching engine `view_timeline_list`.
 */
export function projectEntries(
  entries: Iterable<TimelineItem>,
): ConversationEntry[] {
  const ordered = [...entries].sort((a, b) => a.seq - b.seq || a.idx - b.idx);
  const items: ConversationEntry[] = [];
  for (const entry of ordered) {
    const item = toItem(entry);
    if (item) items.push(item);
  }
  return items;
}

/** Adapt committed session cards to the fields shared by the chat and Side Chat projection. */
export function sessionTimelineEntries(items: Iterable<ObservationItem>): TimelineItem[] {
  const entries: TimelineItem[] = [];
  for (const item of items) {
    const { item_id, seq, idx, rev, step, run_id, kind, replaces, agent_id: _agentId, ...fields } = item;
    // Standalone checkpoints declare actions, while Run cards carry the targets the chat renders.
    if (kind === "checkpoint" || typeof seq !== "number" || typeof idx !== "number") continue;
    let entryKind = kind;
    let payload = fields;
    if (kind === "input") {
      const { input, received_at, ...inputFields } = fields;
      const message = input as { kind?: unknown; text?: unknown; attachments?: unknown } | undefined;
      // Previously stored compaction cards may carry only the explicit intent and request ID.
      const legacyCompaction = input === undefined && inputFields.compaction_intent === true;
      if (message?.kind !== "message" && !legacyCompaction) continue;
      entryKind = "input.received";
      payload = {
        ...inputFields,
        messages: [{ content: message?.text, attachments: message?.attachments, timestamp: received_at }],
      };
    } else if (kind === "assistant_message") {
      entryKind = "model.call.content";
    } else if (kind === "inbox.message") {
      const { message_kind: messageKind, ...inboxFields } = fields;
      payload = { ...inboxFields, kind: messageKind };
    }
    entries.push({
      entry_key: item_id, seq, idx, rev, last_seq: rev, step: typeof step === "number" ? step : null, run_id: run_id ?? null,
      kind: entryKind, replaces: [...(replaces ?? [])], payload,
    });
  }
  return entries;
}

// ---------------------------------------------------------------- live projection

/**
 * One live item → skeleton node (or null: state kinds do not surface here, see `liveNoticeOf`).
 *
 * Drafting and reasoning share a display key built from the declared attempt coordinates.
 * Other live entries use their source keys. The engine reports times in seconds.
 */
function liveNodeOf(
  item: LiveItem,
  liveRev: number,
): ConversationEntry | null {
  const base = {
    key: item.key,
    // The version uses the live document's rev: when a live node disappears and reappears (e.g. a retry) the store takes the
    // append branch without bumping rev; a constant 0 would keep the pool's stamp unchanged and the content unrepainted.
    rev: liveRev,
    step: item.step,
    runKey: item.run_id,
    replaces: [] as string[],
  };
  switch (item.kind) {
    case "text":
      return {
        ...base,
        kind: "answer",
        text: item.text,
        streaming: true,
        ...(item.stats ? { liveStats: item.stats } : {}),
      };
    case "model_attempt":
    case "thinking": {
      const drafting = item.kind === "model_attempt";
      return {
        ...base,
        key: modelThinkingKey(item),
        ...(!drafting ? { previewKey: item.key } : {}),
        kind: "thinking",
        text: drafting ? "" : item.text,
        ...(drafting ? { drafting: true } : {}),
        streaming: drafting || item.ended_at == null,
        terminal: !drafting && item.ended_at != null,
        startedAt: item.started_at * 1000,
        ...(!drafting && item.ended_at != null
          ? { durationMs: Math.max(0, Math.round((item.ended_at - item.started_at) * 1000)) }
          : {}),
      };
    }
    case "tool_call": {
      const toolName = canonicalToolName(item.name || "tool");
      const title = item.title?.trim();
      return {
        ...base,
        kind: "toolCall",
        // Live and stored calls use the same classification. Live calls fold only after completion.
        ...toolInteraction(toolName),
        terminal: false,
        callId: item.call_id,
        name: toolName,
        ...(title ? { title } : {}),
        arguments: item.arguments,
        argumentsStreaming: true,
        status: "dispatched",
      };
    }
    default:
      // State notices and tool output are projected separately.
      return null;
  }
}

/**
 * State-kind item → notice row.
 *
 * A notice appears and disappears through engine put/remove; the selected style decides grouping and summary.
 * Aggregation only changes the presentation; the raw live document always keeps each source's own identity.
 */
function liveNotices(live: LiveDocument): ConversationEntry[] {
  const notices = Object.values(live.items)
    .filter((item): item is LiveNotice => liveNoticeKinds.has(item.kind))
    .map((item) => ({
    kind: "notice",
    // Row key = item key + the instant of this appearance: within one attempt, label/stats changes update in place,
    // while "composition restarts at the next step" is a **new row** — it does not reuse the previous turn's row,
    // so it naturally plays an enter animation and the previous row leaves normally.
    key: `${item.key}@${item.started_at}`,
    terminal: false,
    // The version uses the live document's rev (bumped on every actual operation): when a notice disappears and reappears the
    // store takes the append branch and does not bump rev itself; a constant 0 would keep the pool's stamp
    // (key@rev) unchanged and the content unrepainted — which shows as "composing" hanging around forever.
    rev: live.rev,
    runKey: item.run_id,
    step: item.step,
    noticeKind: item.kind,
    ...(item.kind === "mcp_prepare" ? { sourceName: item.name } : {}),
    ...(item.kind === "model_retry_wait" ? { attempt: item.attempt } : {}),
    transient: true,
    replaces: [] as string[],
    ...(item.kind === "model_retry_wait" && typeof item.remaining_s === "number"
      ? { remainingS: item.remaining_s }
      : {}),
  } as ConversationEntry));
  // Stable order: by group key (fixed within one run; across runs by run)
  notices.sort((a, b) => {
    const runA = String((a as { runKey?: string }).runKey ?? "");
    const runB = String((b as { runKey?: string }).runKey ?? "");
    if (runA !== runB) return runA < runB ? -1 : 1;
    return a.key < b.key ? -1 : a.key > b.key ? 1 : 0;
  });
  return notices;
}

/**
 * **Projection of items ∪ live** (plan_04): stored items follow `projectEntries`; live items not covered by any
 * item's `replaces` are mapped to nodes by kind and placed inside their run (grouped by
 * `run_id`, ordered by step); `tool_output` merges into the tool card; state kinds give one notice per run.
 *
 * Order: stored items first, by engine coordinates; live nodes appended by
 * `(run_id, step, kind)` at their run's position — in-progress content always sits at the end of that turn
 * (it has no stored coordinates yet).
 */
export function projectWithLive(
  entries: Iterable<TimelineItem>,
  live: LiveDocument,
  previousNodes: readonly ConversationEntry[] = [],
): ConversationEntry[] {
  // Materialize first: an Iterable may be consumable only once (a Map.values() iterator) and we iterate
  // twice below (projection + collecting replaces) — the second pass would see an empty set and live items would stay uncovered.
  const all = [...entries];
  const items = projectEntries(all);

  // Provider call IDs can recur. A replacement covers only its own run and step.
  const replaced = new Set<string>();
  const replacementScope = (runId: string | null | undefined, step: number | null | undefined, key: string) => JSON.stringify([runId, step, key]);
  const settledModelSteps = new Set<string>();
  for (const entry of all) {
    for (const key of replacesOf(entry)) replaced.add(replacementScope(entry.run_id, entry.step, key));
    if (entry.kind === "model.call.reasoning" || entry.kind === "model.call.content" || entry.kind === "model.call.tool_call") {
      settledModelSteps.add(`${entry.run_id}:${entry.step}`);
    }
  }

  const liveItems = Object.values(live.items);
  const thinkingAliases = new Map<string, string>();
  // The observation reducer can filter a superseded preview before this render.
  // Its previously projected node still carries the engine key needed for the handoff.
  for (const node of previousNodes) {
    if (node.kind === "thinking" && typeof node.previewKey === "string") {
      thinkingAliases.set(replacementScope(node.runKey, typeof node.step === "number" ? node.step : null, node.previewKey), node.key);
    }
  }
  const reasoningKeys = new Set<string>();
  for (const item of liveItems) {
    if (item.kind !== "thinking") continue;
    const key = modelThinkingKey(item);
    reasoningKeys.add(key);
    thinkingAliases.set(replacementScope(item.run_id, item.step, item.key), key);
  }
  for (const node of items) {
    if (!node.replaces?.length) continue;
    const aliases = node.replaces.flatMap((key) => {
      const alias = thinkingAliases.get(replacementScope(node.runKey, typeof node.step === "number" ? node.step : null, key));
      return alias ? [alias] : [];
    });
    if (aliases.length) node.replaces = [...node.replaces, ...aliases];
  }

  // A first reasoning fragment updates the same attempt row, even while both facts are present.
  const liveNodes: ConversationEntry[] = [];
  for (const item of liveItems) {
    if (replaced.has(replacementScope(item.run_id, item.step, item.key))) continue;
    if (item.kind === "model_attempt" && (reasoningKeys.has(modelThinkingKey(item))
      || settledModelSteps.has(`${item.run_id}:${item.step}`))) continue;
    const node = liveNodeOf(item, live.rev);
    if (node) liveNodes.push(node);
  }

  // tool_output merges into the tool card (a live tool card or a stored running tool card)
  const outputs = new Map<string, string>();
  for (const item of liveItems) {
    if (item.kind === "tool_output" && item.text) {
      outputs.set(replacementScope(item.run_id, item.step, item.call_id), item.text);
    }
  }
  if (outputs.size) {
    for (const node of [...items, ...liveNodes]) {
      if (node.kind !== "toolCall" || node.terminal || typeof node.callId !== "string") continue;
      const output = outputs.get(replacementScope(node.runKey, node.step, node.callId));
      if (output !== undefined) node.result = output;
    }
  }

  // A snapshot enumerates preview identities, not the order in which the previews were emitted.
  liveNodes.sort((a, b) => {
    const runA = a.runKey ?? "";
    const runB = b.runKey ?? "";
    if (runA !== runB) return runA < runB ? -1 : 1;
    return (a.step ?? 0) - (b.step ?? 0) || liveModelOrder(a.kind) - liveModelOrder(b.kind);
  });

  // Run grouping: a live node goes after the last node of the same runKey; when no matching run card
  // exists (the run card is not stored yet) it is appended at the very end.
  const out = [...items];
  const insertAt = new Map<string, number>();
  for (let i = 0; i < out.length; i += 1) {
    const runKey = (out[i] as { runKey?: string }).runKey;
    if (typeof runKey === "string" && runKey) insertAt.set(runKey, i + 1);
  }
  const tail: ConversationEntry[] = [];
  for (const node of liveNodes) {
    const runKey = (node as { runKey?: string }).runKey ?? "";
    const at = insertAt.get(runKey);
    if (at !== undefined) {
      out.splice(at, 0, node);
      insertAt.set(runKey, at + 1);
    } else {
      tail.push(node);
    }
  }
  out.push(...tail);

  // State notice: **after the last node of that run** — it means "what is happening right now",
  // so it must sit at the block tail (after the newest content) to read correctly; placing it at the
  // "start of the process area" earlier made it sit between a fold group and a new thinking block, which read like historic content.
  const noticeAt = new Map<string, number>();
  for (let i = 0; i < out.length; i += 1) {
    const node = out[i];
    // Run cards use `runId`, content items use `runKey`: both must be recognized, otherwise a block holding only a run
    // card gets no insertion point and the notice falls back to being appended at the very end of the page.
    const runKey = String((node as { runKey?: string }).runKey
      ?? (node as { runId?: string }).runId ?? "");
    if (runKey) noticeAt.set(runKey, i + 1);
  }
  const noticeNodes = liveNotices(live);
  for (const notice of noticeNodes) {
    const runKey = (notice as { runKey?: string }).runKey ?? "";
    const at = noticeAt.get(runKey);
    if (at !== undefined) {
      out.splice(at, 0, notice);
      // Later notices of the same run follow in order (preserving liveNotices' stable order)
      noticeAt.set(runKey, at + 1);
    } else out.push(notice);
  }
  // This layer emits no logs: the transformation is pure, so leave diagnostics to the caller (which owns the node stream)
  return out;
}

/** All items of one history page (run cards + items in the page). */
export function pageEntries(page: TimelinePage): TimelineItem[] {
  return page.runs.flatMap((group) => (group.run ? [group.run, ...group.items] : group.items));
}

/** All items obtained by expanding one run. */
export function runEntries(run: SdkTimelineRun): TimelineItem[] {
  return [run.run, ...run.items];
}

export type { TimelinePage, TimelineRunGroup };
export type { SdkTimelineRun as TimelineRunResponse };

export interface ConversationSnapshot {
  entries: Iterable<TimelineItem>;
  live: LiveDocument;
  inbox: readonly PendingInboxRow[];
  completeRunIds: ReadonlySet<string>;
}

/** The read coordinator supplies completeness only for the current revision. */
export function projectConversation(snapshot: ConversationSnapshot, previous: readonly ConversationEntry[] = []): ConversationEntry[] {
  const entries = projectWithLive(snapshot.entries, snapshot.live, previous);
  for (const entry of entries) {
    if (entry.kind === "run" && entry.terminal && snapshot.completeRunIds.has(String(entry.runId))) {
      entry.loadState = "complete";
    }
  }
  return entries.concat(pendingUserNodes(snapshot.inbox, entries));
}

export { TimelineSync } from "./sync.js";
