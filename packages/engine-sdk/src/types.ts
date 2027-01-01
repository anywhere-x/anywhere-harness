/* The type layer of the service interface: fields map one to one onto
 * semantic/specs/05-sdk/contracts/openapi.json and are compared by
 * semantic/checks/sdk-contract.mjs in the gate -- change the contract without changing the SDK and it goes red.
 *
 * Only protocol shapes live here (requests/responses/SSE events), never execution internals (leases
 * and delivery tables are invisible to the product, SV-01). */

import type { DeviceFacts } from "@anywhere-x/device-protocol";

/* ---------- general ---------- */

/** Native directory facts reported by the execution device (DV-02). */
export type DeviceDirectoryName = "home" | "tmp" | "desktop" | "downloads" | "documents";
export type DeviceDirectoryFact = { status: "available"; path: string } | { status: "missing" | "unsupported" | "error"; path?: never };
export type DeviceDirectories = Record<DeviceDirectoryName, DeviceDirectoryFact>;
export interface PermissionPaths {
  write: { allow: string[]; deny: string[] };
  read: { deny: string[] };
}

/** A permission declaration fragment (PM-25/26/28); the full shape and the parent permission ceiling are validated by the engine. */
export interface PermissionInput {
  preset?: string;
  /** Product display metadata, passed through unchanged and never part of permission decisions. */
  name?: string;
  paths?: { write?: { allow?: string[]; deny?: string[] }; read?: { deny?: string[] } };
  /** Complete paths for each named device; unlisted devices use the default paths. */
  device_paths?: Record<string, PermissionPaths>;
  rules?: Array<{ tools: string; agents?: string; decision: "allow" | "ask" | "deny"; reason?: string; match?: Record<string, string> }>;
  description?: string;
  presence?: "attended" | "unattended";
  attitude?: "cautious" | "proceed" | "ai_review";
  reviewer?: Record<string, unknown> | null;
}

/** Sub-permission declaration: a preset is allowed; explicit rules may only be ask/deny, and the attitude axis is inherited from the parent agent. */
export interface SubagentPermissionInput extends Pick<PermissionInput, "preset" | "name" | "paths" | "description"> {
  rules?: Array<{ tools: string; agents?: string; decision: "ask" | "deny"; reason?: string; match?: Record<string, string> }>;
}

/** The request configuration is generated from the service interface wire contract (SK-14).
 * Only the engine fills defaults, expands permissions and resolves resources. */
export type { RequestConfig } from "./generated/request-config-types.js";
import type { HttpDeviceExpectedId, HttpDeviceTlsCaPem } from "./generated/request-config-types.js";

/** An image (SK-11): MIME type plus base64 data; the engine materializes it onto the device and then references it into the context as an Attachment. */
export interface ImageInput {
  media_type: "image/png" | "image/jpeg" | "image/webp" | "image/gif";
  data: string;
}

/* ---------- sessions and messages ---------- */

export interface BackgroundAttachment {
  uri?: string;
  device_id: string;
  path: string;
  mime_type?: string;
  filename?: string;
  size?: number;
  tokens_estimated?: number | null;
}

export interface BackgroundMessageBase {
  content: string;
  timestamp?: number;
  metadata?: Record<string, unknown>;
}

export interface BackgroundUserMessage extends BackgroundMessageBase {
  role: "user";
  origin?: "user" | "product" | "api" | "agent";
  agent_id?: string;
  kind?: "" | "round" | "result" | "followup" | "notice";
  attachments?: BackgroundAttachment[];
}

export interface BackgroundReminder extends BackgroundMessageBase {
  role: "system-reminder";
  title?: string;
  kind?: string;
  by?: "" | "user" | "parent";
  payload?: Record<string, unknown>;
}

export interface BackgroundAssistantMessage extends BackgroundMessageBase {
  role: "assistant";
  tool_calls?: Array<{ id: string; name: string; arguments?: Record<string, unknown>; side_effect?: boolean }>;
  /** Portable background never carries provider-private continuation or thinking blocks. */
  reasoning?: "";
  continuation?: Record<string, never>;
  usage?: { prompt_tokens?: number | null; completion_tokens?: number | null; total_tokens?: number | null;
    cached_tokens?: number; cache_creation_tokens?: number } | null;
  model?: string;
  finished_reason?: string;
  latency_ms?: number;
  ttft_ms?: number;
  throughput_tps?: number;
  reasoning_ms?: number;
  content_ms?: number;
  tool_ms?: number;
  system_reminders?: BackgroundReminder[];
}

export interface BackgroundToolMessage extends BackgroundMessageBase {
  role: "tool";
  tool_call_id: string;
  tool_name: string;
  is_error?: boolean;
  execution_time_ms?: number;
  duration_ms?: number | null;
  outcome?: string;
  attachments?: BackgroundAttachment[];
  system_reminders?: BackgroundReminder[];
}

export interface BackgroundSummaryMessage extends BackgroundMessageBase {
  role: "summary-info";
  /** Source journal coordinates do not become target coordinates. */
  covered_until?: null;
}

/** Ordered portable context, not journal history or provider-native wire messages (F-09, SV-14). */
export type BackgroundMessage = BackgroundUserMessage | BackgroundAssistantMessage
  | BackgroundToolMessage | BackgroundReminder | BackgroundSummaryMessage;

/** Historical text only. A tool message is never a live tool result. */
export interface HistoryMessage {
  role: "user" | "assistant" | "tool";
  content: string;
  attachments?: BackgroundAttachment[];
}

/** Preserve is for inspection. Only complete and omit close open tool batches for import. */
export type IncompleteTools = "complete" | "omit" | "preserve";

export interface ExportBackgroundRequest {
  session_id: string;
  agent_id: string;
  incomplete_tools?: IncompleteTools;
}

export interface ExportBackgroundResponse {
  session_id: string;
  agent_id: string;
  rev: number;
  background_messages: BackgroundMessage[];
}

/** The engine copies committed content once. reference_id labels the optional source anchor. */
export interface InheritContext extends ExportBackgroundRequest {
  reference_id?: string;
  note?: string;
}

export interface CreateSessionNextRequest {
  request_id: string;
  main_agent_id?: string;
  /** Supply only one of messages, inherit_context or strict background_messages. */
  messages?: HistoryMessage[];
  inherit_context?: InheritContext;
  background_messages?: BackgroundMessage[] | null;
  metadata?: MessageMetadata | null;
}

export interface CreateSessionNextResponse {
  request_id: string;
  session_id: string;
  main_agent_id: string;
  status: "created";
}

/** Product-defined message data (IB-12). JSON object keys and values are interpreted only by the product;
 * the engine persists and projects it without including it in model input or execution decisions. */
export type MessageMetadata = Record<string, unknown>;

type SubmittedConfiguration =
  | { config: Record<string, unknown>; config_patch?: never }
  | { config?: never; config_patch: Record<string, unknown> & { remove?: string[] } };

export type SubmitSessionInputRequest = {
  session_id: string;
  request_id?: string;
} & (
  | ({ input:
        | { kind: "message"; text: string; title?: string; images?: ImageInput[]; metadata?: MessageMetadata }
        | { kind: "compact"; instruction?: string } }
      & (SubmittedConfiguration | { config?: never; config_patch?: never }))
  | ({ input: { kind: "config_update" } } & SubmittedConfiguration)
);

export interface SubmitSessionInputResponse {
  request_id: string;
  status: "accepted";
}

export interface StopSessionRunRequest {
  session_id: string;
  run_id: string;
}

export interface StopSessionRunResponse {
  run_id: string;
  status: "accepted" | "not_active";
}

/** Optional main-agent configuration is queued atomically for the next step. */
export type RespondToSessionBlockRequest = (SubmittedConfiguration | { config?: never; config_patch?: never }) & {
  session_id: string;
  block_id: string;
  response:
    | { kind: "approval"; decision: "approved" | "rejected"; reason?: string }
    | { kind: "tool_result"; outcome: "resolved"; content: string }
    | { kind: "tool_result"; outcome: "cancelled" };
};

export interface RespondToSessionBlockResponse {
  block_id: string;
  status: "recorded";
}

export interface WithdrawSessionInputRequest {
  session_id: string;
  input_request_id: string;
  /** Arrival of the observed pending input. */
  expected_arrival?: number;
}

export type SessionInputStatus =
  | { request_id: string; status: "queued" | "read" | "unknown" }
  | { request_id: string; status: "rejected"; error_code: "INVALID_CONFIG" };

export interface WithdrawSessionInputResponse {
  input_request_id: string;
  status: "withdrawn";
}

/** The acceptance result of stopping a subagent (SK-05, S-06).
 *
 * There is only one value, `stopping`: the entry point writes a single stop delivery and returns, and the real
 * teardown happens at the moment that delivery takes effect (an already idle agent only has its delivery removed,
 * O-04). Progress is read from the subagent view -- this return value means "accepted", not "stopped". */
export interface StopSubagentResponse {
  status: "stopping";
  agent_id: string;
}

export interface ForkSessionFromCheckpointRequest {
  session_id: string;
  request_id?: string;
  checkpoint_id: string;
}

export interface ForkSessionFromCheckpointResponse {
  session_id: string;
  request_id: string;
  main_agent_id: string;
  status: "created";
}

export interface RewindSessionFromCheckpointRequest {
  session_id: string;
  request_id: string;
  checkpoint_id: string;
}

export interface RewindSessionFromCheckpointResponse {
  session_id: string;
  request_id: string;
  status: "rewound";
}

/** Caller-assigned identity for a session archive, restore, or delete request. */
export interface SessionLifecycleRequest {
  session_id: string;
  request_id: string;
}

export interface SessionArchiveRequest extends SessionLifecycleRequest {
  /** Atomically close active work and archive the session. Defaults to false. */
  close_active?: boolean;
}

export interface SessionLifecycleReceipt<Status extends "archived" | "restored" | "deleted"> {
  session_id: string;
  request_id: string;
  status: Status;
}

export interface AbandonProcessesRequest {
  processes: Array<{ agent_id: string; process_id: string }>;
}

export interface AbandonProcessesResponse {
  status: "abandoned";
  abandoned: Array<{ agent_id: string; process_id: string }>;
}

/* ---------- views ---------- */

/** The one child run awakened by its creating dispatch delivery (SV-10), not its latest execution. */
export interface DispatchRun {
  parent_call_id: string;
  trigger_request_id: string;
  run_id: string | null;
  outcome: 'completed' | 'failed' | 'interrupted' | null;
  started_at: number | null;
  finished_at: number | null;
}

/** Immutable read-only reference to a child in copied fork history (F-07), never a current child. */
export interface InheritedSubagent {
  /** Final origin Engine session identity; products translate through an authorized binding. */
  source_session_id: string;
  agent_id: string;
  /** Original DispatchSubagent definition name and first task title, not latest run state. */
  name: string;
  task_title: string;
}

/** HK-06 process-local statistics for a synchronous hook handler. */
export interface HookDiagnostic {
  timing: 'step_boundary' | 'pre_compact';
  id: string;
  call_count: number;
  failure_count: number;
  last_failure_reason: 'timeout' | 'unreachable' | 'invalid response' | 'cannot unseal auth secret' | null;
  last_reply_title?: string;
}

export interface HookDiagnosticsResponse {
  session_id: string;
  agent_id: string;
  hook_diagnostics: HookDiagnostic[];
}

export interface AgentState {
  agent_id: string;
  /** Present on full agent observations; executable subagent inventory stays independent. */
  inherited_subagents?: InheritedSubagent[];
  /** Immutable creation metadata; independent of per-message metadata. */
  metadata: MessageMetadata | null;
  status: string;
  run_id: string | null;
  last_title: string | null;
  last_outcome: string | null;
  suspended: boolean;
  /** Subagents only (CF-11). */
  name?: string;
  label?: string;
  /** Subagents only (BL-30): the subagent's own name as dispatched; null when none was declared. */
  agent_name?: string | null;
  /** A subagent has a block awaiting a product answer; display and whether to involve a human are the product's call. */
  awaits_product?: boolean;
  /** Null when no creating delivery identity is available; never inferred from latest outcome. */
  dispatch_run?: DispatchRun | null;
  permission_policy?: 'inherit' | 'custom' | null;
}

/** Current model request preview built from the effective configuration; text fields are complete, image data and credentials withheld. */
export interface ContextWireProjection {
  /** Protocol name (openai-chat / anthropic-messages / openai-responses). */
  provider: string;
  /** Model name (model.name of the effective config). */
  model: string;
  /** Preview of the native protocol request. */
  request: Record<string, unknown>;
  /** The source grouping declared by the Provider when generating; ownership is never guessed from protocol roles or indexes. */
  cards: ContextCard[];
  /** Estimated as UTF-8 bytes of the final native tool definition JSON divided by 4; 0 when there are no tools. */
  tool_tokens_estimated: number;
  system_tokens_estimated: number;
  /** System prompt chapters. The product displays a heading for each declared source. */
  system_sections: Array<{
    id: string;
    source: "engine" | "persona" | "skills" | "product" | "config" | "identity" | "system";
    content: string;
    chars: number;
    estimated_tokens: number;
  }>;
  tool_tokens_note: string;
  token_distribution: ContextTokenDistribution;
  /** Projection notes (read-surface limits such as attachment bytes that were not read). */
  note?: string;
}

export interface ContextTokenDistribution {
  basis: "usage" | "estimate";
  total_estimated: number;
  parts: Array<{
    kind: "system_prompt" | "builtin_tools" | "mcp_tools" | "skills" | "context";
    label: string;
    tokens_estimated: number;
  }>;
  unattributed_tokens: number;
  complete: boolean;
}

export type ContextContentBlock =
  | { kind: "text" | "reasoning"; text: string }
  | { kind: "tool_call"; name: string; call_id: string; arguments: unknown }
  | { kind: "image"; label: string }
  | { kind: "data"; value: unknown };

export interface ContextModelEntry {
  label: string;
  preview: string;
  blocks: ContextContentBlock[];
  tokens_estimated: number;
  tokens_note: string;
  id: string;
  /** Field path rooted at wire.request. */
  path: Array<string | number>;
  role: string | null;
  kind: string;
  source_ids: string[];
}

export interface ContextMedia {
  uri?: string | null;
  source_id: string;
  device_id: string;
  path: string;
  mime_type: string;
  filename: string;
  /** Omitted media was eligible for the model and was not read by this preview. */
  status: "included" | "unsupported" | "omitted" | "read_failed";
  size: number | null;
}

/** Producer-declared machine-delivery identity (D-02); unrelated to UserMessage.origin. */
export type DeliveryOrigin =
  | { agent_id: string }
  | { process_id: string; device_id: string; call_id: string;
      outcome: "completed" | "failed" | "stopped" | "lost";
      started_at?: number | null; finished_at?: number | null; duration_ms?: number | null }
  | { process_id: string; device_id: string; call_id: string; outcome: "lost";
      reason: "runtime_ended"; stable_device_id: string; runtime_instance_id: string;
      started_at?: number | null; finished_at?: number | null; duration_ms?: number | null };

/** A reminder the engine declares in a dedicated field; tool output text cannot produce this message identity. */
export interface EngineReminder {
  role: "system-reminder";
  kind: string;
  title: string;
  content: string;
  by?: "user" | "parent";
  payload?: { origin?: DeliveryOrigin; [key: string]: unknown };
}

export interface ContextCard {
  preview: string;
  tokens_estimated: number;
  id: string;
  kind: string;
  source_ids: string[];
  entries: ContextModelEntry[];
  media: ContextMedia[];
  status: "emitted" | "not_emitted" | "overridden";
  reason: string;
}

export interface ContextEntriesResponse {
  session_id: string;
  agent_id: string;
  rev: number;
  entries: Array<Record<string, unknown>>;
  /** Actual timeline card for the latest locatable entry in the same read snapshot. */
  source_anchor?: {
    context_entry_id: string;
    seq: number;
    idx: number;
    entry_key: string;
    run_id: string | null;
  };
}

export interface ContextMountedTool {
  name: string;
  title: string | null;
  description: string;
  read_only: boolean;
  input_schema: Record<string, unknown>;
  /** Missing on legacy records and built-ins, null for an undeclared output. */
  output_schema?: Record<string, unknown> | null;
}

/** SV-15. Same effective config and committed declarations as the current preview. */
export interface ContextMounts {
  is_main: boolean;
  agent_name: string | null;
  agent_label: string | null;
  builtins: ContextMountedTool[];
  mcps: Array<{
    name: string; transport: string | null; device: string | null;
    status: "ok" | "failed" | null; reason: string | null; tools: ContextMountedTool[];
  }>;
  skills: Array<{ name: string; description: string | null; device: string | null; path: string | null }>;
  subagents: Array<{ name: string; label?: string; description?: string; model_policy?: unknown }>;
  permission: Omit<PermissionInput, "reviewer"> | null;
}

export interface ContextResponse {
  projection_status?: "available" | "projection_unavailable" | "no_effective_config";
  mounts?: ContextMounts;
  session_id: string;
  agent_id: string;
  rev: number;
  /** Ordered background from this snapshot, suitable for createSessionNext.background_messages. */
  background_messages: BackgroundMessage[];
  entries: Array<Record<string, unknown>>;
  /** Source catalog records: the system-position messages plus the read-time synthesized
   *  compaction-archive-directory reminder, each with the stable id the wire cards reference. */
  system_messages?: Array<Record<string, unknown>>;
  /** The wire projection; null/undefined when the engine does not supply it (older version) or there is no config. */
  wire?: ContextWireProjection | null;
}

/**
 * The file change a tool declares when it successfully writes a file (TL-16).
 * It sits in the tool card payload `payload.file_change`, and the `timeline[].payload.file_change` of a document
 * change event is the same thing.
 */
export interface FileChange {
  uri?: string;
  /** On a local device this is an absolute path; on a remote device it is the path handed to the device. */
  path: string;
  /** Actual write device declared by the bound call; absent when historical identity is unavailable. Never default to the current workspace or local. */
  device_id?: string;
  change: "created" | "modified" | "deleted" | "moved";
  from_path?: string;
  /** Number of added lines. Still the full count when the patch was truncated past 256 KiB; null when over 1 MiB or 20000 lines and not computed. */
  added: number | null;
  /** Number of removed lines. Still the full count when the patch was truncated past 256 KiB; null when over 1 MiB or 20000 lines and not computed. */
  removed: number | null;
  /** Unified diff: 3 lines of context, with @@ block headers and without ---/+++ file headers. */
  patch: string;
  /** True when the patch exceeds 256 KiB of UTF-8. */
  patch_truncated: boolean;
}

/** Safe producer-declared tool error; display by code, never parse result text. */
export interface ToolFailure {
  code: string;
  detail: string;
  /** Historical errors may lack evidence; do not infer it from text or code. */
  dispatch_stage?: "not_sent" | "sent";
  result_certainty?: "not_executed" | "unknown" | "known";
}

/** Captured startup facts persist after the active registration is settled. */
export interface BackgroundProcessDeclaration {
  log_uri?: string;
  process_id: string;
  device_id: string;
  log_path?: string;
  note: string;
  reason: "budget" | "inbox";
  stable_device_id?: string;
  runtime_instance_id?: string;
}

/** The timeline card payload of one tool call (V-13). `file_change` appears only on a successful write that the tool declared. */
export interface ToolCardPayload {
  call_id?: string;
  name?: string;
  /** Tool title (TL-04): a human-readable display name; an empty string means the tool declared none. */
  title?: string;
  arguments?: Record<string, unknown>;
  outcome?: string;
  message?: Record<string, unknown>;
  error?: ToolFailure;
  background_process?: BackgroundProcessDeclaration;
  file_change?: FileChange;
  file_changes?: Array<FileChange & {
    outcome: "completed" | "failed" | "interrupted" | "skipped";
    /** A move completed, but the subsequent content write failed or lost its receipt. */
    edit_outcome?: "failed" | "interrupted";
  }>;
}

/**
 * The run card payload (kind is `run`, RW-12).
 * User input text is not here; it is on that turn's user message card in `messages`.
 */
export interface RunCardPayload {
  usage?: UsageTotals | null;
  title?: string | null;
  trigger?: { kind: string; request_id?: string };
  /** Exact timeline entry key of the input that woke this run. */
  trigger_entry_key?: string;
  started_at?: number;
  outcome?: string;
  ended_at?: number;
  rewind_checkpoint_id?: string;
  fork_checkpoint_id?: string;
  /**
   * The journal position before a finished primary agent execution. The first turn uses 0.
   * The value is null while the execution is unfinished or belongs to a subagent.
   */
  rewind_to_seq: number | null;
  /**
   * The ending journal position of a finished primary agent execution.
   * The value is null while the execution is unfinished or belongs to a subagent.
   */
  fork_to_seq: number | null;
  /** The single termination reason shared by every ending outcome; kind is for branching, and text is supplied by the producer and displayed as is. */
  stop_reason?: {
    kind: "model_completed" | "compaction_done" | "max_steps_reached" | "max_wall_s_reached"
      | "failed" | "user_stopped" | "parent_stopped";
    text: string;
  };
}

/**
 * The payload of an inbox message card (kind is `inbox.message`, foundation V-23, SV-08).
 *
 * This is a letter the engine relays on someone else's behalf: subagent results, subagent messages, background
 * process outcomes. It is **not** something the user said -- the card kind already separates the two, the product
 * dispatches rendering by `kind`, and the sender is never guessed from the body. User messages travel on the user
 * message card (`kind: "input.received"`, whose payload carries `messages`).
 */
export interface InboxMessageCardPayload {
  /** Message kind: `subagent_result` / `subagent_message` / `background_process`. */
  kind: string;
  /** Who handed this letter to the agent: inbox reads are always `inbox`. */
  source: string;
  /** Original producer title; source identity is carried separately in origin. */
  title: string;
  /** Body: byte-identical to the body of that system reminder in the model context. */
  content: string;
  request_id?: string;
  origin?: DeliveryOrigin;
  /** Product-defined data, preserved independently of the engine-declared origin. */
  metadata?: MessageMetadata;
}

/** The fork divider (kind is `session.forked`, F-01, F-08): the source coordinates are given explicitly by the engine. */
export interface ForkCardPayload {
  source_session_id: string;
  checkpoint_id: string;
  copied_through_seq: number;
}

/** Failed MCP source in a committed tools.resolved timeline item (SV-01). */
export interface McpSourceFailure {
  name: string;
  reason: string;
}

/** A timeline entry (SV-01, V-11): structured content, and how to render it is the frontend's decision (DC-06). */
export interface TimelineItem {
  seq: number;
  idx: number;
  entry_key: string;
  last_seq: number;
  /** The version number of the write that produced this entry (V-20). Replace only when greater than the one in hand. */
  rev: number;
  run_id: string | null;
  /** The step number of the row that produced it; null when there is none (SV-01). */
  step: number | null;
  kind: string;
  /**
   * The live entry keys this entry supersedes (given explicitly by the engine, which writes the full set on every
   * projection; consumers neither assemble nor parse). An empty array when there is no supersession; superseded live
   * entries are no longer rendered.
   */
  replaces: string[];
  /**
   * The payload by `kind`: `run` is RunCardPayload, `inbox.message` is InboxMessageCardPayload, `session.forked` is
   * ForkCardPayload, tool cards are ToolCardPayload (the file change is in `payload.file_change`), and the text of a
   * user message card (`input.received`) is in `payload.messages`. Its `payload.compaction_intent` declares
   * whether it requested compaction (CP-11). Historical cards may omit the declaration.
   */
  payload: Record<string, unknown> & { compaction_intent?: boolean; inbox_arrival?: number; failed_sources?: McpSourceFailure[] };
}

/** One execution, or the entries in a page that belong to no execution (run is null). */
export interface TimelineRunGroup {
  run: TimelineItem | null;
  items: TimelineItem[];
}

/** The history endpoint pages by execution (SV-02). */
export interface TimelinePage {
  rev: number;
  runs: TimelineRunGroup[];
  before: string | null;
  /**
   * How many of this page's newest finished runs the server returned in full (SV-02
   * `expand_recent`). The client marks exactly these as backfilled; a server that does not send
   * the field keeps the collapsed contract (every finished run expands lazily by run_id).
   */
  expanded?: number;
}

/** Expand a single execution (SV-02): all entries of that execution. */
export interface TimelineRun {
  rev: number;
  run: TimelineItem;
  items: TimelineItem[];
}

/** One raw journal row (a debug read surface): type/seq/payload handed back unchanged. */

/** The model's estimated speed in the live document: for display while output is streaming; the accurate value comes from the agent snapshot's `last_call` once the call ends. */
export interface LiveStats {
  /** From request dispatch to this attempt's first fragment. */
  first_token_ms: number;
  /** A running count estimated by the engine from the fragment text received so far. */
  output_tokens: number;
  /** Average since request dispatch, including the initial wait. Null without a positive elapsed time. */
  tokens_per_s: number | null;
  estimated: true;
}

/** Common fields of live entries. Identity and ownership are generated by the engine; consumers neither assemble nor parse them. */
interface LiveItemBase {
  /** Entry key: shared by one execution, one step and one kind. */
  key: string;
  run_id: string;
  /** The same number as `step` on timeline entries. */
  step: number;
  /** Kind is an open set: known ones are dispatched per the table, unknown ones are still stored in the document and not rendered. */
  kind: string;
  /** Engine clock (seconds), the same unit as the run card's `started_at`. */
  started_at: number;
}

/** Model content is still streaming (`text`); it disappears when the containing model card is persisted, a new attempt starts in the same step, or the execution ends. */
export interface LiveTextItem extends LiveItemBase {
  kind: "text";
  /** Which model attempt within this step. */
  attempt: number;
  text: string;
  /** The estimated speed of this attempt so far; null when there is none. */
  stats: LiveStats | null;
  /** Only `thinking` ever sets this; it is always null on `text`. */
  ended_at: number | null;
}

/** Model thinking is still streaming (`thinking`); `ended_at` is the moment it switched to content or a tool call. */
export interface LiveThinkingItem extends LiveItemBase {
  kind: "thinking";
  attempt: number;
  text: string;
  stats: LiveStats | null;
  ended_at: number | null;
}

/** The model is emitting this tool call; it disappears once the tool card is persisted. */
export interface LiveToolCallItem extends LiveItemBase {
  kind: "tool_call";
  call_id: string;
  name: string;
  /** The display title supplied by the active tool declaration, when available. */
  title?: string;
  /** Which tool call within this model call. */
  index: number;
  /** Raw arguments (JSON text, possibly not finished yet). */
  arguments: string;
}

/** A foreground tool is streaming output; it disappears once the tool card is persisted. */
export interface LiveToolOutputItem extends LiveItemBase {
  kind: "tool_output";
  call_id: string;
  /** Every character received so far; the engine trims nothing (SV-13). */
  text: string;
  /** Leading characters dropped by the producer — `0` from a current engine; `text` length plus this is the total produced. */
  dropped: number;
}

/** The request is dispatched and this step has no fragment yet. */
export interface LiveModelAttemptItem extends LiveItemBase {
  kind: "model_attempt";
  label: string;
  attempt: number;
}

/** This external tool source is being prepared. */
export interface LiveMcpPrepareItem extends LiveItemBase {
  kind: "mcp_prepare";
  name: string;
  label: string;
}

/** Waiting out a backoff; `remaining_s` comes from the engine by its own clock and the product does not back-compute it. */
export interface LiveModelRetryWaitItem extends LiveItemBase {
  kind: "model_retry_wait";
  label: string;
  attempt: number;
  remaining_s: number;
}

/** Context is being compacted. */
export interface LiveCompactionItem extends LiveItemBase {
  kind: "compaction";
  label: string;
}

/**
 * A foreground tool is executing and can report its own progress (SV-13). `percent` is a whole 0..100 share with no
 * unit: the tool decides how it is computed, and the product must not derive progress from arguments, output or
 * elapsed time, nor convert it into bytes or remaining time. It disappears when the call ends.
 */
export interface LiveToolProgressItem extends LiveItemBase {
  kind: "tool_progress";
  call_id: string;
  percent: number;
  label?: string;
}

/**
 * One entry in the live document. These are the kinds the SDK knows (discriminated by `kind`); the engine may
 * also send kinds the SDK does not know -- store them in the document as usual and ignore them via the default
 * branch of `kind` during projection. Do not assume this union exhausts the runtime values.
 */
export type LiveItem =
  | LiveTextItem
  | LiveThinkingItem
  | LiveToolCallItem
  | LiveToolOutputItem
  | LiveModelAttemptItem
  | LiveMcpPrepareItem
  | LiveModelRetryWaitItem
  | LiveCompactionItem
  | LiveToolProgressItem;

/**
 * The live document: one per agent, `rev` starting at 0 and increasing by one on every actual change.
 * Live never enters the journal or the database -- a refresh or reconnect always takes the whole snapshot, and
 * increments are only idempotent operations applied after that snapshot.
 */
export interface LiveDocument {
  rev: number;
  /** Indexed by entry key. */
  items: Record<string, LiveItem>;
}

/** Create an entry or replace it whole. */
export interface LivePutOp {
  op: "put";
  item: LiveItem;
}

/** Append to an entry's `text` / `arguments`; `offset` is the absolute length before appending (`dropped + text.length` for `tool_output`). */
export interface LiveAppendOp {
  op: "append";
  key: string;
  field: "text" | "arguments";
  offset: number;
  text: string;
  /** When present, replaces the entry's `stats` whole (the estimated speed is refreshed with each fragment). */
  stats?: LiveStats;
}

/** Changes scalar fields only; `set` never contains `key`, `kind`, `text` or `arguments`. */
export interface LivePatchOp {
  op: "patch";
  key: string;
  set: Record<string, unknown>;
}

/** Remove entries. */
export interface LiveRemoveOp {
  op: "remove";
  keys: string[];
}

/** One operation on the live document. The consumer's only rule: drop it when `rev` is not greater than the document in hand. */
export type LiveOp = LivePutOp | LiveAppendOp | LivePatchOp | LiveRemoveOp;

/**
 * The data of SSE `event: live`: one operation plus the version number after applying it.
 * The application rules live in `applyLiveOp` (`src/live.ts`); consumers never fold on their own.
 */
export type LiveEvent = LiveOp & { rev: number };

/** One unread entry in the inbox snapshot (SV-07). system_notice never appears here. */
export interface InboxItem {
  arrival: number;
  /** Database time of first successful inbox admission, in epoch seconds; absent for unknown historical times. */
  received_at?: number;
  kind: string;
  title: string;
  content: string;
  attachments?: unknown[];
  compaction_intent?: boolean;
  /** Product request, cross-agent delivery or process notification identity. */
  request_id?: string;
  origin?: DeliveryOrigin;
  /** Product-defined data, preserved on the consumed timeline card. */
  metadata?: MessageMetadata;
}

/** The inbox snapshot (SV-07): replaced whole. Drop it when rev is not greater than the one in hand. */
export interface InboxSnapshot {
  rev: number;
  items: InboxItem[];
}

/** An external tool source prepared within one execution (SV-09). reason is non-empty only on failure. */
export interface ToolSourceResult {
  name: string;
  kind: string;
  status: "ok" | "failed";
  reason: string;
  tool_count: number;
}

/** The main loop's current stage (SV-09). null means no tool is executing. */
export type AgentStage = { kind: "tool"; call_ids: string[] };

/** The model in the effective config (SV-09): without secrets, addresses or call parameters. */
export interface AgentModel {
  /** The product model identity (CF-23), passed through unchanged; null when not declared, and never part of a model call. */
  id: string | null;
  name: string;
  provider: string;
  /** The product's thinking-level name, passed through for display only. */
  thinking_level?: string;
}

/** The permission summary in the effective config (SV-09): reference, display name and the effective attitude axis, without paths or rules. */
export interface AgentPermission {
  /** The permission preset reference: any non-blank string (submit schema `nonBlank`). The SDK does not
   * restrict it to a closed set; the engine alone resolves it against its declared presets at configuration
   * time and reports an unknown reference as INVALID_CONFIG at `permission.preset`. Null when not declared (PM-26). */
  preset: string | null;
  /** The product permission display name, echoed back unchanged; null when not declared, and never part of permission computation (PM-28). */
  name: string | null;
  presence: "attended" | "unattended";
  attitude: "cautious" | "proceed" | "ai_review";
}

/** The current workspace, the current working directory and the list of switchable spaces (SV-09, DV-08). */
export interface AgentWorkspace {
  cwd_uri?: string;
  id: string;
  cwd: string;
  /**
   * Every space this agent can switch to right now. `id`/`cwd` are the currently effective one among them; the
   * list comes from the effective workspace state and follows it after a tool switches. `device`/`name` come from
   * references in the effective config and are absent when the config changed or a reference dangles -- readers
   * treat that as "unknown".
   */
  list: AgentWorkspaceEntry[];
}

/** One item of the space list: the id, this agent's working directory inside it, and the device and name the config declared. */
export interface AgentWorkspaceEntry {
  root_uri?: string;
  cwd_uri?: string;
  id: string;
  cwd: string;
  /** The referenced device id (`config.devices.list[].id`). */
  device?: string;
  /** The display name declared in the config; absent when it declared none. */
  name?: string;
}

/** Model context usage (SV-09). The whole field is null while there is no effective config, and then it is absent here. */
export interface ContextUsage {
  /** Complete successful usage plus subsequent messages; otherwise the current native request estimate. */
  used: number | null;
  window: number;
  compact_at: number;
  /** Absent in older engines. */
  basis?: 'usage' | 'estimate';
  /** False when the estimate omits unknown media footprints or has unattributed input. */
  complete?: boolean;
  /** The current request could not be projected; used remains unknown. */
  reason?: 'projection_unavailable';
}

/** Committed usage of this agent only. The hit rate is a fraction of total prompt tokens. */
export interface UsageTotals {
  prompt_tokens: number | null;
  completion_tokens: number | null;
  cached_tokens: number | null;
  cache_hit_rate: number | null;
}

/** The speed of the last successful model call (SV-09). Both nullable fields are null when there were no streaming fragments. */
export interface LastCall {
  prompt_tokens?: number | null;
  cached_tokens?: number | null;
  cache_creation_tokens?: number | null;
  /** From request dispatch to the first streaming fragment (thinking counts). */
  first_token_ms: number | null;
  /** From request dispatch to the first **content** fragment; null when there is no content (pure tool call / empty answer).
   *  The difference from first_token_ms is the thinking duration -- declared by the engine, not computed by the product. */
  text_first_ms: number | null;
  duration_ms: number;
  /** Null when the provider did not report output usage; zero means a measured zero. */
  completion_tokens: number | null;
  /** Output tokens per second over the full request, including time to first token. */
  tokens_per_s: number | null;
}

/** The agent state snapshot (SV-09): replaced whole. Preparation is pushed through live (mcp_prepare). */
export interface CompletedRun { run_id: string; outcome: string; ended_at: number | null }

export interface WaitItem extends PendingItem { agent_id: string; reviewer: string; awaiting: string }
export interface WaitsSnapshot { rev: number; items: WaitItem[] }
export interface AgentStatusSummary {
  metadata: MessageMetadata | null;
  rev: number; status: "idle" | "running"; run_id: string | null; suspended: boolean;
  last_outcome: AgentSnapshot["last_outcome"];
  last_completed: CompletedRun | null;
}
/** Committed activity and lifecycle returned by the session-scoped status read. */
export interface SessionStatusSummary {
  readonly rev: number;
  readonly working: boolean;
  readonly agent_rev: number;
  readonly last_completed: Readonly<CompletedRun & { outcome: "completed"; ended_at: number }> | null;
  readonly last_outcome: "completed" | "failed" | "interrupted" | null;
  readonly last_activity_at: number | null;
  readonly attention: readonly Readonly<{
    agent_id: string;
    block_id: string;
    kind: "approval" | "question";
  }>[];
}

export type SessionStatusReadItem = {
  readonly session_id: string;
  readonly result: "ok";
  readonly activity: "idle" | "running";
  readonly main_agent_id: string;
  readonly pending_block_count: number;
} & (
  | { readonly lifecycle: "active"; readonly summary: SessionStatusSummary }
  | { readonly lifecycle: "archived" }
) | { readonly session_id: string; readonly result: "not_found" };
export interface SessionStatusReadResponse { readonly items: readonly SessionStatusReadItem[] }

/** Safe display preview after applying every unread inbox config in arrival order (SV-09).
 * Execution and config_request_id remain unchanged until intake. No credentials or raw config. */
export interface PendingAgentConfig {
  request_id: string | null;
  model: AgentModel | null;
  permission: AgentPermission | null;
  workspace: AgentWorkspace | null;
  context: { window: number; compact_at: number };
}

export interface AgentSnapshot {
  /** Static final-origin references from this fork's copied prefix; [] when none. Not executable children. */
  inherited_subagents: InheritedSubagent[];
  /** Producer-declared policy of the latest read child config; null/absent for legacy or main agents. */
  permission_policy?: 'inherit' | 'custom' | null;
  /** Product creation data for main agents; child permission source follows each internally delivered config intake. */
  metadata: MessageMetadata | null;
  last_completed?: CompletedRun | null;
  rev: number;
  status: "running" | "idle";
  run_id: string | null;
  last_title: string | null;
  last_outcome: string | null;
  suspended: boolean;
  /** The current step number; the same number as on timeline entries and live items. */
  step: number;
  stage: AgentStage | null;
  tool_sources: ToolSourceResult[];
  /** Which product request delivered the current effective config; null while there is no effective config. */
  config_request_id: string | null;
  /** null when no unread config remains; original fields still describe applied execution config. */
  pending_config: PendingAgentConfig | null;
  model: AgentModel | null;
  permission: AgentPermission | null;
  workspace: AgentWorkspace | null;
  context_usage: ContextUsage | null;
  last_call: LastCall | null;
  run_usage?: UsageTotals | null;
  session_usage?: UsageTotals | null;
}

/** The subagent snapshot (SV-10): items are the same rows as the subagent list. */
export interface SubagentsSnapshot {
  rev: number;
  items: AgentState[];
}

/** The background process snapshot (SV-11): items are the same rows as the background process list. */
export interface ProcessesSnapshot {
  rev: number;
  items: ProcessRow[];
}

/** One block awaiting a product answer (SV-12). reason and request appear only on approvals, block only on tool waits. */
export interface PendingItem {
  agent_id?: string;
  block_id: string;
  kind: "approval" | "wait";
  call_id: string;
  run_id: string | null;
  deadline: number | null;
  /** The verdict layer's basis: a flat object of scalars (source, decision, disposition, reason, ...). */
  reason?: Record<string, unknown>;
  /** The structured decision request the product renders (never assembled from the tool arguments). */
  request?: ApprovalRequest;
  block?: { kind: string; payload: unknown };
}

/** What to decide and why (SV-12). question.kind and basis.code are closed enums; unknown names fall back to the engine's own sentences. */
export interface ApprovalRequest {
  tool: { name: string; title: string; arguments: Record<string, unknown> };
  question: {
    kind: "write" | "edit" | "read" | "bash" | "bash_escape" | "generic";
    params: { object?: string; intent?: string; title?: string };
  };
  basis: { code: string; params: { path?: string; root?: string; axis?: "read" | "write"; rule_index?: number } };
  /** The engine's own English sentence, used when the kind is not recognised. */
  question_text: string;
  /** The engine's own English sentence for the reason, used when the code is not recognised. */
  why_text: string;
  /** A request to run outside the sandbox: a heavier decision the question itself names. */
  escalated: boolean;
}

/** The pending snapshot (SV-12): replaced whole. */
export interface PendingSnapshot {
  rev: number;
  items: PendingItem[];
}

/** The documents changed by one commit (SV-03). The five snapshots, the live document and timeline entries each carry their own rev. */
export interface DocsEvent {
  agent_id: string;
  rev: number;
  timeline?: TimelineItem[];
  inbox?: InboxSnapshot;
  agent?: AgentSnapshot;
  subagents?: SubagentsSnapshot;
  processes?: ProcessesSnapshot;
  pending?: PendingSnapshot;
  waits?: WaitsSnapshot;
  /**
   * A whole volatile document supplied by the observation snapshot. Opening,
   * committed-doc recovery and periodic reconciliation may all carry it; when
   * present it replaces live state independently of the committed revision.
   */
  live?: LiveDocument;
}

/* ---------- devices (DO-01) ---------- */

/**
 * Request-owned device definition, never an engine resource catalogue.
 * id is a local reference. Local uses the trusted host Runtime, HTTP uses base_url,
 * and WS uses the engine-issued stable endpoint. Addressing never grants operation authority.
 */
export type DeviceDefinition = ({
  type: "http";
  /** Product-supplied expected Device ID for this request. Checked before sending the Device bearer. */
  device_id?: HttpDeviceExpectedId;
  /** Public CA PEM bundle for HTTPS. Replaces the system roots for this device. */
  tls_ca_pem?: HttpDeviceTlsCaPem;
} | {
  type: "local" | "ws";
  device_id?: never;
  tls_ca_pem?: never;
}) & {
  /** Product-defined reference, unique only within the request configuration. */
  id: string;
  /** Absolute request data root on the selected device, not an access boundary. */
  root: string;
  /** HTTP-only device address. */
  base_url?: string;
  /** WS-only stable opaque engine address, reused on reconnect; not a credential. */
  endpoint?: string;
  /** HTTP/WS operation credential encrypted for the engine (CF-17). */
  token?: { $enc: string };
  /** Conversation-scoped Agent script settings. Never inherited by interactive terminals, MCP or file operations. */
  exec?: { env?: Record<string, string | { $enc: string }> };
};

/**
 * A workspace definition (DO-01): the product surface has no session config to reference, so the `device` field
 * carries the complete device definition directly (not a reference). `path` is the workspace root.
 */
export interface WorkspaceDefinition {
  id: string;
  /** The workspace root: where this space's working directory starts. */
  path: string;
  /** The complete device definition (embedded, not a reference). */
  device: DeviceDefinition;
}


export interface ProbeResponse {
  reachable: boolean;
  latency_ms?: number;
  protocol_version?: number;
  capabilities?: DeviceFacts;
  system_info?: Record<string, unknown>;
  root?: string;
  error?: string;
  detail?: string;
}

export interface FileEntry {
  name: string;
  type: "file" | "dir";
  size: number;
  modified_at: string;
}

export interface FilesListResult {
  path: string;
  ok: boolean;
  entries?: FileEntry[];
  error?: string;
}

export interface FileStat {
  exists: boolean;
  /** Device-declared real absolute path, including when exists is false. */
  resolved_path: string;
  type?: "file" | "dir";
  size?: number;
  modified_at?: string;
  content_hash?: string;
}

export interface FilesStatResult {
  path: string;
  ok: boolean;
  stat?: FileStat;
  error?: string;
}

export interface FilesWriteResponse {
  size: number;
  content_hash: string;
  modified_at: string;
}

export interface FilesReadResult {
  /** Raw bytes (16 MiB per call at most, DO-06). */
  bytes: Uint8Array;
  /** The X-File-Size response header: the total file length, to continue reading from offset. */
  fileSize: number;
}

export interface ExecRequest {
  request_id?: string;
  command: string;
  cwd?: string;
  timeout_ms?: number;
  /** Product-owned command sandbox policy; omitted means the device default. */
  apply_sandbox?: boolean;
  sandbox_paths?: Record<string, unknown>;
  outside_sandbox?: boolean;
}

export interface ExecResponse {
  exit_code: number | null;
  output: string;
  truncated: boolean;
  timed_out: boolean;
}

/* ---------- background processes ---------- */

export interface ProcessRow {
  agent_id: string;
  process_id: string;
  device: string;
  note: string;
  /** 启动命令与工作目录，历史登记为空串。 */
  command?: string;
  cwd?: string;
  /** Registration time: **epoch seconds** (float), the same basis as the engine's other timestamps (`occurred_at`,
   *  a live entry's `started_at`, a subagent's `started_at`).
   *  This was once declared `string`, which was a type mistake -- the engine has never sent an ISO string, and a
   *  product parsing it as ISO only gets NaN. To display it, multiply the seconds by 1000 to get milliseconds. */
  registered_at: number;
}

export type ProcessState = "running" | "exited" | "completed" | "failed" | "stopped" | "lost" | "unknown";

/** One declared start and its factual status; copied fork history grants no ownership. */
export interface ProcessRecord extends ProcessRow {
  call_id: string;
  /** Still present in the engine registry; this alone does not establish liveness. */
  registered: boolean;
  /** exited means Device confirmed exit but the engine has no settlement yet. */
  state: ProcessState;
  /** True only when a registered process's authorized Device confirms running. */
  active: boolean;
  /** Device-declared spawn time, in epoch seconds. Missing historical evidence is null. */
  started_at?: number | null;
  /** Device-declared exit time, in epoch seconds; never the engine settlement or consumption time. */
  finished_at?: number | null;
  /** Device-measured monotonic elapsed milliseconds; use this value rather than subtracting wall-clock times. */
  duration_ms?: number | null;
}

export interface ProcessDirectoryEntry extends ProcessRecord {
  revision: number;
}

export interface ProcessDirectoryPage {
  entries: ProcessDirectoryEntry[];
  before: string | null;
}

export interface ProcessDirectoryOpening {
  registered: ProcessDirectoryPage;
  history: ProcessDirectoryPage;
  observation_cursor: string;
}

export interface ProcessDirectoryReset {
  reset: { reason: "directory_changed" };
}

export interface ProcessDirectoryChanges {
  entries: ProcessDirectoryEntry[];
  observation_cursor: string;
}

export type ProcessDirectoryEvent =
  | { event: "changes"; data: ProcessDirectoryChanges }
  | { event: "reset"; data: ProcessDirectoryReset["reset"] }
  | { event: "closed"; data: { reason: "authorization_revoked" | "session_unavailable" | "engine_unavailable" } };

export interface StopProcessResponse {
  status: "stopped" | "not_found" | "already_ended";
  /** Original Runtime ended: settled lost, without claiming OS process cleanup. */
  reason?: "runtime_ended";
}

/** Process log bytes (DO-13): base_offset explicitly declares gaps; file_snapshot uses one fixed physical file view. Original-stream cursors cannot resume a new file observation; reopen it with offset=0. */
export type ProcessLogEvent =
  | { type: "log"; data: string; base_offset?: number; next_offset: number; mode?: "file_snapshot" }
  | { type: "end"; reason: "exited" | "device_unreachable" }
  | { type: "error"; code: string; detail?: string };

/* ---------- liveness ---------- */

export interface HealthResponse {
  ok: boolean;
  store: "ok" | "unreachable";
  components: Record<string, string>;
}

/** One raw journal row (a debug read surface): type/seq/payload handed back unchanged. */
export interface JournalRow {
  seq: number;
  type: string;
  run_id: string | null;
  /** The step number stamped by the commit port (step.started starts at 1; null for non-step behaviour). */
  step: number | null;
  source_key: string | null;
  occurred_at: number | null;
  payload: Record<string, unknown>;
}

export interface JournalResponse {
  session_id: string;
  agent_id: string;
  items: JournalRow[];
  page: { has_more: boolean; next_before_seq: number | null };
}
