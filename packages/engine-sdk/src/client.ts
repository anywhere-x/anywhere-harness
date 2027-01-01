/* AnywhereClient: the engine client for the product backend -- a convenience wrapper over the product-facing routes.
 *
 * It only translates, never decides (the same principle as the entry layer): no scheduling, no state caching, no
 * judgement on the engine's behalf. Paths consist only of a resource name and an action name (SK-12): session ids,
 * agent ids, process ids, device definitions and pagination cursors all go into the request body, and read
 * endpoints are POST too. The engine does not manage devices (DO-01): every device operation carries its own
 * `device` definition.
 * Every write operation fills in request_id automatically (the idempotency key); callers that want to control
 * retry semantics themselves pass it explicitly.
 * Streaming endpoints (event stream, process log) return an SseConnection, and breaking out unsubscribes. */
import { DeviceContractError, parseDeviceJson, validateDeviceDefinition, type FileWriteOptions } from "@anywhere-x/device-protocol";
import { EngineError, ProtocolError, TransportError } from "./errors.js";
import { assertFileWriteOptions } from "./file-write-options.js";
import { matchesFileWriteContent, unconfirmedFileWrite } from "./file-write-receipt.js";
import { bindEngineWsDevice, type EngineWsDevice } from "./engine-ws-device.js";
import { Http, type ClientOptions } from "./http.js";
import { fetchEngineTransportDiscovery, fetchProductIdentity, type EngineTransportDiscovery, type ProductIdentity } from "./engine-identity.js";
import { performProductKeyRotation, type ProductKeyRotationRequest, type ProductKeyRotationResponse } from "./product-rotation.js";
import { newRequestId } from "./request-id.js";
import { snapshotSessionInput } from "./request-config.js";
import { historyResetShape, openingShape, pageShape, runDetailShape, subagentPageShape, type ObservationFrame, type ObservationHistoryPage, type ObservationHistoryReset, type ObservationOpening, type ObservationRunDetail, type ObservationState, type ObservationSubagentPage } from "./observation.js";
import { observeSession } from "./session-observer.js";
import { connectProcessDirectory, connectProcessLog, connectSessionUpdates, type ProcessLogOptions, type SseConnection } from "./stream.js";
import type {
  AbandonProcessesRequest,
  AbandonProcessesResponse,
  ContextEntriesResponse,
  ExportBackgroundRequest,
  ExportBackgroundResponse,
  IncompleteTools,
  ContextResponse,
  CreateSessionNextRequest,
  CreateSessionNextResponse,
  DeviceDefinition,
  WorkspaceDefinition,
  ExecRequest,
  ExecResponse,
  FilesListResult,
  FilesReadResult,
  FilesStatResult,
  FilesWriteResponse,
  ForkSessionFromCheckpointRequest,
  ForkSessionFromCheckpointResponse,
  HealthResponse,
  HookDiagnosticsResponse,
  ProbeResponse,
  ProcessLogEvent,
  ProcessDirectoryChanges,
  ProcessDirectoryEvent,
  ProcessDirectoryOpening,
  ProcessDirectoryPage,
  ProcessDirectoryReset,
  RespondToSessionBlockRequest,
  RespondToSessionBlockResponse,
  RewindSessionFromCheckpointRequest,
  RewindSessionFromCheckpointResponse,
  SessionLifecycleReceipt,
  SessionLifecycleRequest,
  SessionArchiveRequest,
  StopProcessResponse,
  StopSessionRunRequest,
  StopSessionRunResponse,
  StopSubagentResponse,
  SubmitSessionInputRequest,
  SubmitSessionInputResponse,
  JournalResponse,
  MessageMetadata,
  SessionStatusReadResponse,
  SessionInputStatus,
  WithdrawSessionInputRequest,
  WithdrawSessionInputResponse,
} from "./types.js";

/** Fields of the request body that are not undefined (keys whose value is undefined simply do not appear). */
function body(fields: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(fields)) {
    if (value !== undefined) out[key] = value;
  }
  return out;
}

/** Validate before JSON.stringify can silently discard or rewrite product JSON data. */
function jsonObject<T extends MessageMetadata | null | undefined>(value: T, field = "metadata"): T {
  if (value == null) return value;
  const ancestors = new Set<object>();
  function copy(part: unknown): unknown {
    if (part === null || typeof part === "string" || typeof part === "boolean") return part;
    if (typeof part === "number" && Number.isFinite(part)) return part;
    if (typeof part !== "object" || part === null || ancestors.has(part)) {
      throw new TypeError(`${field} must contain only standard JSON values`);
    }
    const array = Array.isArray(part);
    if ((!array && Object.getPrototypeOf(part) !== Object.prototype && Object.getPrototypeOf(part) !== null)
        || Object.getOwnPropertySymbols(part).length > 0) {
      throw new TypeError(`${field} must contain only standard JSON objects`);
    }
    ancestors.add(part);
    try {
      if (array) return Array.from(part, item => copy(item));
      return Object.fromEntries(Object.entries(part).map(([key, item]) => [key, copy(item)]));
    } finally {
      ancestors.delete(part);
    }
  }
  if (typeof value !== "object" || Array.isArray(value)) {
    throw new TypeError(`${field} must be a JSON object or null`);
  }
  return copy(value) as T;
}

function toolPolicy(value: IncompleteTools = "complete"): IncompleteTools {
  if (value !== "complete" && value !== "omit" && value !== "preserve") {
    throw new TypeError("incomplete_tools must be complete, omit or preserve");
  }
  return value;
}

function creationBackground<T>(background: T): T {
  if (background == null) return background;
  if (!Array.isArray(background)) {
    throw new TypeError("background_messages must be an array or null");
  }
  return jsonObject({ messages: background }, "background_messages").messages as T;
}

export interface SessionSearchHit {
  session_id: string;
  run_id: string;
  item_id: string;
  kind: "input" | "assistant_message";
  snippet: string;
  snippet_offset: number;
  offset: number;
  length: number;
}

export class AnywhereClient {
  private readonly http: Http;
  private readonly authorizationContextId?: string;

  constructor(options: ClientOptions) {
    this.http = new Http({ ...options });
    this.authorizationContextId = options.authorizationContextId;
  }

  /** The trusted product explicitly selects this direct Device scope; it is
   * never derived from a JWT, workspace, device id or random session. */
  private requireDeviceAuthorization(): string {
    const id = this.authorizationContextId;
    if (typeof id !== "string" || !id.trim()) throw new ProtocolError("Direct Device calls require an explicit authorizationContextId");
    return id;
  }

  private deviceBody(fields: Record<string, unknown>): Record<string, unknown> {
    return body({ ...fields, authorization_context_id: this.requireDeviceAuthorization() });
  }

  /* ---------- liveness ---------- */

  // [operation: health]
  health(): Promise<HealthResponse> {
    return this.http.json<HealthResponse>("GET", "/healthz");
  }

  /* ---------- product registration and transport keys (CF-16/17) ---------- */

  /** The transport public key (anonymous): used to encrypt sensitive values in the config ($enc envelopes). */
  // [operation: getTransportKey]
  transportKey(): Promise<EngineTransportDiscovery> {
    return fetchEngineTransportDiscovery({ baseUrl: this.http.baseUrl, fetch: this.http.fetchFn });
  }

  /** Explicit normal identity read; never refreshes a failed business JWT. */
  // [operation: productIdentity]
  productIdentity(expected: { productId: string }): Promise<ProductIdentity> {
    return fetchProductIdentity({ baseUrl: this.http.baseUrl, fetch: this.http.fetchFn,
      authorization: new Headers(this.http.authHeaders).get("Authorization") ?? "", purpose: "normal",
      expectedProductId: expected.productId });
  }

  /** Public registration is available only when the host explicitly allows it.
   * Reusing product_id replaces its key while preserving product state. */
  // [operation: registerProduct]
  registerProduct(input: {
    name: string;
    product_id?: string;
  }): Promise<{
    product_id: string;
    name: string;
    private_key_pem: string;
    transport_public_key_pem: string;
  }> {
    return this.http.json("POST", "/v1/products", body({ name: input.name, product_id: input.product_id }));
  }

  /** Ordinary rotation is a stable CAS mutation, not a repeatable private-key download. */
  // [operation: rotateProductKey]
  rotateProductKey(request: ProductKeyRotationRequest, expectedProductId: string): Promise<ProductKeyRotationResponse> {
    return performProductKeyRotation({ baseUrl: this.http.baseUrl, fetch: this.http.fetchFn,
      authorization: new Headers(this.http.authHeaders).get("Authorization") ?? "", expectedProductId, request });
  }

  /* ---------- sessions and messages ---------- */

  // [operation: createSessionNext]
  async createSessionNext(request: CreateSessionNextRequest): Promise<CreateSessionNextResponse> {
    const { messages, inherit_context, background_messages } = request;
    if (inherit_context) toolPolicy(inherit_context.incomplete_tools);
    if ([messages, inherit_context, background_messages].filter(input => input != null).length > 1) {
      throw new TypeError("Choose only one background input");
    }
    return this.http.json("POST", "/sessions/create", {
      ...request,
      messages: messages === undefined ? undefined : jsonObject({ messages }, "messages").messages,
      inherit_context: inherit_context === undefined ? undefined : jsonObject({ inherit_context }, "inherit_context").inherit_context,
      background_messages: creationBackground(background_messages),
      metadata: jsonObject(request.metadata),
    });
  }

  // [operation: submitSessionInput]
  async submitSessionInput(request: SubmitSessionInputRequest): Promise<SubmitSessionInputResponse> {
    const submission = snapshotSessionInput(request);
    const requestId = submission.request_id;
    const receipt = await this.http.json<SubmitSessionInputResponse>("POST", "/sessions/inputs/submit", submission);
    if (receipt?.status !== "accepted" || typeof receipt.request_id !== "string" || !receipt.request_id.trim() ||
        (requestId !== undefined && receipt.request_id !== requestId)) {
      throw new ProtocolError("invalid input submission receipt");
    }
    return receipt;
  }

  // [operation: readSessionInput]
  async readSessionInput(sessionId: string, requestId: string): Promise<SessionInputStatus> {
    const receipt = await this.http.json<SessionInputStatus>(
      "POST", "/sessions/inputs/read", { session_id: sessionId, request_id: requestId }, undefined, "safe",
    );
    if (receipt?.request_id === requestId) {
      switch (receipt.status) {
        case "queued":
        case "read":
        case "unknown":
          if (Object.keys(receipt).length === 2) return receipt;
          break;
        case "rejected":
          if (receipt.error_code === "INVALID_CONFIG" && Object.keys(receipt).length === 3) return receipt;
          break;
      }
    }
    throw new ProtocolError("invalid session input status");
  }

  // [operation: withdrawSessionInput]
  async withdrawSessionInput(request: WithdrawSessionInputRequest): Promise<WithdrawSessionInputResponse> {
    const requestId = request.input_request_id;
    const receipt = await this.http.json<WithdrawSessionInputResponse>("POST", "/sessions/inputs/withdraw", request);
    if (receipt?.status !== "withdrawn" || typeof receipt.input_request_id !== "string" ||
        receipt.input_request_id !== requestId || !requestId.trim() || requestId.includes("\0") ||
        Object.keys(receipt).length !== 2) {
      throw new ProtocolError("invalid input withdrawal receipt");
    }
    return receipt;
  }

  // [operation: stopSessionRun]
  async stopSessionRun(request: StopSessionRunRequest): Promise<StopSessionRunResponse> {
    const runId = request.run_id;
    const receipt = await this.http.json<StopSessionRunResponse>("POST", "/sessions/stop", request);
    if ((receipt?.status !== "accepted" && receipt?.status !== "not_active") ||
        receipt.run_id !== runId || !runId.trim() || Object.keys(receipt).length !== 2) {
      throw new ProtocolError("invalid session stop receipt");
    }
    return receipt;
  }

  // [operation: respondToSessionBlock]
  async respondToSessionBlock(request: RespondToSessionBlockRequest): Promise<RespondToSessionBlockResponse> {
    const blockId = request.block_id;
    const receipt = await this.http.json<RespondToSessionBlockResponse>("POST", "/sessions/blocks/respond", request);
    if (receipt?.status !== "recorded" || receipt.block_id !== blockId || !blockId.trim() ||
        Object.keys(receipt).length !== 2) {
      throw new ProtocolError("invalid block response receipt");
    }
    return receipt;
  }

  /** Explicitly stop one subagent (S-06; stopping the primary agent goes through `stopSessionRun`).
   *
   * It returns as soon as the request is accepted: the real teardown happens when the stop delivery takes effect
   * (an already idle agent only has its delivery removed, O-04). Progress is read from the subagent view, not from
   * this return value. */
  // [operation: stopSubagent]
  stopSubagent(sessionId: string, agentId: string): Promise<StopSubagentResponse> {
    return this.http.json<StopSubagentResponse>(
      "POST",
      "/v1/sessions/subagents/stop",
      body({ session_id: sessionId, agent_id: agentId }),
    );
  }

  // [operation: forkSessionFromCheckpoint]
  async forkSessionFromCheckpoint(request: ForkSessionFromCheckpointRequest): Promise<ForkSessionFromCheckpointResponse> {
    const requestId = request.request_id ?? newRequestId();
    const response = await this.http.json<ForkSessionFromCheckpointResponse>(
      "POST", "/sessions/fork", { ...request, request_id: requestId },
    );
    if (response?.status !== "created" || response.request_id !== requestId ||
        typeof response.session_id !== "string" || !response.session_id.trim() ||
        typeof response.main_agent_id !== "string" || !response.main_agent_id.trim()) {
      throw new ProtocolError("the fork receipt does not match the request");
    }
    return response;
  }

  // [operation: rewindSessionFromCheckpoint]
  async rewindSessionFromCheckpoint(
    request: RewindSessionFromCheckpointRequest,
  ): Promise<RewindSessionFromCheckpointResponse> {
    const { session_id, request_id, checkpoint_id } = request;
    const receipt = await this.http.json<RewindSessionFromCheckpointResponse>(
      "POST", "/sessions/rewind", { session_id, request_id, checkpoint_id },
    );
    if (receipt?.status !== "rewound" ||
        typeof receipt.session_id !== "string" || !receipt.session_id.trim() || receipt.session_id !== session_id ||
        typeof receipt.request_id !== "string" || !receipt.request_id.trim() || receipt.request_id !== request_id ||
        Object.keys(receipt).length !== 3) {
      throw new ProtocolError("the rewind completion receipt does not match the request");
    }
    return receipt;
  }

  // [operation: archiveSessionNext]
  archiveSessionNext(request: SessionArchiveRequest): Promise<SessionLifecycleReceipt<"archived">> {
    const { close_active } = request;
    if (close_active !== undefined && typeof close_active !== "boolean") {
      return Promise.reject(new TypeError("close_active must be a boolean"));
    }
    return this.submitSessionLifecycle("/sessions/archive", "archived", request, close_active);
  }

  // [operation: restoreSession]
  restoreSession(request: SessionLifecycleRequest): Promise<SessionLifecycleReceipt<"restored">> {
    return this.submitSessionLifecycle("/sessions/restore", "restored", request);
  }

  // [operation: deleteSession]
  deleteSession(request: SessionLifecycleRequest): Promise<SessionLifecycleReceipt<"deleted">> {
    return this.submitSessionLifecycle("/sessions/delete", "deleted", request);
  }

  private async submitSessionLifecycle<Status extends "archived" | "restored" | "deleted">(
    path: string,
    status: Status,
    request: SessionLifecycleRequest,
    closeActive?: boolean,
  ): Promise<SessionLifecycleReceipt<Status>> {
    const { session_id, request_id } = request;
    const receipt = await this.http.json<SessionLifecycleReceipt<Status>>("POST", path, {
      session_id,
      request_id,
      ...(closeActive === undefined ? {} : { close_active: closeActive }),
    });
    if (receipt?.status !== status ||
        typeof receipt.session_id !== "string" || !receipt.session_id.trim() || receipt.session_id !== session_id ||
        typeof receipt.request_id !== "string" || !receipt.request_id.trim() || receipt.request_id !== request_id ||
        Object.keys(receipt).length !== 3) {
      throw new ProtocolError(`the completion receipt for ${path} does not match the request`);
    }
    return receipt;
  }

  // [operation: abandonProcesses]
  abandonProcesses(sessionId: string, request: AbandonProcessesRequest): Promise<AbandonProcessesResponse> {
    return this.http.json<AbandonProcessesResponse>(
      "POST",
      "/v1/sessions/processes/abandon",
      { ...request, session_id: sessionId },
    );
  }

  /* ---------- views ---------- */

  // [operation: readHookDiagnostics]
  readHookDiagnostics(sessionId: string, agentId: string): Promise<HookDiagnosticsResponse> {
    return this.http.json<HookDiagnosticsResponse>(
      "POST",
      "/sessions/hooks/diagnostics/read",
      { session_id: sessionId, agent_id: agentId },
    );
  }

  // [operation: readContext]
  context(sessionId: string, agentId: string): Promise<ContextResponse> {
    return this.http.json<ContextResponse>(
      "POST",
      "/v1/sessions/context",
      { session_id: sessionId, agent_id: agentId },
    );
  }

  /** Export from the active snapshot without building the model request or reading the journal. */
  async exportBackground(request: ExportBackgroundRequest): Promise<ExportBackgroundResponse> {
    return this.http.json("POST", "/v1/sessions/context", {
      session_id: request.session_id,
      agent_id: request.agent_id,
      incomplete_tools: toolPolicy(request.incomplete_tools),
      background_only: true,
    });
  }

  /** Active model-context messages only: no system prompt, wire projection, or product background metadata. */
  // [operation: readContextEntries]
  contextEntries(sessionId: string, agentId: string): Promise<ContextEntriesResponse> {
    return this.http.json<ContextEntriesResponse>(
      "POST",
      "/v1/sessions/context-entries",
      { session_id: sessionId, agent_id: agentId },
    );
  }

  // [operation: readSessionSubagents]
  async readSessionSubagents(
    sessionId: string,
    options: { after?: string; limit?: number; signal?: AbortSignal } = {},
  ): Promise<ObservationSubagentPage | ObservationHistoryReset> {
    const { after, limit, signal } = options;
    if (after !== undefined && (typeof after !== "string" || !after.trim())) {
      throw new TypeError("subagent page cursor must be a non-blank string");
    }
    if (limit !== undefined && (!Number.isInteger(limit) || limit < 1 || limit > 100)) {
      throw new TypeError("subagent page limit must be an integer from 1 to 100");
    }
    const value = await this.http.json<unknown>("POST", "/sessions/subagents/read",
      body({ session_id: sessionId, after, limit }), undefined, "safe", signal);
    if (historyResetShape(value) || subagentPageShape(value)) return value;
    throw new ProtocolError("invalid session subagent page");
  }

  // [operation: searchSessions]
  async searchSessions(sessionIds: readonly string[], query: string, options: { signal?: AbortSignal } = {}): Promise<{ hits: SessionSearchHit[] }> {
    const ids = new Set(sessionIds);
    if (!ids.size || ids.size > 32 || ids.size !== sessionIds.length || sessionIds.some(id => !id.trim())
        || !query.trim() || [...query].length > 128) throw new TypeError("invalid session search");
    const result = await this.http.json<{ hits: SessionSearchHit[] }>("POST", "/sessions/search",
      body({ session_ids: sessionIds, query }), undefined, "safe", options.signal);
    const counts = new Map<string, number>();
    if (!Array.isArray(result?.hits) || result.hits.some(hit => {
      if (!hit || !ids.has(hit.session_id)) return true;
      const count = (counts.get(hit.session_id) ?? 0) + 1;
      counts.set(hit.session_id, count);
      return count > 3 || typeof hit.item_id !== "string" || !hit.item_id.trim() || typeof hit.run_id !== "string" || !hit.run_id.trim()
        || !["input", "assistant_message"].includes(hit.kind) || typeof hit.snippet !== "string" || [...hit.snippet].length > 288
        || !Number.isSafeInteger(hit.offset) || hit.offset < 0 || !Number.isSafeInteger(hit.length) || hit.length < 1
        || !Number.isSafeInteger(hit.snippet_offset) || hit.snippet_offset < 0 || hit.snippet_offset > Math.min(80, hit.offset)
        || hit.snippet_offset + hit.length > [...hit.snippet].length;
    })) throw new ProtocolError("invalid session search response");
    return result;
  }

  // [operation: readSessionTimeline]
  readSessionTimeline(sessionId: string, options?: { agent_id?: string; before?: never; run_id?: never; limit?: number; expand_recent?: number; signal?: AbortSignal }): Promise<ObservationOpening>;
  readSessionTimeline(sessionId: string, options: { agent_id?: string; before: string; run_id?: never; limit?: number; signal?: AbortSignal }): Promise<ObservationHistoryPage | ObservationHistoryReset>;
  readSessionTimeline(sessionId: string, options: { agent_id?: string; run_id: string; before?: never; limit?: never; signal?: AbortSignal }): Promise<ObservationRunDetail>;
  async readSessionTimeline(
    sessionId: string,
    options: { agent_id?: string; before?: string; limit?: number; expand_recent?: number; run_id?: string; signal?: AbortSignal } = {},
  ): Promise<ObservationOpening | ObservationHistoryPage | ObservationHistoryReset | ObservationRunDetail> {
    const { agent_id, limit, expand_recent, before, run_id, signal } = options;
    if (agent_id !== undefined && (typeof agent_id !== "string" || !agent_id.trim())) {
      throw new TypeError("session observation agent_id must be a non-blank string");
    }
    if (run_id !== undefined) {
      if (typeof run_id !== "string" || !run_id.trim()) {
        throw new TypeError("session timeline run_id must be a non-blank string");
      }
      if (before !== undefined || limit !== undefined) {
        throw new TypeError("session timeline run_id cannot be combined with before or limit");
      }
    }
    if (limit !== undefined && (!Number.isInteger(limit) || limit < 1 || limit > 100)) {
      throw new TypeError("session timeline limit must be an integer from 1 to 100");
    }
    if (expand_recent !== undefined
      && (!Number.isInteger(expand_recent) || expand_recent < 0 || expand_recent > 100
        || before !== undefined || run_id !== undefined)) {
      throw new TypeError("session timeline expand_recent must be an integer from 0 to 100 and is only valid on the opening page");
    }
    const value = await this.http.json<unknown>("POST", "/sessions/timeline/read",
      body({ session_id: sessionId, agent_id, limit, expand_recent, before, run_id }), undefined, "safe", signal);
    if (run_id !== undefined) {
      if (runDetailShape(value, run_id) && (agent_id === undefined || value.run.agent_id === agent_id)) return value;
      throw new ProtocolError("invalid session timeline Run detail");
    }
    if (before === undefined) {
      if (openingShape(value) && value.snapshot.session_id === sessionId
        && (agent_id === undefined || value.snapshot.agent_id === agent_id)) return value;
      throw new ProtocolError("invalid session timeline opening");
    }
    if (historyResetShape(value)) return value;
    if (pageShape(value) && !("snapshot" in value) && !("observation_cursor" in value)
      && (agent_id === undefined || value.items.every(item =>
        item.agent_id === agent_id || (item.kind === "checkpoint" && item.agent_id === undefined)))) return value;
    throw new ProtocolError("invalid session history page");
  }

  /** Open one connection from a cursor obtained by applying an opening or update. */
  streamSessionUpdates(sessionId: string, cursor: string, options: { signal?: AbortSignal; agent_id?: string } = {}): Promise<SseConnection<ObservationFrame>> {
    return connectSessionUpdates(this.http, "/sessions/updates/subscribe", sessionId, cursor, options.signal, options.agent_id);
  }

  /** Observe one session starting at its first page. Abort the signal to cancel an active read.
   * onReady fires once per connection after applying the initial live snapshot.
   * onReconnect fires before a scheduled retry, including rebuilding after a reset. */
  // [operation: subscribeSessionUpdates]
  subscribeSessionUpdates(
    sessionId: string,
    options: { agent_id?: string; limit?: number; expand_recent?: number; signal?: AbortSignal; onReady?: () => void; onReconnect?: () => void } = {},
  ): AsyncGenerator<ObservationState, void> {
    const { agent_id, limit, expand_recent, signal, onReady, onReconnect } = options;
    return observeSession({
      readOpening: () => this.readSessionTimeline(sessionId, { agent_id, limit, expand_recent, signal }),
      connect: cursor => this.streamSessionUpdates(sessionId, cursor, { agent_id, signal }),
    }, sessionId, signal, onReady, onReconnect);
  }

  // [operation: readSessionStatuses]
  readSessionStatuses(
    sessionIds: readonly string[],
    options: { signal?: AbortSignal } = {},
  ): Promise<SessionStatusReadResponse> {
    return this.http.json<SessionStatusReadResponse>(
      "POST", "/sessions/status/read", { session_ids: [...sessionIds] }, undefined, "safe", options.signal,
    );
  }

  /** Raw journal rows (a debug read surface): journal rows paged by descending seq. */
  // [operation: readJournal]
  journal(
    sessionId: string,
    agentId: string,
    options: { limit?: number; before_seq?: number } = {},
  ): Promise<JournalResponse> {
    return this.http.json<JournalResponse>(
      "POST",
      "/v1/journal",
      body({
        session_id: sessionId,
        agent_id: agentId,
        limit: options.limit,
        before_seq: options.before_seq,
      }),
    );
  }

  /* ---------- devices (DO-01: the engine manages no devices, every request carries its own definition) ---------- */

  /** Bind one WebSocket workspace to this authenticated Engine client. */
  wsDevice(workspace: WorkspaceDefinition, options?: { assertCurrent?: () => void | Promise<void> }): EngineWsDevice {
    this.requireDeviceAuthorization();
    return bindEngineWsDevice(this, workspace, options?.assertCurrent);
  }

  // [operation: probeDevice]
  probeDevice(workspace: WorkspaceDefinition, options?: { capabilitiesOnly?: boolean }): Promise<ProbeResponse> {
    return this.http.json<ProbeResponse>("POST", "/v1/devices/probe",
      this.deviceBody({ workspace, capabilities_only: options?.capabilitiesOnly }));
  }

  // [operation: listDeviceFiles]
  filesList(workspace: WorkspaceDefinition, paths: string[]): Promise<{ results: FilesListResult[] }> {
    return this.http.json<{ results: FilesListResult[] }>(
      "POST",
      "/v1/devices/files/list",
      this.deviceBody({ workspace, paths }),
    );
  }

  // [operation: statDeviceFiles]
  filesStat(workspace: WorkspaceDefinition, paths: string[], withHash?: boolean): Promise<{ results: FilesStatResult[] }> {
    return this.http.json<{ results: FilesStatResult[] }>(
      "POST",
      "/v1/devices/files/stat",
      this.deviceBody({ workspace, paths, with_hash: withHash }),
    );
  }

  /** Read raw bytes by range (DO-06): 16 MiB per call at most, and fileSize is the total length. */
  // [operation: readDeviceFile]
  async filesRead(
    workspace: WorkspaceDefinition,
    path: string,
    offset?: number,
    length?: number,
  ): Promise<FilesReadResult> {
    const url = this.http.url("/v1/devices/files/read");
    const requestBody = this.deviceBody({ workspace, path, offset, length });
    let response: Response;
    try {
      response = await this.http.fetchFn(url, {
        method: "POST",
        headers: { "Content-Type": "application/json", ...this.http.authHeaders },
        body: JSON.stringify(requestBody),
      });
    } catch (cause) {
      throw new TransportError(`requesting the engine failed: POST ${url}`, cause);
    }
    if (!response.ok) {
      await this.http.parse<never>(response); // throws EngineError / ProtocolError
    }
    const sizeHeader = response.headers.get("X-File-Size");
    const fileSize = Number(sizeHeader);
    if (sizeHeader === null || !/^[0-9]+$/.test(sizeHeader) || !Number.isSafeInteger(fileSize)) {
      throw new ProtocolError("Engine file read is missing a valid X-File-Size");
    }
    try {
      return { bytes: new Uint8Array(await response.arrayBuffer()), fileSize };
    } catch (cause) {
      throw new TransportError("reading the engine file response failed", cause);
    }
  }

  /** Write raw bytes (DO-07): multipart/form-data with JSON metadata and raw bytes.
   * createNew requires atomic publication to a vacant destination. */
  // [operation: writeDeviceFile]
  async filesWrite(
    workspace: WorkspaceDefinition,
    path: string,
    bytes: Uint8Array,
    options: FileWriteOptions = {},
  ): Promise<FilesWriteResponse> {
    assertFileWriteOptions(options);
    if (!(bytes instanceof Uint8Array)) throw new DeviceContractError("INVALID_ARGUMENT", "File publication requires bytes");
    const identity = { request_id: options.requestId ?? newRequestId() };
    const payload = Buffer.from(bytes);
    const url = this.http.url("/v1/devices/files/write");
    const meta = this.deviceBody({
      workspace: options.root === undefined ? workspace : { ...workspace, path: options.root },
      path,
      ...identity,
      create_new: options.createNew,
    });
    const form = new FormData();
    form.append("meta", JSON.stringify(meta));
    form.append("content", new Blob([payload]), "content");
    const headers = this.http.authHeaders;
    let response: Response;
    let receipt: unknown;
    try {
      // FormData supplies the multipart boundary. A redirect must not repeat the publication.
      response = await this.http.fetchFn(url, { method: "POST", headers, body: form, redirect: "error" });
      receipt = parseDeviceJson(await response.text());
    } catch {
      throw unconfirmedFileWrite(identity);
    }
    if (receipt === null || typeof receipt !== "object" || Array.isArray(receipt)) throw unconfirmedFileWrite(identity);
    const fields = receipt as Record<string, unknown>;
    if (response.ok) {
      const result = { ...fields, ok: true };
      if (Object.keys(fields).length !== 3 || !validateDeviceDefinition("write_result", result)
        || !matchesFileWriteContent(receipt as FilesWriteResponse, payload)) {
        throw unconfirmedFileWrite(identity);
      }
      return receipt as FilesWriteResponse;
    }
    const { error, detail, dispatch_stage, result_certainty } = fields;
    if (response.status >= 400 && response.status <= 599 && Object.keys(fields).length === 4
      && typeof error === "string" && /^[A-Z][A-Z0-9_]{0,79}$/.test(error) && error !== "RESULT_UNKNOWN"
      && typeof detail === "string" && (dispatch_stage === "not_sent" || dispatch_stage === "sent")
      && result_certainty === "not_executed") {
      throw new EngineError(error, detail, response.status, { dispatch_stage, result_certainty });
    }
    throw unconfirmedFileWrite(identity);
  }

  // [operation: makeDeviceDir]
  filesMkdir(workspace: WorkspaceDefinition, path: string): Promise<{ status: string }> {
    return this.http.deviceMutationJson("/v1/devices/files/mkdir", this.deviceBody({ workspace, path }), fields =>
      Object.keys(fields).length === 1 && fields.status === "created" ? { status: fields.status } : undefined);
  }

  // [operation: deleteDevicePath]
  filesDelete(workspace: WorkspaceDefinition, path: string): Promise<{ deleted: boolean }> {
    return this.http.deviceMutationJson("/v1/devices/files/delete", this.deviceBody({ workspace, path }), fields =>
      Object.keys(fields).length === 1 && typeof fields.deleted === "boolean" ? { deleted: fields.deleted } : undefined);
  }

  // [operation: moveDevicePath]
  filesMove(
    workspace: WorkspaceDefinition,
    from: string,
    to: string,
    options: { overwrite?: boolean; requestId?: string } = {},
  ): Promise<{ status: string }> {
    const body = this.deviceBody({ workspace, from, to, overwrite: options.overwrite, request_id: options.requestId ?? newRequestId() });
    return this.http.deviceMutationJson("/v1/devices/files/move", body, fields =>
      Object.keys(fields).length === 1 && fields.status === "moved" ? { status: fields.status } : undefined);
  }

  // [operation: execDeviceCommand]
  exec(workspace: WorkspaceDefinition, request: ExecRequest): Promise<ExecResponse> {
    const body = this.deviceBody({ request_id: newRequestId(), ...request, workspace });
    return this.http.deviceMutationJson("/v1/devices/exec", body, fields => {
      const { exit_code, output, timed_out, truncated } = fields;
      if (Object.keys(fields).length !== 4 || typeof output !== "string" || typeof timed_out !== "boolean"
        || typeof truncated !== "boolean" || (exit_code !== null && !(typeof exit_code === "number" && Number.isSafeInteger(exit_code)))) {
        return undefined;
      }
      return { exit_code, output, timed_out, truncated };
    });
  }

  /* ---------- background processes ---------- */

  // [operation: readProcessDirectory]
  readProcessDirectory(sessionId: string): Promise<ProcessDirectoryOpening>;
  readProcessDirectory(sessionId: string, options: { before: string }): Promise<{ page: ProcessDirectoryPage } | ProcessDirectoryReset>;
  readProcessDirectory(sessionId: string, options: { observation_cursor: string }): Promise<ProcessDirectoryChanges | ProcessDirectoryReset>;
  readProcessDirectory(
    sessionId: string,
    options?: { before: string } | { observation_cursor: string },
  ): Promise<ProcessDirectoryOpening | { page: ProcessDirectoryPage } | ProcessDirectoryChanges | ProcessDirectoryReset> {
    return this.http.json("POST", "/v1/sessions/processes/directory", { session_id: sessionId, ...options });
  }

  // [operation: streamProcessDirectory]
  streamProcessDirectory(
    sessionId: string,
    cursor: string,
    signal?: AbortSignal,
  ): Promise<SseConnection<ProcessDirectoryEvent>> {
    return connectProcessDirectory(this.http, sessionId, cursor, signal);
  }

  // [operation: stopProcess]
  stopProcess(sessionId: string, agentId: string, processId: string, callId?: string): Promise<StopProcessResponse> {
    return this.http.json<StopProcessResponse>(
      "POST",
      "/v1/sessions/processes/stop",
      { session_id: sessionId, agent_id: agentId, process_id: processId, ...(callId === undefined ? {} : { call_id: callId }) },
    );
  }

  /** Process log SSE (DO-13): base_offset declares delivered byte ranges and gaps. Resume an available original stream with next_offset; file fallback requires a new offset=0 observation and declares mode=file_snapshot. */
  // [operation: streamProcessLog]
  processLog(
    sessionId: string,
    agentId: string,
    processId: string,
    offset?: number,
    options?: ProcessLogOptions,
  ): Promise<SseConnection<ProcessLogEvent>> {
    return connectProcessLog(this.http, sessionId, agentId, processId, offset, options);
  }
}
