/* SSE framing and one connection. Recovery policy belongs to the consumer.
 * lastEventId is an explicitly acknowledged position, never the parser position. */
import { ProtocolError, TransportError } from "./errors.js";
import type { Http } from "./http.js";
import type { ObservationFrame } from "./observation.js";
import type { ProcessDirectoryEntry, ProcessDirectoryEvent, ProcessLogEvent } from "./types.js";
import agentStreamSchema from "./generated/agent-stream-contract.js";

export const AGENT_STREAM_LIMITS = Object.freeze(agentStreamSchema["x-limits"]);
export const MAX_SSE_FRAME_BYTES = AGENT_STREAM_LIMITS.max_frame_bytes;
export interface SseFrame<E> { event: E; eventId?: string }

/** General SSE parser, also used for process logs. lastId is only the parsed position. */
export class SseParser<E> {
  private line = "";
  private data: string[] = [];
  private name = "";
  private id: string | undefined;
  private bytes = 0;
  private first = true;
  private afterCR = false;
  private lastEventId = "";
  private readonly encoder = new TextEncoder();

  constructor(private readonly build: (event: string, data: string) => E | null) {}

  get lastId(): string { return this.lastEventId; }

  feed(chunk: string): E[] { return Array.from(this.frames(chunk), frame => frame.event); }

  /** Lazy parsing keeps an unconsumed frame from affecting the consumer's cursor.
   * final resolves a trailing CR at EOF; an unfinished data frame is not dispatched. */
  *frames(chunk: string, final = false): Generator<SseFrame<E>> {
    if (this.first && chunk.length) {
      this.first = false;
      if (chunk[0] === "\uFEFF") chunk = chunk.slice(1);
    }
    let start = 0;
    for (let index = 0; index < chunk.length; index++) {
      const char = chunk[index];
      if (this.afterCR) {
        this.afterCR = false;
        // Account for CRLF before dispatch, including a split frame terminator.
        if (char === "\n") this.count(1);
        const frame = this.endLine();
        if (frame) yield frame;
        if (char === "\n") { start = index + 1; continue; }
      }
      if (char !== "\r" && char !== "\n") continue;
      this.append(chunk.slice(start, index));
      this.count(1);
      start = index + 1;
      if (char === "\r") this.afterCR = true;
      else {
        const frame = this.endLine();
        if (frame) yield frame;
      }
    }
    this.append(chunk.slice(start));
    if (final && this.afterCR) {
      this.afterCR = false;
      const frame = this.endLine();
      if (frame) yield frame;
    }
  }

  private endLine(): SseFrame<E> | undefined {
    const line = this.line;
    this.line = "";
    if (line === "") {
      const name = this.name;
      const data = this.data;
      const id = this.id;
      this.name = ""; this.data = []; this.id = undefined; this.bytes = 0;
      if (id !== undefined) this.lastEventId = id;
      if (!data.length) return;
      const event = this.build(name || "message", data.join("\n"));
      if (event !== null) return { event, ...(id === undefined ? {} : { eventId: id }) };
    } else if (!line.startsWith(":")) {
      const colon = line.indexOf(":");
      const field = colon < 0 ? line : line.slice(0, colon);
      let value = colon < 0 ? "" : line.slice(colon + 1);
      if (value.startsWith(" ")) value = value.slice(1);
      if (field === "data") this.data.push(value);
      else if (field === "event") this.name = value;
      else if (field === "id" && !value.includes("\0")) this.id = value;
    }
  }

  private count(bytes: number): void {
    this.bytes += bytes;
    if (this.bytes > MAX_SSE_FRAME_BYTES) throw new ProtocolError("SSE frame exceeds the UTF-8 byte limit");
  }
  private append(text: string): void {
    if (text.length > MAX_SSE_FRAME_BYTES) throw new ProtocolError("SSE frame exceeds the UTF-8 byte limit");
    const previous = this.line.charCodeAt(this.line.length - 1);
    const next = text.charCodeAt(0);
    const joinedSurrogate = previous >= 0xD800 && previous <= 0xDBFF && next >= 0xDC00 && next <= 0xDFFF;
    this.count(this.encoder.encode(text).byteLength - (joinedSurrogate ? 2 : 0));
    this.line += text;
  }
}

const object = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value);
const revision = (value: unknown): value is number => Number.isSafeInteger(value) && (value as number) >= 0;

function buildProcessLogEvent(event: string, data: string): ProcessLogEvent | null {
  if (event === "error") {
    try {
      const parsed: unknown = JSON.parse(data);
      if (!parsed || typeof parsed !== "object" || !("code" in parsed)
        || typeof parsed.code !== "string" || !parsed.code) return null;
      return { type: "error", code: parsed.code,
        ...("detail" in parsed && typeof parsed.detail === "string" ? { detail: parsed.detail } : {}) };
    } catch { return null; }
  }
  if (event === "end") {
    try {
      const parsed = JSON.parse(data) as { reason: "exited" | "device_unreachable" };
      return { type: "end", reason: parsed.reason };
    } catch {
      return { type: "end", reason: "exited" };
    }
  }
  if (event === "log") {
    try {
      const parsed: unknown = JSON.parse(data);
      if (!object(parsed) || typeof parsed.data !== "string" || !revision(parsed.next_offset)
        || parsed.base_offset !== undefined && (!revision(parsed.base_offset) || parsed.base_offset > parsed.next_offset)
        || parsed.mode !== undefined && parsed.mode !== "file_snapshot") return null;
      return { type: "log", data: parsed.data, next_offset: parsed.next_offset,
        ...(parsed.base_offset === undefined ? {} : { base_offset: parsed.base_offset }),
        ...(parsed.mode === undefined ? {} : { mode: parsed.mode }) };
    } catch {
      return null;
    }
  }
  return null;
}

export interface ConnectOptions {
  signal?: AbortSignal;
  /** On reconnect, pass back the id the server gave, unchanged (Last-Event-ID, shaped like `version-pipe position`). */
  lastEventId?: string;
}

/** Select a declared startup without encoding its identity into the process id. */
export interface ProcessLogOptions extends ConnectOptions {
  callId?: string;
}

/** A single SSE connection. Only acknowledge advances its recovery cursor. */
export interface SseConnection<E> {
  events: AsyncGenerator<E>;
  acknowledge(event: E): void;
  /** Last successfully acknowledged frame id; initially the supplied resume cursor. */
  lastEventId(): string;
  /** Close the connection (unsubscribing is part of correctness, SV-03). Idempotent. */
  close(): Promise<void>;
}

type SseHttp = Pick<Http, "url" | "fetchFn" | "authHeaders" | "parse">;

async function openSse<E>(
  http: SseHttp,
  path: string,
  body: Record<string, unknown>,
  parser: SseParser<E>,
  options: ConnectOptions,
  validateFrame?: (frame: SseFrame<E>) => true | void,
): Promise<SseConnection<E>> {
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    ...http.authHeaders,
  };
  const initialId = options.lastEventId ?? "";
  if (initialId) headers["Last-Event-ID"] = initialId;

  let response: Response;
  try {
    response = await http.fetchFn(http.url(path), {
      method: "POST",
      headers,
      body: JSON.stringify(body),
      signal: options.signal,
    });
  } catch (cause) {
    throw new TransportError(`event stream connection failed: ${path}`, cause, "safe");
  }
  if (!response.ok) {
    // AGENT_NOT_FOUND / PROCESS_NOT_FOUND and friends are rejected as JSON 400 (they never become an event stream)
    await http.parse<never>(response);
    throw new ProtocolError("the engine rejected the event stream request without an error code");
  }
  if (!response.body) throw new ProtocolError("the event stream response has no body");
  const mediaType = response.headers.get("Content-Type")?.split(";")[0]?.trim();
  if (mediaType && mediaType !== "text/event-stream") {
    throw new ProtocolError(`the event stream response is not text/event-stream: ${mediaType}`);
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let closed = false;
  let acknowledged = initialId;
  let pending: SseFrame<E> | undefined;
  const aborted = (): void => { void close(); };
  options.signal?.addEventListener("abort", aborted, { once: true });
  if (options.signal?.aborted) aborted();

  async function* events(): AsyncGenerator<E> {
    try {
      for (;;) {
        let result: ReadableStreamReadResult<Uint8Array>;
        try { result = await reader.read(); }
        catch (cause) { throw new TransportError("event stream interrupted", cause, "safe"); }
        let text: string;
        try { text = decoder.decode(result.value, { stream: !result.done }); }
        catch { throw new ProtocolError("event stream contains invalid UTF-8"); }
        for (const frame of parser.frames(text, result.done)) {
          const terminal = validateFrame?.(frame);
          if (object(frame.event) && frame.eventId !== undefined) {
            Object.assign(frame.event, { eventId: frame.eventId });
          }
          pending = frame;
          if (terminal) await close();
          yield frame.event;
          pending = undefined;
          if (terminal) return;
        }
        if (result.done) return;
      }
    } finally {
      pending = undefined;
      await close();
    }
  }

  function acknowledge(event: E): void {
    if (!pending || pending.event !== event) throw new ProtocolError("only the currently delivered SSE event can be acknowledged");
    if (pending.eventId !== undefined) acknowledged = pending.eventId;
  }

  async function close(): Promise<void> {
    if (closed) return;
    closed = true;
    options.signal?.removeEventListener("abort", aborted);
    await reader.cancel().catch(() => {});
  }

  return { events: events(), acknowledge, lastEventId: () => acknowledged, close };
}

const SESSION_OBSERVATION_CLOSE_REASONS = [
  "access_revoked",
  "protocol_error",
  "storage_corrupted",
  "journal_format_unsupported",
  "stream_unavailable",
] as const;

export type SessionObservationCloseReason = typeof SESSION_OBSERVATION_CLOSE_REASONS[number];

export function sessionObservationCloseReason(data: unknown): SessionObservationCloseReason | undefined {
  if (!object(data) || Object.keys(data).length !== 1) return undefined;
  return SESSION_OBSERVATION_CLOSE_REASONS.find(reason => reason === data.reason);
}

export function connectSessionUpdates(
  http: SseHttp,
  path: string,
  sessionId: string,
  cursor: string,
  signal?: AbortSignal,
  agentId?: string,
): Promise<SseConnection<ObservationFrame>> {
  if (agentId !== undefined && (typeof agentId !== "string" || !agentId.trim())) {
    return Promise.reject(new TypeError("session observation agent_id must be a non-blank string"));
  }
  const parser = new SseParser<Omit<ObservationFrame, "id"> & { id?: string }>((event, data) => {
    switch (event) {
      case "update": case "live_snapshot": case "live": case "live_remove": case "reset": case "closed":
        try { return { event, data: JSON.parse(data) }; }
        catch { throw new ProtocolError("session SSE data is not JSON"); }
      default: throw new ProtocolError(`unknown session SSE event: ${event}`);
    }
  });
  return openSse(http, path, {
    session_id: sessionId, observation_cursor: cursor, ...(agentId === undefined ? {} : { agent_id: agentId }),
  }, parser, { signal },
    ({ event, eventId }) => {
      if (event.event === "update") {
        if (!eventId?.trim()) throw new ProtocolError("session update requires an observation cursor");
        event.id = eventId;
      } else if (eventId !== undefined) {
        throw new ProtocolError("only a session update can carry an observation cursor");
      }
      if (event.event === "closed") {
        if (sessionObservationCloseReason(event.data) === undefined) {
          throw new ProtocolError("invalid session SSE close reason");
        }
        return true;
      }
    });
}

export function connectProcessDirectory(
  http: SseHttp,
  sessionId: string,
  cursor: string,
  signal?: AbortSignal,
): Promise<SseConnection<ProcessDirectoryEvent>> {
  const parser = new SseParser<ProcessDirectoryEvent>((event, raw) => {
    let data: unknown;
    try { data = JSON.parse(raw); }
    catch { throw new ProtocolError("process directory SSE data is not JSON"); }
    if (object(data)) {
      if (event === "changes" && typeof data.observation_cursor === "string"
        && data.observation_cursor.length > 0 && Array.isArray(data.entries)
        && data.entries.every(isProcessDirectoryEntry)) {
        return { event, data: { entries: data.entries, observation_cursor: data.observation_cursor } };
      }
      if (event === "reset" && data.reason === "directory_changed") {
        return { event, data: { reason: data.reason } };
      }
      if (event === "closed" && (data.reason === "authorization_revoked"
        || data.reason === "session_unavailable" || data.reason === "engine_unavailable")) {
        return { event, data: { reason: data.reason } };
      }
    }
    throw new ProtocolError("invalid process directory SSE event");
  });
  return openSse(http, "/v1/sessions/processes/directory/updates", {
    session_id: sessionId, observation_cursor: cursor,
  }, parser, { signal }, frame => {
    if (frame.event.event !== "changes") return true;
  });
}

function isProcessDirectoryEntry(value: unknown): value is ProcessDirectoryEntry {
  return object(value) && revision(value.revision) && typeof value.agent_id === "string"
    && typeof value.process_id === "string" && typeof value.call_id === "string"
    && typeof value.device === "string" && typeof value.note === "string"
    && (value.command === undefined || typeof value.command === "string")
    && (value.cwd === undefined || typeof value.cwd === "string")
    && typeof value.registered_at === "number" && typeof value.registered === "boolean"
    && typeof value.active === "boolean"
    && ["running", "exited", "completed", "failed", "stopped", "lost", "unknown"].includes(String(value.state));
}

/** The process log stream (DO-13): POST /v1/sessions/processes/log. A single connection;
 * offset is the resume point (it is part of the protocol, so no event id is needed).
 * After the end event the peer closes the stream; the log stream does not judge the process outcome (the outcome only comes from the device notification). */
export function connectProcessLog(
  http: Http,
  sessionId: string,
  agentId: string,
  processId: string,
  offset = 0,
  options: ProcessLogOptions = {},
): Promise<SseConnection<ProcessLogEvent>> {
  const parser = new SseParser(buildProcessLogEvent);
  return openSse(
    http,
    "/v1/sessions/processes/log",
    { session_id: sessionId, agent_id: agentId, process_id: processId, offset, call_id: options.callId },
    parser,
    options,
  );
}
