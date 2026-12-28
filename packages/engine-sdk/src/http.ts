/* The HTTP base: a fetch wrapper + auth injection + error translation.
 *
 * - Under SK-09 the injector supplies the product JWT in Authorization: Bearer.
 *   The engine derives the caller's product ID from that verified JWT.
 * - Error translation: {"error", "detail"} -> EngineError (code is a catalogue code, or a Device
 *   producer's open code on the Device entries); a network failure ->
 *   TransportError; a non-JSON 2xx -> ProtocolError. Truthful shapes (not_found / not_active and
 *   friends) are 200 responses and are never thrown here.
 * - SSE and raw byte reads do not go through here (they need a streaming body), but they share the same auth injector.
 * - Paths consist only of a resource name and an action name (SK-12): session/agent/process ids, device definitions
 *   and pagination cursors all go into the request body; read endpoints are POST too. No query-parameter assembly here. */
import { parseDeviceJson } from "@anywhere-x/device-protocol";
import {
  DeviceMutationNotSentError, EngineError, ProtocolError, TransportError,
  unconfirmedDeviceMutation, ERROR_CODES, type ArchiveErrorDetails, type BackgroundErrorDetails, type ErrorCode,
} from "./errors.js";
import { signJwt, type ProductJwtOptions } from "./product-auth.js";

function parseBackgroundErrorDetails(value: unknown): BackgroundErrorDetails {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new ProtocolError("invalid background error details");
  }
  const { path, reason, missing_tool_call_ids: ids } = value as Record<string, unknown>;
  const validReason = reason === "invalid_message" || reason === "duplicate_tool_call_id" ||
    reason === "duplicate_tool_result" || reason === "unmatched_tool_result" || reason === "unclosed_tool_calls";
  if (typeof path !== "string" || !/^\/background_messages(?:\/|$)/.test(path) || !validReason) {
    throw new ProtocolError("invalid background error details");
  }
  if (reason === "unclosed_tool_calls") {
    if (!Array.isArray(ids) || ids.length === 0 || !ids.every(id => typeof id === "string" && id.trim() !== "")) {
      throw new ProtocolError("invalid missing background tool call IDs");
    }
    return { path, reason, missing_tool_call_ids: ids };
  }
  if (ids !== undefined) throw new ProtocolError("unexpected missing background tool call IDs");
  return { path, reason };
}

function parseArchiveErrorDetails(value: unknown): ArchiveErrorDetails {
  if (value === null || typeof value !== "object" || Array.isArray(value) || Object.keys(value).length !== 3) {
    throw new ProtocolError("invalid archive blocker details");
  }
  const { activity, pending_block_count, queued_input_count } = value as Record<string, unknown>;
  if ((activity !== "idle" && activity !== "running") ||
      typeof pending_block_count !== "number" || !Number.isSafeInteger(pending_block_count) || pending_block_count < 0 ||
      typeof queued_input_count !== "number" || !Number.isSafeInteger(queued_input_count) || queued_input_count < 0) {
    throw new ProtocolError("invalid archive blocker details");
  }
  return { activity, pending_block_count, queued_input_count };
}

export type AuthInjector = () => Record<string, string>;

/** A static Bearer key injector (used by a product backend). */
export function bearerAuth(token: string): AuthInjector {
  return () => ({ Authorization: `Bearer ${token}` });
}

/** No auth (injected by the proxy layer when a product backend forwards; healthz is anonymous). */
export function noAuth(): AuthInjector {
  return () => ({});
}

/** Signs a fresh product JWT for every request using an explicitly
 * validated identity snapshot. Captures that snapshot without auto-refresh. */
export function jwtAuth(privateKeyPem: string, productId: string, options: ProductJwtOptions): AuthInjector {
  const captured = { ...options };
  // Reject incomplete/legacy identity input at construction, before any request.
  signJwt(privateKeyPem, productId, captured);
  return () => ({ Authorization: `Bearer ${signJwt(privateKeyPem, productId, captured)}` });
}

export interface ClientOptions {
  baseUrl: string;
  auth: AuthInjector;
  fetch?: typeof fetch;
  timeoutMs?: number;
  /** Explicit trusted product selection for direct engine Device operations. */
  authorizationContextId?: string;
}

export class Http {
  private readonly options: ClientOptions;

  constructor(options: ClientOptions) {
    this.options = options;
  }

  get authHeaders(): Record<string, string> {
    return this.options.auth();
  }

  get fetchFn(): typeof fetch {
    return this.options.fetch ?? fetch;
  }

  get baseUrl(): string {
    return this.options.baseUrl.replace(/\/+$/, "");
  }

  async json<T>(
    method: string,
    path: string,
    body?: unknown,
    extraHeaders?: Record<string, string>,
    resendSafety: "safe" | "unknown" = "unknown",
    signal?: AbortSignal,
  ): Promise<T> {
    const url = this.url(path);
    const headers = { "Content-Type": "application/json", ...this.authHeaders, ...extraHeaders };
    let response: Response;
    try {
      const deadline = this.options.timeoutMs ? AbortSignal.timeout(this.options.timeoutMs) : undefined;
      response = await this.fetchFn(url, {
        method,
        headers,
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: signal && deadline ? AbortSignal.any([signal, deadline]) : signal ?? deadline,
      });
    } catch (cause) {
      throw new TransportError(`requesting the engine failed: ${method} ${url}`, cause, resendSafety);
    }
    return this.parse<T>(response);
  }

  /** Only the original POST can supply a result for a Device mutation. */
  async deviceMutationJson<T>(
    path: string,
    body: unknown,
    result: (fields: Record<string, unknown>) => T | undefined,
  ): Promise<T> {
    const url = this.url(path);
    let init: RequestInit;
    try {
      init = {
        method: "POST",
        headers: { "Content-Type": "application/json", ...this.authHeaders },
        body: JSON.stringify(body),
        signal: this.options.timeoutMs ? AbortSignal.timeout(this.options.timeoutMs) : undefined,
        redirect: "error",
      };
    } catch {
      throw new DeviceMutationNotSentError("INVALID_ARGUMENT", "Could not prepare the Device request", 400);
    }

    let response: Response;
    let value: unknown;
    try {
      response = await this.fetchFn(url, init);
      const type = response.headers.get("Content-Type")?.split(";")[0].trim().toLowerCase();
      if (response.redirected || type !== "application/json" ||
          (response.status !== 200 && (response.status < 400 || response.status > 599))) {
        void response.body?.cancel().catch(() => {});
      } else {
        const text = new TextDecoder("utf-8", { fatal: true }).decode(await response.arrayBuffer());
        value = parseDeviceJson(text);
      }
    } catch {
      throw unconfirmedDeviceMutation();
    }

    if (value === null || typeof value !== "object" || Array.isArray(value)) throw unconfirmedDeviceMutation();
    const fields = value as Record<string, unknown>;
    if (response.status === 200) {
      const accepted = result(fields);
      if (accepted === undefined) throw unconfirmedDeviceMutation();
      return accepted;
    }

    const { error, detail, dispatch_stage, result_certainty } = fields;
    if (Object.keys(fields).length !== 4 || typeof error !== "string" || !/^[A-Z][A-Z0-9_]{0,79}$/.test(error)
      || typeof detail !== "string" || !(dispatch_stage === "not_sent" || dispatch_stage === "sent")
      || !(result_certainty === "not_executed" || result_certainty === "unknown" || result_certainty === "known")
      || (dispatch_stage === "not_sent" && result_certainty !== "not_executed")) {
      throw unconfirmedDeviceMutation();
    }
    throw new EngineError(error, detail, response.status, { dispatch_stage, result_certainty });
  }

  /** Assembles only a resource name and an action name (SK-12): identifiers, device definitions and cursors all live in the request body. */
  url(path: string): string {
    return this.baseUrl + (path.startsWith("/") ? path : `/${path}`);
  }

  /** Unified error translation: non-2xx with an error code -> EngineError; a wrong shape -> ProtocolError. */
  async parse<T>(response: Response): Promise<T> {
    let text: string;
    try {
      text = await response.text();
    } catch (cause) {
      throw new TransportError("reading the engine response failed; execution outcome is unknown", cause);
    }
    let parsed: unknown = undefined;
    if (text) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = undefined;
      }
    }
    if (!response.ok) {
      if (parsed && typeof parsed === "object" && "error" in parsed) {
        const body = parsed as { error: unknown; detail?: unknown; details?: unknown; dispatch_stage?: unknown; result_certainty?: unknown };
        if (body.error !== null && typeof body.error === "object" && !Array.isArray(body.error)) {
          const { code, message, details } = body.error as Record<string, unknown>;
          if (typeof code !== "string" || !ERROR_CODES.includes(code as ErrorCode) || typeof message !== "string") {
            throw new ProtocolError(`invalid engine error envelope: HTTP ${response.status}`);
          }
          const backgroundDetails = code === "INVALID_BACKGROUND" ? parseBackgroundErrorDetails(details) : undefined;
          const archiveDetails = code === "ARCHIVE_BLOCKED" ? parseArchiveErrorDetails(details) : undefined;
          throw new EngineError(code as ErrorCode, message, response.status, { backgroundDetails, archiveDetails });
        }
        const stage = body.dispatch_stage;
        const certainty = body.result_certainty;
        if ((stage !== undefined || certainty !== undefined) &&
            (!(["not_sent", "sent"] as unknown[]).includes(stage) ||
             !(["not_executed", "unknown", "known"] as unknown[]).includes(certainty))) {
          throw new ProtocolError("invalid producer-declared device execution evidence");
        }
        if (typeof body.error === "string") {
          if (body.details !== undefined) {
            throw new ProtocolError("unexpected details in a flat engine error");
          }
          throw new EngineError(body.error, typeof body.detail === "string" ? body.detail : "", response.status, {
            dispatch_stage: stage as "not_sent" | "sent" | undefined,
            result_certainty: certainty as "not_executed" | "unknown" | "known" | undefined,
          });
        }
      }
      throw new ProtocolError(`the engine returned an unexpected error shape: HTTP ${response.status} ${text.slice(0, 200)}`);
    }
    if (text && parsed === undefined) {
      throw new ProtocolError(`the engine returned a non-JSON body: HTTP ${response.status}`);
    }
    return parsed as T;
  }
}
