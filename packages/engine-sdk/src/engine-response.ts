/* The one translation of an engine HTTP response into the SDK error model (SK-09, CF-16).
 *
 * Every entry that speaks the engine's `{"error", "detail"}` protocol goes through here -- the
 * `Http` base of AnywhereClient and the anonymous product registration -- so a caller branches on
 * `EngineError.code` at every entry instead of matching message text. A non-2xx without a usable
 * error code is a ProtocolError; a 2xx that is not JSON is a ProtocolError as well. Truthful
 * shapes (not_found / not_active / already_handled) are 200 responses and are never thrown here. */
import {
  EngineError, ProtocolError, TransportError, ERROR_CODES,
  type ArchiveErrorDetails, type BackgroundErrorDetails, type ErrorCode,
} from "./errors.js";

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

/** Unified error translation: non-2xx with an error code -> EngineError; a wrong shape -> ProtocolError. */
export async function parseEngineResponse<T>(response: Response): Promise<T> {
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
