/* Error model: a closed catalogue of engine rejections (code + retryable + category + recovery).
 *
 * Two layers of errors:
 * - EngineError: an engine rejection ({"error", "detail"}, with a closed error-code catalogue, 05-sdk/errors.md).
 *   The product branches on code; retryable is false unless resend safety is explicitly declared.
 * - TransportError / ProtocolError: transport-layer failures (cannot connect, wrong response shape).
 *
 * Truthful shapes (not_found / not_active / already_handled) are 200 responses, not errors --
 * handle them as return values, never throw. */

export const ERROR_CODES = [
  "UNAUTHORIZED",
  "FORBIDDEN",
  "ENGINE_UNAVAILABLE",
  "RESULT_UNKNOWN",
  "PAYLOAD_TOO_LARGE",
  "CONTEXT_TOO_LARGE",
  "INVALID_ARGUMENT",
  "INVALID_BACKGROUND",
  "INVALID_CONFIG",
  "AGENT_NOT_FOUND",
  // The single-child stop entry rejects primary agents. Use /sessions/stop for
  // the primary agent; stopping it leaves children running (SK-05, S-06).
  "NOT_A_SUBAGENT",
  "RUN_NOT_FOUND",
  "STORAGE_CORRUPTED",
  "JOURNAL_FORMAT_UNSUPPORTED",
  "SESSION_NOT_FOUND",
  "REQUEST_CONFLICT",
  "INPUT_NOT_FOUND",
  "BLOCK_NOT_FOUND",
  "MODEL_CONFIG_REQUIRED",
  "AGENT_BUSY",
  "ARCHIVE_BLOCKED",
  "ARCHIVE_DELETE_DISABLED",
  "SESSION_NOT_ARCHIVED",
  // Operations that need a hot session (stop, withdraw, approve, send) are refused with 400
  // once the session is archived; unarchive first (SK-07, AR-01).
  "SESSION_ARCHIVED",
  "DEVICE_UNAVAILABLE",
  "DEVICE_UNREACHABLE",
  "DEVICE_TLS_VERIFICATION_FAILED",
  "DEVICE_NOT_FOUND",
  "DEVICE_UNSUPPORTED",
  "PATH_NOT_FOUND",
  "PATH_EXISTS",
  "NOT_A_FILE",
  "NOT_A_DIRECTORY",
  "FILE_CONFLICT",
  "PROCESS_NOT_FOUND",
  "PROCESS_LOG_UNAVAILABLE",
  "NOT_FOUND",
] as const;

export type ErrorCode = (typeof ERROR_CODES)[number];

export type ErrorCategory = "auth" | "input" | "state" | "device" | "transport" | "protocol";

export type ErrorRecovery = "none" | "retry" | "reconnect" | "fix_input" | "check_device";

export type DispatchStage = "not_sent" | "sent";
export type ResultCertainty = "not_executed" | "unknown" | "known";
export type ResendSafety = "safe" | "unknown";

export interface BackgroundErrorDetails {
  path: string;
  reason: "invalid_message" | "duplicate_tool_call_id" | "duplicate_tool_result" | "unmatched_tool_result" | "unclosed_tool_calls";
  missing_tool_call_ids?: string[];
}

export interface ArchiveErrorDetails {
  activity: "idle" | "running";
  pending_block_count: number;
  queued_input_count: number;
}

export interface EngineErrorOptions {
  retryable?: boolean;
  dispatch_stage?: DispatchStage;
  result_certainty?: ResultCertainty;
  backgroundDetails?: BackgroundErrorDetails;
  archiveDetails?: ArchiveErrorDetails;
}

/** The single exception shape thrown for an engine rejection (4xx/5xx with an error code). */
export class EngineError extends Error {
  /** A closed code from the error-code catalogue; the product branches on it. */
  readonly code: ErrorCode;
  /** The one-line explanation the engine supplies. */
  readonly detail: string;
  /** HTTP status code. */
  readonly status: number;
  readonly backgroundDetails?: BackgroundErrorDetails;
  readonly archiveDetails?: ArchiveErrorDetails;
  /** Safe resend is a request-level declaration, never derived from HTTP status. */
  readonly retryable: boolean;
  readonly dispatch_stage?: DispatchStage;
  readonly result_certainty?: ResultCertainty;

  constructor(code: ErrorCode, detail: string, status: number, options: EngineErrorOptions = {}) {
    super(`${code}: ${detail}`);
    this.name = "EngineError";
    this.code = code;
    this.detail = detail;
    this.status = status;
    this.backgroundDetails = options.backgroundDetails;
    this.archiveDetails = options.archiveDetails;
    this.dispatch_stage = options.dispatch_stage;
    this.result_certainty = options.result_certainty;
    this.retryable = options.retryable === true && options.result_certainty !== "unknown";
  }

  get category(): ErrorCategory {
    return categoryOf(this.code);
  }

  get recovery(): ErrorRecovery {
    return recoveryOf(this.code);
  }
}

/** The SDK itself refused to start HTTP dispatch. A paired Engine error uses EngineError. */
export class DeviceMutationNotSentError extends EngineError {
  constructor(code: ErrorCode, detail: string, status: number) {
    super(code, detail, status, { dispatch_stage: "not_sent", result_certainty: "not_executed" });
  }
}

export function unconfirmedDeviceMutation(): EngineError {
  return new EngineError("RESULT_UNKNOWN", "The Device operation may have executed. Check the Device before issuing another request.",
    503, { dispatch_stage: "sent", result_certainty: "unknown" });
}

/** A connection failure does not prove whether the peer executed a request. */
export class TransportError extends Error {
  readonly retryable: boolean;
  readonly cause?: unknown;
  readonly resendSafety: ResendSafety;

  constructor(message: string, cause?: unknown, resendSafety: ResendSafety = "unknown") {
    super(message);
    this.name = "TransportError";
    this.cause = cause;
    this.resendSafety = resendSafety;
    this.retryable = resendSafety === "safe";
  }

  get category(): ErrorCategory {
    return "transport";
  }

  get recovery(): ErrorRecovery {
    return "reconnect";
  }
}

/** The response violates the contract (not JSON, missing fields, 200 but not an event stream): retrying usually does not help. */
export class ProtocolError extends Error {
  readonly retryable = false;

  constructor(message: string) {
    super(message);
    this.name = "ProtocolError";
  }

  get category(): ErrorCategory {
    return "protocol";
  }

  get recovery(): ErrorRecovery {
    return "none";
  }
}

function categoryOf(code: ErrorCode): ErrorCategory {
  if (code === "UNAUTHORIZED" || code === "FORBIDDEN") return "auth";
  if (code.startsWith("DEVICE_") || code.startsWith("PATH_") || code.startsWith("FILE_") ||
      code === "NOT_A_FILE" || code === "NOT_A_DIRECTORY" || code === "PROCESS_NOT_FOUND" ||
      code === "PROCESS_LOG_UNAVAILABLE") return "device";
  if (code === "INVALID_ARGUMENT" || code === "INVALID_BACKGROUND" || code === "INVALID_CONFIG" || code === "PAYLOAD_TOO_LARGE") return "input";
  return "state";
}

function recoveryOf(code: ErrorCode): ErrorRecovery {
  if (code === "DEVICE_UNAVAILABLE" || code === "DEVICE_UNREACHABLE" || code === "RESULT_UNKNOWN" ||
      code === "DEVICE_TLS_VERIFICATION_FAILED") return "check_device";
  if (code === "UNAUTHORIZED" || code === "FORBIDDEN") return "none";
  if (code === "INVALID_ARGUMENT" || code === "INVALID_BACKGROUND" || code === "INVALID_CONFIG" || code === "PAYLOAD_TOO_LARGE") return "fix_input";
  return "none";
}
