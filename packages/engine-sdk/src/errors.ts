/* Error model: a closed catalogue of engine rejections plus the open device-producer codes (code + retryable + category + recovery).
 *
 * Two layers of errors:
 * - EngineError: an engine rejection ({"error", "detail"}, with a closed error-code catalogue, 05-sdk/errors.md).
 *   The product branches on code; retryable is false unless resend safety is explicitly declared.
 *   The catalogue (ERROR_CODES) is closed, but not every envelope carries a catalogue code: the
 *   Device operation entries (/v1/devices/*) forward the Device producer's own code, which the
 *   contract declares as an open pattern (05-sdk/contracts/result-certainty.schema.json,
 *   device_mutation_failure.error). `EngineError.code` is therefore typed open; whether a code is
 *   in the catalogue is answered by `ERROR_CODES.includes`, never by the type.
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
  // Capacity the engine or a Device reserved for one operation is temporarily used up;
  // the operation was not sent and a retry may succeed (05-sdk/errors.md).
  "RESOURCE_EXHAUSTED",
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

/** Any code an engine rejection may carry: a catalogue code, or a Device producer's open code. */
export type EngineErrorCode = ErrorCode | (string & {});

/** `transient`: capacity or availability that a later request may not meet; `unknown`: no catalogue entry. */
export type ErrorCategory = "auth" | "input" | "state" | "device" | "transport" | "protocol" | "transient" | "unknown";

export type ErrorRecovery = "none" | "retry" | "reconnect" | "fix_input" | "check_device" | "unknown";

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
  /** The code as the engine sent it: a catalogue code, or a Device producer's open code. The product branches on it. */
  readonly code: EngineErrorCode;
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

  constructor(code: EngineErrorCode, detail: string, status: number, options: EngineErrorOptions = {}) {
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
  constructor(code: EngineErrorCode, detail: string, status: number) {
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

/* Device producer codes the engine forwards verbatim on /v1/devices/* (product_device/mod.rs,
 * `device_detail` / `status`). They are not catalogue entries; this table only gives them a
 * category and a recovery so an unlisted code is never misreported as a `state` problem. */
const DEVICE_AUTH_CODES = ["PERMISSION_DENIED", "AUTHORIZATION_REVOKED", "CREDENTIAL_INVALID", "CREDENTIAL_ROTATED"];
const DEVICE_PROTOCOL_CODES = ["DEVICE_PROTOCOL_VIOLATION", "DEVICE_PROTOCOL_INCOMPATIBLE"];
/* A code is either a catalogue entry (ERROR_CODES) or an open Device code here, never both.
 * RESOURCE_EXHAUSTED moved into the catalogue (05-sdk/errors.md); its category and recovery
 * are decided below as the catalogue codes are, with the same answers as before. */
const TRANSIENT_CODES = [];

function categoryOf(code: string): ErrorCategory {
  if (code === "UNAUTHORIZED" || code === "FORBIDDEN" || DEVICE_AUTH_CODES.includes(code)) return "auth";
  if (code.startsWith("DEVICE_") || code.startsWith("PATH_") || code.startsWith("FILE_") ||
      code === "NOT_A_FILE" || code === "NOT_A_DIRECTORY" || code === "PROCESS_NOT_FOUND" ||
      code === "PROCESS_LOG_UNAVAILABLE") return "device";
  if (code === "INVALID_ARGUMENT" || code === "INVALID_BACKGROUND" || code === "INVALID_CONFIG" || code === "PAYLOAD_TOO_LARGE") return "input";
  if (code === "RESOURCE_EXHAUSTED") return "transient";
  if (!ERROR_CODES.includes(code as ErrorCode)) return "unknown";
  return "state";
}

function recoveryOf(code: string): ErrorRecovery {
  if (code === "DEVICE_UNAVAILABLE" || code === "DEVICE_UNREACHABLE" || code === "RESULT_UNKNOWN" ||
      code === "DEVICE_TLS_VERIFICATION_FAILED") return "check_device";
  if (code === "UNAUTHORIZED" || code === "FORBIDDEN" || DEVICE_AUTH_CODES.includes(code)) return "none";
  if (code === "INVALID_ARGUMENT" || code === "INVALID_BACKGROUND" || code === "INVALID_CONFIG" || code === "PAYLOAD_TOO_LARGE") return "fix_input";
  // A protocol violation is the device's answer, not the request's: check the device before another try.
  if (DEVICE_PROTOCOL_CODES.includes(code)) return "check_device";
  if (code === "RESOURCE_EXHAUSTED") return "retry";
  if (!ERROR_CODES.includes(code as ErrorCode)) return "unknown";
  return "none";
}
