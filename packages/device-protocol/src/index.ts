export * from './protocol.js';
export type { Device, DeviceFiles, FileWriteOptions, FileWriteIdentity, DeviceExecOptions, DeviceExecOutcome, DeviceCapabilities, TerminalOpenOptions, TerminalInputOptions, TerminalOutputOptions, TerminalResizeOptions, TerminalRuntimeIdentity, TerminalRuntimeEnded, DeviceAuthorizationContext, DeviceContextOptions, TrustedHostContextOptions } from "./device.js";

export type DeviceState = "opening" | "running" | "exited" | "closed" | "failed" | "lost";
export type SandboxKind = "seatbelt" | "bubblewrap" | "windows-acl-write" | "none";
export interface SandboxFeatures {
  read_deny: boolean;
  write_deny: boolean;
  multiple_write_roots: boolean;
  enforcement: "full" | "partial";
}

export type DeviceErrorCode =
  | import('./generated.js').DeviceError['code']
  | "DEVICE_PROTOCOL_TOO_OLD"
  | "DEVICE_PROTOCOL_VIOLATION"
  | "DEVICE_UNAVAILABLE"
  | "DEVICE_UNSUPPORTED"
  | "CREDENTIAL_INVALID"
  | "CREDENTIAL_ROTATED"
  | "INVALID_ARGUMENT"
  | "PATH_NOT_FOUND"
  | "PATH_EXISTS"
  | "NOT_A_DIRECTORY"
  | "NOT_A_FILE"
  | "FILE_CONFLICT"
  | "PROCESS_NOT_FOUND"
  | "TERMINAL_NOT_FOUND"
  | "TERMINAL_STATE_INVALID"
  | "TERMINAL_LOST"
  | "TERMINAL_OUTPUT_LOST";

export interface DeviceErrorBody {
  code: DeviceErrorCode;
  detail: string;
}

export class DeviceProtocolError extends Error {
  readonly code: DeviceErrorCode;
  readonly detail: string;

  constructor(code: DeviceErrorCode, detail: string) {
    super(detail);
    this.name = "DeviceProtocolError";
    this.code = code;
    this.detail = detail;
  }
}


/** What one local call to a device names: no protocol envelope, a root and optional correlation ids. */
interface LocalCall {
  request_id?: string;
  call_id?: string;
  root: string;
}

export interface ExecPolicy {
  apply_sandbox?: boolean;
  sandbox_paths?: Record<string, unknown>;
  outside_sandbox?: boolean;
}

export interface ExecRequest extends LocalCall, ExecPolicy {
  command: string;
  cwd?: string;
  timeout_ms: number;
  max_output_bytes?: number;
  background_on_budget?: boolean;
  /** Literal per-execution values, isolated from the device's own environment. */
  env?: Record<string, string>;
}

export interface TerminalOpenRequest extends LocalCall, ExecPolicy {
  /** Omit to open the device's default interactive shell. */
  command?: string;
  cwd?: string;
  cols: number;
  rows: number;
  /**
   * Extra environment variables for the spawned shell (applied last, so they win over the inherited environment).
   * Structured on purpose: values reach the PTY verbatim, with no shell quoting/escaping step in between.
   */
  env?: Record<string, string>;
}

export interface TerminalOpenResult {
  terminal_id: string;
  device_id: string;
  state: "running";
  cols: number;
  rows: number;
}

export interface TerminalStatusRequest {
  terminal_id: string;
}

export interface TerminalStatusResult {
  terminal_id: string;
  state: "running" | "exited" | "closed" | "failed" | "lost";
  cols: number;
  rows: number;
  exit_code?: number | null;
}

export interface TerminalInputRequest {
  terminal_id: string;
  input_id: string;
  data_base64: string;
}

export interface TerminalInputResult {
  terminal_id: string;
  input_id: string;
  accepted: true;
  duplicate: boolean;
}

export interface TerminalResizeRequest {
  terminal_id: string;
  request_id: string;
  cols: number;
  rows: number;
}

export interface TerminalOutputRequest {
  terminal_id: string;
  offset: number;
  /** Follow new output until the PTY ends or the HTTP connection is cancelled. Default false. */
  follow?: boolean;
}

export interface TerminalOutputEvent {
  event: "output";
  data_base64: string;
  /** Absolute byte position of the first byte in this frame. A newer value than requested declares truncation. */
  base_offset?: number;
  /** Absolute byte position following this frame; never resets when the bounded buffer drops old output. */
  next_offset: number;
}

export interface TerminalEndEvent {
  event: "end";
  state: "exited" | "closed" | "failed" | "lost";
  reason: string;
  exit_code?: number | null;
}

export type TerminalStreamEvent = TerminalOutputEvent | TerminalEndEvent;

export interface TerminalCloseRequest {
  terminal_id: string;
  request_id: string;
}

export interface TerminalCloseResult {
  terminal_id: string;
  state: "closed" | "exited" | "lost";
}

export interface SuccessEnvelope<T> {
  request_id?: string;
  ok: true;
  result: T;
}

export interface ErrorEnvelope {
  request_id?: string;
  ok: false;
  error: DeviceErrorBody;
}

export type ResponseEnvelope<T> = SuccessEnvelope<T> | ErrorEnvelope;

export function encodeJson(value: unknown): string {
  return JSON.stringify(value);
}

export function decodeJson<T>(text: string): T {
  try {
    return JSON.parse(text) as T;
  } catch (error) {
    throw new DeviceProtocolError("DEVICE_PROTOCOL_VIOLATION", `invalid JSON: ${error instanceof Error ? error.message : String(error)}`);
  }
}

export { FileWriteError, fileWriteCertainty } from './file-edit.js';
