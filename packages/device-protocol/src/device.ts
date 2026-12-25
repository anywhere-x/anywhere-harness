import type { DeviceFacts, ExecPolicy, TerminalCloseResult, TerminalInputResult, TerminalOpenResult, TerminalStatusResult, TerminalStreamEvent } from "./index.js";

export type DeviceAuthorizationContext = import('./generated.js').AuthAuthContext;
/** Public clients must capture a complete producer-owned context; never infer a user/session. */
export interface DeviceContextOptions {authContext:DeviceAuthorizationContext;}
/** Only a trusted device-host controller may opt into its actual local host control context. Never a wire option. */
export interface TrustedHostContextOptions {trustedHostControl:true;}
export interface DeviceExecOptions extends ExecPolicy {
  cwd?: string;
  timeoutMs?: number;
  maxOutputBytes?: number;
  /** Extra literal environment values for this execution only. */
  env?: Record<string, string>;
}
export interface DeviceExecResult {
  exit_code: number | null;
  output: string;
  truncated: boolean;
  timed_out: boolean;
}
export interface TerminalOpenOptions extends ExecPolicy {
  cols: number;
  rows: number;
  root?: string;
  cwd?: string;
  env?: Record<string, string>;
}
export interface TerminalRuntimeIdentity { stableDeviceId: string; runtimeInstanceId: string; }
export interface TerminalRuntimeEnded { terminal_id: string; device_id: string; runtime_instance_id: string; state: 'lost'; reason: 'runtime_ended'; }
export interface TerminalResizeOptions {/** Explicit producer-owned decimal sequence (product terminal-row CAS); Local host may allocate from its shared runtime controller when absent. */resizeSeq?:string;}
export interface TerminalInputOptions {
  /** Cancel pending dispatch or receipt observation. Once sent, input may have reached the PTY. */
  signal?: AbortSignal;
}
export interface TerminalOutputOptions {
  /** Continue after replay, yielding new PTY bytes until exit or cancellation. Default false returns one snapshot. */
  follow?: boolean;
  /** Cancels observation only; never closes the PTY. */
  signal?: AbortSignal;
  /** Called before any output after the Runtime accepts this exact follow request. Never called for a snapshot or rejection. */
  onEstablished?: () => void;
}
export interface FileWriteIdentity { request_id: string; device_id?: string; runtime_instance_id?: string; }
export interface FileWriteOptions {
  /** Publish atomically only if the destination does not exist. */
  createNew?: boolean;
  requestId?: string;
  root?: string;
}
export interface DeviceFiles {
  read(path: string, options?: { root?: string; offset?: number; length?: number }): Promise<{ bytes: Uint8Array; size: number }>;
  write(path: string, bytes: Uint8Array, options?: FileWriteOptions): Promise<Record<string, unknown>>;
  stat(path: string, options?: { root?: string; withHash?: boolean }): Promise<Record<string, unknown>>;
  list(path: string, options?: { root?: string }): Promise<Record<string, unknown>>;
  mkdir(path: string, options?: { root?: string }): Promise<Record<string, unknown>>;
  delete(path: string, options?: { root?: string }): Promise<Record<string, unknown>>;
  move(from: string, to: string, options?: { root?: string; overwrite?: boolean }): Promise<Record<string, unknown>>;
}
/** Transport-independent device operations. Connection credentials and listener lifecycle are not device operations. */
export interface Device {
  readonly deviceId: string;
  readonly root?: string;
  withRoot(root: string): Device;
  /** Independent immutable source/authorization view; shares the same physical runtime/identity pin. */
  withContext(authContext:DeviceAuthorizationContext):Device;
  capabilities(): Promise<DeviceFacts>;
  readonly files: DeviceFiles;
  exec(command: string, options?: DeviceExecOptions): Promise<DeviceExecResult>;
  /** Undefined command opens the device's own default interactive shell. */
  terminalOpen(command: string | undefined, options: TerminalOpenOptions): Promise<TerminalOpenResult>;
  /** Device-owned lifecycle facts; does not read or consume any output. */
  terminalStatus(terminalId: string): Promise<TerminalStatusResult>;
  /** Observe the original Runtime; never rebind its PTY or imply OS cleanup. */
  terminalRuntimeStatus(terminalId: string, original: TerminalRuntimeIdentity): Promise<TerminalStatusResult | TerminalRuntimeEnded>;
  terminalInput(terminalId: string, inputId: string, data: Uint8Array, options?: TerminalInputOptions): Promise<TerminalInputResult>;
  terminalResize(terminalId: string, cols: number, rows: number, options?:TerminalResizeOptions): Promise<Record<string, unknown>>;
  terminalOutput(terminalId: string, offset?: number, options?: TerminalOutputOptions): AsyncGenerator<TerminalStreamEvent>;
  terminalClose(terminalId: string): Promise<TerminalCloseResult>;
}
