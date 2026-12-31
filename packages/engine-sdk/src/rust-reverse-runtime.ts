import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process';
import { createHash } from 'node:crypto';
import { isAbsolute } from 'node:path';
import { homedir } from 'node:os';
import {
  assertDeviceIdentity, assertDeviceResponse, DEVICE_ENDPOINT_LIMITS, DEVICE_OPERATION_GRANTS, DEVICE_PROTOCOL_VERSION,
  DEVICE_REVERSE_IPC_VERSION,
  validateDeviceDefinition, type AuthAuthorizationEnvelope, type DeviceIdentity, type DeviceOperation,
  type DeviceRequest, type DeviceResponse,
} from '@anywhere-x/device-protocol';
import { IpcError, PrivateRpc } from './reverse-ipc.js';
import { isMcpToolCall } from './mcp-device-request.js';
import type { ReverseDeviceOptions, ReverseDeviceRuntimeAdapter } from './reverse-device.js';

export interface RustReverseDeviceOptions extends ReverseDeviceOptions {
  /** Absolute path to the trusted DeviceExecutor artifact selected by the host. */
  executablePath: string;
  /** Optional host scope anchor. Each STDIO MCP launch supplies and verifies its own cwd. */
  stdioMcp?: { cwd: string };
  /** Host policy for fixed HTTP MCP. Enabled unless explicitly restricted. */
  allowHttpMcp?: boolean;
}

type Initialization = {
  ipc_version: typeof DEVICE_REVERSE_IPC_VERSION;
  device_id: string;
  credential_sha256: string;
  operations: readonly string[];
  run: {
    allow_unsandboxed: boolean;
    enable_pty: boolean;
    allow_http_mcp: boolean;
    stdio_cwd: string;
  };
};


function nativeRoot(path: string): boolean {
  return process.platform === 'win32' ? /^[a-z]:[\\/]$/i.test(path) : path === '/';
}
const unavailable = () => new IpcError('DEVICE_UNAVAILABLE', 'Private Rust Device is unavailable');
const unsupported = () => new IpcError('DEVICE_UNSUPPORTED', 'The requested Rust reverse Device profile or scope is unavailable');
const incompatible = () => new IpcError('DEVICE_PROTOCOL_INCOMPATIBLE', 'Rust Device did not announce the expected IPC profile');

function startupFault(error: unknown): IpcError {
  const code = (error as { code?: unknown } | null)?.code;
  switch (code) {
    case 'DEVICE_PROTOCOL_TOO_OLD':
    case 'DEVICE_PROTOCOL_INCOMPATIBLE':
      return new IpcError(code, 'Private Rust Device announced an incompatible protocol');
    case 'DEVICE_UNSUPPORTED':
      return unsupported();
    case 'INVALID_ARGUMENT':
      return new IpcError(code, 'Private Rust Device rejected its initialization');
    default:
      return unavailable();
  }
}

/** The transport lives in Node. Each operation carries the original WS authority to Rust. */
export class RustReverseRuntime implements ReverseDeviceRuntimeAdapter {
  private readonly initialization: Initialization;
  private readonly lifetime = new AbortController();
  readonly signal = this.lifetime.signal;
  private child?: ChildProcessWithoutNullStreams;
  private exited?: Promise<number | null>;
  private rpc?: PrivateRpc;
  private starting?: Promise<DeviceIdentity>;
  private stopping?: Promise<void>;
  private usable = false;
  private closed = false;
  private failure?: IpcError;
  private observationControl: Promise<unknown> = Promise.resolve();
  private readonly observationAuthorities = new Map<string, AuthAuthorizationEnvelope>();

  private readonly executablePath: string;

  constructor(options: Omit<RustReverseDeviceOptions, 'getProductToken'>) {
    this.executablePath = options.executablePath;
    const { deviceId } = options;
    const { executablePath, scope, credential, enablePty, stdioMcp, allowHttpMcp } = options;
    if (typeof executablePath !== 'string' || !isAbsolute(executablePath) || executablePath.includes('\0')
      || !validateDeviceDefinition('id', deviceId)
      || typeof credential !== 'string' || !credential.length || !scope
      || !Array.isArray(scope.operations) || !scope.operations.includes('capabilities')
      || scope.operations.some(operation => !DEVICE_OPERATION_GRANTS.includes(operation as DeviceOperation))
      || typeof scope.allow_unsandboxed !== 'boolean'
      || (enablePty !== undefined && typeof enablePty !== 'boolean')
      || (allowHttpMcp !== undefined && typeof allowHttpMcp !== 'boolean')
      || [scope.read_roots, scope.write_roots, scope.deny_roots].some(roots => !Array.isArray(roots)
        || roots.some(root => typeof root !== 'string' || !isAbsolute(root) || root.includes('\0')))) {
      throw new IpcError('INVALID_ARGUMENT', 'Rust reverse Device requires a trusted executable, identity, credential and scope');
    }
    if (enablePty && !stdioMcp) throw unsupported();
    // Omitting the optional scope anchor must not turn a path-restricted
    // embedding into a whole-host command launcher.
    const launches = scope.operations.some(op => op === 'exec' || op === 'terminal.open' || op === 'mcp.open');
    if ((launches || stdioMcp !== undefined) && (!scope.read_roots.some(nativeRoot)
      || !scope.write_roots.some(nativeRoot) || scope.deny_roots.length)) throw unsupported();
    if (stdioMcp !== undefined && (!stdioMcp || typeof stdioMcp.cwd !== 'string'
      || !isAbsolute(stdioMcp.cwd) || stdioMcp.cwd.includes('\0'))) throw unsupported();
    // A missing STDIO anchor must not discard an explicit host restriction.
    // The anchor identifies the host policy, not an operation's working directory.
    this.initialization = {
      ipc_version: DEVICE_REVERSE_IPC_VERSION, device_id: deviceId,
      credential_sha256: createHash('sha256').update(credential).digest('hex'), operations: [...new Set(scope.operations)],
      run: {
        allow_unsandboxed: scope.allow_unsandboxed,
        enable_pty: enablePty === true,
        allow_http_mcp: allowHttpMcp ?? true,
        stdio_cwd: stdioMcp?.cwd ?? homedir(),
      },
    };
  }

  async identity(): Promise<DeviceIdentity> {
    if (this.closed) throw this.failure ?? unavailable();
    this.starting ??= this.start();
    const identity = await this.starting;
    if (!this.usable || this.closed) throw this.failure ?? unavailable();
    return { ...identity };
  }

  private async start(): Promise<DeviceIdentity> {
    const child = spawn(this.executablePath, ['reverse-ipc'], { windowsHide: true, stdio: 'pipe' });
    this.child = child;
    child.stderr.resume();
    this.exited = new Promise(resolve => child.once('close', code => resolve(code)));
    const { stdout: input, stdin: output } = child;
    let initialized = false;
    const rpc = new PrivateRpc(input, output, async () => {
      throw incompatible();
    }, () => {
      this.usable = false;
      // Allow startup to classify a receipt that arrived just before EOF.
      if (initialized) this.lifetime.abort(this.failure ?? unavailable());
      output.end();
      if (initialized && !this.closed) void this.close().catch(() => {});
    }, true);
    this.rpc = rpc;
    this.usable = true;
    child.once('error', () => rpc.close(unavailable()));
    child.once('exit', () => { if (initialized) rpc.close(unavailable()); });
    input.once('close', () => rpc.close(unavailable()));
    input.resume();
    try {
      if (input.destroyed || input.readableEnded || output.destroyed || output.writableEnded) throw unavailable();
      const reply: unknown = await rpc.request('initialize', this.initialization, 8_000);
      if (reply === null || typeof reply !== 'object' || !('identity' in reply)
        || !('ipc_version' in reply) || reply.ipc_version !== DEVICE_REVERSE_IPC_VERSION
        || Object.keys(reply).length !== 2) throw incompatible();
      assertDeviceIdentity(reply.identity);
      // Pairing is decided by the protocol version alone; no digest of the contract takes part.
      if (reply.identity.device_id !== this.initialization.device_id || reply.identity.protocol_version !== DEVICE_PROTOCOL_VERSION) throw incompatible();
      if (!this.usable || child.exitCode !== null || child.signalCode !== null) throw unavailable();
      initialized = true;
      return Object.freeze(reply.identity);
    } catch (error) {
      const failure = startupFault(error);
      this.failure = failure;
      this.lifetime.abort(failure);
      await this.close().catch(() => {});
      throw failure;
    }
  }

  async dispatch(request: DeviceRequest, transport: 'ws'): Promise<DeviceResponse> {
    this.requireWs(transport);
    await this.identity();
    const budget = operationBudget(request);
    const responseLimit = isMcpToolCall(request) ? DEVICE_ENDPOINT_LIMITS.mcp_tools_call_response_frame_bytes : undefined;
    // Rust resolves opaque send handles to their owning transport.
    const response: unknown = await this.rpc!.request('dispatch', request, budget, responseLimit);
    assertDeviceResponse(response);
    return response;
  }

  private requireWs(transport: 'ws'): void {
    if (transport !== 'ws') throw new IpcError('CREDENTIAL_INVALID', 'Private Rust Device accepts only WS dispatch', 'not_executed');
  }

  private control(method: string, params: unknown): Promise<unknown> {
    const call = this.observationControl.then(async () => {
      await this.identity();
      return this.rpc!.request(method, params, 7_000);
    });
    this.observationControl = call.catch(() => {});
    return call;
  }

  async authorizeObservation(streamId: string, authorization: AuthAuthorizationEnvelope, transport: 'ws'): Promise<void> {
    this.requireWs(transport);
    const snapshot = structuredClone(authorization);
    await this.control('observe_authorize', { stream_id: streamId, authorization: snapshot });
    if (!this.closed) this.observationAuthorities.set(streamId, snapshot);
  }

  async cancelObservation(streamId: string, authorization: AuthAuthorizationEnvelope, transport: 'ws'): Promise<{ ok: true }> {
    this.requireWs(transport);
    await this.control('observe_cancel', { stream_id: streamId, authorization });
    this.observationAuthorities.delete(streamId);
    return { ok: true };
  }

  async detachObservation(streamId: string): Promise<void> {
    this.observationAuthorities.delete(streamId);
    if (this.closed) return;
    try {
      await this.control('observe_detach', { stream_id: streamId });
    } catch (error) {
      if (!this.closed) throw error;
    }
  }

  async *observe(streamId: string, authorization: AuthAuthorizationEnvelope, transport: 'ws', signal: AbortSignal): AsyncGenerator<unknown> {
    this.requireWs(transport);
    if (!this.observationAuthorities.has(streamId)) await this.authorizeObservation(streamId, authorization, transport);
    while (!signal.aborted && !this.closed) {
      const current = this.observationAuthorities.get(streamId);
      if (!current) return;
      const params = { stream_id: streamId, authorization: current };
      try {
        const response: unknown = await this.rpc!.request('observe_next', params, 7_000);
        if (signal.aborted) return;
        if (response === null || typeof response !== 'object' || !('event' in response)) {
          throw new IpcError('DEVICE_PROTOCOL_VIOLATION', 'Invalid private Device observation receipt');
        }
        if (response.event !== null) {
          yield response.event;
          if ((response.event as { kind?: unknown }).kind === 'end') return;
        }
      } catch (error) {
        if (signal.aborted || this.closed) return;
        throw error;
      }
    }
  }

  close(): Promise<void> {
    this.closed = true;
    this.observationAuthorities.clear();
    this.rpc?.close(unavailable());
    this.stopping ??= this.stopChild();
    return this.stopping;
  }

  private async stopChild(): Promise<void> {
    const child = this.child;
    if (!child || !this.exited) return;
    const stopped = async (ms: number) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        return await Promise.race([this.exited!, new Promise<undefined>(resolve => { timer = setTimeout(() => resolve(undefined), ms); })]);
      } finally { clearTimeout(timer); }
    };
    const hasCommandSession = this.initialization.run !== undefined;
    const graceful = await stopped(hasCommandSession ? 16_000 : 2_000);
    if (graceful === 0 || (graceful !== undefined && !hasCommandSession) || child.pid === undefined) return;
    if (graceful === undefined) {
      child.kill('SIGTERM');
      if (await stopped(500) === undefined) {
        child.kill('SIGKILL');
        await stopped(500);
      }
    }
    throw new IpcError('DEVICE_UNAVAILABLE', 'Rust Device exit or resource cleanup could not be confirmed');
  }
}

function operationBudget(request: DeviceRequest): number {
  if (request.operation === 'exec' && 'timeout_ms' in request.params) return request.params.timeout_ms + 15_000;
  if (request.operation === 'mcp.open') {
    const params = request.params;
    if ('transport' in params && params.transport === 'http') {
      const seconds = params.initialize_timeout_s ?? 2 * params.timeout_s;
      return (seconds + DEVICE_ENDPOINT_LIMITS.operation_timeout_margin_s) * 1000;
    }
    if (params.initialize_timeout_s !== undefined) {
      return Math.max(45_000, (params.initialize_timeout_s + DEVICE_ENDPOINT_LIMITS.operation_timeout_margin_s) * 1000);
    }
  }
  if (request.operation === 'mcp.send') return request.params.timeout_s * 1000 + 15_000;
  return 45_000;
}
