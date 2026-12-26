import path from 'node:path';
import { FileWriteError, fileWriteCertainty, DeviceContractError, validateDeviceDefinition, normalizeDevicePolicy, normalizeDeviceExecOptions,
  type AuthAuthContext, type DeviceOperation, type DeviceParamsByOperation, type DeviceResultsByOperation,
  type DeviceFacts, type DeviceFileMutation, type DeviceStreamEvent,
  type Device, type DeviceFiles, type DeviceContextOptions, type DeviceExecOptions, type DeviceExecOutcome,
  type TerminalOpenOptions, type TerminalInputOptions, type TerminalOutputOptions, type TerminalResizeOptions,
  type TerminalOpenResult, type TerminalStatusResult, type TerminalInputResult, type TerminalCloseResult, type TerminalStreamEvent,
} from '@anywhere-x/device-protocol';
import { DeviceRequestClient, DeviceTransportError, connectDeviceRequestClient, deviceHttpDispatch, deviceHttpObserve, type DeviceHttpOptions } from './device-request-client.js';
import { assertFileWriteOptions } from './file-write-options.js';
import { unconfirmedFileWrite } from './file-write-receipt.js';
import { newRequestId } from './request-id.js';
export type { DeviceExecOptions, DeviceExecOutcome } from '@anywhere-x/device-protocol';

export interface DeviceClientOptions extends DeviceHttpOptions, DeviceContextOptions {
  /** Stable ID from a verified device-produced identity, never config device_ref. */
  stableDeviceId: string;
  credential: string;
  root?: string;
}
export interface ConnectDeviceOptions extends Omit<DeviceClientOptions, 'stableDeviceId'> {
  /** Optional expected pin. Without it the formal identity/caps discovery is required. */
  stableDeviceId?: string;
  signal?: AbortSignal;
}
interface SharedState { resize: Map<string, bigint> }
function root(value: string | undefined): string {
  if (!validateDeviceDefinition('absolute_path', value)) throw new DeviceContractError('INVALID_ARGUMENT', 'An explicit absolute device root is required');
  return value!;
}
function clean<T>(value: T): T {
  if (Array.isArray(value)) return value.map(clean) as T;
  if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value).filter(([, item]) => item !== undefined).map(([key, item]) => [key, clean(item)])) as T;
  return value;
}
function terminalEvent(event: DeviceStreamEvent): TerminalStreamEvent {
  if (event.kind === 'data') return { event: 'output', data_base64: event.data_b64!, base_offset: event.base_offset, next_offset: event.next_offset! };
  if (event.kind === 'gap') return { event: 'output', data_base64: '', base_offset: event.base_offset, next_offset: event.next_offset! };
  if (event.kind === 'error') throw new DeviceContractError(event.error!.code, event.error!.detail);
  if (event.kind === 'end' && ['exited', 'closed', 'failed', 'lost'].includes(event.state ?? '')) {
    return { event: 'end', state: event.state as 'exited' | 'closed' | 'failed' | 'lost', reason: 'terminal_' + event.state,
             ...(event.exit_code === undefined ? {} : { exit_code: event.exit_code }) };
  }
  throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Terminal observation has an invalid resource end state');
}

export class DeviceOperationError extends DeviceContractError {
  readonly dispatch_stage = 'sent';
  readonly retryable = false;
  readonly result_certainty: 'unknown' | 'known';
  constructor(response: { state: string; error?: { code: string; detail: string } }) {
    const unknown = ['accepted', 'running', 'unknown'].includes(response.state);
    super(response.error?.code ?? 'RESULT_UNKNOWN', unknown
      ? 'Device operation may have executed, but its result is unknown. Check the device before another execution.'
      : response.error?.detail ?? 'Device operation did not complete');
    this.name = 'DeviceOperationError';
    this.result_certainty = unknown ? 'unknown' : 'known';
  }
}

/** Friendly methods are thin mappings to the single device protocol dispatcher. There are
 * no legacy raw paths, execution implementation or inferred user/session defaults. */
export class DeviceClient implements Device {
  readonly deviceId: string;
  readonly root?: string;
  private readonly options: DeviceClientOptions;
  private readonly client: DeviceRequestClient;
  private readonly shared: SharedState;

  constructor(options: DeviceClientOptions, client?: DeviceRequestClient, shared?: SharedState) {
    this.options = { ...options, authContext: structuredClone(options.authContext) };
    this.deviceId = options.stableDeviceId;
    this.root = options.root === undefined ? undefined : root(options.root);
    this.client = client ?? new DeviceRequestClient({ stableDeviceId: this.deviceId, credential: options.credential,
      authorizationContext: this.options.authContext, assertCurrent: options.assertCurrent,
      dispatch: deviceHttpDispatch(options), observe: deviceHttpObserve(options) });
    this.shared = shared ?? { resize: new Map() };
  }
  get endpoint(): string { return this.options.endpoint; }
  withRoot(value: string): DeviceClient { return new DeviceClient({ ...this.options, root: root(value) }, this.client, this.shared); }
  withContext(authContext: AuthAuthContext): DeviceClient {
    const options = { ...this.options, authContext: structuredClone(authContext) };
    const client = new DeviceRequestClient({ stableDeviceId: this.deviceId, credential: options.credential,
      authorizationContext: options.authContext, expectedRuntimeInstanceId: this.client.pinnedRuntimeInstanceId,
      assertCurrent: options.assertCurrent, dispatch: deviceHttpDispatch(options), observe: deviceHttpObserve(options) });
    return new DeviceClient(options, client, this.shared);
  }
  /** Device-produced facts from this authenticated binding, without a liveness claim. */
  get verifiedCapabilities(): Readonly<DeviceFacts> | undefined { return this.client.verifiedCapabilities; }
  async capabilities(): Promise<DeviceFacts> { return this.client.capabilities(); }

  private async operation<K extends DeviceOperation>(operation: K, params: DeviceParamsByOperation[K], signal?: AbortSignal, requestId = newRequestId()): Promise<DeviceResultsByOperation[K]> {
    let runtimeInstanceId = this.client.pinnedRuntimeInstanceId;
    let sent = false;
    try {
      const prepared = await this.client.prepare(operation, clean(structuredClone(params)), { requestId, signal });
      runtimeInstanceId = prepared.request.runtime_instance_id;
      sent = true;
      const response = await this.client.send(prepared, { signal });
      if (operation === 'file.write') {
        const identity = { request_id: response.request_id, device_id: response.device_id, runtime_instance_id: response.runtime_instance_id };
        if (response.state !== 'completed') {
          if (fileWriteCertainty(response) !== 'not_executed') throw unconfirmedFileWrite(identity);
          throw new FileWriteError(response.error?.code ?? 'DEVICE_UNAVAILABLE',
            response.error?.detail ?? 'The Device rejected file publication', identity, 'sent', 'not_executed');
        }
        // Validated responses are frozen. Attach the checked identity to a new value.
        return { ...response.result, ...identity } as unknown as DeviceResultsByOperation[K];
      }
      if (response.state !== 'completed' || response.result === undefined) throw new DeviceOperationError(response);
      return response.result as DeviceResultsByOperation[K];
    } catch (error) {
      if (operation === 'file.write' && !(error instanceof FileWriteError)) {
        const failure = error as { code?: string; dispatch_stage?: 'not_sent' | 'sent'; result_certainty?: 'not_executed' | 'unknown' };
        const identity = { request_id: requestId, device_id: this.deviceId,
          runtime_instance_id: runtimeInstanceId ?? this.client.pinnedRuntimeInstanceId };
        if (sent && !(error instanceof DeviceTransportError && failure.dispatch_stage === 'not_sent'
          && failure.result_certainty === 'not_executed')) throw unconfirmedFileWrite(identity);
        throw new FileWriteError(failure?.code ?? 'DEVICE_UNREACHABLE', 'File publication was not sent',
          identity, 'not_sent', 'not_executed');
      }
      throw error;
    }
  }
  private async cwd(value: string | undefined, base: string, verified?: Readonly<DeviceFacts>): Promise<string> {
    const facts = verified ?? await this.capabilities();
    const paths = facts.os === 'windows' ? path.win32 : path.posix;
    if (!paths.isAbsolute(base)) throw new DeviceContractError('INVALID_ARGUMENT', 'Device root does not match the reported target OS');
    return value === undefined ? base : paths.resolve(base, value);
  }
  private async fileMutation(rootPath: string | undefined, file_mutation: DeviceFileMutation): Promise<Record<string, unknown>> {
    const result = await this.operation('exec', { root: root(rootPath), file_mutation });
    const definition = file_mutation.action === 'delete' ? 'delete_result' : 'ok_result';
    if (!validateDeviceDefinition(definition, result)) {
      throw new DeviceTransportError('RESULT_UNKNOWN', 'The Device returned no trusted file mutation receipt', 'sent', 'unknown');
    }
    return result;
  }

  readonly files: DeviceFiles = {
    read: async (name, options) => {
      const requestedOffset = options?.offset ?? 0;
      const result = await this.operation('file.read', clean({ root: root(options?.root ?? this.root), path: name,
        offset: requestedOffset, length: options?.length }));
      if (result.delivery !== 'inline' || typeof result.data_b64 !== 'string') throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'HTTP bounded file read did not return inline bytes');
      const bytes = Uint8Array.from(Buffer.from(result.data_b64, 'base64'));
      const emptyBeyondEof = result.offset >= result.size && bytes.length === 0;
      if (result.offset !== requestedOffset || bytes.length !== result.byte_length
        || result.next_offset !== result.offset + bytes.length
        || (result.next_offset > result.size && !emptyBeyondEof)
        || result.eof !== (result.next_offset >= result.size)) {
        throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'File byte range metadata is inconsistent');
      }
      return { bytes, size: result.size };
    },
    write: async (name, bytes, options) => {
      assertFileWriteOptions(options);
      return this.operation('file.write', { root: root(options?.root ?? this.root), path: name,
        data_b64: Buffer.from(bytes).toString('base64'),
        ...(options?.createNew === undefined ? {} : { create_new: options.createNew }),
      }, undefined, options?.requestId);
    },
    stat: (name, options) => this.operation('file.stat', { root: root(options?.root ?? this.root), path: name, with_hash: options?.withHash ?? false }),
    list: (name, options) => this.operation('file.list', { root: root(options?.root ?? this.root), path: name }),
    mkdir: (name, options) => this.fileMutation(options?.root ?? this.root, { action: 'mkdir', path: name }),
    delete: (name, options) => this.fileMutation(options?.root ?? this.root, { action: 'delete', path: name }),
    move: (from, to, options) => this.fileMutation(options?.root ?? this.root, { action: 'move', from, to, overwrite: options?.overwrite ?? false }),
  };
  async exec(command: string, options: DeviceExecOptions = {}): Promise<DeviceExecOutcome> {
    const captured = structuredClone(options), base = root(this.root);
    const wire = normalizeDeviceExecOptions(captured);
    const result = await this.operation('exec', clean({ root: base, command, cwd: await this.cwd(captured.cwd, base, this.verifiedCapabilities), ...wire }));
    if (!('exit_code' in result)) throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Invalid Device command receipt');
    return result;
  }
  async terminalOpen(command: string | undefined, options: TerminalOpenOptions): Promise<TerminalOpenResult> {
    const captured = structuredClone(options), base = root(captured.root ?? this.root);
    return this.operation('terminal.open', clean({ root: base, command, cwd: await this.cwd(captured.cwd, base, this.verifiedCapabilities),
      cols: captured.cols, rows: captured.rows, env: captured.env, policy: normalizeDevicePolicy(captured) }));
  }
  async terminalStatus(terminalId: string): Promise<TerminalStatusResult> {
    const result = await this.operation('terminal.status', { terminal_id: terminalId });
    if ('reason' in result) throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Unrequested original Runtime terminal fact');
    return result;
  }
  terminalRuntimeStatus(terminalId: string, original: import('@anywhere-x/device-protocol').TerminalRuntimeIdentity) {
    return this.operation('terminal.status', { terminal_id: terminalId,
      original_device_id: original.stableDeviceId, original_runtime_instance_id: original.runtimeInstanceId });
  }
  async terminalInput(terminalId: string, inputId: string, bytes: Uint8Array, { signal }: TerminalInputOptions = {}): Promise<TerminalInputResult> {
    const result = await this.operation('terminal.input', { terminal_id: terminalId, input_id: inputId, data_b64: Buffer.from(bytes).toString('base64') }, signal);
    if (result.terminal_id !== terminalId || result.input_id !== inputId) {
      throw new DeviceOperationError({ state: 'unknown', error: { code: 'DEVICE_PROTOCOL_VIOLATION', detail: 'Terminal input acknowledgment did not match' } });
    }
    return result;
  }
  terminalResize(terminalId: string, cols: number, rows: number, options: TerminalResizeOptions = {}): Promise<Record<string, unknown>> {
    const previous = this.shared.resize.get(terminalId) ?? 0n;
    const proposed = options.resizeSeq ?? (previous + 1n).toString();
    if (!validateDeviceDefinition('decimal', proposed) || BigInt(proposed) < 1n) {
      throw new DeviceContractError('INVALID_ARGUMENT', 'Terminal resize requires a positive producer-owned decimal sequence');
    }
    const sequence = BigInt(proposed);
    if (sequence > previous) this.shared.resize.set(terminalId, sequence);
    return this.operation('terminal.resize', { terminal_id: terminalId, resize_seq: sequence.toString(), cols, rows });
  }
  async *terminalOutput(terminalId: string, offset = 0, options: TerminalOutputOptions = {}): AsyncGenerator<TerminalStreamEvent> {
    const controller = new AbortController();
    const signal = options.signal ? AbortSignal.any([options.signal, controller.signal]) : controller.signal;
    try {
      if (signal.aborted) return;
      if (!options.follow) {
        const result = await this.operation('terminal.output', { terminal_id: terminalId, offset, follow: false }, signal);
        if (result.mode !== 'snapshot' || !result.events) throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Terminal snapshot response has no declared events');
        for (const event of result.events) yield terminalEvent(event);
        return;
      }
      const prepared = await this.client.prepare('terminal.output', { terminal_id: terminalId, offset, follow: true }, { requestId: newRequestId(), signal });
      for await (const event of this.client.observe(prepared, { signal })) {
        if (event.type === 'response') {
          const response = event.data;
          if (response.state !== 'completed' || response.error) {
            throw new DeviceContractError(response.error?.code ?? 'RESULT_UNKNOWN', response.error?.detail ?? 'Terminal observation was not confirmed');
          }
          if (response.operation !== 'terminal.output' || response.result?.mode !== 'follow' || response.result.terminal_id !== terminalId
            || (response.stream_id !== undefined && response.stream_id !== response.result.stream_id)) {
            throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Device returned a different terminal observation');
          }
          if (!signal.aborted) options.onEstablished?.();
        } else yield terminalEvent(event.data);
      }
    } catch (error) { if (!options.signal?.aborted) throw error; }
    finally { controller.abort(); }
  }
  terminalClose(terminalId: string): Promise<TerminalCloseResult> { return this.operation('terminal.close', { terminal_id: terminalId }); }
}

/** Discover the device and check any expected stable pin before authenticating. */
export async function connectDevice(options: ConnectDeviceOptions): Promise<DeviceClient> {
  const captured = { ...options, authContext: structuredClone(options.authContext) };
  const client = await connectDeviceRequestClient({ ...captured, authorizationContext: captured.authContext,
    expectedStableDeviceId: captured.stableDeviceId });
  return new DeviceClient({ ...captured, stableDeviceId: client.stableDeviceId }, client);
}
