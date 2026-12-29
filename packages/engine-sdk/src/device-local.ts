import { spawn } from 'node:child_process';
import { addAbortListener } from 'node:events';
import { isAbsolute, resolve, win32 } from 'node:path';
import {
  assertJsonValue, DEVICE_CLIENT_DEFAULTS, DeviceContractError, FileWriteError, normalizeDeviceExecOptions, normalizeDevicePolicy,
  validateDeviceDefinition, type AuthAuthContext, type DeviceParamsByOperation, type DeviceResultsByOperation,
  type DeviceExecResult, type DeviceOkResult, type DeviceDeleteResult, type DeviceFingerprintAuthIdentity, type DeviceStreamEvent,
  type Device, type DeviceExecOptions, type DeviceFiles, type FileWriteOptions, type SandboxFeatures, type TerminalStreamEvent,
  type DeviceWriteResult, type DeviceWriteWholeParams,
} from '@anywhere-x/device-protocol';
import { LOCAL_LIST_PAGE_LIMIT, LocalIpcChannel, localAuthIdentity, localFramePairing, validLocalId, type LocalDeviceReady, type LocalOperation } from './device-local-ipc.js';
import { assertFileWriteOptions } from './file-write-options.js';
import { matchesFileWriteContent } from './file-write-receipt.js';
import { newRequestId } from './request-id.js';

export type { LocalDeviceReady } from './device-local-ipc.js';

export interface ConnectLocalDeviceOptions {
  /** Trusted host-selected executable. Relative paths are resolved once against the host working directory. */
  executablePath: string;
  deviceId: string;
  /** Absolute target-device working directory. Relative operation paths are resolved by Rust. */
  root: string;
  /** An unbound connection may be borrowed by a caller through withContext(). */
  authContext?: AuthAuthContext;
  /** Cancels startup and waits for the launched process to exit. */
  signal?: AbortSignal;
  readyTimeoutMs?: number;
  /** Default reply deadline from dispatch. Exec uses its own command timeout plus setup and reaping time. */
  timeoutMs?: number;
}

const CONNECT_OPTION_KEYS = new Set(['executablePath', 'deviceId', 'root', 'authContext', 'signal', 'readyTimeoutMs', 'timeoutMs']);
const MAX_DIRECTORY_PAGES = 256;
// Rust budgets 3 s for launch and 2 s for group exit/reaping, leaving 1 s for IPC.
const EXEC_REPLY_OVERHEAD_MS = 6_000;
const TERMINAL_DEFINITIONS = {
  'terminal.open': ['terminal_open_params', 'terminal_open_result'],
  'terminal.status': ['terminal_status_params', 'terminal_status_result'],
  'terminal.input': ['terminal_input_params', 'terminal_input_result'],
  'terminal.resize': ['terminal_resize_params', 'terminal_resize_result'],
  'terminal.output': ['terminal_output_params', 'terminal_output_result'],
  'terminal.close': ['terminal_params', 'terminal_close_result'],
} as const;
type TerminalOperation = keyof typeof TERMINAL_DEFINITIONS;

interface FileOptions { root?: string; signal?: AbortSignal }
interface ReadOptions extends FileOptions { offset?: number; length?: number }
interface StatOptions extends FileOptions { withHash?: boolean }
interface WriteOptions extends FileWriteOptions { signal?: AbortSignal }
interface MoveOptions extends FileOptions { overwrite?: boolean }

export interface LocalDeviceFiles extends DeviceFiles {
  read(path: string, options?: ReadOptions): Promise<{ bytes: Uint8Array; size: number }>;
  stat(path: string, options?: StatOptions): Promise<DeviceResultsByOperation['file.stat']>;
  write(path: string, bytes: Uint8Array, options?: WriteOptions): Promise<Record<string, unknown>>;
  list(path: string, options?: FileOptions): Promise<DeviceResultsByOperation['file.list']>;
  mkdir(path: string, options?: FileOptions): Promise<DeviceOkResult>;
  delete(path: string, options?: FileOptions): Promise<DeviceDeleteResult>;
  move(from: string, to: string, options?: MoveOptions): Promise<DeviceOkResult>;
}

function unsupported(feature: string): never {
  throw new DeviceContractError('DEVICE_UNSUPPORTED', `${feature} is unavailable on this Local Device binding`);
}

function invalid(detail: string): never {
  throw new DeviceContractError('INVALID_ARGUMENT', detail);
}

function validateRoot(value: string): string {
  if (!validateDeviceDefinition('absolute_path', value) || !isAbsolute(value)
    || (process.platform === 'win32' && /^[\\/]+$/.test(win32.parse(value).root))) {
    invalid('Local Device requires an absolute work root');
  }
  return value;
}

function captureContext(context?: AuthAuthContext): AuthAuthContext | undefined {
  if (context === undefined) return undefined;
  assertJsonValue(context);
  if (!validateDeviceDefinition('auth_context', context)) invalid('A complete producer authContext is required');
  return structuredClone(context);
}

function deadline(value = 30_000): number {
  if (!Number.isInteger(value) || value < 1 || value > 0x7fffffff) invalid('Invalid Local Device timeout');
  return value;
}

function checkParams(definition: string, value: object): void {
  if (!validateDeviceDefinition(definition, value)) invalid('Invalid Local Device operation parameters');
}

function protocolViolation(detail: string): never {
  throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', detail);
}

function checkResult<K extends LocalOperation>(definition: string, value: unknown): DeviceResultsByOperation[K] {
  if (!validateDeviceDefinition(definition, value)) protocolViolation('Invalid Local Device operation result');
  return value as DeviceResultsByOperation[K];
}

function commandDirectory(root: string, cwd?: string): string {
  if (cwd === undefined) return root;
  if (!validateDeviceDefinition('path', cwd)) invalid('Invalid Local Device command working directory');
  return resolve(root, cwd);
}

const MAX_OBSERVATION_EVENT_BYTES = 16 * 1024;

/** Byte and sequence checks apply across successive receipts on a follow stream. */
class TerminalCursor {
  private sequence = 0n;
  private ended = false;
  private streamId?: string;

  constructor(private offset: number, private readonly range?: { id: string; base: number; end: number }) {
    this.streamId = range?.id;
  }

  accept(event: DeviceStreamEvent): TerminalStreamEvent | DeviceContractError {
    this.streamId ??= event.stream_id;
    if (event.seq.length > 32) protocolViolation('Invalid Local terminal event sequence');
    const seq = BigInt(event.seq);
    if (this.ended || event.stream_id !== this.streamId || seq <= this.sequence
      || (this.range && seq !== this.sequence + 1n)) {
      protocolViolation('Invalid Local terminal event sequence');
    }
    this.sequence = seq;
    if (event.kind === 'gap' || event.kind === 'data') {
      const { base_offset: base, next_offset: next } = event;
      const data = event.kind === 'data' ? event.data_b64! : '';
      if (this.range && data.length > 4 * Math.ceil(MAX_OBSERVATION_EVENT_BYTES / 3)) {
        protocolViolation('Local terminal data event exceeds its limit');
      }
      const bytes = Buffer.from(data, 'base64');
      if (base === undefined || next === undefined || next - base !== bytes.length || bytes.toString('base64') !== data
        || (this.range && (base < this.range.base || bytes.length > MAX_OBSERVATION_EVENT_BYTES))
        || (event.kind === 'gap' ? base <= this.offset : base !== this.offset || bytes.length === 0)) {
        protocolViolation('Invalid Local terminal byte offsets');
      }
      this.offset = next;
      return { event: 'output', data_base64: data, base_offset: base, next_offset: next };
    }
    this.ended = true;
    if (event.kind === 'error') return new DeviceContractError(event.error!.code, event.error!.detail);
    const { state, exit_code } = event;
    if ((state !== 'exited' && state !== 'closed' && state !== 'failed' && state !== 'lost')
      || (this.range && this.offset < this.range.end)) {
      protocolViolation('Invalid Local terminal end');
    }
    return { event: 'end', state, reason: 'terminal_' + state, ...(exit_code === undefined ? {} : { exit_code }) };
  }
}

type LocalSandboxClaim = Pick<LocalDeviceReady, 'sandbox' | 'sandbox_reason' | 'sandbox_features'>;

function checkLocalSandboxClaim(value: unknown): LocalSandboxClaim {
  if (!value || typeof value !== 'object' || Array.isArray(value)) protocolViolation('Invalid Local sandbox claim');
  const fields = value as Record<string, unknown>;
  const { sandbox, sandbox_reason: reason, sandbox_features: features } = fields;
  if (typeof reason !== 'string' || !reason.length) protocolViolation('Invalid Local sandbox reason');
  if (sandbox === 'none' && Object.keys(fields).length === 2 && !Object.hasOwn(fields, 'sandbox_features')) {
    return { sandbox, sandbox_reason: reason };
  }
  if (sandbox === 'windows-acl-write' && Object.keys(fields).length === 3
    && validateDeviceDefinition('sandbox_features', features)) {
    const claims = features as SandboxFeatures;
    if (claims.read_deny === false && claims.write_deny === false && claims.multiple_write_roots === true
      && claims.enforcement === 'partial') return { sandbox, sandbox_reason: reason, sandbox_features: Object.freeze(claims) };
  }
  return protocolViolation('Invalid or contradictory Local sandbox features');
}

/** Immutable Device views over one owned Rust process. Only the host that owns the
 * private pipes grants access. The SDK's caller context is not a child credential. */
export class LocalDevice implements Device {
  private constructor(private readonly channel: LocalIpcChannel, readonly root: string,
                      private readonly context?: AuthAuthContext,
                      private readonly identity?: DeviceFingerprintAuthIdentity) {}

  static async connect(options: ConnectLocalDeviceOptions): Promise<LocalDevice> {
    if (!options || typeof options !== 'object' || ![Object.prototype, null].includes(Object.getPrototypeOf(options))
      || Reflect.ownKeys(options).some(key => typeof key !== 'string' || !CONNECT_OPTION_KEYS.has(key))) {
      invalid('Invalid Local Device connection options');
    }
    const { executablePath, deviceId, signal } = options;
    if (typeof executablePath !== 'string' || !executablePath.trim() || executablePath.includes('\0')) {
      invalid('A trusted Local Device executable path is required');
    }
    if (!validLocalId(deviceId)) invalid('A valid Local Device identity is required');
    assertJsonValue(deviceId);
    const root = validateRoot(options.root);
    const context = captureContext(options.authContext);
    const readyTimeoutMs = deadline(options.readyTimeoutMs);
    const timeoutMs = deadline(options.timeoutMs);
    if (signal?.aborted) throw new DeviceContractError('DEVICE_UNAVAILABLE', 'Local Device startup was cancelled');
    // Pairing is resolved *before* anything is spawned. A missing, unparsable or
    // version-mismatched manifest is DEVICE_PROTOCOL_INCOMPATIBLE on this call, and no
    // child process, pipe or Rust Runtime is created to be torn down again.
    const pairing = localFramePairing();

    let child;
    try {
      child = spawn(resolve(executablePath), ['local-ipc'], {
        stdio: ['pipe', 'pipe', 'ignore'], shell: false, windowsHide: true,
      });
    } catch { throw new DeviceContractError('DEVICE_UNAVAILABLE', 'Could not start the Local Device executable'); }
    const channel = await LocalIpcChannel.connect(child, { deviceId, signal, readyTimeoutMs, timeoutMs, pairing });
    return new LocalDevice(channel, root, context, context === undefined ? undefined : localAuthIdentity(context));
  }

  get deviceId(): string { return this.channel.ready.device_id; }
  withRoot(root: string): LocalDevice {
    return new LocalDevice(this.channel, validateRoot(root), this.context, this.identity);
  }
  withContext(authContext: AuthAuthContext): LocalDevice {
    if (authContext === undefined) invalid('A complete producer authContext is required');
    const context = captureContext(authContext);
    // The projection is captured once, when the immutable view is bound, so every
    // request of this view carries the identity that view was validated with.
    return new LocalDevice(this.channel, this.root, context, localAuthIdentity(context!));
  }

  async localCapabilities(options?: { probeSandbox?: boolean }): Promise<LocalDeviceReady> {
    this.channel.assertOpen();
    const ready = this.channel.ready;
    if (!options?.probeSandbox || ready.os !== 'windows') return ready;
    if (!this.identity) unsupported('Local sandbox probe');
    const claim = await this.channel.request('capabilities', { probe_sandbox: options?.probeSandbox === true },
      checkLocalSandboxClaim, { requestId: newRequestId(), authIdentity: this.identity });
    return Object.freeze({ ...ready, ...claim });
  }

  readonly capabilities: Device['capabilities'] = () => this.localCapabilities();

  private require(): LocalDeviceReady {
    this.channel.assertOpen();
    const ready = this.channel.ready;
    if (!this.context || !this.identity) invalid('Device calls require authContext; bind an immutable withContext view');
    return ready;
  }

  readonly files: LocalDeviceFiles = {
    stat: async (path, options) => {
      const ready = this.require();
      const with_hash = options?.withHash === undefined ? DEVICE_CLIENT_DEFAULTS.file_stat.with_hash : options.withHash;
      if (with_hash === true && !ready.file_stat_hash) unsupported('File stat hashing');
      const params: DeviceParamsByOperation['file.stat'] = { root: validateRoot(options?.root ?? this.root), path, with_hash };
      checkParams('stat_params', params);
      return this.channel.request('file.stat', params, value => checkResult<'file.stat'>('stat_result', value),
        { requestId: newRequestId(), authIdentity: this.identity!, signal: options?.signal });
    },
    read: async (path, options) => {
      const ready = this.require();
      const offset = options?.offset === undefined ? DEVICE_CLIENT_DEFAULTS.file_read.offset : options.offset;
      const length = options?.length;
      const params: DeviceParamsByOperation['file.read'] = {
        root: validateRoot(options?.root ?? this.root), path, offset, ...(length === undefined ? {} : { length }),
      };
      checkParams('read_params', params);
      return this.channel.request('file.read', params, value => {
        const result = checkResult<'file.read'>('file_read_result', value);
        const maximum = Math.min(length ?? ready.max_file_bytes, ready.max_file_bytes);
        if (result.delivery !== 'inline' || typeof result.data_b64 !== 'string' || result.byte_length > maximum
          || result.data_b64.length !== Math.ceil(result.byte_length / 3) * 4) {
          throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Local Device did not return bounded inline file bytes');
        }
        const bytes = Buffer.from(result.data_b64, 'base64');
        const emptyBeyondEof = offset >= result.size && bytes.length === 0;
        if (result.offset !== offset || bytes.length !== result.byte_length || bytes.toString('base64') !== result.data_b64
          || result.next_offset !== offset + bytes.length || (result.next_offset > result.size && !emptyBeyondEof)
          || result.eof !== (result.next_offset >= result.size)) {
          throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Local Device file range metadata is inconsistent');
        }
        return { bytes: new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength), size: result.size };
      }, { requestId: newRequestId(), authIdentity: this.identity!, signal: options?.signal });
    },
    write: async (path, bytes, options) => {
      const request_id = options?.requestId ?? newRequestId();
      const { device_id, runtime_instance_id } = this.channel.ready;
      const identity = { request_id, device_id, runtime_instance_id };
      try {
        assertFileWriteOptions(options, true);
        const ready = this.require();
        const createNew = options?.createNew;
        if (createNew === true) {
          if (!ready.file_create_new) unsupported('Exclusive file creation');
        }
        if (!(bytes instanceof Uint8Array)) invalid('Local file publication requires bytes');
        if (bytes.byteLength > ready.max_file_write_bytes) {
          throw new DeviceContractError('RESOURCE_EXHAUSTED', 'Local Device file payload exceeds its write limit');
        }
        const payload = Buffer.from(bytes);
        // The one-shot complete write: the variant of `file.write` with no
        // `mode`. The chunked-append variants (DV-52) are a different method.
        const params: DeviceWriteWholeParams = {
          root: validateRoot(options?.root ?? this.root), path, data_b64: payload.toString('base64'),
          ...(createNew === undefined ? {} : { create_new: createNew }),
        };
        checkParams('write_params', params);
        return await this.channel.request('file.write', params, value => {
          const result = checkResult<'file.write'>('write_result', value) as DeviceWriteResult;
          if (!matchesFileWriteContent(result, payload)) {
            throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Local Device file receipt does not match the publication');
          }
          return { ...result, ...identity };
        }, { requestId: request_id, authIdentity: this.identity!, signal: options?.signal });
      } catch (error) {
        if (error instanceof FileWriteError) throw error;
        throw new FileWriteError(error instanceof DeviceContractError ? error.code : 'INVALID_ARGUMENT',
          error instanceof DeviceContractError ? error.message : 'Invalid Local file publication request', identity, 'not_sent', 'not_executed');
      }
    },
    list: async (path, options) => {
      const ready = this.require();
      // Keep each cursor within this call's selected root, path and pinned connection.
      const params: DeviceParamsByOperation['file.list'] = { root: validateRoot(options?.root ?? this.root), path };
      checkParams('path_params', params);
      const signal = options?.signal;
      const entries: DeviceResultsByOperation['file.list']['entries'] = [];
      const seenNames = new Set<string>();
      const seenCursors = new Set<string>();
      let cursor: string | undefined;
      let bytes = 0;
      for (let index = 0; index < MAX_DIRECTORY_PAGES; index++) {
        const batch = await this.channel.request('file.list', params, (value, page, frameSize) => {
          const result = checkResult<'file.list'>('list_result', value);
          if (!page || result.entries.length > LOCAL_LIST_PAGE_LIMIT) {
            throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Local Device returned an invalid directory page');
          }
          const next = page.next_cursor;
          if (next !== null && seenCursors.has(next)) {
            throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Local Device repeated a directory cursor');
          }
          for (const entry of result.entries) {
            const name = entry.name;
            if (name === '.' || name === '..' || name.includes('/') || name.includes('\0')
              || (ready.os === 'windows' && name.includes('\\')) || seenNames.has(name)) {
              throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Local Device returned an invalid or repeated directory entry');
            }
            seenNames.add(name);
          }
          return { entries: result.entries, next, frameSize };
        }, { requestId: newRequestId(), authIdentity: this.identity!, signal, page: { limit: LOCAL_LIST_PAGE_LIMIT, ...(cursor === undefined ? {} : { cursor }) } });
        bytes += batch.frameSize;
        if (bytes > ready.max_frame_bytes) break;
        entries.push(...batch.entries);
        if (batch.next === null) return { entries };
        cursor = batch.next;
        seenCursors.add(cursor);
      }
      throw new DeviceContractError('RESOURCE_EXHAUSTED', 'Local Device directory listing exceeds the SDK collection limit');
    },
    mkdir: async (path, options) => {
      this.require();
      const params = { root: validateRoot(options?.root ?? this.root), file_mutation: { action: 'mkdir', path } };
      checkParams('exec_file_params', params);
      return this.channel.request('exec', params, value => checkResult<'exec'>('ok_result', value) as DeviceOkResult,
        { requestId: newRequestId(), authIdentity: this.identity!, signal: options?.signal });
    },
    delete: async (path, options) => {
      this.require();
      const params = { root: validateRoot(options?.root ?? this.root), file_mutation: { action: 'delete', path } };
      checkParams('exec_file_params', params);
      return this.channel.request('exec', params, value => checkResult<'exec'>('delete_result', value) as DeviceDeleteResult,
        { requestId: newRequestId(), authIdentity: this.identity!, signal: options?.signal });
    },
    move: async (from, to, options) => {
      this.require();
      const overwrite = options?.overwrite === undefined ? DEVICE_CLIENT_DEFAULTS.file_move.overwrite : options.overwrite;
      const params = { root: validateRoot(options?.root ?? this.root), file_mutation: { action: 'move', from, to, overwrite } };
      checkParams('exec_file_params', params);
      return this.channel.request('exec', params, value => checkResult<'exec'>('ok_result', value) as DeviceOkResult,
        { requestId: newRequestId(), authIdentity: this.identity!, signal: options?.signal });
    },
  };

  readonly exec: Device['exec'] = async (command, options: DeviceExecOptions = {}) => {
    this.require();
    const wire = normalizeDeviceExecOptions(options);
    const params: DeviceParamsByOperation['exec'] = {
      root: this.root, cwd: commandDirectory(this.root, options.cwd), command, ...wire,
    };
    checkParams('exec_params', params);
    if (params.policy.apply_sandbox && !params.policy.outside_sandbox && this.channel.ready.os === 'windows') {
      await this.localCapabilities({ probeSandbox: true });
    }
    return this.channel.request('exec', params, value => {
      const result = checkResult<'exec'>('exec_result', value) as DeviceExecResult;
      const { backgrounded, output, exit_code, truncated, timed_out } = result;
      if (backgrounded || Buffer.byteLength(output) > wire.max_output_bytes) {
        protocolViolation('Local Device returned an invalid foreground command result');
      }
      return { output, exit_code, truncated, timed_out };
    }, { requestId: newRequestId(), authIdentity: this.identity!, replyTimeoutMs: wire.timeout_ms + EXEC_REPLY_OVERHEAD_MS });
  };

  private terminalRequest<K extends TerminalOperation>(operation: K, params: DeviceParamsByOperation[K],
      check?: (result: DeviceResultsByOperation[K]) => void, signal?: AbortSignal): Promise<DeviceResultsByOperation[K]> {
    this.require();
    const [paramsDefinition, resultDefinition] = TERMINAL_DEFINITIONS[operation];
    checkParams(paramsDefinition, params);
    const wire: Record<string, unknown> = { ...params };
    if (operation === 'terminal.status' && Object.hasOwn(wire, 'original_device_id')) {
      if (wire.original_device_id !== this.deviceId) {
        throw new DeviceContractError('RUNTIME_INSTANCE_MISMATCH', 'Terminal belongs to another local binding');
      }
      delete wire.original_device_id;
    }
    return this.channel.request(operation, wire, value => {
      // The private channel serves exactly one device, so the Device states
      // `terminal.open` and the `runtime_ended` fact without the stable
      // device id; this binding, which holds that id, completes them.
      const record = value && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
      let result: DeviceResultsByOperation[K];
      if (operation === 'terminal.status' && record && Object.hasOwn(record, 'reason')) {
        if (Object.hasOwn(record, 'device_id')) protocolViolation('Invalid Local terminal status fact');
        result = checkResult<K>('terminal_runtime_ended', { ...record, device_id: this.deviceId });
      } else {
        if (operation === 'terminal.open') {
          if (!record || Object.hasOwn(record, 'device_id')) protocolViolation('Invalid Local terminal receipt');
          value = { ...record, device_id: this.deviceId };
        }
        result = checkResult<K>(resultDefinition, value);
      }
      if ('terminal_id' in params && result.terminal_id !== params.terminal_id) {
        protocolViolation('Local terminal receipt does not match its terminal');
      }
      check?.(result);
      return result;
    }, { requestId: newRequestId(), authIdentity: this.identity!, signal });
  }

  readonly terminalOpen: Device['terminalOpen'] = async (command, options) => {
    const root = validateRoot(options.root ?? this.root);
    const { cols, rows, env } = options;
    const params: DeviceParamsByOperation['terminal.open'] = {
      root, cwd: commandDirectory(root, options.cwd), cols, rows, policy: normalizeDevicePolicy(options),
      ...(command === undefined ? {} : { command }), ...(env === undefined ? {} : { env }),
    };
    checkParams('terminal_open_params', params);
    if (params.policy.apply_sandbox && !params.policy.outside_sandbox && this.channel.ready.os === 'windows') {
      await this.localCapabilities({ probeSandbox: true });
    }
    return this.terminalRequest('terminal.open', params, result => {
      if (result.device_id !== this.deviceId || result.cols !== cols || result.rows !== rows) {
        protocolViolation('Local terminal open receipt does not match the device or dimensions');
      }
    });
  };

  readonly terminalStatus: Device['terminalStatus'] = async terminalId => {
    const result = await this.terminalRequest('terminal.status', { terminal_id: terminalId });
    if ('reason' in result) protocolViolation('Local terminal status did not describe its current runtime');
    return result;
  };

  readonly terminalRuntimeStatus: Device['terminalRuntimeStatus'] = async (terminalId, original) =>
    this.terminalRequest('terminal.status', { terminal_id: terminalId,
      original_device_id: original.stableDeviceId, original_runtime_instance_id: original.runtimeInstanceId });

  readonly terminalInput: Device['terminalInput'] = async (terminalId, inputId, bytes, { signal } = {}) => {
    if (!(bytes instanceof Uint8Array)) invalid('Local terminal input requires bytes');
    return this.terminalRequest('terminal.input', {
      terminal_id: terminalId, input_id: inputId, data_b64: Buffer.from(bytes).toString('base64'),
    }, result => {
      if (result.input_id !== inputId) protocolViolation('Local terminal input receipt does not match its input');
    }, signal);
  };

  readonly terminalResize: Device['terminalResize'] = async (terminalId, cols, rows, { resizeSeq } = {}) => {
    this.require();
    // Geometry sequences belong to one terminal on one Runtime, so they are kept on the
    // channel every view of that Runtime shares. A view-local copy would let two views
    // propose the same next number, and one of them would be answered `applied:false`.
    const sequences = this.channel.resizeSequences;
    const previous = sequences.get(terminalId) ?? 0n;
    const proposed = resizeSeq ?? (previous + 1n).toString();
    if (typeof proposed !== 'string' || proposed.length > 256 || proposed === '0' || !validateDeviceDefinition('decimal', proposed)) {
      invalid('Local terminal resize requires a positive decimal sequence');
    }
    const sequence = BigInt(proposed);
    const result = this.terminalRequest('terminal.resize', { terminal_id: terminalId, resize_seq: proposed, cols, rows }, reply => {
      if (reply.resize_seq.length > 256 || BigInt(reply.resize_seq) < sequence
        || (reply.applied && (reply.resize_seq !== proposed || reply.cols !== cols || reply.rows !== rows))) {
        protocolViolation('Local terminal resize receipt does not match its sequence');
      }
    });
    if (sequence > previous) sequences.set(terminalId, sequence);
    return result;
  };

  readonly terminalOutput: Device['terminalOutput'] = (terminalId, offset = DEVICE_CLIENT_DEFAULTS.terminal_output.offset,
      { signal: supplied, follow = DEVICE_CLIENT_DEFAULTS.terminal_output.follow, onEstablished } = {}) => {
    const controller = new AbortController();
    const signal = supplied ? AbortSignal.any([supplied, controller.signal]) : controller.signal;
    const iterator = this.readTerminalOutput({ terminal_id: terminalId, offset, follow }, signal, onEstablished);
    const finish = iterator.return.bind(iterator);
    // Generator.return() alone waits behind any outstanding next().
    iterator.return = value => {
      controller.abort();
      return finish(value);
    };
    return iterator;
  };

  private async *readTerminalOutput(params: DeviceParamsByOperation['terminal.output'], signal: AbortSignal,
      onEstablished?: () => void): ReturnType<Device['terminalOutput']> {
    if (signal.aborted) return;
    const ready = this.require();
    checkParams('terminal_output_params', params);
    try {
      if (params.follow) {
        if (ready.terminal_follow !== true) unsupported('terminal.output follow');
        yield* this.followTerminal(params, signal, onEstablished);
        return;
      }
      const events = await this.channel.request('terminal.output', params, value => {
        const reply = checkResult<'terminal.output'>('terminal_output_result', value);
        if (reply.terminal_id !== params.terminal_id || reply.mode !== 'snapshot' || !reply.events) {
          protocolViolation('Local Device did not return the requested terminal snapshot');
        }
        const cursor = new TerminalCursor(params.offset);
        return reply.events.map(event => cursor.accept(event));
      }, { requestId: newRequestId(), authIdentity: this.identity!, signal });
      for (const event of events) {
        if (signal.aborted) return;
        if (event instanceof DeviceContractError) throw event;
        yield event;
      }
    } catch (error) {
      if (!signal.aborted) throw error;
    }
  }

  private async *followTerminal(params: DeviceParamsByOperation['terminal.output'], signal: AbortSignal,
      onEstablished?: () => void): ReturnType<Device['terminalOutput']> {
    let streamId: string | undefined;
    let ended = false;
    let cancelling: Promise<unknown> | undefined;
    const cancel = () => {
      if (streamId === undefined || ended || cancelling) return;
      const id = streamId;
      cancelling = this.channel.observationClose(id, newRequestId(), value => {
        if (value === null || typeof value !== 'object' || Object.keys(value).length !== 3
          || !('stream_id' in value) || value.stream_id !== id
          || !('resource_effect' in value) || value.resource_effect !== 'none'
          || !('observation' in value) || (value.observation !== 'cancelled' && value.observation !== 'not_found')) {
          protocolViolation('Invalid Local observation close receipt');
        }
      }).catch(() => {});
    };
    const abort = addAbortListener(signal, cancel);
    try {
      const range = await this.channel.request('terminal.output', params, value => {
        const reply = checkResult<'terminal.output'>('terminal_output_result', value);
        const { stream_id: id, base_offset: base, next_offset: end } = reply;
        if (reply.terminal_id !== params.terminal_id || reply.mode !== 'follow' || id === undefined
          || base === undefined || end === undefined || base < params.offset || end < base) {
          protocolViolation('Local Device did not return the requested terminal observation');
        }
        streamId = id;
        // A cancelled caller may have stopped waiting before its open receipt arrived.
        if (signal.aborted) cancel();
        return { id, base, end };
      }, { requestId: newRequestId(), authIdentity: this.identity!, signal });
      if (signal.aborted) return;
      onEstablished?.();
      const cursor = new TerminalCursor(params.offset, range);
      while (!signal.aborted) {
        const event = await this.channel.observationNext(range.id, newRequestId(), value => {
          if (value === null || typeof value !== 'object' || !Object.hasOwn(value, 'event') || Object.keys(value).length !== 1) {
            protocolViolation('Invalid Local observation reply');
          }
          const { event } = value as { event: unknown };
          if (event === null) return null;
          if (!validateDeviceDefinition('stream_event', event)) protocolViolation('Invalid Local terminal event');
          return cursor.accept(event as DeviceStreamEvent);
        }, signal);
        if (signal.aborted) return;
        if (event === null) continue;
        if (event instanceof DeviceContractError) throw event;
        ended = event.event === 'end';
        yield event;
        if (ended) return;
      }
    } finally {
      abort[Symbol.dispose]();
      cancel();
    }
  }

  readonly terminalClose: Device['terminalClose'] = async terminalId => {
    const result = await this.terminalRequest('terminal.close', { terminal_id: terminalId });
    this.channel.resizeSequences.delete(terminalId);
    return result;
  };

  close(): Promise<void> { return this.channel.close(); }
}

export function connectLocalDevice(options: ConnectLocalDeviceOptions): Promise<LocalDevice> {
  return LocalDevice.connect(options);
}
