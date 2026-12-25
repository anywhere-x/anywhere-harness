import type { ChildProcess } from 'node:child_process';
import { createRequire } from 'node:module';
import { addAbortListener } from 'node:events';
import { readFileSync } from 'node:fs';
import type { Readable, Writable } from 'node:stream';
import { pathToFileURL } from 'node:url';
import { FileWriteError, type FileWriteIdentity, type SandboxFeatures, type SandboxKind } from '@anywhere-x/device-protocol';
import {
  assertJsonValue, DEVICE_CONTRACT_DIGEST, DEVICE_PROTOCOL_VERSION_V11,
  DeviceContractError, parseDeviceJson, validateDeviceDefinition, type AuthAuthContext,
  type V11Directories, type V11FingerprintAuthIdentity,
} from '@anywhere-x/device-protocol/v11';
import { DeviceV11TransportError } from './device-v11-client.js';

/** The private frame shape this SDK actually implements: its request members and ready
 * parsing match v6. This is deliberately a literal rather than a value read from
 * the manifest -- reading it there would let a regenerated manifest silently claim the
 * SDK speaks a future version while its frames stay v6. The manifest remains the digest authority; this
 * constant stays the implementation authority, and the two must agree exactly. */
const LOCAL_IPC_IMPLEMENTATION_VERSION = 6 as const;
const MAX_FRAME_BYTES = 32 * 1024 * 1024;
const MAX_FILE_BYTES = 16 * 1024 * 1024;
const MAX_FILE_WRITE_BYTES = 20 * 1024 * 1024;
const MAX_OBSERVATION_REQUEST_BYTES = 8192;
// Rust releases each idle demand after 15 seconds. This includes IPC overhead.
const OBSERVATION_REPLY_TIMEOUT_MS = 20_000;
const SHUTDOWN_GRACE_MS = 6_000;
const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

export type LocalOperation = 'capabilities' | 'file.stat' | 'file.read' | 'file.write' | 'file.list'
  | 'exec' | 'terminal.open' | 'terminal.status' | 'terminal.input' | 'terminal.resize' | 'terminal.output' | 'terminal.close';
const OBSERVATION_NEXT = 'observation.next';
const OBSERVATION_CLOSE = 'observation.close';
type ObservationOperation = typeof OBSERVATION_NEXT | typeof OBSERVATION_CLOSE;
export const LOCAL_LIST_PAGE_LIMIT = 256;
const LOCAL_CURSOR = /^[0-9a-f]{32}$/;

interface ListPageRequest { limit: number; cursor?: string }
interface ListPageReply { next_cursor: string | null }

/** Runtime facts verified during the private IPC handshake. */
export interface LocalDeviceReady {
  readonly type: 'ready';
  readonly ipc_version: typeof LOCAL_IPC_IMPLEMENTATION_VERSION;
  readonly protocol_version: 11;
  readonly contract_digest: string;
  /** The private frame's own digest. Pairing is measured on this and `ipc_version`,
   * never assumed from co-packaging; a mismatch retires the child at the handshake. */
  readonly local_frame_digest: string;
  /** Host binding supplied by the SDK caller; never sent on the pipe. */
  readonly device_id: string;
  readonly runtime_instance_id: string;
  readonly runtime_version: string;
  readonly os: 'darwin' | 'linux' | 'windows' | 'posix';
  readonly arch: string;
  /** The mechanism this host verified, declared only as a fact (DV-09). It never
   * adds an operation: a device that reports a sandbox without `exec` runs nothing.
   * The registered set is the machine contract's `none | seatbelt | bubblewrap |
   * windows-acl-write`; the SDK must not narrow it to the mechanisms one host verifies. */
  readonly sandbox: SandboxKind;
  readonly sandbox_reason: string;
  readonly sandbox_features?: Readonly<SandboxFeatures>;
  readonly shell?: string;
  readonly shell_syntax?: string;
  /** Missing on snapshot-only Local IPC builds. */
  readonly terminal_follow?: boolean;
  readonly request_dedupe: false;
  readonly file_stat_hash: boolean;
  readonly file_create_new: boolean;
  readonly max_frame_bytes: number;
  /** Maximum bytes returned by one range read. */
  readonly max_file_bytes: number;
  /** Maximum raw bytes accepted by one publication. */
  readonly max_file_write_bytes: number;
  /** The named directories the Device resolved at startup, each as its stable path
   * (the contract's `directories`). A name that did not resolve is absent. */
  readonly directories: V11Directories;
}

interface ChannelOptions {
  deviceId: string;
  readyTimeoutMs: number;
  timeoutMs: number;
  signal?: AbortSignal;
  /** The pairing authority this channel measures the ready frame against. It is
   * supplied by the caller that already holds it, so the channel never reads a
   * manifest itself and cannot be constructed without one. */
  pairing: LocalFramePairing;
}

type PrivateChild = ChildProcess & { stdin: Writable; stdout: Readable };
type JsonObject = Record<string, unknown>;
type DispatchStage = 'not_sent' | 'sent';
type UnsuccessfulCertainty = 'not_executed' | 'unknown';

interface FrameRequest extends Omit<Required<FileWriteIdentity>, 'device_id'> {
  protocol_version: 11;
  operation: LocalOperation | ObservationOperation;
  params: JsonObject;
}

interface Request extends FrameRequest {
  operation: LocalOperation;
  auth_identity: V11FingerprintAuthIdentity;
  params: JsonObject;
  page?: ListPageRequest;
}

/** Observation controls have their own schema (local-observation.schema.json): it carries no
 * `auth_identity`. Ownership was established when the terminal.output follow that
 * issued the stream was opened, so the controls inherit that authorization instead
 * of restating it, and the frame stays inside its closed member set. */
interface ObservationRequest extends FrameRequest {
  operation: ObservationOperation;
  params: { stream_id: string };
}

interface RequestOptions {
  requestId: string;
  signal?: AbortSignal;
  page?: ListPageRequest;
  replyTimeoutMs?: number;
  /** The five-key identity projection of the immutable context this call is bound to. */
  authIdentity: V11FingerprintAuthIdentity;
}

interface Pending {
  request: Request | ObservationRequest;
  accept: (result: unknown, page: ListPageReply | undefined, frameSize: number) => void;
  reject: (error: DeviceContractError) => void;
  deadline?: number;
  signal?: AbortSignal;
  abortListener?: Disposable;
  timer?: ReturnType<typeof setTimeout>;
}

const readyFields = [
  'type', 'ipc_version', 'protocol_version', 'contract_digest', 'local_frame_digest', 'runtime_instance_id',
  'runtime_version', 'os', 'arch', 'sandbox', 'sandbox_reason', 'request_dedupe',
  'file_stat_hash', 'file_create_new', 'max_frame_bytes', 'max_file_bytes', 'max_file_write_bytes',
  'directories',
];
const replyFields = ['runtime_instance_id', 'request_id', 'operation', 'state', 'result_certainty'];
/** The machine contract's registered sandbox mechanisms (DV-09). A Local host
 * declares which one it verified; the SDK accepts any registered name and rejects
 * the rest. The kind is a fact only and grants no operation or PTY capability. */
const LOCAL_SANDBOX_KINDS: readonly SandboxKind[] = Object.freeze(['none', 'seatbelt', 'bubblewrap', 'windows-acl-write']);

export function validLocalId(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0 && value.length <= 512
    && !value.includes('\0') && [...value].length <= 256;
}

/** The declared syntax statement (DV-21's `shell_syntax`).
 *
 * A sentence rather than an identifier: it is NOT bounded by the `id` rules `validLocalId`
 * applies (256 code points, which the real DV-21 statement at 289 already exceeds). The
 * ceiling is the generated frame schema's `maxLength`, handed in through the pairing, so the
 * number exists exactly once and the Device reads the same declaration. Counted in code
 * points, the unit the schema's `maxLength` uses. NUL and the empty string are still refused. */
function validDeclaredSyntax(value: unknown, max: number): value is string {
  return typeof value === 'string' && value.length > 0 && !value.includes('\0')
    && [...value].length <= max;
}

function isObject(value: unknown): value is JsonObject {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function hasFields(value: JsonObject, fields: readonly string[]): boolean {
  return Object.keys(value).length === fields.length && fields.every(field => Object.hasOwn(value, field));
}

function violation(detail: string): DeviceContractError {
  return new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', detail);
}

/** The five-key identity projection of an already validated producer auth context, the
 * same shape the HTTP request carries (DV-29). It is a hash projection and never a
 * credential: product auth/key versions are dropped, and only fields the context
 * actually has survive -- an absent field becomes null here, never a fabricated one. */
export function localAuthIdentity(context: AuthAuthContext): V11FingerprintAuthIdentity {
  const agent = context.kind === 'agent_session';
  const identity: V11FingerprintAuthIdentity = {
    kind: context.kind,
    product_id: context.product_id ?? null,
    session_id: agent ? context.session_id : null,
    agent_id: agent ? context.agent_id : null,
    authorization_context_id: agent ? null : context.authorization_context_id,
  };
  if (!validateDeviceDefinition('fingerprint_auth_identity', identity)) {
    throw new DeviceContractError('INVALID_ARGUMENT', 'Local Device identity projection violates its declared contract');
  }
  return Object.freeze(identity);
}

function unavailable(detail = 'Local Device channel is closed'): DeviceContractError {
  return new DeviceContractError('DEVICE_UNAVAILABLE', detail);
}

function cancelled(): DeviceContractError {
  return unavailable('Local Device request was cancelled');
}

/** One validated pairing authority: the frame digest the manifest names, tied to the
 * exact implementation version this SDK frames. It is resolved lazily -- on the first
 * `connect`, before any child is spawned -- so importing this module never touches the
 * local filesystem and never depends on a manifest being installed beside the SDK. */
export interface LocalFramePairing {
  readonly ipc_version: typeof LOCAL_IPC_IMPLEMENTATION_VERSION;
  readonly local_frame_digest: string;
  readonly source: string;
  /** The `shell_syntax` ceiling this frame declares, read from the generated frame schema.
   *
   * DV-21's statement is a sentence rather than an identifier, so it does not obey the `id`
   * rules. The number lives in exactly one place -- the machine schema the Rust Device also
   * reads -- and is never defaulted here: a schema without a usable bound fails pairing
   * instead of letting a guessed ceiling through. */
  readonly shell_syntax_max: number;
}

const LOCAL_DIGEST = /^[0-9a-f]{64}$/;
/** The published contract package that carries the private frame's digest. */
const MANIFEST_SPECIFIER = '@anywhere-x/device-protocol/contracts/manifest.json';
/** The generated frame schema that declares the `shell_syntax` ceiling, published beside the
 * manifest. `loadLocalFramePairing` reads it from the manifest's own directory unless the
 * caller names another copy. */
const FRAME_SCHEMA_FILE = 'device-local-frame.schema.json';

function pairingIncompatible(detail: string): DeviceContractError {
  return new DeviceContractError('DEVICE_PROTOCOL_INCOMPATIBLE', detail);
}

/** Read the manifest's `local_ipc_version` and `local_frame_digest`, then require the
 * version to equal what this SDK implements. `contract_digest` stays the HTTP digest
 * and is not read here. A newer manifest cannot change the wire version this SDK implements.
 *
 * The `shell_syntax` ceiling is read from the frame schema beside the manifest (or the copy
 * `schemaUrl` names), after the manifest itself has paired: a broken schema can never mask
 * the manifest's own failure, and a manifest that does not pair never reads the schema. */
export function loadLocalFramePairing(manifestUrl: URL, schemaUrl: URL = new URL(FRAME_SCHEMA_FILE, manifestUrl)): LocalFramePairing {
  const source = manifestUrl.href;
  let document: unknown;
  try {
    document = JSON.parse(readFileSync(manifestUrl, 'utf8'));
  } catch (error) {
    throw pairingIncompatible(`Local Device manifest is unreadable or not valid JSON at ${source}: `
      + (error instanceof Error ? error.message : 'unknown error'));
  }
  // The manifest pairs first, on its own. Only then is the schema read, so a broken schema can
  // never mask the manifest's own failure and a manifest that does not pair never reads it.
  const facts = manifestFacts(source, document);
  return Object.freeze({ ...facts, source, shell_syntax_max: shellSyntaxMaxFrom(schemaUrl, source) });
}

/** The schema's `shell_syntax.maxLength`, or a pairing failure. A missing or unusable bound is
 * never replaced by a default: the SDK cannot honour a ceiling it was not told, and a guessed
 * one would admit a frame the Device would not send. */
function shellSyntaxMaxFrom(schemaUrl: URL, manifestSource: string): number {
  const source = schemaUrl.href;
  let schema: unknown;
  try {
    schema = JSON.parse(readFileSync(schemaUrl, 'utf8'));
  } catch (error) {
    throw pairingIncompatible(`Local Device frame schema is unreadable or not valid JSON at ${source} `
      + `(pairing ${manifestSource}): ` + (error instanceof Error ? error.message : 'unknown error'));
  }
  const properties = (schema as { $defs?: { local_ready?: { properties?: Record<string, unknown> } } } | null)
    ?.$defs?.local_ready?.properties;
  const bound = properties != null && typeof properties === 'object' && !Array.isArray(properties)
    ? (properties.shell_syntax as { maxLength?: unknown } | undefined)?.maxLength
    : undefined;
  if (typeof bound !== 'number' || !Number.isSafeInteger(bound) || bound < 1) {
    throw pairingIncompatible(`Local Device frame schema at ${source} declares no usable shell_syntax maxLength `
      + `(pairing ${manifestSource})`);
  }
  return bound;
}

/** Validate one already-parsed manifest document against what this SDK frames. */
function manifestFacts(source: string, document: unknown): Pick<LocalFramePairing, 'ipc_version' | 'local_frame_digest'> {
  if (!isObject(document)) throw pairingIncompatible(`Local Device manifest at ${source} is not a JSON object`);
  const declared = document.local_ipc_version;
  const digest = document.local_frame_digest;
  if (typeof declared !== 'number' || !Number.isSafeInteger(declared)) {
    throw pairingIncompatible(`Local Device manifest at ${source} is missing an integer local_ipc_version`);
  }
  if (typeof digest !== 'string' || !LOCAL_DIGEST.test(digest)) {
    throw pairingIncompatible(`Local Device manifest at ${source} is missing a 64-hex local_frame_digest`);
  }
  // Strict equality, the same rule Device and Engine apply: no downgrade, no upgrade.
  if (declared !== LOCAL_IPC_IMPLEMENTATION_VERSION) {
    throw pairingIncompatible(`Local Device manifest at ${source} declares local_ipc_version ${declared}, `
      + `but this SDK only frames v${LOCAL_IPC_IMPLEMENTATION_VERSION}`);
  }
  return { ipc_version: LOCAL_IPC_IMPLEMENTATION_VERSION, local_frame_digest: digest };
}

/** Resolve the published manifest through Node's own package resolution. A resolution
 * failure is reported as `DEVICE_PROTOCOL_INCOMPATIBLE`: the SDK cannot prove pairing,
 * so it must not start a Device. Nothing here runs at import time. */
function pairingFromPublishedPackage(): LocalFramePairing {
  let url: URL;
  try {
    url = pathToFileURL(createRequire(import.meta.url).resolve(MANIFEST_SPECIFIER));
  } catch (error) {
    throw pairingIncompatible(`Local Device manifest ${MANIFEST_SPECIFIER} could not be resolved: `
      + (error instanceof Error ? error.message : 'unknown error'));
  }
  return loadLocalFramePairing(url);
}

let cachedPairing: LocalFramePairing | undefined;

/** The pairing every channel measures against, resolved once, before any spawn.
 *
 * Deliberately not an import-time constant: importing `@anywhere-x/engine-sdk` must not depend on
 * a manifest file being installed beside it, and a failure must be attributable to the
 * Local Device call that asked for it. A success is cached; a failure is not, so a
 * repaired installation recovers on the next connect instead of staying poisoned. */
export function localFramePairing(): LocalFramePairing {
  cachedPairing ??= pairingFromPublishedPackage();
  return cachedPairing;
}

function checkReady(value: JsonObject, { deviceId, pairing }: ChannelOptions): LocalDeviceReady {
  if (value.type !== 'ready') throw violation('Invalid Local Device ready frame');
  if (typeof value.protocol_version === 'number' && value.protocol_version < DEVICE_PROTOCOL_VERSION_V11) {
    throw new DeviceContractError('DEVICE_PROTOCOL_TOO_OLD', 'Local Device requires protocol version 11');
  }
  // A missing or extra member is a shape violation, never a version outcome: the frame
  // set is exact, so a v1 ready frame that omits `local_frame_digest` is reported as such.
  const optionalFields = ['terminal_follow', 'shell', 'shell_syntax'].filter(key => Object.hasOwn(value, key));
  if (!hasFields(value, [...readyFields, ...optionalFields])) throw violation('Invalid Local Device ready frame');
  // Pairing is measured on the private frame's own two fields, after the shape is known,
  // and before any request is framed. The expected version is the implementation constant
  // (v6), and the expected digest is the manifest's (the digest authority); an exact
  // equality on both means a v5 peer is refused, never accepted because the dependency
  // was regenerated. `contract_digest` stays the HTTP operations digest and is checked too.
  if (value.ipc_version !== pairing.ipc_version || value.protocol_version !== DEVICE_PROTOCOL_VERSION_V11
    || value.local_frame_digest !== pairing.local_frame_digest || value.contract_digest !== DEVICE_CONTRACT_DIGEST) {
    throw new DeviceContractError('DEVICE_PROTOCOL_INCOMPATIBLE', 'Local Device protocol or frame digest is incompatible');
  }
  if (!validLocalId(value.runtime_instance_id)
    || !validLocalId(value.runtime_version) || !validLocalId(value.arch)
    || !['darwin', 'linux', 'windows', 'posix'].some(os => value.os === os)) {
    throw violation('Local Device ready identity is invalid');
  }
  if (!LOCAL_SANDBOX_KINDS.some(kind => value.sandbox === kind)
    || typeof value.sandbox_reason !== 'string' || value.request_dedupe !== false
    || (Object.hasOwn(value, 'terminal_follow') && typeof value.terminal_follow !== 'boolean')
    || (Object.hasOwn(value, 'shell') !== Object.hasOwn(value, 'shell_syntax'))
    || (Object.hasOwn(value, 'shell') && (!validLocalId(value.shell)
      || !validDeclaredSyntax(value.shell_syntax, pairing.shell_syntax_max)))
    || typeof value.file_stat_hash !== 'boolean' || typeof value.file_create_new !== 'boolean'
    || value.max_frame_bytes !== MAX_FRAME_BYTES || typeof value.max_file_bytes !== 'number'
    || !Number.isSafeInteger(value.max_file_bytes) || value.max_file_bytes < 1 || value.max_file_bytes > MAX_FILE_BYTES
    || typeof value.max_file_write_bytes !== 'number' || !Number.isSafeInteger(value.max_file_write_bytes)
    || value.max_file_write_bytes < 1 || value.max_file_write_bytes > MAX_FILE_WRITE_BYTES) {
    throw violation('Local Device ready capabilities are invalid');
  }
  // The contract's own `directories` definition: a name is one of the registered
  // names and its value is a non-empty path; a name that did not resolve is absent.
  if (!isObject(value.directories) || !validateDeviceDefinition('directories', value.directories)) {
    throw violation('Local Device ready directories are invalid');
  }
  return Object.freeze({ ...value, device_id: deviceId }) as unknown as LocalDeviceReady;
}

function failureFor(deviceId: string, request: FrameRequest, error: DeviceContractError, stage: DispatchStage,
                    certainty: UnsuccessfulCertainty): DeviceContractError {
  if (request.operation === 'file.write') {
    const identity = { request_id: request.request_id, runtime_instance_id: request.runtime_instance_id, device_id: deviceId };
    if (certainty === 'unknown') {
      return new FileWriteError('RESULT_UNKNOWN', 'Local file publication may have happened. Check the device before another write.',
        identity, stage, certainty);
    }
    return new FileWriteError(error.code, error.message, identity, stage, certainty);
  }
  if (certainty === 'unknown' && ['exec', 'terminal.open',
    'terminal.input', 'terminal.resize', 'terminal.close'].includes(request.operation)) {
    return new DeviceV11TransportError('RESULT_UNKNOWN', 'Local operation may have executed. Check the device before another execution.',
      stage, certainty);
  }
  return new DeviceV11TransportError(error.code, error.message, stage, certainty);
}

/** One pinned child, independently correlated commands and independently correlated observation demands. */
export class LocalIpcChannel {
  private facts?: LocalDeviceReady;
  private ended = false;
  private readonly pending = new Map<string, Pending>();
  private backpressured = false;
  private readonly queued = new Set<Pending>();
  private readonly observations = new Map<string, Pending>();
  /** Terminal geometry sequences belong to the one Runtime this channel is the pipe to,
   * not to a caller's view of it. Two views over the same channel must advance one
   * sequence: a second view that reused a number the first already applied would be
   * answered `applied:false` while its caller believed it had resized. */
  readonly resizeSequences = new Map<string, bigint>();
  private readonly exited: Promise<void>;
  private readonly header = Buffer.allocUnsafe(4);
  private headerBytes = 0;
  private body?: Buffer;
  private bodyBytes = 0;

  private constructor(private readonly child: PrivateChild, private readonly options: ChannelOptions,
                      private readonly onReady: (facts: LocalDeviceReady) => void,
                      private readonly onStartupFailure: (error: DeviceContractError) => void) {
    this.exited = new Promise(resolveExit => child.once('close', () => {
      resolveExit();
      this.end(this.eofError());
    }));
    child.on('error', () => this.end(unavailable('Local Device process failed')));
    child.stdin.on('drain', () => { this.backpressured = false; this.pump(); });
    child.stdin.on('error', () => this.end(unavailable('Local Device request pipe failed')));
    child.stdout.on('error', () => this.end(unavailable('Local Device reply pipe failed')));
    child.stdout.on('end', () => this.end(this.eofError()));
    child.stdout.on('data', (chunk: Buffer) => this.feed(chunk));
  }

  static async connect(child: PrivateChild, options: ChannelOptions): Promise<LocalIpcChannel> {
    let onReady!: (facts: LocalDeviceReady) => void;
    let onStartupFailure!: (error: DeviceContractError) => void;
    const ready = new Promise<LocalDeviceReady>((resolve, reject) => { onReady = resolve; onStartupFailure = reject; });
    const channel = new LocalIpcChannel(child, options, onReady, onStartupFailure);
    const startupTimer = setTimeout(() => channel.end(unavailable('Local Device did not announce readiness in time')), options.readyTimeoutMs);
    const abort = options.signal && addAbortListener(options.signal, () => channel.end(cancelled()));
    try {
      if (options.signal?.aborted) channel.end(cancelled());
      await ready;
      channel.assertOpen();
      return channel;
    } catch (error) {
      await channel.close();
      throw error;
    } finally {
      clearTimeout(startupTimer);
      abort?.[Symbol.dispose]();
    }
  }

  get ready(): LocalDeviceReady { return this.facts!; }

  assertOpen(): void {
    if (this.ended) throw unavailable();
  }

  async request<T>(operation: LocalOperation, params: JsonObject,
                   validateResult: (value: unknown, page: ListPageReply | undefined, frameSize: number) => T,
                   { requestId, signal, page, replyTimeoutMs = this.options.timeoutMs, authIdentity }: RequestOptions): Promise<T> {
    // No command leaves this process without the identity of the context it is bound to.
    if (authIdentity === undefined || !validateDeviceDefinition('fingerprint_auth_identity', authIdentity)) {
      throw new DeviceContractError('INVALID_ARGUMENT', 'Local Device command requires a validated auth identity');
    }
    const { runtime_instance_id } = this.ready;
    const request: Request = { protocol_version: DEVICE_PROTOCOL_VERSION_V11, runtime_instance_id,
      request_id: requestId, operation, auth_identity: authIdentity, params, ...(page === undefined ? {} : { page }) };
    if (this.ended) throw failureFor(this.options.deviceId, request, unavailable(), 'not_sent', 'not_executed');
    if (signal?.aborted) throw failureFor(this.options.deviceId, request, cancelled(), 'not_sent', 'not_executed');
    return new Promise((resolve, reject) => {
      const pending: Pending = { request, signal, deadline: performance.now() + replyTimeoutMs,
        accept: (result, page, frameSize) => resolve(validateResult(result, page, frameSize)), reject };
      pending.abortListener = signal && addAbortListener(signal, () => {
        if (this.pending.get(requestId) === pending) {
          pending.reject(failureFor(this.options.deviceId, request, cancelled(), 'sent', 'unknown'));
        } else if (this.queued.delete(pending)) this.rejectUnsent(pending, cancelled());
      });
      this.queued.add(pending);
      pending.timer = setTimeout(() => {
        if (this.pending.get(requestId) === pending) {
          pending.reject(failureFor(this.options.deviceId, request, unavailable('Local Device did not return a reply in time'), 'sent', 'unknown'));
        } else if (this.queued.delete(pending)) {
          this.rejectUnsent(pending, this.queueExpired());
        }
      }, replyTimeoutMs);
      this.pump();
    });
  }

  private queueExpired(): DeviceContractError {
    return new DeviceContractError('REQUEST_EXPIRED', 'Local Device command expired before it could be sent');
  }

  async observationNext<T>(streamId: string, requestId: string, validate: (value: unknown) => T, signal?: AbortSignal): Promise<T> {
    return this.observationControl(OBSERVATION_NEXT, streamId, requestId, validate, signal);
  }

  observationClose<T>(streamId: string, requestId: string, validate: (value: unknown) => T): Promise<T> {
    return this.observationControl(OBSERVATION_CLOSE, streamId, requestId, validate);
  }

  private async observationControl<T>(operation: ObservationOperation, streamId: string, requestId: string,
      validate: (value: unknown) => T, signal?: AbortSignal): Promise<T> {
    const { runtime_instance_id } = this.ready;
    const request: ObservationRequest = { protocol_version: DEVICE_PROTOCOL_VERSION_V11, runtime_instance_id,
      request_id: requestId, operation, params: { stream_id: streamId } };
    this.assertOpen();
    if (this.ready.terminal_follow !== true) throw new DeviceContractError('DEVICE_UNSUPPORTED', 'Local terminal observation is unavailable');
    if (signal?.aborted) throw cancelled();
    if (!validLocalId(streamId) || !validLocalId(requestId)) throw new DeviceContractError('INVALID_ARGUMENT', 'Invalid Local observation identity');
    if (this.observations.has(requestId) || this.pending.has(requestId) || [...this.queued].some(item => item.request.request_id === requestId)) throw new DeviceContractError('REQUEST_CONFLICT', 'Local observation demand ID is pending');
    assertJsonValue(request);
    const body = Buffer.from(JSON.stringify(request));
    if (body.length > MAX_OBSERVATION_REQUEST_BYTES) throw new DeviceContractError('INVALID_ARGUMENT', 'Local observation demand is too large');
    const frame = Buffer.allocUnsafe(body.length + 4);
    frame.writeUInt32BE(body.length);
    body.copy(frame, 4);
    return new Promise((resolve, reject) => {
      const pending: Pending = { request, accept: value => resolve(validate(value)), reject };
      pending.abortListener = signal && addAbortListener(signal, () => reject(cancelled()));
      this.observations.set(requestId, pending);
      pending.timer = setTimeout(() => reject(unavailable('Local Device did not return its observation reply in time')), OBSERVATION_REPLY_TIMEOUT_MS);
      try { this.child.stdin.write(frame); }
      catch { this.end(unavailable('Local Device request pipe failed')); }
    });
  }

  private pump(): void {
    if (this.ended || this.backpressured) return;
    for (const next of this.queued) {
      this.queued.delete(next);
      if (this.pending.has(next.request.request_id) || this.observations.has(next.request.request_id)) {
        this.rejectUnsent(next, new DeviceContractError('REQUEST_CONFLICT', 'Local Device request ID is pending'));
        continue;
      }
      if (next.signal?.aborted) {
        this.rejectUnsent(next, cancelled());
        continue;
      }
      let frame: Buffer;
      try {
        if (!validLocalId(next.request.request_id)) throw new DeviceContractError('INVALID_ARGUMENT', 'Invalid Local Device request ID');
        assertJsonValue(next.request);
        const text = JSON.stringify(next.request);
        const size = Buffer.byteLength(text);
        if (size > this.ready.max_frame_bytes) {
          const error = new DeviceContractError('RESOURCE_EXHAUSTED', 'Local Device request frame exceeds its limit');
          this.rejectUnsent(next, error);
          continue;
        }
        frame = Buffer.allocUnsafe(size + 4);
        frame.writeUInt32BE(size);
        frame.write(text, 4, size, 'utf8');
      } catch (error) {
        this.rejectUnsent(next, error instanceof DeviceContractError ? error
          : new DeviceContractError('INVALID_ARGUMENT', 'Could not encode Local Device request'));
        continue;
      }

      // Node may run this microtask before an already-due timer callback.
      if (next.deadline !== undefined && performance.now() >= next.deadline) {
        this.rejectUnsent(next, this.queueExpired());
        continue;
      }
      // Keep the enqueue timer as the watchdog until the paired reply or channel close.
      this.pending.set(next.request.request_id, next);
      try { this.backpressured = !this.child.stdin.write(frame); }
      catch { this.end(unavailable('Local Device request pipe failed')); }
      if (this.ended || this.backpressured) return;
    }
  }

  private feed(chunk: Buffer): void {
    try {
      let offset = 0;
      while (!this.ended && offset < chunk.length) {
        if (this.facts && this.pending.size === 0 && this.observations.size === 0) throw violation('Local Device sent unsolicited bytes');
        if (!this.body) {
          const size = Math.min(4 - this.headerBytes, chunk.length - offset);
          chunk.copy(this.header, this.headerBytes, offset, offset + size);
          this.headerBytes += size;
          offset += size;
          if (this.headerBytes < 4) return;
          const length = this.header.readUInt32BE();
          if (length === 0 || length > MAX_FRAME_BYTES) throw violation('Local Device frame length is outside its limit');
          this.body = Buffer.allocUnsafe(length);
        }
        const size = Math.min(this.body.length - this.bodyBytes, chunk.length - offset);
        chunk.copy(this.body, this.bodyBytes, offset, offset + size);
        this.bodyBytes += size;
        offset += size;
        if (this.bodyBytes === this.body.length) {
          const body = this.body;
          this.body = undefined;
          this.headerBytes = this.bodyBytes = 0;
          this.acceptFrame(body);
        }
      }
    } catch (error) {
      this.end(error instanceof DeviceContractError && error.code !== 'INVALID_ARGUMENT' ? error
        : violation('Invalid Local Device reply frame'));
    }
  }

  private acceptFrame(body: Buffer): void {
    const frame = parseDeviceJson(decoder.decode(body));
    if (!isObject(frame)) throw violation('Local Device frame is not an object');
    if (!this.facts) {
      this.facts = checkReady(frame, this.options);
      this.onReady(this.facts);
      return;
    }
    const observation = frame.operation === OBSERVATION_NEXT || frame.operation === OBSERVATION_CLOSE;
    const pending = observation ? this.observations.get(frame.request_id as string) : this.pending.get(frame.request_id as string);
    if (!pending) throw violation('Local Device sent an unsolicited reply');
    const request = pending.request;
    const page0 = 'page' in request ? request.page : undefined;
    if (frame.runtime_instance_id !== request.runtime_instance_id
      || frame.request_id !== request.request_id || frame.operation !== request.operation) {
      throw violation('Local Device reply does not match its request or instance');
    }
    const { state, result_certainty: certainty, error } = frame;
    if (state === 'completed') {
      const fields = page0 === undefined ? [...replyFields, 'result'] : [...replyFields, 'result', 'page'];
      if (certainty !== 'known' || !hasFields(frame, fields)) throw violation('Local Device reply has no trusted completion');
      let page: ListPageReply | undefined;
      if (page0 !== undefined) {
        const value = frame.page;
        if (!isObject(value) || !hasFields(value, ['next_cursor'])) throw violation('Invalid Local Device page reply');
        const cursor = value.next_cursor;
        if (cursor !== null && (typeof cursor !== 'string' || !LOCAL_CURSOR.test(cursor))) {
          throw violation('Invalid Local Device pagination cursor');
        }
        page = { next_cursor: cursor };
      }
      pending.accept(frame.result, page, body.length);
    } else {
      const rejected = state === 'rejected' && certainty === 'not_executed';
      const failed = state === 'failed' && (certainty === 'not_executed' || certainty === 'unknown');
      if ((!rejected && !failed) || !hasFields(frame, [...replyFields, 'error']) || !isObject(error)
        || !validateDeviceDefinition('error', error) || (error.code === 'RESULT_UNKNOWN') !== (certainty === 'unknown')) {
        throw violation('Local Device reply has no trusted failure');
      }
      pending.reject(failureFor(this.options.deviceId, request, new DeviceContractError(error.code as string, error.detail as string),
        'sent', certainty as UnsuccessfulCertainty));
    }
    this.cleanup(pending);
    if (observation) {
      this.observations.delete(request.request_id);
    } else {
      this.pending.delete(request.request_id);
    }
  }

  private eofError(): DeviceContractError {
    return this.headerBytes !== 0 ? violation('Local Device closed with a partial frame') : unavailable();
  }

  private cleanup(pending: Pending): void {
    clearTimeout(pending.timer);
    pending.abortListener?.[Symbol.dispose]();
  }

  private rejectUnsent(pending: Pending, error: DeviceContractError): void {
    this.cleanup(pending);
    pending.reject(failureFor(this.options.deviceId, pending.request, error, 'not_sent', 'not_executed'));
  }

  private end(error: DeviceContractError): void {
    if (this.ended) return;
    this.ended = true;
    this.body = undefined;
    for (const pending of this.pending.values()) {
      this.cleanup(pending);
      void this.exited.then(() => pending.reject(failureFor(this.options.deviceId, pending.request, error, 'sent', 'unknown')));
    }
    this.pending.clear();
    for (const demand of this.observations.values()) {
      this.cleanup(demand);
      demand.reject(failureFor(this.options.deviceId, demand.request, error, 'sent', 'unknown'));
    }
    this.observations.clear();
    for (const next of this.queued) this.rejectUnsent(next, unavailable());
    this.queued.clear();
    this.onStartupFailure(error);

    // EOF lets the Device terminate and reap the processes it owns. Keep
    // draining stdout during that grace period, discarding any late reply.
    this.child.stdin.end();
    const killTimer = setTimeout(() => {
      if (this.child.pid !== undefined && this.child.exitCode === null && this.child.signalCode === null) {
        this.child.kill('SIGKILL');
      }
      this.child.stdin.destroy();
      this.child.stdout.destroy();
    }, SHUTDOWN_GRACE_MS);
    void this.exited.then(() => clearTimeout(killTimer));
  }

  /** Resolves only after the owned child and its stdio have closed. */
  async close(): Promise<void> {
    this.end(unavailable());
    await this.exited;
  }
}
