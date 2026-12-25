import {
  DEVICE_ENDPOINT_LIMITS, DEVICE_ENDPOINT_ROUTES, DEVICE_ENDPOINT_CLOSE_CODES,
  assertDeviceEndpointFrame, validateDeviceEndpointDefinition,
  assertDeviceIdentityV11, assertDeviceRequestV11, assertDeviceResponseV11,
  parseDeviceJson, requestFingerprint, validateDeviceDefinition,
  type AuthAuthorizationEnvelope, type EndpointFrame,
  type DeviceIdentityV11, type DeviceRequestV11, type DeviceResponseV11,
} from '@anywhere-x/device-protocol/v11';
import { IpcError } from './reverse-ipc.js';
import { isMcpToolCall } from './mcp-device-request.js';
import { RustReverseRuntime, type RustReverseDeviceOptions } from './rust-reverse-runtime.js';

type DeviceEndpointFrame = EndpointFrame;
type RequestFrame = Extract<EndpointFrame, { type: 'request' }>;
const limits = DEVICE_ENDPOINT_LIMITS;
const { path: connectPath, client_url_policy: connectUrlPolicy } = DEVICE_ENDPOINT_ROUTES.connect;

/** The owner's closed operation set and path boundaries a reverse Device is started with. */
export interface OwnerScope { operations: string[]; read_roots: string[]; write_roots: string[]; deny_roots: string[]; allow_unsandboxed: boolean; }

export interface ReverseDeviceConnection {
  endpoint: string;
  connectionId: string;
  deviceId: string;
  runtimeInstanceId: string;
}
export interface ReverseDeviceOptions {
  deviceId: string;
  credential: string;
  scope: OwnerScope;
  connectUrl: string;
  /** Permit an explicit non-loopback ws:// URL for this connection. Defaults to false. */
  allowInsecureWebSocket?: boolean;
  endpoint?: string;
  enablePty?: boolean;
  /** Called for each attempt. Only the host creates product JWTs. */
  getProductToken(context: { signal: AbortSignal }): string | Promise<string>;
  /** Persist the engine-produced endpoint before any incoming request can execute. */
  onEndpoint(connection: ReverseDeviceConnection & { signal: AbortSignal }): void | Promise<void>;
}
export type IndependentDeviceOptions = Omit<RustReverseDeviceOptions, 'getProductToken'> & {
  registration: 'independent';
  reconnectToken: string;
};
type ReverseDeviceConnectionOptions = Pick<ReverseDeviceOptions,
  'connectUrl' | 'allowInsecureWebSocket' | 'endpoint' | 'onEndpoint'> & (
    { registration?: 'product'; getProductToken: ReverseDeviceOptions['getProductToken'] }
    | { registration: 'independent'; reconnectToken: string }
  );
/** Private Device operations and lifetime used by the reverse WS connector. */
export interface ReverseDeviceRuntimeAdapter {
  readonly signal: AbortSignal;
  close(): Promise<void>;
  identity(): Promise<DeviceIdentityV11>;
  dispatch(request: DeviceRequestV11, transport: 'ws'): Promise<DeviceResponseV11>;
  detachObservation(id: string): Promise<void>;
  authorizeObservation(id: string, auth: AuthAuthorizationEnvelope, transport: 'ws'): Promise<void>;
  cancelObservation(id: string, auth: AuthAuthorizationEnvelope, transport: 'ws'): Promise<{ ok: true }>;
  observe(id: string, auth: AuthAuthorizationEnvelope, transport: 'ws', signal: AbortSignal): AsyncGenerator<unknown>;
}
export type ReverseDeviceBridge = Pick<ReverseDeviceConnector, 'identity' | 'start' | 'connection' | 'failure' | 'disconnect' | 'close'>;

interface Deferred<T> { promise: Promise<T>; resolve(value: T): void; reject(error: unknown): void; }
function deferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void, reject!: (error: unknown) => void;
  const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}
function unavailable(): IpcError { return new IpcError('DEVICE_UNAVAILABLE', 'Reverse device connection is unavailable'); }
function abortable<T>(promise: Promise<T>, signal: AbortSignal, timeoutMs?: number): Promise<T> {
  return new Promise((resolve, reject) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const finish = (error?: unknown, value?: T) => {
      signal.removeEventListener('abort', abort);
      if (timer) clearTimeout(timer);
      if (error !== undefined) reject(error); else resolve(value as T);
    };
    const abort = () => finish(unavailable());
    signal.addEventListener('abort', abort, { once: true });
    if (timeoutMs !== undefined) timer = setTimeout(abort, timeoutMs);
    promise.then(value => finish(undefined, value), error => finish(error));
    if (signal.aborted) abort();
  });
}
function pause(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise(resolve => {
    const done = () => { clearTimeout(timer); signal.removeEventListener('abort', done); resolve(); };
    const timer = setTimeout(done, ms);
    signal.addEventListener('abort', done, { once: true });
    if (signal.aborted) done();
  });
}
function connectUrl(raw: string, allowInsecureWebSocket: boolean): string {
  let url: URL;
  try { url = new URL(raw); } catch { throw new IpcError('INVALID_ARGUMENT', 'A canonical device connection URL is required'); }
  const loopback = connectUrlPolicy.loopback_ws_hostnames.some(hostname => hostname === url.hostname);
  const allowedWs = url.protocol === 'ws:' && (loopback || allowInsecureWebSocket);
  // URL parsing normalizes shorthand and can hide empty userinfo, query or fragment markers.
  const explicitUrl = /^wss?:\/\/[^/@?#\\]+\/[^?#\\]*$/i.test(raw);
  if ((url.protocol !== 'wss:' && !allowedWs) || !explicitUrl || !url.pathname.endsWith(connectPath)) {
    throw new IpcError('INVALID_ARGUMENT', 'Device connections require the canonical WSS URL or permitted WS URL, without URI credentials, query or fragment');
  }
  return url.href;
}
export function validateConnectionOptions(options: ReverseDeviceConnectionOptions, invalidOptions: string): string {
  if (!options || (options.registration === 'independent'
    ? typeof options.reconnectToken !== 'string' || !/^[A-Za-z0-9_-]{42}[AEIMQUYcgkosw048]$/.test(options.reconnectToken)
    : typeof options.getProductToken !== 'function') || typeof options.onEndpoint !== 'function'
    || typeof options.connectUrl !== 'string'
    || (options.allowInsecureWebSocket !== undefined && typeof options.allowInsecureWebSocket !== 'boolean')
    || (options.endpoint !== undefined && !validateDeviceEndpointDefinition('endpoint', options.endpoint))) {
    throw new IpcError('INVALID_ARGUMENT', invalidOptions);
  }
  if (typeof WebSocket !== 'function') throw new IpcError('DEVICE_UNSUPPORTED', 'The host must provide native Node WebSocket');
  return connectUrl(options.connectUrl, options.allowInsecureWebSocket ?? connectUrlPolicy.allowInsecureWebSocket.default);
}
function safeCode(error: unknown): string {
  const code = (error as { code?: unknown } | null)?.code;
  return typeof code === 'string' && validateDeviceDefinition('error', { code, detail: 'Device request unavailable' }) ? code : 'DEVICE_UNAVAILABLE';
}
interface Observation {
  request: DeviceRequestV11;
  abort: AbortController;
  iterator?: AsyncGenerator<unknown>;
  pending?: Promise<IteratorResult<unknown>>;
  busy: boolean;
  done: boolean;
  sequence: bigint;
}
interface Activation {
  generation: number;
  abort: AbortController;
}
interface Connection {
  activation: Activation;
  socket: WebSocket;
  socketClosed: Deferred<void>;
  abort: AbortController;
  done: Deferred<void>;
  identity: DeviceIdentityV11;
  phase: 'hello' | 'saving' | 'ready' | 'closed';
  requests: Set<string>;
  observations: Map<string, Observation>;
  handshakeTimer: ReturnType<typeof setTimeout>;
  info?: ReverseDeviceConnection;
  fatal?: Error;
}

export class ReverseDeviceConnector {
  private readonly lifecycle = new AbortController();
  readonly #registration: { kind: 'independent'; proof: string } | { kind: 'product'; getToken: ReverseDeviceOptions['getProductToken'] };
  private readonly onEndpoint: ReverseDeviceOptions['onEndpoint'];
  private readonly waiting = new Set<Deferred<ReverseDeviceConnection>>();
  private readonly cleanup = new Set<Promise<unknown>>();
  private readonly sockets = new Map<WebSocket, Deferred<void>>();
  private endpoint?: string;
  private current?: Connection;
  private activation?: Activation;
  private generation = 0;
  private readonly runs = new Set<Promise<void>>();
  private disconnecting?: Promise<void>;
  private stopping?: Promise<void>;
  private closed = false;
  private failed?: Error;
  // Dispatch and pending iterator pulls share a window across reconnects. One IPC slot is reserved for serialized authorization and cleanup.

  constructor(options: ReverseDeviceConnectionOptions, private readonly url: string,
    private readonly runtime: ReverseDeviceRuntimeAdapter) {
    this.endpoint = options.endpoint;
    this.#registration = options.registration === 'independent'
      ? { kind: 'independent', proof: options.reconnectToken }
      : { kind: 'product', getToken: options.getProductToken };
    this.onEndpoint = options.onEndpoint;
    runtime.signal.addEventListener('abort', this.retireRuntime, { once: true });
    if (runtime.signal.aborted) this.retireRuntime();
  }

  private runtimeFailure(): IpcError | undefined {
    const { signal } = this.runtime;
    if (!signal.aborted) return;
    return signal.reason instanceof IpcError ? signal.reason : unavailable();
  }

  private readonly retireRuntime = () => {
    this.lifecycle.abort();
    this.stopActivation(this.runtimeFailure());
  };

  async identity(): Promise<DeviceIdentityV11> {
    if (this.closed) throw unavailable();
    const failure = this.runtimeFailure();
    if (failure) throw failure;
    try {
      const identity = await abortable(this.runtime.identity(), this.lifecycle.signal);
      assertDeviceIdentityV11(identity);
      return identity;
    } catch (error) { throw this.runtimeFailure() ?? error; }
  }
  /** Synchronous producer facts only; reading readiness never activates the connector or its Runtime. */
  connection(): ReverseDeviceConnection | undefined {
    return this.current?.phase === 'ready' && this.isActive(this.current.activation) ? { ...this.current.info! } : undefined;
  }
  /** Safe terminal producer facts; no Error text or authentication material is exposed. */
  failure(): Readonly<{ code: string; retryable: false }> | undefined {
    const failure = !this.closed && (this.runtimeFailure() ?? this.failed);
    return failure ? { code: safeCode(failure), retryable: false } : undefined;
  }
  /** Select this engine connection, or resume it after a successful disconnect, using the same Runtime. */
  start(): Promise<ReverseDeviceConnection> {
    if (this.closed) return Promise.reject(unavailable());
    const failure = this.runtimeFailure() ?? this.failed;
    if (failure) return Promise.reject(failure);
    if (this.current?.phase === 'ready' && this.isActive(this.current.activation)) return Promise.resolve({ ...this.current.info! });
    const waiter = deferred<ReverseDeviceConnection>(); this.waiting.add(waiter);
    const generation = this.generation;
    if (this.disconnecting) {
      void this.disconnecting.then(() => {
        if (generation === this.generation && this.waiting.has(waiter) && !this.closed) this.activate();
      }, error => { if (this.waiting.delete(waiter)) waiter.reject(error); });
    } else this.activate();
    return waiter.promise;
  }
  private isActive(activation: Activation): boolean {
    return !this.closed && this.activation === activation && activation.generation === this.generation && !activation.abort.signal.aborted;
  }
  private activate(): void {
    if (this.activation || this.closed) return;
    const activation = { generation: this.generation, abort: new AbortController() };
    this.activation = activation;
    const run = this.run(activation); this.runs.add(run);
    void run.finally(() => this.runs.delete(run));
  }
  private rejectWaiting(error: Error): void {
    for (const waiter of this.waiting) waiter.reject(error);
    this.waiting.clear();
  }
  private track(promise: Promise<unknown>): void {
    const settled = promise.catch(() => {}).finally(() => this.cleanup.delete(settled));
    this.cleanup.add(settled);
  }
  private async run(activation: Activation): Promise<void> {
    try {
      const identity = await abortable(this.identity(), activation.abort.signal);
      let delay: number = limits.reconnect_delay_ms;
      while (this.isActive(activation)) {
        try {
          const fatal = await this.connect(identity, activation);
          if (!this.isActive(activation)) return;
          if (fatal) { this.failed = fatal; this.rejectWaiting(fatal); return; }
        } catch (error) {
          if (!this.isActive(activation)) return;
          if (['CREDENTIAL_INVALID', 'AUTHORIZATION_REVOKED', 'PERMISSION_DENIED'].includes(safeCode(error))) {
            this.failed = new IpcError(safeCode(error), 'Device connection authentication was rejected');
            this.rejectWaiting(this.failed); return;
          }
        }
        if (!this.isActive(activation)) return;
        await pause(delay, activation.abort.signal);
        delay = Math.min(delay * 2, limits.reconnect_max_delay_ms);
      }
    } catch {
      if (this.isActive(activation)) { this.failed = unavailable(); this.rejectWaiting(this.failed); }
    }
  }
  private async connect(identity: DeviceIdentityV11, activation: Activation): Promise<Error | undefined> {
    const attempt = new AbortController();
    const stop = () => attempt.abort();
    activation.abort.signal.addEventListener('abort', stop, { once: true });
    if (activation.abort.signal.aborted) stop();
    let connection: Connection | undefined;
    try {
      const registration = this.#registration;
      const proof = registration.kind === 'independent'
        ? { type: 'device_hello' as const, reconnect_token: registration.proof }
        : { type: 'hello' as const, token: await abortable(Promise.resolve().then(() => registration.getToken({ signal: attempt.signal })),
            attempt.signal, limits.hello_timeout_s * 1000) };
      if (!this.isActive(activation) || attempt.signal.aborted) return;
      const hello = { ...proof, device_id: identity.device_id, runtime_instance_id: identity.runtime_instance_id,
        ...(this.endpoint === undefined ? {} : { endpoint: this.endpoint }) };
      assertDeviceEndpointFrame(hello);
      if (Buffer.byteLength(JSON.stringify(hello), 'utf8') > limits.hello_bytes) throw new IpcError('INVALID_ARGUMENT', 'Device hello exceeds its transport limit');
      const socket = new WebSocket(this.url), socketClosed = deferred<void>(); this.sockets.set(socket, socketClosed);
      socket.addEventListener('close', () => { socketClosed.resolve(); this.sockets.delete(socket); }, { once: true });
      const done = deferred<void>();
      const timer = setTimeout(() => { if (connection) this.end(connection, 'policy_violation'); }, limits.hello_timeout_s * 1000);
      connection = { activation, socket, socketClosed, abort: attempt, done, identity, phase: 'hello', requests: new Set(), observations: new Map(), handshakeTimer: timer };
      const context = connection; this.current = context;
      const abort = () => this.end(context);
      attempt.signal.addEventListener('abort', abort, { once: true });
      socket.addEventListener('open', () => {
        if (context.phase !== 'hello' || !this.isActive(activation)) return;
        try { this.send(context, hello); } catch { this.end(context, 'backpressure'); }
      });
      socket.addEventListener('message', event => this.message(context, event.data));
      socket.addEventListener('error', () => this.end(context));
      socket.addEventListener('close', event => {
        if ((context.phase === 'hello' || context.phase === 'saving') && (event.code === 1008 || event.code === DEVICE_ENDPOINT_CLOSE_CODES.policy_violation)) {
          context.fatal = new IpcError('CREDENTIAL_INVALID', 'Device connection authentication was rejected');
        }
        this.end(context);
      });
      await done.promise;
      attempt.signal.removeEventListener('abort', abort);
      return context.fatal;
    } finally {
      activation.abort.signal.removeEventListener('abort', stop);
      if (connection) this.end(connection);
      attempt.abort();
    }
  }
  private end(context: Connection, code?: keyof typeof DEVICE_ENDPOINT_CLOSE_CODES): void {
    if (context.phase === 'closed') return;
    context.phase = 'closed'; clearTimeout(context.handshakeTimer); context.abort.abort();
    if (this.current === context) this.current = undefined;
    for (const [id, observation] of context.observations) this.detach(context, id, observation);
    try { context.socket.close(code === undefined ? 1000 : DEVICE_ENDPOINT_CLOSE_CODES[code]); } catch { /* Native close during CONNECTING aborts the handshake. */ }
    context.socketClosed.resolve();
    this.sockets.delete(context.socket);
    context.done.resolve();
  }
  private message(context: Connection, data: unknown): void {
    if (context.phase === 'closed' || !this.isActive(context.activation)) return;
    if (typeof data !== 'string') { this.end(context, 'policy_violation'); return; }
    if (Buffer.byteLength(data, 'utf8') > limits.frame_bytes) { this.end(context, 'message_too_big'); return; }
    let parsed: unknown;
    try { parsed = parseDeviceJson(data); } catch { this.end(context, 'policy_violation'); return; }
    const candidate = parsed as { type?: unknown; id?: unknown } | null;
    try { assertDeviceEndpointFrame(parsed); }
    catch {
      // A correlatable invalid path/body is rejected without reaching the Runtime.
      if (candidate?.type === 'request' && validateDeviceEndpointDefinition('text', candidate.id)) {
        this.sendError(context, candidate.id as string, 'INVALID_ARGUMENT', false);
      } else this.end(context, 'policy_violation');
      return;
    }
    const frame = parsed as DeviceEndpointFrame;
    if (frame.type === 'connected' && context.phase === 'hello') {
      if (this.endpoint !== undefined && frame.endpoint !== this.endpoint) {
        context.fatal = new IpcError('DEVICE_PROTOCOL_VIOLATION', 'The Engine did not confirm the original endpoint');
        this.end(context, 'policy_violation');
        return;
      }
      context.phase = 'saving';
      const info = { endpoint: frame.endpoint, connectionId: frame.connection_id, deviceId: context.identity.device_id, runtimeInstanceId: context.identity.runtime_instance_id };
      void abortable(Promise.resolve().then(() => this.onEndpoint({ ...info, signal: context.abort.signal })), context.abort.signal, limits.hello_timeout_s * 1000).then(() => {
        if (context.phase !== 'saving' || !this.isActive(context.activation)) return;
        clearTimeout(context.handshakeTimer); this.endpoint = info.endpoint; context.info = info; context.phase = 'ready';
        for (const waiter of this.waiting) waiter.resolve({ ...info }); this.waiting.clear();
      }, () => {
        if (context.phase === 'saving' && this.isActive(context.activation)) context.fatal = unavailable();
        this.end(context, 'internal_error');
      });
      return;
    }
    if (frame.type !== 'request') { this.end(context, 'policy_violation'); return; }
    if (context.phase !== 'ready') { this.sendError(context, frame.id, 'DEVICE_UNAVAILABLE', false); return; }
    if (context.requests.has(frame.id)) { this.end(context, 'policy_violation'); return; }
    context.requests.add(frame.id);
    void this.handle(context, frame).finally(() => { context.requests.delete(frame.id); });
  }
  private send(context: Connection, frame: DeviceEndpointFrame, frameLimit: number = limits.frame_bytes): void {
    if (context.phase === 'closed' || !this.isActive(context.activation) || context.socket.readyState !== WebSocket.OPEN) return;
    assertDeviceEndpointFrame(frame);
    const text = JSON.stringify(frame), bytes = Buffer.byteLength(text, 'utf8');
    if (bytes > frameLimit) throw new IpcError('RESOURCE_EXHAUSTED', 'Reverse device output exceeds its frame limit');
    context.socket.send(text);
  }
  private sendError(context: Connection, id: string, code: string, sent: boolean): void {
    try { this.send(context, { type: 'response', id, error: { code, detail: 'Device request could not be completed', dispatch_stage: sent ? 'sent' : 'not_sent', result_certainty: sent ? 'unknown' : 'not_executed' } }); }
    catch { this.end(context, 'backpressure'); }
  }
  private async handle(context: Connection, frame: RequestFrame): Promise<void> {
    let sent = false;
    try {
      if (frame.method === 'GET') { this.send(context, { type: 'response', id: frame.id, body: context.identity }); return; }
      if (frame.path === '/v1/device') {
        const request = structuredClone(frame.body); assertDeviceRequestV11(request);
        sent = true;
        const response = await this.runtime.dispatch(request, 'ws');
        this.pair(request, response, context.identity);
        const result = response.result as { mode?: string; stream_id?: string } | undefined;
        if (response.state === 'completed' && result?.mode === 'follow' && typeof result.stream_id === 'string') {
          if (context.phase === 'closed' || this.closed) this.releaseObservation(result.stream_id);
          else context.observations.set(result.stream_id, { request, abort: new AbortController(), busy: false, done: false, sequence: 0n });
        }
        this.send(context, { type: 'response', id: frame.id, body: response },
          isMcpToolCall(request) ? limits.mcp_tools_call_response_frame_bytes : limits.frame_bytes);
        return;
      }
      const body = frame.body as { stream_id: string; authorization: AuthAuthorizationEnvelope; wait_ms: number };
      const observation = context.observations.get(body.stream_id);
      if (!observation) throw new IpcError('PERMISSION_DENIED', 'Observation was not found on this connection');
      assertDeviceRequestV11({ ...observation.request, authorization: body.authorization });
      // Every poll and cancel verifies the incoming current authority, even if next() already resolved.
      await this.runtime.authorizeObservation(body.stream_id, body.authorization, 'ws');
      if (context.phase === 'closed' || this.closed) return;
      if (frame.path === '/v1/device/observations/close') {
        const result = await this.runtime.cancelObservation(body.stream_id, body.authorization, 'ws');
        this.detach(context, body.stream_id, observation);
        this.send(context, { type: 'response', id: frame.id, body: result });
        return;
      }
      if (observation.busy) throw new IpcError('REQUEST_CONFLICT', 'An observation poll is already in progress');
      observation.busy = true;
      try {
        if (!observation.iterator) observation.iterator = this.runtime.observe(body.stream_id, structuredClone(body.authorization), 'ws', observation.abort.signal);
        if (!observation.pending) {
          observation.pending = observation.iterator.next();
          void observation.pending.catch(() => {});
        }
        let timer: ReturnType<typeof setTimeout> | undefined;
        const next = await Promise.race([observation.pending, new Promise<null>(resolve => { timer = setTimeout(() => resolve(null), body.wait_ms); })]).finally(() => { if (timer) clearTimeout(timer); });
        if (context.abort.signal.aborted || this.closed || observation.abort.signal.aborted) return;
        const events: unknown[] = [];
        if (next !== null) {
          observation.pending = undefined;
          if (next.done) observation.done = true;
          else {
            if (!validateDeviceDefinition('stream_event', next.value)) throw new IpcError('DEVICE_PROTOCOL_VIOLATION', 'Invalid observation event');
            const event = next.value as { stream_id: string; seq: string; kind: string };
            if (event.stream_id !== body.stream_id || BigInt(event.seq) <= observation.sequence) throw new IpcError('DEVICE_PROTOCOL_VIOLATION', 'Observation event identity mismatch');
            observation.sequence = BigInt(event.seq); events.push(event);
            if (event.kind === 'end' || event.kind === 'error') observation.done = true;
          }
        }
        // The iterator's empty EOF removes its stream; all actual output is rechecked before delivery.
        if (!next?.done) await this.runtime.authorizeObservation(body.stream_id, body.authorization, 'ws');
        if (context.abort.signal.aborted || this.closed || observation.abort.signal.aborted) return;
        this.send(context, { type: 'response', id: frame.id, body: { events, done: observation.done } });
        if (observation.done) this.detach(context, body.stream_id, observation);
      } finally { observation.busy = false; }
    } catch (error) {
      const notSent = error instanceof IpcError && error.result_certainty === 'not_executed';
      this.sendError(context, frame.id, safeCode(error), sent && !notSent);
    }
  }
  private pair(request: DeviceRequestV11, response: DeviceResponseV11, identity: DeviceIdentityV11): void {
    assertDeviceResponseV11(response);
    if (response.request_id !== request.request_id || response.device_id !== request.device_id || response.operation !== request.operation
      || response.runtime_instance_id !== identity.runtime_instance_id || response.request_fingerprint !== requestFingerprint(request)) {
      throw new IpcError('DEVICE_PROTOCOL_VIOLATION', 'Reverse device response identity mismatch');
    }
  }
  private detach(context: Connection, id: string, observation: Observation): void {
    if (!context.observations.delete(id)) return;
    observation.abort.abort();
    if (observation.pending) this.track(observation.pending);
    this.releaseObservation(id);
  }
  private releaseObservation(id: string): void {
    // A retiring observation still owns its quota until private host cleanup actually completes.
    this.track(Promise.resolve().then(() => this.runtime.detachObservation(id)));
  }
  private stopActivation(error = unavailable()): void {
    this.generation++;
    const activation = this.activation; this.activation = undefined;
    this.rejectWaiting(error); this.failed = undefined;
    activation?.abort.abort();
    if (this.current) this.end(this.current);
    for (const socket of this.sockets.keys()) { try { socket.close(1000); } catch {} }
  }
  private async drainConnections(): Promise<void> {
    await Promise.all([...this.runs, ...this.cleanup, ...[...this.sockets.values()].map(closed => closed.promise)]);
    // Cancellation finalizers can enqueue host detach work while the activation loop exits.
    while (this.cleanup.size) await Promise.all([...this.cleanup]);
  }
  private async shutdownDeadline(completion: Promise<unknown>): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        completion,
        new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new IpcError('DEVICE_UNAVAILABLE', 'Reverse device shutdown exceeded its deadline; native socket or Runtime exit is unconfirmed')), limits.close_timeout_ms); }),
      ]);
    } finally { if (timer) clearTimeout(timer); }
  }
  /** Deselect this engine, cancel its connection attempts and observations, and retain its Runtime and jobs. */
  disconnect(): Promise<void> {
    if (this.closed) return this.stopping ?? Promise.resolve();
    // Even a repeated disconnect invalidates a start queued behind the current drain.
    this.stopActivation();
    if (this.disconnecting) return this.disconnecting;
    const drain = this.shutdownDeadline(this.drainConnections());
    const disconnecting = drain.then(() => { if (this.disconnecting === disconnecting) this.disconnecting = undefined; });
    // A rejected drain remains the start fence: an unconfirmed old socket must not be replaced.
    this.disconnecting = disconnecting;
    return disconnecting;
  }
  /** Permanently close every native socket, and close the Runtime only when owned by this connector. */
  close(): Promise<void> {
    if (this.stopping) return this.stopping;
    this.closed = true;
    this.runtime.signal.removeEventListener('abort', this.retireRuntime);
    this.lifecycle.abort(); this.stopActivation();
    this.stopping = this.shutdownDeadline(Promise.all([this.runtime.close(), this.drainConnections()]));
    return this.stopping;
  }
}

/** Connect the host's Rust Device over WS. Closing owns the child; disconnecting retires the transport. */
export function createRustReverseDevice(options: RustReverseDeviceOptions): ReverseDeviceBridge {
  const url = validateConnectionOptions(options, 'A Rust reverse Device requires a connection URL, token and endpoint callbacks');
  const runtime = new RustReverseRuntime(options);
  return new ReverseDeviceConnector(options, url, runtime);
}

/** The caller supplies connection-layer credentials, never a product JWT. */
export function createIndependentDevice(options: IndependentDeviceOptions): ReverseDeviceBridge {
  if (options?.registration !== 'independent' || options.reconnectToken === options.credential) {
    throw new IpcError('INVALID_ARGUMENT', 'Separate operation and reconnection credentials are required');
  }
  const url = validateConnectionOptions(options, 'Invalid independent Device connection');
  return new ReverseDeviceConnector(options, url, new RustReverseRuntime(options));
}
