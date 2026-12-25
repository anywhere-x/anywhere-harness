import {
  assertDeviceFactsV11, assertDeviceRequestV11, assertDeviceResponseV11, assertJsonValue,
  canonicalJson, checkAdmissionInterval, deviceNowInterval, makeAdmissionFields,
  parseDeviceJson, requestFingerprint, assertDeviceIdentityV11, DeviceContractError, DEVICE_PROTOCOL_VERSION_V11, DEVICE_CONTRACT_DIGEST, DEVICE_HTTP_BINDING,
  type AuthAuthContext, type AuthBearerDeviceAuth,
  type DeviceOperationV11, type DeviceParamsByOperation, type DeviceRequestV11,
  type DeviceResponseV11, type V11AdmissionClockSample, type V11Facts, type V11StreamEvent, validateDeviceDefinition,
} from "@anywhere-x/device-protocol/v11";
import { DeviceHttpNotSent, deviceHttpsFetch, isDeviceTlsError, type DeviceHttpFetch } from "./device-https-fetch.js";
import { matchesFileWriteContent } from "./file-write-receipt.js";
import { newRequestId } from "./request-id.js";
const httpBinding = DEVICE_HTTP_BINDING;

/** Thin transport boundary: Runtime owners provide the canonical HTTP/IPC
 * dispatcher. The SDK does not implement device operations or authorization. */
export type DeviceV11Dispatch = (request: DeviceRequestV11, signal?: AbortSignal, beforeSend?: () => void) => Promise<unknown>;
export type DeviceV11ObservationEvent = { type: "response"; data: DeviceResponseV11 } | { type: "stream"; data: V11StreamEvent };
export type DeviceV11Observe = (request: DeviceRequestV11, signal?: AbortSignal) => AsyncGenerator<DeviceV11ObservationEvent>;
export interface DeviceV11Options {
  /** Verified device-produced identity, never a configuration device_ref/URL. */
  stableDeviceId: string;
  authorizationContext: AuthAuthContext;
  credential: string;
  credentialId?: string;
  credentialVersion?: string;
  dispatch: DeviceV11Dispatch;
  observe?: DeviceV11Observe;
  expectedRuntimeInstanceId?: string;
  /** Synchronous check of the caller's current transport authority before sending. */
  assertCurrent?: () => void;
  /** Monotonic test clock; production uses performance.now. */
  monotonic?: () => number;
}
export interface PreparedDeviceV11Request {
  readonly request: DeviceRequestV11;
  readonly fingerprint: string;
}
interface Timing {
  sample: V11AdmissionClockSample;
  roundTripMs: number;
  receivedAt: number;
}
interface VerifiedSample { facts: V11Facts; timing: Timing }

// Keep substantial headroom in the normal 30s device-issued deadline.
const TERMINAL_SAMPLE_MAX_AGE_MS = 10_000;

function freeze<T>(value: T): T {
  if (value && typeof value === "object") {
    for (const item of Object.values(value)) freeze(item);
    Object.freeze(value);
  }
  return value;
}

/** Node-side v11 consumer. Context/credential are explicit and captured once;
 * no session, product, deployment, clock or protocol is guessed from a token. */
export class DeviceV11Client {
  private readonly deviceId: string;
  private readonly context: AuthAuthContext;
  private readonly auth: AuthBearerDeviceAuth;
  private readonly dispatch: DeviceV11Dispatch;
  private readonly observeDispatch?: DeviceV11Observe;
  private readonly assertCurrent?: () => void;
  private readonly now: () => number;
  private readonly prepared = new WeakMap<PreparedDeviceV11Request, Timing>();
  private runtimeInstanceId?: string;
  private lastSample?: VerifiedSample;
  private terminalSamplePending?: Promise<VerifiedSample>;

  constructor(options: DeviceV11Options) {
    this.deviceId = options.stableDeviceId;
    this.context = freeze(structuredClone(options.authorizationContext));
    this.auth = freeze({ scheme: "bearer", credential: options.credential,
      ...(options.credentialId === undefined ? {} : { credential_id: options.credentialId }),
      ...(options.credentialVersion === undefined ? {} : { credential_version: options.credentialVersion }),
    });
    this.dispatch = options.dispatch;
    this.observeDispatch = options.observe;
    this.assertCurrent = options.assertCurrent;
    this.runtimeInstanceId = options.expectedRuntimeInstanceId;
    this.now = options.monotonic ?? (() => performance.now());
  }

  get stableDeviceId(): string { return this.deviceId; }
  get pinnedRuntimeInstanceId(): string | undefined { return this.runtimeInstanceId; }
  /** Last authenticated facts, used for identity and OS selection, not a live probe. */
  get verifiedCapabilities(): Readonly<V11Facts> | undefined { return this.lastSample?.facts; }

  private build(operation: DeviceOperationV11, params: unknown, requestId: string,
                admission?: ReturnType<typeof makeAdmissionFields> & { runtime_instance_id: string }): DeviceRequestV11 {
    const request = { protocol_version: DEVICE_PROTOCOL_VERSION_V11, device_id: this.deviceId,
      request_id: requestId, operation, params,
      authorization: { stage: "device_dispatch", transport: "http", auth_context: this.context, device_auth: this.auth },
      ...admission };
    assertDeviceRequestV11(request);
    return freeze(structuredClone(request));
  }

  private acceptResponse(request: DeviceRequestV11, response: unknown, fingerprint = requestFingerprint(request)): DeviceResponseV11 {
    assertDeviceResponseV11(response);
    if (response.device_id !== request.device_id || response.request_id !== request.request_id
      || response.operation !== request.operation || response.request_fingerprint !== fingerprint) {
      throw new DeviceContractError("DEVICE_PROTOCOL_VIOLATION", "Device response identity does not match its request");
    }
    if (request.runtime_instance_id !== undefined && response.runtime_instance_id !== request.runtime_instance_id) {
      this.lastSample = undefined;
      // Treat a paired rejection from the same stable Device as a signal to
      // revalidate. It cannot prove that the original terminal ended.
      if (request.operation.startsWith("terminal.") && response.state === "rejected" && response.error?.code === "RUNTIME_INSTANCE_MISMATCH") {
        throw new DeviceContractError("RUNTIME_INSTANCE_MISMATCH", "The selected terminal belongs to another Runtime instance");
      }
      throw new DeviceContractError("DEVICE_PROTOCOL_VIOLATION", "Device response Runtime does not match its request");
    }
    if (request.operation === "file.write" && response.operation === "file.write" && response.state === "completed") {
      const bytes = Buffer.from(request.params.data_b64, "base64");
      if (!response.result || !matchesFileWriteContent(response.result, bytes)) {
        throw new DeviceContractError("DEVICE_PROTOCOL_VIOLATION", "File write receipt does not match the submitted bytes");
      }
    }
    if (request.operation.startsWith("terminal.") && response.state === "rejected" && response.error?.code
      && ["ADMISSION_CLOCK_UNVERIFIABLE", "ADMISSION_TIME_UNCERTAIN", "REQUEST_EXPIRED", "AUTHORIZATION_REVOKED", "CREDENTIAL_INVALID", "CREDENTIAL_ROTATED"].includes(response.error.code)) {
      if (this.lastSample?.timing.sample.sample_id === request.admission_sample_id) this.lastSample = undefined;
    }
    return freeze(structuredClone(response));
  }
  private async exchange(request: DeviceRequestV11, signal?: AbortSignal, fingerprint?: string, beforeSend = this.assertCurrent): Promise<DeviceResponseV11> {
    if (signal?.aborted) throw signal.reason;
    return this.acceptResponse(request, await this.dispatch(request, signal, beforeSend), fingerprint);
  }

  private async sample(signal?: AbortSignal): Promise<VerifiedSample> {
    this.assertCurrent?.();
    const request = this.build("capabilities", {}, newRequestId());
    const previous = this.lastSample;
    const sentAt = this.now();
    try {
      const response = await this.exchange(request, signal);
      const receivedAt = this.now();
      if (response.state !== "completed" || response.operation !== "capabilities") {
        throw new DeviceContractError(response.error?.code ?? "DEVICE_UNAVAILABLE", "Device capabilities probe did not complete");
      }
      const facts = response.result;
      assertDeviceFactsV11(facts);
      if (facts.device_id !== this.deviceId || facts.runtime_instance_id !== response.runtime_instance_id
        || facts.admission_clock.runtime_instance_id !== facts.runtime_instance_id
        || facts.admission_clock.probe_request_id !== request.request_id) {
        throw new DeviceContractError("ADMISSION_CLOCK_UNVERIFIABLE", "Device clock sample has a different request or instance owner");
      }
      if (this.runtimeInstanceId !== undefined && this.runtimeInstanceId !== facts.runtime_instance_id) {
        throw new DeviceContractError("RUNTIME_INSTANCE_MISMATCH", "Device Runtime changed; resource handles must not bind to the new instance");
      }
      const timing = { sample: facts.admission_clock, roundTripMs: receivedAt - sentAt, receivedAt };
      deviceNowInterval(timing.sample, timing.roundTripMs, 0);
      this.runtimeInstanceId = facts.runtime_instance_id;
      return this.lastSample = { facts, timing };
    } catch (error) {
      if (this.lastSample === previous) this.lastSample = undefined;
      throw error;
    }
  }

  private async sampleForOperation(operation: DeviceOperationV11, horizonMs?: number, signal?: AbortSignal): Promise<VerifiedSample> {
    if (!operation.startsWith("terminal.")) return this.sample(signal);
    if (signal?.aborted) throw signal.reason;
    const current = this.lastSample;
    if (current) {
      const { sample, roundTripMs, receivedAt } = current.timing;
      const elapsed = this.now() - receivedAt;
      if (elapsed >= 0 && elapsed + roundTripMs <= TERMINAL_SAMPLE_MAX_AGE_MS) {
        const deadline = makeAdmissionFields(sample, horizonMs).admission_deadline_at;
        try {
          // Reserve one observed round trip for transit to the same Runtime.
          const interval = deviceNowInterval(sample, roundTripMs, elapsed + roundTripMs);
          if (checkAdmissionInterval(interval, deadline) === "admissible") return current;
        } catch { /* Refresh an insufficient sample before constructing a new request. */ }
      }
    }
    // Cancellable observations own their probe. Independent non-cancellable
    // operations on this immutable binding can share a concurrent refresh.
    if (signal) return this.sample(signal);
    return this.terminalSamplePending ??= this.sample().finally(() => { this.terminalSamplePending = undefined; });
  }

  async capabilities(options: { signal?: AbortSignal } = {}): Promise<V11Facts> {
    return (await this.sample(options.signal)).facts;
  }

  async prepare<K extends DeviceOperationV11>(operation: K, params: DeviceParamsByOperation[K],
    options: { requestId: string; horizonMs?: number; signal?: AbortSignal }): Promise<PreparedDeviceV11Request> {
    assertJsonValue(params);
    const capturedParams = structuredClone(params);
    const { requestId, horizonMs, signal } = options;
    let sampled: VerifiedSample;
    try {
      sampled = await this.sampleForOperation(operation, horizonMs, signal);
    } catch (error) {
      throw new DeviceV11TransportError(deviceErrorCode(error, "DEVICE_UNREACHABLE"),
        "Device preparation failed; the requested operation was not sent", "not_sent", "not_executed");
    }
    const { facts, timing } = sampled;
    const admission = { ...makeAdmissionFields(timing.sample, horizonMs),
                        runtime_instance_id: facts.runtime_instance_id };
    const request = this.build(operation, capturedParams, requestId, admission);
    if (request.operation === 'file.write' && request.params.create_new === true && facts.file_create_new !== true) {
      throw new DeviceV11TransportError('DEVICE_UNSUPPORTED', 'Atomic exclusive file creation is unavailable', 'not_sent', 'not_executed');
    }
    const prepared = freeze({ request, fingerprint: requestFingerprint(request) });
    this.prepared.set(prepared, timing);
    return prepared;
  }

  /** Sending retains the exact request identity/sample/deadline. The controlled
   * endpoint provides no replay or recovery guarantee; callers never automatically
   * retry a side effect after a missing response or extend its deadline. */
  private checkPrepared(prepared: PreparedDeviceV11Request): void {
    const timing = this.prepared.get(prepared);
    if (!timing) throw new DeviceContractError("INVALID_ARGUMENT", "Prepared request belongs to a different Device context");
    const interval = deviceNowInterval(timing.sample, timing.roundTripMs, this.now() - timing.receivedAt);
    const admissible = checkAdmissionInterval(interval, prepared.request.admission_deadline_at!);
    if (admissible !== "admissible") throw new DeviceContractError(admissible, "Device admission deadline cannot be proved");
  }
  async send(prepared: PreparedDeviceV11Request, options: { signal?: AbortSignal } = {}): Promise<DeviceResponseV11> {
    try {
      this.checkPrepared(prepared);
      if (options.signal?.aborted) throw new DeviceContractError("DEVICE_UNREACHABLE", "Cancelled before dispatch");
    } catch (error) {
      throw new DeviceV11TransportError(error instanceof DeviceContractError ? error.code : "INVALID_ARGUMENT",
        "Device request failed before dispatch", "not_sent", "not_executed");
    }
    try { this.assertCurrent?.(); }
    catch (error) { throw unsentFailure(error); }
    const beforeSend = () => {
      // Waiting for a transport slot does not extend a prepared deadline.
      this.checkPrepared(prepared);
      this.assertCurrent?.();
    };
    try {
      return await this.exchange(prepared.request, options.signal, prepared.fingerprint, beforeSend);
    } catch (error) {
      if (prepared.request.operation === "file.write"
        && !(error instanceof DeviceV11TransportError && error.dispatch_stage === "not_sent" && error.result_certainty === "not_executed")) {
        throw new DeviceV11TransportError("RESULT_UNKNOWN", "File publication is unconfirmed. Check the Device before another write.", "sent", "unknown");
      }
      if (error instanceof DeviceV11TransportError || error instanceof DeviceV11HttpError) throw error;
      throw new DeviceV11TransportError(error instanceof DeviceContractError ? error.code : "DEVICE_UNREACHABLE",
        "No trusted device operation result is available; execution may have occurred. Check the device before another execution.", "sent", "unknown");
    }
  }
  async *observe(prepared: PreparedDeviceV11Request, options: { signal?: AbortSignal } = {}): AsyncGenerator<DeviceV11ObservationEvent> {
    this.checkPrepared(prepared);
    if (options.signal?.aborted) return;
    this.assertCurrent?.();
    if (!this.observeDispatch) throw new DeviceContractError('DEVICE_UNSUPPORTED', 'This dispatcher does not expose an observation binding');
    let streamId: string | undefined;
    let lastSequence = 0n;
    let sawResponse = false;
    for await (const event of this.observeDispatch(prepared.request, options.signal)) {
      if (options.signal?.aborted) return;
      if (event.type === 'response') {
        if (sawResponse) throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Observation returned more than one initial response');
        const response = this.acceptResponse(prepared.request, event.data, prepared.fingerprint);
        sawResponse = true;
        streamId = response.stream_id ?? (response.result as { stream_id?: string } | undefined)?.stream_id;
        yield { type: 'response', data: response };
      } else {
        if (!sawResponse || !streamId || !validateDeviceDefinition('stream_event', event.data)
          || event.data.stream_id !== streamId || BigInt(event.data.seq) <= lastSequence) {
          throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Observation stream identity or sequence does not match its initial response');
        }
        lastSequence = BigInt(event.data.seq);
        yield event;
      }
    }
    if (!sawResponse && !options.signal?.aborted) throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Observation ended without its initial DeviceResponse');
  }
}

/** Transport owns send evidence; fetch cannot prove a failed request stayed local. */
export class DeviceV11TransportError extends DeviceContractError {
  readonly retryable = false;
  constructor(code: string, detail: string,
              readonly dispatch_stage: "not_sent" | "sent",
              readonly result_certainty: "not_executed" | "unknown") {
    super(code, detail);
    this.name = "DeviceV11TransportError";
  }
}

/** HTTP-layer rejection contains no DeviceResponse/acceptance fact. */
export class DeviceV11HttpError extends Error {
  readonly dispatch_stage = "sent";
  readonly result_certainty = "unknown";
  readonly retryable = false;
  constructor(readonly status: number) {
    super(`Device dispatcher HTTP layer rejected the request (${status}); no execution result was provided`);
    this.name = "DeviceV11HttpError";
  }
}
export interface DeviceV11HttpOptions {
  endpoint: string;
  fetch?: typeof fetch;
  timeoutMs?: number;
  /** Trusted caller fence checked before discovery and each Device dispatch. */
  assertCurrent?: () => void;
  /** CA PEM from trusted installation or explicit user configuration for this HTTPS device.
   * Replaces Node's default roots. Omit to use default trust. Cannot be combined with a custom fetch. */
  tlsCaPem?: string;
}
interface BoundDeviceHttpOptions {
  endpoint: string;
  fetch?: DeviceHttpFetch;
  timeoutMs?: number;
  assertCurrent?: () => void;
}
function endpointUrl(endpoint: string, path = ""): URL {
  let url: URL;
  try { url = new URL(endpoint); }
  catch { throw new DeviceContractError("INVALID_ARGUMENT", "Device endpoint URL is invalid"); }
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.href.includes('#') || url.href.includes('?')) {
    throw new DeviceContractError("INVALID_ARGUMENT", "Device endpoint URL is invalid");
  }
  if (path) url.pathname = url.pathname.replace(/\/+$/, '') + path;
  return url;
}
function bindDeviceHttp({ endpoint, timeoutMs, fetch: fetcher, tlsCaPem, assertCurrent }: DeviceV11HttpOptions): BoundDeviceHttpOptions {
  const url = endpointUrl(endpoint);
  if (tlsCaPem === undefined) return { endpoint, fetch: fetcher, timeoutMs, assertCurrent };
  if (url.protocol !== 'https:' || fetcher !== undefined) {
    throw new DeviceContractError("INVALID_ARGUMENT", "Device tlsCaPem requires HTTPS and the SDK transport");
  }
  return { endpoint, timeoutMs, assertCurrent, fetch: deviceHttpsFetch(url.origin, tlsCaPem) };
}
function tlsVerificationFailure(): DeviceV11TransportError {
  return new DeviceV11TransportError("DEVICE_TLS_VERIFICATION_FAILED", "Could not verify the device TLS connection",
    "sent", "unknown");
}
function deviceErrorCode(error: unknown, fallback: string): string {
  const code = (error as { code?: unknown } | null)?.code;
  return typeof code === "string" && /^[A-Z][A-Z0-9_]{0,80}$/.test(code) ? code : fallback;
}
function unsentFailure(error: unknown): DeviceV11TransportError {
  return new DeviceV11TransportError(deviceErrorCode(error, "DEVICE_UNREACHABLE"),
    "Device request was cancelled or its binding changed before sending", "not_sent", "not_executed");
}
async function httpJson(options: BoundDeviceHttpOptions, method: string, path: string,
                        request?: DeviceRequestV11, signal?: AbortSignal, beforeSend = options.assertCurrent): Promise<unknown> {
  let body: string | undefined;
  let url: URL;
  let combined: AbortSignal;
  try {
    body = request === undefined ? undefined : canonicalJson(request);
    if (body !== undefined && Buffer.byteLength(body) > httpBinding.max_json_bytes) {
      throw new DeviceV11TransportError("INVALID_ARGUMENT", "Device request exceeds the declared HTTP JSON limit", "not_sent", "not_executed");
    }
    combined = signal ? AbortSignal.any([signal, AbortSignal.timeout(options.timeoutMs ?? 30000)])
                      : AbortSignal.timeout(options.timeoutMs ?? 30000);
    url = endpointUrl(options.endpoint, path);
  } catch (error) {
    // This producer has not invoked fetch. Its own phase proves no dispatch;
    // exception type only preserves the rejection code, never determines stage.
    throw new DeviceV11TransportError(error instanceof DeviceContractError ? error.code : "INVALID_ARGUMENT",
      "Device HTTP request failed local validation before sending", "not_sent", "not_executed");
  }
  if (signal?.aborted) {
    throw new DeviceV11TransportError("DEVICE_UNREACHABLE", "Device request was cancelled before sending", "not_sent", "not_executed");
  }
  let response: Response;
  try {
    const fetcher: DeviceHttpFetch = options.fetch ?? fetch;
    response = await fetcher(url, {
      method, headers: { "Content-Type": httpBinding.request_media_type, Accept: httpBinding.response_media_type },
      body, signal: combined, redirect: "error", beforeSend,
    });
  } catch (error) {
    if (error instanceof DeviceHttpNotSent) throw unsentFailure(error.cause);
    if (isDeviceTlsError(error)) throw tlsVerificationFailure();
    throw new DeviceV11TransportError("DEVICE_UNREACHABLE", "Device connection failed; execution may have occurred. Check the device before another execution.", "sent", "unknown");
  }
  if (response.status !== httpBinding.device_response_http_status) {
    await response.body?.cancel().catch(() => {});
    throw new DeviceV11HttpError(response.status);
  }
  if (response.headers.get("Content-Type")?.split(';')[0].trim() !== httpBinding.response_media_type) {
    await response.body?.cancel().catch(() => {});
    throw new DeviceV11TransportError("DEVICE_PROTOCOL_VIOLATION", "Device HTTP response has an unexpected media type; execution outcome is unknown", "sent", "unknown");
  }
  try { return parseDeviceJson(await response.text()); }
  catch (error) {
    if (isDeviceTlsError(error)) throw tlsVerificationFailure();
    throw new DeviceV11TransportError("DEVICE_PROTOCOL_VIOLATION", "Device dispatcher returned no trusted JSON result", "sent", "unknown");
  }
}

/** Paths/media/status policy come from the generated authoritative binding. */
export function deviceV11HttpDispatch(options: DeviceV11HttpOptions): DeviceV11Dispatch {
  return httpDispatch(bindDeviceHttp(options));
}
function httpDispatch(captured: BoundDeviceHttpOptions): DeviceV11Dispatch {
  return (request, signal, beforeSend) => httpJson(captured, httpBinding.request_method, httpBinding.request_path, request, signal, beforeSend);
}

/** Canonical SSE binding: response first, then declared stream events. */
export function deviceV11HttpObserve(options: DeviceV11HttpOptions): DeviceV11Observe {
  return httpObserve(bindDeviceHttp(options));
}
function httpObserve(captured: BoundDeviceHttpOptions): DeviceV11Observe {
  const url = endpointUrl(captured.endpoint, httpBinding.request_path);
  return async function* (request, signal) {
    assertDeviceRequestV11(request);
    if (!httpBinding.stream_operations.some(operation => operation === request.operation)
      || !('follow' in request.params) || request.params.follow !== true) {
      throw new DeviceContractError('INVALID_ARGUMENT', 'SSE observation requires an explicitly following stream operation');
    }
    const controller = new AbortController();
    const connectionDeadline = new AbortController();
    const connectionTimer = setTimeout(() => connectionDeadline.abort(), captured.timeoutMs ?? 30000);
    const combined = AbortSignal.any([controller.signal, connectionDeadline.signal, ...(signal ? [signal] : [])]);
    let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
    try {
      const body = canonicalJson(request);
      if (Buffer.byteLength(body) > httpBinding.max_json_bytes) throw new DeviceContractError('INVALID_ARGUMENT', 'Observation request exceeds the HTTP JSON limit');
      const fetcher: DeviceHttpFetch = captured.fetch ?? fetch;
      const response = await fetcher(url, { method: httpBinding.request_method,
        headers: { 'Content-Type': httpBinding.request_media_type, Accept: httpBinding.stream_accept },
        body, signal: combined, redirect: 'error', stream: true });
      if (response.status !== httpBinding.device_response_http_status) {
        await response.body?.cancel().catch(() => {});
        throw new DeviceV11HttpError(response.status);
      }
      const media = response.headers.get('Content-Type')?.split(';')[0].trim();
      if (media === httpBinding.response_media_type) {
        const data = parseDeviceJson(await response.text());
        assertDeviceResponseV11(data);
        if (data.state === 'completed') throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'A completed observation must open an event stream');
        yield { type: 'response', data };
        return;
      }
      if (media !== httpBinding.stream_accept || !response.body) {
        await response.body?.cancel().catch(() => {});
        throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Observation response is not the declared SSE or JSON rejection');
      }
      reader = response.body.getReader();
      const decoder = new TextDecoder();
      let tail = '', parts: string[] = [], buffered = 0;
      while (!combined.aborted) {
        const chunk = await reader.read();
        const pending = tail + (chunk.done ? decoder.decode() : decoder.decode(chunk.value, { stream: true }));
        const separators = /\r?\n\r?\n/g;
        let separator: RegExpExecArray | null, start = 0;
        while ((separator = separators.exec(pending))) {
          parts.push(pending.slice(start, separator.index));
          const frame = parts.join(''); parts = []; buffered = 0;
          start = separator.index + separator[0].length;
          if (Buffer.byteLength(frame) > httpBinding.max_json_bytes) throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Observation frame exceeds the bounded parser limit');
          const lines = frame.split(/\r?\n/);
          const event = lines.find(line => line.startsWith('event:'))?.slice(6).trim();
          const text = lines.filter(line => line.startsWith('data:')).map(line => line.slice(5).trimStart()).join('\n');
          if (!text) continue;
          const value = parseDeviceJson(text);
          if (event === 'response') {
            assertDeviceResponseV11(value);
            clearTimeout(connectionTimer); // Acknowledged streams retain only caller cancellation.
            yield { type: 'response', data: value };
          } else if (event === 'stream' && validateDeviceDefinition('stream_event', value)) yield { type: 'stream', data: value as V11StreamEvent };
          else throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Observation has an undeclared frame or invalid stream event');
        }
        const remaining = pending.slice(start), carry = Math.min(3, remaining.length);
        const piece = remaining.slice(0, remaining.length - carry);
        parts.push(piece); buffered += piece.length;
        tail = remaining.slice(remaining.length - carry);
        if (buffered + tail.length > httpBinding.max_json_bytes) throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Unterminated observation frame exceeds the bounded parser limit');
        if (chunk.done) return;
      }
    } catch (error) {
      if (!signal?.aborted) {
        if (connectionDeadline.signal.aborted) throw new DeviceContractError('DEVICE_UNREACHABLE', 'The Device did not acknowledge observation in time');
        throw isDeviceTlsError(error) ? tlsVerificationFailure() : error;
      }
    } finally {
      clearTimeout(connectionTimer);
      controller.abort();
      if (reader) { try { await reader.cancel(); } catch { /* already closed */ } reader.releaseLock(); }
    }
  };
}

/** Check any expected stable pin during anonymous discovery. Pin the discovered
 * identity only after authenticated capabilities match it. */
export async function connectDeviceV11(options: DeviceV11HttpOptions & {
  credential: string;
  authorizationContext: AuthAuthContext;
  expectedStableDeviceId?: string;
  signal?: AbortSignal;
}): Promise<DeviceV11Client> {
  const { credential, expectedStableDeviceId, signal, assertCurrent } = options;
  const authorizationContext = structuredClone(options.authorizationContext);
  const http = bindDeviceHttp(options);
  assertCurrent?.();
  const identity = await httpJson(http, httpBinding.identity_method, httpBinding.identity_path, undefined, signal);
  assertDeviceIdentityV11(identity);
  if (identity.contract_digest !== DEVICE_CONTRACT_DIGEST) {
    throw new DeviceContractError("DEVICE_PROTOCOL_INCOMPATIBLE", "Device identity contract digest is incompatible");
  }
  if (expectedStableDeviceId !== undefined && identity.device_id !== expectedStableDeviceId) {
    throw new DeviceContractError("DEVICE_PROTOCOL_VIOLATION", "Device identity does not match the expected stable pin");
  }
  const client = new DeviceV11Client({ stableDeviceId: identity.device_id, credential,
    authorizationContext, assertCurrent, dispatch: httpDispatch(http), observe: httpObserve(http) });
  const facts = await client.capabilities({ signal });
  if (facts.device_id !== identity.device_id || facts.runtime_instance_id !== identity.runtime_instance_id
    || facts.contract_digest !== identity.contract_digest) {
    throw new DeviceContractError("DEVICE_PROTOCOL_VIOLATION", "Authenticated device capabilities did not match discovery");
  }
  return client;
}
