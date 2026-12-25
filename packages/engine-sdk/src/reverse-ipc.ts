import type { Readable, Writable } from 'node:stream';
import { randomUUID } from 'node:crypto';

/**
 * A Device IPC failure carrying a producer code. `result_certainty` is the only
 * trusted source for whether a failed request stayed local (`not_executed`) or
 * may have reached the Device (`unknown`).
 *
 * Consumers decide "not sent" with `instanceof IpcError`, so every package that
 * handles these failures must resolve to this one class.
 */
export class IpcError extends Error {
  constructor(readonly code: string, message: string, public result_certainty?: 'not_executed' | 'unknown') {
    super(message);
  }
}

interface Pending {
  resolve?(value: any): void;
  reject?(error: Error): void;
  timer: ReturnType<typeof setTimeout>;
  responseLimit: number;
}
const MAX_FRAME_BYTES = 32 * 1024 * 1024;
const exhausted = () => new IpcError('RESOURCE_EXHAUSTED', 'Private Device request exceeds the frame limit', 'not_executed');
const protocolFault = () => new IpcError('DEVICE_PROTOCOL_VIOLATION', 'Invalid private Device frame');

/** Only inherited private channels use this framing: a 4-byte big-endian length followed by one JSON frame. */
export class PrivateRpc {
  private readonly header = Buffer.allocUnsafe(4);
  private headerBytes = 0;
  private body?: Buffer;
  private bodyBytes = 0;
  private readonly pending = new Map<string, Pending>();
  private ended = false;

  constructor(input: Readable, private readonly output: Writable,
    private readonly handler: (method: string, params: any) => Promise<any>,
    private readonly fatal: (error: Error) => void = () => {}, private readonly strict = false) {
    input.on('data', (chunk: Buffer) => this.feed(chunk));
    input.on('end', () => this.close());
    input.on('error', error => this.close(error));
    output.on('error', error => this.close(error));
  }

  private feed(chunk: Buffer): void {
    let offset = 0;
    while (!this.ended && offset < chunk.length) {
      if (!this.body) {
        const size = Math.min(4 - this.headerBytes, chunk.length - offset);
        chunk.copy(this.header, this.headerBytes, offset, offset + size);
        this.headerBytes += size;
        offset += size;
        if (this.headerBytes < 4) return;
        const length = this.header.readUInt32BE();
        if (length < 2 || (length > MAX_FRAME_BYTES &&
          ![...this.pending.values()].some(item => length <= item.responseLimit))) {
          this.close(protocolFault());
          return;
        }
        this.body = Buffer.allocUnsafe(length);
      }
      const size = Math.min(this.body.length - this.bodyBytes, chunk.length - offset);
      chunk.copy(this.body, this.bodyBytes, offset, offset + size);
      this.bodyBytes += size;
      offset += size;
      if (this.bodyBytes < this.body.length) return;
      const body = this.body;
      this.body = undefined;
      this.bodyBytes = this.headerBytes = 0;
      this.receive(body);
    }
  }

  private receive(bytes: Buffer): void {
    let frame: any;
    try { frame = JSON.parse(bytes.toString('utf8')); }
    catch { this.close(protocolFault()); return; }
    if (typeof frame?.id !== 'string') { this.close(protocolFault()); return; }
    if (typeof frame.method === 'string') {
      if (this.strict || bytes.length > MAX_FRAME_BYTES) { this.close(protocolFault()); return; }
      void this.handler(frame.method, frame.params).then(
        result => this.send({ id: frame.id, result }),
        error => this.send({ id: frame.id, error: { code: error?.code || 'DEVICE_PROTOCOL_VIOLATION', message: error?.message || 'Private device handler failed' } }),
      );
      return;
    }
    if (this.strict && (Object.keys(frame).length !== 2 || Object.hasOwn(frame, 'error') === Object.hasOwn(frame, 'result'))) {
      this.close(protocolFault());
      return;
    }
    const waiting = this.pending.get(frame.id);
    if (bytes.length > MAX_FRAME_BYTES &&
      (!waiting || bytes.length > waiting.responseLimit || !Object.hasOwn(frame, 'result'))) {
      this.close(protocolFault());
      return;
    }
    const item = this.remove(frame.id);
    if (!item) {
      if (this.strict) this.close(protocolFault());
      return;
    }
    if (frame.error) item.reject?.(new IpcError(frame.error.code || 'DEVICE_PROTOCOL_VIOLATION', frame.error.message || 'Device worker operation failed'));
    else item.resolve?.(frame.result);
  }

  private remove(id: string): Pending | undefined {
    const item = this.pending.get(id);
    if (!item) return;
    this.pending.delete(id);
    clearTimeout(item.timer);
    return item;
  }

  private send(value: unknown): void {
    if (this.ended) return;
    try { this.output.write(encode(value)); }
    catch { this.close(protocolFault()); }
  }

  request(method: string, params: unknown, timeoutMs = 30000, responseLimit = MAX_FRAME_BYTES): Promise<any> {
    if (this.ended) return Promise.reject(new IpcError('DEVICE_UNAVAILABLE', 'Device worker channel ended', 'not_executed'));
    const id = randomUUID();
    let frame: Buffer;
    try { frame = encode({ id, method, params }); }
    catch (error) { return Promise.reject(error); }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const error = new IpcError('RESULT_UNKNOWN', 'Private worker response deadline expired');
        const item = this.pending.get(id);
        if (!item) return;
        item.reject?.(error);
        if (this.strict) {
          // A late reply still belongs to the original frame. Keep only
          // its correlation and size bound until that reply or channel close.
          item.resolve = undefined;
          item.reject = undefined;
        } else {
          this.remove(id);
        }
      }, timeoutMs);
      this.pending.set(id, { resolve, reject, timer, responseLimit });
      try { this.output.write(frame); }
      catch { this.close(new IpcError('RESULT_UNKNOWN', 'Private worker write could not be confirmed')); }
    });
  }

  close(error: Error = new IpcError('DEVICE_UNAVAILABLE', 'Device worker channel closed')): void {
    if (this.ended) return;
    this.ended = true;
    for (const id of this.pending.keys()) this.remove(id)?.reject?.(error);
    this.body = undefined;
    this.fatal(error);
  }
}

function encode(value: unknown): Buffer {
  const text = JSON.stringify(value);
  const size = Buffer.byteLength(text);
  if (size > MAX_FRAME_BYTES) throw exhausted();
  const buffer = Buffer.allocUnsafe(size + 4);
  buffer.writeUInt32BE(size);
  buffer.write(text, 4, size, 'utf8');
  return buffer;
}
