import { X509Certificate } from 'node:crypto';
import { addAbortListener } from 'node:events';
import type { ClientRequest } from 'node:http';
import { Agent, request } from 'node:https';
import { isIP } from 'node:net';
import { Readable } from 'node:stream';
import { createSecureContext, TLSSocket, type DetailedPeerCertificate, type SecureContext } from 'node:tls';
import { DeviceContractError } from '@anywhere-x/device-protocol/v11';

export type DeviceHttpFetch = (url: URL, init: {
  method: string;
  headers: Record<string, string>;
  body?: string;
  signal: AbortSignal;
  redirect: 'error';
  stream?: true;
  /** Recheck the caller's send guard if the HTTPS transport waits for capacity. */
  beforeSend?: () => void;
}) => Promise<Response>;

/** The transport stopped before creating a ClientRequest. */
export class DeviceHttpNotSent extends Error {
  constructor(cause: unknown) {
    super('Device HTTP request stopped before sending', { cause });
    this.name = 'DeviceHttpNotSent';
  }
}

const MAX_POOLS = 16;
const MAX_SOCKETS = 8;
const MAX_IDLE_SOCKETS = 2;
const IDLE_MS = 4000; // Close idle sockets before the Runtime's default 5s timeout.
const MAX_CA_BYTES = 65536;

interface SocketPool {
  agent: Agent;
  active: number;
  waiters: Set<() => void>;
}

const pools = new Map<string, SocketPool>();

function sharedPool(key: string, context: () => SecureContext): SocketPool | undefined {
  const cached = pools.get(key);
  if (cached) {
    pools.delete(key);
    pools.set(key, cached);
    return cached;
  }
  if (pools.size >= MAX_POOLS) {
    // Retire the least recently used idle pool. Never evict an in-flight operation.
    const idle = [...pools].find(([, pool]) => pool.active === 0);
    if (!idle) return undefined; // An overflow origin gets a one-shot connection.
    pools.delete(idle[0]);
    idle[1].agent.destroy();
  }
  const pool: SocketPool = {
    agent: new Agent({
      secureContext: context(), rejectUnauthorized: true, keepAlive: true,
      maxSockets: MAX_SOCKETS, maxFreeSockets: MAX_IDLE_SOCKETS, timeout: IDLE_MS,
      scheduling: 'fifo', maxCachedSessions: 0,
    }),
    active: 0,
    waiters: new Set(),
  };
  pools.set(key, pool);
  return pool;
}

function acquireSocket(pool: SocketPool, signal: AbortSignal): void | Promise<void> {
  if (pool.active < MAX_SOCKETS) {
    pool.active++;
    return;
  }
  // Wait for capacity before creating ClientRequest. Node's Agent cannot remove
  // a cancelled ClientRequest from its own queue until a socket is available.
  return new Promise((resolve, reject) => {
    const ready = () => { abortListener[Symbol.dispose](); resolve(); };
    const abortListener = addAbortListener(signal, () => {
      pool.waiters.delete(ready);
      reject(signal.reason);
    });
    pool.waiters.add(ready);
  });
}

function releaseSocket(pool: SocketPool): void {
  const next = pool.waiters.values().next().value;
  if (next) {
    pool.waiters.delete(next);
    next();
  } else {
    pool.active--;
  }
}

const peerExpiry = new WeakMap<TLSSocket, number>();

function peerExpiresAt(socket: TLSSocket): number {
  const cached = peerExpiry.get(socket);
  if (cached !== undefined) return cached;

  let expiresAt = Infinity;
  const seen = new Set<DetailedPeerCertificate>();
  // The detailed peer certificate includes issuers. A self-signed root may point to itself.
  let cert: DetailedPeerCertificate | undefined = socket.getPeerCertificate(true);
  while (cert && !seen.has(cert)) {
    seen.add(cert);
    expiresAt = Math.min(expiresAt, Date.parse(cert.valid_to));
    cert = cert.issuerCertificate;
  }
  if (!Number.isFinite(expiresAt)) expiresAt = -Infinity;
  peerExpiry.set(socket, expiresAt);
  return expiresAt;
}

function closeExpiredIdleSockets(agent: Agent): void {
  const now = Date.now();
  for (const sockets of Object.values(agent.freeSockets)) {
    if (!sockets) continue;
    for (const socket of sockets) {
      if (socket.destroyed) continue;
      if (!(socket instanceof TLSSocket) || !socket.authorized || now >= peerExpiresAt(socket)) socket.destroy();
    }
  }
}

function deviceCaCertificates(pem: string): string[] {
  if (typeof pem === 'string' && pem.length <= MAX_CA_BYTES && !/[^\x00-\x7f]/.test(pem)) {
    try {
      // Node's TLS loader can silently ignore malformed PEM. Validate the entire
      // input as a CA bundle before making any request.
      const pattern = /-----BEGIN CERTIFICATE-----\r?\n[A-Za-z0-9+/=\r\n]+-----END CERTIFICATE-----/g;
      const certificates = pem.match(pattern);
      if (certificates && !pem.replace(pattern, '').trim() && certificates.every(cert => new X509Certificate(cert).ca)) {
        return certificates;
      }
    } catch { /* Invalid certificate encoding. */ }
  }
  throw new DeviceContractError('INVALID_ARGUMENT', 'Device tlsCaPem must contain valid PEM CA certificates');
}

/** Fetch-shaped adapter for this device binding. Node HTTPS never follows redirects or retries writes. */
export function deviceHttpsFetch(origin: string, pem: string): DeviceHttpFetch {
  const ca = deviceCaCertificates(pem);
  // A serialized HTTPS origin cannot contain a newline. Keep the original PEM
  // in the key so even differently encoded bundles have separate sockets.
  const key = `${origin}\n${pem}`;
  const hostname = new URL(origin).hostname.replace(/^\[|\]$/g, '');
  const servername = isIP(hostname) ? '' : hostname;
  let secureContext: SecureContext | undefined;
  const context = () => secureContext ??= createSecureContext({ ca });
  return async (url, { method, headers: requestHeaders, body, signal, stream, beforeSend }) => {
    // Snapshot the URL before waiting for a socket.
    const target = new URL(url.href);
    if (target.protocol !== 'https:' || target.origin !== origin || target.username || target.password) {
      throw new DeviceContractError('INVALID_ARGUMENT', 'Device HTTPS request must use the configured origin without URL credentials');
    }
    if (signal.aborted) throw new DeviceHttpNotSent(signal.reason);
    const headers = {
      ...requestHeaders,
      'Accept-Encoding': 'identity',
      ...(body === undefined ? {} : { 'Content-Length': Buffer.byteLength(body) }),
    };
    const pool = stream ? undefined : sharedPool(key, context);
    let hasSlot = false;
    try {
      if (pool) {
        const waiting = acquireSocket(pool, signal);
        if (waiting) await waiting;
        hasSlot = true;
        if (waiting) {
          signal.throwIfAborted();
          beforeSend?.();
        }
        // Close stale sockets before the agent can attach one to a new request.
        closeExpiredIdleSockets(pool.agent);
      }
      signal.throwIfAborted();
    } catch (cause) {
      if (pool && hasSlot) releaseSocket(pool);
      throw new DeviceHttpNotSent(cause);
    }
    return new Promise((resolve, reject) => {
      let req: ClientRequest;
      try {
        req = request(target, {
          method, headers, signal, servername,
          timeout: 0, // AbortSignal governs active requests. Arm the Agent's timeout only when idle.
          // The SecureContext contains only the configured CA bundle. For a
          // stream or cache overflow, give the request its own connection.
          ...(pool ? { agent: pool.agent } : { agent: false, secureContext: context(), rejectUnauthorized: true }),
        }, incoming => {
          try {
            const status = incoming.statusCode!;
            const responseHeaders = new Headers();
            for (const [name, value] of Object.entries(incoming.headers)) {
              if (value === undefined) continue;
              for (const item of Array.isArray(value) ? value : [value]) responseHeaders.append(name, item);
            }
            const responseInit = { status, headers: responseHeaders };
            if (status === 204 || status === 304 || req.method === 'HEAD') {
              // The HTTP parser has already established there is no body.
              incoming.resume();
              resolve(new Response(null, responseInit));
              return;
            }
            if (status === 205) {
              // Node could still expect a framed body for this status.
              incoming.destroy();
              resolve(new Response(null, responseInit));
              return;
            }
            const responseBody = Readable.toWeb(incoming, { strategy: { size: (chunk: Uint8Array) => chunk.byteLength } });
            resolve(new Response(responseBody as unknown as ReadableStream<Uint8Array>, responseInit));
          } catch (error) {
            incoming.destroy();
            reject(error);
          }
        });
      } catch (error) {
        if (pool) releaseSocket(pool);
        reject(error);
        return;
      }
      if (pool) req.once('close', () => releaseSocket(pool));
      req.once('error', reject);
      req.once('upgrade', (_incoming, socket) => {
        socket.destroy();
        reject(new DeviceContractError('DEVICE_PROTOCOL_VIOLATION', 'Device HTTPS transport does not support protocol upgrades'));
      });
      try { req.end(body); }
      catch (error) { req.destroy(); reject(error); }
    });
  };
}

const verificationErrors = new Set([
  'DEPTH_ZERO_SELF_SIGNED_CERT', 'SELF_SIGNED_CERT_IN_CHAIN', 'UNABLE_TO_VERIFY_LEAF_SIGNATURE',
  'UNABLE_TO_GET_ISSUER_CERT', 'UNABLE_TO_GET_ISSUER_CERT_LOCALLY', 'UNABLE_TO_DECODE_ISSUER_PUBLIC_KEY',
  'UNABLE_TO_GET_CRL', 'UNABLE_TO_GET_CRL_ISSUER', 'UNABLE_TO_DECRYPT_CERT_SIGNATURE', 'UNABLE_TO_DECRYPT_CRL_SIGNATURE',
  'INVALID_CA', 'INVALID_PURPOSE', 'PATH_LENGTH_EXCEEDED', 'KEYUSAGE_NO_CERTSIGN',
]);

/** Node HTTPS exposes the code on the error, built-in fetch on its cause. */
export function isDeviceTlsError(error: unknown): boolean {
  const failure = error as { code?: unknown; cause?: { code?: unknown } } | undefined;
  return [failure?.code, failure?.cause?.code].some(code => typeof code === 'string'
    && (/^(ERR_(TLS|SSL|OSSL)_|CERT_|CRL_)/.test(code) || verificationErrors.has(code)));
}
