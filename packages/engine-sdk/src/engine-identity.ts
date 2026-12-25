import { createHash, createPrivateKey, createPublicKey, createSign, randomBytes } from 'node:crypto';
import { EngineError, ProtocolError, TransportError } from './errors.js';
import { identitySchemaAccepts } from './engine-identity-schema.js';

export interface EngineTransportDiscovery {
  engine_api_version: string;
  transport_key_revision: string;
  public_key_pem: string;
  algorithm: 'rsa-oaep-sha256+aes-256-gcm';
}
export interface ProductIdentity {
  product_id: string;
  product_auth_version: string;
  product_key_version: string;
  product_revision: string;
  engine_api_version: string;
  supported_transports: string[];
  features: string[];
  local_devices?: { allowed: boolean; runtime_bound: boolean; available: boolean };
}
export interface ProductIdentityProbeResponse extends ProductIdentity { probe_nonce: string }
export type IdentityProtocolCode = 'ENGINE_IDENTITY_UNSUPPORTED' | 'ENGINE_IDENTITY_MISMATCH' | 'ENGINE_IDENTITY_UNAVAILABLE';
export class EngineIdentityError extends ProtocolError {
  constructor(readonly code: IdentityProtocolCode, message: string, readonly status = 502) { super(message); this.name = 'EngineIdentityError'; }
}
function text(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0 && value.length <= 256 && !/[\x00-\x1f\x7f]/.test(value);
}
function version(value: unknown): value is string {
  return typeof value === 'string' && /^[1-9][0-9]*$/.test(value) && value.length <= 19 && BigInt(value) <= 9223372036854775807n;
}
function unsupported(message: string): never { throw new EngineIdentityError('ENGINE_IDENTITY_UNSUPPORTED', message); }
function record(value: unknown): value is Record<string, unknown> { return !!value && typeof value === 'object' && !Array.isArray(value); }
function sign(privateKeyPem: string, claims: object, definition: string): string {
  if (!identitySchemaAccepts(definition, claims)) throw new ProtocolError('JWT claims violate the authoritative product identity contract');
  let key;
  try { key = createPrivateKey(privateKeyPem); } catch { throw new ProtocolError('Product signing key is invalid'); }
  if (key.asymmetricKeyType !== 'rsa' || (key.asymmetricKeyDetails?.modulusLength ?? 0) < 2048) throw new ProtocolError('A product RSA key of at least 2048 bits is required');
  const header = Buffer.from(JSON.stringify({ alg: 'RS256', typ: 'JWT' })).toString('base64url');
  const body = Buffer.from(JSON.stringify(claims)).toString('base64url');
  const signer = createSign('RSA-SHA256'); signer.update(header + '.' + body);
  return header + '.' + body + '.' + signer.sign(key).toString('base64url');
}
export interface ProductJwtInput {
  privateKeyPem: string;
  productId: string;
  productAuthVersion: string;
  productKeyVersion: string;
  ttlS?: number;
}
/** Signing captures a validated product and current versions. It never probes or refreshes credentials. */
export function signProductJwt(input: ProductJwtInput): string {
  if ('subject' in input || 'deploymentId' in input || 'sub' in input || 'deployment_id' in input) throw new ProtocolError('Product JWTs do not accept user or deployment identity');
  if (!text(input.productId) || !version(input.productAuthVersion) || !version(input.productKeyVersion)) throw new ProtocolError('Explicit product and current auth/key versions are required');
  const ttl = input.ttlS ?? 300;
  if (!Number.isSafeInteger(ttl) || ttl <= 0 || ttl > 300) throw new ProtocolError('Business JWT lifetime must be in 1..300 seconds');
  const now = Math.floor(Date.now() / 1000);
  return sign(input.privateKeyPem, { iss: input.productId, product_auth_version: input.productAuthVersion, product_key_version: input.productKeyVersion, aud: 'anywhere-engine', iat: now, exp: now + ttl }, 'product_jwt_claims');
}
export interface IdentityProbeInput { privateKeyPem: string; productId: string; ttlS?: number }
/** Exactly six claims; a probe never authenticates a business principal. */
export function createProductIdentityProbe(input: IdentityProbeInput): { token: string; nonce: string } {
  if ('subject' in input || 'deploymentId' in input || !text(input.productId)) throw new ProtocolError('Identity probe requires only explicit product credentials');
  const ttl = input.ttlS ?? 60;
  if (!Number.isSafeInteger(ttl) || ttl <= 0 || ttl > 60) throw new ProtocolError('Identity probe lifetime must be in 1..60 seconds');
  const now = Math.floor(Date.now() / 1000), nonce = randomBytes(32).toString('base64url');
  const token = sign(input.privateKeyPem, { iss: input.productId, purpose: 'product_identity_probe', aud: 'anywhere-engine:identity-probe', nonce, iat: now, exp: now + ttl }, 'identity_probe_claims');
  return Object.freeze({ token, nonce });
}
interface IdentityHttpInput { baseUrl: string; fetch?: typeof fetch; signal?: AbortSignal; timeoutMs?: number }
async function getJson(input: IdentityHttpInput, path: string, authorization?: string): Promise<unknown> {
  let base: URL;
  try { base = new URL(input.baseUrl); } catch { throw new ProtocolError('Engine endpoint URL is invalid'); }
  if (!['https:', 'http:'].includes(base.protocol) || base.username || base.password || base.search || base.hash) throw new ProtocolError('Engine endpoint must not contain credentials, query or fragment');
  let response: Response;
  try {
    response = await (input.fetch ?? fetch)(input.baseUrl.replace(/\/+$/, '') + path, { method: 'GET', headers: { Accept: 'application/json', ...(authorization ? { Authorization: authorization } : {}) }, redirect: 'error', signal: input.signal ? AbortSignal.any([input.signal, AbortSignal.timeout(input.timeoutMs ?? 15000)]) : AbortSignal.timeout(input.timeoutMs ?? 15000) });
  } catch (cause) {
    if (input.signal?.aborted) throw input.signal.reason;
    throw new TransportError('Engine identity transport failed', cause);
  }
  if (!response.ok) {
    await response.body?.cancel().catch(() => {});
    if (response.status === 404 || response.status === 501) throw new EngineIdentityError('ENGINE_IDENTITY_UNSUPPORTED', 'Engine does not expose the product identity contract', 501);
    if (response.status === 401 || response.status === 403) throw new EngineError(response.status === 403 ? 'FORBIDDEN' : 'UNAUTHORIZED', 'Engine rejected product identity proof; explicit connection revalidation is required', response.status, { retryable: false });
    throw new EngineIdentityError('ENGINE_IDENTITY_UNAVAILABLE', 'Engine identity endpoint is unavailable', response.status);
  }
  if (response.headers.get('Content-Type')?.split(';')[0].trim() !== 'application/json') unsupported('Engine identity endpoint did not return JSON');
  try { return await response.json(); } catch { return unsupported('Engine identity endpoint returned invalid JSON'); }
}
export async function fetchEngineTransportDiscovery(input: IdentityHttpInput): Promise<EngineTransportDiscovery> {
  const value = await getJson(input, '/v1/transport-key');
  if (!identitySchemaAccepts('transport_discovery', value) || !record(value) || !text(value.engine_api_version) || value.algorithm !== 'rsa-oaep-sha256+aes-256-gcm' || typeof value.transport_key_revision !== 'string' || !/^sha256-spki-der:[a-f0-9]{64}$/.test(value.transport_key_revision) || typeof value.public_key_pem !== 'string') unsupported('Engine transport discovery is incomplete or incompatible');
  let publicKey;
  try { publicKey = createPublicKey(value.public_key_pem); } catch { return unsupported('Engine transport public key is invalid'); }
  if (publicKey.asymmetricKeyType !== 'rsa' || (publicKey.asymmetricKeyDetails?.modulusLength ?? 0) < 2048) unsupported('Engine transport key algorithm is incompatible');
  const digest = createHash('sha256').update(publicKey.export({ type: 'spki', format: 'der' })).digest('hex');
  if ('sha256-spki-der:' + digest !== value.transport_key_revision) unsupported('Engine transport key revision does not match its declared SPKI key');
  return Object.freeze({ ...value }) as unknown as EngineTransportDiscovery;
}
export type FetchProductIdentityInput = IdentityHttpInput & { authorization: string; expectedProductId: string } & ({ purpose: 'normal' } | { purpose: 'probe'; expectedProbeNonce: string });
export function fetchProductIdentity(input: FetchProductIdentityInput & { purpose: 'probe' }): Promise<ProductIdentityProbeResponse>;
export function fetchProductIdentity(input: FetchProductIdentityInput & { purpose: 'normal' }): Promise<ProductIdentity>;
export async function fetchProductIdentity(input: FetchProductIdentityInput): Promise<ProductIdentity | ProductIdentityProbeResponse> {
  if (!input.authorization.startsWith('Bearer ') || !text(input.expectedProductId) || !['normal', 'probe'].includes(input.purpose) || (input.purpose === 'probe' && !text(input.expectedProbeNonce))) throw new ProtocolError('Product identity requires an explicit purpose and product proof');
  const value = await getJson(input, '/v1/product-identity', input.authorization);
  if (!identitySchemaAccepts(input.purpose === 'probe' ? 'identity_probe_response' : 'identity_response', value) || !record(value) || !text(value.product_id) || !version(value.product_auth_version) || !version(value.product_key_version) || !version(value.product_revision) || !text(value.engine_api_version) || !Array.isArray(value.supported_transports) || !value.supported_transports.every(text) || !Array.isArray(value.features) || !value.features.every(text)) unsupported('Authenticated product identity is incomplete or incompatible');
  if (value.product_id !== input.expectedProductId || (input.purpose === 'probe' && value.probe_nonce !== input.expectedProbeNonce)) throw new EngineIdentityError('ENGINE_IDENTITY_MISMATCH', 'Authenticated product identity does not match its product or probe nonce');
  return Object.freeze({ ...value, supported_transports: Object.freeze([...value.supported_transports]), features: Object.freeze([...value.features]), ...(record(value.local_devices) ? { local_devices: Object.freeze({ ...value.local_devices }) } : {}) }) as unknown as ProductIdentity;
}
export interface ProbeProductIdentityInput extends IdentityHttpInput { privateKeyPem: string; productId: string }
/** Explicit connection test/save only, never a business-401 retry or replay. */
export async function probeProductIdentity(input: ProbeProductIdentityInput): Promise<{ discovery: EngineTransportDiscovery; identity: ProductIdentityProbeResponse }> {
  const captured = { ...input };
  const discovery = await fetchEngineTransportDiscovery(captured);
  const proof = createProductIdentityProbe({ privateKeyPem: captured.privateKeyPem, productId: captured.productId });
  const identity = await fetchProductIdentity({ ...captured, purpose: 'probe', authorization: `Bearer ${proof.token}`, expectedProductId: captured.productId, expectedProbeNonce: proof.nonce });
  if (identity.engine_api_version !== discovery.engine_api_version) throw new EngineIdentityError('ENGINE_IDENTITY_MISMATCH', 'Engine API version changed during product verification');
  return Object.freeze({ discovery, identity });
}
