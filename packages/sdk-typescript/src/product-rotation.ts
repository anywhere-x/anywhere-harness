import { ProtocolError, TransportError, EngineError, type ErrorCode } from './errors.js';
import { signProductJwt, type ProductJwtInput } from './engine-identity.js';
import { identitySchemaAccepts, adminSchemaAccepts } from './engine-identity-schema.js';
import { newRequestId } from './request-id.js';

export interface ProductKeyRotationRequest {
  readonly request_id: string;
  readonly expected_product_auth_version: string;
  readonly expected_product_key_version: string;
  readonly expected_product_revision: string;
}
export interface ProductMutationReceipt {
  request_id: string;
  action: 'create' | 'set-status' | 'recover-key' | 'rotate-key';
  product_id: string;
  result_code: 'OK' | 'VERSION_CONFLICT' | 'PRODUCT_NOT_FOUND';
  product_auth_version: string | null;
  product_key_version: string | null;
  product_revision: string | null;
  delivery: 'first_response_only';
}
export interface ProductKeyRotationResponse {
  receipt: ProductMutationReceipt;
  /** Absent on a receipt-only repeat. Never overwrite a credential with absence. */
  private_key_pem?: string;
}
export class ProductKeyRotationError extends Error {
  readonly retryable = false;
  readonly code: ProductMutationReceipt['result_code'];
  constructor(readonly receipt: ProductMutationReceipt, readonly status: number) {
    super('Product key rotation was refused; inspect the non-secret receipt');
    this.name = 'ProductKeyRotationError'; this.code = receipt.result_code;
  }
}
function validateRequest(request: ProductKeyRotationRequest): void {
  if (!request || Object.keys(request).sort().join(',') !== 'expected_product_auth_version,expected_product_key_version,expected_product_revision,request_id'
    || !adminSchemaAccepts('identifier', request.request_id)
    || !identitySchemaAccepts('version', request.expected_product_auth_version)
    || !identitySchemaAccepts('version', request.expected_product_key_version)
    || !identitySchemaAccepts('version', request.expected_product_revision)
    || BigInt(request.expected_product_auth_version) > 9223372036854775807n
    || BigInt(request.expected_product_key_version) > 9223372036854775807n
    || BigInt(request.expected_product_revision) > 9223372036854775807n) throw new ProtocolError('Explicit product rotation request, record revision and dual expected versions are required');
}
export function prepareProductKeyRotation(input: { expectedProductAuthVersion: string; expectedProductKeyVersion: string; expectedProductRevision: string; requestId?: string }): ProductKeyRotationRequest {
  const request = { request_id: input.requestId ?? newRequestId(), expected_product_auth_version: input.expectedProductAuthVersion,
                    expected_product_key_version: input.expectedProductKeyVersion, expected_product_revision: input.expectedProductRevision };
  validateRequest(request);
  return Object.freeze(request);
}
export interface AuthorizedProductRotationInput {
  baseUrl: string;
  authorization: string;
  expectedProductId: string;
  request: ProductKeyRotationRequest;
  fetch?: typeof fetch;
  signal?: AbortSignal;
}
/** Shared wire parser for the free function and AnywhereClient. */
export async function performProductKeyRotation(input: AuthorizedProductRotationInput): Promise<ProductKeyRotationResponse> {
  const request = Object.freeze({ ...input.request });
  validateRequest(request);
  const productId = input.expectedProductId;
  let response: Response;
  try {
    response = await (input.fetch ?? fetch)(input.baseUrl.replace(/\/+$/, '') + '/v1/products/rotate-key', {
      method: 'POST', headers: { 'Content-Type': 'application/json', Accept: 'application/json', Authorization: input.authorization },
      body: JSON.stringify(request), redirect: 'error', signal: input.signal ?? AbortSignal.timeout(15000),
    });
  } catch (cause) {
    if (input.signal?.aborted) throw input.signal.reason;
    throw new TransportError('Product key rotation response unavailable; do not replay with an old credential to retrieve a lost key', cause);
  }
  let value: unknown;
  try { value = await response.json(); } catch { throw new ProtocolError('Product key rotation returned invalid JSON'); }
  if (!adminSchemaAccepts('mutation_response', value)) {
    if (!response.ok && value && typeof value === 'object' && 'error' in value && typeof value.error === 'string') {
      throw new EngineError(value.error as ErrorCode, 'Product key rotation authentication or request was rejected', response.status, { retryable: false });
    }
    throw new ProtocolError('Product key rotation response does not match the declared mutation receipt contract');
  }
  const result = value as ProductKeyRotationResponse;
  const receipt = result.receipt;
  if (receipt.request_id !== request.request_id || receipt.product_id !== productId || receipt.action !== 'rotate-key') {
    throw new ProtocolError('Product key rotation receipt does not match its original request and product');
  }
  if (!response.ok || receipt.result_code !== 'OK') throw new ProductKeyRotationError(receipt, response.status);
  return result;
}
export interface RotateProductKeyInput extends ProductJwtInput {
  baseUrl: string;
  request: ProductKeyRotationRequest;
  fetch?: typeof fetch;
  signal?: AbortSignal;
}
export async function rotateProductKey(input: RotateProductKeyInput): Promise<ProductKeyRotationResponse> {
  const captured = { ...input, request: { ...input.request } };
  return performProductKeyRotation({ baseUrl: captured.baseUrl, authorization: 'Bearer ' + signProductJwt(captured),
    expectedProductId: captured.productId, request: captured.request, fetch: captured.fetch, signal: captured.signal });
}
