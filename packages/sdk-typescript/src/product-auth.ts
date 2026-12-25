/* The client side of product authentication (CF-16) and transport encryption (CF-17):
 * register to get a private key -> sign a JWT -> encrypt sensitive values. For the Node runtime (a product backend).
 *
 * Depends on node:crypto (Web Crypto has RSA-OAEP/RSASSA-PKCS1-v1_5 too), with no third-party library -- the same
 * algorithm conventions as the engine-side sdk/product_auth:
 *   - JWT: RS256, product audience and explicit current auth/key versions
 *   - Transport encryption: RSA-OAEP-SHA256 wraps an AES-256-GCM data key and outputs a base64url `$enc` envelope
 */
import { fetchEngineTransportDiscovery, signProductJwt, type ProductJwtInput, type EngineTransportDiscovery } from "./engine-identity.js";
import { createPrivateKey, createPublicKey, generateKeyPairSync, privateDecrypt, publicEncrypt, constants, randomBytes, createCipheriv, createDecipheriv } from "node:crypto";

export const JWT_AUDIENCE = "anywhere-engine";

/** The registration result (the private key appears only this once; the product backend is responsible for storing it). */
export interface ProductRegistration {
  product_id: string;
  name: string;
  private_key_pem: string;
  transport_public_key_pem: string;
}

/** Register when the host explicitly enables public product registration (CF-16). */
export async function registerProduct(input: {
  baseUrl: string;
  name: string;
  productId?: string;
  fetch?: typeof fetch;
}): Promise<ProductRegistration> {
  const fetchFn = input.fetch ?? fetch;
  const response = await fetchFn(`${input.baseUrl.replace(/\/+$/, "")}/v1/products`, {
    method: "POST",
    redirect: "error",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name: input.name, ...(input.productId ? { product_id: input.productId } : {}) }),
  });
  const body = (await response.json()) as ProductRegistration & { error?: string; detail?: string };
  if (!response.ok) throw new Error(`product registration failed: ${body.error ?? response.status} ${body.detail ?? ""}`);
  return body;
}

export { rotateProductKey } from "./product-rotation.js";

/** Fetch the transport public key (CF-17, anonymous). */
export async function fetchTransportKey(input: {
  baseUrl: string;
  fetch?: typeof fetch;
  signal?: AbortSignal;
  timeoutMs?: number;
}): Promise<EngineTransportDiscovery> {
  return fetchEngineTransportDiscovery(input);
}

/* ---------- JWT (RS256) ---------- */

/** Explicit connection validation supplies the product and current versions.
 * Signing never probes or refreshes a failed request. */
export type ProductJwtOptions = Omit<ProductJwtInput, 'privateKeyPem' | 'productId'>;
export function signJwt(privateKeyPem: string, productId: string, options: ProductJwtOptions): string {
  return signProductJwt({ ...options, privateKeyPem, productId });
}

/* ---------- transport encryption (CF-17) ---------- */
const TRANSPORT_MAGIC = Buffer.from([0x41, 0x48, 0x32, 0x00]);

/** Encrypt one sensitive value with the engine transport public key and hand back an `$enc` envelope (for closed-list positions). */
export function sealValue(plaintext: string, transportPublicKeyPem: string): { $enc: string } {
  const key = randomBytes(32);
  const nonce = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, nonce);
  cipher.setAAD(TRANSPORT_MAGIC);
  const ciphertext = Buffer.concat([cipher.update(plaintext, "utf8"), cipher.final(), cipher.getAuthTag()]);
  const wrappedKey = publicEncrypt(
    {
      key: createPublicKey(transportPublicKeyPem),
      padding: constants.RSA_PKCS1_OAEP_PADDING,
      oaepHash: "sha256",
    },
    key,
  );
  return { $enc: Buffer.concat([TRANSPORT_MAGIC, wrappedKey, nonce, ciphertext]).toString("base64url") };
}

/** Decrypt (for tests/debugging): the engine side never needs it, and the product side should not receive ciphertext either. */
export function openValue(envelope: { $enc: string }, transportPrivateKeyPem: string): string {
  const raw = Buffer.from(envelope.$enc, "base64url");
  const privateKey = createPrivateKey(transportPrivateKeyPem);
  const keyLength = (privateKey.asymmetricKeyDetails!.modulusLength! / 8);
  if (!raw.subarray(0, 4).equals(TRANSPORT_MAGIC) || raw.length < 4 + keyLength + 12 + 16) {
    throw new Error("Invalid transport envelope");
  }
  const key = privateDecrypt(
    {
      key: privateKey,
      padding: constants.RSA_PKCS1_OAEP_PADDING,
      oaepHash: "sha256",
    },
    raw.subarray(4, 4 + keyLength),
  );
  const start = 4 + keyLength;
  const decipher = createDecipheriv("aes-256-gcm", key, raw.subarray(start, start + 12));
  decipher.setAAD(TRANSPORT_MAGIC);
  decipher.setAuthTag(raw.subarray(-16));
  return Buffer.concat([decipher.update(raw.subarray(start + 12, -16)), decipher.final()]).toString("utf8");
}

/** Generate an RSA-2048 key pair (for products that bring their own private key; the usual path is registration). */
export function generateKeyPair(): { privatePem: string; publicPem: string } {
  const { privateKey, publicKey } = generateKeyPairSync("rsa", {
    modulusLength: 2048,
    publicKeyEncoding: { type: "spki", format: "pem" },
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
  });
  return { privatePem: privateKey, publicPem: publicKey };
}
