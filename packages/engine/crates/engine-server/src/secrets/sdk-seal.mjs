// Run the actual SDK from source so the Rust tests need no shared dist artifacts.
import { constants, createCipheriv, publicEncrypt, randomBytes } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { registerHooks } from 'node:module';

const source = new URL('../../../../../sdk-typescript/src/', import.meta.url);
registerHooks({
  resolve(specifier, context, nextResolve) {
    if (context.parentURL?.startsWith(source.href) && specifier.startsWith('./') && specifier.endsWith('.js')) {
      const typescript = new URL(`${specifier.slice(0, -3)}.ts`, context.parentURL);
      if (existsSync(typescript)) return nextResolve(typescript.href, context);
    }
    return nextResolve(specifier, context);
  },
});

const { sealValue } = await import(new URL('product-auth.ts', source));
const { publicKey, values } = JSON.parse(readFileSync(0, 'utf8'));

// Reproduce the fixed anywhere storage format independently: GCM AAD is the
// ASCII kid, and the encrypted value is a JSON string. These bytes are fixtures.
const kid = 'old';
const nonce = Buffer.alloc(12, 0x19);
const cipher = createCipheriv('aes-256-gcm', Buffer.alloc(32, 0x31), nonce);
cipher.setAAD(Buffer.from(kid, 'ascii'));
const ct = Buffer.concat([cipher.update(JSON.stringify(values[0]), 'utf8'), cipher.final(), cipher.getAuthTag()]);

// sealValue cannot generate either of these invalid wire payloads.
function invalidPayload(algorithm, keyBytes, bytes) {
  const magic = Buffer.from('AH2\0');
  const key = randomBytes(keyBytes);
  const iv = randomBytes(12);
  const cipher = createCipheriv(algorithm, key, iv);
  cipher.setAAD(magic);
  const ciphertext = Buffer.concat([cipher.update(bytes), cipher.final(), cipher.getAuthTag()]);
  const wrapped = publicEncrypt({ key: publicKey, padding: constants.RSA_PKCS1_OAEP_PADDING, oaepHash: 'sha256' }, key);
  return { $enc: Buffer.concat([magic, wrapped, iv, ciphertext]).toString('base64url') };
}

process.stdout.write(JSON.stringify({
  wire: values.map(value => sealValue(value, publicKey)),
  historical: { $secret: { kid, nonce: nonce.toString('base64url'), ct: ct.toString('base64url') } },
  invalid: [
    invalidPayload('aes-128-gcm', 16, Buffer.from('synthetic-invalid-key-size')),
    invalidPayload('aes-256-gcm', 32, Buffer.from([0xc0, 0x80])),
  ],
}));
