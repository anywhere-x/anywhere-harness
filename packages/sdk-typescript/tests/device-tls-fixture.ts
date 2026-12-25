import { generateKeyPairSync, sign, type KeyObject } from 'node:crypto';

// Create short X.509 fixtures with Node crypto. Keys stay in memory and the test
// does not need the openssl command or a pre-installed machine CA.
function der(tag: number, ...parts: Buffer[]): Buffer {
  const bytes = Buffer.concat(parts);
  const length = bytes.length < 128 ? [bytes.length]
    : bytes.length < 256 ? [0x81, bytes.length]
    : [0x82, bytes.length >> 8, bytes.length & 0xff];
  return Buffer.concat([Buffer.from([tag, ...length]), bytes]);
}
const seq = (...parts: Buffer[]) => der(0x30, ...parts);
const oid = (hex: string) => der(6, Buffer.from(hex, 'hex'));
const ed25519 = seq(oid('2b6570'));
const trueValue = der(1, Buffer.from([0xff]));
const extension = (id: string, value: Buffer, critical = false) =>
  seq(oid(id), ...(critical ? [trueValue] : []), der(4, value));
const time = (value: string) => der(0x17, Buffer.from(value));
let serial = 1;

interface Issuer { privateKey: KeyObject; name: Buffer }
export function certificate(label: string, issuer?: Issuer, variant: 'valid' | 'wrong-host' | 'expired' = 'valid',
  { ca = !issuer, validTo = variant === 'expired' ? '010101000000Z' : '491231235959Z' } = {}) {
  const { privateKey, publicKey } = generateKeyPairSync('ed25519');
  const name = seq(der(0x31, seq(oid('550403'), der(0x0c, Buffer.from(label)))));
  const validity = seq(time('000101000000Z'), time(validTo));
  const extensions = ca
    ? [extension('551d13', seq(trueValue), true)]
    : [extension('551d13', seq(), true), extension('551d11', variant === 'wrong-host'
      ? seq(der(0x82, Buffer.from('different.invalid')))
      : seq(der(0x82, Buffer.from('localhost')), der(0x87, Buffer.from([127, 0, 0, 1]))))];
  const tbs = seq(der(0xa0, der(2, Buffer.from([2]))), der(2, Buffer.from([serial++])),
    ed25519, issuer?.name ?? name, validity, name, publicKey.export({ type: 'spki', format: 'der' }),
    der(0xa3, seq(...extensions)));
  const signed = seq(tbs, ed25519, der(3, Buffer.from([0]), sign(null, tbs, issuer?.privateKey ?? privateKey)));
  const cert = `-----BEGIN CERTIFICATE-----\n${signed.toString('base64').match(/.{1,64}/g)!.join('\n')}\n-----END CERTIFICATE-----\n`;
  return { privateKey, name, cert, key: privateKey.export({ format: 'pem', type: 'pkcs8' }) };
}
