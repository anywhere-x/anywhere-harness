import { test } from "node:test";
import assert from "node:assert/strict";
import { generateKeyPair, jwtAuth, openValue, sealValue, signJwt } from "../dist/index.js";

// @proves CF-17
test("the hybrid envelope carries long credentials and UTF-8 intact, and rejects both tampering and truncation", () => {
  const pair = generateKeyPair();
  const value = "long-business-credential/密钥/".repeat(2048);
  const sealed = sealValue(value, pair.publicPem);
  assert.equal(openValue(sealed, pair.privatePem), value);
  const tampered = Buffer.from(sealed.$enc, "base64url");
  tampered[tampered.length - 1] ^= 1;
  assert.throws(() => openValue({ $enc: tampered.toString("base64url") }, pair.privatePem));
  assert.throws(() => openValue({ $enc: sealed.$enc.slice(0, 12) }, pair.privatePem));
});

// @proves SK-09 CF-16
test("signJwt produces a product JWT without implicit identity defaults", () => {
  const { privatePem } = generateKeyPair();
  const productId = "sdk-fixture";
  const identity = { productAuthVersion: "2", productKeyVersion: "3" };
  const token = signJwt(privatePem, productId, identity);
  assert.equal(token.split(".").length, 3);
  const claims = JSON.parse(Buffer.from(token.split(".")[1], "base64url").toString());
  assert.equal(claims.product_auth_version, identity.productAuthVersion);
  assert.equal(claims.product_key_version, identity.productKeyVersion);
  assert.equal(claims.aud, "anywhere-engine");
  assert.deepEqual(Object.keys(claims).sort(), ["aud", "exp", "iat", "iss", "product_auth_version", "product_key_version"]);
  assert.ok(claims.exp - claims.iat <= 300);
  // @ts-expect-error An untyped caller can omit the required identity.
  assert.throws(() => signJwt(privatePem, productId, undefined));
  // @ts-expect-error An untyped caller can omit the required identity.
  assert.throws(() => jwtAuth(privatePem, productId, undefined));
});
