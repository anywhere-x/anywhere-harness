package com.anywhere.code.harness;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.ProtocolException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.security.interfaces.RSAKey;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.OAEPParameterSpec;
import javax.crypto.spec.PSource;
import javax.crypto.spec.SecretKeySpec;

/** Product JWT signing and CF-17 transport sealing use separate keys. */
final class ProductAuth {
    private static final byte[] MAGIC = {0x41, 0x48, 0x32, 0};
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final Base64.Encoder URL = Base64.getUrlEncoder().withoutPadding();
    private static final String HEADER = URL.encodeToString("{\"alg\":\"RS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.US_ASCII));
    private final String productId;
    private final PrivateKey key;

    ProductAuth(String productId, String privateKeyPem) throws GeneralSecurityException {
        this.productId = Wire.required(productId, "productId");
        byte[] der = pem(privateKeyPem, "PRIVATE KEY");
        try {
            key = KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(der));
            checkKey(key);
        } finally { Arrays.fill(der, (byte) 0); }
    }

    private static byte[] pem(String pem, String type) throws InvalidKeyException {
        String begin = "-----BEGIN " + type + "-----", end = "-----END " + type + "-----";
        String text = pem.strip();
        if (text.startsWith(begin) && text.endsWith(end)) {
            try {
                return Base64.getDecoder().decode(text.substring(begin.length(), text.length() - end.length()).replaceAll("\\s", ""));
            } catch (IllegalArgumentException ignored) { /* Never include key material in diagnostics. */ }
        }
        throw new InvalidKeyException("Expected PEM " + type);
    }

    private static void checkKey(Key key) throws InvalidKeyException {
        if (!(key instanceof RSAKey rsa) || rsa.getModulus().bitLength() < 2048) {
            throw new InvalidKeyException("RSA key must be at least 2048 bits");
        }
    }

    private static byte[] random(int count) {
        byte[] value = new byte[count];
        RANDOM.nextBytes(value);
        return value;
    }

    static String nonce() { return URL.encodeToString(random(32)); }

    String probe(String nonce) throws IOException {
        return sign(Wire.JSON.createObjectNode().put("aud", "anywhere-engine:identity-probe")
                .put("purpose", "product_identity_probe").put("nonce", nonce), 60);
    }

    String business(String authVersion, String keyVersion) throws IOException {
        return sign(Wire.JSON.createObjectNode().put("aud", "anywhere-engine")
                .put("product_auth_version", authVersion).put("product_key_version", keyVersion), 300);
    }

    private String sign(ObjectNode claims, int ttl) throws IOException {
        long now = Instant.now().getEpochSecond();
        claims.put("iss", productId).put("iat", now).put("exp", now + ttl);
        String input = HEADER + "." + URL.encodeToString(Wire.JSON.writeValueAsBytes(claims));
        try {
            Signature signer = Signature.getInstance("SHA256withRSA");
            signer.initSign(key);
            signer.update(input.getBytes(StandardCharsets.US_ASCII));
            return input + "." + URL.encodeToString(signer.sign());
        } catch (GeneralSecurityException e) { throw new IOException("Product signing failed", e); }
    }

    static ObjectNode seal(String value, ObjectNode discovery) throws GeneralSecurityException, ProtocolException {
        Wire.expect(discovery, "algorithm", "rsa-oaep-sha256+aes-256-gcm");
        PublicKey target = KeyFactory.getInstance("RSA").generatePublic(
                new X509EncodedKeySpec(pem(Wire.text(discovery, "public_key_pem"), "PUBLIC KEY")));
        checkKey(target);
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(target.getEncoded());
        Wire.expect(discovery, "transport_key_revision", "sha256-spki-der:" + HexFormat.of().formatHex(digest));
        byte[] secret = random(32), iv = random(12);
        try {
            Cipher aes = Cipher.getInstance("AES/GCM/NoPadding");
            aes.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(secret, "AES"), new GCMParameterSpec(128, iv));
            aes.updateAAD(MAGIC);
            byte[] ciphertext = aes.doFinal(value.getBytes(StandardCharsets.UTF_8));
            Cipher rsa = Cipher.getInstance("RSA/ECB/OAEPPadding");
            rsa.init(Cipher.ENCRYPT_MODE, target,
                    new OAEPParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, PSource.PSpecified.DEFAULT));
            byte[] wrapped = rsa.doFinal(secret);
            byte[] envelope = ByteBuffer.allocate(MAGIC.length + wrapped.length + iv.length + ciphertext.length)
                    .put(MAGIC).put(wrapped).put(iv).put(ciphertext).array();
            return Wire.JSON.createObjectNode().put("$enc", URL.encodeToString(envelope));
        } finally { Arrays.fill(secret, (byte) 0); }
    }
}
