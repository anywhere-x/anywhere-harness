package com.anywhere.code.harness;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ProtocolException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class AnywhereClientTest {
    private HttpServer server;
    private URI endpoint;
    private KeyPair keys;
    private String pem;
    private final AtomicInteger writes = new AtomicInteger();

    @BeforeEach void setup() throws Exception {
        var generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        keys = generator.generateKeyPair();
        pem = "-----BEGIN PRIVATE KEY-----\n" + Base64.getEncoder().encodeToString(keys.getPrivate().getEncoded())
                + "\n-----END PRIVATE KEY-----";
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/prefix/");
        server.createContext("/prefix/v1/product-identity", exchange -> {
            var claims = verify(exchange);
            var identity = Wire.JSON.createObjectNode().put("product_id", "fixture")
                    .put("probe_nonce", claims.path("nonce").asText()).put("engine_api_version", "1")
                    .put("product_auth_version", "12").put("product_key_version", "45").put("product_revision", "61");
            identity.putArray("supported_transports").add("http");
            identity.putArray("features");
            boolean probe = exchange.getRequestMethod().equals("GET") && claims.size() == 6
                    && claims.path("purpose").asText().equals("product_identity_probe")
                    && claims.path("aud").asText().equals("anywhere-engine:identity-probe");
            reply(exchange, probe ? 200 : 401, identity.toString());
        });
        server.start();
    }

    private ObjectNode verify(HttpExchange exchange) throws IOException {
        String header = exchange.getRequestHeaders().getFirst("Authorization");
        var parts = header.substring("Bearer ".length()).split("\\.");
        var decode = Base64.getUrlDecoder();
        try {
            Signature verify = Signature.getInstance("SHA256withRSA");
            verify.initVerify(keys.getPublic());
            verify.update((parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII));
            if (!verify.verify(decode.decode(parts[2]))) throw new IOException("Invalid signature");
            return Wire.parse(decode.decode(parts[1]));
        } catch (java.security.GeneralSecurityException e) { throw new IOException(e); }
    }

    private static void reply(HttpExchange exchange, int status, String json) throws IOException {
        try (exchange) {
            byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }

    @AfterEach void cleanup() { server.stop(0); }

    @Test void signsBusinessCallsWithVerifiedVersionsAndChecksReceipts() throws Exception {
        var client = AnywhereClient.connect(endpoint, "fixture", pem);
        client.identity().put("product_key_version", "1");
        server.createContext("/prefix/sessions/create", exchange -> {
            var claims = verify(exchange);
            boolean valid = claims.size() == 6 && claims.path("iss").asText().equals("fixture")
                    && claims.path("aud").asText().equals("anywhere-engine")
                    && claims.path("product_auth_version").asText().equals("12")
                    && claims.path("product_key_version").asText().equals("45");
            reply(exchange, valid ? 200 : 401, "{\"status\":\"created\",\"request_id\":\"first\",\"session_id\":\"s\",\"main_agent_id\":\"m\"}");
        });
        assertEquals("s", client.createSession("first").get("session_id").asText());
        assertThrows(ProtocolException.class, () -> client.createSession("different"));
    }

    @Test void refusesUntrustedOriginAndWrongProduct() {
        assertThrows(IllegalArgumentException.class, () -> AnywhereClient.connect(URI.create("http://engine.invalid"), "fixture", pem));
        assertThrows(IllegalArgumentException.class, () -> AnywhereClient.connect(URI.create("https://engine.invalid/?query"), "fixture", pem));
        assertThrows(ProtocolException.class, () -> AnywhereClient.connect(endpoint, "other", pem));
    }

    @Test void noReplayAndNoSensitiveResponseTextInErrors() throws Exception {
        server.createContext("/prefix/sessions/inputs/submit", exchange -> {
            writes.incrementAndGet();
            reply(exchange, 400, "{\"error\":{\"code\":\"INVALID_CONFIG\",\"message\":\"sensitive detail\"}}");
        });
        var client = AnywhereClient.connect(endpoint, "fixture", pem);
        var request = Wire.JSON.createObjectNode().put("request_id", "first").put("session_id", "s");
        request.putObject("input").put("kind", "message").put("text", "test");
        var error = assertThrows(EngineException.class, () -> client.submitSessionInput(request));
        assertEquals(400, error.status());
        assertEquals("INVALID_CONFIG", error.code());
        assertFalse(error.toString().contains("sensitive detail"));
        request.putObject("config");
        request.putObject("config_patch");
        assertThrows(IllegalArgumentException.class, () -> client.submitSessionInput(request));
        assertEquals(1, writes.get());
    }

    @Test void rejectsRedirectsAndMismatchedTransportKey() throws Exception {
        var client = AnywhereClient.connect(endpoint, "fixture", pem);
        server.createContext("/prefix/sessions/create", exchange -> {
            exchange.getResponseHeaders().set("Location", "/prefix/v1/product-identity");
            reply(exchange, 307, "{}");
        });
        assertEquals(307, assertThrows(EngineException.class, () -> client.createSession("create")).status());
        server.createContext("/prefix/v1/transport-key", exchange -> {
            var key = "-----BEGIN PUBLIC KEY-----\n" + Base64.getEncoder().encodeToString(keys.getPublic().getEncoded())
                    + "\n-----END PUBLIC KEY-----";
            reply(exchange, 200, Wire.JSON.createObjectNode().put("engine_api_version", "1")
                    .put("public_key_pem", key).put("algorithm", "rsa-oaep-sha256+aes-256-gcm")
                    .put("transport_key_revision", "sha256-spki-der:" + "0".repeat(64)).toString());
        });
        assertThrows(ProtocolException.class, () -> client.sealValue("fixture"));
    }
}
