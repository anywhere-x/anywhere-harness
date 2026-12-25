package com.anywhere.code.harness;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.net.ProtocolException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Set;

/** Fixed engine routes only. Never follow a redirect with a product credential. */
final class EngineHttp {
    private final String base;
    private final HttpClient http;

    EngineHttp(URI endpoint) {
        String host = endpoint.getHost();
        if (host == null || endpoint.getRawUserInfo() != null || endpoint.getRawQuery() != null
                || endpoint.getRawFragment() != null || !endpoint.normalize().equals(endpoint)) {
            throw new IllegalArgumentException("Invalid engine URL");
        }
        boolean loopback = Set.of("127.0.0.1", "localhost", "[::1]").contains(host);
        if (!"https".equalsIgnoreCase(endpoint.getScheme()) && !(loopback && "http".equalsIgnoreCase(endpoint.getScheme()))) {
            throw new IllegalArgumentException("Use HTTPS outside loopback");
        }
        base = endpoint.toASCIIString().replaceFirst("/+$", "");
        http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15))
                .followRedirects(HttpClient.Redirect.NEVER).build();
    }

    private HttpRequest request(String path, String token, ObjectNode body, String accept) throws IOException {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(base + path))
                .timeout(Duration.ofSeconds(30)).header("Accept", accept);
        if (token != null) builder.header("Authorization", "Bearer " + token);
        if (body != null) builder.header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(Wire.JSON.writeValueAsBytes(body)));
        return builder.build();
    }

    private static boolean media(HttpResponse<?> response, String type) {
        String header = response.headers().firstValue("Content-Type").orElse("");
        return header.split(";", 2)[0].strip().equalsIgnoreCase(type);
    }

    private static EngineException rejection(int status, byte[] body) {
        String code = "HTTP_ERROR";
        try {
            JsonNode error = Wire.parse(body).path("error");
            String candidate = error.isTextual() ? error.textValue() : error.path("code").asText("");
            if (candidate.matches("[A-Z][A-Z0-9_]{0,79}")) code = candidate;
        } catch (ProtocolException ignored) { /* A proxy error can be non-JSON. Do not echo it. */ }
        return new EngineException(status, code);
    }

    ObjectNode json(String path, String token, ObjectNode body) throws IOException, InterruptedException {
        var response = http.send(request(path, token, body, "application/json"), HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode() / 100 != 2) throw rejection(response.statusCode(), response.body());
        if (!media(response, "application/json")) throw new ProtocolException("Expected application/json");
        return Wire.parse(response.body());
    }

    SessionStream subscribe(String token, ObjectNode body, String cursor) throws IOException, InterruptedException {
        var request = request("/sessions/updates/subscribe", token, body, "text/event-stream");
        var response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
        if (response.statusCode() == 200 && media(response, "text/event-stream")) {
            return new SessionStream(response.body(), cursor);
        }
        try (InputStream input = response.body()) {
            if (response.statusCode() / 100 != 2) throw rejection(response.statusCode(), input.readNBytes(65536));
            throw new ProtocolException("Expected text/event-stream");
        }
    }
}
