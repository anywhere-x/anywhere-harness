package com.anywhere.code.harness;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.ProtocolException;
import java.net.URI;
import java.security.GeneralSecurityException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import static com.anywhere.code.harness.Wire.*;

/** Remote client for one verified product connection. The product authorizes its own users. */
public final class AnywhereClient {
    private final EngineHttp http;
    private final ProductAuth auth;
    private final ObjectNode identity;

    /** Probe the product using its PKCS#8 PEM. This never registers a new product or replaces a key. */
    public static AnywhereClient connect(URI endpoint, String productId, String privateKeyPem)
            throws GeneralSecurityException, IOException, InterruptedException {
        return new AnywhereClient(new EngineHttp(endpoint), new ProductAuth(productId, privateKeyPem), productId);
    }

    private AnywhereClient(EngineHttp http, ProductAuth auth, String productId) throws IOException, InterruptedException {
        this.http = http;
        this.auth = auth;
        String nonce = ProductAuth.nonce();
        identity = http.json("/v1/product-identity", auth.probe(nonce), null);
        expect(identity, "product_id", productId);
        expect(identity, "probe_nonce", nonce);
        identity.remove("probe_nonce");
        text(identity, "engine_api_version");
        for (String name : List.of("product_auth_version", "product_key_version", "product_revision")) {
            String version = text(identity, name);
            if (!version.matches("[1-9][0-9]{0,18}") || (version.length() == 19 && version.compareTo("9223372036854775807") > 0)) {
                throw new ProtocolException("Invalid " + name);
            }
        }
        for (String name : List.of("supported_transports", "features")) {
            if (!identity.path(name).isArray()) throw new ProtocolException("Invalid " + name);
            for (JsonNode item : identity.path(name)) {
                if (!item.isTextual() || item.textValue().isBlank()) throw new ProtocolException("Invalid " + name);
            }
        }
    }

    public ObjectNode identity() { return identity.deepCopy(); }

    /** Seal one sensitive field with the selected engine's current transport key. */
    public ObjectNode sealValue(String value) throws IOException, InterruptedException, GeneralSecurityException {
        ObjectNode discovery = http.json("/v1/transport-key", null, null);
        expect(discovery, "engine_api_version", text(identity, "engine_api_version"));
        return ProductAuth.seal(value, discovery);
    }

    private String token() throws IOException {
        return auth.business(text(identity, "product_auth_version"), text(identity, "product_key_version"));
    }

    private ObjectNode post(String path, ObjectNode body) throws IOException, InterruptedException {
        return http.json(path, token(), body);
    }

    private static ObjectNode target(String sessionId, String agentId) {
        var body = JSON.createObjectNode().put("session_id", required(sessionId, "sessionId"));
        if (agentId != null) body.put("agent_id", required(agentId, "agentId"));
        return body;
    }

    private static ObjectNode receipt(ObjectNode result, String requestId, String status) throws ProtocolException {
        expect(result, "request_id", requestId);
        expect(result, "status", status);
        return result;
    }

    private ObjectNode create(String path, ObjectNode request) throws IOException, InterruptedException {
        String requestId = text(request, "request_id");
        var result = receipt(post(path, request), requestId, "created");
        text(result, "session_id");
        text(result, "main_agent_id");
        return result;
    }

    public ObjectNode createSession(String requestId) throws IOException, InterruptedException {
        return createSession(JSON.createObjectNode().put("request_id", required(requestId, "requestId")));
    }

    /** Supports main_agent_id, metadata and background_messages. */
    public ObjectNode createSession(ObjectNode request) throws IOException, InterruptedException {
        return create("/sessions/create", request);
    }

    /** Caller persists request_id before sending. Never blindly replay a lost receipt. */
    public ObjectNode submitSessionInput(ObjectNode request) throws IOException, InterruptedException {
        String requestId = text(request, "request_id");
        text(request, "session_id");
        if (request.has("config") && request.has("config_patch")) {
            throw new IllegalArgumentException("config and config_patch are mutually exclusive");
        }
        return receipt(post("/sessions/inputs/submit", request), requestId, "accepted");
    }

    public ObjectNode readSessionInput(String sessionId, String requestId) throws IOException, InterruptedException {
        var result = post("/sessions/inputs/read", target(sessionId, null).put("request_id", required(requestId, "requestId")));
        expect(result, "request_id", requestId);
        if (!Set.of("queued", "read", "rejected", "unknown").contains(text(result, "status"))) {
            throw new ProtocolException("Invalid input status");
        }
        if (result.path("status").asText().equals("rejected")) text(result, "error_code");
        return result;
    }

    public ObjectNode withdrawSessionInput(String sessionId, String requestId, long arrival) throws IOException, InterruptedException {
        if (arrival <= 0) throw new IllegalArgumentException("Expected positive arrival");
        var result = post("/sessions/inputs/withdraw", target(sessionId, null)
                .put("input_request_id", required(requestId, "requestId")).put("expected_arrival", arrival));
        expect(result, "input_request_id", requestId);
        expect(result, "status", "withdrawn");
        return result;
    }

    public ObjectNode stopSessionRun(String sessionId, String runId) throws IOException, InterruptedException {
        var result = post("/sessions/stop", target(sessionId, null).put("run_id", required(runId, "runId")));
        expect(result, "run_id", runId);
        if (!Set.of("accepted", "not_active").contains(text(result, "status"))) throw new ProtocolException("Invalid stop receipt");
        return result;
    }

    public ObjectNode respondToSessionBlock(ObjectNode request) throws IOException, InterruptedException {
        String blockId = text(request, "block_id");
        text(request, "session_id");
        var result = post("/sessions/blocks/respond", request);
        expect(result, "block_id", blockId);
        expect(result, "status", "recorded");
        return result;
    }

    private static ObjectNode ids(List<String> sessions, int max) {
        if (sessions.isEmpty() || sessions.size() > max) throw new IllegalArgumentException("Invalid batch size");
        var body = JSON.createObjectNode();
        var array = body.putArray("session_ids");
        sessions.forEach(id -> array.add(required(id, "sessionId")));
        return body;
    }

    public ObjectNode readSessionStatuses(List<String> sessions) throws IOException, InterruptedException {
        ObjectNode response = post("/sessions/status/read", ids(sessions, 200));
        var remaining = new HashSet<>(sessions);
        if (!response.path("items").isArray()) throw new ProtocolException("Invalid session status response");
        for (var item : response.path("items")) {
            if (!remaining.remove(text(item, "session_id")) || !Set.of("ok", "not_found").contains(text(item, "result"))) {
                throw new ProtocolException("Unexpected session status");
            }
        }
        if (!remaining.isEmpty()) throw new ProtocolException("Incomplete session status response");
        return response;
    }

    public ObjectNode searchSessions(List<String> sessions, String query) throws IOException, InterruptedException {
        var allowed = new HashSet<>(sessions);
        required(query, "query");
        if (allowed.size() != sessions.size() || query.codePointCount(0, query.length()) > 128) {
            throw new IllegalArgumentException("Invalid session search");
        }
        var response = post("/sessions/search", ids(sessions, 32).put("query", query));
        if (!response.path("hits").isArray()) throw new ProtocolException("Invalid search response");
        for (var hit : response.path("hits")) {
            if (!allowed.contains(text(hit, "session_id"))) throw new ProtocolException("Unexpected search target");
        }
        return response;
    }

    public ObjectNode readSessionSubagents(String sessionId, String after, int limit) throws IOException, InterruptedException {
        if (limit < 1 || limit > 100) throw new IllegalArgumentException("Invalid page size");
        var body = target(sessionId, null).put("limit", limit);
        if (after != null) body.put("after", required(after, "after"));
        return post("/sessions/subagents/read", body);
    }

    public ObjectNode stopSubagent(String sessionId, String agentId) throws IOException, InterruptedException {
        var result = post("/v1/sessions/subagents/stop", target(sessionId, required(agentId, "agentId")));
        expect(result, "agent_id", agentId);
        expect(result, "status", "stopping");
        return result;
    }

    public ObjectNode readHookDiagnostics(String sessionId, String agentId) throws IOException, InterruptedException {
        var result = post("/sessions/hooks/diagnostics/read", target(sessionId, required(agentId, "agentId")));
        expect(result, "session_id", sessionId);
        expect(result, "agent_id", agentId);
        return result;
    }

    public ObjectNode readSessionTimeline(String sessionId, String agentId, int limit, int expandRecent)
            throws IOException, InterruptedException {
        if (limit < 1 || limit > 100 || expandRecent < 0 || expandRecent > 100) throw new IllegalArgumentException("Invalid page size");
        var page = post("/sessions/timeline/read", target(sessionId, agentId).put("limit", limit).put("expand_recent", expandRecent));
        JsonNode snapshot = page.path("snapshot");
        expect(snapshot, "session_id", sessionId);
        if (agentId != null) expect(snapshot, "agent_id", agentId);
        text(page, "observation_cursor");
        if (!page.path("items").isArray() || !page.has("before")) throw new ProtocolException("Invalid opening");
        return page;
    }

    public ObjectNode readHistory(String sessionId, String agentId, String before, int limit) throws IOException, InterruptedException {
        if (limit < 1 || limit > 100) throw new IllegalArgumentException("Invalid page size");
        return post("/sessions/timeline/read", target(sessionId, agentId).put("before", required(before, "before")).put("limit", limit));
    }

    public ObjectNode readRun(String sessionId, String agentId, String runId) throws IOException, InterruptedException {
        var detail = post("/sessions/timeline/read", target(sessionId, agentId).put("run_id", required(runId, "runId")));
        expect(detail.path("run"), "run_id", runId);
        if (agentId != null) expect(detail.path("run"), "agent_id", agentId);
        return detail;
    }

    public SessionStream streamSessionUpdates(String sessionId, String agentId, String cursor) throws IOException, InterruptedException {
        var body = target(sessionId, agentId).put("observation_cursor", required(cursor, "cursor"));
        return http.subscribe(token(), body, cursor);
    }

    public ObjectNode forkSession(String sessionId, String checkpointId, String requestId) throws IOException, InterruptedException {
        return create("/sessions/fork", target(sessionId, null).put("checkpoint_id", required(checkpointId, "checkpointId"))
                .put("request_id", required(requestId, "requestId")));
    }

    private ObjectNode lifecycle(String path, String expected, ObjectNode body, String requestId) throws IOException, InterruptedException {
        String sessionId = text(body, "session_id");
        var result = receipt(post(path, body.put("request_id", required(requestId, "requestId"))), requestId, expected);
        expect(result, "session_id", sessionId);
        return result;
    }

    public ObjectNode rewindSession(String sessionId, String checkpointId, String requestId) throws IOException, InterruptedException {
        return lifecycle("/sessions/rewind", "rewound", target(sessionId, null)
                .put("checkpoint_id", required(checkpointId, "checkpointId")), requestId);
    }

    public ObjectNode archiveSession(String sessionId, String requestId, boolean closeActive) throws IOException, InterruptedException {
        return lifecycle("/sessions/archive", "archived", target(sessionId, null).put("close_active", closeActive), requestId);
    }

    public ObjectNode restoreSession(String sessionId, String requestId) throws IOException, InterruptedException {
        return lifecycle("/sessions/restore", "restored", target(sessionId, null), requestId);
    }

    public ObjectNode deleteSession(String sessionId, String requestId) throws IOException, InterruptedException {
        return lifecycle("/sessions/delete", "deleted", target(sessionId, null), requestId);
    }
}
