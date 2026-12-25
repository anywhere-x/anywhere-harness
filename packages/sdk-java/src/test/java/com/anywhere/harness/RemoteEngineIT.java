package com.anywhere.code.harness;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

/** Explicit integration fixture only: isolated loopback engine and one-run-basic Mock. */
class RemoteEngineIT {
    private static String id() { return UUID.randomUUID().toString(); }

    private static URI loopback(String variable) {
        var uri = URI.create(Wire.required(System.getenv(variable), variable));
        if (!"127.0.0.1".equals(uri.getHost()) || uri.getPort() < 1) throw new IllegalArgumentException(variable);
        return uri;
    }

    @Test @Timeout(60) void remoteSessionRoundTrip() throws Exception {
        URI endpoint = loopback("HARNESS_JAVA_TEST_ENGINE");
        URI mock = loopback("HARNESS_JAVA_TEST_MODEL");
        var registration = new EngineHttp(endpoint).json("/v1/products", null,
                Wire.JSON.createObjectNode().put("name", "java-sdk-test").put("product_id", id()));
        var client = AnywhereClient.connect(endpoint, Wire.text(registration, "product_id"), Wire.text(registration, "private_key_pem"));
        String createId = id();
        var session = client.createSession(createId);
        assertEquals(session, client.createSession(createId));
        String sid = Wire.text(session, "session_id"), aid = Wire.text(session, "main_agent_id");
        var opening = client.readSessionTimeline(sid, aid, 20, 1);
        String cursor = Wire.text(opening, "observation_cursor");
        var config = Wire.JSON.createObjectNode();
        var agent = config.putObject("agent");
        agent.putObject("model_policy").put("model_id", "chat");
        agent.putArray("tools");
        config.putObject("permission").put("preset", "readonly");
        var model = config.putArray("models").addObject().put("id", "chat").put("name", "fixture")
                .put("provider", "openai-responses").put("base_url", mock.toString());
        model.putObject("extra_headers").put("x-mock-scenario", "one-run-basic");
        model.set("api_key", client.sealValue(id()));
        ObjectNode run = null;
        for (int turn = 0; turn < 2; turn++) {
            var request = Wire.JSON.createObjectNode().put("session_id", sid).put("request_id", id());
            request.putObject("input").put("kind", "message").put("text", "Hello " + turn);
            if (turn == 0) request.set("config", config);
            try (var stream = client.streamSessionUpdates(sid, aid, cursor)) {
                assertEquals("live_snapshot", stream.next().event());
                var accepted = client.submitSessionInput(request);
                String runId = null;
                boolean done = false;
                while (!done) {
                    var frame = stream.next();
                    assertNotNull(frame);
                    for (JsonNode item : frame.data().path("upsert_items")) {
                        if (item.path("kind").asText().equals("input") && item.path("request_id").equals(request.get("request_id"))) {
                            runId = Wire.text(item, "run_id");
                        }
                    }
                    for (JsonNode item : frame.data().path("upsert_items")) {
                        if (item.path("kind").asText().equals("run") && item.path("run_id").asText().equals(runId)
                                && item.hasNonNull("outcome")) {
                            assertEquals("completed", item.path("outcome").asText());
                            done = true;
                        }
                    }
                    stream.acknowledge(frame);
                }
                cursor = stream.cursor();
                assertEquals("read", client.readSessionInput(sid, Wire.text(accepted, "request_id")).path("status").asText());
                var detail = client.readRun(sid, aid, runId);
                run = (ObjectNode) detail.path("run");
                assertTrue(detail.path("items").findValuesAsText("text").contains("Hello, how can I help you?"));
            }
        }
        assertNotNull(run);
        assertEquals("active", client.readSessionStatuses(List.of(sid)).at("/items/0/lifecycle").asText());
        assertTrue(client.readSessionSubagents(sid, null, 10).path("items").isArray());
        assertTrue(client.readHookDiagnostics(sid, aid).path("hook_diagnostics").isArray());
        var page = client.readSessionTimeline(sid, aid, 1, 1);
        assertFalse(client.readHistory(sid, aid, Wire.text(page, "before"), 1).path("items").isEmpty());
        assertFalse(client.searchSessions(List.of(sid), "Hello").path("hits").isEmpty());
        assertEquals("not_active", client.stopSessionRun(sid, Wire.text(run, "run_id")).path("status").asText());
        var fork = client.forkSession(sid, Wire.text(run, "fork_checkpoint_id"), id());
        assertNotEquals(sid, Wire.text(fork, "session_id"));
        client.rewindSession(sid, Wire.text(run, "rewind_checkpoint_id"), id());
        client.archiveSession(sid, id(), false);
        assertEquals("archived", client.readSessionStatuses(List.of(sid)).at("/items/0/lifecycle").asText());
        client.restoreSession(sid, id());
    }
}
