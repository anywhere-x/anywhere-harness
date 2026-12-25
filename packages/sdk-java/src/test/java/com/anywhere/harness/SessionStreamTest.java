package com.anywhere.code.harness;

import org.junit.jupiter.api.Test;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import static org.junit.jupiter.api.Assertions.*;

class SessionStreamTest {
    private static SessionStream stream(String text) {
        return new SessionStream(new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)), "opening");
    }

    @Test void onlyConsumedUpdatesAdvanceTheCursor() throws Exception {
        try (var s = stream("\ufeff: ping\r\nevent: live_snapshot\r\ndata: {}\r\n\r\n"
                + "id: cursor-2\nevent: update\ndata: {\ndata: \"text\":\"你好\"}\n\n"
                + "event: live\ndata: {}\n\nevent: closed\ndata: {\"reason\":\"access_revoked\"}\n\n")) {
            var preview = s.next();
            assertNull(preview.id());
            var update = s.next();
            assertEquals("你好", update.data().path("text").textValue());
            assertEquals("opening", s.cursor());
            assertThrows(IllegalStateException.class, () -> s.acknowledge(preview));
            s.acknowledge(update);
            assertEquals("cursor-2", s.cursor());
            assertNull(s.next().id());
            assertEquals("access_revoked", s.next().data().path("reason").textValue());
            assertNull(s.next());
        }
    }

    @Test void resetInvalidatesCursorAndPartialFramesAreNotDelivered() throws Exception {
        try (var s = stream("event: reset\ndata: {\"reason\":\"history_changed\"}\n\n")) {
            assertEquals("reset", s.next().event());
            assertNull(s.cursor());
            assertNull(s.next());
        }
        try (var s = stream("event: update\nid: later\ndata: {}\n")) {
            assertNull(s.next());
            assertEquals("opening", s.cursor());
        }
    }

    @Test void rejectsMalformedFramesWithoutExposingData() {
        for (String body : new String[]{"event: update\ndata: {}", "event: live\nid: x\ndata: {}",
                "event: unknown\ndata: {}", "event: closed\ndata: {}", "event: live\ndata: secret-in-body"}) {
            try (var s = stream(body + "\n\n")) {
                var failure = assertThrows(IOException.class, s::next);
                assertFalse(failure.getMessage().contains("secret-in-body"));
                assertEquals("opening", s.cursor());
            } catch (IOException error) { fail(error); }
        }
    }
}
