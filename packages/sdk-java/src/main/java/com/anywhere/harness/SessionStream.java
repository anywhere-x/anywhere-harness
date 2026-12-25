package com.anywhere.code.harness;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.net.ProtocolException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Set;

/** One POST event stream. A single reader consumes frames; another thread may close the stream. */
public final class SessionStream implements Closeable {
    private static final int MAX_FRAME_BYTES = 16 * 1024 * 1024;
    private static final Set<String> EVENTS = Set.of("update", "live_snapshot", "live", "live_remove", "reset", "closed");
    private static final Set<String> REASONS = Set.of("access_revoked", "protocol_error", "storage_corrupted",
            "journal_format_unsupported", "stream_unavailable");

    public record Frame(String event, String id, ObjectNode data) {
        @Override public String toString() { return "Frame[" + event + "]"; }
    }

    private final InputStream input;
    private String cursor;
    private Frame pending;
    private boolean first = true;
    private boolean afterCR;
    private volatile boolean closed;

    SessionStream(InputStream input, String cursor) {
        this.input = new BufferedInputStream(input);
        this.cursor = cursor;
    }

    /** Last applied update id, or null when a reset requires another opening. */
    public String cursor() { return cursor; }

    /** Only acknowledge after successful downstream delivery or application. */
    public void acknowledge(Frame frame) {
        if (frame == null || frame != pending) throw new IllegalStateException("Not the current frame");
        if (frame.id() != null) cursor = frame.id();
        pending = null;
    }

    /** Blocks until a complete event arrives. EOF returns null, never a partial frame. */
    public Frame next() throws IOException {
        if (closed) return null;
        if (pending != null && pending.id() != null) throw new IllegalStateException("Acknowledge the update first");
        try {
            pending = readFrame();
            if (pending == null || pending.event().equals("closed") || pending.event().equals("reset")) {
                if (pending != null && pending.event().equals("reset")) cursor = null;
                close();
            }
            return pending;
        } catch (IOException e) {
            try { close(); } catch (IOException cleanup) { e.addSuppressed(cleanup); }
            throw e;
        }
    }

    private Frame readFrame() throws IOException {
        var line = new ByteArrayOutputStream();
        var data = new StringBuilder();
        String event = "", id = null;
        int size = 0;
        for (int c; (c = input.read()) != -1;) {
            if (afterCR) {
                afterCR = false;
                if (c == '\n') continue;
            }
            if (++size > MAX_FRAME_BYTES) throw new ProtocolException("Oversized SSE frame");
            if (c != '\r' && c != '\n') { line.write(c); continue; }
            afterCR = c == '\r';
            String field = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(line.toByteArray())).toString();
            line.reset();
            if (first && field.startsWith("\ufeff")) field = field.substring(1);
            first = false;
            if (field.isEmpty()) {
                if (!data.isEmpty()) {
                    if (!EVENTS.contains(event) || event.equals("update") != (id != null)
                            || (id != null && (id.isBlank() || id.indexOf(0) >= 0))) {
                        throw new ProtocolException("Invalid session event or cursor");
                    }
                    ObjectNode payload = Wire.parse(data.toString().getBytes(StandardCharsets.UTF_8));
                    if (event.equals("closed") && (payload.size() != 1 || !REASONS.contains(Wire.text(payload, "reason")))) {
                        throw new ProtocolException("Invalid session close reason");
                    }
                    return new Frame(event, id, payload);
                }
                size = 0;
                event = "";
                id = null;
                continue;
            }
            int colon = field.indexOf(':');
            String value = colon < 0 ? "" : field.substring(colon + 1);
            if (value.startsWith(" ")) value = value.substring(1);
            switch (colon < 0 ? field : field.substring(0, colon)) {
                case "event" -> event = value;
                case "id" -> id = value;
                case "data" -> data.append(value).append('\n');
                default -> { /* comments and unrecognized SSE fields */ }
            }
        }
        return null;
    }

    @Override public void close() throws IOException {
        closed = true;
        input.close();
    }
}
