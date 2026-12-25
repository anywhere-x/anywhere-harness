/* @scenario sdk-client@e18b1fd8aadd7c70 */
import { test, describe } from "node:test";
import assert from "node:assert/strict";

import { SseParser, connectProcessLog, connectSessionUpdates } from "../dist/stream.js";
import { Http, bearerAuth } from "../dist/http.js";

function frame(id: string, event: string, data: unknown): string {
  return `id: ${id}\nevent: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
}

function eventOnly(event: string, data: unknown): string {
  return `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
}

function sseResponse(body: string): Response {
  return new Response(body, { status: 200, headers: { "Content-Type": "text/event-stream" } });
}

// @scenario historical-process-logs-and-device-errors@3c325b2678227651
// @proves BP-12 DO-13
test("process log SSE preserves declared byte gaps, file snapshot coordinates and unavailable errors", async () => {
  for (const chunk of [{ data: "tail", base_offset: 100, next_offset: 104 },
                       { data: "HEAD", base_offset: 0, next_offset: 4, mode: "file_snapshot" }]) {
    const http = new Http({ baseUrl: "http://fixture.invalid", auth: bearerAuth("fixture"),
      fetch: (async () => sseResponse(eventOnly("log", chunk) +
        eventOnly("error", { code: "PROCESS_LOG_UNAVAILABLE", detail: "Open a new observation with offset=0." }))) as typeof fetch });
    const connection = await connectProcessLog(http, "s", "m", "p", 0);
    const events: unknown[] = [];
    try { for await (const event of connection.events) events.push(event); }
    finally { await connection.close(); }
    assert.deepEqual(events, [{ type: "log", ...chunk }, { type: "error", code: "PROCESS_LOG_UNAVAILABLE", detail: "Open a new observation with offset=0." }]);
  }
});

// @proves SV-13 TL-04
test("MCP call title survives the preview snapshot and streaming argument updates", async () => {
  const item = { item_id: "live:tool_call:call", agent_id: "m", kind: "tool_call", run_id: "r1", step: 1,
    started_at: 10, call_id: "call", name: "fixture.search", index: 0, arguments: "{", title: "Query @catalog {filter}" };
  const updated = { ...item, arguments: '{"query":"fixture"}' };
  const http = new Http({ baseUrl: "http://fixture.invalid", auth: bearerAuth("fixture"),
    fetch: async () => sseResponse(
      eventOnly("live_snapshot", { items: [item] }) + eventOnly("live", updated),
    ) });
  const connection = await connectSessionUpdates(http, "/sessions/updates/subscribe", "s", "opening", undefined, "m");
  try {
    const received = [];
    for await (const event of connection.events) received.push(event);
    assert.deepEqual(received, [
      { event: "live_snapshot", data: { items: [item] } },
      { event: "live", data: updated },
    ]);
  } finally {
    await connection.close();
  }
});

describe("SseParser frame parsing", () => {
  test("a complete frame yields an event and records lastEventId", () => {
    const parser = new SseParser((event, data) => {
      if (event === "docs") return { type: "docs", data: JSON.parse(data) };
      return null;
    });
    const events = parser.feed(frame("7", "docs", { agent_id: "m", rev: 12 }));
    assert.equal(events.length, 1);
    assert.equal(events[0].type, "docs");
    if (events[0].type === "docs") assert.equal(events[0].data.rev, 12);
    assert.equal(parser.lastId, "7");
  });

  test("chunks arriving separately still assemble a complete frame (across a chunk boundary)", () => {
    const parser = new SseParser((event, data) => {
      if (event === "docs") return { type: "docs", data: JSON.parse(data) };
      return null;
    });
    const whole = frame("3", "docs", { agent_id: "m", rev: 5 });
    const mid = Math.floor(whole.length / 2);
    assert.equal(parser.feed(whole.slice(0, mid)).length, 0, "a half frame yields no event");
    const events = parser.feed(whole.slice(mid));
    assert.equal(events.length, 1);
    assert.equal(parser.lastId, "3");
  });

  test("a bad JSON frame is dropped without blowing up (MB-02: events may be lost)", () => {
    const parser = new SseParser((event, data) => {
      if (event !== "live" && event !== "docs") return null;
      try {
        return { type: event, data: JSON.parse(data) };
      } catch {
        return null;
      }
    });
    const events = parser.feed("id: 1\nevent: docs\ndata: {not JSON}\n\n");
    assert.equal(events.length, 0);
    // The next frame parses as usual
    const next = parser.feed(frame("2", "docs", { agent_id: "m", rev: 1 }));
    assert.equal(next.length, 1);
  });

  test("\\r\\n line endings parse the same way", () => {
    const parser = new SseParser((event, data) => {
      if (event === "docs") return { type: "docs", data: JSON.parse(data) };
      return null;
    });
    const events = parser.feed('id: 9\r\nevent: docs\r\ndata: {"agent_id":"m","rev":2}\r\n\r\n');
    assert.equal(events.length, 1);
    assert.equal(parser.lastId, "9");
  });
});
