/* @proves SV-03
 * @scenario stream-control-recovery-boundaries@8a89287f804cffc1
 * @scenario sdk-client@e18b1fd8aadd7c70
 */
import test from "node:test";
import assert from "node:assert/strict";
import { SseParser, connectSessionUpdates, MAX_SSE_FRAME_BYTES } from "../dist/stream.js";
import { Http, noAuth } from "../dist/http.js";
import { ProtocolError } from "../dist/errors.js";

const frame = (event: string, data: unknown, id?: string) =>
  `${id === undefined ? "" : `id: ${id}\n`}event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;

function http(body: string) {
  return new Http({
    baseUrl: "http://fixture",
    auth: noAuth(),
    fetch: async () => new Response(body, { headers: { "Content-Type": "text/event-stream" } }),
  });
}

test("SSE accepts BOM, comments, all line endings and multiline data at every CR/LF boundary", () => {
  const text = '\uFEFF: comment\r\nid: opaque\revent: docs\r\ndata: {"agent_id":\rdata: "a", "rev": 1}\r\n\r\n';
  for (let split = 0; split <= text.length; split++) {
    const parser = new SseParser((event, data) => ({ event, data: JSON.parse(data) }));
    const events = [...parser.feed(text.slice(0, split)), ...parser.feed(text.slice(split))];
    assert.deepEqual(events, [{ event: "docs", data: { agent_id: "a", rev: 1 } }], `split ${split}`);
    assert.equal(parser.lastId, "opaque");
  }
  const parser = new SseParser((_event, data) => data);
  assert.deepEqual(parser.feed("data:  leading\ndata: trailing  \n\n"), [" leading\ntrailing  "]);
});

test("a CR-only stream dispatches its final frame at EOF", async () => {
  const connection = await connectSessionUpdates(
    http('id: cr-frame\revent: update\rdata: {"upsert_items":[]}\r\r'),
    "/sessions/updates/subscribe", "s", "opening", undefined, "a",
  );
  const seen: unknown[] = [];
  for await (const event of connection.events) seen.push(event);
  assert.deepEqual(seen, [{ event: "update", data: { upsert_items: [] }, id: "cr-frame", eventId: "cr-frame" }]);
});

test("frame limits count UTF-8 bytes including bounded unfinished frames", () => {
  const parser = new SseParser((_event, data) => data);
  const prefix = "data: ";
  const valid = "x".repeat(MAX_SSE_FRAME_BYTES - prefix.length - 2);
  assert.equal(parser.feed(prefix + valid + "\n\n")[0].length, valid.length);
  assert.throws(() => new SseParser(() => null).feed(prefix + "界".repeat(Math.ceil(MAX_SSE_FRAME_BYTES / 3))), ProtocolError);
  const unfinished = new SseParser(() => null);
  unfinished.feed("data: " + "x".repeat(MAX_SSE_FRAME_BYTES - 6));
  assert.throws(() => unfinished.feed("x"), ProtocolError);
  const crlf = new SseParser((_event, data) => data);
  const exact = prefix + "x".repeat(MAX_SSE_FRAME_BYTES - prefix.length - 4) + "\r\n\r\n";
  assert.equal(crlf.feed(exact).length, 1);
  const over = new SseParser((_event, data) => data);
  assert.equal(over.feed(prefix + valid.slice(0, -1) + "\r\n\r").length, 0);
  assert.throws(() => over.feed("\n"), ProtocolError);
});

test("acknowledging a session preview leaves the applied commit cursor in place", async () => {
  const response = http(frame("update", { upsert_items: [] }, "one")
    + frame("live_snapshot", { items: [] })
    + frame("update", { upsert_items: [] }, "three"));
  const connection = await connectSessionUpdates(response, "/sessions/updates/subscribe", "s", "opening", undefined, "a");
  try {
    const first = await connection.events.next();
    if (first.done) assert.fail("Expected the first update");
    assert.equal(first.value.id, "one");
    assert.equal(connection.lastEventId(), "");
    connection.acknowledge(first.value);
    assert.equal(connection.lastEventId(), "one");
    const second = await connection.events.next();
    if (second.done) assert.fail("Expected the preview snapshot");
    assert.equal(second.value.id, undefined);
    connection.acknowledge(second.value);
    assert.equal(connection.lastEventId(), "one");
    const third = await connection.events.next();
    if (third.done) assert.fail("Expected the buffered update");
    assert.equal(connection.lastEventId(), "one");
    connection.acknowledge(third.value);
    assert.equal(connection.lastEventId(), "three");
  } finally { await connection.events.return(undefined); await connection.close(); }
});

test("invalid frames never advance the cursor or deliver a subsequent buffered update", async () => {
  for (const invalid of [
    frame("update", { upsert_items: [] }),
    frame("live_remove", { item_ids: [] }, "preview-must-not-carry-id"),
    frame("unknown", {}),
    "id: invalid-json\nevent: update\ndata: {bad json}\n\n",
  ]) {
    const body = frame("update", { upsert_items: [] }, "good")
      + invalid + frame("update", { upsert_items: [] }, "must-not-skip");
    const connection = await connectSessionUpdates(http(body), "/sessions/updates/subscribe", "s", "opening", undefined, "a");
    try {
      const first = await connection.events.next();
      if (first.done) assert.fail("Expected first committed update");
      connection.acknowledge(first.value);
      await assert.rejects(connection.events.next(), ProtocolError);
      assert.equal(connection.lastEventId(), "good");
      assert.equal((await connection.events.next()).done, true);
    } finally {
      await connection.close();
    }
  }
});
