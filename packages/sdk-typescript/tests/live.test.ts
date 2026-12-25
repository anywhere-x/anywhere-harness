/* Tests of the live document applier (the live view protocol of SV-03):
 * the four operations, version-number deduplication, offset validation, the trimming rule, and malformed input never throwing.
 * @scenario sdk-client@e18b1fd8aadd7c70
 */
import { test, describe } from "node:test";
import assert from "node:assert/strict";

import { applyLiveOp, emptyLiveDocument, TOOL_OUTPUT_TAIL } from "../dist/live.js";
import type {
  LiveDocument,
  LiveEvent,
  LiveItem,
  LiveTextItem,
  LiveToolOutputItem,
} from "../dist/types.js";

const TEXT_KEY = "live:r1:1:text";

/** A model fragment entry (`text`; passing `kind: "thinking"` makes it a thinking entry, which has the same shape). */
function textItem(overrides: Record<string, unknown> = {}): LiveItem {
  return {
    key: TEXT_KEY,
    run_id: "r1",
    step: 1,
    kind: "text",
    started_at: 100,
    attempt: 1,
    text: "",
    stats: null,
    ended_at: null,
    ...overrides,
  } as unknown as LiveItem;
}

function outputItem(overrides: Partial<LiveToolOutputItem> = {}): LiveItem {
  return {
    key: "live:tool_output:c1",
    run_id: "r1",
    step: 1,
    kind: "tool_output",
    started_at: 100,
    call_id: "c1",
    text: "",
    dropped: 0,
    ...overrides,
  };
}

/** Apply a series of operations and return the final document; any step that errors fails the test. */
function run(doc: LiveDocument, events: LiveEvent[]): LiveDocument {
  let current = doc;
  for (const event of events) {
    const result = applyLiveOp(current, event);
    assert.equal(result.error, undefined, `unexpected error: ${JSON.stringify(event)}`);
    assert.equal(result.applied, true, `the operation should apply: ${JSON.stringify(event)}`);
    current = result.doc;
  }
  return current;
}

// @scenario live-unicode-tail-parity@ff8ae18dd2d61168
// @proves SV-13 N-13
describe("Unicode code point offsets and tails", () => {
  for (const kind of ["text", "thinking", "tool_call", "tool_output"]) {
    for (const fragments of [["中", "文", "尾"], ["😀", "a", "🚀"], ["a中😀é", "e\u0301🚀", "尾"]]) {
      test(`${kind}: consecutive Unicode appends ${fragments.join("/")}`, () => {
        const field = kind === "tool_call" ? "arguments" : "text";
        let doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: textItem({ kind, [field]: "", dropped: 0 }) }]);
        let absolute = 0;
        for (const [index, text] of fragments.entries()) {
          const event: LiveEvent = { rev: index + 2, op: "append", key: TEXT_KEY, field, offset: absolute, text };
          const original = structuredClone(event);
          doc = run(doc, [event]);
          assert.deepEqual(event, original, "producer offsets pass through unchanged");
          absolute += Array.from(text).length;
        }
        assert.equal((doc.items[TEXT_KEY] as unknown as Record<string, unknown>)[field], fragments.join(""));
        const duplicate = applyLiveOp(doc, {
          rev: doc.rev + 1, op: "append", key: TEXT_KEY, field,
          offset: Array.from(fragments[0]).length, text: fragments[1],
        });
        assert.equal(duplicate.error, undefined);
        assert.equal(duplicate.applied, false);
        assert.equal(duplicate.doc, doc);
        assert.equal(applyLiveOp(doc, {
          rev: doc.rev + 1, op: "append", key: TEXT_KEY, field, offset: absolute + 1, text: "x",
        }).error, "offset_mismatch");
      });
    }
  }

  for (const seed of ["中", "😀", "a中😀é🚀"]) {
    test(`put and append preserve complete code points at 65536: ${seed}`, () => {
      const points = Array.from(seed.repeat(TOOL_OUTPUT_TAIL + 1));
      for (const count of [TOOL_OUTPUT_TAIL - 1, TOOL_OUTPUT_TAIL, TOOL_OUTPUT_TAIL + 1]) {
        const text = points.slice(0, count).join("");
        let doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: outputItem({ text, dropped: 7 }) }]);
        let expected = Array.from(text);
        let absolute = 7 + count;
        const key = "live:tool_output:c1";
        const check = () => {
          const item = doc.items[key] as LiveToolOutputItem;
          assert.equal(item.text, expected.slice(-TOOL_OUTPUT_TAIL).join(""));
          assert.equal(Array.from(item.text).length, Math.min(expected.length, TOOL_OUTPUT_TAIL));
          assert.equal(item.text.isWellFormed(), true);
          assert.equal(item.dropped, absolute - Math.min(expected.length, TOOL_OUTPUT_TAIL));
        };
        check();
        for (const text of ["😀", "a", "尾🚀", ""]) {
          doc = run(doc, [{ rev: doc.rev + 1, op: "append", key, field: "text", offset: absolute, text }]);
          expected.push(...Array.from(text));
          absolute += Array.from(text).length;
          check();
        }
      }
    });
  }

  test("duplicate comparison spans dropped and retained Unicode code points", () => {
    const key = "live:tool_output:c1";
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: outputItem({ text: "😀中🚀a", dropped: 10 }) }]);
    for (const [offset, text] of [[8, "xx😀中"], [10, "😀中"], [11, "中🚀"], [8, "😀🚀"]] as const) {
      const result = applyLiveOp(doc, { rev: 2, op: "append", key, field: "text", offset, text });
      assert.equal(result.error, undefined);
      assert.equal(result.applied, false);
      assert.equal(result.doc, doc);
    }
    for (const [offset, text] of [[11, "🚀中"], [13, "a尾"], [15, "尾"]] as const) {
      assert.equal(applyLiveOp(doc, { rev: 2, op: "append", key, field: "text", offset, text }).error, "offset_mismatch");
    }
  });
});

describe("emptyLiveDocument", () => {
  test("starts at 0 with no entries", () => {
    assert.deepEqual(emptyLiveDocument(), { rev: 0, items: {} });
  });
});

describe("put", () => {
  test("creates an entry and advances the version number without mutating the input", () => {
    const doc = emptyLiveDocument();
    const result = applyLiveOp(doc, { rev: 1, op: "put", item: textItem() });
    assert.equal(result.applied, true);
    assert.equal(result.doc.rev, 1);
    assert.deepEqual(result.doc.items[TEXT_KEY], textItem());
    assert.deepEqual(doc, emptyLiveDocument(), "the input document must not be mutated");
    assert.notEqual(result.doc, doc);
  });

  test("replaces the entry whole (not a merge)", () => {
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: textItem({ text: "old" }) }]);
    const replaced = run(doc, [{ rev: 2, op: "put", item: textItem({ text: "new", attempt: 2 }) }]);
    assert.equal(replaced.items[TEXT_KEY]?.kind, "text");
    const item = replaced.items[TEXT_KEY] as LiveTextItem;
    assert.equal(item.text, "new");
    assert.equal(item.attempt, 2);
  });

  test("an unknown kind is stored as usual", () => {
    const item = {
      key: "live:r1:1:mystery",
      run_id: "r1",
      step: 1,
      kind: "mystery",
      started_at: 100,
      whatever: 1,
    } as unknown as LiveItem;
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item }]);
    assert.equal(doc.items["live:r1:1:mystery"]?.kind, "mystery");
  });

  test("a missing identity field is never applied and leaves the document unchanged", () => {
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: textItem() }]);
    const broken: unknown[] = [
      { rev: 9, op: "put", item: { kind: "text" } }, // missing key
      { rev: 9, op: "put", item: { key: "", run_id: "r1", step: 1, kind: "text", started_at: 1 } },
      { rev: 9, op: "put", item: { key: "k", run_id: "r1", step: 1, started_at: 1 } }, // missing kind
      { rev: 9, op: "put", item: { key: "k", step: 1, kind: "text", started_at: 1 } }, // missing run_id
      { rev: 9, op: "put", item: { key: "k", run_id: "r1", kind: "text", started_at: 1 } }, // missing step
      { rev: 9, op: "put", item: { key: "k", run_id: "r1", step: 1, kind: "text" } }, // missing started_at
      { rev: 9, op: "put" }, // missing item
      { rev: 9, op: "put", item: "not an object" },
    ];
    for (const event of broken) {
      const result = applyLiveOp(doc, event as never);
      assert.equal(result.applied, false, JSON.stringify(event));
      assert.equal(result.error, undefined, JSON.stringify(event));
      assert.equal(result.doc, doc, "when not applied the original document is handed back");
    }
  });
});

describe("append", () => {
  test("appends text fragment by fragment, with offset growing by absolute length", () => {
    const doc = run(emptyLiveDocument(), [
      { rev: 1, op: "put", item: textItem() },
      { rev: 2, op: "append", key: TEXT_KEY, field: "text", offset: 0, text: "he" },
      { rev: 3, op: "append", key: TEXT_KEY, field: "text", offset: 2, text: "llo" },
    ]);
    assert.equal((doc.items[TEXT_KEY] as LiveTextItem).text, "hello");
    assert.equal(doc.rev, 3);
  });

  test("when stats is present it replaces the entry's stats whole", () => {
    const first = { first_token_ms: 80, output_tokens: 1, tokens_per_s: null, estimated: true } as const;
    const second = { first_token_ms: 80, output_tokens: 9, tokens_per_s: 12.5, estimated: true } as const;
    const doc = run(emptyLiveDocument(), [
      { rev: 1, op: "put", item: textItem({ stats: first }) },
      { rev: 2, op: "append", key: TEXT_KEY, field: "text", offset: 0, text: "he", stats: second },
    ]);
    assert.deepEqual((doc.items[TEXT_KEY] as LiveTextItem).stats, second);
  });

  test("append into arguments (tool call arguments arrive fragment by fragment)", () => {
    const call: LiveItem = {
      key: "live:tool_call:c1",
      run_id: "r1",
      step: 1,
      kind: "tool_call",
      started_at: 100,
      call_id: "c1",
      name: "Bash",
      index: 0,
      arguments: "",
    };
    const doc = run(emptyLiveDocument(), [
      { rev: 1, op: "put", item: call },
      { rev: 2, op: "append", key: "live:tool_call:c1", field: "arguments", offset: 0, text: '{"cmd":' },
      { rev: 3, op: "append", key: "live:tool_call:c1", field: "arguments", offset: 7, text: '"ls"}' },
    ]);
    const item = doc.items["live:tool_call:c1"] as { arguments: string };
    assert.equal(item.arguments, '{"cmd":"ls"}');
  });

  test("offset too small but the new text is already covered by what we hold: treated as a duplicate, not applied and no error", () => {
    const doc = run(emptyLiveDocument(), [
      { rev: 1, op: "put", item: textItem() },
      { rev: 2, op: "append", key: TEXT_KEY, field: "text", offset: 0, text: "hello world" },
    ]);
    const result = applyLiveOp(doc, { rev: 3, op: "append", key: TEXT_KEY, field: "text", offset: 0, text: "hello" });
    assert.equal(result.applied, false);
    assert.equal(result.error, undefined);
    assert.equal(result.doc, doc);
    assert.equal(result.doc.rev, 2, "not applying does not advance the version number");
  });

  test("offset too small with different content: offset_mismatch", () => {
    const doc = run(emptyLiveDocument(), [
      { rev: 1, op: "put", item: textItem() },
      { rev: 2, op: "append", key: TEXT_KEY, field: "text", offset: 0, text: "hello world" },
    ]);
    const result = applyLiveOp(doc, { rev: 3, op: "append", key: TEXT_KEY, field: "text", offset: 0, text: "goodbye" });
    assert.equal(result.applied, false);
    assert.equal(result.error, "offset_mismatch");
    assert.equal(result.doc, doc);
  });

  test("offset too large: offset_mismatch", () => {
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: textItem() }]);
    const result = applyLiveOp(doc, { rev: 2, op: "append", key: TEXT_KEY, field: "text", offset: 5, text: "he" });
    assert.equal(result.error, "offset_mismatch");
    assert.equal(result.doc, doc);
  });

  test("the entry is not in hand: not applied and no error (most likely it was already removed)", () => {
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: textItem() }]);
    const result = applyLiveOp(doc, { rev: 2, op: "append", key: "live:r1:1:thinking", field: "text", offset: 0, text: "hmm" });
    assert.equal(result.applied, false);
    assert.equal(result.error, undefined);
  });

  test("malformed fields are not applied: unknown field, non-string text, non-integer offset", () => {
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: textItem() }]);
    const broken: unknown[] = [
      { rev: 9, op: "append", key: TEXT_KEY, field: "label", offset: 0, text: "x" },
      { rev: 9, op: "append", key: TEXT_KEY, field: "text", offset: 0, text: 42 },
      { rev: 9, op: "append", key: TEXT_KEY, field: "text", offset: 0.5, text: "x" },
      { rev: 9, op: "append", key: TEXT_KEY, field: "text", text: "x" },
      { rev: 9, op: "append", field: "text", offset: 0, text: "x" },
    ];
    for (const event of broken) {
      const result = applyLiveOp(doc, event as never);
      assert.equal(result.applied, false, JSON.stringify(event));
      assert.equal(result.error, undefined, JSON.stringify(event));
    }
  });
});

describe("patch", () => {
  test("changes scalar fields only: a thinking entry's ended_at", () => {
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: textItem({ kind: "thinking", ended_at: null }) }]);
    const patched = run(doc, [{ rev: 2, op: "patch", key: TEXT_KEY, set: { ended_at: 102.5 } }]);
    assert.equal((patched.items[TEXT_KEY] as LiveTextItem).ended_at, 102.5);
    assert.equal((patched.items[TEXT_KEY] as LiveTextItem).text, "", "patch does not touch text");
  });

  test("the retry countdown's label and remaining_s", () => {
    const wait: LiveItem = {
      key: "live:r1:1:retry",
      run_id: "r1",
      step: 1,
      kind: "model_retry_wait",
      started_at: 100,
      label: "retry in 12 seconds",
      attempt: 1,
      remaining_s: 12,
    };
    const doc = run(emptyLiveDocument(), [
      { rev: 1, op: "put", item: wait },
      { rev: 2, op: "patch", key: "live:r1:1:retry", set: { label: "retry in 11 seconds", remaining_s: 11 } },
    ]);
    assert.deepEqual(doc.items["live:r1:1:retry"], { ...wait, label: "retry in 11 seconds", remaining_s: 11 });
  });

  test("set containing key / kind / text / arguments: the whole operation is rejected and the document is unchanged", () => {
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: textItem({ text: "original" }) }]);
    for (const forbidden of [{ key: "x" }, { kind: "thinking" }, { text: "overwrite" }, { arguments: "{}" }]) {
      const result = applyLiveOp(doc, { rev: 9, op: "patch", key: TEXT_KEY, set: forbidden });
      assert.equal(result.applied, false, JSON.stringify(forbidden));
      assert.equal(result.doc, doc);
      assert.equal((result.doc.items[TEXT_KEY] as LiveTextItem).text, "original");
    }
  });

  test("an unknown key and a missing set are not applied", () => {
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: textItem() }]);
    assert.equal(applyLiveOp(doc, { rev: 2, op: "patch", key: "nope", set: { ended_at: 1 } }).applied, false);
    assert.equal(applyLiveOp(doc, { rev: 2, op: "patch", key: TEXT_KEY } as never).applied, false);
  });
});

describe("remove", () => {
  test("deletes by key and advances the version number", () => {
    const doc = run(emptyLiveDocument(), [
      { rev: 1, op: "put", item: textItem() },
      { rev: 2, op: "put", item: outputItem() },
      { rev: 3, op: "remove", keys: [TEXT_KEY] },
    ]);
    assert.equal(TEXT_KEY in doc.items, false);
    assert.equal("live:tool_output:c1" in doc.items, true, "entries not named are left alone");
    assert.equal(doc.rev, 3);
  });

  test("removing a key that does not exist still counts as applied (the version number advances as usual)", () => {
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "remove", keys: ["nope"] }]);
    assert.equal(doc.rev, 1);
    assert.deepEqual(doc.items, {});
  });

  test("keys is not an array of strings: not applied", () => {
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: textItem() }]);
    for (const keys of ["x", [1], [{ k: 1 }], undefined]) {
      const result = applyLiveOp(doc, { rev: 9, op: "remove", keys } as never);
      assert.equal(result.applied, false, JSON.stringify(keys));
      assert.equal(result.doc, doc);
    }
  });
});

describe("version-number deduplication", () => {
  const events: LiveEvent[] = [
    { rev: 2, op: "put", item: textItem({ key: "live:r1:1:thinking", kind: "thinking" }) },
    { rev: 2, op: "append", key: TEXT_KEY, field: "text", offset: 3, text: "duplicate" },
    { rev: 2, op: "patch", key: TEXT_KEY, set: { ended_at: 1 } },
    { rev: 2, op: "remove", keys: [TEXT_KEY] },
  ];

  for (const event of events) {
    test(`${event.op}: a rev that is equal is a duplicate and a smaller one is stale, both dropped`, () => {
      const doc = run(emptyLiveDocument(), [
        { rev: 2, op: "put", item: textItem({ text: "abc" }) },
      ]);
      const before = structuredClone(doc);
      for (const rev of [1, 2]) {
        const result = applyLiveOp(doc, { ...event, rev } as LiveEvent);
        assert.equal(result.applied, false, `rev=${rev}`);
        assert.equal(result.error, undefined, `rev=${rev}`);
        assert.equal(result.doc, doc, "when not applied the original document is handed back");
      }
      assert.deepEqual(doc, before);
    });
  }
});

describe("unknown operations and malformed input never throw", () => {
  test("an unknown op, a missing rev and a missing op are all not applied", () => {
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: textItem() }]);
    for (const event of [
      { rev: 2, op: "replace", item: textItem() },
      { op: "put", item: textItem() },
      { rev: 2 },
      {},
      null,
      undefined,
      42,
      "abc",
      [],
      [{ rev: 2, op: "remove", keys: [] }],
    ]) {
      const result = applyLiveOp(doc, event as never);
      assert.equal(result.applied, false, JSON.stringify(event) ?? String(event));
      assert.equal(result.doc, doc);
    }
  });

  test("a malformed document does not blow up either (identity fields are read as if it were an empty document)", () => {
    const event: LiveEvent = { rev: 1, op: "put", item: textItem() };
    for (const doc of [null, undefined, 42, "abc", [], { rev: "x", items: null }]) {
      const result = applyLiveOp(doc as never, event);
      assert.equal(typeof result, "object");
    }
  });

  test("a cyclic entry does not affect other operations and does not throw", () => {
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: textItem() }]);
    const cyclic: Record<string, unknown> = { ...textItem() };
    cyclic["self"] = cyclic;
    const result = applyLiveOp(doc, { rev: 2, op: "put", item: cyclic as unknown as LiveItem });
    assert.equal(result.applied, true);
    assert.equal(result.doc.rev, 2);
  });
});

describe("tool_output trimming", () => {
  test("the constant matches the engine: 65536", () => {
    assert.equal(TOOL_OUTPUT_TAIL, 65536);
  });

  test("put 200k characters: only the last 65536 are kept and dropped records the rest", () => {
    const text = "a".repeat(200_000);
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: outputItem({ text }) }]);
    const item = doc.items["live:tool_output:c1"] as LiveToolOutputItem;
    assert.equal(item.text.length, 65_536);
    assert.equal(item.text, text.slice(200_000 - 65_536));
    assert.equal(item.dropped, 200_000 - 65_536);
    assert.equal(item.dropped + item.text.length, 200_000, "the absolute length still equals the total produced");
  });

  test("fragment appends totalling 200k characters: trimmed the same way, with dropped accumulating", () => {
    let doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: outputItem() }]);
    let rev = 1;
    let absolute = 0;
    for (let sent = 0; sent < 200_000; sent += 10_000) {
      const text = "b".repeat(10_000);
      doc = run(doc, [{ rev: ++rev, op: "append", key: "live:tool_output:c1", field: "text", offset: absolute, text }]);
      absolute += text.length;
    }
    const item = doc.items["live:tool_output:c1"] as LiveToolOutputItem;
    assert.equal(item.text.length, TOOL_OUTPUT_TAIL);
    assert.equal(absolute, 200_000);
    assert.equal(item.dropped + item.text.length, absolute);
    assert.equal(item.dropped, 200_000 - TOOL_OUTPUT_TAIL);
  });

  test("after trimming, appends still continue by absolute position (offset = dropped + current text length)", () => {
    const doc = run(emptyLiveDocument(), [
      { rev: 1, op: "put", item: outputItem({ text: "x".repeat(70_000) }) },
    ]);
    const before = doc.items["live:tool_output:c1"] as LiveToolOutputItem;
    const absolute = before.dropped + before.text.length;
    const after = run(doc, [
      { rev: 2, op: "append", key: "live:tool_output:c1", field: "text", offset: absolute, text: "tail" },
    ]);
    const item = after.items["live:tool_output:c1"] as LiveToolOutputItem;
    assert.equal(item.text.endsWith("tail"), true);
    assert.equal(item.text.length, TOOL_OUTPUT_TAIL);
    assert.equal(item.dropped + item.text.length, absolute + 4);
  });

  test("a duplicate fragment lying entirely in the dropped leading part: not applied, no error", () => {
    const doc = run(emptyLiveDocument(), [
      { rev: 1, op: "put", item: outputItem({ text: "y".repeat(70_000) }) },
    ]);
    const result = applyLiveOp(doc, {
      rev: 2,
      op: "append",
      key: "live:tool_output:c1",
      field: "text",
      offset: 0,
      text: "y".repeat(100),
    });
    assert.equal(result.applied, false);
    assert.equal(result.error, undefined);
  });
});

describe("the applier never mutates its input", () => {
  test("after applying four operations in a row, the initial document is still empty", () => {
    const doc = emptyLiveDocument();
    const copy = structuredClone(doc);
    const events: LiveEvent[] = [
      { rev: 1, op: "put", item: textItem() },
      { rev: 2, op: "append", key: TEXT_KEY, field: "text", offset: 0, text: "hello" },
      { rev: 3, op: "patch", key: TEXT_KEY, set: { ended_at: 3 } },
      { rev: 4, op: "remove", keys: [TEXT_KEY] },
    ];
    let current = doc;
    for (const event of events) current = applyLiveOp(current, event).doc;
    assert.deepEqual(doc, copy);
    assert.equal(current.rev, 4);
    assert.deepEqual(current.items, {});
  });

  test("the entry handed out by put is a copy: the caller mutating its own instance does not affect the document", () => {
    const source = textItem({ text: "original" });
    const doc = run(emptyLiveDocument(), [{ rev: 1, op: "put", item: source }]);
    (source as LiveTextItem).text = "changed by the caller";
    assert.equal((doc.items[TEXT_KEY] as LiveTextItem).text, "original");
  });
});
