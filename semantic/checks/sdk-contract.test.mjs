import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { Ajv2020 } from "ajv/dist/2020.js";
import check, { OPEN_CODE_TABLES, livePatchFields, readOpenCodeTables } from "./sdk-contract.mjs";

/* The SDK contract check, driven over the real tree. The sources a reverse check reads twice (the
 * SDK's error model, the engine's Device HTTP egress, the engine's live patch declaration and the
 * observation schema) are redirected to mutated temp copies through the check's own options, so
 * every other reference stays the real one. */
const root = resolveRoot();
const ERRORS = "packages/engine-sdk/src/errors.ts";
const EGRESS = "packages/engine/crates/engine-server/src/product_device/mod.rs";
const LIVE_PATCH = "packages/engine/crates/engine-server/src/message_bus/live.rs";
const OBSERVATION = "semantic/specs/05-sdk/contracts/next-design-schemas/sessions/observation.schema.json";
/* Each redirected source → the check option that names it. */
const OPTION_OF = new Map([
  [ERRORS, "errorsFile"], [EGRESS, "deviceEgressFile"],
  [LIVE_PATCH, "livePatchFile"], [OBSERVATION, "observationSchemaFile"],
]);
const CATALOGUE = JSON.parse(readFileSync(join(root, "semantic/specs/05-sdk/contracts/openapi.json"), "utf8"))["x-errors"].catalog;
const real = Object.fromEntries([...OPTION_OF.keys()].map((rel) => [rel, readFileSync(join(root, rel), "utf8")]));
const TEMP = mkdtempSync(join(tmpdir(), "sdk-contract-"));
test.after(() => rmSync(TEMP, { recursive: true, force: true }));

function resolveRoot() {
  // semantic/checks/sdk-contract.test.mjs → repository root is three levels up.
  // Decoded with fileURLToPath, not read as `.pathname`: a path with a space stays `%20` there,
  // and every file this test reads would be reported missing.
  return fileURLToPath(new URL("../../", import.meta.url)).replace(/\/$/, "");
}

function run(mutate = {}) {
  const options = {};
  for (const [rel, change] of Object.entries(mutate)) {
    const changed = change(real[rel]);
    assert.notEqual(changed, real[rel], `the mutation must change ${rel}`);
    const file = join(TEMP, rel.replaceAll("/", "__"));
    writeFileSync(file, changed);
    // Absolute: a temporary directory on another drive (Windows) has no relative path to the root.
    options[OPTION_OF.get(rel)] = file;
  }
  const failures = [];
  const summary = check({ root, sem: join(root, "semantic"), options,
    specs: [{ name: "服务接口", dir: join(root, "semantic/specs/05-sdk") }],
    read: (path) => readFileSync(path, "utf8"),
    fail: (...args) => failures.push(args.join(": ")) });
  return {
    reverse: failures.filter((f) => f.startsWith("SDK 开放错误码表")),
    livePatch: failures.filter((f) => f.startsWith("live patch 白名单")),
    others: failures.filter((f) => !f.startsWith("SDK 开放错误码表") && !f.startsWith("live patch 白名单")),
    summary,
  };
}

const VETO_ARM = '"PERMISSION_DENIED" => "The Device denied this operation",';
const cases = [
  ["the real tree is consistent", {}, null],
  ["an open code removed from the SDK table", { [ERRORS]: (s) => s.replace('"PERMISSION_DENIED", ', "") }, "PERMISSION_DENIED"],
  ["an open-code table deleted", { [ERRORS]: (s) => s.replace(/^const TRANSIENT_CODES = .*\r?\n/m, "") }, "TRANSIENT_CODES 必须"],
  ["an open-code table that stops being a literal array", { [ERRORS]: (s) => s.replace("const TRANSIENT_CODES = [];", "const TRANSIENT_CODES = [...spread];") }, "TRANSIENT_CODES 必须"],
  ["an open code present only in a comment", { [ERRORS]: (s) => s.replace('const DEVICE_AUTH_CODES = ["PERMISSION_DENIED", ', 'const DEVICE_AUTH_CODES = [ /* "PERMISSION_DENIED" */ ') }, "PERMISSION_DENIED"],
  // RESOURCE_EXHAUSTED is a catalogue code now (05-sdk/errors.md), so the empty TRANSIENT table
  // is the right place to prove a table may not take a catalogue code back.
  ["an open-code table that swallows a catalogue code", { [ERRORS]: (s) => s.replace("const TRANSIENT_CODES = [];", 'const TRANSIENT_CODES = ["RESOURCE_EXHAUSTED"];') }, "不得收录目录码"],
  ["a new code hard-coded on the engine egress", { [EGRESS]: (s) => s.replace(VETO_ARM, `${VETO_ARM}\n        "SOME_NEW_DEVICE_CODE" => "x",`) }, "SOME_NEW_DEVICE_CODE"],
  ["an engine code already listed by the SDK", { [EGRESS]: (s) => s.replace(VETO_ARM, `${VETO_ARM}\n        "CREDENTIAL_ROTATED" | "AUTHORIZATION_REVOKED" => "x",`) }, null],
];

for (const [label, mutate, needle] of cases) {
  test(`Device egress reverse check: ${label}`, () => {
    const result = run(mutate);
    if (needle === null) {
      assert.deepEqual(result.others, [], result.summary);
      assert.deepEqual(result.reverse, [], result.summary);
      return;
    }
    assert.ok(result.reverse.some((f) => f.includes(needle)),
      `expected a reverse-check failure naming ${needle}; got ${JSON.stringify(result.reverse)}`);
  });
}

/* The reverse check is only meaningful if its boundary in the engine source is the inline test
 * module, not the file header's `#[cfg(test)] mod …;` declaration: with the header as the boundary
 * the egress would read as empty and every case above would pass vacuously. */
test("the engine egress yields the codes it declares before its inline test module", () => {
  const before = real[EGRESS].split(/#\[cfg\(test\)\]\s*\n\s*mod\s+\w+\s*\{/)[0];
  const codes = new Set([...before.matchAll(/"([A-Z][A-Z0-9_]*)"/g)].map((m) => m[1]));
  assert.ok(before.includes("mod admission_test;"), "the header's test declaration is inside the scanned part");
  const catalogue = new Set(CATALOGUE.map((e) => e.code));
  const offCatalogue = [...codes].filter((code) => !catalogue.has(code)).sort();
  // The six Device-producer codes the egress names itself; the review found three, the rest are
  // the same kind on the same egress. RESOURCE_EXHAUSTED left this list for the catalogue.
  assert.deepEqual(offCatalogue, [
    "AUTHORIZATION_REVOKED", "CREDENTIAL_INVALID", "CREDENTIAL_ROTATED", "DEVICE_PROTOCOL_INCOMPATIBLE",
    "DEVICE_PROTOCOL_VIOLATION", "PERMISSION_DENIED",
  ]);
  assert.equal(codes.size, 20);
});

test("readOpenCodeTables returns the declarations as written, comments excluded", () => {
  const tables = readOpenCodeTables(real[ERRORS]);
  assert.equal(tables.split("\n").length, OPEN_CODE_TABLES.length);
  // Every table still opens as a literal array; TRANSIENT_CODES is legitimately empty.
  for (const table of OPEN_CODE_TABLES) assert.match(tables, new RegExp(`^const ${table} = \\[`, "m"));
  assert.deepEqual(
    [...tables.matchAll(/"([A-Z][A-Z0-9_]*)"/g)].map((m) => m[1]).sort(),
    ["AUTHORIZATION_REVOKED", "CREDENTIAL_INVALID", "CREDENTIAL_ROTATED", "DEVICE_PROTOCOL_INCOMPATIBLE",
      "DEVICE_PROTOCOL_VIOLATION", "PERMISSION_DENIED"],
  );
});

/* The live `patch` whitelist. The schema closes `set`, so a field the engine serialises but the
 * schema omits is a frame every validating consumer rejects: the review compiled `set` with ajv and
 * found the three shapes the engine emits for `tool_progress` INVALID on `label`. These assertions
 * compile the same way the SDK's engine test does, so what is pinned is what a consumer validates. */
const observation = JSON.parse(real[OBSERVATION]);
const compile = ($def) => new Ajv2020({ strict: false }).compile({ $ref: `#/$defs/${$def}`, $defs: observation.$defs });

test("a live patch the engine emits for tool_progress validates against the schema", () => {
  const validate = compile("livePatch");
  const frame = (set) => ({ patch: { key: "live:tool_progress:call-1", set } });
  // The shapes the engine writes: `label` alone, with `percent`, and with `remaining_s` (the review's three).
  for (const set of [{ label: "3 of 9" }, { percent: 40, label: "3 of 9" }, { label: "3 of 9", remaining_s: 3 }]) {
    assert.equal(validate(frame(set)), true, `${JSON.stringify(set)}: ${JSON.stringify(validate.errors)}`);
  }
  // The whitelist is still a whitelist: a field nobody declared is refused, by name.
  assert.equal(validate(frame({ unknown: 1 })), false);
  assert.deepEqual(validate.errors.map((e) => e.keyword), ["additionalProperties"]);
  assert.equal(validate.errors[0].params.additionalProperty, "unknown");
});

test("a live patch field keeps its declared type: label is a string, percent an integer within 0..100", () => {
  const validate = compile("livePatch");
  const frame = (set) => ({ patch: { key: "live:tool_progress:call-1", set } });
  for (const set of [{ label: 7 }, { label: null }, { percent: 101 }, { percent: -1 }, { percent: 12.5 }, { remaining_s: -1 }]) {
    assert.equal(validate(frame(set)), false, `${JSON.stringify(set)} must be refused`);
  }
  // A `put` carries `label` on the entry itself; the item's whitelist must accept it too.
  const validateItem = compile("liveItem");
  const item = { item_id: "live:tool_progress:call-1", agent_id: "a", kind: "tool_progress", call_id: "call-1", percent: 40, label: "3 of 9" };
  assert.equal(validateItem(item), true, JSON.stringify(validateItem.errors));
  assert.equal(validateItem({ ...item, label: 7 }), false, "a non-string label on the item is refused");
});

test("the engine's LivePatch fields are all in the schema's set whitelist (the real tree)", () => {
  // The real tree is consistent, and the subset question was actually asked: the engine declares
  // these four fields, and a check that read zero fields would pass vacuously.
  const result = run({});
  assert.deepEqual(result.livePatch, [], result.summary);
  const declared = livePatchFields(real[LIVE_PATCH]);
  assert.deepEqual(declared, ["ended_at", "remaining_s", "percent", "label"]);
  const setFields = Object.keys(observation.$defs.livePatch.properties.patch.properties.set.properties);
  for (const field of declared) assert.ok(setFields.includes(field), `${field} is in the schema's set whitelist`);
});

test("a LivePatch field missing from the schema whitelist is reported, by name", () => {
  // The review's finding, reproduced: a schema whose `set` whitelist lacks `label` while the engine
  // declares it. Dropping it from the real schema must be caught and must name the field.
  const result = run({ [OBSERVATION]: (s) => s.replace(
    /,\r?\n\s*"label": \{\r?\n\s*"type": "string",\r?\n\s*"description": "tool_progress only: replaces label[^"]*"\r?\n\s*\}/u, "") });
  assert.ok(result.livePatch.some((f) => f.includes("label")),
    `expected a live-patch-whitelist failure naming label; got ${JSON.stringify(result.livePatch)}`);
});

test("an engine field the schema never heard of is reported, by name", () => {
  // The other direction of the same defect: the engine grows a field and the schema is not told.
  const result = run({ [LIVE_PATCH]: (s) => s.replace(
    /    pub\(crate\) label: Option<String>,\r?\n/,
    "    pub(crate) label: Option<String>,\n    #[serde(skip_serializing_if = \"Option::is_none\")]\n    pub(crate) eta_s: Option<u64>,\n") });
  assert.ok(result.livePatch.some((f) => f.includes("eta_s")),
    `expected a live-patch-whitelist failure naming eta_s; got ${JSON.stringify(result.livePatch)}`);
  assert.ok(!result.livePatch.some((f) => f.includes("label")), "label is still whitelisted and must not be named");
});

test("a LivePatch declaration the check cannot read is reported, not passed over", () => {
  // With no struct to read the question has no reference: it must fail rather than pass vacuously.
  const result = run({ [LIVE_PATCH]: (s) => s.replace(/pub\(crate\)\s+struct\s+LivePatch\s*\{/, "pub(crate) struct LiveRenamed {") });
  assert.ok(result.livePatch.some((f) => f.includes("未在 live.rs 里找到")),
    `expected a live-patch-whitelist failure about the missing declaration; got ${JSON.stringify(result.livePatch)}`);
});

/* The reader's whole value is "it does not miss a field". The first version read the struct body with
 * `[^}]*` and fields with a line-anchored `^pub(crate)`, which truncates at a `}` inside a field type
 * and skips the second field of a line — a check meant to catch drift that could itself drift. */
test("livePatchFields reads every field of a struct whose field type contains a closing brace", () => {
  // A type with a real `}` in it: a const-generic array length. (Angle-bracket generics such as
  // `HashMap<String, Vec<u8>>` contain no `}` and never troubled the first version; the drift is a
  // brace inside the type.) The braced field is followed by another, which must still be read.
  const source = [
    "#[serde(deny_unknown_fields)]",
    "pub(crate) struct LivePatch {",
    "    pub(crate) ended_at: Option<f64>,",
    "    pub(crate) digest: [u8; { SHA256_LEN }],",
    "    pub(crate) after: Option<u8>,",
    "}",
  ].join("\n");
  assert.deepEqual(livePatchFields(source), ["ended_at", "digest", "after"]);
  // What the first version read, for contrast: its `[^}]*` stopped at the `}` inside the type, so
  // every field after the braced one was lost — and it would have passed the subset check without them.
  const firstVersion = [...source.match(/pub\(crate\)\s+struct\s+LivePatch\s*\{([^}]*)\}/)?.[1]
    .matchAll(/^\s*pub\(crate\)\s+(\w+)\s*:/gm)].map((m) => m[1]);
  assert.deepEqual(firstVersion, ["ended_at", "digest"], "the first version loses `after`");
});

test("livePatchFields reads several fields written on one line, in order", () => {
  const source = "pub(crate) struct LivePatch {\n    pub(crate) a: Option<u8>, pub(crate) b: Option<u8>, pub(crate) c: Option<String>\n}";
  assert.deepEqual(livePatchFields(source), ["a", "b", "c"]);
  // One line, and a type with a real brace in it before the pair on the same line: both faults at once.
  const both = "pub(crate) struct LivePatch { pub(crate) digest: [u8; { LIVE_DIGEST_LEN }], pub(crate) x: Option<u8>, pub(crate) y: Option<u8>, }";
  assert.deepEqual(livePatchFields(both), ["digest", "x", "y"]);
});

test("livePatchFields pairs braces by content, not by count: strings, char literals, comments and lifetimes do not close the struct", () => {
  // A `}` inside a string, a char literal and each comment kind is not the struct's closing brace.
  const noisy = [
    "pub(crate) struct LivePatch {",
    '    pub(crate) note: String, // a comment with } in it',
    '    // another } comment line',
    '    /* a block } comment */ pub(crate) open: char,',
    "    pub(crate) text: &'static str, /* trailing } */",
    "    pub(crate) last: Option<u8>,",
    "}",
  ].join("\n");
  assert.deepEqual(livePatchFields(noisy), ["note", "open", "text", "last"]);
  // Lifetimes (`'a`) are not char literals: treating them as one would swallow the rest of the struct.
  const lifetime = "pub(crate) struct LivePatch<'a> { pub(crate) key: &'a str, pub(crate) n: Option<u8>, }";
  assert.deepEqual(livePatchFields(lifetime), ["key", "n"]);
  // A char literal that IS a brace, inside the struct, is skipped as content: were it counted it would
  // close the struct early and `z` would be lost. Each literal form: a brace, an escaped quote, `\u{7b}`.
  for (const literal of ["'{'", "'\\''", "'\\u{7b}'"]) {
    const source = `pub(crate) struct LivePatch { pub(crate) marker: [char; ${literal} as usize], pub(crate) z: Option<u8>, }`;
    assert.deepEqual(livePatchFields(source), ["marker", "z"], `literal ${literal} must be skipped as content`);
  }
});

test("livePatchFields reports a struct it cannot bound instead of guessing: none, or an unclosed one", () => {
  assert.equal(livePatchFields("pub(crate) struct LiveItem { pub(crate) key: String, }"), null, "another struct is not LivePatch");
  assert.equal(livePatchFields(""), null);
  // Opened and never closed: there is no field set to report, so the answer is null (cannot compare),
  // not [] (which would read as "the engine declares no fields" and pass vacuously).
  assert.equal(livePatchFields("pub(crate) struct LivePatch { pub(crate) a: Option<u8>,\n"), null);
  // A struct with no readable fields is a real reading: [] and not null, so the check reports it.
  assert.deepEqual(livePatchFields("pub(crate) struct LivePatch { a: Option<u8>, }"), []);
});

/* Field extraction runs on the text with comments and literals blanked, not on the raw body. Without
 * that, text that merely looks like a field inside a comment or a string was read as one, and the
 * check reported a field the engine does not have ("not in the whitelist": a false positive). The
 * other direction matters just as much: a real field next to such text must not be lost. */
test("livePatchFields does not read a field out of a comment or a string", () => {
  const cases = {
    "line comment after a field": "pub(crate) struct LivePatch {\n    pub(crate) real: Option<u8>, // } pub(crate) fake: u8\n}",
    "doc attribute string": 'pub(crate) struct LivePatch {\n    #[doc = "pub(crate) fake: u8"]\n    pub(crate) real: Option<u8>,\n}',
    "serde attribute string": 'pub(crate) struct LivePatch {\n    #[serde(rename = "pub(crate) fake: u8")]\n    pub(crate) real: Option<u8>,\n}',
    "block comment": "pub(crate) struct LivePatch {\n    /* pub(crate) fake: u8 */ pub(crate) real: Option<u8>,\n}",
    "nested block comment (Rust allows it)": "pub(crate) struct LivePatch {\n    /* outer /* pub(crate) fake: u8 */ still comment */ pub(crate) real: Option<u8>,\n}",
    "ordinary string": 'pub(crate) struct LivePatch {\n    pub(crate) real: Option<u8>, const NOTE: &str = "pub(crate) fake: u8";\n}',
    "raw string": 'pub(crate) struct LivePatch {\n    pub(crate) real: Option<u8>, const NOTE: &str = r#"pub(crate) fake: u8"#;\n}',
    "byte string": 'pub(crate) struct LivePatch {\n    pub(crate) real: Option<u8>, const NOTE: &[u8] = b"pub(crate) fake: u8";\n}',
    "byte raw string with two hashes": 'pub(crate) struct LivePatch {\n    pub(crate) real: Option<u8>, const NOTE: &[u8] = br##"pub(crate) fake: u8"##;\n}',
    "escaped string": 'pub(crate) struct LivePatch {\n    pub(crate) real: Option<u8>, const NOTE: &str = "a \\" pub(crate) fake: u8";\n}',
    // A raw string closes at the FIRST `"` followed by exactly its own run of `#`. Bare quotes inside
    // one are allowed, and `"#` inside a two-hash one is content, not the close.
    "raw string with bare quotes inside": 'pub(crate) struct LivePatch {\n    pub(crate) real: Option<u8>, const NOTE: &str = r#"say "hi" pub(crate) fake: u8"#;\n    pub(crate) after: Option<u8>,\n}',
    "two-hash raw string containing a one-hash close": 'pub(crate) struct LivePatch {\n    pub(crate) real: Option<u8>, const NOTE: &str = r##"a "# b pub(crate) fake: u8"##;\n    pub(crate) after: Option<u8>,\n}',
  };
  for (const [name, source] of Object.entries(cases)) {
    // `after` is present in the two cases that have a field after the literal: both must be read.
    const expected = source.includes("pub(crate) after:") ? ["real", "after"] : ["real"];
    assert.deepEqual(livePatchFields(source), expected, name);
  }
});

test("livePatchFields keeps a real field that sits next to a comment or a string, and reads fields on both sides of it", () => {
  // The blanking must not swallow code: a field before and after a comment, a string and a char, all read.
  const source = [
    "pub(crate) struct LivePatch {",
    "    pub(crate) first: Option<u8>, // pub(crate) fake: u8",
    '    #[doc = "pub(crate) fake: u8"] pub(crate) second: Option<u8>,',
    '    const MARK: char = \'{\'; pub(crate) third: Option<u8>,',
    "    /* } */ pub(crate) fourth: Option<String>, pub(crate) fifth: Option<u64>,",
    "}",
  ].join("\n");
  assert.deepEqual(livePatchFields(source), ["first", "second", "third", "fourth", "fifth"]);
});

test("livePatchFields reports an unterminated comment or string as unreadable, not as a field set", () => {
  // A body the blanker cannot close has no trustworthy boundary: null, so the check says it cannot
  // compare. Reading on would risk a truncated (passing) field list.
  for (const source of [
    "pub(crate) struct LivePatch { pub(crate) a: Option<u8>, /* never closed",
    'pub(crate) struct LivePatch { pub(crate) a: Option<u8>, const N: &str = "never closed',
    'pub(crate) struct LivePatch { pub(crate) a: Option<u8>, const N: &str = r#"never closed',
  ]) {
    assert.equal(livePatchFields(source), null, source);
  }
});

test("the subset check does not report a field that exists only in a comment or an attribute string", () => {
  // End to end: the engine documents a field it does not have. Before blanking, both were reported
  // as "not in the whitelist" and the check failed on text the engine never serialises.
  const result = run({ [LIVE_PATCH]: (s) => s.replace(
    /    pub\(crate\) label: Option<String>,\r?\n/,
    '    /// set percent: Option<u8>, pub(crate) fake: u8\n    #[doc = "pub(crate) bogus: u8"]\n    pub(crate) label: Option<String>,\n') });
  assert.deepEqual(result.livePatch, [], JSON.stringify(result.livePatch));
});

test("the subset check catches a field that only the brace-paired reader can see", () => {
  // End to end through the check: the engine declares a field after a braced type and on a shared line,
  // neither of which is in the schema. The first version's regex would have missed both and passed.
  const result = run({ [LIVE_PATCH]: (s) => s.replace(
    /    pub\(crate\) label: Option<String>,\r?\n/,
    "    pub(crate) label: Option<String>,\n    pub(crate) digest: [u8; { LIVE_DIGEST_LEN }],\n    pub(crate) eta_s: Option<u64>, pub(crate) unit: Option<String>,\n") });
  for (const field of ["digest", "eta_s", "unit"]) {
    assert.ok(result.livePatch.some((f) => f.includes(field)),
      `expected a live-patch-whitelist failure naming ${field}; got ${JSON.stringify(result.livePatch)}`);
  }
});
