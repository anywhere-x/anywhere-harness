import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, relative } from "node:path";
import { test } from "node:test";
import check, { OPEN_CODE_TABLES, readOpenCodeTables } from "./sdk-contract.mjs";

/* The SDK contract check, driven over the real tree. The two sources of the Device-egress reverse
 * check (the SDK's error model and the engine's Device HTTP egress) are redirected to mutated temp
 * copies through the check's own options, so every other reference stays the real one. */
const root = resolveRoot();
const ERRORS = "packages/engine-sdk/src/errors.ts";
const EGRESS = "packages/engine/crates/engine-server/src/product_device/mod.rs";
const CATALOGUE = JSON.parse(readFileSync(join(root, "semantic/specs/05-sdk/contracts/openapi.json"), "utf8"))["x-errors"].catalog;
const real = Object.fromEntries([ERRORS, EGRESS].map((rel) => [rel, readFileSync(join(root, rel), "utf8")]));
const TEMP = mkdtempSync(join(tmpdir(), "sdk-contract-"));
test.after(() => rmSync(TEMP, { recursive: true, force: true }));

function resolveRoot() {
  // semantic/checks/sdk-contract.test.mjs → repository root is three levels up.
  return new URL("../../", import.meta.url).pathname.replace(/\/$/, "");
}

function run(mutate = {}) {
  const options = {};
  for (const [rel, change] of Object.entries(mutate)) {
    const changed = change(real[rel]);
    assert.notEqual(changed, real[rel], `the mutation must change ${rel}`);
    const file = join(TEMP, rel.replaceAll("/", "__"));
    writeFileSync(file, changed);
    options[rel === ERRORS ? "errorsFile" : "deviceEgressFile"] = relative(root, file);
  }
  const failures = [];
  const summary = check({ root, sem: join(root, "semantic"), options,
    specs: [{ name: "服务接口", dir: join(root, "semantic/specs/05-sdk") }],
    read: (path) => readFileSync(path, "utf8"),
    fail: (...args) => failures.push(args.join(": ")) });
  const reverse = failures.filter((f) => f.startsWith("SDK 开放错误码表"));
  const others = failures.filter((f) => !f.startsWith("SDK 开放错误码表"));
  return { reverse, others, summary };
}

const VETO_ARM = '"PERMISSION_DENIED" => "The Device denied this operation",';
const cases = [
  ["the real tree is consistent", {}, null],
  ["an open code removed from the SDK table", { [ERRORS]: (s) => s.replace('"PERMISSION_DENIED", ', "") }, "PERMISSION_DENIED"],
  ["an open-code table deleted", { [ERRORS]: (s) => s.replace(/^const TRANSIENT_CODES = .*\n/m, "") }, "TRANSIENT_CODES 必须"],
  ["an open-code table that stops being a literal array", { [ERRORS]: (s) => s.replace('const TRANSIENT_CODES = ["RESOURCE_EXHAUSTED"];', "const TRANSIENT_CODES = [...spread];") }, "TRANSIENT_CODES 必须"],
  ["an open code present only in a comment", { [ERRORS]: (s) => s.replace('const DEVICE_AUTH_CODES = ["PERMISSION_DENIED", ', 'const DEVICE_AUTH_CODES = [ /* "PERMISSION_DENIED" */ ') }, "PERMISSION_DENIED"],
  ["an open-code table that swallows a catalogue code", { [ERRORS]: (s) => s.replace('const TRANSIENT_CODES = ["RESOURCE_EXHAUSTED"];', 'const TRANSIENT_CODES = ["RESOURCE_EXHAUSTED", "FORBIDDEN"];') }, "不得收录目录码"],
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
  // The seven Device-producer codes the egress names itself; the review found three, the rest are
  // the same kind on the same egress.
  assert.deepEqual(offCatalogue, [
    "AUTHORIZATION_REVOKED", "CREDENTIAL_INVALID", "CREDENTIAL_ROTATED", "DEVICE_PROTOCOL_INCOMPATIBLE",
    "DEVICE_PROTOCOL_VIOLATION", "PERMISSION_DENIED", "RESOURCE_EXHAUSTED",
  ]);
  assert.equal(codes.size, 20);
});

test("readOpenCodeTables returns the declarations as written, comments excluded", () => {
  const tables = readOpenCodeTables(real[ERRORS]);
  assert.equal(tables.split("\n").length, OPEN_CODE_TABLES.length);
  for (const table of OPEN_CODE_TABLES) assert.match(tables, new RegExp(`^const ${table} = \\["`, "m"));
  assert.deepEqual(
    [...tables.matchAll(/"([A-Z][A-Z0-9_]*)"/g)].map((m) => m[1]).sort(),
    ["AUTHORIZATION_REVOKED", "CREDENTIAL_INVALID", "CREDENTIAL_ROTATED", "DEVICE_PROTOCOL_INCOMPATIBLE",
      "DEVICE_PROTOCOL_VIOLATION", "PERMISSION_DENIED", "RESOURCE_EXHAUSTED"],
  );
});
