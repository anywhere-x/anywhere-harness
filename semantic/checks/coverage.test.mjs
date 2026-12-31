import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test } from "node:test";
import { loadSpecs, parseFrontMatter, scenarioBindingDigest } from "../../.agents/skills/develop-harness/scripts/lib.mjs";
import check from "./coverage.mjs";

const source = resolve(import.meta.dirname, "../..");
const read = file => readFileSync(file, "utf8");

/* A project with both native-evidence declarations, built so that each constraint is one shape of evidence:
 *   AB-01  a declared POSIX story proves it, and only a POSIX-native file binds the story
 *   AB-02  only a POSIX-native file's `@proves` names it
 *   AB-03  a POSIX-native file and a file that runs everywhere both name it
 *   AB-04  only a file that runs everywhere names it
 *   AB-05  an undeclared story proves it, bound by a file that runs everywhere
 *   AB-06  a declared Windows story proves it, and only a Windows-native file binds the story
 *   AB-07  nothing proves it
 * `posix` and `windows` are the two `constraints` lists under test; everything else is fixed. */
function project(t, { posix = [], windows = [] } = {}) {
  const root = mkdtempSync(join(tmpdir(), "coverage-native-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const write = (file, text) => {
    mkdirSync(join(root, file, ".."), { recursive: true });
    writeFileSync(join(root, file), text);
  };
  const ids = ["AB-01", "AB-02", "AB-03", "AB-04", "AB-05", "AB-06", "AB-07"];
  write("semantic/specs/01-probe/README.md", [
    "# Probe", "", "## Rules", "",
    ...ids.map(id => `- **${id}** Statement ${id}.`), "", "## 术语表", "", "- Native: produced on one host only.", "",
  ].join("\n"));
  write("semantic/specs/01-probe/contracts/invariants.json", JSON.stringify({ title: "probe", format_version: 1,
    items: ids.map(id => ({ id, owner: "probe", checks: ["test"], status: "有效" })) }));
  const storyText = (id, proves) => [
    "---", `id: ${id}`, `title: ${id}`, `proves: [${proves}]`, "---", "# Story", "",
    "## 前提", "", "A real fixture.", "", "## 经过", "", "Run the test.", "", "## 应该看到", "", "It passes.", "",
  ].join("\n");
  // A binding mark whose digest matches the story as written, so the story counts as held. The mark is
  // assembled here: written whole, the repository's own mark scan would read this test as proving AB-0x.
  const bind = (id, proves) => "// @scenario " + id + "@" + scenarioBindingDigest(parseFrontMatter(storyText(id, proves))) + "\n";
  // A `@proves` line, assembled for the same reason.
  const proves = (...ids) => "// @" + `proves ${ids.join(" ")}\n`;
  write("semantic/scenarios/native-story.md", storyText("native-story", "AB-01"));
  write("semantic/scenarios/undeclared-story.md", storyText("undeclared-story", "AB-05"));
  write("semantic/scenarios/windows-story.md", storyText("windows-story", "AB-06"));
  write("tests/native_posix.rs", proves("AB-03") + bind("native-story", "AB-01"));
  write("tests/native_direct.rs", proves("AB-02", "AB-03"));
  write("tests/native_windows.rs", bind("windows-story", "AB-06"));
  write("tests/everywhere.rs", proves("AB-03", "AB-04") + bind("undeclared-story", "AB-05"));
  write("src/implementation.mjs", "export const value = 1;\n");
  const config = {
    specs: [{ name: "probe", dir: "01-probe" }],
    sources: ["src/**"],
    owners: { probe: ["src/**"] },
    tests: ["tests"],
    results: "evidence",
    windows_native_evidence: { scenarios: ["windows-story"], tests: ["tests/native_windows.rs"], constraints: windows, issues: [] },
    posix_native_evidence: { scenarios: ["native-story"], tests: ["tests/native_posix.rs", "tests/native_direct.rs"], constraints: posix, issues: [] },
  };
  write("semantic/config.json", JSON.stringify(config));
  return { root, sem: join(root, "semantic"), config, specs: loadSpecs(root, join(root, "semantic"), config) };
}

function failures(f) {
  const errors = [];
  check({ ...f, read, fail(where, message) { assert.equal(where, "coverage"); errors.push(message); } });
  return errors;
}
/* The findings about the two declarations, which are what the cases vary; the ordinary findings (an unproved
 * constraint) are asserted once, in the consistent case, and left aside everywhere else. */
const declarationErrors = f => failures(f).filter(message => /native_evidence|proven only by/.test(message));
const list = (title, id) => `${title}-only constraint ${id} in ${title.toLowerCase()}_native_evidence.constraints`
  + ` is not supported solely by ${title}-native evidence`;

test("a constraint whose every proving file is declared native must be listed, for either declaration", t => {
  assert.deepEqual(declarationErrors(project(t)), [
    "AB-01 is proven only by POSIX-native tests (tests/native_posix.rs), so only a Windows host can defer it:"
      + " list it in posix_native_evidence.constraints, or bind a test that runs everywhere",
    "AB-02 is proven only by POSIX-native tests (tests/native_direct.rs), so only a Windows host can defer it:"
      + " list it in posix_native_evidence.constraints, or bind a test that runs everywhere",
    "AB-06 is proven only by Windows-native tests (tests/native_windows.rs), so only a non-Windows host can defer it:"
      + " list it in windows_native_evidence.constraints, or bind a test that runs everywhere",
  ]);
  // AB-03 is also named by a file that runs everywhere, AB-04 and AB-05 only by such files: none is native-only.
  assert.deepEqual(declarationErrors(project(t, { posix: ["AB-01", "AB-02"], windows: ["AB-06"] })), []);
});

test("with both lists complete the check reports the declaration itself nowhere", t => {
  const f = project(t, { posix: ["AB-01", "AB-02"], windows: ["AB-06"] });
  // Only the ordinary finding remains: AB-07 is marked test with nothing proving it.
  assert.deepEqual(failures(f), [
    'module "probe" has 1 constraints marked test with no evidence: AB-07'
      + " (add @proves where a test exists, or change checks to review where none does)",
  ]);
});

test("a listed constraint must be carried by declared-native evidence alone", t => {
  const beside = (posix = [], windows = []) => project(t, { posix: ["AB-01", "AB-02", ...posix], windows: ["AB-06", ...windows] });
  // Named beside a POSIX-native file by a file that runs everywhere: not native-only.
  assert.deepEqual(declarationErrors(beside(["AB-03"])), [`${list("POSIX", "AB-03")}: tests/everywhere.rs is not declared`]);
  // No story proves AB-04; its direct `@proves` is a file that runs everywhere.
  assert.deepEqual(declarationErrors(beside(["AB-04"])), [`${list("POSIX", "AB-04")}: tests/everywhere.rs is not declared`]);
  // A story that proves it is not declared, whatever the files say.
  assert.deepEqual(declarationErrors(beside(["AB-05"])), [`${list("POSIX", "AB-05")}: undeclared-story is not declared`]);
  // Nothing proves AB-07, on either side; a typo names a constraint no spec defines.
  assert.deepEqual(declarationErrors(beside(["AB-07", "ZZ-99"], ["AB-04", "AB-07"])), [
    `${list("POSIX", "AB-07")}: nothing proves it`,
    "posix_native_evidence.constraints lists ZZ-99, which no spec defines",
    `${list("Windows", "AB-04")}: tests/everywhere.rs is not declared`,
    `${list("Windows", "AB-07")}: nothing proves it`,
  ]);
});

test("the repository's own declarations list every native-only constraint", () => {
  // The regression: posix_native_evidence.constraints was empty, so on Windows check.mjs deferred the
  // scenarios while `map.mjs --changed --defer-posix` still blocked TL-17, DV-17, DV-22, DV-27, DV-42,
  // DV-43, DV-47 and DO-12, each proven by POSIX-native files alone. The Windows mirror lists DV-41.
  const config = JSON.parse(read(join(source, "semantic", "config.json")));
  const errors = [];
  check({ root: source, sem: join(source, "semantic"), read, specs: loadSpecs(source, join(source, "semantic"), config),
    fail(where, message) { errors.push(`[${where}] ${message}`); } });
  assert.deepEqual(errors.filter(message => /native_evidence|proven only by/.test(message)), []);
  assert.ok(config.posix_native_evidence.constraints.length > 0, "the POSIX list is not left empty");
  assert.ok(config.windows_native_evidence.constraints.includes("DV-41"), "the Windows mirror keeps DV-41");
});
