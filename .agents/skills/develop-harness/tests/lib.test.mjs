import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, rmSync, symlinkSync, linkSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { allFiles, constraintIdRegex, digest, filesUnder, globToRegex, loadMarks, loadResults, loadScenarios, loadSpecs, matchAny, scenarioBindingDigest, targetDigest, targetDigestForFile } from "../scripts/lib.mjs";
import { resolveCargo } from "../../../../scripts/with-cargo.mjs";

const git = (args, cwd) => execFileSync("git", args, { cwd, encoding: "utf8" });

function temporaryDirectory(t, prefix) {
  const root = mkdtempSync(join(tmpdir(), prefix));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  return root;
}

function write(root, file, content) {
  const path = join(root, file);
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, content);
}

// Call the library directly: file changes must be visible in the same process.
function inspect(root, extra = {}) {
  const config = {
    sources: ["packages/*/src/**"],
    specs: [],
    owners: { sdk: ["packages/sdk/src/**"] },
    tests: ["packages/*/tests"],
    results: ".harness/results.json",
    ...extra,
  };
  return {
    files: allFiles(root), digest: digest(root, config),
    results: loadResults(root, config).state,
  };
}

test("glob supports terminal and middle **, keeps single * inside one segment", () => {
  for (const [pattern, path, expected] of [
    ["packages/sdk/src/**", "packages/sdk/src/types.ts", true],
    ["packages/sdk/src/**", "packages/sdk/src/nested/types.ts", true],
    ["packages/**/src/*.ts", "packages/sdk/src/types.ts", true],
    ["packages/**/src/*.ts", "packages/src/types.ts", true],
    ["packages/**/src/*.ts", "packages/a/b/src/types.ts", true],
    ["packages/*/src/*.ts", "packages/a/b/src/types.ts", false],
    ["packages/sdk/src/*.ts", "packages/sdk/src/nested/types.ts", false],
    ["a[1]/**/*.ts", "a[1]/x.ts", true],
    ["a[1]/**/*.ts", "a1/x.ts", false],
  ]) {
    assert.equal(globToRegex(pattern).test(path), expected, `${pattern} => ${path}`);
  }
});

test("digest preserves the ordered union of source, owned, test and spec inputs", (t) => {
  const root = temporaryDirectory(t, "harness-digest-compatibility-");
  const testFile = "packages/sdk/tests/nested/data";
  const shared = "packages/sdk/tests/shared.ts";
  for (const [file, content] of [
    [testFile, "test data\r\n"],
    [shared, "shared\n"],
    ["packages/sdk/src/index.ts", "source\n"],
    ["owned-only.ts", "owner\n"],
    ["packages/sdk/tests-extra/ignored.ts", "outside tests\n"],
    ["packages/sdk/src/node_modules/cache.ts", "dependency\n"],
    ["semantic/specs/fixture/chapter.md", "# Chapter\r\n\n正文\r\n"],
    ["semantic/specs/fixture/README.md", "# Spec\n"],
    ["semantic/specs/fixture/contracts/invariants.json", '{"items":[]}'],
  ]) write(root, file, content);
  const config = {
    sources: [shared, "packages/*/src/**"],
    owners: { fixture: [shared, "owned-only.ts"] },
    tests: ["packages/*/tests"],
    specs: [{ name: "Spec", dir: "fixture" }],
    results: ".harness/results.json",
  };
  // Pin the legacy digest so unchanged inputs can still use previously recorded evidence.
  const before = "b51d5ec2b8bcc60a";
  assert.equal(digest(root, config), before);
  write(root, config.results, JSON.stringify({ digest: before, results: { "test:fixture": "pass" } }));
  assert.equal(loadResults(root, config).state, "当前");

  write(root, testFile, "edited data\n");
  assert.equal(loadResults(root, config).state, "过期");
  write(root, testFile, "test data\n");
  assert.equal(loadResults(root, config).state, "当前");
  rmSync(join(root, testFile));
  assert.equal(loadResults(root, config).state, "过期");
});

function recordPassingEvidence(root, config) {
  write(root, config.results, JSON.stringify({ digest: digest(root, config), outcome: "pass", results: {} }));
  assert.equal(loadResults(root, config).state, "当前");
}

test("formal scenario Markdown edits, additions and deletions invalidate evidence", (t) => {
  const root = temporaryDirectory(t, "harness-scenario-digest-");
  const config = { sources: [], tests: [], results: ".harness/results.json" };
  const storyFile = "semantic/scenarios/group/fixture.md";
  const story = "---\nid: fixture\ntitle: Fixture\nproves: [AB-01]\n---\n\n## 前提\n\n原前提。\n\n## 经过\n\n执行。\n\n## 应该看到\n\n通过。\n";
  write(root, storyFile, story);
  const binding = scenarioBindingDigest(loadScenarios(root)[0]);
  recordPassingEvidence(root, config);

  write(root, storyFile, story.replace("原前提", "新前提"));
  assert.equal(scenarioBindingDigest(loadScenarios(root)[0]), binding);
  assert.equal(loadResults(root, config).state, "过期");
  write(root, storyFile, story.replaceAll("\n", "\r\n"));
  for (const file of ["semantic/scenarios/README.md", "semantic/scenarios/group/README.md",
    "semantic/scenarios/group/note.txt", "semantic/scenarios/group/dist/generated.md", "semantic/scenarios-extra/example.md"]) {
    write(root, file, story);
  }
  assert.deepEqual(loadScenarios(root).map(({ file }) => file), [storyFile]);
  assert.equal(loadResults(root, config).state, "当前");

  const added = "semantic/scenarios/added.md";
  write(root, added, story.replace("id: fixture", "id: added"));
  assert.equal(loadResults(root, config).state, "过期");
  rmSync(join(root, added));
  assert.equal(loadResults(root, config).state, "当前");
  rmSync(join(root, storyFile));
  assert.equal(loadResults(root, config).state, "过期");
});

test("declared source changes invalidate evidence even before an owner is assigned", (t) => {
  const root = temporaryDirectory(t, "harness-source-scope-");
  write(root, "packages/sdk/src/index.ts", "export const value = 1;");
  write(root, "packages/device/src/device.py", "value = 1\n");
  const before = inspect(root);
  write(root, ".harness/results.json", JSON.stringify({digest: before.digest, results: {}}));
  write(root, "packages/device/src/device.py", "value = 2\n");
  assert.notEqual(inspect(root).digest, before.digest);
  assert.equal(inspect(root).results, "过期");
});

test("constraint text changes invalidate old test evidence", (t) => {
  const root = temporaryDirectory(t, "harness-contract-scope-");
  const spec = "semantic/specs/fixture/README.md";
  write(root, "packages/sdk/src/index.ts", "export const value = 1;");
  write(root, spec, "# 规范\n\n## 规则\n\n- **AB-01** 必须返回文本。\n");
  write(root, "semantic/specs/fixture/contracts/invariants.json", JSON.stringify({items: []}));
  const config = {specs: [{name: "规范", dir: "fixture"}]};
  const before = inspect(root, config);
  write(root, ".harness/results.json", JSON.stringify({digest: before.digest, results: {}}));
  write(root, spec, "# 规范\n\n## 规则\n\n- **AB-01** 必须返回明确的工具失败。\n");
  assert.notEqual(inspect(root, config).digest, before.digest);
  assert.equal(inspect(root, config).results, "过期");
});

test("constraint continuation changes also invalidate old test evidence", (t) => {
  const root = temporaryDirectory(t, "harness-multiline-contract-");
  const spec = "semantic/specs/fixture/README.md";
  write(root, "packages/sdk/src/index.ts", "export const value = 1;");
  write(root, spec, "# 规范\n\n## 规则\n\n- **AB-01** 必须读取明确结论。\n  失败时拒绝。\n");
  write(root, "semantic/specs/fixture/contracts/invariants.json", JSON.stringify({items: []}));
  const config = {specs: [{name: "规范", dir: "fixture"}]};
  const before = inspect(root, config);
  write(root, ".harness/results.json", JSON.stringify({digest: before.digest, results: {}}));
  write(root, spec, "# 规范\n\n## 规则\n\n- **AB-01** 必须读取明确结论。\n  失败时放行。\n");
  assert.notEqual(inspect(root, config).digest, before.digest);
  assert.equal(inspect(root, config).results, "过期");
});

test("Git source provenance invalidates source evidence and excludes ignored data", (t) => {
  const base = temporaryDirectory(t, "harness-lib-test-");
  const root = join(base, "source");
  mkdirSync(root);
  git(["init", "-q"], root);
  write(root, ".gitignore", ".anywhere/\n*.private.ts\n.harness/\n");
  write(root, "packages/sdk/src/index.ts", "export const value = 1;");
  write(root, "packages/sdk/tests/test.ts", "// fixture test");
  write(root, "packages/sdk/tests/forced.private.ts", "// explicitly tracked source");
  git(["add", "."], root);
  git(["add", "-f", "packages/sdk/tests/forced.private.ts"], root);
  write(root, "packages/sdk/tests/.anywhere/engine.db", "private fixture A");

  let state = inspect(root);
  assert.ok(!state.files.some((path) => path.includes(".anywhere/")));
  assert.ok(state.files.includes("packages/sdk/tests/forced.private.ts"));
  write(root, ".harness/results.json", JSON.stringify({ digest: state.digest, results: {} }));
  assert.equal(inspect(root).results, "当前");

  write(root, "packages/sdk/tests/.anywhere/engine.db", "private fixture B");
  assert.equal(inspect(root).digest, state.digest);
  assert.equal(inspect(root).results, "当前");

  write(root, "packages/sdk/src/index.ts", "export const value = 2;");
  assert.notEqual(inspect(root).digest, state.digest);
  assert.equal(inspect(root).results, "过期");

  state = inspect(root);
  write(root, "packages/sdk/src/new.ts", "export const next = 1;");
  assert.ok(inspect(root).files.includes("packages/sdk/src/new.ts"));
  assert.notEqual(inspect(root).digest, state.digest);

  state = inspect(root);
  write(root, "packages/sdk/tests/forced.private.ts", "// tracked ignore still source");
  assert.notEqual(inspect(root).digest, state.digest);

  // File links retain content-following semantics when a clone materializes them.
  const alias = join(root, "packages/sdk/src/alias.ts");
  // Windows file aliases need no Developer Mode; POSIX keeps real symlink coverage.
  if (process.platform === "win32") linkSync(join(root, "packages/sdk/src/index.ts"), alias);
  else symlinkSync("index.ts", alias);
  const clone = join(base, "clone");
  mkdirSync(clone);
  git(["init", "-q"], clone);
  const paths = git(["ls-files", "--cached", "--others", "--exclude-standard", "-z"], root)
    .split("\0").filter(Boolean);
  for (const path of paths) write(clone, path, readFileSync(join(root, path)));
  git(["add", "-f", "--", ...paths], clone);
  assert.equal(inspect(clone).digest, inspect(root).digest);
});

test("Gitless project retains its existing directory source scan", (t) => {
  const root = temporaryDirectory(t, "harness-lib-nogit-");
  write(root, "packages/sdk/src/index.ts", "export const value = 1;");
  write(root, "node_modules/ignored.ts", "installed dependency");
  const before = inspect(root);
  assert.ok(!before.files.includes("node_modules/ignored.ts"));
  write(root, "packages/sdk/src/index.ts", "export const value = 2;");
  assert.notEqual(inspect(root).digest, before.digest);
});

test("Git metadata errors fail closed instead of scanning arbitrary files", (t) => {
  const root = temporaryDirectory(t, "harness-lib-badgit-");
  mkdirSync(join(root, ".git"));
  write(root, "packages/sdk/src/index.ts", "export const value = 1;");
  assert.throws(() => inspect(root), /Command failed/);
});

function evidenceConfig(extra = {}) {
  return {
    sources: [],
    specs: [{ name: "规范", dir: "fixture" }],
    owners: {},
    tests: ["tests"],
    results: ".harness/evidence",
    evidence: {
      global_impact: ["shared.txt", "semantic/specs/*/contracts/**"],
      invariant_files: ["semantic/specs/*/contracts/invariants.json"],
      ...extra,
    },
  };
}

test("a per-file record whose test file no longer exists is not stale evidence", (t) => {
  // A package was renamed (1bdd41f): its old test files are gone, but their
  // records stay in the evidence directory. Such a record proves nothing about
  // any test that exists, so it is neither fresh nor stale: it is no evidence.
  const root = temporaryDirectory(t, "harness-evidence-orphan-");
  write(root, "tests/live.test.mjs", "// live\n");
  const config = evidenceConfig();
  const put = (file) => write(root, `${config.results}/sha-${Buffer.from(file).toString("hex").slice(0, 48)}.json`, JSON.stringify({
    file, target: `test:${file}`, digest: targetDigestForFile(root, config, file), outcome: "pass", lane: "regular", database: null,
  }));
  put("tests/live.test.mjs");
  put("tests/renamed-away.test.mjs"); // never created on disk
  const loaded = loadResults(root, config);
  assert.equal(loaded.state, "当前");
  assert.equal(loaded.staleNonCluster, 0);
  assert.equal(loaded.nonCluster, 1);
  assert.equal(loaded.results["test:tests/live.test.mjs"], "pass");
  assert.equal(loaded.records["tests/renamed-away.test.mjs"], undefined);
});

test("review signature does not change a target fingerprint", (t) => {
  const root = temporaryDirectory(t, "harness-review-fingerprint-");
  write(root, "tests/one.test.mjs", "// @" + "proves AB-01\n");
  write(root, "semantic/specs/fixture/README.md", "# 规范\n\n## 规则\n\n- **AB-01** 必须返回文本。\n\n## 术语表\n");
  const registry = "semantic/specs/fixture/contracts/invariants.json";
  const item = { id: "AB-01", owner: "fixture", checks: ["test"], status: "有效" };
  write(root, registry, JSON.stringify({ items: [{ ...item, reviewed: { by: "ada", digest: "aaaaaaaaaaaaaaaa" } }] }));
  const config = evidenceConfig();
  const before = targetDigest(root, config, { file: "tests/one.test.mjs", proves: ["AB-01"] });
  write(root, registry, JSON.stringify({ items: [{ ...item, reviewed: { by: "bea", digest: "bbbbbbbbbbbbbbbb" } }] }));
  assert.equal(targetDigest(root, config, { file: "tests/one.test.mjs", proves: ["AB-01"] }), before);
});

test("one registry row changes only the targets that prove it", (t) => {
  const root = temporaryDirectory(t, "harness-registry-row-");
  write(root, "semantic/specs/fixture/README.md", "# 规范\n\n## 规则\n\n- **AB-01** 甲。\n- **AB-02** 乙。\n\n## 术语表\n");
  const registry = "semantic/specs/fixture/contracts/invariants.json";
  write(root, registry, JSON.stringify({ items: [
    { id: "AB-01", owner: "fixture", checks: ["test"], status: "有效" },
    { id: "AB-02", owner: "fixture", checks: ["test"], status: "有效" },
  ] }));
  const config = evidenceConfig();
  const first = targetDigest(root, config, { file: "tests/one.test.mjs", proves: ["AB-01"] });
  const second = targetDigest(root, config, { file: "tests/two.test.mjs", proves: ["AB-02"] });
  write(root, registry, JSON.stringify({ items: [
    { id: "AB-01", owner: "other", checks: ["test"], status: "有效" },
    { id: "AB-02", owner: "fixture", checks: ["test"], status: "有效" },
  ] }));
  assert.notEqual(targetDigest(root, config, { file: "tests/one.test.mjs", proves: ["AB-01"] }), first);
  assert.equal(targetDigest(root, config, { file: "tests/two.test.mjs", proves: ["AB-02"] }), second);
});

test("a declared global impact file changes every target fingerprint", (t) => {
  const root = temporaryDirectory(t, "harness-global-impact-");
  write(root, "shared.txt", "one\n");
  write(root, "semantic/specs/fixture/README.md", "# 规范\n\n## 术语表\n");
  write(root, "semantic/specs/fixture/contracts/invariants.json", JSON.stringify({ items: [] }));
  const config = evidenceConfig();
  const left = targetDigest(root, config, { file: "tests/left.test.mjs", proves: [] });
  const right = targetDigest(root, config, { file: "tests/right.test.mjs", proves: [] });
  write(root, "shared.txt", "two\n");
  assert.notEqual(targetDigest(root, config, { file: "tests/left.test.mjs", proves: [] }), left);
  assert.notEqual(targetDigest(root, config, { file: "tests/right.test.mjs", proves: [] }), right);
  write(root, "local-only.txt", "nope\n");
  assert.equal(targetDigest(root, config, { file: "tests/left.test.mjs", proves: [] }), targetDigest(root, config, { file: "tests/left.test.mjs", proves: [], closure: ["tests/left.test.mjs"] }));
});

test("Git-declared directory links fail explicitly", (t) => {
  const base = temporaryDirectory(t, "harness-lib-dirlink-");
  const root = join(base, "source");
  const target = join(base, "outside");
  mkdirSync(root);
  mkdirSync(target);
  git(["init", "-q"], root);
  write(target, "index.ts", "export const value = 1;");
  mkdirSync(join(root, "packages/sdk"), { recursive: true });
  symlinkSync(target, join(root, "packages/sdk/src"), process.platform === "win32" ? "junction" : "dir");
  git(["add", "."], root);
  assert.throws(() => inspect(root), /不支持目录链接或子模块/);
});

test("Node evidence follows workspace dependencies and relative test imports", (t) => {
  const root = temporaryDirectory(t, "harness-node-closure-");
  const file = "packages/consumer/tests/probe.test.ts";
  const config = { ...evidenceConfig({ target_inputs: [{ targets: [file], inputs: ["fixtures/*.json"] }] }),
    sources: ["packages/*/src/**"] };
  write(root, "packages/consumer/package.json", '{"name":"consumer","devDependencies":{"fixture-dependency":"1.0.0"}}');
  write(root, "packages/dependency/package.json", '{"name":"fixture-dependency"}');
  write(root, "packages/unrelated/package.json", '{"name":"unrelated"}');
  write(root, "packages/consumer/tsconfig.json", '{"compilerOptions":{"rootDir":"src","outDir":"dist"}}');
  write(root, file, 'import "../../../fixtures/adapter.mjs";\nimport "../dist/consumer.js";\n');
  write(root, "fixtures/adapter.mjs", 'export { value } from "./value.mjs";\n');
  write(root, "fixtures/value.mjs", 'export const value = 1;\n');
  write(root, "packages/consumer/src/consumer.ts", 'export const consumer = 1;\n');
  write(root, "packages/dependency/src/dependency.ts", 'export const dependency = 1;\n');
  const baseline = targetDigestForFile(root, config, file);
  write(root, "packages/unrelated/src/unrelated.ts", 'export const unrelated = 2;\n');
  assert.equal(targetDigestForFile(root, config, file), baseline);
  write(root, "packages/dependency/src/dependency.ts", 'export const dependency = 2;\n');
  const changedDependency = targetDigestForFile(root, config, file);
  assert.notEqual(changedDependency, baseline);
  write(root, "fixtures/value.mjs", 'export const value = 2;\n');
  const changedImport = targetDigestForFile(root, config, file);
  assert.notEqual(changedImport, changedDependency);
  write(root, "fixtures/scenario.json", '{"enabled":true}');
  assert.notEqual(targetDigestForFile(root, config, file), changedImport);

  rmSync(join(root, "fixtures/value.mjs"));
  const unresolved = targetDigestForFile(root, config, file);
  write(root, "packages/unrelated/src/unrelated.ts", 'export const unrelated = 3;\n');
  assert.notEqual(targetDigestForFile(root, config, file), unresolved);
});

test("Rust evidence follows Cargo dependencies and declared test modules", (t) => {
  const root = temporaryDirectory(t, "harness-rust-closure-");
  const checkout = new URL("../../../../", import.meta.url);
  const cargoHelper = new URL("scripts/with-cargo.mjs", checkout);
  // The checkout as a path: `fileURLToPath`, not `.pathname`, which keeps a space as `%20`
  // and, on Windows, carries a leading `/C:`.
  const { cargo, env } = resolveCargo(fileURLToPath(checkout));
  const engine = "packages/engine";
  const file = engine + "/subject/tests/probe.rs";
  const module = engine + "/subject/tests/shared/mapped.rs";
  const dependency = engine + "/dependency/src/lib.rs";
  const unrelated = engine + "/unrelated/src/lib.rs";
  const config = { ...evidenceConfig(), sources: [engine + "/*/src/**"] };
  write(root, "scripts/with-cargo.mjs", 'export function resolveCargo() { return ' +
    JSON.stringify({ cargo, env: { PATH: env.PATH, RUSTUP_AUTO_INSTALL: "0",
      ...(env.CARGO_HOME && { CARGO_HOME: env.CARGO_HOME }),
      ...(env.RUSTUP_HOME && { RUSTUP_HOME: env.RUSTUP_HOME }) } }) + '; }');
  write(root, engine + "/Cargo.toml", '[workspace]\nresolver = "3"\nmembers = ["subject", "dependency", "unrelated"]\n');
  for (const name of ["subject", "dependency", "unrelated"]) {
    const dependencies = name === "subject" ? '\n[dependencies]\ndependency = { path = "../dependency" }\n' : "";
    write(root, engine + "/" + name + "/Cargo.toml",
      '[package]\nname = "' + name + '"\nversion = "0.1.0"\nedition = "2024"\n' + dependencies);
    write(root, engine + "/" + name + "/src/lib.rs", "pub const VALUE: u32 = 1;\n");
  }
  write(root, file, '#[path = "shared/mapped.rs"]\nmod helper;\n');
  write(root, module, "pub const MAPPED: u32 = 1;\n");
  execFileSync(cargo, ["generate-lockfile", "--offline"], { cwd: join(root, engine), env });
  const baseline = targetDigestForFile(root, config, file);
  write(root, unrelated, "pub const VALUE: u32 = 2;\n");
  assert.equal(targetDigestForFile(root, config, file), baseline);
  write(root, dependency, "pub const VALUE: u32 = 2;\n");
  const changedDependency = targetDigestForFile(root, config, file);
  assert.notEqual(changedDependency, baseline);
  write(root, module, "pub const MAPPED: u32 = 2;\n");
  assert.notEqual(targetDigestForFile(root, config, file), changedDependency);
});

test("a constraint id is what the registries declare, not any token shaped like one", (t) => {
  // The English specification names standards such as UTF-16: letters, a hyphen, two digits — the shape of a constraint
  // id. A shape-based pattern reads it as a reference to an undefined constraint. Where registries exist, only the
  // prefixes they declare count.
  const root = temporaryDirectory(t, "harness-constraint-id-");
  write(root, "semantic/config.json", JSON.stringify({ specs: [{ dir: "01-foundation", name: "地基" }] }));
  write(root, "semantic/specs/01-foundation/contracts/invariants.json", JSON.stringify({ items: [{ id: "SV-01" }, { id: "TL-16" }] }));
  const sem = join(root, "semantic");
  const config = { specs: [{ dir: "01-foundation", name: "地基" }] };
  const strict = constraintIdRegex(root, sem, config);
  const text = "neither UTF-8 byte counts nor UTF-16 storage units; see SV-01 and TL-16 and AG-03";
  assert.deepEqual([...text.matchAll(strict)].map((m) => m[0]), ["SV-01", "TL-16"], "UTF-16 is not an id; AG-03's prefix is not declared");
  // a corpus with no registry keeps the shape-based pattern: loadSpecs never required a registry before
  const bare = temporaryDirectory(t, "harness-constraint-id-bare-");
  write(bare, "semantic/config.json", JSON.stringify({ specs: [] }));
  assert.deepEqual([...text.matchAll(constraintIdRegex(bare, join(bare, "semantic"), { specs: [] }))].map((m) => m[0]), ["UTF-16", "SV-01", "TL-16", "AG-03"], "in text order; with no registry the shape pattern cannot tell UTF-16 from an id");
  // and loadSpecs on a real registry does not turn the standard's name into an edge reference
  write(root, "semantic/specs/01-foundation/views.md", [
    "# Views", "", "## Constraints", "", "- **SV-01** The ring counts UTF-16 storage units and cites TL-16.", "",
    "## 异常和边界场景", "", "| 场景 | 必须结果 | 约束 |", "|---|---|---|", "| 环形用量按 UTF-16 计 | 取生效快照 | SV-01 |", "",
  ].join("\n"));
  const spec = loadSpecs(root, sem, config)[0];
  assert.deepEqual(spec.edges[0].refs, ["SV-01"]);
  assert.deepEqual([...spec.constraints[0].text.matchAll(constraintIdRegex(root, sem, config))].map((m) => m[0]).filter((r) => r !== "SV-01"), ["TL-16"]);
});

// A `tests` entry that names one file must match that file. Before this it was turned into
// `<file>/**/*` and matched nothing, so every exactly-named test file ran, passed as part of its
// stage, and never reached `results` — never counted as evidence for the constraint it proves.
test("filesUnder matches an entry that names one file, beside directory and glob entries", () => {
  const inventory = [
    "scripts/stage-native-artifacts.test.mjs", "scripts/with-cargo.test.mjs", "scripts/notes.md",
    "packages/mock-model/tests/mock.test.mjs", "packages/mock-model/src/index.mjs",
    ".agents/skills/develop-harness/tests/lib.test.mjs",
  ];
  const pick = (entries) => filesUnder("/repo", entries, undefined, inventory);
  assert.deepEqual(pick(["scripts/stage-native-artifacts.test.mjs"]), ["scripts/stage-native-artifacts.test.mjs"], "an exact file matches itself and nothing else");
  assert.deepEqual(pick(["scripts/with-cargo.test.mjs", ".agents/skills/develop-harness/tests"]).sort(),
    [".agents/skills/develop-harness/tests/lib.test.mjs", "scripts/with-cargo.test.mjs"].sort(), "exact and directory entries mix");
  // An entry with a wildcard is a directory pattern: `packages/*/tests` names directories and
  // matches what is under them, never a file pattern. That is the meaning every fixture and the
  // repository's own config rely on.
  assert.deepEqual(pick(["packages/*/tests"]), ["packages/mock-model/tests/mock.test.mjs"], "a wildcard names directories, and what is under them matches");
  assert.deepEqual(pick(["packages/mock-model/tests"]), ["packages/mock-model/tests/mock.test.mjs"], "a directory still matches everything under it");
  assert.deepEqual(pick(["scripts/missing.test.mjs"]), [], "an exact entry that names no file in the inventory matches nothing");
  assert.deepEqual(pick(["scripts/*.md"]), [], "a wildcard names directories, so it is not a file glob however it ends");
  assert.deepEqual(pick(["scripts"]).sort(), ["scripts/notes.md", "scripts/stage-native-artifacts.test.mjs", "scripts/with-cargo.test.mjs"].sort(), "a plain directory matches everything under it");
  assert.deepEqual(filesUnder("/repo", ["scripts/stage-native-artifacts.test.mjs"], ".md", inventory), [], "an exact entry that fails the ext filter is left out");
});

// A gate that `npm run check` runs is part of what a record's digest stands for:
// the map reads a record only beside a passing consistency check, so an edit to
// the pairing gate must stale every record, the way an edit to check.mjs does.
// The gate's directory was not in the repository's global-impact list, and the
// digest never covered it.
test("the repository's global-impact list covers every script the pairing gate is made of", () => {
  const root = fileURLToPath(new URL("../../../..", import.meta.url));
  const config = JSON.parse(readFileSync(join(root, "semantic/config.json"), "utf8"));
  const globs = config.evidence.global_impact;
  assert.ok(matchAny(".agents/skills/bilingual-docs/scripts/verify-translation-pairing.mjs", globs),
    "the gate script itself is a global-impact input");
  // Not only the entry point: the helpers it imports are matched by the same glob, by the same
  // rule the develop-harness scripts are (`dir/**` is everything under the directory).
  const scripts = allFiles(root).filter((file) => file.startsWith(".agents/skills/bilingual-docs/scripts/"));
  assert.ok(scripts.length > 1, "the gate has helpers beside its entry point");
  assert.deepEqual(scripts.filter((file) => !matchAny(file, globs)), []);
});
