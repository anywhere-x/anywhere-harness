import assert from "node:assert/strict";
import { cpSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { spawnSync } from "node:child_process";
import { tmpdir } from "node:os";
import { join, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import check from "./translation-pairing.mjs";

/* The pairing extension, driven over the real tree and over a throwaway repository that holds a copy of the
 * gate. The gate resolves the repository root from its own location, so a fixture that wants the gate to read
 * its own corpus copies the gate's scripts beside that corpus; nothing here reads or writes the real corpus
 * except read-only. */
const root = fileURLToPath(new URL("../../", import.meta.url)).replace(/[\\/]$/, "");
const GATE_SCRIPTS = ".agents/skills/bilingual-docs/scripts";

function run(at) {
  const failures = [];
  const summary = check({ root: at, fail: (where, message) => failures.push(`[${where}] ${message}`) });
  return { failures, summary };
}

test("the real corpus passes and the gate's own summary line is the extension's", () => {
  const { failures, summary } = run(root);
  assert.deepEqual(failures, []);
  // The same line `npm run check:i18n` prints, so a person reading either output sees the same count.
  const gate = spawnSync(process.execPath, [join(root, GATE_SCRIPTS, "verify-translation-pairing.mjs")], { cwd: root, encoding: "utf8" });
  assert.equal(gate.status, 0, gate.stderr);
  assert.equal(summary, gate.stdout.trim().split(/\r?\n/).at(-1));
  assert.match(summary, /verify-translation-pairing[:：].*\d+ .*一致/);
});

/* A throwaway repository: the gate's scripts copied beside a corpus of one pair, with the manifest naming
 * that corpus alone. */
function fixture(t, { en, zh } = {}) {
  const at = mkdtempSync(join(tmpdir(), "translation-pairing-"));
  t.after(() => rmSync(at, { recursive: true, force: true }));
  mkdirSync(join(at, GATE_SCRIPTS), { recursive: true });
  for (const name of readdirSync(join(root, GATE_SCRIPTS))) cpSync(join(root, GATE_SCRIPTS, name), join(at, GATE_SCRIPTS, name));
  writeFileSync(join(at, GATE_SCRIPTS, "translation-pairing.manifest.json"), JSON.stringify({ scope: ["docs/"], excluded: [], noSourceSwitcher: [] }));
  mkdirSync(join(at, "docs"));
  const EN = "# Title\n\nEnglish | [中文](doc.zh.md)\n\nIntro.\n";
  const ZH = "# 标题\n\n[English](doc.md) | 中文\n\n引言。\n";
  writeFileSync(join(at, "docs/doc.md"), en ?? EN);
  writeFileSync(join(at, "docs/doc.zh.md"), zh ?? ZH);
  const record = () => spawnSync(process.execPath, [join(at, GATE_SCRIPTS, "verify-translation-pairing.mjs"), "--write", "docs/doc.md"], { cwd: at, encoding: "utf8" });
  return { at, record };
}

test("a drifted pair fails the check with the gate's own lines, one finding per line", t => {
  const { at, record } = fixture(t);
  assert.equal(record().status, 0);
  assert.deepEqual(run(at).failures, []);
  // The Chinese side changes alone: the recorded section no longer matches, which is how a pair drifts.
  writeFileSync(join(at, "docs/doc.zh.md"), "# 标题\n\n[English](doc.md) | 中文\n\n引言改了。\n");
  const { failures, summary } = run(at);
  assert.equal(summary, undefined, "a failing gate yields no summary");
  const gate = spawnSync(process.execPath, [join(at, GATE_SCRIPTS, "verify-translation-pairing.mjs")], { cwd: at, encoding: "utf8" });
  assert.equal(gate.status, 1);
  assert.deepEqual(failures, gate.stderr.trim().split(/\r?\n/).map((line) => `[translation pairing] ${line.trim()}`));
  assert.ok(failures.length >= 2, "the gate's heading and at least one finding");
  assert.ok(failures.some((line) => line.includes("docs/doc.i18n.yaml")), "the finding names the record that drifted");
});

/* The manifest names scenarios one file at a time, so a scenario left off it had no pair and nothing reported
 * it: the gate checked only what the manifest listed, so "0 missing" said nothing about the directory.
 * semantic/scenarios/patch-add-marker.md sat that way — bound to two tests, Chinese-only, invisible — and two more
 * (terminal-runtime-ended, ai-review-criteria-three-questions) sat with a .zh.md and no record. The gate now holds the
 * directory to the manifest; this holds the gate to the source tree, so a rule that silently stopped scanning reads
 * as a broken scan and not as a clean tree. Same shape as the dead-binary check in scripts/cluster-selection.test.mjs. */
const SCENARIOS = join(root, "semantic/scenarios");
const walk = (dir) => readdirSync(dir, { withFileTypes: true }).flatMap((e) => e.isDirectory() ? walk(join(dir, e.name)) : [join(dir, e.name)]);
const rel = (abs) => abs.slice(root.length + 1).split(sep).join("/");

test("every English scenario under semantic/scenarios/ is listed in the pairing manifest's scope or excluded", async () => {
  const manifest = JSON.parse(readFileSync(join(root, GATE_SCRIPTS, "translation-pairing.manifest.json"), "utf8"));
  const { scopePredicate } = await import(new URL("../../.agents/skills/bilingual-docs/scripts/pairing.mjs", import.meta.url));
  const inScope = scopePredicate(manifest);
  const excluded = new Set(manifest.excluded);
  const english = walk(SCENARIOS).map(rel).filter((f) => f.endsWith(".md") && !f.endsWith(".zh.md") && !f.endsWith("/README.md"));
  assert.ok(english.length > 0, "no scenario found: the scan is broken, not the tree clean");
  const unlisted = english.filter((f) => !inScope(f) && !excluded.has(f));
  assert.deepEqual(unlisted, [], `scenarios the pairing gate never verifies:\n${unlisted.join("\n")}\nAdd each to scope in .agents/skills/bilingual-docs/scripts/translation-pairing.manifest.json and record it with --write, or name it in excluded with a reason.`);
  // Every scenario the manifest lists under the directory is a scenario that exists: a stale entry would be a
  // file the gate counts and the directory no longer holds.
  const stale = manifest.scope.filter((f) => f.startsWith("semantic/scenarios/") && f.endsWith(".md") && !english.includes(f));
  assert.deepEqual(stale, [], `manifest scope entries under semantic/scenarios/ that are not on disk:\n${stale.join("\n")}`);
  // The catch is not vacuous: the known escapes are now listed, and a listed scenario is a whole pair.
  for (const id of ["patch-add-marker", "terminal-runtime-ended", "ai-review-criteria-three-questions"]) {
    const file = `semantic/scenarios/${id}.md`;
    assert.ok(inScope(file), `${file} is in scope`);
    assert.ok(existsSync(join(root, file.replace(/\.md$/, ".zh.md"))), `${id}: Chinese side present`);
    assert.ok(existsSync(join(root, file.replace(/\.md$/, ".i18n.yaml"))), `${id}: record present`);
  }
});

test("an unpaired document fails with the gate's own line, and a missing gate is reported as not having run", t => {
  const { at } = fixture(t);
  // A document in scope without its counterpart: the gate exits 1 on the missing pair.
  writeFileSync(join(at, "docs/lonely.md"), "# Lonely\n\nNo counterpart.\n");
  assert.ok(run(at).failures.some((line) => line.includes("docs/lonely.md")), run(at).failures.join("\n"));
  // No gate at all: the extension says the gate did not run rather than passing on an empty verdict, and
  // does not hand over the interpreter's module-not-found text as if it were the gate's finding.
  const bare = mkdtempSync(join(tmpdir(), "translation-pairing-bare-"));
  t.after(() => rmSync(bare, { recursive: true, force: true }));
  const missing = run(bare);
  assert.equal(missing.summary, undefined);
  assert.deepEqual(missing.failures, [`[translation pairing] the pairing gate did not run: ${GATE_SCRIPTS}/verify-translation-pairing.mjs is missing`]);
});
