#!/usr/bin/env node
/* Rewrite the binding digest of every stale `@scenario <id>@<digest>` test mark to the story's current digest.
 *
 * A test mark binds a scenario to the hash of that story's "经过" and "应该看到" sections. When the story changes —
 * a wording fix, or replacing the text with an original in another language — the binding goes stale and check.mjs
 * refuses the evidence. This tool walks the same marks loadMarks() sees, computes each story's current digest with
 * scenarioBindingDigest(), and rewrites only the digest inside each stale mark. Nothing else in the file is touched.
 *
 *   node .agents/skills/develop-harness/scripts/rebind-scenarios.mjs            report stale bindings; exit 1 if any
 *   node .agents/skills/develop-harness/scripts/rebind-scenarios.mjs --write    rewrite them in place
 *   add --id <scenario-id> (repeatable) to consider only those scenarios
 *   add --json for a machine-readable report
 *
 * Rebinding states "I have read the new story and the test still proves it". It is a reviewer's act: run the tests
 * after --write. A mark whose scenario no longer exists is never rewritten; check.mjs reports it. */
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { loadConfig, loadMarks, loadScenarios, scenarioBindingDigest } from "./lib.mjs";

const { root, config } = loadConfig();   // run from the repository root, like check.mjs and map.mjs
const args = process.argv.slice(2);
const write = args.includes("--write");
const json = args.includes("--json");
const only = new Set(args.flatMap((a, i) => (a === "--id" ? [args[i + 1]] : [])));
const unknown = args.filter((a, i) => !["--write", "--json", "--id"].includes(a) && args[i - 1] !== "--id");
if (unknown.length) { console.error(`unknown argument(s): ${unknown.join(" ")}`); process.exit(2); }

const stories = loadScenarios(root).filter((s) => s.hasFrontMatter && s.meta?.id);
const digestOf = new Map(stories.map((s) => [s.meta.id, scenarioBindingDigest(s)]));
const marks = loadMarks(root, config);
const bindingsSeen = marks.scenarios.flatMap((m) => m.bindings);
if (!bindingsSeen.length) {
  console.error(`no @scenario marks found under config.tests from ${root}; run this from the repository root`);
  process.exit(2);
}

const stale = [];      // { id, file, from, to, index-in-file }
const dangling = [];   // marks naming a scenario that does not exist
const files = new Map();
for (const mark of marks.scenarios) {
  for (const binding of mark.bindings) {
    if (only.size && !only.has(binding.id)) continue;
    const current = digestOf.get(binding.id);
    if (current === undefined) { dangling.push({ id: binding.id, file: mark.file }); continue; }
    if (binding.digest === current) continue;
    stale.push({ id: binding.id, file: mark.file, from: binding.digest, to: current });
  }
}

if (write && stale.length) {
  // Rewrite by token, file by file, so a mark that binds several scenarios keeps its other bindings.
  const byFile = new Map();
  for (const s of stale) byFile.set(s.file, [...(byFile.get(s.file) || []), s]);
  let rewritten = 0;
  for (const [file, list] of byFile) {
    let src = readFileSync(join(root, file), "utf8");
    for (const s of list) {
      // the old digest may be absent (a mark written before the story existed): `@scenario id` followed by space/end
      const token = s.from === null
        ? new RegExp(`(@scenario[ \\t]+(?:[a-z0-9-]+@?\\s+)*?)${s.id}(?![a-z0-9@-])`, "g")
        : new RegExp(`(${s.id})@${s.from}(?![0-9a-fA-F])`, "g");
      const next = s.from === null ? `$1${s.id}@${s.to}` : `$1@${s.to}`;
      src = src.replace(token, next);
    }
    writeFileSync(join(root, file), src);
    rewritten += list.length;
  }
  // verify what was written by re-reading, never trust the replace
  const after = loadMarks(root, config);
  const stillStale = after.scenarios.flatMap((m) => m.bindings).filter((b) => digestOf.has(b.id) && b.digest !== digestOf.get(b.id) && (!only.size || only.has(b.id)));
  if (stillStale.length) {
    console.error(`rebind left ${stillStale.length} binding(s) stale: ${stillStale.map((b) => `${b.id}@${b.digest}`).join(", ")}`);
    process.exit(1);
  }
  if (!json) console.log(`rewrote ${rewritten} binding(s) in ${byFile.size} file(s); all bindings now match their stories. Run the tests.`);
  process.exit(0);
}

if (json) { console.log(JSON.stringify({ stale, dangling }, null, 2)); }
else {
  for (const s of stale) console.log(`${s.file}\n    ${s.id}: ${s.from ?? "(none)"} -> ${s.to}`);
  for (const d of dangling) console.log(`${d.file}\n    ${d.id}: scenario does not exist (not rewritten)`);
  console.log(stale.length || dangling.length
    ? `${stale.length} stale binding(s), ${dangling.length} dangling; re-run with --write to rewrite`
    : "every binding matches its story");
}
process.exit(stale.length ? 1 : 0);
