#!/usr/bin/env node
/* Text views and JSON output for the semantic map; the map itself is computed on demand by model.mjs.
 * Run from the repo root:
 *   map.mjs                         implementation progress per module + open issues
 *   map.mjs --json                  the whole map; format in schemas/semantic-map.schema.json
 *   map.mjs --all                   list every constraint
 *   map.mjs <id…>                   look at just these constraints
 *   map.mjs --index                 spec index: one line per file, section and constraint
 *   map.mjs --changed [--base ref] [--defer-windows | --defer-posix] <file…>   affected area and blockers; exit code 1 when blocked
 *   map.mjs --digest                current code digest
 *   map.mjs --scenario-results     final digest and scenario verdicts from per-file results on stdin
 *   map.mjs --digest <scenario id>  the current binding digest of that scenario
 *   map.mjs --review <id> --by <reviewer>    record one manual review
 *   add --lang zh-CN | --lang en (or set DEVELOP_HARNESS_LANG / ANYWHERE_LANG / LANG) to switch the prose around the data
 *
 * Status and state values shown here are the map's contract values (see schemas/semantic-map.schema.json), so
 * they keep the spelling the schema pins; the surrounding text is output prose. */
import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { allFiles, changedConstraintIds, digest, loadConfig, loadMarks, loadResults, loadScenarios, loadSpecs, matchAny, read, scenarioBindingDigest, scenarioResult, scenarioTests, sha } from "./lib.mjs";
import { buildMap, displayNames, stateOf } from "./model.mjs";
import { messages, resolveLang, withoutLangFlag } from "./i18n.mjs";
/* Contract lines of the `--changed` gate. People, references/verify.md and AGENTS.md key off these exact
 * spellings ("no blockers" is the release condition), so unlike surrounding prose they never change with
 * --lang: they are fixed English here, the same way --json is fixed. Do not move them into i18n.mjs.
 * For the same reason every name --changed prints (spec, owner, state, edge key) keeps its contract spelling:
 * a blocker is identified by it. English display names apply to the views people read: --index, the progress
 * table and the per-constraint output. --json is never translated. */
const GATE = {
  openIssue: "open issue",
  windowsPending: "Windows native evidence pending",
  posixPending: "POSIX native evidence pending",
  edgeWithoutScenario: "edge scenario has no scenario proving it: ",
  consistencyCheckFailed: "consistency check failed; affected-area approval is unavailable",
  noModulesInvolved: "none",
  evidenceEmpty: "The evidence store is empty. Run ",
  evidenceEmptyTail: " to build evidence.",
  noBlockers: "no blockers",
  blockersCount: "blockers:",
  affectedArea: "${direct} constraints changed directly; modules: ${modules}; ${total} constraints in the affected area",
};

const { root, sem, config } = loadConfig();
const args = withoutLangFlag(process.argv.slice(2));
const lang = resolveLang(process.argv.slice(2));
const t = messages(lang);
const names = displayNames(config, lang);
const flag = (name) => args.includes(name);
const value = (name) => (args.includes(name) ? args[args.indexOf(name) + 1] : undefined);
const positional = args.filter((a, i) => !a.startsWith("--") && !["--base", "--by"].includes(args[i - 1]));

if (flag("--digest")) {
  const id = value("--digest");
  if (id && !id.startsWith("--")) {
    const story = loadScenarios(root).find((s) => s.hasFrontMatter && s.meta.id === id);
    if (!story) fail1(`no such scenario ${id}`);
    console.log(scenarioBindingDigest(story));
  } else console.log(digest(root, config));
  process.exit(0);
}

// The runner sends the real per-file results. Read bindings before checking the final input fingerprint.
if (flag("--scenario-results")) {
  const { results, not_applicable: notApplicable } = JSON.parse(readFileSync(0, "utf8"));
  const inventory = allFiles(root);
  const held = scenarioTests(loadMarks(root, config, inventory), loadScenarios(root, inventory));
  const scenarios = {};
  for (const [id, files] of held) {
    const verdict = scenarioResult(files, results, notApplicable);
    if (verdict) scenarios[`scenario:${id}`] = verdict;
  }
  await new Promise((done) => process.stdout.write(JSON.stringify({ digest: digest(root, config), results: scenarios }) + "\n", done));
  process.exit(0);
}

if (flag("--review-pending")) {
  const pending = loadSpecs(root, sem, config).flatMap(spec => spec.constraints.flatMap(c => {
    const item = spec.invariants.items.find(i => i.id === c.id);
    if (c.abolished || !item?.checks?.includes("review") || item.reviewed?.digest === sha(c.text)) return [];
    const first = sha(c.text.split("\n")[0]);
    const basis = !item.reviewed ? t.basisNoRecord : item.reviewed.digest === first && c.text.includes("\n")
      ? t.basisAlgorithm : t.basisTextChange;
    return [{ c, item, first, basis }];
  }));
  console.log(`# ${t.reviewPending}${t.reviewPendingSep}${pending.length} ${t.reviewPendingItems}\n\n${t.reviewReadOnly}\n`);
  for (const { c, item, first, basis } of pending) {
    console.log(`## ${c.id}\n\n${t.reviewSource}${c.file}:${c.startLine}\n${t.reviewBasis}${basis}\n${t.reviewOldBy}${item.reviewed?.by || t.noneValue}\n${t.reviewOldDigest}${item.reviewed?.digest || t.noneValue}\n${t.reviewFirstDigest}${first}\n${t.reviewFullDigest}${sha(c.text)}\n\n\`\`\`\`text\n${c.text}\n\`\`\`\`\n`);
  }
  process.exit(0);
}

if (flag("--review")) {
  const id = value("--review");
  const by = value("--by");
  const specs = loadSpecs(root, sem, config);
  const spec = specs.find((s) => s.constraints.some((c) => c.id === id));
  const c = spec?.constraints.find((x) => x.id === id);
  const item = spec?.invariants.items.find((x) => x.id === id);
  if (!c || c.abolished) fail1(`no such active constraint ${id}`);
  if (!item.checks.includes("review")) fail1(`${id} is not a manual-review constraint`);
  if (!by) fail1("name the reviewer with --by");
  item.reviewed = { by, digest: sha(c.text) };
  writeFileSync(spec.invPath, JSON.stringify(spec.invariants, null, 2) + "\n");
  console.log(`recorded: ${id} reviewed by ${by}`);
  process.exit(0);
}

const deferWindows = flag("--defer-windows");
if (deferWindows && (!flag("--changed") || process.platform === "win32" || !config.windows_native_evidence)) {
  fail1("--defer-windows requires --changed, declared Windows evidence and a non-Windows host");
}
// The mirror image, for a Windows host: POSIX-only evidence put off explicitly, never by the host alone.
const deferPosix = flag("--defer-posix");
if (deferPosix && (!flag("--changed") || process.platform !== "win32" || !config.posix_native_evidence)) {
  fail1("--defer-posix requires --changed, declared POSIX evidence and a Windows host");
}
if (deferWindows && deferPosix) fail1("--defer-windows and --defer-posix are each for the other's host; give one");

let gates = "未运行";
let extensionResults;
let deferred = [];
if (!flag("--index")) {
  const checkArgs = [join(import.meta.dirname, "check.mjs"), "--json"];
  if (deferWindows) checkArgs.push("--defer-windows");
  if (deferPosix) checkArgs.push("--defer-posix");
  const result = spawnSync(process.execPath, checkArgs, { cwd: root, encoding: "utf8" });
  gates = "fail";
  try {
    const receipt = JSON.parse(result.stdout);
    if ((result.status === 0 || result.status === 1) && receipt.extensions && Array.isArray(receipt.errors)) {
      extensionResults = receipt.extensions;
      deferred = receipt.deferred || [];
      if (result.status === 0 && receipt.errors.length === 0) gates = "pass";
    }
  } catch {
    // A missing receipt cannot prove any extension ran.
    extensionResults = undefined;
  }
}
const map = await buildMap({ root, sem, config, gates, extensionResults });
const byId = new Map(map.constraints.map((c) => [c.id, c]));
const live = map.constraints.filter((c) => c.status === "有效");
const openIssues = map.issues.filter((i) => i.status === "未解决");
const followUps = map.issues.filter((i) => i.status === "待完善");
const moduleOf = new Map(map.modules.map((m) => [m.name, m]));

if (flag("--json")) {
  await new Promise((done) => process.stdout.write(JSON.stringify(map, null, 2) + "\n", done));
  process.exit(0);
}

if (flag("--index")) {
  map.specs.forEach((s) => {
    console.log(`# ${names.spec(s.name)} (${s.dir})`);
    s.files.forEach((f) => {
      console.log(`\n## ${f.file} "${f.title}"`);
      let section = "";
      live
        .filter((c) => c.file === f.file)
        .forEach((c) => {
          if (c.section !== section) console.log(`### ${(section = c.section)}`);
          console.log(`- ${c.id} ${firstSentence(c.text)}`);
        });
    });
    console.log("");
  });
  process.exit(0);
}

/* ---------- learning-pack material ---------- */
/* ---------- affected area and blockers ---------- */
if (flag("--changed")) {
  const base = value("--base") || "HEAD";
  const specFiles = new Set(map.specs.flatMap((s) => s.files.map((f) => f.file)));
  const direct = new Set();
  const modules = new Set();
  for (const f of positional) {
    const isChapter = specFiles.has(f) || config.specs.some(s =>
      f.startsWith(`semantic/specs/${s.dir}/`) && !f.slice(`semantic/specs/${s.dir}/`.length).includes("/") && f.endsWith(".md"));
    if (isChapter) gitDiffIds(base, f).forEach((id) => direct.add(id));
    map.modules.filter((m) => matchAny(f, m.paths)).forEach((m) => modules.add(m.name));
  }
  const area = live.filter((c) => direct.has(c.id) || modules.has(c.owner));
  const areaIds = new Set(area.map((c) => c.id));
  printFollowUps(followUps.filter((issue) => issue.refs.some((id) => areaIds.has(id))));
  const started = (owner) => moduleOf.get(owner)?.started;
  const blocking = [];
  const reminders = [];
  const release = flag("--release");
  // The declaration of the deferral that was chosen, whichever it is: its tests are the ones no record
  // is expected on this host. Windows-native off Windows, POSIX-native on Windows.
  const declaration = deferWindows ? config.windows_native_evidence : deferPosix ? config.posix_native_evidence : {};
  const pendingLine = deferPosix ? GATE.posixPending : GATE.windowsPending;
  const deferredHeader = deferPosix ? t.posixDeferred : t.windowsDeferred;
  const scenarioById = new Map(map.scenarios.map(scenario => [scenario.id, scenario]));
  const loaded = loadResults(root, config);
  const evidenceOnHost = (evidence) => {
    const { source, ref, result } = evidence;
    if (result !== "未运行" && result !== "缺测试") return evidence;
    const nativeTests = new Set(declaration.tests ?? []);
    if (source === "test") return nativeTests.has(ref) ? null : evidence;
    if (source !== "scenario" || !(declaration.scenarios ?? []).includes(ref)) return evidence;
    const tests = scenarioById.get(ref)?.tests || [];
    const missingNative = tests.filter(file => nativeTests.has(file)
      && loaded.results?.[`test:${file}`] === undefined);
    if (!missingNative.length) return tests.length ? evidence : null;
    const remaining = tests.filter(file => !missingNative.includes(file));
    if (!remaining.length) return null;
    // A mixed scenario still needs current, successful results for every
    // shared test. Only the missing declared-native portion is deferred.
    return remaining.every(file => loaded.results?.[`test:${file}`] === "pass")
      ? { ...evidence, result: "pass" } : evidence;
  };
  if (gates !== "pass") blocking.push(GATE.consistencyCheckFailed);
  for (const issue of openIssues.filter(i => i.refs.some(id => areaIds.has(id)))) {
    const message = `${GATE.openIssue} ${issue.id} (${issue.kind}): ${issue.file}`;
    if ((declaration.issues ?? []).includes(issue.id)) deferred.push(message);
    else blocking.push(message);
  }
  area.filter((c) => started(c.owner) && c.state !== "闭环").forEach((c) => {
    const scoped = c.evidence.map(evidenceOnHost);
    const retained = scoped.filter(Boolean);
    const deferredForConstraint = scoped.some((evidence, index) => evidence !== c.evidence[index]);
    const state = deferredForConstraint ? stateOf(c.checks, retained) : c.state;
    // Put off whole: the declaration lists the id, and everything kept here passes — for every check
    // other than `test` that means at least one passing evidence, so a review that was never
    // recorded, or is due again, still blocks on every host, and a failing gate too. What is left
    // missing is then only the native test evidence deferred above. The rule used to require `test`
    // to be the only check, so N-02 (review + test, proven by POSIX-native files alone) was listed as
    // deferred and blocked at the same time on Windows.
    const passes = (evidence) => evidence.result === "pass";
    const missingNativeOnly = (declaration.constraints ?? []).includes(c.id)
      && retained.every(passes)
      && c.checks.every((kind) => kind === "test" || retained.some((evidence) => evidence.check === kind && passes(evidence)));
    if (deferredForConstraint) deferred.push(`${c.id} (${c.owner}) ${pendingLine}`);
    if (state === "闭环" || (deferredForConstraint && missingNativeOnly)) return;
    if (state === "待集群验证" && !release) reminders.push(`${c.id} (${c.owner}) ${t.clusterPending}`);
    else blocking.push(`${c.id} (${c.owner}) ${state}`);
  });
  map.edges
    .filter((e) => e.refs.some((r) => areaIds.has(r) && started(byId.get(r)?.owner)) && !e.scenarios.length)
    .forEach((e) => blocking.push(`${GATE.edgeWithoutScenario}${e.key}`));
  for (const block of exclusiveClusterBlocks(config, positional, loaded.records || {})) blocking.push(block);
  console.log(GATE.affectedArea.replace("${direct}", direct.size).replace("${modules}", [...modules].join(", ") || GATE.noModulesInvolved).replace("${total}", area.length));
  if (deferred.length) {
    console.log(deferredHeader);
    deferred.forEach(item => console.log(`- ${item}`));
  }
  if (reminders.length) {
    console.log(t.clusterPendingNote);
    reminders.forEach((item) => console.log(`- ${item}`));
  }
  if (loaded.state === "无" && blocking.length && config.evidence?.bootstrap_command) {
    console.log(`${GATE.evidenceEmpty} ${config.evidence.bootstrap_command} ${GATE.evidenceEmptyTail}`);
  }
  if (!blocking.length) {
    console.log(GATE.noBlockers);
    process.exit(0);
  }
  console.log(`\n${blocking.length} ${GATE.blockersCount}`);
  blocking.forEach((b) => console.log(`- ${b}`));
  process.exit(1);
}

function exclusiveClusterBlocks(projectConfig, changed, records) {
  const providers = projectConfig.evidence?.cluster_providers || {};
  const files = projectConfig.evidence?.cluster_files || {};
  const commands = projectConfig.evidence?.cluster_commands || {};
  const blocks = [];
  for (const [database, globs] of Object.entries(providers)) {
    if (!changed.some((file) => matchAny(file, globs || []))) continue;
    const listed = files[database] || [];
    const pending = listed.filter((file) => !(records[file]?.fresh && records[file]?.outcome === "pass"));
    if (!listed.length || pending.length) {
      const command = commands[database] ? `：${commands[database]}` : "";
      blocks.push(`${database} ${t.exclusivePathChanged}${command}`);
    }
  }
  return blocks;
}

/* ---------- implementation progress ---------- */
if (positional.length || flag("--all")) {
  const targets = positional.length ? positional.map((id) => byId.get(id) || fail1(`no such constraint ${id}`)) : live;
  targets.forEach((c) => {
    console.log(`${c.id} (${names.spec(c.spec)} · ${c.owner ? names.module(c.owner) : ""}) ${c.state ?? t.abolished}`);
    if (!positional.length) return;
    console.log(`  ${c.text}`);
    console.log(`  source: ${c.file} "${c.section}"`);
    c.checks.forEach((k) => {
      const list = c.evidence.filter((e) => e.check === k);
      console.log(`  ${k}: ${list.length ? list.map((e) => `${e.source} ${e.ref} (${e.result})`).join("; ") : t.missingEvidence}`);
    });
    openIssues.filter((i) => i.refs.includes(c.id)).forEach((i) => console.log(`  ${GATE.openIssue} ${i.id} (${i.kind})`));
    followUps.filter((i) => i.refs.includes(c.id)).forEach((i) => console.log(`  ${t.followUpItem} ${i.id} (${i.kind})`));
  });
  process.exit(0);
}
const note = { 当前: "", 过期: `; ${t.resultsStale}`, 无: `; ${t.resultsNone}` }[map.source.results];
console.log(`${t.implementationProgress} (${live.length} ${t.activeWord}${note}; ${t.gateWord} ${map.source.gates})`);
console.log("| module | started | closed | evidence failing | missing evidence | cluster pending |\n|---|---|---|---|---|---|");
map.modules
  .filter((m) => m.constraints)
  .forEach((m) => console.log(`| ${names.module(m.name)} | ${m.started ? "yes" : "no"} | ${m.states.闭环} | ${m.states.有证据未通过} | ${m.states.缺证据} | ${m.states.待集群验证} |`));
console.log(`\n${openIssues.length} ${t.openIssuesWord}`);
openIssues.forEach((i) => console.log(`- ${i.id} (${i.kind}) ${i.refs.join(" ")}: ${i.file}`));
printFollowUps(followUps);

function printFollowUps(issues) {
  if (!issues.length) return;
  console.log(`\n${t.followUpsHeading}`);
  issues.forEach((i) => console.log(`- ${i.id} (${i.kind}) ${i.title}: ${i.file}`));
}

/* ---------- helpers ---------- */
function fail1(msg) {
  console.error(msg);
  process.exit(2);
}
function firstSentence(text) {
  const s = text.split(/[。；]/)[0];
  return s.length > 60 ? s.slice(0, 60) + "…" : s;
}
function gitDiffIds(base, file) {
  // Verify the reference separately: an invalid --base is an error, not permission to ignore old bodies.
  execFileSync("git", ["rev-parse", "--verify", `${base}^{commit}`], { cwd: root, stdio: ["ignore", "ignore", "ignore"] });
  let before = "";
  try {
    before = execFileSync("git", ["show", `${base}:${file}`], { cwd: root, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] });
  } catch {
    // A newly introduced/untracked chapter has no old body.
  }
  const after = existsSync(join(root, file)) ? read(join(root, file)) : "";
  return changedConstraintIds(before, after);
}
