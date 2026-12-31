#!/usr/bin/env node
/* Structural consistency check: config ↔ specs ↔ constraint registry ↔ scenario stories ↔ issues ↔ test marks,
 * plus the project extension checks, and confirm the semantic map matches schemas/semantic-map.schema.json.
 * Usage: run from the repo root: node .agents/skills/develop-harness/scripts/check.mjs [--json] [--defer-windows] [--defer-posix] [--lang zh-CN|en]
 * Every inconsistency is listed, and the process exits non-zero.
 *
 * Values compared against the semantic data (section headings, status values, constraint markers) stay in the
 * language the data is written in: those are contract values, not output text. */
import { loadConfig, loadExtensions, loadIssues, loadMarks, loadScenarios, loadSchema, loadSpecs, read, scenarioBindingDigest, validate, constraintIdRegex } from "./lib.mjs";
import { buildMap, displayNames, FORMAT } from "./model.mjs";
import { messages, resolveLang, summaryText, withoutLangFlag } from "./i18n.mjs";

const { root, sem, config } = loadConfig();
const argv = process.argv.slice(2);
const lang = resolveLang(argv);
const t = messages(lang);
const names = displayNames(config, lang);
const args = withoutLangFlag(argv);
const deferWindows = args.includes("--defer-windows");
if (deferWindows && (process.platform === "win32" || !config.windows_native_evidence)) {
  console.error("--defer-windows requires declared Windows evidence and a non-Windows host");
  process.exit(2);
}
// The mirror image: POSIX-only evidence (bash, sandbox-exec, macOS) put off on the one host that cannot
// produce it. Both flags at once name a contradiction, so neither is accepted beside the other.
const deferPosix = args.includes("--defer-posix");
if (deferPosix && (process.platform !== "win32" || !config.posix_native_evidence)) {
  console.error("--defer-posix requires declared POSIX evidence and a Windows host");
  process.exit(2);
}
if (deferWindows && deferPosix) {
  console.error("--defer-windows and --defer-posix are each for the other's host; give one");
  process.exit(2);
}
const deferred = [];
const errors = [];
const summaries = [];
const extensionResults = new Map();
const fail = (where, msg) => errors.push(`[${where}] ${msg}`);
const dup = (arr) => arr.filter((x, i) => arr.indexOf(x) !== i);
/* Section headings of a spec file that count as its glossary, in the spelling each language's files use. */
const GLOSSARY_HEADINGS = ["术语表", "Glossary"];
const schemaErrors = (where, name, data) => validate(loadSchema(name), data).forEach((e) => fail(where, e));

schemaErrors("semantic/config.json", "config", config);
/* English display names are optional, so an existing project keeps checking unchanged; a view falls back to
 * the contract name when one is missing. When module_names_en is given it must name exactly the owners: a
 * missing entry would show a module in Chinese among English ones, an extra one names a module that does not
 * exist. The schema cannot relate two fields. */
if (config.module_names_en !== undefined) {
  Object.keys(config.owners || {}).forEach((owner) => config.module_names_en[owner] || fail("semantic/config.json", `module_names_en has no entry for owner "${owner}"`));
  Object.keys(config.module_names_en).forEach((owner) => (config.owners || {})[owner] || fail("semantic/config.json", `module_names_en names "${owner}", which is not an owner`));
}
if (errors.length) {
  await report();
  process.exit(1);
}

/* ---------- specs and the constraint registry ---------- */
const specs = loadSpecs(root, sem, config);
const defined = new Set();
const abolished = new Set();
const prefixOwner = new Map();
specs.forEach(({ name, files, constraints, invariants, invPath }) => {
  const invWhere = invPath.slice(root.length + 1);
  schemaErrors(invWhere, "invariants", invariants);
  if (!files.some((f) => f.name === "README.md")) fail(name, "missing the overview README.md");
  /* Each spec file carries a glossary. The heading is a contract value: a Chinese file writes "术语表", an English one "Glossary". */
  files.forEach((f) => GLOSSARY_HEADINGS.some((h) => f.sections.includes(h)) || fail(f.file, `missing the ${GLOSSARY_HEADINGS.map((h) => `"${h}"`).join(" / ")} (glossary) section`));
  const ids = constraints.map((c) => c.id);
  const listed = (invariants.items || []).map((x) => x.id);
  dup(ids).forEach((id) => fail(name, `constraint ${id} is defined twice`));
  dup(listed).forEach((id) => fail(invWhere, `${id} is duplicated`));
  const before = new Set(defined);
  constraints.forEach(({ id, file, abolished: gone }) => {
    if (before.has(id)) fail(file, `constraint ${id} collides with another spec`);
    defined.add(id);
    if (gone) abolished.add(id);
    const prefix = id.split("-")[0];
    const owner = prefixOwner.get(prefix);
    if (owner && owner !== name) fail(file, `prefix ${prefix} already belongs to spec "${owner}"`);
    prefixOwner.set(prefix, name);
  });
  const inSpec = new Set(ids);
  const inList = new Set(listed);
  ids.filter((id) => !inList.has(id)).forEach((id) => fail(invWhere, `spec defines ${id} but the registry does not list it`));
  listed.filter((id) => !inSpec.has(id)).forEach((id) => fail(invWhere, `registry lists ${id} but no spec defines it`));
  (invariants.items || []).forEach((x) => {
    if ((x.status === "已废除") !== abolished.has(x.id)) fail(invWhere, `${x.id} status disagrees with the spec text`);
    if (x.reviewed && !x.checks?.includes("review")) fail(invWhere, `${x.id} is not a manual-review constraint yet has a review record`);
  });
});
const ID = constraintIdRegex(root, sem, config);   // only prefixes the registries declare
const refs = (where, s) => new Set([...s.matchAll(ID)].map((m) => m[0])).forEach((id) => defined.has(id) || fail(where, `references undefined constraint ${id}`));
specs.forEach((s) => s.files.forEach((f) => refs(f.file, f.text)));
const liveRef = (where, id) => {
  if (!defined.has(id)) fail(where, `references undefined constraint ${id}`);
  else if (abolished.has(id)) fail(where, `references abolished constraint ${id}`);
};
const edgeKeys = new Set(specs.flatMap((s) => s.edges.map((e) => `${s.name}：${e.name}`)));
specs.forEach((s) => dup(s.edges.map((e) => e.name)).forEach((n) => fail(s.name, `duplicate edge scenario name: ${n}`)));

/* ---------- scenario stories ---------- */
/* The section headings below are the story format's contract; stories are written with them as-is.
 * A Chinese story writes 前提 / 经过 / 应该看到, an English one Given / When / Then. STORY_SECTIONS keeps the
 * canonical order (one spelling per position, used for messages); STORY_HEADING_SPELLINGS lists, per position,
 * every heading a story may use for it. */
const STORY_SECTIONS = ["前提", "经过", "应该看到"];
const STORY_HEADING_SPELLINGS = { "前提": "Given", "经过": "When", "应该看到": "Then" };
const storyPosition = (heading) => STORY_SECTIONS.findIndex((h) => h === heading || STORY_HEADING_SPELLINGS[h] === heading);
const scenarios = loadScenarios(root);
const scenarioIds = [];
scenarios.forEach(({ file, meta, body, hasFrontMatter }) => {
  if (!hasFrontMatter) return fail(file, "missing Front Matter");
  schemaErrors(file, "scenario", meta);
  if (!file.endsWith(`/${meta.id}.md`)) fail(file, `the file name must be ${meta.id}.md`);
  scenarioIds.push(meta.id);
  (meta.proves || []).forEach((id) => liveRef(file, id));
  (meta.edge || []).forEach((e) => edgeKeys.has(e) || fail(file, `the edge this file points at does not exist: ${e}`));
  const positions = [...body.matchAll(/^## (.+)$/gm)].map((m) => storyPosition(m[1].trim())).filter((p) => p !== -1);
  if (positions.join() !== STORY_SECTIONS.map((_, i) => i).join()) fail(file, `the body must contain ${STORY_SECTIONS.map((h) => `## ${h} / ${STORY_HEADING_SPELLINGS[h]}`).join(", ")} in that order`);
});
dup(scenarioIds).forEach((id) => fail("scenario", `duplicate id: ${id}`));

/* ---------- issues ---------- */
const issues = loadIssues(root);
issues.forEach(({ file, meta, body, hasFrontMatter }) => {
  if (!hasFrontMatter) return fail(file, "missing Front Matter");
  schemaErrors(file, "issue", meta);
  if (!file.endsWith(`/${meta.id}.md`)) fail(file, `the file name does not match the id: ${meta.id}`);
  (meta.refs || []).forEach((id) => defined.has(id) || fail(file, `references undefined constraint ${id}`));
  const followUp = meta.status === "待完善";
  if (followUp && (typeof meta.decided_by !== "string" || !meta.decided_by.trim())) fail(file, "a follow-up issue must name the user who approved deferral");
  if (followUp && !/^## 用户取舍[ \t]*\r?\n(?:[ \t]*\r?\n)*[ \t]*[^\s#]/m.test(body)) fail(file, "a follow-up issue must record the user’s decision and available alternatives");
  if (meta.kind !== "改进想法" && !meta.refs?.length) fail(file, "an issue must reference at least one constraint");
  if (meta.kind === "改进想法" && meta.status === "未解决") fail(file, "an open improvement idea must use the follow-up status");
  if (meta.kind === "实现偏差" && (meta.status === "未解决" || followUp) && !scenarioIds.includes(meta.scenario)) fail(file, `an implementation deviation must point at a scenario that reproduces it: ${meta.scenario}`);
  if (meta.scenario && !scenarioIds.includes(meta.scenario)) fail(file, `the scenario this file points at does not exist: ${meta.scenario}`);
  if (followUp && !/^## 后续[ \t]*\r?\n(?:[ \t]*\r?\n)*[ \t]*[^\s#]/m.test(body)) fail(file, "a follow-up issue must state why it is deferred and when to revisit it");
  if ((meta.status === "已解决" || meta.status === "接受风险") && !/## 结论\s*\n\s*\S/.test(body)) fail(file, `an issue whose status is ${meta.status} must state a conclusion`);
});

const windowsScenarios = new Set(config.windows_native_evidence?.scenarios);
for (const id of config.windows_native_evidence?.issues || []) {
  const issue = issues.find(issue => issue.hasFrontMatter && issue.meta.id === id);
  if (issue?.meta.status !== "未解决" || !windowsScenarios.has(issue.meta.scenario)) {
    fail("Windows native evidence", `issue ${id} must be open and cite a declared Windows-native scenario`);
  }
}
// POSIX-native evidence is declared the same way, for the host that cannot produce it. A file cannot be
// native to both: the gap kinds would then disagree with each other about where its evidence comes from.
const posixScenarios = new Set(config.posix_native_evidence?.scenarios);
for (const id of config.posix_native_evidence?.issues || []) {
  const issue = issues.find(issue => issue.hasFrontMatter && issue.meta.id === id);
  if (issue?.meta.status !== "未解决" || !posixScenarios.has(issue.meta.scenario)) {
    fail("POSIX native evidence", `issue ${id} must be open and cite a declared POSIX-native scenario`);
  }
}
for (const file of config.posix_native_evidence?.tests || []) {
  if ((config.windows_native_evidence?.tests || []).includes(file)) {
    fail("POSIX native evidence", `${file} is declared both Windows-native and POSIX-native; a test is native to one host or the other`);
  }
}

/* ---------- test marks ---------- */
const marks = loadMarks(root, config);
const storyById = new Map(scenarios.filter((s) => s.hasFrontMatter).map((s) => [s.meta.id, s]));
marks.proves.forEach(({ file, ids }) => ids.forEach((id) => liveRef(file, id)));
marks.scenarios.forEach(({ file, bindings }) => {
  bindings.forEach(({ id, digest }) => {
    const story = storyById.get(id);
    if (!story) return fail(file, `the scenario this @scenario points at does not exist: ${id}`);
    const current = scenarioBindingDigest(story);
    if (digest !== current) fail(file, `scenario ${id} changed, so the binding in ${file} is stale: once you have confirmed the test covers the new story, update the digest to ${current}`);
  });
});

/* ---------- project extension checks ---------- */
/* Each extension default-exports (ctx) => an optional summary string; it may also export proves (the constraint ids it guards). */
for (const { path, options, mod } of await loadExtensions(sem, config)) {
  const before = errors.length;
  (mod.proves || []).forEach((id) => liveRef(path, id));
  try {
    const summary = await mod.default({
      root, sem, read, options: options || {}, specs, defined, fail,
      deferWindows, deferPosix, defer: (where, msg) => deferred.push(`[${where}] ${msg}`),
    });
    if (summary) summaries.push(summary);
  } catch (error) {
    fail(path, `extension failed to complete: ${error.message}`);
  }
  const passed = errors.length === before && extensionResults.get(path) !== "fail";
  extensionResults.set(path, passed ? "pass" : "fail");
}

/* ---------- semantic map contract ---------- */
if (!errors.length) {
  const map = await buildMap({ root, sem, config, gates: "pass", extensionResults: Object.fromEntries(extensionResults) });
  validate(loadSchema("semantic-map"), map).forEach((e) => fail("semantic map", e));
}

await report();
async function report() {
  if (args.includes("--json")) {
    const receipt = JSON.stringify({ extensions: Object.fromEntries(extensionResults), errors, deferred });
    await new Promise((done) => process.stdout.write(receipt + "\n", done));
    process.exitCode = Number(errors.length > 0);
    return;
  }
  if (deferred.length) {
    console.log(`${deferPosix ? t.posixDeferred : t.windowsDeferred}\n${deferred.map(item => "- " + item).join("\n")}`);
  }
  if (errors.length) {
    const diagnostics = `${errors.join("\n")}\n\n${errors.length} ${t.inconsistenciesInTotal}\n`;
    await new Promise((done) => process.stderr.write(diagnostics, done));
    process.exitCode = 1;
    return;
  }
  const fileCount = specs.reduce((n, s) => n + s.files.length, 0);
  console.log(
    `${t.consistency}: ${[
      `${specs.length} specs, ${fileCount} files, ${defined.size} constraints, ${edgeKeys.size} edge scenarios`,
      `${scenarioIds.length} scenarios`,
      ...summaries.map((summary) => summaryText(summary, lang, names)),
      `map matches ${FORMAT}`,
    ].join(" · ")}`,
  );
}
