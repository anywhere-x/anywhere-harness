/* The single algorithm behind the semantic map: it computes the whole map on demand, per
 * schemas/semantic-map.schema.json. Every textual view and --json in map.mjs only reads the result from here.
 *
 * State and status values flow into the map JSON, whose schema pins them, so they stay as the schema spells
 * them; those are contract values, not output text. */
import {allFiles, clusterDatabase, digest, loadExtensions, loadIssues, loadMarks, loadResults, loadScenarios, loadSpecs, matchAny, scenarioResult, scenarioTests, sha, constraintIdRegex } from "./lib.mjs";

import { basename } from "node:path";

export const FORMAT = "semantic-map/2";
const STATES = ["闭环", "有证据未通过", "缺证据", "待集群验证"];

/* English display names for --lang en, read from config.json (specs[].name_en and module_names_en).
 *
 * These are output text only. The map JSON keeps the Chinese spellings -- specs[].name and the owners keys are
 * contract values (edge scenario keys are built from the spec name, and the owner is the value the constraint
 * registry records), so buildMap() never calls this and --json is byte-identical in every language. Only the
 * views that people read call it: the textual output of map.mjs and the UI.
 *
 * A name without an entry falls back to the contract value, so an unmapped module or spec is shown as-is rather
 * than blank; check.mjs reports the missing entry separately so it cannot go unnoticed. */
export function displayNames(config, lang) {
  if (lang !== "en") return { spec: (name) => name, module: (name) => name };
  const specs = new Map((config?.specs || []).map((s) => [s.name, s.name_en]));
  const modules = config?.module_names_en || {};
  return {
    spec: (name) => specs.get(name) || name,
    module: (name) => modules[name] || name,
  };
}

/* The overall check result gates approval. Individual evidence uses the extension's result. */
export async function buildMap({ root, sem, config, gates, extensionResults = {} }) {
  const specs = loadSpecs(root, sem, config);
  const ID = constraintIdRegex(root, sem, config);   // only prefixes the registries declare
  const stories = loadScenarios(root).filter((s) => s.hasFrontMatter);
  const issues = loadIssues(root).filter((i) => i.hasFrontMatter);
  const marks = loadMarks(root, config);
  const extensions = await loadExtensions(sem, config);
  const loaded = loadResults(root, config);
  const { state: resultsState, results, notApplicable, records } = loaded;
  const held = scenarioTests(marks, stories);

  const scenarios = stories.map(({ file, meta }) => {
    const tests = held.get(meta.id) || [];
    const result = !tests.length ? "缺测试" : config.evidence
      ? perTargetScenarioResult(tests, records, config)
      : scenarioResult(tests, results, notApplicable) ?? "未运行";
    return { id: meta.id, title: meta.title || "", file, proves: meta.proves || [], edge: meta.edge || [], tests, result };
  });

  const constraints = specs.flatMap((s) =>
    s.constraints.map((c) => {
      const item = s.invariants.items.find((x) => x.id === c.id) || {};
      const checks = item.checks || [];
      const evidence = [];
      if (checks.includes("test")) {
        scenarios.filter((x) => x.proves.includes(c.id)).forEach((x) => evidence.push({ check: "test", source: "scenario", ref: x.id, result: x.result }));
        [...new Set(marks.proves.filter((m) => m.ids.includes(c.id)).map((m) => m.file))].forEach((file) =>
          evidence.push({ check: "test", source: "test", ref: file, result: testEvidenceResult(file, results, records, config) }),
        );
      }
      for (const kind of ["gate", "registry"]) {
        if (!checks.includes(kind)) continue;
        extensions.filter((x) => x.mod.proves?.includes(c.id)).forEach((x) => evidence.push({
          check: kind, source: "extension", ref: x.path, result: extensionResults[x.path] ?? "未运行",
        }));
      }
      if (checks.includes("review") && item.reviewed) {
        evidence.push({ check: "review", source: "review", ref: item.reviewed.by, result: item.reviewed.digest === sha(c.text) ? "pass" : "需重新核对" });
      }
      const status = c.abolished ? "已废除" : "有效";
      const refs = [...new Set([...c.text.matchAll(ID)].map((m) => m[0]))].filter((r) => r !== c.id);
      return { id: c.id, spec: s.name, file: c.file, section: c.section, text: c.text, refs, owner: item.owner || "", checks, status, state: c.abolished ? null : stateOf(checks, evidence), evidence };
    }),
  );

  const owners = config.owners || {};
  const live = constraints.filter((c) => c.status === "有效");
  const moduleNames = [...new Set([...live.map((c) => c.owner), ...Object.keys(owners)])].sort((a, b) => a.localeCompare(b, "zh"));
  const files = allFiles(root);
  const modules = moduleNames.map((name) => {
    const paths = owners[name] || [];
    const mine = live.filter((c) => c.owner === name);
    const states = Object.fromEntries(STATES.map((s) => [s, mine.filter((c) => c.state === s).length]));
    return { name, paths, started: paths.length > 0 && files.some((f) => matchAny(f, paths)), constraints: mine.length, states };
  });

  const edges = specs.flatMap((s) =>
    s.edges.map((e) => {
      const key = `${s.name}：${e.name}`;
      return { key, spec: s.name, file: e.file, name: e.name, refs: e.refs, scenarios: scenarios.filter((x) => x.edge.includes(key)).map((x) => x.id) };
    }),
  );

  return {
    format: FORMAT,
    source: { digest: digest(root, config), results: resultsState, gates },
    specs: specs.map((s) => ({ name: s.name, dir: `semantic/specs/${basename(s.dir)}`, files: s.files.map((f) => ({ file: f.file, title: f.title })) })),
    modules,
    constraints,
    edges,
    scenarios,
    issues: issues.map(({ file, meta, body }) => ({
      id: meta.id,
      title: body.match(/^# (.+)$/m)?.[1] || "",
      kind: meta.kind,
      status: meta.status,
      found_by: meta.found_by,
      ...(meta.decided_by && { decided_by: meta.decided_by }),
      refs: meta.refs || [],
      scenario: meta.scenario || null,
      file,
    })),
  };
}

/* Every required check needs usable evidence (a scenario without tests does not count); the state is closed only
 * when all usable evidence passes -- any failure, non-run or needs-re-review keeps it open. */
function testEvidenceResult(file, results, records, config) {
  if (!config.evidence) return results?.[`test:${file}`] || "未运行";
  const record = records?.[file];
  if (record?.fresh && (record.outcome === "pass" || record.outcome === "fail")) return record.outcome;
  if (record?.database || clusterDatabase(config, file)) return "待集群验证";
  return "未运行";
}

function perTargetScenarioResult(files, records, config) {
  const verdicts = files.map((file) => testEvidenceResult(file, null, records, config));
  if (verdicts.includes("fail")) return "fail";
  if (verdicts.includes("未运行")) return "未运行";
  if (verdicts.includes("待集群验证")) return "待集群验证";
  return "pass";
}

export function stateOf(checks, evidence) {
  const usable = evidence.filter((e) => e.result !== "缺测试");
  if (checks.some((k) => !usable.some((e) => e.check === k))) return "缺证据";
  if (usable.every((e) => e.result === "pass")) return "闭环";
  if (usable.some((e) => e.result === "fail" || e.result === "未运行" || e.result === "需重新核对")) return "有证据未通过";
  if (usable.some((e) => e.result === "待集群验证")) return "待集群验证";
  return "有证据未通过";
}
