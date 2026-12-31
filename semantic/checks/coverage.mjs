/* Coverage check (develop-harness extension): a constraint marked test must really have evidence.
 *
 * The general "consistent" check only validates that the ids `@proves` points at exist, never the other
 * direction -- a constraint marked test with no test or scenario proving it still passes as "consistent".
 * That way the sentence "348 constraints are consistent" says nothing about how much is actually tested.
 *
 * This check pins coverage from two directions (evidence sources are exactly the same as in map.mjs, no second
 * accounting: whether a scenario counts as evidence goes through lib.mjs scenarioTests, and only bindings whose
 * digest matches count):
 *   1. constraints marked test: the id must be found in some test file's `@proves`, or in the `proves:` of a
 *      scenario whose binding is still valid; if not, that is "fake coverage", listed by module;
 *   2. constraints marked review only: there should be no evidence yet -- evidence means it really is tested and
 *      checks should honestly say test (otherwise progress is understated and "manual review" is a misnomer);
 *   3. abolished constraints: must not be marked test (no test can prove a constraint that no longer exists);
 *   4. the native-evidence declarations (`windows_native_evidence` / `posix_native_evidence`): a `constraints`
 *      entry must be carried by declared-native evidence alone, and a constraint whose every proving file is
 *      declared native must have an entry, because only a listed id can be deferred on the other host.
 *
 * Status values ("已废除") are compared against the semantic data, so they keep the data's spelling; the messages
 * here are output text. */

import { join } from "node:path";

import { allFiles, loadMarks, loadScenarios, matchAny, scenarioTests } from "../../.agents/skills/develop-harness/scripts/lib.mjs";

/* This check guards "is the evidence there", not the behaviour of particular constraints; it declares no proves. */
export const proves = [];

export default function checkCoverage({ root, sem, read, specs, fail, deferWindows = false, deferPosix = false, defer }) {
  const config = JSON.parse(read(join(sem, "config.json")));
  const marks = loadMarks(root, config);
  const evidence = new Map();          // constraint id → files proving it (tests or scenarios)

  const remember = (id, file) => {
    if (!evidence.has(id)) evidence.set(id, new Set());
    evidence.get(id).add(file);
  };
  marks.proves.forEach(({ file, ids }) => ids.forEach((id) => remember(id, file)));

  /* A scenario's `proves:` only counts as evidence when a test binds it with a matching digest via
   * `@scenario <id>@<digest>`. No binding, a missing digest or a digest that does not match the current story all
   * do not count -- the same scenarioTests the semantic map uses. */
  const stories = loadScenarios(root).filter((s) => s.hasFrontMatter);
  const held = scenarioTests(marks, stories);
  const windows = config.windows_native_evidence;
  const windowsScenarios = new Set(windows?.scenarios);
  const windowsConstraints = new Set(windows?.constraints);
  // The mirror declaration, for the host that cannot produce POSIX-only evidence; validated the same way.
  const posix = config.posix_native_evidence;
  const posixScenarios = new Set(posix?.scenarios);
  const posixConstraints = new Set(posix?.constraints);
  const posixFiles = new Set(posix?.tests);
  const scenariosByEdge = new Map();
  const scenariosByConstraint = new Map();
  for (const { meta } of stories) {
    for (const id of meta.proves || []) {
      const ids = scenariosByConstraint.get(id) || [];
      ids.push(meta.id);
      scenariosByConstraint.set(id, ids);
    }
    for (const edge of meta.edge || []) {
      const ids = scenariosByEdge.get(edge) || [];
      ids.push(meta.id);
      scenariosByEdge.set(edge, ids);
    }
  }
  for (const id of windowsScenarios) {
    if (!stories.some(({ meta }) => meta.id === id)) fail("coverage", `unknown Windows scenario ${id}`);
  }
  for (const file of windows?.tests || []) {
    if (!marks.proves.some(mark => mark.file === file) && !marks.scenarios.some(mark => mark.file === file)) {
      fail("coverage", `unknown Windows evidence file ${file}`);
    }
  }
  for (const id of posixScenarios) {
    if (!stories.some(({ meta }) => meta.id === id)) fail("coverage", `unknown POSIX scenario ${id}`);
  }
  for (const file of posix?.tests || []) {
    if (!marks.proves.some(mark => mark.file === file) && !marks.scenarios.some(mark => mark.file === file)) {
      fail("coverage", `unknown POSIX evidence file ${file}`);
    }
  }
  const fromTests = new Map();         // constraint id → test files whose @proves really assert it
  marks.proves.forEach(({ file, ids }) => ids.forEach((id) => {
    if (!fromTests.has(id)) fromTests.set(id, new Set());
    fromTests.get(id).add(file);
  }));

  /* The test files that prove a constraint, from the same two sources the map reads: the files whose `@proves`
   * names it, and the files bound (with a valid digest) to a story whose `proves` names it. */
  const provingFiles = (id) => [...new Set([
    ...(fromTests.get(id) || []),
    ...stories.filter(({ meta }) => meta.proves?.includes(id) && held.has(meta.id)).flatMap(({ meta }) => held.get(meta.id)),
  ])];

  /* The `constraints` list of a native-evidence declaration and the marks must agree, in both directions.
   *
   * Forward, here: a listed constraint is one `--defer-posix` / `--defer-windows` may put off, so it must be
   * carried by native evidence alone — every story that proves it is declared native. A story's own bound files
   * and a direct `@proves` beside a declared story are not consulted: a declared story may bind a helper that
   * runs everywhere, and the map keeps such evidence as a real requirement, so an over-listed id blocks rather
   * than passes. A constraint no story proves is carried by its direct `@proves` alone (DV-27, N-02), and then
   * every one of those files must be declared. Nothing listed may be unproved or undefined.
   *
   * Reverse, in the item loop below: a constraint marked test whose every proving file is declared native has
   * no evidence a Windows (resp. non-Windows) host can produce, so it must be listed. `map.mjs --changed` puts
   * off only ids in that list, so an unlisted one blocked there while check.mjs listed the very scenarios as
   * deferred — how TL-17, DV-17, DV-22, DV-27, DV-42, DV-43, DV-47 and DO-12 stayed blockers beside a green
   * deferral list. */
  const windowsFiles = new Set(windows?.tests);
  const defined = new Set(specs.flatMap((spec) => spec.constraints.map((constraint) => constraint.id)));
  for (const [title, declaredScenarios, declaredFiles, listed] of [
    ["POSIX", posixScenarios, posixFiles, posixConstraints],
    ["Windows", windowsScenarios, windowsFiles, windowsConstraints],
  ]) {
    const where = `${title.toLowerCase()}_native_evidence.constraints`;
    for (const id of listed) {
      if (!defined.has(id)) { fail("coverage", `${where} lists ${id}, which no spec defines`); continue; }
      const scenarios = scenariosByConstraint.get(id) || [];
      const files = [...(fromTests.get(id) || [])];
      const undeclared = scenarios.find((scenario) => !declaredScenarios.has(scenario))
        || (scenarios.length ? undefined : files.find((file) => !declaredFiles.has(file)));
      if (undeclared || (!scenarios.length && !files.length)) {
        fail("coverage", `${title}-only constraint ${id} in ${where} is not supported solely by ${title}-native evidence`
          + (undeclared ? `: ${undeclared} is not declared` : ": nothing proves it"));
      }
    }
  }

  stories.forEach(({ file, meta }) => {
    if (!held.has(meta.id)) return;
    (meta.proves || []).forEach((id) => remember(id, file));
  });

  const items = specs.flatMap((spec) =>
    (spec.invariants.items || []).map((item) => ({ ...item, spec: spec.name })));

  // An owner must declare a path; whether code exists yet is still decided by the map's started flag.
  const owners = new Map();
  items.filter((item) => item.status !== "已废除").forEach((item) => {
    if (!owners.has(item.owner)) owners.set(item.owner, []);
    owners.get(item.owner).push(item.id);
  });
  owners.forEach((ids, owner) => {
    const paths = config.owners?.[owner] || [];
    if (!paths.length) {
      fail("ownership", `module "${owner}" has constraints whose ownership declares no code path: ${ids.join(" ")}`);
    }
  });
  const sourceFiles = allFiles(root).filter((file) => matchAny(file, config.sources));
  const ownedPaths = [...owners.keys()].flatMap((owner) => config.owners[owner] || []);
  sourceFiles.filter((file) => !matchAny(file, ownedPaths)).forEach((file) =>
    fail("ownership", `source file is not owned by any module carrying active constraints, so impact analysis will miss it: ${file}`));

  // A unit test proving a constraint cannot replace the edge scenario's own story and valid test binding.
  const coveredEdges = new Set(stories.filter((story) => held.has(story.meta.id))
    .flatMap((story) => story.meta.edge || []));
  const edges = specs.flatMap((spec) => spec.edges.map((edge) => `${spec.name}：${edge.name}`));
  for (const edge of edges.filter(edge => !coveredEdges.has(edge))) {
    const scenarios = scenariosByEdge.get(edge);
    const native = (chosen, declared) => chosen && scenarios?.length && scenarios.every(id => declared.has(id));
    const report = native(deferWindows, windowsScenarios) || native(deferPosix, posixScenarios) ? defer : fail;
    report("edge scenario", `edge scenario has no scenario with a valid test binding to prove it: ${edge}`);
  }

  const untested = [];        // marked test, no evidence
  const reverse = [];         // marked review only, but evidence already exists
  const abolished = [];       // abolished, yet marked test
  for (const item of items) {
    const files = [...(evidence.get(item.id) || [])];
    if (item.status === "已废除") {
      if (item.checks.includes("test")) abolished.push(item);
      continue;
    }
    if (item.checks.includes("test")) {
      // The reverse half of the declaration check: every proving file declared native and the id unlisted.
      const proving = provingFiles(item.id);
      for (const [title, declaredFiles, listed] of [["POSIX", posixFiles, posixConstraints], ["Windows", windowsFiles, windowsConstraints]]) {
        if (proving.length && !listed.has(item.id) && proving.every((file) => declaredFiles.has(file))) {
          fail("coverage", `${item.id} is proven only by ${title}-native tests (${proving.join(", ")}), so only a `
            + `${title === "POSIX" ? "Windows" : "non-Windows"} host can defer it: list it in `
            + `${title.toLowerCase()}_native_evidence.constraints, or bind a test that runs everywhere`);
        }
      }
      if (!files.length) {
        if ((deferWindows && windowsConstraints.has(item.id)) || (deferPosix && posixConstraints.has(item.id))) {
          defer("coverage", `missing evidence for ${item.id}`);
        }
        else untested.push(item);
      }
    }
    // The reverse direction looks at tests only: a scenario's proves says "this story covers it", not "it is tested"
    if (!item.checks.includes("test") && item.checks.includes("review")
        && (fromTests.get(item.id) || new Set()).size) reverse.push(item);
  }

  /* Report grouped by module: one message per constraint would drown the real problems. */
  const byOwner = () => {
    const groups = new Map();
    for (const item of untested) {
      if (!groups.has(item.owner)) groups.set(item.owner, []);
      groups.get(item.owner).push(item.id);
    }
    return groups;
  };
  byOwner().forEach((ids, owner) =>
    fail("coverage", `module "${owner}" has ${ids.length} constraints marked test with no evidence: ${ids.join(" ")}`
      + " (add @proves where a test exists, or change checks to review where none does)"));
  reverse.forEach((item) =>
    fail("coverage", `${item.id} is marked review, but ${[...fromTests.get(item.id)].join(", ")} already prove it`
      + " -- checks should include test (review can stay)"));
  abolished.forEach((item) =>
    fail("coverage", `${item.id} is abolished yet marked test: no test can prove a constraint that no longer exists`));

  const tested = items.filter((item) => item.status !== "已废除" && item.checks.includes("test"));
  const proved = tested.filter((item) => (evidence.get(item.id) || new Set()).size).length;
  return `coverage: ${tested.length} constraints marked test, ${proved} with evidence; ${owners.size} owners and ${edges.filter(edge => coveredEdges.has(edge)).length}/${edges.length} edge scenario rows traced`;
}
