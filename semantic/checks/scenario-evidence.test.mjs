import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test } from "node:test";
import { allFiles, loadMarks, loadScenarios, scenarioTests, targetDigestForFile } from "../../.agents/skills/develop-harness/scripts/lib.mjs";
import check from "./scenario-evidence.mjs";

const source = resolve(import.meta.dirname, "../..");
const read = file => readFileSync(file, "utf8");

// The lane one file is produced by, read from the configuration the same way
// the check reads it: the complete cluster lane for a shared file, the
// database's declared command, otherwise the standard suite.
function laneOf(config, file) {
  const filesOf = database => new Set(config.evidence.cluster_files[database] ?? []);
  return filesOf("shared").has(file) ? "npm test -- --with-cluster"
    : filesOf("postgres").has(file) ? config.evidence.cluster_commands.postgres
    : filesOf("mysql").has(file) ? config.evidence.cluster_commands.mysql
    : "npm test";
}

// The scenarios the real tree binds to tests, with the files each one holds.
const boundIn = config => scenarioTests(loadMarks(source, config, allFiles(source)), loadScenarios(source, allFiles(source)));

/* A copy of this checkout whose evidence store the test controls. Everything the
 * check reads (config, scenarios, specs, marks in the sources and tests) is the
 * real tree; only `.harness/` is the fixture's own, so each store state below
 * is produced exactly and never depends on what ran in this checkout before. */
function checkout(t, evidence) {
  const root = mkdtempSync(join(tmpdir(), "scenario-evidence-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  // A directory link without a privilege: a Windows host without Developer Mode
  // refuses a symlink with EPERM, which would fail every case for a reason of
  // its own. A junction needs none, reads the same, and the recursive cleanup
  // above removes the link itself, never the real tree it points at.
  const link = (from, to) => symlinkSync(from, to, process.platform === "win32" ? "junction" : "dir");
  mkdirSync(join(root, "semantic"));
  for (const name of ["config.json", "scenarios", "specs"]) {
    const from = join(source, "semantic", name);
    if (name === "config.json") writeFileSync(join(root, "semantic", name), readFileSync(from));
    else link(from, join(root, "semantic", name));
  }
  for (const name of [".agents", "scripts", "packages"]) link(join(source, name), join(root, name));
  if (evidence) {
    const directory = join(root, ".harness", "evidence");
    mkdirSync(directory, { recursive: true });
    // The reader only loads `*.json`; a record under any other name is invisible.
    for (const [name, body] of Object.entries(evidence)) writeFileSync(join(directory, `${name}.json`), JSON.stringify(body));
  }
  return root;
}

function run(root, { deferWindows = false, deferPosix = false } = {}) {
  const errors = [];
  const deferred = [];
  const summary = check({
    root, sem: join(root, "semantic"), read,
    fail(where, message) { assert.equal(where, "scenario evidence"); errors.push(message); },
    deferWindows, deferPosix, defer(where, message) { assert.equal(where, "scenario evidence"); deferred.push(message); },
  });
  return { summary, errors, deferred };
}

// One regular per-target record whose digest matches nothing: stored, but stale.
const staleRecord = {
  target: "test:packages/engine/crates/engine-store/tests/run_commit.rs",
  file: "packages/engine/crates/engine-store/tests/run_commit.rs",
  digest: "0".repeat(16), outcome: "pass", lane: "regular", database: null,
  duration_ms: 0, platform: "darwin", arch: "arm64",
};

test("a checkout that has recorded no evidence yet is told to run the suite and is not blocked", t => {
  // The order the project documents is test:env, check, test: `check` runs before
  // any suite has, on a new clone and in CI alike. No evidence at that point is
  // the known starting point, not a finding, so the check names the command
  // that produces evidence and fails nothing — the same way the map treats it.
  for (const root of [checkout(t), checkout(t, {})]) {
    const { summary, errors } = run(root);
    assert.match(summary, /^scenario evidence: none recorded yet; run `npm test` to produce it$/);
    assert.deepEqual(errors, []);
  }
});

test("once any record exists, a scenario without a passing record blocks and names its lane", t => {
  const { summary, errors } = run(checkout(t, { stale: staleRecord }));
  assert.match(summary, /^scenario evidence: 0\/\d+ bound scenarios have a passing record, \d+ without \(evidence 过期\)$/);
  assert.ok(errors.length > 0, "bound scenarios without a record are reported");
  // Which lane a scenario is sent to is derived from its bound files and the
  // configuration. Pin it per scenario, not just as a set of lane names: a
  // check that swapped PostgreSQL and MySQL, labelled every gap with all four
  // lanes, or listed the wrong scenarios would otherwise still pass.
  const laneOfScenario = new Map();
  for (const message of errors) {
    const [, count, lane, list] = message.match(/^(\d+) scenario\(s\) bound to tests have no passing record; run `([^`]+)`: (\S.*)$/);
    const scenarios = list.split(" ");
    assert.equal(Number(count), scenarios.length, "the count in the message is the number of scenarios listed");
    assert.equal(new Set(scenarios).size, scenarios.length, "a scenario is listed once per lane");
    // A scenario that binds files from several lanes is reported once under
    // each, so collect the set of lanes a scenario is sent to.
    for (const scenario of scenarios) {
      if (!laneOfScenario.has(scenario)) laneOfScenario.set(scenario, new Set());
      const lanes = laneOfScenario.get(scenario);
      assert.equal(lanes.has(lane), false, `${scenario} is listed twice under ${lane}`);
      lanes.add(lane);
    }
  }
  const config = JSON.parse(read(join(source, "semantic", "config.json")));
  const bound = boundIn(config);
  // One real scenario of every lane combination the configuration produces.
  const byCombination = new Map();
  for (const [scenario, files] of bound) {
    const combination = [...new Set(files.map(file => laneOf(config, file)))].sort().join(" ");
    if (!byCombination.has(combination)) byCombination.set(combination, scenario);
  }
  assert.ok(byCombination.size >= 5, `the tree exercises several lane combinations, found ${byCombination.size}`);
  for (const [combination, scenario] of byCombination) {
    assert.deepEqual([...laneOfScenario.get(scenario)].sort().join(" "), combination,
      `${scenario} binds ${combination || "no"} lanes; check with scenarioTests before changing this`);
  }
  // Every reported scenario is a bound one, and every lane named is one the
  // configuration can produce.
  const knownLanes = new Set(["npm test", "npm test -- --with-cluster", config.evidence.cluster_commands.postgres, config.evidence.cluster_commands.mysql]);
  for (const [scenario, lanes] of laneOfScenario) {
    assert.ok(bound.has(scenario), `${scenario} is reported but binds no test`);
    for (const lane of lanes) assert.ok(knownLanes.has(lane), `${scenario} names an unknown lane ${lane}`);
  }
});

// On a Windows host a Windows-native gap is always a real gap: check.mjs refuses --defer-windows
// there, so the deferral half of this case runs only off Windows. The blocking half holds everywhere.
test("Windows-native gaps block like any other unless their evidence is explicitly deferred", t => {
  const blocking = run(checkout(t, { stale: staleRecord }));
  assert.equal(blocking.deferred.length, 0, "nothing is deferred without the caller's choice");
  const windows = new Set(JSON.parse(read(join(source, "semantic", "config.json"))).windows_native_evidence.scenarios);
  // A declared Windows-native scenario that also binds an ordinary missing file
  // is not covered by the declaration: it stays a lane gap.
  const stillBlocking = blocking.errors.join(" ").split(" ").filter(word => windows.has(word));
  assert.ok(stillBlocking.length > 0, "a Windows-native scenario with an ordinary gap still blocks");
  if (process.platform === "win32") return;
  const deferred = run(checkout(t, { stale: staleRecord }), { deferWindows: true });
  assert.ok(deferred.deferred.length > 0, "the declaration covers whole-Windows gaps once chosen");
  // The scenarios moved to the deferral list are exactly the Windows-native ones.
  for (const message of deferred.deferred) {
    const scenario = message.split(":")[0];
    assert.ok(windows.has(scenario), `${scenario} is a declared Windows-native scenario`);
    assert.match(message, /: only Windows-native tests are bound and none has a record here \(/);
  }
});

// The mirror image: on a Windows host a POSIX-native gap blocks unless --defer-posix was chosen, which
// check.mjs accepts only there; off Windows it is always a real gap. The blocking half holds everywhere.
test("POSIX-native gaps block like any other unless their evidence is explicitly deferred", t => {
  const blocking = run(checkout(t, { stale: staleRecord }));
  assert.equal(blocking.deferred.length, 0, "nothing is deferred without the caller's choice");
  const posix = new Set(JSON.parse(read(join(source, "semantic", "config.json"))).posix_native_evidence.scenarios);
  assert.ok(posix.size > 0, "the repository declares POSIX-native scenarios");
  const stillBlocking = blocking.errors.join(" ").split(" ").filter(word => posix.has(word));
  assert.ok(stillBlocking.length > 0, "without the deferral every POSIX-native scenario blocks on its lanes");
  if (process.platform !== "win32") return;
  const deferred = run(checkout(t, { stale: staleRecord }), { deferPosix: true });
  assert.ok(deferred.deferred.length > 0, "the declaration covers whole-POSIX gaps once chosen");
  // The scenarios moved to the deferral list are exactly the declared POSIX-native ones; a declared
  // scenario that also binds a file outside the declaration stays among the errors.
  for (const message of deferred.deferred) {
    const scenario = message.split(":")[0];
    assert.ok(posix.has(scenario), `${scenario} is a declared POSIX-native scenario`);
    assert.match(message, /: only POSIX-native tests are bound and none has a record here \(/);
  }
  const movedOn = new Set(deferred.deferred.map(message => message.split(":")[0]));
  const leftBehind = deferred.errors.join(" ").split(" ").filter(word => posix.has(word) && movedOn.has(word));
  assert.deepEqual(leftBehind, [], "a deferred scenario is reported as a gap nowhere else");
  assert.match(deferred.summary, /, \d+ native deferred \(evidence /);
});

// A `fail` record is a verdict the host wrote itself: the test ran there. A native declaration says where a
// record this host cannot write comes from, so it never covers a failure, on the host that may choose the
// deferral as on the other one. The gap is reported like any other, and the file is named with its lane.
test("a failing record of a declared-native file is never deferred and is reported with the file and its lane", t => {
  const config = JSON.parse(read(join(source, "semantic", "config.json")));
  const bound = boundIn(config);
  for (const [key, flag] of [["windows_native_evidence", "deferWindows"], ["posix_native_evidence", "deferPosix"]]) {
    // A scenario whose every bound file is declared native: with no record at
    // all, its gap is exactly what the deferral covers, so only the failure can
    // keep it from being put off.
    const declared = new Set(config[key].tests);
    const [scenario, files] = [...bound].find(([id, files]) => config[key].scenarios.includes(id)
      && files.length && files.every(file => declared.has(file))) ?? [];
    assert.ok(scenario, `${key} declares a scenario whose bound files are all declared`);
    const [file] = files;
    const lane = laneOf(config, file);
    // Every scenario that binds the file holds it as failed, so each is named with it, under the file's lane.
    const failing = [...bound].filter(([, bound]) => bound.includes(file)).map(([id]) => id);
    assert.ok(failing.includes(scenario));
    const root = checkout(t);
    // Fresh, so the check reads it as this checkout's own record of a test that ran and failed.
    const directory = join(root, ".harness", "evidence");
    mkdirSync(directory, { recursive: true });
    writeFileSync(join(directory, "failing.json"), JSON.stringify({
      ...staleRecord, target: `test:${file}`, file, digest: targetDigestForFile(root, config, file), outcome: "fail",
    }));
    // Without the deferral and with it chosen: the failure is a gap on every host.
    for (const options of [{}, { [flag]: true }]) {
      const { errors, deferred } = run(root, options);
      const putOff = deferred.filter(message => failing.some(id => message.startsWith(`${id}:`)));
      assert.deepEqual(putOff, [], `no scenario bound to the failed file is put off (${JSON.stringify(options)})`);
      const expected = `${failing.length} scenario(s) bound to tests have a failing record; run \`${lane}\`: `
        + failing.map(id => `${id} (${file})`).join(" ");
      assert.ok(errors.includes(expected), `the failed file is named under its lane (${JSON.stringify(options)}):\n${errors.join("\n")}`);
      // They are still scenarios without a passing record, so that line keeps listing each one, under this lane.
      const listed = errors.some(message => {
        const [, , named, list] = message.match(/^(\d+) scenario\(s\) bound to tests have no passing record; run `([^`]+)`: (\S.*)$/) ?? [];
        return named === lane && failing.every(id => list?.split(" ").includes(id));
      });
      assert.ok(listed, `the scenarios stay on the no-passing-record line under ${lane} (${JSON.stringify(options)})`);
    }
  }
});

