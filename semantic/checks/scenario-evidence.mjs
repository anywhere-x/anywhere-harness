/* Scenario evidence check (develop-harness extension): a scenario bound to tests must have evidence.
 *
 * The semantic map reads the recorded evidence and shows which scenarios passed. `npm test` reporting
 * `outcome: pass` says only that every test it ran passed: a scenario whose bound tests no lane executed
 * keeps no verdict at all, and nothing here used to say so. A cluster contract whose fixture never started,
 * or a gated case that no standard lane compiles, both look the same from the suite's green line.
 *
 * This check closes that gap from the same evidence the map reads, with no second accounting: the bound
 * scenarios are `scenarioTests` (only bindings whose digest matches), the results are the fresh per-target
 * records, and the gap rule is `scenarioEvidenceGaps` in test-evidence.mjs. A scenario is settled when every
 * file it binds has a passing record. Otherwise it blocks, and the message names where its evidence comes from:
 *
 *   - a lane of this repository, read from `config.json`: `cluster_commands` for a declared PostgreSQL or
 *     MySQL file, the complete cluster lane for a `shared` file, and the standard suite for anything else.
 *     No hand-kept list decides this; adding a file to `cluster_files` is what places it.
 *   - Windows-native files. Their evidence is produced only on a Windows test host, so off Windows it blocks
 *     like any other gap unless the caller passes `--defer-windows`; the deferral is then listed, not hidden.
 *
 * A missing or stale record is a gap; a failed record is a gap. Neither is ever read as a pass. A deferral
 * (`--defer-windows`, `--defer-posix`) is for records this host cannot write, so it covers the first two only:
 * a record that says the test ran here and failed is reported like any other gap, and by name, with the
 * file and its lane, because running that lane again is what shows the failure. */

import { join } from "node:path";

import { allFiles, loadMarks, loadResults, loadScenarios, scenarioTests } from "../../.agents/skills/develop-harness/scripts/lib.mjs";
import { scenarioEvidenceGaps } from "../../.agents/skills/develop-harness/scripts/test-evidence.mjs";

/* This check guards "is the evidence there", not the behaviour of particular constraints; it declares no proves. */
export const proves = [];

export default function checkScenarioEvidence({ root, sem, read, fail, deferWindows = false, deferPosix = false, defer }) {
  const config = JSON.parse(read(join(sem, "config.json")));
  if (!config.evidence) return;
  const inventory = allFiles(root);
  const held = scenarioTests(loadMarks(root, config, inventory), loadScenarios(root, inventory));
  const { state, results } = loadResults(root, config);
  // The two exemptions are anchored to the scenarios their own declarations
  // name. This is a property of the configuration, not of the evidence, so it
  // is checked before the empty-store return below: a dead entry would widen the
  // exemption on a fresh clone just the same.
  const { gaps, undeclared, undeclaredPosix } = scenarioEvidenceGaps({ held, results: results ?? {}, config, deferWindows, deferPosix });
  if (undeclared.length) {
    fail("scenario evidence", `${undeclared.length} file(s) are declared Windows-native in windows_native_evidence.tests but bound by none of the declared Windows scenarios; remove them or bind them: ${undeclared.join(" ")}`);
  }
  if (undeclaredPosix.length) {
    fail("scenario evidence", `${undeclaredPosix.length} file(s) are declared POSIX-native in posix_native_evidence.tests but bound by none of the declared POSIX scenarios; remove them or bind them: ${undeclaredPosix.join(" ")}`);
  }
  // A checkout that has never run a suite holds no evidence at all. That is the
  // known starting point, not a finding (the map treats it the same way), so
  // the check names the command that produces evidence and blocks nothing. As
  // soon as one record exists, every bound scenario is held to the rule.
  if (state === "无") {
    const command = config.evidence.bootstrap_command ?? "npm test";
    return `scenario evidence: none recorded yet; run \`${command}\` to produce it`;
  }
  const bound = [...held.values()].filter((files) => files.length).length;
  const settled = bound - gaps.length;

  const byLane = new Map(); // lane → scenarios waiting on it
  const failedByLane = new Map(); // lane → scenario (file) entries whose record failed there
  for (const gap of gaps) {
    if (gap.deferred) continue;
    for (const lane of gap.lanes) byLane.set(lane, [...(byLane.get(lane) || []), gap.scenario]);
    // A failed record is a verdict this host wrote itself, so the file is named:
    // the lane is asked to show the failure again, not to produce a first record.
    for (const lane of gap.failedLanes) {
      failedByLane.set(lane, [...(failedByLane.get(lane) || []), `${gap.scenario} (${gap.failed.join(", ")})`]);
    }
  }
  for (const [lane, scenarios] of byLane) {
    fail("scenario evidence", `${scenarios.length} scenario(s) bound to tests have no passing record; run \`${lane}\`: ${scenarios.join(" ")}`);
  }
  for (const [lane, entries] of failedByLane) {
    fail("scenario evidence", `${entries.length} scenario(s) bound to tests have a failing record; run \`${lane}\`: ${entries.join(" ")}`);
  }
  const native = { windows: "Windows-native", posix: "POSIX-native" };
  for (const gap of gaps.filter((item) => item.deferred)) {
    defer("scenario evidence", `${gap.scenario}: only ${native[gap.kind]} tests are bound and none has a record here (${gap.files.join(", ")})`);
  }
  const deferred = gaps.filter((item) => item.deferred).length;
  return `scenario evidence: ${settled}/${bound} bound scenarios have a passing record`
    + `${gaps.length ? `, ${gaps.length - deferred} without` : ""}${deferred ? `, ${deferred} native deferred` : ""} (evidence ${state})`;
}
