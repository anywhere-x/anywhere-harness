import { spawnSync } from "node:child_process";
import { resolve } from "node:path";
import { loadConfig, loadResults } from "../.agents/skills/develop-harness/scripts/lib.mjs";

function main() {
  if (process.argv.length !== 2) {
    console.error("Usage: npm run test:release");
    return 2;
  }
  const { root, config } = loadConfig();
  const regular = spawnSync(process.execPath, [resolve(root, "scripts/test-engine.mjs"), "suite"], {
    cwd: root, stdio: "inherit",
  });
  if (regular.error) console.error(regular.error.message);
  if (regular.status !== 0) return regular.status ?? 1;

  const { records } = loadResults(root, config);
  const missing = [];
  for (const database of ["postgres", "mysql", "shared"]) {
    const files = config.evidence.cluster_files[database];
    if (!files?.length) {
      missing.push(`${database}: no cluster targets configured`);
      continue;
    }
    for (const file of files) {
      const record = records[file];
      if (!record?.fresh || record.outcome !== "pass" || record.lane !== "cluster" || record.database !== database) {
        missing.push(`${database}: ${file}`);
      }
    }
  }
  if (missing.length) {
    console.error(`Cluster evidence missing, stale or failed:\n${missing.join("\n")}\nRun npm test -- --with-cluster.`);
    return 1;
  }
  console.log("Regular suite and current PostgreSQL, MySQL and shared cluster evidence passed.");
  return 0;
}

process.exitCode = main();
