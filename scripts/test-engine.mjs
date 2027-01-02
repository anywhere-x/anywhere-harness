import { spawnSync } from "node:child_process";
import { availableParallelism, tmpdir } from "node:os";
import { copyFileSync, existsSync, globSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { basename, delimiter, isAbsolute, join, relative, resolve, sep } from "node:path";
import { curatedTargetWeights, lptShards, partitionNodeStage, rustTestBudget, rustTestScheduling, testSlots } from "./rust-test-scheduling.mjs";
import {
  cacheChildEnvironment, driverTargetDir, prepareSharedTarget, reclaimLeastRecentlyUsed,
  spawnCacheCargo, spawnCacheCargoSync, spawnCacheChild, spawnCacheChildSync, withCacheUse, workspaceCargoPaths,
} from "./rust-target-cache.mjs";
import { databasePath, databaseTools, databaseVersion, posixShellInstall, posixShellPath, readMachine } from "./machine.mjs";
import { checkLockfilePlatforms, describeFailures, unpublishedPlatforms } from "./lockfile-platforms.mjs";
import { matchAny, targetInputFiles, withDigestMemo } from "../.agents/skills/develop-harness/scripts/lib.mjs";
import { changedPaths, globalDevelopmentChange, rustDevelopmentSelection } from "./test-engine-select.mjs";
import { withCargo as withWorkspaceCargo } from "./with-cargo.mjs";
import {
  recordNodeEvidence, recordRustEvidence, recordSuiteEvidence, runNodeTests, runRustTests,
} from "../.agents/skills/develop-harness/scripts/test-evidence.mjs";

const mode = process.argv[2];
if (!new Set(["cargo", "env", "test", "rust-fast", "sdk", "device", "evidence", "suite", "dev", "cluster"]).has(mode)) {
  console.error("Usage: node scripts/test-engine.mjs <cargo|env|test|rust-fast|sdk|device|evidence|suite|dev|cluster>");
  process.exit(2);
}

// Targeted checks use the same cache lease and eviction policy as the suite.
// Do not let a Cargo option redirect writes, or interpret libtest args as Cargo options.
const [subcommand, ...cargoArgs] = process.argv.slice(3);
if (mode === "cargo") {
  const separator = cargoArgs.indexOf("--");
  const flags = separator < 0 ? cargoArgs : cargoArgs.slice(0, separator);
  if (!["test", "build", "check"].includes(subcommand) ||
      flags.some(arg => /^--(?:target-dir|artifact-dir|build-dir|config|manifest-path)(?:=|$)/.test(arg))) {
    console.error("Usage: npm run cargo -- <test|build|check> [args]; the driver owns the workspace and cache paths.");
    process.exit(2);
  }
}

const root = resolve(import.meta.dirname, "..");
const cargoTestArgs = ["test", "--workspace", "--locked", "--offline", "--message-format=json-render-diagnostics"];
// `variable` is a test-fixture variable: the suite driver hands the executable Cargo just built to
// the tests' processes through it, like the ANYWHERE_TEST_* family beside it. No product code reads
// it; the engine executable is designated only by `StartEngineOptions.executablePath` (RT-03).
const deviceIntegration = {
  cargoPackage: "anywhere-device-executor", binary: "anywhere-device", variable: "ANYWHERE_TEST_DEVICE_BIN",
  cwd: resolve(root, "packages/engine-sdk"), tests: "tests/reverse-device-{rust,sdk}.test.mjs",
};
// The Device is a companion here as well (RT-02): the Engine no longer looks for it beside itself, so a
// stage whose tests start a local device must be handed the Device executable, as the stages below are.
const sdkIntegration = {
  cargoPackage: "anywhere-engine-server", binary: "anywhere-engine", variable: "ANYWHERE_TEST_ENGINE_BIN",
  companions: [{ ...deviceIntegration, variable: "ANYWHERE_TEST_DEVICE_BIN" }],
  cwd: root,
  tests: [
    "packages/engine-runtime/tests/rust-engine.integration.test.ts",
    "packages/engine-runtime/tests/archive-config.test.ts",
    ...(process.platform === "win32" ? ["packages/engine-runtime/tests/windows-packed-runtime.test.ts"] : []),
  ],
};
const fixedMcpIntegration = {
  cargoPackage: sdkIntegration.cargoPackage, binary: sdkIntegration.binary, variable: "ANYWHERE_FIXED_MCP_ENGINE_BIN",
  companions: [{ ...deviceIntegration, variable: "ANYWHERE_FIXED_MCP_DEVICE_BIN" }],
  env: { ANYWHERE_FIXED_MCP_SDK_DIST: resolve(root, "packages/engine-sdk/dist") },
  // Short fixtures share the two ordinary lanes. The large media tests
  // occupy a third slot in sequence.
  groups: [
    ["packages/engine/crates/engine-server/tests/fixed_http_mcp_reverse_lane_a.test.mjs",
      "packages/engine/crates/device-executor/tests/http_mcp_loopback.test.mjs"],
    ["packages/engine/crates/engine-server/tests/fixed_http_mcp_reverse_lane_b.test.mjs",
      "packages/engine/crates/engine-server/tests/fixed_http_mcp_reverse_media_revoked.test.mjs"],
    "*",
  ],
  // Both of these keep a ~50 MiB body resident, so they run one process at a
  // time: overlapping them previously put six large shards in flight and
  // pushed the stage to a 3.19 GB RSS peak. The chain still overlaps the lanes
  // above, which hold no such body.
  serial: [
    ["packages/engine/crates/engine-server/tests/fixed_http_mcp_reverse_media_ws.test.mjs"],
    ["packages/engine/crates/engine-server/tests/fixed_http_mcp_reverse_media_http.test.mjs"],
  ],
  cwd: root, tests: [
    "packages/engine/crates/engine-server/tests/fixed_http_mcp_reverse*.test.mjs",
    "packages/engine/crates/device-executor/tests/http_mcp_loopback.test.mjs",
  ],
};
const sdkDist = resolve(root, "packages/engine-sdk/dist");
const publicDeviceTest = "packages/engine/crates/engine-server/tests/device_endpoint_public.test.mjs";
const clusterRunner = resolve(root, "packages/engine/crates/engine-server/tests/cluster_support/run.mjs");
const productDeviceIntegration = {
  cargoPackage: sdkIntegration.cargoPackage, binary: sdkIntegration.binary, variable: "PRODUCT_DEVICE_ENGINE_BIN",
  companions: [{ ...deviceIntegration, variable: "PRODUCT_DEVICE_RUST_DEVICE_BIN" }],
  env: { PRODUCT_DEVICE_SDK_ENTRY: resolve(sdkDist, "index.js") },
  cwd: root, tests: ["packages/engine/crates/engine-server/src/product_device/ws_smoke.mjs", "packages/device/tests/*.test.mjs"],
};
// An end-to-end regression: a Rust integration test that drives the real Rust Device process
// (`anywhere-device http`) from the real Engine. The test spawns the Device binary itself, which
// the plain `cargo test --workspace` stage does not hand to another package's test target, so the
// target is gated behind a Cargo feature (see anywhere-engine-server/Cargo.toml) and the suite
// builds the Device binary first and runs the test in its own stage. Without the feature Cargo
// neither builds nor runs it, so rust-workspace and rust-fast stay as they are.
// The one feature set every instrumented `anywhere-engine-server` stage builds the crate with:
// `engine-server:diagnostics`, `engine-server:p0-exact-fault`, `engine-server:device-receipt:test`
// and the cluster tier's `cluster:p0-exact-fault` (`clusterModes` below). Cargo keys a crate's
// artifact by its whole feature set, member by member, and the driver builds with
// `incremental=false`, so stages on different sets compile and link the whole crate once each.
// The Device-receipt stage used to pass `node-device-receipt` alone, a feature that enables
// nothing (`= []` in Cargo.toml) and exists only to gate the test target, and paid a full rebuild
// for one case (31.1 s measured). Its test starts the Engine with `env_clear()`, so the
// exact-fault gate is `None` there and the hooks stay inert, exactly as in the diagnostic
// modules. The `node-device-receipt` member is what makes Cargo build that test target at all.
const instrumentedServerFeatures = "database-contract-tests,exact-fault-hooks,node-device-receipt";
const deviceReceipt = {
  // `cargoPackage`/`binary` name what `buildNativeBinary` builds: the Rust Device binary.
  cargoPackage: "anywhere-device-executor", binary: "anywhere-device", variable: "ANYWHERE_TEST_DEVICE_BIN",
  // `testPackage`/`feature`/`test` name the feature-gated Engine test that spawns it. It builds
  // with the shared instrumented feature set so its compilation is the one the other two stages
  // already paid for.
  testPackage: "anywhere-engine-server", feature: instrumentedServerFeatures, test: "node_device_receipt",
};
const options = {
  cwd: resolve(root, "packages/engine"),
  stdio: "inherit",
  spawn: spawnCacheCargo,
  spawnSync: spawnCacheCargoSync,
  // Cargo's offline flag does not control the rustup proxy.
  env: { ...process.env, RUSTUP_AUTO_INSTALL: "0" },
};

async function withTestCache(run) {
  const { env } = options;
  const directory = prepareSharedTarget(driverTargetDir());
  const limit = process.env.ANYWHERE_DRIVER_TARGET_LIMIT ? Number(process.env.ANYWHERE_DRIVER_TARGET_LIMIT) : undefined;
  delete env.CARGO_BUILD_TARGET_DIR;
  env.CARGO_INCREMENTAL ??= mode === "dev" ? "1" : "0";
  env.CARGO_PROFILE_DEV_DEBUG = "1";
  env.CARGO_PROFILE_TEST_DEBUG = "1";
  const reclaim = () => {
    const result = reclaimLeastRecentlyUsed(directory, limit);
    if (result?.removed.length) console.error(`[test-engine] Reclaimed ${result.removed.length} Rust cache files.`);
    return result;
  };
  reclaim();
  try {
    return await withCacheUse(directory, lease => {
      Object.assign(env, cacheChildEnvironment({}, lease), workspaceCargoPaths(directory, root));
      return run();
    }, root);
  } finally {
    reclaim();
  }
}

function readConfig() {
  return JSON.parse(readFileSync(resolve(root, "semantic/config.json"), "utf8"));
}

function rustEvidencePath(defaultPath) {
  const override = process.env.ANYWHERE_RUST_EVIDENCE_PATH;
  if (!override) return defaultPath;
  const output = resolve(root, override);
  const harness = resolve(root, ".harness");
  const relativeOutput = relative(harness, output);
  const insideHarness = relativeOutput.split(sep)[0] !== ".." && !isAbsolute(relativeOutput);
  if (insideHarness && output !== resolve(root, defaultPath)) {
    throw new Error("Use the fixed Rust evidence path under .harness or put the custom output outside .harness.");
  }
  return output;
}

function runCargo(cargo, spawnOptions) {
  if (mode === "cargo") {
    return spawnCacheCargoSync(cargo, [subcommand, "--locked", "--offline", ...cargoArgs], spawnOptions);
  }
  if (mode === "test") {
    const { evidence, exitCode, error, signal } = recordRustEvidence({
      root, config: { ...readConfig(), results: rustEvidencePath(".harness/results-rust.json") },
      scope: "rust-workspace", cargo, cargoArgs: cargoTestArgs, spawnOptions,
    });
    console.log(`[test-engine] Rust evidence ${evidence.scope_outcome}, input ${evidence.digest}; full-suite outcome remains unevaluated.`);
    return { status: exitCode, error, signal };
  }
  if (mode === "sdk" || mode === "device") {
    const integration = mode === "sdk" ? sdkIntegration : deviceIntegration;
    const build = buildNativeBinary(cargo, spawnOptions, integration);
    if (build.status !== 0) return build;
    if (!build.executablePath) return { status: 1 };
    // The companions the suite hands these tests (the Device beside the Engine, for a test that
    // starts a local one) are handed here too, so a stage run alone sees what the suite gives it.
    const env = { ...spawnOptions.env, [integration.variable]: build.executablePath };
    for (const companion of integration.companions ?? []) {
      const beside = buildNativeBinary(cargo, spawnOptions, companion);
      if (beside.status !== 0) return beside;
      if (!beside.executablePath) return { status: 1 };
      env[companion.variable] = beside.executablePath;
    }
    const { cwd, tests } = integration;
    const files = globSync(tests, { cwd }).sort();
    if (files.length === 0) {
      console.error(`[test:${mode}] No files match ${tests} in ${cwd}.`);
      return { status: 1 };
    }
    return spawnCacheChildSync(process.execPath, ["--test", ...files], {
      cwd,
      stdio: "inherit",
      env,
    });
  }
  return cargoMetadata(cargo, spawnOptions, "ignore");
}

function cargoMetadata(cargo, spawnOptions, stdout) {
  const version = spawnSync(cargo, ["--version", "--verbose"], {
    ...spawnOptions,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "inherit"],
  });
  if (version.status !== 0) return version;
  const host = version.stdout.match(/^host: (\S+)\s*$/m)?.[1];
  if (!host) {
    console.error("[test-engine] Cargo did not declare its host platform.");
    return { status: 1 };
  }
  return spawnSync(cargo, ["metadata", "--locked", "--offline", "--format-version=1", "--filter-platform", host], {
    ...spawnOptions,
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
    stdio: ["ignore", stdout, "inherit"],
  });
}

/** Reuse identical default build requests in the regular suite's build phase. */
function buildNativeBinaries(cargo, spawnOptions, artifacts, completedBuilds) {
  const found = new Map();
  for (const artifact of artifacts) {
    const key = JSON.stringify([artifact.cargoPackage, artifact.binary]);
    let executable = completedBuilds?.paths.get(key);
    if (!executable) {
      const build = buildNativeBinary(cargo, spawnOptions, artifact);
      if (build.status !== 0) return build;
      if (!build.executablePath) return { status: 1 };
      executable = build.executablePath;
      if (completedBuilds) {
        // Cargo can replace its published binary while preparing test targets.
        completedBuilds.directory ??= mkdtempSync(join(tmpdir(), "anywhere-suite-bin-"));
        executable = join(completedBuilds.directory, basename(executable));
        copyFileSync(build.executablePath, executable);
        completedBuilds.paths.set(key, executable);
      }
    }
    found.set(artifact.variable, executable);
  }
  return { status: 0, executables: found };
}

function buildNativeBinary(cargo, spawnOptions, { cargoPackage, binary }) {
  const build = spawnCacheCargoSync(cargo, [
    "build", "--locked", "--offline", "-p", cargoPackage,
    "--bin", binary, "--message-format=json-render-diagnostics",
  ], {
    ...spawnOptions,
    encoding: "utf8",
    maxBuffer: 8 * 1024 * 1024,
    stdio: ["ignore", "pipe", "inherit"],
  });
  // Cargo reports the exact artifact even when the caller uses CARGO_TARGET_DIR.
  let executablePath;
  for (const line of (build.stdout || "").split("\n")) {
    if (!line.trim()) continue;
    const event = JSON.parse(line);
    if (event.reason === "compiler-message" && event.message.rendered) {
      process.stderr.write(event.message.rendered);
    }
    if (event.reason === "compiler-artifact" && event.target.name === binary && event.target.kind.includes("bin")) {
      executablePath = event.executable;
    }
  }
  if (build.status !== 0) return build;
  if (typeof executablePath === "string") console.log(`[test-engine] Testing with ${executablePath}`);
  else console.error(`[test-engine] Cargo did not report the ${binary} executable.`);
  return { status: build.status, executablePath };
}

function withCargo(run) {
  return withWorkspaceCargo(root, options, run);
}

function macosPrivateDeviceStage(threads) {
  return { name: "device-executor:macos-private-http", run: (watched, assertUnchanged) => withCargo(
    (cargo, spawnOptions) => {
      const packageArgs = ["--locked", "--offline", "-p", "anywhere-device-executor",
        "--features", "private-http-shell-test"];
      const fixture = spawnCacheCargoSync(cargo, ["build", ...packageArgs, "--example", "http-shell-fixture"], spawnOptions);
      if (fixture.status !== 0) {
        return { exit_code: fixture.status, signal: fixture.signal, error: fixture.error, passed: false };
      }
      assertUnchanged();
      return runRustTests({
        root, watched, cargo,
        cargoArgs: ["test", ...packageArgs, "--test", "stdio_mcp",
          "--message-format=json-render-diagnostics", "--", `--test-threads=${threads}`],
        spawnOptions: { ...spawnOptions, env: {
          ...spawnOptions.env,
          ANYWHERE_TEST_NODE: process.execPath,
          ANYWHERE_TEST_PROTOCOL: resolve(root, "packages/device-protocol/dist/protocol.js"),
          ANYWHERE_TEST_SDK_INDEX: resolve(sdkDist, "index.js"),
        } },
      });
    },
  ) };
}

function cargoMain() {
  const { error, signal, status } = withCargo(runCargo);
  if (error) {
    console.error(`[test-engine] Could not start Cargo: ${error.message}`);
  } else if (signal) {
    console.error(`[test-engine] Cargo stopped by ${signal}.`);
  } else if (mode === "env") {
    if (status === 0) {
      console.log("[test:env] Cargo resolved locked Rust dependencies offline.");
    } else {
      console.error("[test:env] If dependencies are missing, run `cargo fetch --locked` from packages/engine with the same toolchain.");
    }
  }
  return status ?? 1;
}

/* `test:env` is the entry that asks "is this checkout ready to test", so it is where the two
 * locked dependency graphs are both checked: Cargo's offline, and npm's on every platform the
 * workspace declares a platform package for.
 *
 * The npm check reads the lockfile first and plans `npm ci --offline` second, over a copy of the
 * tracked tree; it writes nothing here. Reading comes first because a plan fetches nothing: on a
 * cold cache it accepts a lock whose platform entries carry no version, and it never sees a
 * `resolved` that names another tarball. Either installs without an engine. An entry of a
 * published platform that cannot be installed blocks, and so does a plan that fails. */
async function envMain() {
  const cargo = cargoMain();
  const lockfile = await checkLockfilePlatforms(root);
    console.log(`[test:env] lock entries: ${lockfile.audit.blocking.length} blocking, `
      + `${lockfile.audit.unpublished.length} on unpublished platforms (reported), `
      + `${lockfile.audit.pending.length} pending this release (reported) (${lockfile.duration_ms} ms incl. plans).`);
    if (lockfile.audit.pending.length) {
      // A release branch names the platform packages at the version it is about to publish: the one state it
      // is allowed to be in, said plainly and not blocking. On any other branch the same lockfile blocks, so
      // a version bumped outside a release cannot hide behind this line.
      const versions = [...new Set(lockfile.audit.pending.map(item => item.version))].join(", ");
      console.log(`[test:env] ${lockfile.audit.pending.length} platform entries are declared at ${versions} and resolve to nothing: `
        + "pending this release (reported, not blocking).");
    }
  for (const platform of lockfile.platforms) {
    console.log(`[test:env] npm ci ${platform.os}-${platform.cpu}: ${platform.status === 0 ? "planned" : "FAIL"} (${platform.duration_ms} ms)`);
  }
  if (!lockfile.ok) {
    for (const line of describeFailures(lockfile)) console.error(`[test:env] ${line}`);
    console.error("[test:env] package-lock.json cannot give this checkout a working install. Regenerate it: delete package-lock.json, run `npm install --package-lock-only` against the default registry from a clean tree, and review the diff.");
    return 1;
  }
  const absent = unpublishedPlatforms(lockfile);
  console.log(`[test:env] npm ci planned on ${lockfile.platforms.length} platforms offline.`
    + (absent.length ? ` No complete entry for: ${absent.join(", ")} (reported, not blocking).` : ""));
  return cargo === 0 ? 0 : 1;
}

// Cloud acceptance owns temporary SQL and Redis instances. Collect its Rust
// results through the same formatter and input digest used by the local suite.
const clusterModes = new Map([
  ["admin", { mode: "--admin", package: "anywhere-engine-server", targets: ["admin_surface"] }],
  ["process", { mode: "", package: "anywhere-engine-server", targets: ["cluster_process"] }],
  ["tool-manifest", { mode: "--tool-manifest", package: "anywhere-engine-server", targets: ["cluster_tool_manifest"] }],
  ["store-blocking", { mode: "--store-blocking", package: "anywhere-engine-store", targets: ["postgres_blocking", "mysql_blocking"] }],
  ["store-error-classification", { mode: "--store-error-classification", package: "anywhere-engine-store",
    targets: ["postgres_error_classification", "mysql_error_classification"] }],
  ["store-contracts", { mode: "--store-contracts", package: "anywhere-engine-store", targets: [] }],
  ["device-endpoint", { mode: "--device-endpoint", package: "anywhere-engine-server", targets: ["device_endpoint_process"] }],
  ["p0-exact-fault", { mode: "--p0-exact-fault", package: "anywhere-engine-server", targets: ["p0_cluster"],
    // The same string the standard tier's three instrumented stages pass, so
    // `anywhere-engine-server` is compiled once for all four. Cargo keys a
    // crate's artifact by its whole feature set, member by member, and an
    // empty feature (`node-device-receipt = []`) still makes a different key:
    // the shared cache held one build per distinct set. `node-device-receipt`
    // enables nothing, so the p0 lane's build is unchanged by carrying it.
    features: instrumentedServerFeatures }],
]);

function withClusterCargo(selected, tail, run, fixtureEnv = {}) {
  return withCargo((cargo, spawnOptions) => {
    // Probe Cargo before using the proxy so withCargo can still handle ENOENT.
    const available = spawnSync(cargo, ["--version"], { ...spawnOptions, stdio: "ignore" });
    if (available.status !== 0) {
      return { ...available, exit_code: available.status, passed: false };
    }
    return run({
      cargo: resolve(root, "scripts/cluster-cargo-proxy.mjs"),
      cargoArgs: ["test", "--locked", "--offline", "--features", selected.features ?? "database-contract-tests",
        "-p", selected.package, ...selected.targets.flatMap(test => ["--test", test]), ...tail],
      spawnOptions: {
        ...spawnOptions,
        spawn: spawnCacheChild,
        spawnSync: spawnCacheChildSync,
        env: {
          ...spawnOptions.env,
          ...fixtureEnv,
          ANYWHERE_CLUSTER_INNER: "0",
          ANYWHERE_CLUSTER_MODE: selected.mode,
          ANYWHERE_CLUSTER_REAL_CARGO: cargo,
        },
      },
    });
  });
}

function clusterMain() {
  const [, , , lane, ...tail] = process.argv;
  const selected = clusterModes.get(lane);
  const separator = tail.indexOf("--");
  const targetArgs = separator < 0 ? tail : tail.slice(0, separator);
  const libtestArgs = separator < 0 ? [] : tail.slice(separator);
  const targets = [];
  for (let index = 0; index < targetArgs.length; index += 2) {
    const name = targetArgs[index + 1];
    if (targetArgs[index] !== "--test" || !name || !/^[a-zA-Z0-9_-]+$/.test(name)) break;
    targets.push(name);
  }
  if (!selected || targets.length * 2 !== targetArgs.length || (targets.length && lane !== "store-contracts")) {
    console.error(`Usage: node scripts/test-engine.mjs cluster <${[...clusterModes.keys()].join("|")}> [--test <target> ... (store-contracts only)] [-- <libtest args>]`);
    return 2;
  }
  const scope = targets.length ? "cluster-store-targeted" : `cluster-${lane}`;
  const targetConfig = readConfig();
  const result = withClusterCargo({ ...selected, targets: targets.length ? targets : selected.targets }, libtestArgs, cluster => recordRustEvidence({
    root,
    config: { ...targetConfig, results: rustEvidencePath(`.harness/results-${scope}.json`) },
    targetConfig,
    scope,
    ...cluster,
  }));
  if (!result.evidence) {
    console.error("[test:cluster] Cargo unavailable.");
    return result.status ?? 1;
  }
  const { evidence, exitCode } = result;
  for (const [file, record] of Object.entries(evidence.files)) {
    console.log(`[test:cluster] ${record.status} ${file}`);
  }
  console.log(`[test:cluster] ${scope}: ${evidence.scope_outcome}, input ${evidence.digest}, exit ${evidence.exit_code}.`);
  return exitCode;
}

function singleDatabaseMain(database) {
  const targetConfig = readConfig();
  const expectedFiles = targetConfig.evidence.cluster_files[database];
  if (!expectedFiles?.length) {
    console.error(`[test:cluster] No targets configured for ${database}.`);
    return 2;
  }
  const scope = `cluster-${database}`;
  const result = withClusterCargo(clusterModes.get("store-contracts"), [], cluster => recordRustEvidence({
    root, config: { ...targetConfig, results: `.harness/results-${scope}.json` },
    targetConfig, scope, expectedFiles, ...cluster,
  }), { ANYWHERE_CLUSTER_DATABASE: database });
  if (!result.evidence) return result.status ?? 1;
  // Nothing ran: the reason is on disk as well as above, so a failed lane can
  // be read back from its result file instead of only from the terminal.
  if (result.evidence.failure) console.error(`[test:cluster] ${scope} ran no test harness:\n${result.evidence.failure}`);
  console.log(`[test:cluster] ${scope}: ${result.evidence.scope_outcome}, input ${result.evidence.digest}.`);
  return result.exitCode;
}

async function evidenceMain() {
  const config = { ...readConfig(), results: ".harness/results-node.json" };
  const { evidence, exitCode } = await recordNodeEvidence({
    root, config, scope: "mock-model",
    files: ["packages/mock-model/tests/response-turns.test.mjs"],
  });
  for (const [file, record] of Object.entries(evidence.files)) {
    console.log(`[test:evidence] ${record.status} ${file} (exit ${record.exit_code})`);
  }
  if (evidence.end_digest !== evidence.digest) {
    console.error("[test:evidence] Inputs changed during the run. File evidence was discarded.");
  }
  console.log(`[test:evidence] Scope ${evidence.scope_outcome}, full suite unevaluated. Input ${evidence.digest}.`);
  return exitCode;
}

/** The files a stage's patterns select, and what each declared shard's patterns match: both
 * absolute, deduplicated, with no filesystem knowledge left in the partition itself. */
function shardMatches(cwd, patterns) {
  const expand = entry => [...new Set(globSync(entry, { cwd }).map(file => resolve(cwd, file)))];
  return [patterns].flat().flatMap(expand);
}

/** The split `engine-sdk:test` used before per-file history: the known-heavy
 * file first, then every other file by turn. Kept as the fallback for a run that
 * has no case counts to balance on. */
function parityShards(files) {
  const shards = [[], []];
  const ordered = [...files].sort((left, right) => Number(right.endsWith("/device-local.test.ts"))
    - Number(left.endsWith("/device-local.test.ts")));
  ordered.forEach((file, index) => shards[index % shards.length].push(file));
  return shards;
}

/** Each file's case count from the previous suite run, keyed by absolute path,
 * for `lptShards`. Read from `.harness/results.json` and nowhere else.
 *
 * This must be read while that file still holds the previous run: the suite
 * recorder rewrites it as its first act, before any stage starts, so the counts
 * are read once when the stages are built, never inside a stage. A missing,
 * unreadable or differently-shaped file yields `{}`, and `lptShards` then
 * declines — the caller's parity split runs instead. Only files of `stage` are
 * returned; a file with no recorded count is left out on purpose, so the
 * balance is not made on half a picture. */
function previousCaseCounts(stage) {
  let evidence;
  try { evidence = JSON.parse(readFileSync(resolve(root, ".harness/results.json"), "utf8")); }
  catch { return {}; }
  const files = evidence?.stages?.find(entry => entry?.name === stage)?.files;
  if (!files || typeof files !== "object") return {};
  const counts = {};
  for (const [file, record] of Object.entries(files)) {
    const tests = record?.counts?.tests;
    if (record?.status === "pass" && Number.isSafeInteger(tests) && tests >= 0) {
      counts[resolve(root, file)] = tests;
    }
  }
  return counts;
}

/** Resolve a stage's declared process partition against the files this checkout actually
 * selected. The partition itself is `partitionNodeStage`; this expands its patterns. A
 * declared shard that does not exist here (an older tree, or a fixture that still ships one
 * file) is skipped, and every unclaimed file joins the remainder group. Coverage is checked
 * again by the runner against the real selection, so a file can never run twice or vanish. */
function partitionGroups({ cwd, tests, groups }) {
  const selected = shardMatches(cwd, [tests].flat());
  const { concurrent, rest } = partitionNodeStage({
    selected,
    shards: groups.filter(group => group !== "*").map(group => shardMatches(cwd, [group].flat())),
    remainder: groups.includes("*"),
  });
  return [...concurrent, ...(rest.length ? [rest] : [])];
}

/** Run one stage's files as a set of shards, with an optional serial chain.
 * `groups` shards run concurrently (as `runNodeTests` does); each `serial`
 * shard then runs on its own, and the chain as a whole overlaps the concurrent
 * shards. Splitting the files across calls keeps the runner's exactly-once
 * partition check intact for every call. */
async function runShardedNodeStage({ cwd, tests, env, groups, serial, slots }) {
  const selected = shardMatches(cwd, [tests].flat());
  const chosen = new Set(selected);
  const resolveShards = shards => (shards ?? []).map(pattern =>
    shardMatches(cwd, pattern).filter(file => chosen.has(file))).filter(files => files.length);
  const serialShards = resolveShards(serial);
  const inSerial = new Set(serialShards.flat());
  const concurrent = partitionGroups({ cwd, tests, groups })
    .map(files => files.filter(file => !inSerial.has(file))).filter(files => files.length);
  const parallel = serialShards.flat().length + concurrent.flat().length;
  if (new Set([...serialShards.flat(), ...concurrent.flat()]).size !== parallel || parallel !== selected.length) {
    return { exit_code: null, passed: false, files: {}, error: new Error(
      `Node test shards must cover every selected file exactly once (${parallel} of ${selected.length})`) };
  }
  const runOnce = (paths, sharded) => runNodeTests({
    spawnChild: spawnCacheChild,
    root, cwd, patterns: paths, env, slots,
    ...(sharded && { groups: { files: sharded } }),
  });
  const chain = async () => {
    let merged = { exit_code: 0, files: {} };
    for (const shard of serialShards) {
      const run = await runOnce(shard, null);
      merged = { exit_code: run.exit_code ?? merged.exit_code, files: { ...merged.files, ...run.files } };
      if (run.exit_code !== 0 || run.error) return { ...run, files: merged.files };
    }
    return merged;
  };
  const [lanes, media] = await Promise.all([
    concurrent.length ? runOnce(concurrent.flat(), concurrent) : { exit_code: 0, files: {} },
    chain(),
  ]);
  const files = { ...lanes.files, ...media.files };
  const failed = [lanes, media].find(result => (result.exit_code ?? 0) !== 0 || result.error);
  return { exit_code: failed?.exit_code ?? 0, signal: failed?.signal ?? null, error: failed?.error ?? null,
    files, passed: !failed && Object.values(files).every(file => file.status === "pass") };
}

function nativeStages(name, integration, completedBuilds, { additional = () => [], slots, concurrency, shardCosts } = {}) {
  const artifacts = [integration, ...(integration.companions ?? [])];
  const binaries = {};
  return [
    { name: name + ":cargo-build", run() {
      const build = withCargo((cargo, spawnOptions) => buildNativeBinaries(cargo, spawnOptions, artifacts, completedBuilds));
      if (build.status !== 0) {
        return { exit_code: build.status, signal: build.signal, error: build.error, passed: false };
      }
      for (const [variable, path] of build.executables) binaries[variable] = path;
      return { exit_code: 0, passed: true };
    } },
    { name: name + ":test", nodeTests: { cwd: integration.cwd, patterns: [integration.tests].flat() },
      needsNative: true,
      run(_watched, _assertUnchanged, patterns = [integration.tests].flat()) {
      if (!artifacts.every(artifact => binaries[artifact.variable])) {
        return { exit_code: null, error: new Error("Cargo did not provide all required executables") };
      }
      // The fixed-MCP stage keeps its two resident payload shards serialized and
      // runs the ordinary lanes (including the revoked-Run shard) beside them.
      const env = { ...options.env, ...integration.env, ...binaries };
      if (integration.shardFiles) {
        const files = shardMatches(integration.cwd, patterns);
        // Two child processes. With the previous run's per-file case counts the
        // split is longest-first (`lptShards`, heaviest shard listed first);
        // without them — a first run, or a file the history does not know — it
        // falls back to the parity split below. That fallback only put the
        // one known-heavy file first: measured on `18368af` it gave one shard
        // 165 cases and the other 214, so the second child carried the stage
        // for the difference. Case count is the weight: the result file records
        // each file's cases but not its duration.
        const balanced = lptShards(files, shardCosts, 2);
        const shards = balanced ?? parityShards(files);
        return runNodeTests({ root, cwd: integration.cwd, patterns, env, spawnChild: spawnCacheChild, slots,
          groups: { files: shards.filter(group => group.length) } });
      }
      return integration.groups
        ? runShardedNodeStage({ cwd: integration.cwd, tests: patterns, env,
          groups: integration.groups, serial: integration.serial, slots })
        : runNodeTests({ root, cwd: integration.cwd, patterns, env, spawnChild: spawnCacheChild, slots, concurrency });
    } },
    ...additional(binaries),
  ];
}

function deviceClusterStages(binaries) {
  const fixture = {
    ANYWHERE_REVERSE_FIXTURE_SDK_DIST: sdkDist,
  };
  return [
    { name: "cluster:device-endpoint", lane: "cluster", run: (watched, assertUnchanged) => withClusterCargo(
      clusterModes.get("device-endpoint"), [], cluster => {
        assertUnchanged();
        return runRustTests({ root, watched, ...cluster });
      }, { ...fixture, ANYWHERE_TEST_DEVICE_BIN: binaries.PRODUCT_DEVICE_RUST_DEVICE_BIN },
    ) },
    { name: "cluster:device-endpoint-public", lane: "cluster", run: () => runNodeTests({
      spawnChild: spawnCacheChild,
      root, cwd: root, patterns: [publicDeviceTest],
      env: {
        ...options.env,
        ...fixture,
        ANYWHERE_TEST_WS_ENGINE_BIN: binaries.PRODUCT_DEVICE_ENGINE_BIN,
        ANYWHERE_TEST_WS_RUST_DEVICE_BIN: binaries.PRODUCT_DEVICE_RUST_DEVICE_BIN,
      },
      testArguments: args => [clusterRunner, "--device-endpoint-public", ...args],
    }) },
  ];
}

// The Device-receipt stage builds the Rust Device binary this run, then runs one feature-gated
// Rust integration test through the same collector as `rust-workspace:test`, so it yields the
// formal evidence shape (per-file status, harnesses, exit code) and a failure fails the suite
// like any other stage. It depends on no Node build: the only Node process it starts is a
// test-only TCP proxy (`tests/node_device_receipt/proxy.mjs`) that never runs a Device.
function deviceReceiptStage(name, integration, completedBuilds) {
  let executablePath;
  return [
    { name: name + ":cargo-build", run() {
      const build = withCargo((cargo, spawnOptions) => buildNativeBinaries(cargo, spawnOptions, [integration], completedBuilds));
      executablePath = build.executables?.get(integration.variable);
      return { exit_code: build.status, signal: build.signal, error: build.error, passed: Boolean(executablePath) };
    } },
    { name: name + ":test", run: (watched, assertUnchanged) => withCargo(
      (cargo, spawnOptions) => runRustTests({
        root, watched, cargo, assertUnchanged,
        cargoArgs: [
          "test", "--locked", "--offline", "-p", integration.testPackage,
          "--features", integration.feature, "--test", integration.test,
          "--message-format=json-render-diagnostics",
        ],
        spawnOptions: {
          ...spawnOptions,
          // The test refuses to run without the Device binary, so a missing prerequisite is a
          // failure, never a skip.
          env: { ...spawnOptions.env, [integration.variable]: executablePath },
        },
      }),
    ) },
  ];
}

function developmentSelection(config, paths) {
  const changed = new Set(paths);
  const node = file => {
    const inputs = targetInputFiles(root, config, file);
    return inputs ? [...changed].some(path => inputs.has(path)) : null;
  };
  if (paths.some(path => path.startsWith("semantic/"))) {
    return { fallback: "语义输入变更" };
  }
  let targets = [];
  if (paths.some(path => path.startsWith("packages/engine/"))) {
    const result = withCargo((cargo, spawnOptions) => cargoMetadata(cargo, spawnOptions, "pipe"));
    if (result.status !== 0) return { fallback: "Cargo 依赖图不可用" };
    const selected = rustDevelopmentSelection(root, JSON.parse(result.stdout), paths);
    if (selected.fallback) return { fallback: "Rust 测试目标的依赖路径未能定位" };
    targets = selected.targets;
  }
  const targetNames = new Set(targets.map(target => target.name));
  const affectedPackages = new Set(targets.filter(target => target.broad).map(target => target.package));
  // Keep unclassified executable test inputs visible instead of silently selecting zero tests.
  const sourceChange = paths.some(path => matchAny(path, config.sources ?? []));
  return { node, targets, targetNames, affectedPackages, sourceChange };
}

function developmentRustStages({ targets, affectedPackages }, jobs, threads, weights, slots) {
  const normal = targets.filter(target => target.features.length === 0 &&
    (target.doc || target.test));
  const selectedPackages = [...affectedPackages];
  const exact = new Map();
  for (const target of normal) {
    if (affectedPackages.has(target.package)) continue;
    if (!exact.has(target.package)) exact.set(target.package, []);
    exact.get(target.package).push(target);
  }
  const stage = (name, packages, targets, docs) => {
    const selectors = new Set(targets.filter(target => target.test).map(target =>
      target.kind === "lib" ? "--lib" : `--${target.kind} ${target.name}`));
    const selectorArgs = docs ? [] : [...selectors].flatMap(selector => selector.split(" "));
    const configured = process.env.ANYWHERE_RUST_TARGET_WEIGHTS ?? weights;
    const scopedWeights = configured.split(";")
      .filter(entry => selectors.has(entry.split("=")[0].trim())).join(";");
    const args = [
      ...cargoTestArgs.filter(arg => arg !== "--workspace"),
      ...packages.flatMap(pkg => ["-p", pkg]), ...selectorArgs,
    ];
    const run = (watched, assertUnchanged) => withCargo((cargo, spawnOptions) => runRustTests({
        root, watched, cargo, jobs, assertUnchanged, slots,
        cargoArgs: jobs === 1 ? [...args, "--", `--test-threads=${threads}`] : args,
        docPackages: docs ? packages : [],
        spawnOptions: { ...spawnOptions, env: {
          ...spawnOptions.env, RUST_TEST_THREADS: String(threads),
          ANYWHERE_RUST_TARGET_WEIGHTS: scopedWeights,
          ANYWHERE_RUST_TARGET_TIMINGS: spawnOptions.env.ANYWHERE_RUST_TARGET_TIMINGS ??
            ".harness/rust-target-timings.json",
        } },
    }));
    return { name, run: (watched, assertUnchanged) => jobs === 1
      ? slots.run(threads, () => run(watched, assertUnchanged)) : run(watched, assertUnchanged) };
  };
  return [
    ...(selectedPackages.length ? [stage("rust-development:test", selectedPackages,
      normal.filter(target => affectedPackages.has(target.package)), true)] : []),
    ...[...exact].map(([pkg, targets]) => stage(`rust-development:${pkg}`, [pkg], targets, false)),
  ];
}

function filterDevelopmentStages(stages, selection, threads, jobs, weights, slots) {
  const { node, targetNames, affectedPackages, sourceChange } = selection;
  const wanted = new Map();
  const keep = new Set();
  const flat = stages.flatMap(stage => stage.parallel ?? [stage]);
  for (const stage of flat) {
    if (!stage.nodeTests) continue;
    const { cwd, patterns } = stage.nodeTests;
    const selected = [];
    for (const file of shardMatches(cwd, patterns)) {
      const affected = node(relative(root, file).split(sep).join("/"));
      if (affected === null) {
        console.log(`[test:dev] 全量常规：无法解析 ${relative(root, file)} 的依赖`);
        return stages;
      }
      if (affected) selected.push(file);
    }
    if (!selected.length) continue;
    wanted.set(stage.name, selected);
    if (stage.needsNative) keep.add(stage.name.replace(/:test$/, ":cargo-build"));
    if (selected.some(file => file.startsWith(resolve(root, "packages/engine-runtime") + sep))) {
      keep.add("engine-runtime:build");
    }
    if (stage.name === "conversation:test") {
      keep.add("conversation-data:build");
      keep.add("conversation-skeleton:build");
      keep.add("engine-sdk:build");
    }
    if (stage.needsNative || keep.has("engine-runtime:build") ||
        selected.some(file => file.startsWith(resolve(root, "packages/engine-sdk") + sep))) {
      keep.add("engine-sdk:build");
    }
    if (keep.has("engine-sdk:build") || stage.name === "device-protocol:test") {
      keep.add("device-protocol:build");
    }
  }
  if (targetNames.has("p0_exact_fault") || targetNames.has("p0_boundary_fault")) {
    keep.add("engine-server:p0-exact-fault");
  }
  if (targetNames.has("anywhere-engine")) keep.add("engine-server:diagnostics");
  if (targetNames.has("node_device_receipt") || affectedPackages.has(deviceIntegration.cargoPackage)) {
    keep.add("engine-server:device-receipt:cargo-build");
    keep.add("engine-server:device-receipt:test");
  }
  if (targetNames.has("stdio_mcp")) {
    keep.add("device-executor:macos-private-http");
    keep.add("engine-sdk:build");
    keep.add("device-protocol:build");
  }
  const rust = developmentRustStages(selection, jobs, threads, weights, slots);
  if (!wanted.size && !keep.size && !rust.length && sourceChange) return stages;
  function select(stage) {
    if (stage.name === "rust-workspace:test") return rust.splice(0, 1);
    if (wanted.has(stage.name)) {
      return [{ ...stage, run: (watched, assertUnchanged) =>
        stage.run(watched, assertUnchanged, wanted.get(stage.name)) }];
    }
    return keep.has(stage.name) ? [stage] : [];
  }
  const sdkStages = ["engine-sdk:rust-reverse:test", "engine-sdk:test", "sdk-engine:test"];
  const sdk = flat.filter(stage => sdkStages.includes(stage.name)).flatMap(select);
  const privateHttp = flat.filter(stage => stage.name === "device-executor:macos-private-http").flatMap(select);
  return stages.flatMap(stage => {
    if (!stage.parallel) return stage.name === "device-executor:macos-private-http" ? [] : select(stage);
    const parallel = stage.parallel.filter(member => !sdkStages.includes(member.name)).flatMap(select);
    // Separate Cargo groups may link the same companion binaries. Complete each
    // Rust group before running another one or the later Node stages.
    const remainingRust = stage.parallel.some(member => member.name === "rust-workspace:test")
      ? rust.splice(0) : [];
    if (stage.parallel.some(member => member.name === "rust-workspace:test")) {
      parallel.push(...sdk);
    } else {
      // The selected Node tests use frozen binaries. The private HTTP fixture
      // owns its own Device process and can run after all normal Cargo groups.
      parallel.push(...privateHttp);
    }
    return [...(parallel.length ? [{ parallel }] : []), ...remainingRust];
  });
}

async function suiteMain(devPaths) {
  // npm provides its CLI path for this lifecycle. Calling it through Node also
  // works on Windows without invoking a shell shim.
  const npm = process.env.npm_execpath;
  if (!npm) throw new Error("Run the standard suite through npm test.");
  const args = devPaths ? [] : process.argv.slice(3);
  if (args.length === 1 && args[0] === "--with-cluster=pg") return singleDatabaseMain("postgres");
  if (args.length === 1 && args[0] === "--with-cluster=mysql") return singleDatabaseMain("mysql");
  if (args.length && (args.length !== 1 || args[0] !== "--with-cluster")) {
    console.error("Usage: npm test [-- --with-cluster[=pg|mysql]]");
    return 2;
  }
  const includeCluster = args.includes("--with-cluster");
  // Heavy Cargo targets share slots as libtest case threads, but only inside
  // the same budget: the total stays `budget` case threads. A manual jobs or
  // thread setting keeps its own meaning, so the plan steps aside for it.
  const config = readConfig();
  const globalChange = devPaths?.find(path => globalDevelopmentChange(path, config));
  let selection = devPaths && !globalChange ? developmentSelection(config, devPaths) : null;
  if (globalChange || selection?.fallback) {
    console.log(`[test:dev] 全量常规：${globalChange ?? selection.fallback}`);
    selection = null;
  }
  const historyPath = resolve(root, ".harness/rust-target-timings.json");
  const cpus = availableParallelism();
  const weights = curatedTargetWeights(process.env, rustTestBudget(cpus));
  const rustEnv = weights ? { ...process.env, ANYWHERE_RUST_TARGET_WEIGHTS: weights } : process.env;
  if (weights) console.log(`[test-engine] Rust case threads: ${weights}.`);
  let scheduling;
  try {
    scheduling = rustTestScheduling(rustEnv, cpus, process.platform);
  } catch (error) {
    console.error(`[test-engine] ${error.message}`);
    return 2;
  }
  const { jobs, threads, budget, weighted } = scheduling;
  const layout = weighted ? `${jobs} shared case threads` : `${jobs} target groups × ${threads} case threads`;
  const slots = testSlots(budget);
  const workspaceReady = !devPaths && !includeCluster && jobs > 1 ? Promise.withResolvers() : null;
  const privateHttpThreads = process.env.RUST_TEST_THREADS === undefined ? Math.min(3, budget) : threads;
  options.env.RUST_TEST_THREADS ??= String(budget);
  console.log(`[test-engine] Rust scheduling: ${layout}. Shared test concurrency limit: ${budget} of ${cpus} CPUs.`);
  function build(name, workspace, script = "build") {
    return { name, run() {
      const child = spawnSync(process.execPath, [npm, "run", script, "-w", workspace], { cwd: root, stdio: "inherit" });
      return { exit_code: child.status, signal: child.signal, error: child.error };
    } };
  }
  function tests(name, directory, ...patterns) {
    const cwd = resolve(root, directory);
    return { name, run: (_watched, _assertUnchanged, selected = patterns) => runNodeTests({ root, cwd, patterns: selected, slots }), nodeTests: { cwd, patterns } };
  }
  /* One lane of `tests`, narrowed to the cases whose names match `pattern`: run, or not run.
   * `node --test` options go before the files. An excluded case is not collected, so it is not a
   * skipped test in the receipt; the case is still run, by the tier that selects it. */
  function cases(stage, option, pattern) {
    const { cwd, patterns } = stage.nodeTests;
    const testArguments = (args, paths) => ['--test', ...args, option, pattern.source, ...paths];
    return { name: stage.name, run: (_watched, _assertUnchanged, selected = patterns) => runNodeTests({ root, cwd, patterns: selected, slots, testArguments }), nodeTests: { cwd, patterns } };
  }
  const runWorkspace = (watched, assertUnchanged) => withCargo(
      (cargo, spawnOptions) => runRustTests({
        root, watched, cargo, jobs, assertUnchanged, slots,
        onReady: workspaceReady ? () => workspaceReady.resolve(true) : undefined,
        cargoArgs: jobs === 1 ? [...cargoTestArgs, '--', `--test-threads=${threads}`] : cargoTestArgs,
        spawnOptions: { ...spawnOptions, env: {
          ...spawnOptions.env,
          RUST_TEST_THREADS: String(threads),
          ...(weights && { ANYWHERE_RUST_TARGET_WEIGHTS: weights }),
        } },
        // A separate performance history survives the result file rewrite.
        ...(jobs > 1 && { timingPath: historyPath }),
      }),
    );
  const rustWorkspace = { name: "rust-workspace:test", async run(watched, assertUnchanged) {
    try {
      return await (jobs === 1 ? slots.run(threads, () => runWorkspace(watched, assertUnchanged))
        : runWorkspace(watched, assertUnchanged));
    } finally {
      workspaceReady?.resolve(false);
    }
  } };
  const posix = ["darwin", "linux"].includes(process.platform);
  // Every default build is frozen into a private copy as soon as it is made.
  // Nearly every engine-server integration test launches the Engine through
  // `env!("CARGO_BIN_EXE_anywhere-engine")`, a path fixed at compile time to
  // `<target>/debug/anywhere-engine`, so each later Cargo invocation that
  // selects such a target rebuilds that file with its own feature set. A Node
  // lane must therefore never run the file at its usual path while a Rust
  // stage may be rewriting it; it runs the frozen copy. The cluster tier used
  // to rebuild instead of freezing because its stages were serial; now that
  // some overlap, it freezes too. (Rust stages cannot be redirected that way,
  // which is why every stage that rewrites the file runs in one sequence.)
  const completedBuilds = { paths: new Map() };
  const receipt = posix ? deviceReceiptStage("engine-server:device-receipt", deviceReceipt, completedBuilds) : [];
  const reverse = nativeStages("engine-sdk:rust-reverse", deviceIntegration, completedBuilds, { slots });
  const product = posix || process.platform === "win32" || includeCluster
    ? nativeStages("engine-server:product-device", productDeviceIntegration, completedBuilds,
        { slots, additional: includeCluster ? deviceClusterStages : undefined })
    : [];
  const fixed = posix || process.platform === "win32"
    ? nativeStages("engine-server:fixed-http-mcp-reverse", fixedMcpIntegration, completedBuilds, { slots }) : [];
  const sdkNode = nativeStages("engine-sdk", {
    ...sdkIntegration,
    companions: [{ ...deviceIntegration, variable: "ANYWHERE_TEST_DEVICE_BIN" }],
    cwd: resolve(root, "packages/engine-sdk"),
    tests: ["tests/*.test.ts", "tests/!(reverse-device-rust|reverse-device-sdk).test.mjs"],
    shardFiles: Boolean(workspaceReady),
  }, completedBuilds, {
    slots,
    // Four per shard, eight for the two. This stage runs inside the Rust window
    // (it starts once Cargo has prepared the workspace targets), and every child
    // holds `concurrency` shared slots until it exits: at `min(6, budget)` the
    // two shards took 12 of the 12 slots between them and left the other Node
    // lanes in that window an average of 1.4 free slots. Eight leaves four.
    concurrency: Math.min(4, budget),
    // Read here, while `.harness/results.json` is still the previous run's.
    shardCosts: workspaceReady ? previousCaseCounts("engine-sdk:test") : {},
  });
  const sdkEngine = nativeStages("sdk-engine", sdkIntegration, completedBuilds, { slots });
  const buildsOf = (list) => list.filter((stage) => stage.name.endsWith(":cargo-build"));
  const testsOf = (list) => list.filter((stage) => !stage.name.endsWith(":cargo-build"));
  // Run these only after the default binaries are no longer in use. A module
  // mixing regular and diagnostic cases needs one complete libtest receipt:
  // compiling an integration test with the feature does not run the bin's tests.
  const diagnostics = new Map([
    ["bench_trace::tests::", "bench_trace/tests.rs"],
    ["maintenance::delivery::tests::", "maintenance/delivery/tests.rs"],
    ["scheduler::tests::", "scheduler.rs"],
  ]);
  // Every instrumented stage builds `anywhere-engine-server` with the one
  // `instrumentedServerFeatures` set defined beside `deviceReceipt` (module
  // scope, so the Device-receipt stage and the cluster tier's `cluster:p0-exact-fault`
  // name the same string): all four compile the crate once between them instead of
  // once per set. The exact-fault
  // hooks are inert unless a process is given `ANYWHERE_ENGINE_EXACT_FAULT`
  // and a target file (engine-store `exact_fault.rs`: the gate is read once
  // and is `None` without the variable, and every call site is a synchronous
  // `pause()` that returns at once), so the diagnostic modules' behaviour is
  // unchanged by them; nothing in the standard tier sets that variable. The
  // p0 targets and the Device-receipt test use no `database-contract-tests`
  // gate and no rusqlite hook/trace API, so that feature adds no path to them
  // either, and the receipt test's Engine starts with `env_clear()`.
  const instrumentedServer = [
    // The complete feature-enabled bin also needs two databases and a Device.
    // cluster:device-endpoint owns that run. Locally require every declared
    // case in each diagnostic module, in addition to the default workspace.
    { name: "engine-server:diagnostics", run: (watched, assertUnchanged) => withCargo(
      (cargo, spawnOptions) => {
        const files = [...diagnostics.values()].map(path => `packages/engine/crates/engine-server/src/${path}`);
        const execution = runRustTests({
          root, watched: new Set(files), cargo, assertUnchanged, spawnOptions, allowFiltered: true,
          cargoArgs: ["test", "--locked", "--offline", "-p", "anywhere-engine-server",
            "--features", instrumentedServerFeatures, "--bin", "anywhere-engine",
            "--message-format=json-render-diagnostics", "--", `--test-threads=${threads}`, ...diagnostics.keys()],
        });
        const missing = files.filter(file => execution.files[file]?.status !== "pass");
        if (!missing.length || !execution.passed) return execution;
        return { ...execution, passed: false, exit_code: 1,
          error: new Error(`Missing complete diagnostic module receipts: ${missing.join(", ")}`) };
      },
    ) },
    { name: "engine-server:p0-exact-fault", run: (watched, assertUnchanged) => withCargo(
      (cargo, spawnOptions) => runRustTests({
        root, watched, cargo, assertUnchanged, spawnOptions,
        cargoArgs: ["test", "--locked", "--offline", "-p", "anywhere-engine-server",
          "--features", instrumentedServerFeatures, "--test", "p0_exact_fault", "--test", "p0_boundary_fault",
          "--message-format=json-render-diagnostics"],
      }),
    ) },
  ];
  const runtimeTests = tests("engine-runtime:test", "packages/engine-runtime", "tests/runtime.test.ts", "tests/launcher-isolation.test.ts",
    "tests/spawn-error.test.ts", "tests/trusted-seed.test.ts", "tests/package-cold.test.ts", "tests/sync-engine.test.ts",
    "tests/platform-fallback.test.ts");
  const conversationBuilds = [build("conversation-data:build", "@anywhere-x/conversation-data"),
    build("conversation-skeleton:build", "@anywhere-x/conversation-skeleton")];
  const conversationTest = tests("conversation:test", ".", "packages/conversation-data/tests/*.test.mjs",
    "packages/conversation-skeleton/tests/*.test.mjs");
  const protocolTest = tests("device-protocol:test", "packages/device-protocol", "tests/*.test.mjs");
  const mockTest = tests("mock-model-and-native-staging:test", ".", "packages/mock-model/tests/*.test.mjs",
    "packages/engine/tests/*.test.mjs",
    "scripts/stage-native-artifacts.test.mjs", "scripts/build-native.test.mjs", "scripts/build-engine-image.test.mjs",
    "scripts/rust-test-scheduling.test.mjs",
    "scripts/with-cargo.test.mjs", "scripts/rust-target-cache.test.mjs",
    "scripts/test-engine-env.test.mjs",
    "scripts/pack-device-platform.test.mjs", "scripts/pack-engine-platform.test.mjs", "scripts/publish-packages.test.mjs",
    "scripts/release-bundle.test.mjs", "scripts/publish-registry.test.mjs",
  "scripts/pack-library-packages.test.mjs",
  "scripts/lockfile-platforms.test.mjs",
    "scripts/benchmark-engine.test.mjs",
    "scripts/benchmark.test.mjs", "scripts/cluster-selection.test.mjs", "scripts/test-engine-select.test.mjs",
    "scripts/worktree.test.mjs",
    // The harness's own tests and the project extension checks' tests. They used to be
    // reachable only by running their files by hand, so a red one stayed red for weeks
    // without any gate noticing; they share this lane so `npm test` runs them. The bilingual
    // documentation pairing gate (`npm run test:i18n`) is in the same position.
    ".agents/skills/develop-harness/tests/*.test.mjs", ".agents/skills/bilingual-docs/tests/*.test.mjs",
    "semantic/checks/*.test.mjs");
  // A real install of every published platform package downloads three platforms and is the
  // only evidence that a wrong integrity leaves a package out. The standard tier keeps the
  // running platform's install and the wrong-integrity case; the other platforms install in the
  // cluster tier below, which already pays for a long run.
  const otherPlatformsInstall = /^a real install puts the engine and device of every published platform/u;
  const standardOnly = cases(mockTest, "--test-skip-pattern", otherPlatformsInstall);
  const otherPlatforms = cases(tests("lockfile:other-platforms-install", ".",
    ".agents/skills/develop-harness/tests/workspace-platforms.test.mjs"), "--test-name-pattern", otherPlatformsInstall);
  // Native Node tests share the workspace's test phase once Cargo has
  // finished linking and verified its executable plan.
  const besideRust = [protocolTest, conversationTest, standardOnly, ...(posix ? testsOf(fixed) : [])];
  const afterRust = [
    ...(posix ? [] : testsOf(fixed)),
    ...testsOf(reverse),
    ...testsOf(product),
    ...testsOf(sdkNode),
    runtimeTests,
    ...testsOf(sdkEngine),
  ];
  const afterLink = workspaceReady ? afterRust.map(stage => ({
    ...stage,
    async run(...args) {
      if (!(await workspaceReady.promise)) {
        return { exit_code: 1, error: new Error("Cargo did not prepare the workspace test targets") };
      }
      return stage.run(...args);
    },
  })) : [];
  // Stages of the cluster tier that the standard tier does not have.
  const sqliteLongSession = process.platform === "darwin" ? [
    { name: "engine-server:sqlite-long-session", run: (watched, assertUnchanged) => withCargo(
      (cargo, spawnOptions) => {
        assertUnchanged();
        return runRustTests({
          root, watched, cargo, spawnOptions,
          cargoArgs: ["test", "--locked", "--offline", "-p", "anywhere-engine-server",
            "--features", "database-contract-tests", "--test", "dispatch_subagent",
            "--message-format=json-render-diagnostics", "--", `--test-threads=${threads}`, "--show-output"],
        });
      },
    ) },
  ] : [];
  const clusterLane = lane => ({
    name: `cluster:${lane}`,
    lane: "cluster",
    run: (watched, assertUnchanged) => withClusterCargo(clusterModes.get(lane), [], cluster => {
      assertUnchanged();
      return runRustTests({ root, watched, ...cluster });
    }),
  });
  const clusterStoreContracts = clusterLane("store-contracts");
  // The cluster lanes that start PostgreSQL/MySQL/Redis fixtures, in the order
  // they ran when the whole tier was one chain. Each one reserves loopback
  // ports, hands them to its services and waits for them to bind, so no two
  // of these may overlap: two reservations open at once can name the same
  // free port. `cluster:device-endpoint` and `cluster:device-endpoint-public`
  // ride with the product-Device build (see `deviceClusterStages`).
  const clusterLanesWithFixtures = ["admin", "process", "tool-manifest", "p0-exact-fault"].map(clusterLane);
  const stages = includeCluster ? [
    /* Cluster tier layout. What overlaps is decided by two facts about this
     * checkout, not by taste:
     *
     * 1. `env!("CARGO_BIN_EXE_anywhere-engine")` is a compile-time path to
     *    `<target>/debug/anywhere-engine`, and nearly every engine-server
     *    integration test launches the Engine from it. Every Cargo invocation
     *    that selects such a target rewrites that file with its own feature
     *    set. So the stages that rewrite it are listed one after another
     *    below, each a group of its own for the suite recorder (which runs
     *    one group at a time), and every Node lane runs a frozen copy
     *    (`completedBuilds`). To let two such Cargo invocations overlap would
     *    be to run the standard tier's evidence on an Engine built with
     *    another feature set.
     * 2. A cluster lane reserves its loopback ports by listening on 0, closing,
     *    and handing the port to a service that binds a moment later
     *    (`cluster_support/run.mjs` `reservePorts`). Until the service binds,
     *    any other listener that binds port 0 can take the port. The Rust
     *    window binds port 0 constantly (every Engine, Device and Redis fixture
     *    it starts), so no cluster lane opens a reservation during it, and two
     *    cluster lanes never run at once.
     *
     * Measured on the 15-core / 12-slot reference machine, hot cache, before
     * this layout (the whole tier was one chain): 800 seconds. */
    build("device-protocol:build", "@anywhere-x/device-protocol"),
    build("engine-sdk:build", "@anywhere-x/engine-sdk"),
    build("engine-runtime:build", "@anywhere-x/engine-runtime"),
    ...conversationBuilds,
    ...buildsOf(receipt),
    ...buildsOf(reverse),
    ...buildsOf(product),
    ...buildsOf(fixed),
    ...buildsOf(sdkNode),
    ...buildsOf(sdkEngine),
    // The Rust window: the standard tier's own layout, with the Node lanes
    // that need Cargo's executables beside it on frozen copies. No cluster
    // lane runs in this window: the two that ride with the product-Device
    // build are held for the sequence below.
    { parallel: [rustWorkspace, ...besideRust,
      ...afterRust.filter(stage => stage.lane !== "cluster")] },
    // The complete macOS SQLite target is recorded on its own, before any
    // cloud fixture is started, so a failure here stops the tier before it
    // pays for PostgreSQL and MySQL. It rewrites the Engine executable (its
    // test launches the Engine through `CARGO_BIN_EXE_anywhere-engine`), so
    // it cannot share the Rust window above; it is too short to be worth
    // overlapping anything that binds a port.
    ...sqliteLongSession,
    // `store-contracts` builds `anywhere-engine-store` only, so it rewrites
    // no executable. It is the longest single lane of the tier (228–277 s),
    // and nothing is left to run beside it: every Node lane that needs an
    // executable already ran beside the Rust window, and the remaining pure
    // Node lanes either open no listener and take ten seconds (the
    // other-platform install, run below) or are the mock/staging lane, which
    // the Rust window already ran. Overlapping a cluster lane with a lane that
    // binds port 0 is the one thing rule 2 forbids, so it runs alone.
    clusterStoreContracts,
    // The other-platform install (the case `standardOnly` skipped in the Rust
    // window); it downloads packages and starts no listener.
    otherPlatforms,
    // Everything that rewrites the Engine executable, each a stage of its own,
    // in this order. They are separate groups for the suite recorder, which
    // runs one group at a time and stops at the first that fails, so no two of
    // them overlap and a failure leaves the rest `not_run` — the same as any
    // other serial stage. The order is this array; nothing else arranges it.
    ...instrumentedServer,
    ...testsOf(receipt),
    ...clusterLanesWithFixtures,
    ...testsOf(product).filter(stage => stage.lane === "cluster"),
    ...(process.platform === "darwin" ? [macosPrivateDeviceStage(threads)] : []),
  ] : [
    build("device-protocol:build", "@anywhere-x/device-protocol"),
    build("engine-sdk:build", "@anywhere-x/engine-sdk"),
    build("engine-runtime:build", "@anywhere-x/engine-runtime"),
    ...conversationBuilds,
    ...buildsOf(receipt),
    ...buildsOf(reverse),
    ...buildsOf(product),
    ...buildsOf(fixed),
    ...buildsOf(sdkNode),
    ...buildsOf(sdkEngine),
    { parallel: [rustWorkspace, ...besideRust, ...afterLink] },
    ...(!workspaceReady ? [{ parallel: afterRust }] : []),
    ...instrumentedServer,
    ...testsOf(receipt),
    ...(process.platform === "darwin" ? [macosPrivateDeviceStage(privateHttpThreads)] : []),
  ];
  const selected = selection
    ? withDigestMemo(() => filterDevelopmentStages(stages, selection, threads, jobs, weights, slots))
    : stages;
  if (!selected.length) {
    console.log("[test:dev] 没有受影响的常规目标");
    return 0;
  }
  try {
    const { evidence, exitCode } = await recordSuiteEvidence({
      root, config, stages: selected,
      ...(devPaths && { report: ".harness/results-dev.json", lane: "dev" }),
    });
    console.log(`[test-engine] Peak shared test concurrency: ${slots.peak}/${budget}.`);
    console.log(`[test-engine] ${devPaths ? "Development gate" : "Standard suite"}: ${evidence.outcome} (input ${evidence.digest})`);
    return exitCode;
  } finally {
    if (completedBuilds?.directory) rmSync(completedBuilds.directory, { recursive: true, force: true });
  }
}

function rustFastMain() {
  // The development fast lane: cargo runs test binaries one after another while
  // nextest runs them in parallel, matching the reference runner's scheduling
  // (worker pool sized to 80% of the cores). This lane reports plain pass/fail
  // and does not write scenario evidence; the full `npm test` suite remains the
  // recorded gate.
  const jobs = rustTestBudget();
  const toolchain = resolve(root, ".harness");
  const candidates = [
    process.env.CARGO_HOME && `${process.env.CARGO_HOME}/bin/cargo-nextest`,
    `${toolchain}/cargo/bin/cargo-nextest`,
  ].filter(Boolean);
  const binDir = `${toolchain}/cargo/bin`;
  const env = {
    ...options.env,
    ...(existsSync(binDir) && { CARGO_HOME: `${toolchain}/cargo`, RUSTUP_HOME: `${toolchain}/rustup` }),
    PATH: [binDir, process.env.PATH].filter(Boolean).join(delimiter),
  };
  const spawnOptions = { ...options, env };
  const nextest = candidates.find(candidate => existsSync(candidate))
    ?? (spawnSync("cargo-nextest", ["--version"], { ...spawnOptions, encoding: "utf8" }).status === 0
      ? "cargo-nextest"
      : null);
  if (!nextest) {
    console.error("[test:rust-fast] cargo-nextest is unavailable; falling back to the sequential cargo test.");
    const { error, signal, status } = withCargo((cargo, sequential) => spawnCacheCargoSync(
      cargo, [...cargoTestArgs, '--', `--test-threads=${jobs}`], sequential,
    ));
    return error || signal ? 1 : (status ?? 1);
  }
  // Invoke through `cargo nextest run`: this toolchain's cargo-nextest binary
  // only dispatches the run subcommand when cargo hands it over.
  const cargo = existsSync(`${binDir}/cargo`) ? `${binDir}/cargo` : "cargo";
  const { error, signal, status } = spawnCacheCargoSync(cargo, [
    "nextest", "run", "--workspace", "--locked", "--offline", `--jobs=${jobs}`,
  ], { ...spawnOptions, stdio: "inherit" });
  if (error) console.error(`[test:rust-fast] could not start cargo nextest: ${error.message}`);
  else if (signal) console.error(`[test:rust-fast] cargo nextest stopped by ${signal}.`);
  return status ?? 1;
}

function parseDevelopmentPaths() {
  try { return changedPaths(root, process.argv.slice(3)); }
  catch (error) {
    console.error(`[test:dev] ${error.message}`);
    process.exit(2);
  }
}

try {
  const devPaths = mode === "dev" ? parseDevelopmentPaths() : undefined;
  if (devPaths?.length === 0) {
    console.log("[test:dev] 无改动，未运行任何目标");
    process.exit(0);
  }
  // Every mode that runs the Rust tests, `cargo test` included, sees the same fixtures. A `cargo
  // build` or `cargo check` asks for none of them.
  const runsRustTests = ["suite", "dev", "test", "rust-fast"].includes(mode) || (mode === "cargo" && subcommand === "test");
  if (runsRustTests) {
    const redis = options.env.ENGINE_TEST_REDIS_SERVER || databasePath("redis", readMachine());
    if (!isAbsolute(redis) || !databaseVersion("redis", redis)) {
      throw new Error(`Redis test fixture missing. ${databaseTools.redis.repair}`);
    }
    options.env.ENGINE_TEST_REDIS_SERVER = redis;
  }
  // On Windows an engine test stands a remote Device's `/bin/sh` in with a POSIX shell the test
  // reads the name of (machine.mjs says where it comes from). Every mode that runs the Rust tests
  // hands it down; a Windows host with none is refused here, before anything is built.
  if (process.platform === "win32" && runsRustTests) {
    const shell = posixShellPath();
    if (!shell) throw new Error(`POSIX shell missing for the Rust tests. ${posixShellInstall}`);
    options.env.ANYWHERE_TEST_POSIX_SHELL = shell;
  }
  // `env` resolves the locked graph offline and compiles nothing, so it adds no
  // artifact to the shared target: it must not open that cache, whose entry and
  // exit reclaim walk every cached file, nor hold a lease other drivers wait on.
  // Building modes keep the cache as the one authority for their artifacts.
  const dispatch = () => mode === "suite" || mode === "dev" ? suiteMain(devPaths)
    : mode === "cluster" ? clusterMain()
    : mode === "evidence" ? evidenceMain()
    : mode === "rust-fast" ? rustFastMain()
    : mode === "env" ? envMain()
    : cargoMain();
  process.exitCode = await (mode === "env" ? dispatch() : withTestCache(dispatch));
} catch (error) {
  console.error(`[test-engine] ${error.message}`);
  process.exitCode = 1;
}
