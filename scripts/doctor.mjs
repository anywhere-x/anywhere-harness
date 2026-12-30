import { spawnSync } from "node:child_process";
import { accessSync, constants, existsSync, readFileSync, readdirSync } from "node:fs";
import { createRequire } from "node:module";
import { join } from "node:path";
import { CACHE_MARKER, CACHE_MARKER_NAME, driverTargetDir } from "./rust-target-cache.mjs";
import { resolveCargo, hostTriple } from "./with-cargo.mjs";
import {
  adminReady, databasePath, databaseTools, databaseVersion, nodeInstall, posixShellInstall, posixShellPath,
  machinePath, nodeMinimum, npmReady, readMachine, root, rustInstallation, satisfiesNode, version,
} from "./machine.mjs";

const cache = driverTargetDir();
let failed = false;
function check(label, success, repair) {
  failed ||= !success;
  console.log(`${label} ${success ? "OK" : "FAIL  " + repair}`);
}

function available(checkAccess) {
  try { return checkAccess(); } catch { return false; }
}

check(`Node ${nodeMinimum}+ (24.x)`, satisfiesNode(process.versions.node), nodeInstall);
const rust = rustInstallation();
const cargo = resolveCargo(root);
const selectedRelease = cargo && version(cargo.cargo, ["--version"], { env: cargo.env });
check("Pinned Cargo and rustc", rust.matches && selectedRelease === rust.cargoVersion, rust.install);
check("rustfmt", rust.rustfmt, rust.install);
check("clippy", rust.clippy, rust.install);
const metadata = cargo && spawnSync(cargo.cargo, ["metadata", "--locked", "--offline", "--format-version=1", "--filter-platform", hostTriple()],
  { env: cargo.env, cwd: join(root, "packages", "engine"), stdio: "ignore", timeout: 30_000 });
check("Locked Rust dependencies", metadata?.status === 0, rust.matches
  ? `(cd packages/engine && ${quote(rust.cargo)} fetch --locked)`
  : rust.install);
check("Node dependencies", npmReady() && available(() => Boolean(createRequire(import.meta.url).resolve("ajv"))), "npm ci");
check("Admin console assets", adminReady(), "npm run build:admin");

let machine = {};
try { machine = readMachine(); } catch { check("Machine configuration", false, `mv ${quote(machinePath)} ${quote(machinePath + ".invalid")} && npm run setup`); }
for (const [name, tool] of Object.entries(databaseTools)) {
  const selected = databasePath(name, machine);
  const installed = databaseVersion(name, selected);
  const repair = !installed && selected !== tool.fallback && databaseVersion(name, tool.fallback)
    ? `${tool.env}=${quote(tool.fallback)} npm run setup`
    : tool.repair;
  check(name, installed, repair);
}
// Windows has no /bin/sh, and an engine test stands a remote Device's shell in with one. What the
// driver will hand the Rust tests is asked for here, and a variable naming a file that is not there
// is reported as that, not as a missing Git.
if (process.platform === "win32") {
  const shell = posixShellPath();
  check("POSIX shell for the Rust tests", Boolean(shell && existsSync(shell)),
    shell ? `ANYWHERE_TEST_POSIX_SHELL names ${shell}, which is not there; ${posixShellInstall}` : posixShellInstall);
}

check("Shared Rust cache", available(() => {
  accessSync(cache, constants.W_OK);
  return readFileSync(join(cache, CACHE_MARKER_NAME), "utf8") === CACHE_MARKER;
}), "npm run setup");

function staleReclaimEntries() {
  const access = join(cache, ".access");
  if (!existsSync(access)) return [];
  return readdirSync(access).filter(name => {
    const lock = /^reclaim-(\d+)-/.exec(name);
    if (!lock) return false;
    try { process.kill(Number(lock[1]), 0); } catch (error) { return error.code === "ESRCH"; }
    return false;
  });
}

const stale = staleReclaimEntries();
// Only an entry that opens the shared target runs its reclaim, and reclaim is
// what drops a lock whose owner is gone. `npm run test:env` resolves the locked
// graph without building, so it no longer touches the cache and cannot fix this;
// evidence is the cheapest entry that still opens it without rebuilding `dist`.
check("Cache reclaim ownership", stale.length === 0, "npm run test:evidence");

function quote(path) {
  return process.platform === "win32" ? `"${path}"` : "'" + path.replaceAll("'", "'\\''") + "'";
}

for (const [label, path, cleanup] of [
  ["Node dependencies", join(root, "node_modules"), "npm ci"],
  ["Admin assets", join(root, "packages", "admin-console", "dist"), `node -e "require('node:fs').rmSync(process.argv[1], { recursive: true, force: true })" ${quote(join(root, "packages", "admin-console", "dist"))}`],
  // The cap is enforced by the same reclaim, so this hint names an entry that
  // actually prunes; `test:env` no longer opens the cache.
  ["Shared Rust cache", cache, "npm run test:evidence"],
  ["Local product build", join(root, "packages", "engine", "target"), `${quote(rust.cargo)} clean --manifest-path ${quote(join(root, "packages", "engine", "Cargo.toml"))} --target-dir ${quote(join(root, "packages", "engine", "target"))}`],
  ["Worktree test results", join(root, ".harness"), "npm test"],
]) {
  if (!existsSync(path)) {
    console.log(`${label} 0 KiB`);
    continue;
  }
  const measured = spawnSync("du", ["-sk", path], { encoding: "utf8", timeout: 5000 });
  const size = measured.status === 0 ? measured.stdout.match(/^\d+/)?.[0] : null;
  console.log(`${label} ${size ? size + " KiB" : "size unavailable"}  ${cleanup}`);
}

process.exitCode = failed ? 1 : 0;
