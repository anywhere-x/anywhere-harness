import { spawnSync } from "node:child_process";
import { cpSync, existsSync, mkdirSync, mkdtempSync, realpathSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import {
  adminReady, databasePath, databaseProblem, databaseTools, databaseVersion, machinePath, nodeInstall,
  npmReady, readMachine, root, rustInstallation, satisfiesNode,
} from "./machine.mjs";
import { driverTargetDir, prepareSharedTarget } from "./rust-target-cache.mjs";

function npm(...args) {
  const child = spawnSync(process.execPath, [process.env.npm_execpath, ...args], { cwd: root, stdio: "inherit" });
  if (child.status !== 0) throw new Error(`npm ${args.join(" ")} failed`);
}

function installPostgres(config) {
  const { env, fallback } = databaseTools.postgres;
  const override = process.env[env];
  // The variable, then the path recorded by an earlier run, then ~/tools/pg/bin. No path under
  // /tmp is tried: macOS clears it on restart, and the documentation tells people to keep a build
  // out of it. A build that is still there is named by the variable, which is also how it is
  // moved below.
  const candidates = override
    ? [resolve(override)]
    : [databasePath("postgres", config), fallback];
  const source = [...new Set(candidates)].find(path => databaseVersion("postgres", path));
  if (!source) return candidates[0];
  const temporary = ["/tmp", "/private/tmp"];
  const inTemp = path => temporary.some(base => {
    const relativePath = relative(base, path);
    return relativePath === "" || (relativePath !== ".." && !relativePath.startsWith(".." + sep) && !isAbsolute(relativePath));
  });
  const realSource = realpathSync(source);
  if (!inTemp(source) && !inTemp(realSource)) return source;
  const destination = dirname(fallback);
  if (databaseVersion("postgres", fallback) && !inTemp(realpathSync(fallback))) return fallback;
  if (existsSync(destination)) {
    throw new Error(`PostgreSQL destination ${destination} is already occupied. Set ${env} to an existing installation outside /tmp and run npm run setup.`);
  }
  mkdirSync(dirname(destination), { recursive: true });
  const staging = mkdtempSync(join(dirname(destination), ".pg-"));
  try {
    const install = dirname(realSource);
    for (const name of ["bin", "lib", "share"]) {
      cpSync(join(install, name), join(staging, name), { recursive: true, verbatimSymlinks: true });
    }
    if (!databaseVersion("postgres", join(staging, "bin"))) throw new Error("PostgreSQL could not run from its copied installation");
    try {
      renameSync(staging, destination);
    } catch (error) {
      if (!databaseVersion("postgres", databaseTools.postgres.fallback)) throw error;
    }
  } finally {
    rmSync(staging, { recursive: true, force: true });
  }
  return databaseTools.postgres.fallback;
}

/* What a person needs in order to get past a missing test database: the thing itself, how it is
 * installed, and how this repository is told where it ended up. The three databases are named
 * one per block because they take different installs, and "point the variable at a path" alone
 * sent people hunting for a path they had already pointed at. */
function missingTool(name, path) {
  const tool = databaseTools[name];
  const problem = databaseProblem(name, path);
  return [
    `${name}: ${problem.kind === "not_found" ? "not found" : "found but unsuitable"} (${problem.detail})`,
    `  needed:  ${tool.what}`,
    ...tool.install.map(line => `  install: ${line}`),
    `  then:    ${tool.repair}`,
  ].join("\n");
}

function setup() {
  if (!satisfiesNode(process.versions.node)) throw new Error(nodeInstall);
  const current = readMachine();
  const rust = rustInstallation();
  if (!rust.matches || !rust.rustfmt || !rust.clippy) throw new Error(rust.install);
  if (npmReady()) console.log("Node dependencies ready");
  else npm("ci");
  if (adminReady()) console.log("Admin console assets ready");
  else npm("run", "build:admin");

  const config = { cargo: rust.cargo, toolchainBin: rust.toolchainBin, cargoVersion: rust.cargoVersion };
  const missing = [];
  const postgres = installPostgres(current);
  for (const [name, tool] of Object.entries(databaseTools)) {
    const path = name === "postgres" ? postgres : databasePath(name, current);
    const installed = databaseVersion(name, path);
    if (installed) {
      config[name] = path;
      config[`${name}Version`] = installed;
    } else missing.push(missingTool(name, path));
  }
  if (missing.length) throw new Error([
    `npm run setup does not install the test databases; it records where they already are.`,
    `For each one it looks at the environment variable named below, then the path saved in ${machinePath}, then ~/tools.`,
    "",
    ...missing,
  ].join("\n"));
  prepareSharedTarget(driverTargetDir());
  const parent = dirname(machinePath);
  mkdirSync(parent, { recursive: true });
  const staging = mkdtempSync(join(parent, ".machine-"));
  try {
    const file = join(staging, "machine.json");
    writeFileSync(file, JSON.stringify(config, null, 2) + "\n", { mode: 0o600 });
    renameSync(file, machinePath);
  } finally {
    rmSync(staging, { recursive: true, force: true });
  }
  console.log(`Machine configuration saved to ${machinePath}`);
}

try {
  setup();
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
