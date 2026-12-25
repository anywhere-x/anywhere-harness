import { spawnSync } from "node:child_process";
import { accessSync, constants, existsSync, readFileSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { hostTriple, toolchainChannel } from "./with-cargo.mjs";

export const root = resolve(import.meta.dirname, "..");
export const machinePath = join(homedir(), ".config", "anywhere-harness", "machine.json");
const adminAssets = ["index.html", "admin.js", "admin.css"];
export const nodeInstall = "fnm install 24 && fnm use 24";

export function readMachine() {
  if (!existsSync(machinePath)) return {};
  const config = JSON.parse(readFileSync(machinePath, "utf8"));
  if (!config || typeof config !== "object" || Array.isArray(config)) {
    throw new Error("machine.json must contain a JSON object");
  }
  return config;
}

export function version(command, args = ["--version"], options = {}) {
  const result = spawnSync(command, args, {
    cwd: join(root, "packages", "engine"),
    encoding: "utf8",
    timeout: 30_000,
    ...options,
  });
  return result.status === 0 ? result.stdout.trim() : null;
}

function fileExists(path) {
  return statSync(path, { throwIfNoEntry: false })?.isFile() ?? false;
}

export function adminReady() {
  return adminAssets.every(name => fileExists(join(root, "packages", "admin-console", "dist", name)));
}

export function npmReady() {
  const lock = statSync(join(root, "package-lock.json"));
  const installed = statSync(join(root, "node_modules", ".package-lock.json"), { throwIfNoEntry: false });
  return Boolean(installed && installed.mtimeMs >= lock.mtimeMs);
}

export function rustInstallation() {
  const channel = toolchainChannel(root);
  const triple = hostTriple();
  const bin = join(process.env.RUSTUP_HOME || join(homedir(), ".rustup"), "toolchains", `${channel}-${triple}`, "bin");
  const executable = name => join(bin, process.platform === "win32" ? `${name}.exe` : name);
  const cargo = executable("cargo");
  const rustcVersion = version(executable("rustc"), ["--version", "--verbose"]);
  const cargoVersion = version(cargo);
  const matches = cargoVersion?.split(" ")[1] === channel &&
    rustcVersion?.split("\n").includes(`release: ${channel}`) &&
    rustcVersion?.split("\n").includes(`host: ${triple}`);
  return {
    toolchainBin: bin, cargo, cargoVersion, matches,
    rustfmt: version(executable("rustfmt")), clippy: version(executable("clippy-driver")),
    install: `rustup toolchain install ${channel} --profile minimal --component rustfmt --component clippy`,
  };
}

export const databaseTools = {
  postgres: {
    env: "ANYWHERE_TEST_POSTGRES_BIN",
    fallback: join(homedir(), "tools", "pg", "bin"),
    executables: ["postgres", "initdb", "pg_config", "psql"],
    repair: 'ANYWHERE_TEST_POSTGRES_BIN="/absolute/path/to/pg/bin" npm run setup',
  },
  mysql: {
    env: "ANYWHERE_TEST_MYSQL_BASE",
    fallback: join(homedir(), "tools", "mysql"),
    executables: ["bin/mysqld", "bin/mysql"],
    repair: 'ANYWHERE_TEST_MYSQL_BASE="/absolute/path/to/mysql" npm run setup',
  },
  redis: {
    env: "ANYWHERE_TEST_REDIS_SERVER",
    fallback: join(homedir(), "tools", "redis", "bin", "redis-server"),
    executables: [],
    repair: 'ANYWHERE_TEST_REDIS_SERVER="/absolute/path/to/redis-server" npm run setup',
  },
};

export function databasePath(name, config) {
  const tool = databaseTools[name];
  const configured = typeof config[name] === "string" ? config[name] : undefined;
  return resolve(process.env[tool.env] || configured || tool.fallback);
}

export function databaseVersion(name, path) {
  const { executables } = databaseTools[name];
  const paths = executables.length ? executables.map(file => join(path, file)) : [path];
  try {
    for (const file of paths) accessSync(file, constants.X_OK);
  } catch {
    return null;
  }
  const reported = version(paths[0]);
  if (name !== "postgres") return reported;
  const major = Number(reported?.match(/PostgreSQL\) (\d+)/)?.[1]);
  const configure = version(join(path, "pg_config"), ["--configure"]);
  return major >= 14 && /(?:^|[\s'"])--with-lz4(?:$|[\s'"])/.test(configure ?? "") ? reported : null;
}
