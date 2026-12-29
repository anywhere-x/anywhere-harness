import { spawnSync } from "node:child_process";
import { accessSync, constants, existsSync, readFileSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { hostTriple, toolchainChannel } from "./with-cargo.mjs";

export const root = resolve(import.meta.dirname, "..");
export const machinePath = join(homedir(), ".config", "anywhere-harness", "machine.json");
const adminAssets = ["index.html", "admin.js", "admin.css"];
/* The lowest Node this repository runs on. The major stays pinned to 24, and within it the floor is
 * 24.2.0: `import.meta.main` was added there (nodejs.org/docs/latest-v24.x/api/esm.html), and the
 * scripts that decide "am I the program" with it do nothing at all, successfully, on 24.0 and 24.1.
 * A check that only reads the major let exactly those two through. */
export const nodeMinimum = "24.2.0";
export const nodeInstall = `fnm install ${nodeMinimum} && fnm use ${nodeMinimum}`;

/** Whether a Node version string (`process.versions.node`) is one this repository supports: the
 * pinned major, at or above the minimum. Both `npm run setup` and `npm run doctor` ask this one
 * function, so they cannot disagree about what "a good enough Node" is. */
export function satisfiesNode(reported, { major = "24", minimum = nodeMinimum } = {}) {
  const parts = /^(\d+)\.(\d+)\.(\d+)/.exec(reported ?? "");
  if (!parts) return false;
  const [foundMajor, foundMinor, foundPatch] = parts.slice(1).map(Number);
  const [minMajor, minMinor, minPatch] = minimum.split(".").map(Number);
  if (foundMajor !== Number(major)) return false;
  if (foundMajor !== minMajor) throw new RangeError(`nodeMinimum ${minimum} is not in major ${major}`);
  return foundMinor > minMinor || (foundMinor === minMinor && foundPatch >= minPatch);
}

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

/* `npm run setup` does not download, build or start any of these. It looks for an installation
 * that is already on the machine, in this order: the environment variable, the path recorded in
 * machine.json from an earlier run, then the default location under `~/tools`. What each `install`
 * says is the whole of what a new machine has to do before `npm run setup` can succeed. */
export const databaseTools = {
  postgres: {
    env: "ANYWHERE_TEST_POSTGRES_BIN",
    fallback: join(homedir(), "tools", "pg", "bin"),
    executables: ["postgres", "initdb", "pg_config", "psql"],
    what: "PostgreSQL 14 or later, built with --with-lz4 (constraint AR-17, deploy/configuration.md: server requirements) and --with-ssl=openssl (the cluster tier's store contracts connect over TLS)",
    install: [
      "Build PostgreSQL 14+ from its source with ./configure --with-lz4 --with-ssl=openssl (needs liblz4 headers, an OpenSSL or LibreSSL dev package, and a C toolchain).",
      "Both flags are required. Without LZ4 the database contract tests refuse the server (AR-17); without SSL the server passes this check and then fails the moment the cluster tier starts it with ssl=on.",
           "A distribution's package may not carry LZ4: check with `pg_config --configure` before relying on it.",
      "Keep the build outside /tmp. Its binaries record the paths they were built against; macOS clears /tmp on restart.",
      "Put it under ~/tools/pg (bin/, lib/, share/), or point ANYWHERE_TEST_POSTGRES_BIN at its bin/ directory.",
    ],
    repair: 'ANYWHERE_TEST_POSTGRES_BIN="/absolute/path/to/pg/bin" npm run setup',
  },
  mysql: {
    env: "ANYWHERE_TEST_MYSQL_BASE",
    fallback: join(homedir(), "tools", "mysql"),
    executables: ["bin/mysqld", "bin/mysql"],
    what: "MySQL: the mysqld server and the mysql client",
    install: [
      "Any MySQL distribution that provides bin/mysqld and bin/mysql; a package manager's server package does.",
      "Put it under ~/tools/mysql (bin/mysqld, bin/mysql), or point ANYWHERE_TEST_MYSQL_BASE at its base directory.",
    ],
    repair: 'ANYWHERE_TEST_MYSQL_BASE="/absolute/path/to/mysql" npm run setup',
  },
  redis: {
    env: "ANYWHERE_TEST_REDIS_SERVER",
    fallback: join(homedir(), "tools", "redis", "bin", "redis-server"),
    executables: [],
    what: "Redis: the redis-server executable",
    install: [
      "Any Redis distribution that provides redis-server; a package manager's server package does.",
      "Put it under ~/tools/redis (bin/redis-server), or point ANYWHERE_TEST_REDIS_SERVER at the executable.",
    ],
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
  const configure = version(join(path, "pg_config"), ["--configure"]) ?? "";
  return major >= 14 && hasFlag(configure, "--with-lz4") && hasFlag(configure, "--with-ssl=openssl", "--with-openssl") ? reported : null;
}

/* Whether `pg_config --configure` names a configure flag, as its own argument: `--with-lz4` at
 * either end or between quotes, never as the tail of another flag. Several spellings are one
 * option (--with-openssl is what --with-ssl=openssl was called before PostgreSQL 16). */
function hasFlag(configure, ...spellings) {
  return spellings.some((flag) => new RegExp(`(?:^|[\s'"])${flag.replace(/[.]/g, "\\.")}(?:$|[\s'"])`).test(configure));
}

/** Why `databaseVersion` returned nothing for an installation, in the words a person can act on.
 * "not found" and "found but unsuitable" take different repairs: the first is an install, the
 * second is a rebuild, and telling someone to point at a path they already pointed at wastes an
 * afternoon. Only call it for an installation `databaseVersion` already refused: for a suitable
 * one it says so, and that is not a problem to report. */
export function databaseProblem(name, path) {
  const tool = databaseTools[name];
  const found = tool.executables.length
    ? tool.executables.every(file => { try { accessSync(join(path, file), constants.X_OK); return true; } catch { return false; } })
    : (() => { try { accessSync(path, constants.X_OK); return true; } catch { return false; } })();
  if (!found) return { kind: "not_found", detail: `nothing runnable at ${path}` };
  if (databaseVersion(name, path)) return { kind: "suitable", detail: `${version(tool.executables.length ? join(path, tool.executables[0]) : path)} works` };
  if (name !== "postgres") return { kind: "unsuitable", detail: `${version(tool.executables.length ? join(path, tool.executables[0]) : path)} is installed but does not answer its version check` };
  const reported = version(join(path, tool.executables[0]));
  const major = Number(reported?.match(/PostgreSQL\) (\d+)/)?.[1]);
  if (!(major >= 14)) return { kind: "unsuitable", detail: `${reported ?? "the PostgreSQL there"} is older than 14` };
  const configure = version(join(path, "pg_config"), ["--configure"]) ?? "";
  // Say which one is missing. A build that has LZ4 and lacks SSL used to be reported as lacking
  // LZ4, which sent the person to rebuild the thing they already had.
  if (!hasFlag(configure, "--with-lz4")) return { kind: "unsuitable", detail: `${reported} was not built with --with-lz4` };
  return { kind: "unsuitable", detail: `${reported} was not built with --with-ssl=openssl, which the cluster tier's store contracts require: their fixture starts the server with ssl=on and connects with verify-full` };
}
