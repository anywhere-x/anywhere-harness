// Through the default export, as every other script in this directory does, so that a test which
// stands in for a database binary by replacing `childProcess.spawnSync` is seen here too.
import childProcess from "node:child_process";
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
  const result = childProcess.spawnSync(command, args, {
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
      "On Windows, take the EnterpriseDB binaries (the ZIP archive needs no installer: enterprisedb.com/download-postgresql-binaries) and unpack bin/, lib/ and share/ under ~/tools/pg. They carry both: an MSVC build's `pg_config --configure` is empty, so `npm run setup` reads the server executable's imports instead.",
      "Keep the build outside /tmp. Its binaries record the paths they were built against; macOS clears /tmp on restart.",
      "Put it under ~/tools/pg (bin/, lib/, share/), or point ANYWHERE_TEST_POSTGRES_BIN at its bin/ directory.",
    ],
    repair: 'ANYWHERE_TEST_POSTGRES_BIN="/absolute/path/to/pg/bin" npm run setup',
  },
  mysql: {
    env: "ANYWHERE_TEST_MYSQL_BASE",
    fallback: join(homedir(), "tools", "mysql"),
    executables: ["bin/mysqld", "bin/mysql"],
    what: "MySQL 9 or later: the mysqld server and the mysql client (the Store contracts' statement accounts read the SQL text of prepared executes from performance_schema, which MySQL 8 does not record)",
    install: [
      "Any MySQL 9+ distribution that provides bin/mysqld and bin/mysql; a package manager's server package does.",
      "On Windows, take the ZIP archive from dev.mysql.com/downloads/mysql (it needs no installer) and unpack it under ~/tools/mysql.",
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

export const posixShellInstall = "Install Git for Windows (its bash is the POSIX shell the Rust tests stand a "
  + "remote Device's /bin/sh in with), or point ANYWHERE_TEST_POSIX_SHELL at a bash.exe";

/** The POSIX shell the Rust tests stand a remote Device's `/bin/sh` in with, on Windows, where there is
 * no `/bin/sh`: `ANYWHERE_TEST_POSIX_SHELL` when set, else Git for Windows' bash, which every Windows
 * checkout already runs under. `git --exec-path` names an installation's `mingw64/libexec/git-core`;
 * the shell is `bin/bash.exe` or `usr/bin/bash.exe` under the installation's root, three levels up.
 * `undefined` on a POSIX host, where the tests use `/bin/sh`; `null` on Windows when nothing was
 * found, which the driver refuses and doctor reports. `execPath` is what `git --exec-path` answered,
 * for a test. */
export function posixShellPath({ platform = process.platform, env = process.env, execPath } = {}) {
  if (platform !== "win32") return undefined;
  if (env.ANYWHERE_TEST_POSIX_SHELL) return env.ANYWHERE_TEST_POSIX_SHELL;
  const core = execPath ?? version("git", ["--exec-path"]);
  if (!core) return null;
  return ["bin", join("usr", "bin")]
    .map(directory => join(core, "..", "..", "..", directory, "bash.exe"))
    .find(fileExists) ?? null;
}

/** A file that can be run here, or `null`. On Windows a binary carries `.exe`: `postgres` names
 * `postgres.exe`, and a Redis named without its suffix is found with it. Nothing else is tried,
 * so a directory holding only a `postgres` shell script is still not found there. */
function runnable(file) {
  const candidates = process.platform === "win32" ? [file, `${file}.exe`] : [file];
  return candidates.find((candidate) => {
    try {
      accessSync(candidate, constants.X_OK);
      return true;
    } catch {
      return false;
    }
  }) ?? null;
}

/** The executables a tool needs under `path`, each resolved to a file that can be run here, or
 * `null` when one of them is missing. The first is the one asked for its version. */
function databaseExecutables(name, path) {
  const { executables } = databaseTools[name];
  const wanted = executables.length ? executables.map(file => join(path, file)) : [path];
  const found = wanted.map(runnable);
  return found.every(Boolean) ? found : null;
}

export function databaseVersion(name, path) {
  const executables = databaseExecutables(name, path);
  if (!executables) return null;
  const reported = version(executables[0]);
  if (name === "mysql") return mysqlMajor(reported) >= 9 ? reported : null;
  if (name !== "postgres") return reported;
  const major = Number(reported?.match(/PostgreSQL\) (\d+)/)?.[1]);
  const capabilities = major >= 14 ? postgresCapabilities(executables) : { lz4: false, ssl: false };
  return capabilities.lz4 && capabilities.ssl ? reported : null;
}

/* A MariaDB server answers `--version` through the same `Ver` as MySQL (`.../mysqld  Ver 10.11.6-MariaDB for
 * ...`), so by the number alone it reads as MySQL 10 and passes the floor. It is refused as what it is, in
 * both places that ask: `databaseVersion` through `mysqlMajor`, `databaseProblem` with a message of its own. */
const isMariaDBReport = (reported) => /-MariaDB/u.test(reported ?? "");

/** The major version mysqld reports (`.../mysqld  Ver 9.6.0 for ...`), or 0 when it names none. MariaDB's
 * report is 0 too, whatever number it carries: it is not MySQL, and letting its 10.x past the floor would
 * hand the Store contracts' statement accounts a performance_schema nobody has read on it. */
function mysqlMajor(reported) {
  if (isMariaDBReport(reported)) return 0;
  return Number(reported?.match(/\bVer (\d+)\./)?.[1] ?? 0);
}

/* Whether a PostgreSQL installation carries server-side LZ4 and TLS, the two the cluster tier's
 * store contracts require (AR-17; ssl=on with verify-full). A configure build states both in
 * `pg_config --configure`. The Windows binaries are built with MSVC, whose `pg_config` answers
 * nothing, so there the question is asked of the server executable itself: a PE image imports the
 * libraries it was linked with, and `liblz4` and `libssl` are among them exactly when the build
 * has the feature. `executables` are `[server, initdb, pg_config, psql]` in that order. */
function postgresCapabilities([server, , pgConfig]) {
  const configure = version(pgConfig, ["--configure"]) ?? "";
  if (configure.trim()) {
    return { lz4: hasFlag(configure, "--with-lz4"), ssl: hasFlag(configure, "--with-ssl=openssl", "--with-openssl") };
  }
  const imported = peImports(server);
  return { lz4: imported.some(dll => dll.startsWith("liblz4")), ssl: imported.some(dll => dll.startsWith("libssl")) };
}

/** The names of the DLLs a PE executable imports, lower-cased; `[]` when the file is not a PE
 * image that can be read here. The import directory is entry 1 of the optional header's data
 * directories; every descriptor names its DLL by RVA, which the section table maps to a file
 * offset. */
function peImports(file) {
  try {
    const bytes = readFileSync(file);
    if (bytes.readUInt16LE(0) !== 0x5a4d) return [];
    const pe = bytes.readUInt32LE(0x3c);
    if (bytes.readUInt32LE(pe) !== 0x00004550) return [];
    const sections = bytes.readUInt16LE(pe + 6);
    const optional = pe + 24;
    const directory = optional + (bytes.readUInt16LE(optional) === 0x20b ? 112 : 96);
    const table = optional + bytes.readUInt16LE(pe + 20);
    const offsetOf = (rva) => {
      for (let index = 0; index < sections; index++) {
        const section = table + index * 40;
        const base = bytes.readUInt32LE(section + 12);
        if (rva >= base && rva < base + bytes.readUInt32LE(section + 8)) {
          return rva - base + bytes.readUInt32LE(section + 20);
        }
      }
      throw new Error("an RVA outside every section");
    };
    const imports = [];
    for (let descriptor = offsetOf(bytes.readUInt32LE(directory + 8)); ; descriptor += 20) {
      const name = bytes.readUInt32LE(descriptor + 12);
      if (!name) return imports;
      const start = offsetOf(name);
      imports.push(bytes.subarray(start, bytes.indexOf(0, start)).toString("latin1").toLowerCase());
    }
  } catch {
    return [];
  }
}

/* Whether `pg_config --configure` names a configure flag, as its own argument: `--with-lz4` at
 * either end or between quotes, never as the tail of another flag. Several spellings are one
 * option (--with-openssl is what --with-ssl=openssl was called before PostgreSQL 16). */
function hasFlag(configure, ...spellings) {
  return spellings.some((flag) => new RegExp(`(?:^|[\\s'"])${flag.replace(/[.]/g, "\\.")}(?:$|[\\s'"])`).test(configure));
}

/** Why `databaseVersion` returned nothing for an installation, in the words a person can act on.
 * "not found" and "found but unsuitable" take different repairs: the first is an install, the
 * second is a rebuild, and telling someone to point at a path they already pointed at wastes an
 * afternoon. Only call it for an installation `databaseVersion` already refused: for a suitable
 * one it says so, and that is not a problem to report. */
export function databaseProblem(name, path) {
  const executables = databaseExecutables(name, path);
  if (!executables) return { kind: "not_found", detail: `nothing runnable at ${path}` };
  const reported = version(executables[0]);
  if (databaseVersion(name, path)) return { kind: "suitable", detail: `${reported} works` };
  if (name === "mysql") {
    // Said before the floor is consulted: MariaDB's 10.x is not "older than 9", and that message would send the
    // person to install a newer version of the wrong server.
    if (isMariaDBReport(reported)) return { kind: "unsuitable", detail: `${reported} is MariaDB, which is not supported here: the Store contracts' statement accounts read the SQL text of prepared executes from MySQL's performance_schema, which was measured on MySQL 9 alone` };
    // The Store contracts' statement accounts read the SQL text of prepared executes out of
    // performance_schema. MySQL 8 records none for the binary protocol's events; MySQL 9 does
    // (measured on 2026-12-31: 8.4.11 NULL against 9.6.0 populated, statement/com/Execute).
    if (!(mysqlMajor(reported) >= 9)) return { kind: "unsuitable", detail: `${reported} is older than 9: its performance_schema records no SQL text for the binary protocol's prepared executes (statement/com/Execute is NULL), which the Store contracts' statement accounts read` };
    return { kind: "unsuitable", detail: `${reported} is installed but does not answer its version check` };
  }
  if (name !== "postgres") return { kind: "unsuitable", detail: `${reported} is installed but does not answer its version check` };
  const major = Number(reported?.match(/PostgreSQL\) (\d+)/)?.[1]);
  if (!(major >= 14)) return { kind: "unsuitable", detail: `${reported ?? "the PostgreSQL there"} is older than 14` };
  const capabilities = postgresCapabilities(executables);
  // Say which one is missing. A build that has LZ4 and lacks SSL used to be reported as lacking
  // LZ4, which sent the person to rebuild the thing they already had.
  const note = postgresFeatureNote(executables);
  if (!capabilities.lz4) return { kind: "unsuitable", detail: `${reported} was not built with --with-lz4${note}` };
  return { kind: "unsuitable", detail: `${reported} was not built with --with-ssl=openssl, which the cluster tier's store contracts require: their fixture starts the server with ssl=on and connects with verify-full${note}` };
}

/** How the two features were judged for an MSVC build, for a refusal's detail: nothing for a
 * configure build, whose `pg_config --configure` is the evidence in itself. */
function postgresFeatureNote([server, , pgConfig]) {
  if ((version(pgConfig, ["--configure"]) ?? "").trim()) return "";
  return ` (an MSVC build's pg_config --configure is empty; ${server} imports no liblz4 or libssl)`;
}
