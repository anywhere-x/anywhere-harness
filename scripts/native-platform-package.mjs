// Shared by the native platform packagers (scripts/pack-engine-platform.mjs). Everything here
// is independent of which native program is being packaged: safe path handling, bounded and
// non-symlinked reads, SHA-256, tarball inspection and the `npm pack` witness.
//
// The functions are byte-for-byte the ones scripts/pack-device-platform.mjs carries inline.
// That script is left as it is on purpose: its behaviour is frozen by its own tests, and two
// copies are cheaper to reason about than a refactor of a release path.
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  closeSync, constants, existsSync, fchmodSync, fstatSync, lstatSync, mkdirSync, openSync, readdirSync, readFileSync, readSync, rmdirSync,
  unlinkSync, writeFileSync,
} from "node:fs";
import { join, parse as parsePath, resolve, sep } from "node:path";
import { gunzipSync } from "node:zlib";

/** Same bound the product applies to a staging manifest. */
export const manifestLimit = 8192;

export function requireCondition(condition, message) {
  if (!condition) throw new Error(message);
}

/** Exactly the targets stage-native-artifacts.mjs can produce, spelled the way npm spells them (process.platform / process.arch). */
export const platforms = Object.freeze({
  darwin: Object.freeze(["arm64", "x64"]),
  linux: Object.freeze(["arm64", "x64"]),
  win32: Object.freeze(["arm64", "x64"]),
});

export const allTargets = Object.freeze(Object.entries(platforms)
  .flatMap(([platform, arches]) => arches.map((arch) => [platform, arch])));

/** The staged executable name of a role: `anywhere-<role>`, and win32 carries `.exe`. */
export function executableName(role, platform, arch) {
  const supported = platforms[platform]?.includes(arch);
  requireCondition(supported, `Unsupported staging target ${JSON.stringify(platform)}/${JSON.stringify(arch)}; stage-native-artifacts.mjs produces ${
    allTargets.map(([os, cpu]) => `${os}/${cpu}`).join(", ")}`);
  return `anywhere-${role}${platform === "win32" ? ".exe" : ""}`;
}

/**
 * The mode every packaged executable carries: the owner reads and runs it, everyone else reads and runs it.
 * npm keeps a tarball member's mode on install, and on Linux execve() needs read permission, so an
 * executable that arrived as 0711 (a build root running as root produces that) could be run by its
 * owner only. The package states the mode instead of inheriting the build's.
 */
const EXECUTABLE_MODE = 0o755;

/** Resolve a directory option, refusing `..`, NUL and any symlink on the way down. */
export function directory(value, label, { allowMissing = false } = {}) {
  requireCondition(value, `${label} is required`);
  const windows = process.platform === "win32";
  const components = value.slice(parsePath(value).root.length).split(windows ? /[\\/]/u : "/");
  requireCondition(!value.includes("\0") && !components.includes(".."), `${label} contains an unsafe path component`);
  const path = resolve(value);
  if (allowMissing && !existsSync(path)) return { path, missing: true };
  const volume = parsePath(path).root;
  let current = volume;
  let stat = lstatSync(volume);
  for (const component of path.slice(volume.length).split(sep).filter(Boolean)) {
    current = join(current, component);
    stat = lstatSync(current, { throwIfNoEntry: false });
    requireCondition(stat, `${label} must be a directory: ${JSON.stringify(current)} is missing`);
    requireCondition(!stat.isSymbolicLink(), `${label} must not traverse a symlink: ${JSON.stringify(current)}`);
    requireCondition(stat.isDirectory(), `${label} must be a directory: ${JSON.stringify(current)}`);
  }
  return { path, stat };
}

export function sameFile(a, b) {
  return a && b && a.dev === b.dev && a.ino === b.ino;
}

/** lstat a path that must be a regular file and never a symlink. */
export function regularFile(path, label) {
  const stat = lstatSync(path, { throwIfNoEntry: false });
  requireCondition(stat, `${label} is missing`);
  requireCondition(!stat.isSymbolicLink() && stat.isFile(), `${label} must be a regular file`);
  requireCondition(Number.isSafeInteger(stat.size), `${label}: unsafe file size`);
  return stat;
}

/** Open without following symlinks or blocking, and prove the descriptor is the file that was lstat'ed. */
function openChecked(path, stat, label) {
  const fd = openSync(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0));
  try {
    const opened = fstatSync(fd);
    requireCondition(opened.isFile() && sameFile(opened, stat), `${label}: changed while opening`);
    return { fd, opened };
  } catch (error) {
    closeSync(fd);
    throw error;
  }
}

function unchanged(opened, current, label) {
  requireCondition(current.size === opened.size && current.mtimeMs === opened.mtimeMs && current.ctimeMs === opened.ctimeMs,
    `${label}: changed while being read`);
}

/** SHA-256 of a regular file, read through a descriptor that never followed a symlink. */
export function digestFile(path, stat = regularFile(path, path)) {
  const { fd, opened } = openChecked(path, stat, path);
  try {
    const hash = createHash("sha256");
    const buffer = Buffer.allocUnsafe(256 * 1024);
    for (let offset = 0; offset < opened.size;) {
      const count = readSync(fd, buffer, 0, Math.min(buffer.length, opened.size - offset), offset);
      requireCondition(count > 0, `${path}: changed while hashing`);
      hash.update(buffer.subarray(0, count));
      offset += count;
    }
    unchanged(opened, fstatSync(fd), path);
    return hash.digest("hex");
  } finally {
    closeSync(fd);
  }
}

/** Read a small regular file through a descriptor that never followed a symlink, bounded before reading. */
export function readBounded(path, stat, limit, label) {
  requireCondition(stat.size <= limit, `${label} is too large (over ${limit} bytes)`);
  const { fd, opened } = openChecked(path, stat, label);
  try {
    requireCondition(opened.size <= limit, `${label} is too large (over ${limit} bytes)`);
    const bytes = Buffer.allocUnsafe(opened.size);
    for (let offset = 0; offset < opened.size;) {
      const count = readSync(fd, bytes, offset, opened.size - offset, offset);
      requireCondition(count > 0, `${label}: changed while reading`);
      offset += count;
    }
    unchanged(opened, fstatSync(fd), label);
    return bytes;
  } finally {
    closeSync(fd);
  }
}

/** Read a JSON manifest next to a staging directory as an untrusted, bounded, non-symlinked regular file. */
export function readStagingManifest(staging, label = "staging manifest") {
  const manifestPath = join(staging.path, "manifest.json");
  const manifestStat = regularFile(manifestPath, label);
  const manifest = JSON.parse(readBounded(manifestPath, manifestStat, manifestLimit, label).toString("utf8"));
  requireCondition(manifest !== null && typeof manifest === "object" && !Array.isArray(manifest)
    && manifest.schema_version === 1 && typeof manifest.platform === "string" && typeof manifest.arch === "string",
  `--staging-dir must be a schema_version 1 staging directory`);
  return manifest;
}

/**
 * Copy the staged executable into `<out>/bin/<name>` with its execute bit. Returns the paths
 * written, innermost last, so a failure can remove exactly what this call created.
 */
export function copyExecutable(out, source, name, expectedSha256) {
  const bin = join(out.path, "bin");
  const created = [];
  mkdirSyncChecked(bin, created);
  const sourceStat = regularFile(source, `staged ${name}`);
  requireCondition(digestFile(source, sourceStat) === expectedSha256, `${name}: staged executable changed before packaging`);
  const executable = join(bin, name);
  // open() passes its mode through the process umask, so the mode is set on the open descriptor afterwards.
  const fd = openSync(executable, "wx", EXECUTABLE_MODE);
  try {
    created.push(executable);
    writeFileSync(fd, readFileSync(source));
    if (process.platform !== "win32") fchmodSync(fd, EXECUTABLE_MODE);
  } finally {
    closeSync(fd);
  }
  requireCondition(digestFile(executable, regularFile(executable, `packaged ${name}`)) === expectedSha256,
    `${name}: changed while packaging`);
  return { bin, executable, created };
}

function mkdirSyncChecked(bin, created) {
  // A package may carry more than one executable: a later caller finds the bin directory the first
  // one made, uses it, and records only the files it writes itself, so rollback removes each entry
  // exactly once.
  const existing = lstatSync(bin, { throwIfNoEntry: false });
  if (existing === undefined) {
    mkdirSync(bin, { mode: 0o755 });
    created.push(bin);
  }
  const stat = lstatSync(bin);
  requireCondition(stat.isDirectory() && !stat.isSymbolicLink(), "output bin must be a directory");
}

/** Write one new file with the `wx` flag, recording it so a rollback can remove it. */
export function writeNew(path, mode, contents, created) {
  const fd = openSync(path, "wx", mode);
  try {
    created.push(path);
    writeFileSync(fd, contents);
  } finally {
    closeSync(fd);
  }
}

/** Remove only what this invocation created: files first, then the bin directory once empty. */
export function rollback(out, created, cause) {
  try {
    if (sameFile(out.stat, lstatSync(out.path, { throwIfNoEntry: false }))) {
      for (const path of [...created].reverse()) {
        const stat = lstatSync(path, { throwIfNoEntry: false });
        if (stat?.isFile()) unlinkSync(path);
        else if (stat?.isDirectory() && readdirSync(path).length === 0) rmdirSync(path);
      }
    }
  } catch (cleanupError) {
    throw new AggregateError([cause, cleanupError], `${cause.message}; output cleanup failed: ${cleanupError.message}`);
  }
}

/**
 * Run `npm pack` and prove the tarball carries exactly `expected` members: npm's own inventory
 * is compared member by member against the files on disk, then the tarball itself is listed as a
 * second witness, so a stray file in --out-dir or an npm-side change cannot ship unnoticed.
 */
export function npmPack(out, { identity, expected, executable }, npm) {
  // One executable or several: each must keep its execute bits through the tarball.
  const executables = new Set(typeof executable === "string" ? [executable] : executable);
  const cli = npm ?? process.env.npm_execpath;
  requireCondition(cli && existsSync(cli), "npm pack requires --npm <npm-cli-js> or the npm lifecycle variable npm_execpath");
  const result = spawnSync(process.execPath, [cli, "pack", "--ignore-scripts", "--json", `--pack-destination=${out.path}`], {
    cwd: out.path, encoding: "utf8", env: { ...process.env, npm_config_update_notifier: "false" }, maxBuffer: 16 * 1024 * 1024,
  });
  requireCondition(result.status === 0, `npm pack failed (exit ${result.status ?? result.signal})\n${result.stderr}`);
  const [entry] = JSON.parse(result.stdout);
  requireCondition(entry.name === identity.name && entry.version === identity.version, "npm pack returned an unexpected package identity");
  const listed = entry.files.map((file) => file.path);
  const exact = listed.length === expected.length && expected.every((path) => listed.includes(path));
  requireCondition(exact, `npm pack inventory must be exactly ${expected.join(", ")}; got ${JSON.stringify(listed)}`);
  for (const file of entry.files) {
    const stat = regularFile(join(out.path, file.path), `packaged ${file.path}`);
    requireCondition(file.size === stat.size, `npm pack reported a different size for ${file.path}`);
    // npm reports the tarball mode numerically; the executable must arrive as EXECUTABLE_MODE, not only with an execute bit.
    if (process.platform !== "win32" && identity.platform !== "win32" && executables.has(file.path)) {
      requireCondition(file.mode === EXECUTABLE_MODE,
        `${file.path}: tarball entry has mode ${Number.isInteger(file.mode) ? file.mode.toString(8) : file.mode}, expected ${EXECUTABLE_MODE.toString(8)}`);
    }
  }
  // The tarball is read next: it must be a regular file inside --out-dir, never a symlink or a directory.
  const tarball = join(out.path, entry.filename);
  regularFile(tarball, "tarball");
  const members = tarMembers(tarball).map((member) => member.path).sort();
  requireCondition(JSON.stringify(members) === JSON.stringify(expected.map((path) => `package/${path}`).sort()),
    `tarball members must be exactly ${expected.join(", ")}; got ${JSON.stringify(members)}`);
  return { filename: entry.filename, files: listed };
}

/** Paths of the regular-file members of an npm tarball (gzip), straight from the POSIX headers. */
export function tarMembers(tarball) {
  const bytes = gunzipSync(readFileSync(tarball));
  const members = [];
  for (let offset = 0; offset + 512 <= bytes.length;) {
    const header = bytes.subarray(offset, offset + 512);
    if (header.every((byte) => byte === 0)) break;
    const size = Number.parseInt(header.subarray(124, 136).toString("utf8").replace(/\0.*$/u, "").trim(), 8);
    if (String.fromCharCode(header[156]) === "0") {
      members.push({ path: header.subarray(0, 100).toString("utf8").replace(/\0.*$/u, "") });
    }
    offset += 512 + Math.ceil(size / 512) * 512;
  }
  return members;
}
