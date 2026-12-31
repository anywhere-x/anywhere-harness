#!/usr/bin/env node
// Build the Device npm platform package from a staging directory that
// scripts/stage-native-artifacts.mjs already verified (real Mach-O/ELF/PE
// header, entry point, execute bit, same platform for both artifacts, SHA-256).
//
// The package carries only the Device: its executable, the platform os/cpu,
// the Rust crate version, the Device protocol identity and the executable's
// SHA-256. Node keeps using the host Node; the SDK reaches this executor over
// its private IPC. Nothing here adds a dependency to any SDK package.
//
// Usage: node scripts/pack-device-platform.mjs --staging-dir <dir> --out-dir <empty-dir>
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  closeSync, constants, existsSync, fchmodSync, fstatSync, lstatSync, mkdirSync, openSync, readFileSync, readdirSync,
  readSync, rmdirSync, unlinkSync, writeFileSync,
} from "node:fs";
import { join, parse as parsePath, resolve, sep } from "node:path";
import { parseArgs } from "node:util";
import { gunzipSync } from "node:zlib";
import { inspectNativeArtifact } from "./stage-native-artifacts.mjs";

const root = resolve(import.meta.dirname, "..");
const protocolManifest = join(root, "packages", "device-protocol", "contracts", "manifest.json");
const scope = "@anywhere-x";
// The package carries the Device only; `anywhere-<role>` is how stage-native-artifacts.mjs names its artifacts.
const role = "device";
const manifestName = "manifest.json";
/**
 * The mode the packaged executable carries: the owner reads and runs it, everyone else reads and runs it.
 * npm keeps a tarball member's mode on install, and on Linux execve() needs read permission, so an
 * executable that arrived as 0711 (a build root running as root produces that) could be run by its
 * owner only. The package states the mode instead of inheriting the build's.
 */
const EXECUTABLE_MODE = 0o755;
// Same bound the product's readNativeEngineArtifacts applies to a staging manifest.
const manifestLimit = 8192;
const usage = "Usage: node scripts/pack-device-platform.mjs --staging-dir <dir> --out-dir <empty-dir> [--npm <npm-cli-js>]";

function requireCondition(condition, message) {
  if (!condition) throw new Error(message);
}

// Exactly the targets stage-native-artifacts.mjs can produce, spelled the way npm spells them
// (process.platform / process.arch). Each target has one executable name; win32 carries `.exe`.
const targets = Object.freeze({
  darwin: { arm64: "anywhere-device", x64: "anywhere-device" },
  linux: { arm64: "anywhere-device", x64: "anywhere-device" },
  win32: { arm64: "anywhere-device.exe", x64: "anywhere-device.exe" },
});

function executableName(platform, arch) {
  const name = targets[platform]?.[arch];
  requireCondition(name, `Unsupported staging target ${JSON.stringify(platform)}/${JSON.stringify(arch)}; stage-native-artifacts.mjs produces ${
    Object.entries(targets).flatMap(([os, cpus]) => Object.keys(cpus).map((cpu) => `${os}/${cpu}`)).join(", ")}`);
  return name;
}

function packageName(platform, arch) {
  executableName(platform, arch);
  return `${scope}/device-${platform}-${arch}`;
}

function directory(value, label, { allowMissing = false } = {}) {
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

function sameFile(a, b) {
  return a && b && a.dev === b.dev && a.ino === b.ino;
}

function regularFile(path, label) {
  const stat = lstatSync(path, { throwIfNoEntry: false });
  requireCondition(stat, `${label} is missing`);
  requireCondition(!stat.isSymbolicLink() && stat.isFile(), `${label} must be a regular file`);
  requireCondition(Number.isSafeInteger(stat.size), `${label}: unsafe file size`);
  return stat;
}

function digestFile(path, stat) {
  const fd = openSync(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0));
  try {
    const opened = fstatSync(fd);
    requireCondition(opened.isFile() && sameFile(opened, stat), `${path}: changed while opening`);
    const hash = createHash("sha256");
    const buffer = Buffer.allocUnsafe(256 * 1024);
    for (let offset = 0; offset < opened.size;) {
      const count = readSync(fd, buffer, 0, Math.min(buffer.length, opened.size - offset), offset);
      requireCondition(count > 0, `${path}: changed while hashing`);
      hash.update(buffer.subarray(0, count));
      offset += count;
    }
    const current = fstatSync(fd);
    requireCondition(current.size === opened.size && current.mtimeMs === opened.mtimeMs && current.ctimeMs === opened.ctimeMs,
      `${path}: changed while hashing`);
    return hash.digest("hex");
  } finally {
    closeSync(fd);
  }
}

/** Read a small regular file through a descriptor that never followed a symlink, bounded before reading. */
function readBounded(path, stat, limit, label) {
  requireCondition(stat.size <= limit, `${label} is too large (over ${limit} bytes)`);
  const fd = openSync(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0));
  try {
    const opened = fstatSync(fd);
    requireCondition(opened.isFile() && sameFile(opened, stat), `${label}: changed while opening`);
    requireCondition(opened.size <= limit, `${label} is too large (over ${limit} bytes)`);
    const bytes = Buffer.allocUnsafe(opened.size);
    for (let offset = 0; offset < opened.size;) {
      const count = readSync(fd, bytes, offset, opened.size - offset, offset);
      requireCondition(count > 0, `${label}: changed while reading`);
      offset += count;
    }
    const current = fstatSync(fd);
    requireCondition(current.size === opened.size && current.mtimeMs === opened.mtimeMs && current.ctimeMs === opened.ctimeMs,
      `${label}: changed while reading`);
    return bytes;
  } finally {
    closeSync(fd);
  }
}

/** The three versions a contract states and a package carries, in the order the manifest names them. */
const PROTOCOL_VERSION_KEYS = ["protocol_version", "local_ipc_version", "reverse_ipc_version"];

/** The repository's protocol authority: the same generated manifest local_ipc.rs embeds and reports verbatim. */
function protocolAuthority() {
  // Pairing is decided by the versions alone (DV-26). The manifest states three -- the HTTP
  // protocol, the private Local frame and the private reverse host IPC -- and a count; a digest in
  // it would be a second authority for one decision, so one is refused here rather than carried
  // into a package that a peer would then compare. Each version is required and validated the same
  // way: a manifest missing one, or stating one that is not a positive uint32, is refused here and
  // not left for the Rust build that embeds the manifest to fail on later.
  const manifest = JSON.parse(readFileSync(protocolManifest, "utf8"));
  const version = (value) => Number.isInteger(value) && value > 0 && value <= 0xffffffff;
  const versions = {};
  for (const key of PROTOCOL_VERSION_KEYS) {
    requireCondition(version(manifest[key]), `Invalid device-protocol contract manifest: ${key}`);
    versions[key] = manifest[key];
  }
  requireCondition(Object.keys(manifest).every((key) => ["protocol_version", "local_ipc_version", "operation_count", "reverse_ipc_version"].includes(key)),
    "device-protocol contract manifest states more than its versions and operation count: pairing is by version");
  return versions;
}

function sameProtocol(a, b) {
  return PROTOCOL_VERSION_KEYS.every((key) => a[key] === b[key]);
}

/** Read the staging manifest as an untrusted, bounded, non-symlinked regular file. */
function readStagingManifest(staging) {
  const manifestPath = join(staging.path, manifestName);
  const manifestStat = regularFile(manifestPath, "staging manifest");
  const manifest = JSON.parse(readBounded(manifestPath, manifestStat, manifestLimit, "staging manifest").toString("utf8"));
  requireCondition(manifest !== null && typeof manifest === "object" && !Array.isArray(manifest)
    && manifest.schema_version === 1 && typeof manifest.platform === "string" && typeof manifest.arch === "string",
  "--staging-dir must be a schema_version 1 staging directory");
  return manifest;
}

/**
 * Re-verify the Device subset of the staging manifest against the real file and the protocol
 * authority. The target is established by the executable's own header, not by the manifest:
 * the manifest may only claim the platform the binary proves it is.
 */
function readStaging(staging, manifest, authority) {
  const { platform, arch } = manifest;
  const name = executableName(platform, arch);
  const { device, device_protocol } = manifest;
  requireCondition(device && typeof device === "object" && device.path === `bin/${name}`,
    `staging manifest must carry the Device at bin/${name}`);
  requireCondition(typeof device.version === "string" && /^\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?$/u.test(device.version),
    "staging manifest must carry a semantic Device version");
  requireCondition(typeof device.sha256 === "string" && /^[0-9a-f]{64}$/u.test(device.sha256),
    "staging manifest must carry a lowercase hexadecimal Device SHA-256");
  requireCondition(device_protocol && typeof device_protocol === "object",
    "staging manifest carries no device_protocol");
  for (const key of PROTOCOL_VERSION_KEYS) {
    requireCondition(Object.hasOwn(device_protocol, key),
      `staging manifest device_protocol is missing ${key}; it must state the same three versions as the repository's contract`);
  }
  for (const key of ["contract_digest", "local_frame_digest"]) {
    requireCondition(!Object.hasOwn(device_protocol, key),
      `staging manifest device_protocol carries ${key}; pairing is by version and a package states no digest`);
  }
  requireCondition(sameProtocol(device_protocol, authority),
    "staging manifest protocol does not match the repository's device-protocol contract");

  // The staging script's own header, suffix and permission checks decide what this file is.
  inspectNativeArtifact(join(staging.path, "bin"), role, { platform, arch });
  const executable = regularFile(join(staging.path, "bin", name), `staged ${name}`);
  const sha256 = digestFile(join(staging.path, "bin", name), executable);
  requireCondition(sha256 === device.sha256, `${name}: staged executable does not match the manifest SHA-256`);
  return { name, platform, arch, version: device.version, sha256, protocol: device_protocol };
}

function publish(out, device) {
  const { platform, arch, name } = device;
  const packageName_ = packageName(platform, arch);
  const bin = join(out.path, "bin");
  const files = [];
  function ownsOutput() {
    return sameFile(out.stat, lstatSync(out.path, { throwIfNoEntry: false }));
  }
  function writeNew(path, mode, write) {
    requireCondition(ownsOutput(), "output directory changed during publication");
    const fd = openSync(path, "wx", mode);
    try {
      files.push(path);
      return write(fd);
    } finally {
      closeSync(fd);
    }
  }

  requireCondition(ownsOutput() && readdirSync(out.path).length === 0, "--out-dir must remain empty until publication");
  mkdirSync(bin, { mode: 0o755 });
  const binStat = lstatSync(bin);
  requireCondition(binStat.isDirectory() && !binStat.isSymbolicLink(), "output bin must be a directory");
  try {
    // The executable is written with EXECUTABLE_MODE; npm records tarball modes from this file.
    const source = join(device.stagingPath, "bin", name);
    const sourceStat = regularFile(source, `staged ${name}`);
    requireCondition(digestFile(source, sourceStat) === device.sha256, `${name}: staged executable changed before packaging`);
    const executable = join(bin, name);
    // open() passes its mode through the process umask, so the mode is set on the open descriptor afterwards.
    const fd = openSync(executable, "wx", EXECUTABLE_MODE);
    try {
      files.push(executable);
      writeFileSync(fd, readFileSync(source));
      if (process.platform !== "win32") fchmodSync(fd, EXECUTABLE_MODE);
    } finally {
      closeSync(fd);
    }
    requireCondition(digestFile(executable, regularFile(executable, `packaged ${name}`)) === device.sha256,
      `${name}: changed while packaging`);
    const pkg = {
      name: packageName_, version: device.version, description: "Rust Device executor for this platform (DV-33)",
      license: "MIT",
      repository: { type: "git", url: "https://github.com/anywhere-x/anywhere-harness.git", directory: "packages/device" },
      os: [platform], cpu: [arch],
      files: ["bin", manifestName, "package.json"],
      // The same publication facts scripts/pack-engine-platform.mjs writes: a public registry keeps a scoped
      // package private unless the package says otherwise, and the Device platform package is public like the rest.
      publishConfig: { access: "public" },
    };
    writeNew(join(out.path, "package.json"), 0o644, (fd2) => writeFileSync(fd2, `${JSON.stringify(pkg, null, 2)}\n`));
    const manifest = { schema_version: 1, platform, arch, device: { path: `bin/${name}`, version: device.version, sha256: device.sha256 },
      device_protocol: device.protocol };
    writeNew(join(out.path, manifestName), 0o644, (fd2) => writeFileSync(fd2, `${JSON.stringify(manifest, null, 2)}\n`));
    return { name: packageName_, bin, binStat, files };
  } catch (error) {
    rollback(out, bin, binStat, files, error);
    throw error;
  }
}

/** Remove only what this invocation created in --out-dir: its files first, then the bin directory once empty. */
function rollback(out, bin, binStat, files, cause) {
  try {
    if (sameFile(out.stat, lstatSync(out.path, { throwIfNoEntry: false })) && sameFile(binStat, lstatSync(bin, { throwIfNoEntry: false }))) {
      for (const path of [...files].reverse()) {
        const stat = lstatSync(path, { throwIfNoEntry: false });
        if (stat?.isFile()) unlinkSync(path);
      }
      if (readdirSync(bin).length === 0) rmdirSync(bin);
    }
  } catch (cleanupError) {
    throw new AggregateError([cause, cleanupError], `${cause.message}; output cleanup failed: ${cleanupError.message}`);
  }
}

/**
 * Run `npm pack` and prove the tarball carries exactly the package: the executable, the
 * Device manifest and the package manifest, nothing else. npm's own inventory is compared
 * member by member against the files on disk, then the tarball itself is listed as a second
 * witness, so a stray file in --out-dir or an npm-side change cannot ship unnoticed.
 */
function npmPack(out, device, npm) {
  const cli = npm ?? process.env.npm_execpath;
  requireCondition(cli && existsSync(cli), "npm pack requires --npm <npm-cli-js> or the npm lifecycle variable npm_execpath");
  const result = spawnSync(process.execPath, [cli, "pack", "--ignore-scripts", "--json", `--pack-destination=${out.path}`], {
    cwd: out.path, encoding: "utf8", env: { ...process.env, npm_config_update_notifier: "false" }, maxBuffer: 16 * 1024 * 1024,
  });
  requireCondition(result.status === 0, `npm pack failed (exit ${result.status ?? result.signal})\n${result.stderr}`);
  const [entry] = JSON.parse(result.stdout);
  requireCondition(entry.name === device.packageName && entry.version === device.version, "npm pack returned an unexpected package identity");

  const expected = [`bin/${device.name}`, manifestName, "package.json"];
  const listed = entry.files.map((file) => file.path);
  requireCondition(listed.length === expected.length && expected.every((path) => listed.includes(path)),
    `npm pack inventory must be exactly ${expected.join(", ")}; got ${JSON.stringify(listed)}`);
  for (const file of entry.files) {
    const stat = regularFile(join(out.path, file.path), `packaged ${file.path}`);
    requireCondition(file.size === stat.size, `npm pack reported a different size for ${file.path}`);
    // npm reports the tarball mode numerically; the executable must arrive as EXECUTABLE_MODE, not only with an execute bit.
    if (process.platform !== "win32" && device.platform !== "win32" && file.path === `bin/${device.name}`) {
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
function tarMembers(tarball) {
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

export function packDevicePlatform(args) {
  const { values, tokens } = parseArgs({ args, tokens: true, options: {
    "staging-dir": { type: "string" }, "out-dir": { type: "string" }, npm: { type: "string" },
  } });
  requireCondition(new Set(tokens.map((token) => token.name)).size === tokens.length, "duplicate option");
  const staging = directory(values["staging-dir"], "--staging-dir");
  const out = directory(values["out-dir"], "--out-dir", { allowMissing: true });
  if (out.missing) {
    mkdirSync(out.path, { mode: 0o700, recursive: true });
    out.stat = lstatSync(out.path);
    out.missing = false;
  }
  requireCondition(readdirSync(out.path).length === 0, "--out-dir must be empty");

  // The staging manifest is untrusted input: bounded, non-symlinked, and never the source of truth for the target.
  const staged = readStagingManifest(staging);
  const device = readStaging(staging, staged, protocolAuthority());
  const { name: packageName_, bin, binStat, files } = publish(out, { ...device, stagingPath: staging.path });
  let packed;
  try {
    packed = npmPack(out, { ...device, packageName: packageName_ }, values.npm);
  } catch (error) {
    // A refused tarball leaves no half-package behind: the same rollback the publish step uses.
    rollback(out, bin, binStat, files, error);
    throw error;
  }
  const tarball = join(out.path, packed.filename);
  requireCondition(regularFile(tarball, "tarball"), "npm pack did not produce the tarball inside --out-dir");
  return { name: packageName_, version: device.version, platform: device.platform, arch: device.arch, sha256: device.sha256,
    protocol: device.protocol, directory: out.path, tarball };
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  if (args.length === 1 && args[0] === "--help") {
    console.log(usage);
  } else {
    try {
      console.log(JSON.stringify(packDevicePlatform(args), null, 2));
    } catch (error) {
      console.error(`[pack-device-platform] ${error.message}\n${usage}`);
      process.exitCode = 1;
    }
  }
}
