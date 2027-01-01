#!/usr/bin/env node
import childProcess from "node:child_process";
import { createHash } from "node:crypto";
import {
  closeSync, constants, fchmodSync, fstatSync, lstatSync, mkdirSync, openSync,
  readFileSync, readdirSync, readSync, rmdirSync, unlinkSync, writeFileSync,
} from "node:fs";
import { join, parse as parsePath, resolve, sep } from "node:path";
import { parseArgs } from "node:util";
import { resolveCargo } from "./with-cargo.mjs";

const root = resolve(import.meta.dirname, "..");
const roles = ["engine", "device"];
// The oldest glibc the product's install script promises a Linux host has (RT-11). A Linux executable
// names what it needs as `GLIBC_<version>` symbol versions in `.gnu.version_r`; one whose highest is
// above this floor is refused at staging, whatever machine built it. 0.2.0 shipped x64 binaries that
// needed 2.34 because they were linked on a newer host and nothing checked.
export const GLIBC_FLOOR = [2, 28];
const usage = "Usage: node scripts/stage-native-artifacts.mjs --engine-dir <dir> --device-dir <dir> --staging-dir <empty-dir> [--target <Cargo triple>]\n"
  + "       node scripts/stage-native-artifacts.mjs --device-only --device-dir <dir> --staging-dir <empty-dir> --target <Cargo triple> [--engine-root <repo-root>]\n"
  + "       node scripts/stage-native-artifacts.mjs --engine-only --engine-dir <dir> --staging-dir <empty-dir> --target <Cargo triple> [--engine-root <repo-root>]";

function requireCondition(condition, message) {
  if (!condition) throw new Error(message);
}

function cargoTarget(triple) {
  if (triple === undefined) return undefined;
  const match = /^(aarch64|x86_64)-(apple-darwin|unknown-linux-(?:gnu|musl)|pc-windows-(?:gnu|gnullvm|msvc))$/u.exec(triple);
  requireCondition(match, `Unsupported Cargo target ${JSON.stringify(triple)}`);
  const [, cpu, os] = match;
  const platform = os === "apple-darwin" ? "darwin" : os.startsWith("unknown-linux-") ? "linux" : "win32";
  return { platform, arch: cpu === "aarch64" ? "arm64" : "x64" };
}

function directory(value, label) {
  requireCondition(value, `${label} is required`);
  const windows = process.platform === "win32";
  const components = value.slice(parsePath(value).root.length).split(windows ? /[\\/]/u : "/");
  requireCondition(!value.includes("\0") && !components.includes(".."), `${label} contains an unsafe path component`);
  if (windows) {
    const driveRelative = /^[a-z]:(?![\\/])/iu.test(value);
    const devicePath = /^[\\/]{2}[?.][\\/]/u.test(value);
    const invalidComponent = components.some((part) => part !== "." && (/[<>:"|?*]/u.test(part) || /[. ]$/u.test(part)));
    requireCondition(!driveRelative && !devicePath && !invalidComponent, `${label} contains an unsafe Windows path`);
  }

  const path = resolve(value);
  const volume = parsePath(path).root;
  let current = volume;
  let stat = lstatSync(volume);
  for (const component of path.slice(volume.length).split(sep).filter(Boolean)) {
    current = join(current, component);
    stat = lstatSync(current);
    requireCondition(!stat.isSymbolicLink(), `${label} must not traverse a symlink: ${JSON.stringify(current)}`);
    requireCondition(stat.isDirectory(), `${label} must be a directory: ${JSON.stringify(current)}`);
  }
  return { path, stat };
}

function sameFile(a, b) {
  return a && b && a.dev === b.dev && a.ino === b.ino;
}

function readHeader(artifact, length, offset = 0) {
  const message = `${artifact.name}: truncated native executable header`;
  requireCondition(offset <= artifact.stat.size - length, message);
  const bytes = Buffer.alloc(length);
  let total = 0;
  while (total < length) {
    const count = readSync(artifact.fd, bytes, total, length - total, offset + total);
    requireCondition(count > 0, message);
    total += count;
  }
  return bytes;
}

function machO(artifact) {
  const header = readHeader(artifact, 32);
  const cpu = header.readUInt32LE(4);
  const arch = cpu === 0x0100000c ? "arm64" : cpu === 0x01000007 ? "x64" : undefined;
  requireCondition(arch && header.readUInt32LE(12) === 2, `${artifact.name}: expected an arm64/x64 Mach-O executable`);

  const count = header.readUInt32LE(16);
  const end = 32 + header.readUInt32LE(20);
  const invalid = `${artifact.name}: invalid Mach-O load commands`;
  requireCondition(count > 0 && count <= (end - 32) / 8 && end <= artifact.stat.size, invalid);
  let offset = 32;
  let macOS = false;
  for (let i = 0; i < count; i++) {
    requireCondition(offset + 8 <= end, invalid);
    const command = readHeader(artifact, 8, offset);
    const kind = command.readUInt32LE(0);
    const size = command.readUInt32LE(4);
    requireCondition(size >= 8 && size % 8 === 0 && offset + size <= end, invalid);
    if (kind === 0x32) { // LC_BUILD_VERSION
      requireCondition(size >= 24 && readHeader(artifact, 4, offset + 8).readUInt32LE() === 1,
        `${artifact.name}: Mach-O build platform must be macOS`);
      macOS = true;
    } else if (kind === 0x24) { // LC_VERSION_MIN_MACOSX
      requireCondition(size === 16, invalid);
      macOS = true;
    } else if ([0x25, 0x2f, 0x30].includes(kind)) { // LC_VERSION_MIN_IPHONEOS/TVOS/WATCHOS
      throw new Error(`${artifact.name}: Mach-O build platform must be macOS`);
    }
    offset += size;
  }
  requireCondition(offset === end, invalid);
  requireCondition(macOS, `${artifact.name}: Mach-O header must declare macOS`);
  return { platform: "darwin", arch };
}

/** `major.minor` of a `GLIBC_x.y` symbol version name, or null for any other name. */
function glibcVersion(name) {
  const match = /^GLIBC_(\d+)\.(\d+)$/u.exec(name);
  return match ? [Number(match[1]), Number(match[2])] : null;
}

function aboveFloor(version, floor) {
  return version[0] > floor[0] || (version[0] === floor[0] && version[1] > floor[1]);
}

/**
 * The highest `GLIBC_` symbol version an ELF names in its `.gnu.version_r` section, as a
 * `major.minor` pair, or null when it names none. Read from the section headers by name, so a
 * stripped executable still answers: the section table is what names it, not the program headers.
 */
function highestGlibc(artifact) {
  const header = readHeader(artifact, 64);
  // A stripped executable keeps its section table; one with none names no version requirement.
  // e_shoff beyond the file or a zero-sized table is "no section table", not a corrupt executable.
  const sectionOffset = header.readBigUInt64LE(40); // e_shoff
  const entrySize = header.readUInt16LE(58); // e_shentsize
  const count = header.readUInt16LE(60); // e_shnum
  const namesIndex = header.readUInt16LE(62); // e_shstrndx
  if (count === 0 || entrySize < 64 || sectionOffset === 0n
    || sectionOffset + BigInt(count * entrySize) > BigInt(artifact.stat.size)) return null;
  const section = (index) => readHeader(artifact, entrySize, Number(sectionOffset) + index * entrySize);
  const nameAt = (tableOffset, nameOffset) => {
    const start = Number(tableOffset) + nameOffset;
    requireCondition(start < artifact.stat.size, `${artifact.name}: invalid ELF section name`);
    const rest = readHeader(artifact, Math.min(256, artifact.stat.size - start), start);
    const end = rest.indexOf(0);
    return rest.subarray(0, end < 0 ? rest.length : end).toString("latin1");
  };
  const names = section(namesIndex);
  const namesTable = names.readBigUInt64LE(24); // sh_offset
  let highest = null;
  for (let i = 0; i < count; i++) {
    const entry = section(i);
    if (nameAt(namesTable, entry.readUInt32LE(0)) !== ".gnu.version_r") continue;
    const type = entry.readUInt32LE(4);
    const offset = entry.readBigUInt64LE(24);
    const size = entry.readBigUInt64LE(32);
    const link = entry.readUInt32LE(40); // sh_link -> .dynstr
    const entries = entry.readUInt32LE(44); // sh_info: number of Verneed records
    requireCondition(type === 0x6ffffffe /* SHT_GNU_verneed */ && link < count
      && offset + size <= BigInt(artifact.stat.size), `${artifact.name}: invalid .gnu.version_r`);
    const strings = section(link).readBigUInt64LE(24);
    const string = (at) => nameAt(strings, at);
    let cursor = Number(offset);
    for (let n = 0; n < entries; n++) {
      const record = readHeader(artifact, 16, cursor);
      const auxCount = record.readUInt16LE(2); // vn_cnt
      const aux = cursor + record.readUInt32LE(8); // vn_aux
      let auxCursor = aux;
      for (let a = 0; a < auxCount; a++) {
        const daux = readHeader(artifact, 16, auxCursor);
        const version = glibcVersion(string(daux.readUInt32LE(8))); // vna_name
        if (version && (!highest || aboveFloor(version, highest))) highest = version;
        const next = daux.readUInt32LE(12); // vna_next
        if (next === 0) break;
        auxCursor += next;
      }
      const next = record.readUInt32LE(12); // vn_next
      if (next === 0) break;
      cursor += next;
    }
  }
  return highest;
}

function elf(artifact) {
  const header = readHeader(artifact, 64);
  const type = header.readUInt16LE(16);
  const machine = header.readUInt16LE(18);
  const arch = machine === 183 ? "arm64" : machine === 62 ? "x64" : undefined;
  const entry = header.readBigUInt64LE(24);
  // Linux uses either the GNU or System V ABI. PIE executables have type ET_DYN.
  requireCondition(header[4] === 2 && header[5] === 1 && header[6] === 1 && [0, 3].includes(header[7])
    && [2, 3].includes(type) && arch && header.readUInt32LE(20) === 1
    && header.readUInt16LE(52) === 64 && entry > 0n,
  `${artifact.name}: expected an arm64/x64 Linux ELF executable`);
  const segments = header.readBigUInt64LE(32);
  const count = header.readUInt16LE(56);
  requireCondition(header.readUInt16LE(54) === 56 && count > 0 && segments >= 64n
    && segments + BigInt(count * 56) <= BigInt(artifact.stat.size),
  `${artifact.name}: invalid ELF program header table`);
  let target;
  for (let i = 0; i < count; i++) {
    const program = readHeader(artifact, 56, Number(segments) + i * 56);
    if (program.readUInt32LE(0) !== 1 || !(program.readUInt32LE(4) & 1)) continue; // PT_LOAD with PF_X
    const fileOffset = program.readBigUInt64LE(8);
    const address = program.readBigUInt64LE(16);
    const fileSize = program.readBigUInt64LE(32);
    if (entry >= address && entry - address < fileSize && fileOffset + fileSize <= BigInt(artifact.stat.size)) {
      target = { platform: "linux", arch };
      break;
    }
  }
  if (!target) throw new Error(`${artifact.name}: ELF entry point is outside executable file data`);
  // The glibc floor (RT-11): read from the executable itself, so the check follows the bytes and
  // not the glibc of whatever machine built it. Every packaging path stages through here.
  const highest = highestGlibc(artifact);
  if (highest && aboveFloor(highest, GLIBC_FLOOR)) {
    throw new Error(`${artifact.name}: needs glibc ${highest.join(".")} and the floor is ${GLIBC_FLOOR.join(".")} (GLIBC_${highest.join(".")}); `
      + "rebuild against the floor (scripts/build-native.mjs) or raise the product's promised glibc floor");
  }
  return target;
}

function pe(artifact) {
  const dos = readHeader(artifact, 64);
  const offset = dos.readUInt32LE(0x3c);
  requireCondition(offset >= 64, `${artifact.name}: invalid PE header offset`);
  const header = readHeader(artifact, 24, offset);
  const machine = header.readUInt16LE(4);
  const arch = machine === 0xaa64 ? "arm64" : machine === 0x8664 ? "x64" : undefined;
  const sections = header.readUInt16LE(6);
  const optionalSize = header.readUInt16LE(20);
  const flags = header.readUInt16LE(22);
  const sectionTable = offset + 24 + optionalSize;
  const sectionTableEnd = sectionTable + sections * 40;
  const invalid = `${artifact.name}: expected an arm64/x64 Windows PE executable`;
  requireCondition(header.readUInt32LE(0) === 0x4550 && arch && (flags & 0x2) && !(flags & 0x3000)
    && sections > 0 && optionalSize >= 112 && sectionTableEnd <= artifact.stat.size, invalid);
  const optional = readHeader(artifact, 112, offset + 24);
  const entry = optional.readUInt32LE(16);
  requireCondition(optional.readUInt16LE(0) === 0x20b && entry !== 0
    && [2, 3].includes(optional.readUInt16LE(68)), invalid); // PE32+, Windows GUI or console
  for (let i = 0; i < sections; i++) {
    const section = readHeader(artifact, 40, sectionTable + i * 40);
    if (!(section.readUInt32LE(36) & 0x20000000)) continue; // IMAGE_SCN_MEM_EXECUTE
    const virtualSize = section.readUInt32LE(8);
    const address = section.readUInt32LE(12);
    const rawSize = section.readUInt32LE(16);
    const rawOffset = section.readUInt32LE(20);
    const entryOffset = entry - address;
    if (entryOffset >= 0 && entryOffset < (virtualSize || rawSize) && entryOffset < rawSize
      && rawOffset >= sectionTableEnd && rawOffset + rawSize <= artifact.stat.size) {
      return { platform: "win32", arch };
    }
  }
  throw new Error(`${artifact.name}: PE entry point is outside executable file data`);
}

function nativeTarget(artifact) {
  const magic = readHeader(artifact, 4);
  if (magic.readUInt32LE() === 0xfeedfacf) return machO(artifact);
  if (magic.readUInt32BE() === 0x7f454c46) return elf(artifact);
  if (magic.readUInt16LE() === 0x5a4d) return pe(artifact);
  throw new Error(`${artifact.name}: expected a native executable (thin Mach-O, ELF, or PE)`);
}

function openArtifact({ path }, role, target) {
  const basename = `anywhere-${role}`;
  const suffixes = target ? [target.platform === "win32" ? ".exe" : ""] : ["", ".exe"];
  const entries = suffixes.flatMap((suffix) => {
    const name = `${basename}${suffix}`;
    const source = join(path, name);
    const stat = lstatSync(source, { throwIfNoEntry: false });
    return stat ? [{ name, source, stat }] : [];
  });
  requireCondition(entries.length > 0, `Missing ${basename}${target ? suffixes[0] : ""} in ${JSON.stringify(path)}`);
  requireCondition(entries.length === 1, `Ambiguous ${basename} in ${JSON.stringify(path)}; specify a Cargo target`);
  const [{ name, source, stat }] = entries;
  requireCondition(!stat.isSymbolicLink(), `${name}: source must not be a symlink`);
  requireCondition(stat.isFile(), `${name}: source must be a regular file`);

  const fd = openSync(source, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0));
  try {
    const opened = fstatSync(fd);
    requireCondition(opened.isFile() && sameFile(opened, stat), `${name}: source changed while opening`);
    requireCondition(Number.isSafeInteger(opened.size) && !(opened.mode & 0o7000), `${name}: unsafe file size or mode`);
    const artifact = { fd, name, stat: opened };
    const native = nativeTarget(artifact);
    requireCondition(name.endsWith(".exe") === (native.platform === "win32"), `${name}: executable suffix does not match ${native.platform}`);
    if (native.platform !== "win32" && process.platform !== "win32") {
      requireCondition(opened.mode & 0o111, `${name}: source must have execute permission`);
    }
    return { ...artifact, ...native };
  } catch (error) {
    closeSync(fd);
    throw error;
  }
}

/**
 * Identify one staged `anywhere-<role>` executable through the same header, suffix and
 * permission checks the staging path applies, and require it to be the stated target.
 * The name comes from the platform, never from a manifest: win32 carries `.exe`.
 * Read-only: the file is opened, inspected and closed; nothing is written.
 */
export function inspectNativeArtifact(directoryPath, role, { platform, arch }) {
  const artifact = openArtifact(directory(directoryPath, "artifact directory"), role, { platform, arch });
  try {
    requireCondition(artifact.platform === platform && artifact.arch === arch,
      `${artifact.name}: executable header declares ${artifact.platform}/${artifact.arch}, expected ${platform}/${arch}`);
    return { name: artifact.name, platform: artifact.platform, arch: artifact.arch, size: artifact.stat.size, mode: artifact.stat.mode & 0o777 };
  } finally {
    closeSync(artifact.fd);
  }
}

/** The source root a manifest's version and protocol are read from: the script's own tree unless a build names its own. */
const liveRoot = root;

function sourcePaths(sourceRoot) {
  return {
    engineWorkspace: join(sourceRoot, "packages", "engine"),
    protocolManifest: join(sourceRoot, "packages", "device-protocol", "contracts", "manifest.json"),
  };
}

function cargoVersions(sourceRoot, wanted) {
  const { engineWorkspace } = sourcePaths(sourceRoot);
  const args = ["metadata", "--no-deps", "--locked", "--offline", "--format-version=1"];
  // Cargo is looked up the way `npm run doctor` and the test runner look it up: on PATH first, then the
  // toolchain the repository pins under rustup, then the copy the repository keeps under .harness. A shell
  // started by a tool often has none of them on PATH, and a bare `cargo` then fails to spawn.
  const resolved = resolveCargo(liveRoot, { ...process.env, RUSTUP_AUTO_INSTALL: "0" });
  requireCondition(resolved, "cargo was not found: install the Rust toolchain CONTRIBUTING.md describes, or run `npm run doctor`");
  const result = childProcess.spawnSync(resolved.cargo, args, { cwd: engineWorkspace, encoding: "utf8", env: resolved.env });
  if (result.error) throw result.error;
  requireCondition(result.status === 0, `Unable to read locked Cargo workspace metadata (exit ${result.status ?? result.signal})`);
  const metadata = JSON.parse(result.stdout);
  return Object.fromEntries(wanted.map((role) => {
    const name = `anywhere-${role}`;
    const matches = metadata.packages.filter((pkg) => metadata.workspace_members.includes(pkg.id)
      && pkg.targets.some((target) => target.name === name && target.kind.includes("bin")));
    requireCondition(matches.length === 1 && typeof matches[0].version === "string" && matches[0].version,
      `Cargo workspace must declare exactly one versioned ${name} executable`);
    return [role, matches[0].version];
  }));
}

function deviceProtocol(sourceRoot) {
  // local_ipc.rs embeds this same generated file and reports its digests verbatim. The private
  // stdio frame and the private reverse host IPC each carry their own identity beside the HTTP
  // one; all three are read from the generated contract, never restated as a literal here, so a
  // schema bump flows through unchanged.
  const { protocolManifest } = sourcePaths(sourceRoot);
  // Pairing is decided by the versions alone (DV-26). The manifest states three and a count; a
  // digest in it would be a second authority for one decision, so one is refused here rather than
  // carried into a package that a peer would then compare. Each version is required and validated
  // the same way, so a manifest missing one is refused here and not by the Rust build later.
  const manifest = JSON.parse(readFileSync(protocolManifest, "utf8"));
  const version = (value) => Number.isInteger(value) && value > 0 && value <= 0xffffffff;
  const protocol = {};
  for (const key of ["protocol_version", "local_ipc_version", "reverse_ipc_version"]) {
    requireCondition(version(manifest[key]), `Invalid device-protocol contract manifest: ${key}`);
    protocol[key] = manifest[key];
  }
  requireCondition(Object.keys(manifest).every((key) => ["protocol_version", "local_ipc_version", "operation_count", "reverse_ipc_version"].includes(key)),
    "device-protocol contract manifest states more than its versions and operation count: pairing is by version");
  return protocol;
}

function copyArtifact(artifact, outputFd) {
  const hash = createHash("sha256");
  const buffer = Buffer.allocUnsafe(256 * 1024);
  const { fd, name, stat } = artifact;
  for (let offset = 0; offset < stat.size;) {
    const count = readSync(fd, buffer, 0, Math.min(buffer.length, stat.size - offset), offset);
    requireCondition(count > 0, `${name}: source changed during staging`);
    const bytes = buffer.subarray(0, count);
    writeFileSync(outputFd, bytes);
    hash.update(bytes);
    offset += count;
  }
  const current = fstatSync(fd);
  requireCondition(current.size === stat.size && current.mtimeMs === stat.mtimeMs && current.ctimeMs === stat.ctimeMs,
    `${name}: source changed during staging`);
  fchmodSync(outputFd, stat.mode & 0o777);
  return hash.digest("hex");
}

function publish(staging, artifacts, wanted, versions, protocol) {
  const bin = join(staging.path, "bin");
  const created = [];
  let binStat;
  function ownsDirectories() {
    return sameFile(staging.stat, lstatSync(staging.path, { throwIfNoEntry: false }))
      && sameFile(binStat, lstatSync(bin, { throwIfNoEntry: false }));
  }
  function writeNew(path, mode, write) {
    requireCondition(ownsDirectories(), "Staging directories changed during publication");
    const fd = openSync(path, "wx", mode);
    try {
      created.push({ path, stat: fstatSync(fd) });
      return write(fd);
    } finally {
      closeSync(fd);
    }
  }

  requireCondition(sameFile(staging.stat, directory(staging.path, "--staging-dir").stat)
    && readdirSync(staging.path).length === 0, "--staging-dir must remain empty until publication");
  try {
    mkdirSync(bin, { mode: 0o755 });
    const stat = lstatSync(bin);
    requireCondition(stat.isDirectory(), "Staging bin must be a directory and must not be a symlink");
    binStat = stat;
    // Every artifact must be one target; with a single artifact there is nothing to cross-check,
    // so its own header is the only witness and --target has already been required upstream.
    const { platform, arch } = artifacts[wanted[0]];
    const manifest = { schema_version: 1, platform, arch };
    for (const role of wanted) {
      const artifact = artifacts[role];
      const sha256 = writeNew(join(bin, artifact.name), 0o600, (fd) => copyArtifact(artifact, fd));
      manifest[role] = { path: `bin/${artifact.name}`, version: versions[role], sha256 };
    }
    manifest.device_protocol = protocol;
    const path = join(staging.path, "manifest.json");
    writeNew(path, 0o644, (fd) => writeFileSync(fd, `${JSON.stringify(manifest, null, 2)}\n`));
    return path;
  } catch (error) {
    // Roll back only entries created by this invocation.
    try {
      if (ownsDirectories()) {
        for (const { path, stat } of created.reverse()) {
          if (sameFile(stat, lstatSync(path, { throwIfNoEntry: false }))) unlinkSync(path);
        }
        if (readdirSync(bin).length === 0) rmdirSync(bin);
      }
    } catch (cleanupError) {
      throw new AggregateError([error, cleanupError], `${error.message}; staging cleanup failed: ${cleanupError.message}`);
    }
    throw error;
  }
}

export function stageNativeArtifacts(args) {
  const { values, tokens } = parseArgs({ args, tokens: true, options: {
    "engine-dir": { type: "string" }, "device-dir": { type: "string" },
    "staging-dir": { type: "string" }, target: { type: "string" },
    "device-only": { type: "boolean", default: false }, "engine-only": { type: "boolean", default: false }, "engine-root": { type: "string" },
  } });
  requireCondition(new Set(tokens.map((token) => token.name)).size === tokens.length, "duplicate option");
  requireCondition(values["device-only"] || values["engine-only"] || !Object.hasOwn(values, "engine-root"),
    "--engine-root requires --device-only or --engine-only");
  requireCondition(!(values["device-only"] && values["engine-only"]), "--device-only and --engine-only cannot be combined");
  const target = cargoTarget(values.target);
  const staging = directory(values["staging-dir"], "--staging-dir");
  requireCondition(readdirSync(staging.path).length === 0, "--staging-dir must be empty");

  // The explicit single-Device mode: the Device is the only artifact, so there is no second
  // executable to cross-check its target against — the target must be stated and is then proven
  // by the Device's own header. The two-artifact default is unchanged.
  if (values["device-only"]) {
    requireCondition(!tokens.some((token) => token.name === "engine-dir"), "--device-only cannot be combined with --engine-dir");
    requireCondition(target, "--device-only requires --target <Cargo triple>");
    // Version and protocol are read from ONE source root, so a manifest never mixes a contract
    // from one tree with an executable version from another. The default is this script's own tree.
    let sourceRoot = liveRoot;
    if (tokens.some((token) => token.name === "engine-root")) {
      requireCondition(values["engine-root"]?.trim(), "--engine-root must not be empty");
      sourceRoot = directory(values["engine-root"], "--engine-root").path;
    }
    // The packaging entry compares a staging manifest against ITS OWN tree's contract. A staging
    // directory built from a different contract would be refused there, so it is refused here
    // too, before anything is written: no "verified" manifest may describe a foreign contract.
    const protocol = deviceProtocol(sourceRoot);
    requireCondition(JSON.stringify(protocol) === JSON.stringify(deviceProtocol(liveRoot)),
      "--engine-root's device-protocol contract differs from this script's tree; stage with the tree that will consume it");
    const deviceDir = directory(values["device-dir"], "--device-dir");
    const device = openArtifact(deviceDir, "device", target);
    try {
      // The same target proof the two-artifact path applies to each artifact: the executable's own
      // header must declare exactly the target that was asked for.
      requireCondition(device.platform === target.platform && device.arch === target.arch,
        `${device.name}: Cargo target requires ${target.platform}/${target.arch}, found ${device.platform}/${device.arch}`);
      return publish(staging, { device }, ["device"], cargoVersions(sourceRoot, ["device"]), protocol);
    } finally {
      closeSync(device.fd);
    }
  }

  // The explicit single-Engine mode, the exact mirror of --device-only: the Engine is the only
  // artifact, so there is no second executable to cross-check its target against. The target
  // must be stated and is then proven by the Engine's own header. This is how an Engine platform
  // package is staged: it ships the Engine alone.
  if (values["engine-only"]) {
    requireCondition(!tokens.some((token) => token.name === "device-dir"), "--engine-only cannot be combined with --device-dir");
    requireCondition(target, "--engine-only requires --target <Cargo triple>");
    // One source root for version and protocol, exactly as --device-only requires.
    let sourceRoot = liveRoot;
    if (tokens.some((token) => token.name === "engine-root")) {
      requireCondition(values["engine-root"]?.trim(), "--engine-root must not be empty");
      sourceRoot = directory(values["engine-root"], "--engine-root").path;
    }
    const protocol = deviceProtocol(sourceRoot);
    requireCondition(JSON.stringify(protocol) === JSON.stringify(deviceProtocol(liveRoot)),
      "--engine-root's device-protocol contract differs from this script's tree; stage with the tree that will consume it");
    const engineDir = directory(values["engine-dir"], "--engine-dir");
    const engine = openArtifact(engineDir, "engine", target);
    try {
      requireCondition(engine.platform === target.platform && engine.arch === target.arch,
        `${engine.name}: Cargo target requires ${target.platform}/${target.arch}, found ${engine.platform}/${engine.arch}`);
      return publish(staging, { engine }, ["engine"], cargoVersions(sourceRoot, ["engine"]), protocol);
    } finally {
      closeSync(engine.fd);
    }
  }

  const artifacts = {};
  try {
    for (const role of roles) {
      const label = `--${role}-dir`;
      artifacts[role] = openArtifact(directory(values[`${role}-dir`], label), role, target);
      const { platform, arch } = artifacts[role];
      requireCondition(!target || (platform === target.platform && arch === target.arch),
        `${artifacts[role].name}: Cargo target requires ${target?.platform}/${target?.arch}, found ${platform}/${arch}`);
    }
    requireCondition(artifacts.engine.platform === artifacts.device.platform && artifacts.engine.arch === artifacts.device.arch,
      "Engine and device must have the same platform and architecture");
    return publish(staging, artifacts, roles, cargoVersions(liveRoot, roles), deviceProtocol(liveRoot));
  } finally {
    for (const artifact of Object.values(artifacts)) closeSync(artifact.fd);
  }
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  if (args.length === 1 && args[0] === "--help") {
    console.log(usage);
  } else {
    try {
      console.log(stageNativeArtifacts(args));
    } catch (error) {
      console.error(`[stage-native-artifacts] ${error.message}\n${usage}`);
      process.exitCode = 1;
    }
  }
}
