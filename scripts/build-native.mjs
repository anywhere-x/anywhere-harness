#!/usr/bin/env node
// Build the engine and the device for every platform a package is published for: six platforms,
// twelve binaries, from one entry.
//
// Why this exists. A Linux executable is linked against the glibc of whatever machine built it
// unless the toolchain is told otherwise. 0.2.0's x64 pair required GLIBC_2.34 and the arm64 pair
// 2.30 because they were built on a newer host, while the product's install script promises 2.28;
// a host on 2.32 installed the package and the new listener could not start. The method behind
// the 0.2.1 repair stayed on one machine and never entered the repository, so the next build on
// any other machine would have reproduced the incident. This entry is that method, in the repo.
//
// How Linux is built. `zig cc -target <triple>-linux-gnu.<floor>` makes zig provide both the C
// compiler and the linker for that target, with its own glibc headers and stubs at exactly the
// floor, so the binary never sees the build host's glibc. Two different lookups must reach the
// same wrapper or the binary is linked twice by two different linkers: CC_<triple> is what the cc
// crate reads to compile C (ring, libsqlite3-sys, sqlite-wasm-rs; the workspace has no build.rs),
// and CARGO_TARGET_<triple>_LINKER is what rustc reads for its own final link. Without the second,
// rustc falls back to `cc` on PATH — the build host's linker — which is the 0.2.0 incident. The
// cc crate hands over the Rust triple (`x86_64-unknown-linux-gnu`), a spelling zig refuses, and
// rustc passes no --target at all on the final link, so the wrapper drops the former and always
// supplies the zig spelling with the floor.
//
// How darwin and win32 are built. Each on its own host with that host's native toolchain: the
// native target builds as is, the other architecture of the same OS with --target. No zig.
//
// The staging script's glibc guard (RT-11, scripts/stage-native-artifacts.mjs) is the authority
// on whether a Linux result is acceptable; this entry builds and reports.
//
// Usage: node scripts/build-native.mjs --out-dir <empty-dir> [--target <triple>]...
//                                   [--zig <zig-executable>] [--zig-cache <dir>] [--target-dir <dir>]
//        npm run build:native -- --out-dir <dir>
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { systemTool } from "./host-tools.mjs";
import { resolveCargo } from "./with-cargo.mjs";

const root = resolve(import.meta.dirname, "..");
const workspace = join(root, "packages", "engine");
const usage = "Usage: node scripts/build-native.mjs --out-dir <empty-dir> [--target <triple>]... [--zig <zig-executable>] [--zig-cache <dir>] [--target-dir <dir>]";

// The glibc floor the product's install script promises. One number, stated once: the staging
// guard reads the result and refuses above it, so a change here is checked by that guard and not
// by trust. Keep it equal to GLIBC_FLOOR in stage-native-artifacts.mjs.
export const GLIBC_FLOOR = "2.28";

/**
 * Every target a platform package is published for, by Cargo triple, with the npm platform and
 * architecture the staging script derives from the binary. `zig` marks the Linux targets, which
 * are cross-built through a zig wrapper; the others build with the host's own toolchain.
 */
export const TARGETS = Object.freeze({
  "aarch64-apple-darwin": Object.freeze({ platform: "darwin", arch: "arm64", host: "darwin-arm64" }),
  "x86_64-apple-darwin": Object.freeze({ platform: "darwin", arch: "x64", host: "darwin-arm64" }),
  "x86_64-unknown-linux-gnu": Object.freeze({ platform: "linux", arch: "x64", host: "linux-x64", zig: "x86_64-linux-gnu", cc: "x86_64_unknown_linux_gnu" }),
  "aarch64-unknown-linux-gnu": Object.freeze({ platform: "linux", arch: "arm64", host: "linux-x64", zig: "aarch64-linux-gnu", cc: "aarch64_unknown_linux_gnu" }),
  "x86_64-pc-windows-msvc": Object.freeze({ platform: "win32", arch: "x64", host: "win32-x64" }),
  "aarch64-pc-windows-msvc": Object.freeze({ platform: "win32", arch: "arm64", host: "win32-x64" }),
});

/** The targets built on the host this process runs on, in a fixed order. Empty on an unsupported host. */
export function hostTargets(key = hostKey()) {
  return Object.keys(TARGETS).filter((triple) => TARGETS[triple].host === key);
}

const BINARIES = Object.freeze([
  Object.freeze({ role: "engine", crate: "anywhere-engine-server", bin: "anywhere-engine" }),
  Object.freeze({ role: "device", crate: "anywhere-device-executor", bin: "anywhere-device" }),
]);

// The zig version this entry is verified against. A different zig may lay out glibc differently.
export const ZIG_VERSION = "0.17.1";
// Every host a Linux target may be CROSS-BUILT on, by the key hostKey() mints. The zig installed is
// the one that runs on the build machine, whatever the target is: a Mac cross-building Linux needs
// the macOS zig, and that is the common development case. Only the Linux runners are exercised by
// the release pipeline; the darwin entries are what a developer's machine uses.
export const ZIG_RELEASES = Object.freeze({
  "linux-x64": Object.freeze({ url: "https://ziglang.org/download/0.17.1/zig-x86_64-linux-0.17.1.tar.xz", archive: "tar.xz",
    sha256: "3581863e3cbcfd0fce0efc682ce7e9e93da96668a977791d356a26d2a7e9b17a" }),
  "linux-arm64": Object.freeze({ url: "https://ziglang.org/download/0.17.1/zig-aarch64-linux-0.17.1.tar.xz", archive: "tar.xz",
    sha256: "a1546d5646eb184437918d6635ca6b762a0e889eac09cef720ee7a1ed3fe7795" }),
  "darwin-arm64": Object.freeze({ url: "https://ziglang.org/download/0.17.1/zig-aarch64-macos-0.17.1.tar.xz", archive: "tar.xz",
    sha256: "75f1bc7a1e9852f17ec9a0c1895f767c4ec56d46bc8a834920eece1d0359dd8d" }),
  "darwin-x64": Object.freeze({ url: "https://ziglang.org/download/0.17.1/zig-x86_64-macos-0.17.1.tar.xz", archive: "tar.xz",
    sha256: "9af07b20319fbd0c92ee46ad23e81d6a782b1aaea2cfb8dcbff35f1d2c7ddbb7" }),
});

function requireCondition(condition, message) {
  if (!condition) throw new Error(message);
}

// How long the whole zig download may take, connect plus body. Ten minutes is far above a healthy
// 57 MB transfer on any runner and short enough that a dead socket is reported in the same job.
export const ZIG_DOWNLOAD_TIMEOUT_MS = 10 * 60 * 1000;

export function hostKey() {
  const cpu = process.arch === "arm64" ? "arm64" : process.arch === "x64" ? "x64" : process.arch;
  return `${process.platform}-${cpu}`;
}

/** The official zig tarball for this host, or null on a host this entry has no release for. */
export function zigReleaseFor(key = hostKey()) {
  return ZIG_RELEASES[key] ?? null;
}

/** The top-level directory inside an official zig archive: `zig-<host>-<version>`. */
function archiveDirectory(url) {
  return url.slice(url.lastIndexOf("/") + 1).replace(/\.tar\.xz$/u, "");
}

function run(command, args) {
  return spawnSync(command, args, { encoding: "utf8" });
}

function zigVersion(zig) {
  const result = run(zig, ["version"]);
  requireCondition(result.status === 0, `zig did not answer \`zig version\` (exit ${result.status ?? result.signal})`);
  return result.stdout.trim();
}

/**
 * Install the official zig for this host into `<cache>/zig-<version>-<host>`, verifying the
 * archive against the digest recorded in ZIG_RELEASES before anything is unpacked. A cache
 * directory that already holds a working zig of the right version is reused as is, so a warm
 * runner downloads nothing. The zig found on PATH is never used: "whichever zig this machine
 * happens to have" is how the build method drifted out of the repository in the first place.
 *
 * `fetch` is injectable for tests; the default is the global one. So is `versionOf`, the way a
 * zig is asked for its version: Windows cannot run the `#!/bin/sh` stand-in a test writes, so the
 * test answers for it there, and the cache decision is still exercised on every host.
 */
export async function installZig({ cache = join(tmpdir(), "anywhere-zig"), key = hostKey(), fetch: fetchImpl = fetch, timeoutMs = ZIG_DOWNLOAD_TIMEOUT_MS, versionOf = zigVersion } = {}) {
  const release = zigReleaseFor(key);
  requireCondition(release, `no zig ${ZIG_VERSION} release is recorded for host ${key}; add it to ZIG_RELEASES`);
  const directory = join(cache, `zig-${ZIG_VERSION}-${key}`);
  const zig = join(directory, archiveDirectory(release.url), process.platform === "win32" ? "zig.exe" : "zig");
  if (existsSync(zig) && versionOf(zig) === ZIG_VERSION) return { zig, release, cached: true };
  // A stalled connection must fail, not wait forever: a 57 MB download through a proxy was seen to
  // hang with the socket established and no bytes flowing, and a fetch without a deadline never
  // returns from it. The budget is generous for a slow link and finite for a dead one.
  const response = await fetchImpl(release.url, { signal: AbortSignal.timeout(timeoutMs) });
  requireCondition(response.ok, `downloading zig from ${release.url} answered ${response.status}`);
  const bytes = Buffer.from(await response.arrayBuffer());
  const digest = createHash("sha256").update(bytes).digest("hex");
  // Verified before a byte is unpacked: a tampered or truncated archive stops here.
  requireCondition(digest === release.sha256,
    `zig archive from ${release.url} has sha256 ${digest}, expected ${release.sha256}`);
  rmSync(directory, { recursive: true, force: true });
  mkdirSync(directory, { recursive: true });
  const staging = mkdtempSync(join(cache, ".zig-unpack-"));
  try {
    const archive = join(staging, `archive.${release.archive}`);
    writeFileSync(archive, bytes);
    // `tar -xJf` is on every host this pipeline runs on (Windows' own tar, never Git Bash's GNU one:
    // it reads the drive letter of an archive path as a remote host); the archive's single top-level
    // directory is moved into place under a stable name so the path never carries the host.
    const extracted = run(systemTool("tar"), ["-xJf", archive, "-C", staging]);
    requireCondition(extracted.status === 0, `unpacking the zig archive failed (exit ${extracted.status ?? extracted.signal})`);
    const from = join(staging, archiveDirectory(release.url));
    requireCondition(existsSync(join(from, process.platform === "win32" ? "zig.exe" : "zig")), "zig archive did not contain the zig executable");
    renameSync(from, join(directory, archiveDirectory(release.url)));
  } finally {
    rmSync(staging, { recursive: true, force: true });
  }
  requireCondition(versionOf(zig) === ZIG_VERSION, `the installed zig reports ${versionOf(zig)}, expected ${ZIG_VERSION}`);
  return { zig, release, cached: false };
}

/** Write a shell script that runs `zig cc` for one target with the floor, translating the Rust triple. */
function writeCcWrapper(directory, zig, target) {
  const { zig: zigTriple, cc } = TARGETS[target];
  const path = join(directory, `zig-cc-${cc}`);
  // Every argument is passed through unchanged except --target=<Rust triple>, which is dropped:
  // the zig spelling with the floor is always supplied below. A --target in any other spelling is
  // refused rather than silently overridden, so a wrong build fails here and not at the guard.
  const script = [
    "#!/bin/sh",
    "# Generated by scripts/build-native.mjs. zig as C compiler and linker for one target.",
    "# The cc crate hands over the Rust triple; zig spells the target differently and wants the floor.",
    "kept=",
    'for a in "$@"; do',
    `  case "$a" in`,
    `    --target=${target}) ;;`,
    '    --target=*) echo "zig-cc wrapper: unsupported target: $a" >&2; exit 1 ;;',
    '    *) kept="$kept \\"$a\\"" ;;',
    "  esac",
    "done",
    `eval "set -- $kept"`,
    `exec "${zig}" cc -target ${zigTriple}.${GLIBC_FLOOR} "$@"`,
    "",
  ].join("\n");
  writeFileSync(path, script, { mode: 0o755 });
  return path;
}

function writeArWrapper(directory, zig) {
  const path = join(directory, "zig-ar");
  writeFileSync(path, `#!/bin/sh\nexec "${zig}" ar "$@"\n`, { mode: 0o755 });
  return path;
}

/** The three untracked build inputs the engine embeds; a clean checkout has to grow them first. */
function embeddedInputs() {
  const admin = join(root, "packages", "admin-console", "dist");
  return ["index.html", "admin.js", "admin.css"].map((name) => join(admin, name));
}

function requireEmbeddedInputs() {
  const missing = embeddedInputs().filter((path) => !existsSync(path));
  requireCondition(missing.length === 0,
    `the engine embeds assets a clean checkout does not have yet: ${missing.map((p) => p.slice(root.length + 1)).join(", ")}; run \`npm run build:admin\` first`);
}

/** Build one binary for one target and return the path cargo reported. */
function buildOne(cargo, cargoEnv, toolchain, target, { crate, bin }, targetDir) {
  const env = {
    ...cargoEnv,
    CARGO_TARGET_DIR: targetDir,
    RUSTUP_AUTO_INSTALL: "0",
  };
  if (toolchain) {
    // Linux, through zig. Two different lookups must reach the same wrapper or the binary is
    // linked twice by two different linkers. CC_<triple> is what the cc crate reads to compile C
    // (ring, libsqlite3-sys, sqlite-wasm-rs). CARGO_TARGET_<triple>_LINKER is what rustc reads
    // for its own final link; without it rustc falls back to `cc` on PATH — the build host's
    // linker, which links against the host's glibc and is exactly the 0.2.0 incident. Per-target
    // names win over the generic ones, so no other target picks this wrapper up.
    const { cc, ar } = toolchain;
    Object.assign(env, {
      CC: cc, AR: ar,
      [`CC_${TARGETS[target].cc}`]: cc,
      [`AR_${TARGETS[target].cc}`]: ar,
      [`CARGO_TARGET_${target.replaceAll("-", "_").toUpperCase()}_LINKER`]: cc,
    });
  }
  // darwin and win32 build with the host's toolchain and need none of the above: the native
  // target links as is, the other architecture of the same OS through --target, and in both
  // cases the C compiler and the linker are the ones the host's Rust install already names.
  const result = spawnSync(cargo, ["build", "--release", "--locked", "--offline", "--target", target,
    "-p", crate, "--bin", bin, "--message-format=json-render-diagnostics"], {
    cwd: workspace, env, encoding: "utf8", maxBuffer: 16 * 1024 * 1024, stdio: ["ignore", "pipe", "inherit"],
  });
  let executable;
  for (const line of (result.stdout ?? "").split("\n")) {
    if (!line.trim()) continue;
    let event;
    try { event = JSON.parse(line); } catch { continue; }
    if (event.reason === "compiler-message" && event.message?.rendered) process.stderr.write(event.message.rendered);
    if (event.reason === "compiler-artifact" && event.target?.name === bin && event.target?.kind?.includes("bin")) executable = event.executable;
  }
  requireCondition(result.status === 0 && typeof executable === "string",
    `cargo build for ${bin} (${target}) failed (exit ${result.status ?? result.signal})`);
  return executable;
}

/** `<out>/<target>/<name>`: one directory per target, so a second target never overwrites the first. */
function copyOut(executable, out, target, name) {
  const directory = join(out, target);
  mkdirSync(directory, { recursive: true });
  // A Windows binary keeps the `.exe` cargo gave it; the staging script names it by platform.
  const destination = join(directory, TARGETS[target].platform === "win32" ? `${name}.exe` : name);
  writeFileSync(destination, readFileSync(executable), { mode: 0o755 });
  chmodSync(destination, 0o755);
  return destination;
}

/**
 * Build every requested target into `out/<target>/`, two binaries per target, and return what
 * was built. Linux targets are cross-built through zig (installed by digest unless --zig names
 * one); darwin and win32 with this host's toolchain, and so only on their own host. Nothing is
 * staged, packed or published here.
 */
export async function buildNative({ out, targets = hostTargets(), zig: given, zigCache, targetDir = join(tmpdir(), "anywhere-build-native") }) {
  requireCondition(targets.length > 0, `no target builds on host ${hostKey()}; this entry builds Linux on any host and darwin or win32 only on their own`);
  requireCondition(targets.every((t) => Object.hasOwn(TARGETS, t)),
    `--target must be one of ${Object.keys(TARGETS).join(", ")}`);
  const linux = targets.filter((t) => TARGETS[t].zig);
  const native = targets.filter((t) => !TARGETS[t].zig);
  // A darwin or win32 target builds only on that OS: the host's toolchain is what links it.
  for (const triple of native) {
    requireCondition(process.platform === TARGETS[triple].platform,
      `${triple} builds only on ${TARGETS[triple].platform}, and this is ${process.platform}`);
  }
  requireEmbeddedInputs();
  mkdirSync(out, { recursive: true });
  requireCondition(readdirSync(out).length === 0, "--out-dir must be empty");
  const found = resolveCargo(root, { ...process.env, RUSTUP_AUTO_INSTALL: "0" });
  requireCondition(found, "cargo was not found: install the Rust toolchain CONTRIBUTING.md describes, or run `npm run doctor`");
  // zig only when a Linux target is asked for.
  let zig = given;
  if (linux.length > 0 && !zig) zig = (await installZig({ cache: zigCache })).zig;
  if (zig) requireCondition(existsSync(zig), "--zig must name the zig executable");
  const wrappers = linux.length > 0 ? mkdtempSync(join(tmpdir(), "anywhere-build-native-wrappers-")) : null;
  try {
    const built = [];
    for (const target of targets) {
      const toolchain = TARGETS[target].zig ? { cc: writeCcWrapper(wrappers, zig, target), ar: writeArWrapper(wrappers, zig) } : null;
      for (const binary of BINARIES) {
        const executable = buildOne(found.cargo, found.env, toolchain, target, binary, targetDir);
        const { platform, arch } = TARGETS[target];
        built.push({ role: binary.role, target, platform, arch, path: copyOut(executable, out, target, binary.bin), directory: join(out, target) });
      }
    }
    return built;
  } finally {
    if (wrappers) rmSync(wrappers, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  if (args.length === 1 && args[0] === "--help") {
    console.log(usage);
  } else {
    try {
      const { values } = parseArgs({ args, options: {
        zig: { type: "string" }, "out-dir": { type: "string" }, target: { type: "string", multiple: true },
        "zig-cache": { type: "string" }, "target-dir": { type: "string" },
      } });
      const out = resolve(values["out-dir"] ?? "");
      const built = await buildNative({ out, targets: values.target, zig: values.zig,
        zigCache: values["zig-cache"] ? resolve(values["zig-cache"]) : undefined,
        // Where Cargo keeps its build artefacts: a directory a workflow restores and saves is what makes a
        // second build of the same lock file start from the crates that did not change.
        targetDir: values["target-dir"] ? resolve(values["target-dir"]) : undefined });
      for (const item of built) console.log(`${item.role}  ${item.platform}-${item.arch}  ${item.target}  ${item.path}`);
    } catch (error) {
      console.error(`[build-native] ${error.message}\n${usage}`);
      process.exitCode = 1;
    }
  }
}
