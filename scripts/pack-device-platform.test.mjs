import assert from "node:assert/strict";
import childProcess from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, renameSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";
import { test } from "node:test";
import { stageNativeArtifacts } from "./stage-native-artifacts.mjs";
import { packDevicePlatform } from "./pack-device-platform.mjs";
import { cargoVersionReply, isCargoVersionProbe } from "./with-cargo.mjs";

const protocol = JSON.parse(readFileSync(new URL("../packages/device-protocol/contracts/manifest.json", import.meta.url)));
const repoRoot = fileURLToPath(new URL("..", import.meta.url));
// Pairing is decided by the three versions alone (DV-26): they are all a package states for the protocol.
const pairing = { protocol_version: protocol.protocol_version, local_ipc_version: protocol.local_ipc_version,
  reverse_ipc_version: protocol.reverse_ipc_version };
const versionFields = ["protocol_version", "local_ipc_version", "reverse_ipc_version"];
// The digest fields a device_protocol used to carry: a staging manifest that states either is refused.
const digestFields = ["contract_digest", "local_frame_digest"];
const deviceVersion = "0.1.0";
const digest = (bytes) => createHash("sha256").update(bytes).digest("hex");

// Same Mach-O fixture shape the staging test uses: a thin arm64 macOS executable header.
function machO() {
  const bytes = Buffer.alloc(128);
  bytes.writeUInt32LE(0xfeedfacf, 0);
  bytes.writeUInt32LE(0x0100000c, 4);
  bytes.writeUInt32LE(2, 12);
  bytes.writeUInt32LE(2, 16);
  bytes.writeUInt32LE(48, 20);
  bytes.writeUInt32LE(0x32, 32);
  bytes.writeUInt32LE(24, 36);
  bytes.writeUInt32LE(1, 40);
  bytes.writeUInt32LE(0x80000028, 56);
  bytes.writeUInt32LE(24, 60);
  bytes.writeBigUInt64LE(80n, 64);
  bytes[bytes.length - 1] = 1;
  return bytes;
}

// A minimal PE32+ arm64 console executable with one executable section holding the entry point.
function pe() {
  const offset = 4096;
  const section = offset + 24 + 112;
  const data = section + 40;
  const bytes = Buffer.alloc(data + 1);
  bytes.write("MZ", 0);
  bytes.writeUInt32LE(offset, 0x3c);
  bytes.write("PE\0\0", offset);
  bytes.writeUInt16LE(0xaa64, offset + 4);
  bytes.writeUInt16LE(1, offset + 6);
  bytes.writeUInt16LE(112, offset + 20);
  bytes.writeUInt16LE(2, offset + 22);
  bytes.writeUInt16LE(0x20b, offset + 24);
  bytes.writeUInt32LE(0x1000, offset + 24 + 16);
  bytes.writeUInt16LE(3, offset + 24 + 68);
  bytes.write(".text", section);
  bytes.writeUInt32LE(2, section + 8);
  bytes.writeUInt32LE(0x1000, section + 12);
  bytes.writeUInt32LE(1, section + 16);
  bytes.writeUInt32LE(data, section + 20);
  bytes.writeUInt32LE(0x60000020, section + 36);
  bytes[data] = 1;
  return bytes;
}

// A minimal ELF64 arm64 PIE whose entry point lies inside its single PT_LOAD+PF_X segment.
function elf() {
  const bytes = Buffer.alloc(128);
  bytes.set([0x7f, 0x45, 0x4c, 0x46, 2, 1, 1, 0]);
  bytes.writeUInt16LE(3, 16);
  bytes.writeUInt16LE(183, 18);
  bytes.writeUInt32LE(1, 20);
  bytes.writeBigUInt64LE(0x400078n, 24);
  bytes.writeBigUInt64LE(64n, 32);
  bytes.writeUInt16LE(64, 52);
  bytes.writeUInt16LE(56, 54);
  bytes.writeUInt16LE(1, 56);
  bytes.writeUInt32LE(1, 64);
  bytes.writeUInt32LE(5, 68);
  bytes.writeBigUInt64LE(0x400000n, 80);
  bytes.writeBigUInt64LE(0x400000n, 88);
  bytes.writeBigUInt64LE(128n, 96);
  bytes.writeBigUInt64LE(128n, 104);
  bytes.writeBigUInt64LE(4096n, 112);
  bytes[127] = 1;
  return bytes;
}

// One fixture per target: the executable bytes stage-native-artifacts.mjs accepts for it.
const fixtures = {
  "darwin/arm64": machO(), "win32/arm64": pe(), "linux/arm64": elf(),
};
const suffixFor = (platform) => platform === "win32" ? ".exe" : "";

// The CLI reads Cargo's versions only through the staging script; stand in for `cargo metadata`.
// Cargo is named with its `.exe` on Windows, exactly as the scripts resolve it.
const CARGO = process.platform === "win32" ? "cargo.exe" : "cargo";
function mockCargo(t) {
  const packages = [
    { id: "device", version: deviceVersion, targets: [{ kind: ["bin"], name: "anywhere-device" }] },
    { id: "engine", version: "0.1.0", targets: [{ kind: ["bin"], name: "anywhere-engine" }] },
  ];
  t.mock.method(childProcess, "spawnSync", (command, args) => {
    if (isCargoVersionProbe(args)) return { status: 0, stdout: cargoVersionReply(repoRoot) };
    assert.equal(command, CARGO);
    assert.deepEqual(args, ["metadata", "--no-deps", "--locked", "--offline", "--format-version=1"]);
    return { status: 0, stdout: JSON.stringify({ packages, workspace_members: ["device", "engine"] }) };
  });
}

/** Produce a real, verified staging directory with the staging script itself (Cargo mocked). */
function staged(t, [platform, arch] = ["darwin", "arm64"], { target } = {}) {
  const root = mkdtempSync(join(realpathSync(tmpdir()), "pack-device-platform test-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const engine = join(root, "engine");
  const device = join(root, "device");
  const stage = join(root, "stage");
  for (const directory of [engine, device, stage]) mkdirSync(directory);
  const bytes = fixtures[`${platform}/${arch}`];
  assert.ok(bytes, `no fixture for ${platform}/${arch}`);
  const suffix = suffixFor(platform);
  // The staging script insists on the execute bit on the source artifacts.
  for (const [directory, name] of [[engine, `anywhere-engine${suffix}`], [device, `anywhere-device${suffix}`]]) {
    writeFileSync(join(directory, name), bytes, { mode: 0o755 });
    chmodSync(join(directory, name), 0o755);
  }
  const cargoTarget = target ?? (platform === "darwin" ? "aarch64-apple-darwin" : platform === "linux" ? "aarch64-unknown-linux-gnu" : "aarch64-pc-windows-msvc");
  stageNativeArtifacts(["--engine-dir", engine, "--device-dir", device, "--staging-dir", stage, "--target", cargoTarget]);
  return { root, engine, device, stage, deviceBytes: bytes, platform, arch, name: `anywhere-device${suffix}` };
}

function npmCli() {
  // Provided by the npm lifecycle (`npm test`). A missing npm is a failure, never a skip.
  assert.ok(process.env.npm_execpath, "run through npm so npm_execpath points at the npm CLI");
  return process.env.npm_execpath;
}

/** Parse the POSIX tar headers of an npm tarball: mode and path of every member. npm packs gzip. */
function tarMembers(tarball) {
  const bytes = gunzipSync(readFileSync(tarball));
  const members = [];
  for (let offset = 0; offset + 512 <= bytes.length;) {
    const header = bytes.subarray(offset, offset + 512);
    if (header.every((byte) => byte === 0)) break;
    const name = header.subarray(0, 100).toString("utf8").replace(/\0.*$/u, "");
    const size = Number.parseInt(header.subarray(124, 136).toString("utf8").replace(/\0.*$/u, "").trim(), 8);
    const mode = Number.parseInt(header.subarray(100, 108).toString("utf8").replace(/\0.*$/u, "").trim(), 8);
    const type = String.fromCharCode(header[156]);
    members.push({ path: name, mode, size, type });
    offset += 512 + Math.ceil(size / 512) * 512;
  }
  return members;
}

// npm resolves its project root ("prefix") by walking up for the nearest package.json, no matter
// how HOME/cache/registry are isolated. Every npm invocation in this file therefore runs in a
// directory with no package.json above it, and we check npm's own answer before trusting it.
function outsideAnyProject(directory) {
  let current = realpathSync(directory);
  for (;;) {
    let present = false;
    try { lstatSync(join(current, "package.json")); present = true; } catch { /* absent */ }
    assert.equal(present, false, `a package.json is reachable upward at ${current}; npm would use it as the project root`);
    const parent = dirname(current);
    if (parent === current) return current;
    current = parent;
  }
}

function npmPrefix(npm, cwd, env) {
  const result = spawnSync(process.execPath, [npm, "prefix"], { cwd, encoding: "utf8", env });
  assert.equal(result.status, 0, `npm prefix failed: ${result.stderr}`);
  return realpathSync(result.stdout.trim());
}

test("packs only the Device into a platform package whose tarball keeps the execute bit", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const out = join(dirs.root, "pack");
  mkdirSync(out);

  const result = packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]);

  assert.deepEqual(
    { name: result.name, version: result.version, platform: result.platform, arch: result.arch, sha256: result.sha256, protocol: result.protocol },
    { name: "@anywhere-x/device-darwin-arm64", version: deviceVersion, platform: "darwin", arch: "arm64", sha256: digest(dirs.deviceBytes),
      protocol: pairing });

  // The package directory: nothing but the executable, its manifest and the package manifest.
  // npm names the tarball from the package name it was given: `@scope/name` becomes `scope-name`. The name is the
  // one asserted just above (and read from the package by the pack script), so a renamed package cannot leave a
  // stale file name behind here.
  const tarball = `${result.name.replace(/^@/, "").replace("/", "-")}-${deviceVersion}.tgz`;
  assert.deepEqual(readdirSync(out).sort(), [tarball, "bin", "manifest.json", "package.json"]);
  const executable = join(out, "bin", "anywhere-device");
  assert.deepEqual(readFileSync(executable), dirs.deviceBytes);
  if (process.platform !== "win32") assert.equal(lstatSync(executable).mode & 0o111, 0o111);

  const pkg = JSON.parse(readFileSync(join(out, "package.json"), "utf8"));
  assert.equal(pkg.name, "@anywhere-x/device-darwin-arm64");
  assert.equal(pkg.version, deviceVersion);
  assert.deepEqual(pkg.os, ["darwin"]);
  assert.deepEqual(pkg.cpu, ["arm64"]);
  // A public registry publishes a scoped package privately unless the package says otherwise, so the two
  // platform package scripts state the same publication facts. `directory` names the Node package the
  // executable belongs to, exactly as packages/device/package.json does.
  assert.equal(pkg.license, "MIT");
  assert.deepEqual(pkg.repository, { type: "git", url: "https://github.com/anywhere-x/anywhere-harness.git", directory: "packages/device" });
  assert.deepEqual(pkg.publishConfig, { access: "public" });
  // A platform package carries an executable only: no code, so nothing for an SDK to depend on.
  for (const field of ["dependencies", "optionalDependencies", "peerDependencies", "bin", "main", "exports"]) {
    assert.equal(field in pkg, false, `${field} must not be declared`);
  }
  // The staged manifest's Device subset is preserved verbatim, without the Engine entry.
  const stagedManifest = JSON.parse(readFileSync(join(dirs.stage, "manifest.json"), "utf8"));
  const packedManifest = JSON.parse(readFileSync(join(out, "manifest.json"), "utf8"));
  assert.deepEqual(packedManifest, { schema_version: 1, platform: "darwin", arch: "arm64", device: stagedManifest.device,
    device_protocol: stagedManifest.device_protocol });
  assert.equal("engine" in packedManifest, false);

  // What npm will actually publish: three members, and the executable arrives with its mode.
  assert.deepEqual(tarMembers(result.tarball).map(({ path, type }) => ({ path, type })), [
    { path: "package/bin/anywhere-device", type: "0" },
    { path: "package/manifest.json", type: "0" },
    { path: "package/package.json", type: "0" },
  ]);
  if (dirs.platform !== "win32" && process.platform !== "win32") assert.equal(tarMembers(result.tarball)[0].mode & 0o111, 0o111);
});

test("installs the real tarball into a standalone project outside any repository and keeps the executable", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  const { tarball } = packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]);

  // A standalone consumer project. It must not be able to resolve to a parent project.
  const project = join(dirs.root, "consumer");
  mkdirSync(project);
  writeFileSync(join(project, "package.json"), '{ "private": true }\n');
  const home = join(dirs.root, "home");
  const cache = join(dirs.root, "npm-cache");
  const tmp = join(dirs.root, "tmp");
  for (const directory of [home, cache, tmp]) mkdirSync(directory);
  outsideAnyProject(join(project, ".."));
  const env = { HOME: home, PATH: process.env.PATH, TMPDIR: tmp, LANG: "C.UTF-8", npm_config_cache: cache,
    npm_config_update_notifier: "false", npm_config_registry: "http://127.0.0.1:9/", NO_PROXY: "127.0.0.1,localhost,::1", CI: "true" };
  const npm = npmCli();
  assert.equal(npmPrefix(npm, project, env), realpathSync(project));

  const installed = spawnSync(process.execPath, [npm, "install", "--force", "--ignore-scripts", "--no-audit", "--no-fund", "--loglevel=error", tarball],
    { cwd: project, encoding: "utf8", env, maxBuffer: 16 * 1024 * 1024 });
  assert.equal(installed.status, 0, installed.stderr);

  const bin = join(project, "node_modules", "@anywhere-x", "device-darwin-arm64", "bin", "anywhere-device");
  const stat = lstatSync(bin);
  assert.equal(stat.isFile(), true);
  assert.equal(stat.isSymbolicLink(), false);
  if (process.platform !== "win32") assert.equal(stat.mode & 0o111, 0o111);
  assert.equal(digest(readFileSync(bin)), digest(dirs.deviceBytes));
  const manifest = JSON.parse(readFileSync(join(project, "node_modules", "@anywhere-x", "device-darwin-arm64", "manifest.json"), "utf8"));
  assert.equal(manifest.device.sha256, digest(dirs.deviceBytes));
  // The consumer's own manifest recorded exactly this tarball (npm stores a file: spec relative to
  // the project); nothing else was pulled in.
  const consumer = JSON.parse(readFileSync(join(project, "package.json"), "utf8"));
  assert.deepEqual(Object.keys(consumer.dependencies ?? {}), ["@anywhere-x/device-darwin-arm64"]);
  const spec = consumer.dependencies["@anywhere-x/device-darwin-arm64"];
  assert.match(spec, /^file:/u);
  assert.equal(realpathSync(resolve(project, spec.slice("file:".length))), realpathSync(tarball));
  // Only this package was installed: apart from npm's own hidden lockfile, node_modules holds @anywhere-x alone.
  assert.deepEqual(readdirSync(join(project, "node_modules")).filter((entry) => entry !== ".package-lock.json").sort(), ["@anywhere-x"]);
  assert.deepEqual(readdirSync(join(project, "node_modules", "@anywhere-x")), ["device-darwin-arm64"]);
});

test("rejects a staged executable that no longer matches the manifest SHA-256", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const executable = join(dirs.stage, "bin", "anywhere-device");
  const tampered = Buffer.from(dirs.deviceBytes);
  tampered[tampered.length - 2] ^= 0xff;
  writeFileSync(executable, tampered);
  chmodSync(executable, 0o755);
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), /does not match the manifest SHA-256/);
  assert.deepEqual(readdirSync(out), []);
});

test("packages the executable as 0755 whatever mode the staged file has", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  // A build root running as root produces 0711: the owner may read and run it, everyone else only run it.
  // npm keeps a tarball member's mode on install, and on Linux execve() needs read permission, so a
  // non-owner could not start the Device. The package states the mode itself instead of inheriting it.
  chmodSync(join(dirs.stage, "bin", "anywhere-device"), 0o711);
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  const { tarball } = packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]);
  if (process.platform !== "win32") assert.equal(lstatSync(join(out, "bin", "anywhere-device")).mode & 0o777, 0o755);
  const member = tarMembers(tarball).find(({ path }) => path === "package/bin/anywhere-device");
  // A Windows host states no mode: npm records the tarball entry from an NTFS file, and the script's own
  // check of the entry is made off Windows too.
  if (process.platform !== "win32") assert.equal(member.mode & 0o777, 0o755);
});

test("rejects a staging manifest whose device_protocol carries a digest, and writes nothing", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const manifestPath = join(dirs.stage, "manifest.json");
  const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
  for (const key of digestFields) {
    // Both versions stay the live ones: the digest's presence alone is what the package must not state.
    writeFileSync(manifestPath, JSON.stringify({ ...manifest, device_protocol: { ...manifest.device_protocol, [key]: "0".repeat(64) } }, null, 2));
    const out = join(dirs.root, `pack-${key}`);
    mkdirSync(out);
    const expected = new RegExp(`staging manifest device_protocol carries ${key}; pairing is by version and a package states no digest`);
    assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), expected, key);
    assert.deepEqual(readdirSync(out), [], key);
  }
});

for (const field of versionFields) {
  test(`rejects a staging manifest whose ${field} differs from the repository's device-protocol contract, and writes nothing`, (t) => {
    mockCargo(t);
    const dirs = staged(t);
    const manifestPath = join(dirs.stage, "manifest.json");
    const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
    // Only this one version differs, so the test isolates the comparison against the repository's contract.
    manifest.device_protocol[field] = protocol[field] + 1;
    writeFileSync(manifestPath, JSON.stringify(manifest, null, 2));
    const out = join(dirs.root, "pack");
    mkdirSync(out);
    assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]),
      /protocol does not match the repository's device-protocol contract/, field);
    assert.deepEqual(readdirSync(out), [], field);
  });
}

test("rejects a staged executable without its execute bit and a non-empty output directory", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  // The execute bit is a POSIX requirement; Windows carries no such bit and that check does not apply there.
  if (process.platform !== "win32") {
    chmodSync(join(dirs.stage, "bin", "anywhere-device"), 0o644);
    assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), /execute permission/);
    assert.deepEqual(readdirSync(out), []);
    chmodSync(join(dirs.stage, "bin", "anywhere-device"), 0o755);
  }
  writeFileSync(join(out, "occupied"), "");
  assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), /--out-dir must be empty/);
  assert.deepEqual(readdirSync(out), ["occupied"]);
});

test("refuses an input that is not a staging directory and never runs npm", (t) => {
  const root = mkdtempSync(join(realpathSync(tmpdir()), "pack-device-platform test-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const notStaged = join(root, "not-staged");
  mkdirSync(notStaged);
  writeFileSync(join(notStaged, "manifest.json"), JSON.stringify({ schema_version: 1, platform: "darwin", arch: "arm64" }));
  const out = join(root, "pack");
  mkdirSync(out);
  let ran = 0;
  t.mock.method(childProcess, "spawnSync", (_command, args) => { if (isCargoVersionProbe(args)) return { status: 0, stdout: cargoVersionReply(repoRoot) }; ran += 1; return { status: 0, stdout: "[]" }; });
  assert.throws(() => packDevicePlatform(["--staging-dir", notStaged, "--out-dir", out]), /must carry the Device at bin\/anywhere-device/);
  assert.throws(() => packDevicePlatform(["--staging-dir", join(root, "absent"), "--out-dir", out]), /must be a directory/);
  assert.equal(ran, 0);
  assert.deepEqual(readdirSync(out), []);
});

// ---- the target is proven by the executable, the manifest is untrusted input, the tarball is exactly the package ----

for (const [platform, arch, name] of [
  ["darwin", "arm64", "anywhere-device"],
  ["linux", "arm64", "anywhere-device"],
  ["win32", "arm64", "anywhere-device.exe"],
]) {
  test(`names the executable after the platform for ${platform}/${arch}: bin/${name}`, (t) => {
    mockCargo(t);
    const dirs = staged(t, [platform, arch]);
    const out = join(dirs.root, "pack");
    mkdirSync(out);
    const result = packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]);
    assert.equal(result.name, `@anywhere-x/device-${platform}-${arch}`);
    assert.deepEqual(readdirSync(join(out, "bin")), [name]);
    const pkg = JSON.parse(readFileSync(join(out, "package.json"), "utf8"));
    assert.deepEqual([pkg.os, pkg.cpu], [[platform], [arch]]);
    const manifest = JSON.parse(readFileSync(join(out, "manifest.json"), "utf8"));
    assert.equal(manifest.device.path, `bin/${name}`);
    // Exactly three regular files, and the executable is the one named for this platform.
    assert.deepEqual(tarMembers(result.tarball).map((member) => member.path).sort(),
      [`package/bin/${name}`, "package/manifest.json", "package/package.json"].sort());
    assert.deepEqual(tarMembers(result.tarball).map((member) => member.type), ["0", "0", "0"]);
    if (platform !== "win32" && process.platform !== "win32") {
      const entry = tarMembers(result.tarball).find((member) => member.path === `package/bin/${name}`);
      assert.equal(entry.mode & 0o111, 0o111);
    }
  });
}

test("rejects a staging manifest whose platform does not match the executable's own header", (t) => {
  mockCargo(t);
  // A genuine darwin/arm64 staging directory, then a manifest that claims it is linux/arm64.
  const dirs = staged(t, ["darwin", "arm64"]);
  const manifestPath = join(dirs.stage, "manifest.json");
  const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
  writeFileSync(manifestPath, JSON.stringify({ ...manifest, platform: "linux", arch: "arm64" }, null, 2));
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]),
    /executable header declares darwin\/arm64, expected linux\/arm64/);
  assert.deepEqual(readdirSync(out), []);
});

test("rejects a win32 manifest that points at an executable without the .exe suffix, and a target stage cannot produce", (t) => {
  mockCargo(t);
  const dirs = staged(t, ["win32", "arm64"]);
  const manifestPath = join(dirs.stage, "manifest.json");
  const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
  writeFileSync(manifestPath, JSON.stringify({ ...manifest, device: { ...manifest.device, path: "bin/anywhere-device" } }, null, 2));
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]),
    /must carry the Device at bin\/anywhere-device\.exe/);
  // Freebsd/arm64 is not a target stage-native-artifacts.mjs produces.
  writeFileSync(manifestPath, JSON.stringify({ ...manifest, platform: "freebsd" }, null, 2));
  assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]),
    /Unsupported staging target "freebsd"\/"arm64"/);
  assert.deepEqual(readdirSync(out), []);
});

test("reads the staging manifest as a bounded regular file and refuses a symlink or an oversized manifest", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const manifestPath = join(dirs.stage, "manifest.json");
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  // Symlinked manifest: the link target is a perfectly valid manifest, the link itself is the problem.
  const elsewhere = join(dirs.root, "elsewhere.json");
  renameSync(manifestPath, elsewhere);
  symlinkSync(elsewhere, manifestPath);
  assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), /staging manifest must be a regular file/);
  assert.deepEqual(readdirSync(out), []);
  // Oversized manifest: over the bound before anything is parsed.
  rmSync(manifestPath);
  writeFileSync(manifestPath, `${" ".repeat(8192)}{"schema_version":1}`);
  assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), /staging manifest is too large/);
  assert.deepEqual(readdirSync(out), []);
});

test("refuses to ship when the package directory holds anything beyond the executable and the two manifests", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  // Simulate a stray entry reaching --out-dir between the emptiness check and `npm pack`.
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  const realPack = packDevicePlatform;
  // Pre-create the stray file through the same path the CLI uses for its own output: an existing
  // `bin` directory with a second member is the realistic shape (npm would pack it under bin/).
  mkdirSync(join(out, "bin"));
  writeFileSync(join(out, "bin", "anywhere-device"), dirs.deviceBytes, { mode: 0o755 });
  writeFileSync(join(out, "bin", "stray.txt"), "not part of the package");
  // The emptiness check rejects this before any packaging; the CLI never packs a directory it did not fill.
  assert.throws(() => realPack(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), /--out-dir must be empty/);
  assert.deepEqual(readdirSync(join(out, "bin")).sort(), ["anywhere-device", "stray.txt"]);
});

test("checks the tarball inventory itself: an npm result with an extra or a missing member is refused", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  // A real run first leaves the three package files on disk, so their sizes are known.
  const truth = join(dirs.root, "truth");
  mkdirSync(truth);
  packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", truth, "--npm", npmCli()]);
  const member = (path, mode) => ({ path, size: lstatSync(join(truth, path)).size, mode });
  const complete = [member("bin/anywhere-device", 0o755), member("manifest.json", 0o644), member("package.json", 0o644)];

  // A stand-in npm CLI: the CLI under test runs `node <npm> pack --json ...` and reads stdout, so a
  // small script that prints one forged pack result exercises the real child-process path. Only the
  // member list varies; identity and sizes are truthful.
  function forgedNpm(files) {
    const path = join(dirs.root, `forged-npm-${files.map((file) => file.path).join("_").replace(/[^a-z.]/gu, "-")}.mjs`);
    writeFileSync(path, `process.stdout.write(${JSON.stringify(JSON.stringify([{
      name: "@anywhere-x/device-darwin-arm64", version: deviceVersion, filename: "forged.tgz", files,
    }]))});\n`);
    return path;
  }
  const refused = /npm pack inventory must be exactly bin\/anywhere-device, manifest\.json, package\.json; got /;
  for (const [label, files, marker] of [
    ["an extra member", [...complete, { path: "stray.txt", size: 1, mode: 0o644 }], "stray"],
    ["a missing member", complete.slice(1), "manifest"],
    // The real executable reported under the other platform's name: same bytes, wrong member path.
    ["a renamed executable", [{ ...complete[0], path: "bin/anywhere-device.exe" }, complete[1], complete[2]], "anywhere-device\\.exe"],
  ]) {
    const out = join(dirs.root, `refused-${label.replace(/\s+/gu, "-")}`);
    mkdirSync(out);
    assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", forgedNpm(files)]),
      new RegExp(`${refused.source}.*${marker}`), label);
    // A refused tarball leaves no half-package behind: the output directory is empty again.
    assert.deepEqual(readdirSync(out), [], label);
  }
  // The truthful list is accepted by the inventory check and then fails later on the absent tarball,
  // which proves the forged stand-in really reached the CLI's inventory comparison.
  const accepted = join(dirs.root, "accepted-list");
  mkdirSync(accepted);
  assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", accepted, "--npm", forgedNpm(complete)]),
    /tarball must be a regular file|tarball is missing/);
});

// ---- pairing is decided by the three versions alone (DV-26) ---------------------------------
// A package states the three versions for the protocol, nothing else. A staged manifest that
// cannot state every version is refused: the package must state the same three versions as the
// repository's contract. This proves the manifest contract only. No Mach-O/ELF/PE header
// carries a protocol version, so a binary built for another version cannot be told apart from
// bytes — only by the manifest it shipped with. (A staged manifest that states another version,
// or carries a digest, is refused by the tests above.)

for (const [label, edit, expected] of [
  ["only two of the three versions", (p) => { delete p.local_ipc_version; },
    /device_protocol is missing local_ipc_version; it must state the same three versions/],
  ["no reverse host IPC version", (p) => { delete p.reverse_ipc_version; },
    /device_protocol is missing reverse_ipc_version; it must state the same three versions/],
  ["no version at all", (p) => { for (const key of versionFields) delete p[key]; }, /device_protocol is missing protocol_version/],
]) {
  test(`refuses a staging manifest that states ${label}`, (t) => {
    mockCargo(t);
    const dirs = staged(t);
    const manifestPath = join(dirs.stage, "manifest.json");
    const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
    edit(manifest.device_protocol);
    writeFileSync(manifestPath, JSON.stringify(manifest, null, 2));
    const out = join(dirs.root, "pack");
    mkdirSync(out);
    assert.throws(() => packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), expected);
    assert.deepEqual(readdirSync(out), []);
  });
}

test("writes the two protocol versions, and no digest, into the package manifest", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  packDevicePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]);
  const packed = JSON.parse(readFileSync(join(out, "manifest.json"), "utf8"));
  assert.deepEqual(packed.device_protocol, pairing);
  // Stated key by key: a package names exactly the three versions, and names no digest field.
  assert.deepEqual(Object.keys(packed.device_protocol).sort(), [...versionFields].sort());
  for (const key of digestFields) assert.equal(Object.hasOwn(packed.device_protocol, key), false, `${key} must not be written`);
});
