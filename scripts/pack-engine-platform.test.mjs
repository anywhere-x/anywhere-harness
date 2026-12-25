import assert from "node:assert/strict";
import childProcess from "node:child_process";
import { createHash } from "node:crypto";
import { spawnSync } from "node:child_process";
import { chmodSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, renameSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { stageNativeArtifacts } from "./stage-native-artifacts.mjs";
import { packEnginePlatform } from "./pack-engine-platform.mjs";

// The npm version the launcher declares is the version every platform package must carry.
const npmVersion = JSON.parse(readFileSync(new URL("../packages/engine-runtime/package.json", import.meta.url))).version;
const digest = (bytes) => createHash("sha256").update(bytes).digest("hex");

// Same Mach-O fixture shape the staging test uses: a thin arm64 macOS executable header.
function machO(cpu = 0x0100000c) {
  const bytes = Buffer.alloc(128);
  bytes.writeUInt32LE(0xfeedfacf, 0);
  bytes.writeUInt32LE(cpu, 4);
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

// A minimal PE32+ console executable with one executable section holding the entry point.
function pe(machine) {
  const offset = 4096;
  const section = offset + 24 + 112;
  const data = section + 40;
  const bytes = Buffer.alloc(data + 1);
  bytes.write("MZ", 0);
  bytes.writeUInt32LE(offset, 0x3c);
  bytes.write("PE\0\0", offset);
  bytes.writeUInt16LE(machine, offset + 4);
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

// A minimal ELF64 PIE whose entry point lies inside its single PT_LOAD+PF_X segment.
function elf(machine) {
  const bytes = Buffer.alloc(128);
  bytes.set([0x7f, 0x45, 0x4c, 0x46, 2, 1, 1, 0]);
  bytes.writeUInt16LE(3, 16);
  bytes.writeUInt16LE(machine, 18);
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
  "darwin/arm64": machO(), "darwin/x64": machO(0x01000007),
  "win32/arm64": pe(0xaa64), "win32/x64": pe(0x8664),
  "linux/arm64": elf(183), "linux/x64": elf(62),
};
const triples = {
  "darwin/arm64": "aarch64-apple-darwin", "darwin/x64": "x86_64-apple-darwin",
  "win32/arm64": "aarch64-pc-windows-msvc", "win32/x64": "x86_64-pc-windows-msvc",
  "linux/arm64": "aarch64-unknown-linux-gnu", "linux/x64": "x86_64-unknown-linux-gnu",
};
const suffixFor = (platform) => platform === "win32" ? ".exe" : "";

// The CLI reads Cargo's versions only through the staging script; stand in for `cargo metadata`.
function mockCargo(t) {
  const packages = [
    { id: "device", version: npmVersion, targets: [{ kind: ["bin"], name: "anywhere-device" }] },
    { id: "engine", version: npmVersion, targets: [{ kind: ["bin"], name: "anywhere-engine" }] },
  ];
  t.mock.method(childProcess, "spawnSync", (command, args) => {
    assert.equal(command, "cargo");
    assert.deepEqual(args, ["metadata", "--no-deps", "--locked", "--offline", "--format-version=1"]);
    return { status: 0, stdout: JSON.stringify({ packages, workspace_members: ["device", "engine"] }) };
  });
}

/**
 * Produce a real, verified staging directory with the staging script itself (Cargo mocked).
 * `engineVersion` lets a test stage a crate version that differs from the npm version.
 */
function staged(t, [platform, arch] = ["darwin", "arm64"], { engineVersion } = {}) {
  const root = mkdtempSync(join(realpathSync(tmpdir()), "pack-engine-platform test-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const engine = join(root, "engine");
  const deviceDir = join(root, "device");
  const stage = join(root, "stage");
  for (const directory of [engine, deviceDir, stage]) mkdirSync(directory);
  const bytes = fixtures[`${platform}/${arch}`];
  assert.ok(bytes, `no fixture for ${platform}/${arch}`);
  const suffix = suffixFor(platform);
  // The staging script insists on the execute bit on the source artifacts.
  writeFileSync(join(engine, `anywhere-engine${suffix}`), bytes, { mode: 0o755 });
  chmodSync(join(engine, `anywhere-engine${suffix}`), 0o755);
  t.mock.method(childProcess, "spawnSync", (command, args) => {
    assert.equal(command, "cargo");
    assert.deepEqual(args, ["metadata", "--no-deps", "--locked", "--offline", "--format-version=1"]);
    const all = [
      { id: "device", version: npmVersion, targets: [{ kind: ["bin"], name: "anywhere-device" }] },
      { id: "engine", version: engineVersion ?? npmVersion, targets: [{ kind: ["bin"], name: "anywhere-engine" }] },
    ];
    return { status: 0, stdout: JSON.stringify({ packages: all, workspace_members: ["device", "engine"] }) };
  });
  // The staging script stages the Engine and the Device together, which is also how it proves
  // both are one target. The Engine starts the Device from its own directory, so the package
  // ships the pair exactly as staged.
  writeFileSync(join(deviceDir, `anywhere-device${suffix}`), bytes, { mode: 0o755 });
  chmodSync(join(deviceDir, `anywhere-device${suffix}`), 0o755);
  stageNativeArtifacts(["--engine-dir", engine, "--device-dir", deviceDir, "--staging-dir", stage, "--target", triples[`${platform}/${arch}`]]);
  return { root, engine, stage, engineBytes: bytes, deviceBytes: bytes, platform, arch,
    name: `anywhere-engine${suffix}`, deviceName: `anywhere-device${suffix}` };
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

test("packs the Engine and the Device beside it into a platform package whose tarball keeps both execute bits", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const out = join(dirs.root, "pack");
  mkdirSync(out);

  const result = packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]);

  assert.deepEqual(
    { name: result.name, version: result.version, platform: result.platform, arch: result.arch, sha256: result.sha256 },
    { name: "@anywhere-x/engine-darwin-arm64", version: npmVersion, platform: "darwin", arch: "arm64", sha256: digest(dirs.engineBytes) });

  // The package directory: nothing but the two executables, their manifest and the package manifest.
  const tarball = `${result.name.replace(/^@/, "").replace("/", "-")}-${npmVersion}.tgz`;
  assert.deepEqual(readdirSync(out).sort(), [tarball, "bin", "manifest.json", "package.json"]);
  assert.deepEqual(readdirSync(join(out, "bin")), ["anywhere-device", "anywhere-engine"]);
  for (const [name, bytes] of [["anywhere-engine", dirs.engineBytes], ["anywhere-device", dirs.deviceBytes]]) {
    const executable = join(out, "bin", name);
    assert.deepEqual(readFileSync(executable), bytes, name);
    if (process.platform !== "win32") assert.equal(lstatSync(executable).mode & 0o111, 0o111, name);
  }
  // The result names the Device too, with its own digest.
  assert.deepEqual(result.device, { name: "anywhere-device", version: npmVersion, sha256: digest(dirs.deviceBytes) });

  const pkg = JSON.parse(readFileSync(join(out, "package.json"), "utf8"));
  assert.equal(pkg.name, "@anywhere-x/engine-darwin-arm64");
  assert.equal(pkg.version, npmVersion);
  assert.deepEqual(pkg.os, ["darwin"]);
  assert.deepEqual(pkg.cpu, ["arm64"]);
  assert.equal(pkg.license, "MIT");
  assert.deepEqual(pkg.repository, { type: "git", url: "https://github.com/anywhere-x/anywhere-harness.git", directory: "packages/engine" });
  assert.deepEqual(pkg.publishConfig, { access: "public" });
  // A platform package carries executables only: no code, so nothing for any package to depend on.
  for (const field of ["dependencies", "optionalDependencies", "peerDependencies", "bin", "main", "exports"]) {
    assert.equal(field in pkg, false, `${field} must not be declared`);
  }
  // The manifest claims exactly the staged pair and the protocol they speak, verbatim.
  const stagedManifest = JSON.parse(readFileSync(join(dirs.stage, "manifest.json"), "utf8"));
  const packedManifest = JSON.parse(readFileSync(join(out, "manifest.json"), "utf8"));
  assert.deepEqual(packedManifest, { schema_version: 1, platform: "darwin", arch: "arm64",
    engine: stagedManifest.engine, device: stagedManifest.device, device_protocol: stagedManifest.device_protocol });

  // What npm will actually publish: four members, and both executables arrive with their mode.
  const members = tarMembers(result.tarball);
  assert.deepEqual(members.map(({ path, type }) => ({ path, type })), [
    { path: "package/bin/anywhere-device", type: "0" },
    { path: "package/bin/anywhere-engine", type: "0" },
    { path: "package/manifest.json", type: "0" },
    { path: "package/package.json", type: "0" },
  ]);
  if (dirs.platform !== "win32" && process.platform !== "win32") {
    for (const member of members.filter(({ path }) => path.startsWith("package/bin/"))) assert.equal(member.mode & 0o111, 0o111, member.path);
  }
});

test("installs the real tarball into a standalone project outside any repository and keeps both executables", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  const { tarball } = packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]);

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

  const installedBin = join(project, "node_modules", "@anywhere-x", "engine-darwin-arm64", "bin");
  assert.deepEqual(readdirSync(installedBin), ["anywhere-device", "anywhere-engine"]);
  for (const [name, bytes] of [["anywhere-engine", dirs.engineBytes], ["anywhere-device", dirs.deviceBytes]]) {
    const stat = lstatSync(join(installedBin, name));
    assert.equal(stat.isFile(), true, name);
    assert.equal(stat.isSymbolicLink(), false, name);
    if (process.platform !== "win32") assert.equal(stat.mode & 0o111, 0o111, name);
    assert.equal(digest(readFileSync(join(installedBin, name))), digest(bytes), name);
  }
  const manifest = JSON.parse(readFileSync(join(project, "node_modules", "@anywhere-x", "engine-darwin-arm64", "manifest.json"), "utf8"));
  assert.equal(manifest.engine.sha256, digest(dirs.engineBytes));
  assert.equal(manifest.device.sha256, digest(dirs.deviceBytes));
  // Only this package was installed: apart from npm's own hidden lockfile, node_modules holds @anywhere-x alone.
  assert.deepEqual(readdirSync(join(project, "node_modules")).filter((entry) => entry !== ".package-lock.json").sort(), ["@anywhere-x"]);
  assert.deepEqual(readdirSync(join(project, "node_modules", "@anywhere-x")), ["engine-darwin-arm64"]);
});

// ---- the target is proven by the executable, the manifest is untrusted input, the tarball is exactly the package ----

for (const [platform, arch, name] of [
  ["darwin", "arm64", "anywhere-engine"],
  ["darwin", "x64", "anywhere-engine"],
  ["linux", "arm64", "anywhere-engine"],
  ["linux", "x64", "anywhere-engine"],
  ["win32", "arm64", "anywhere-engine.exe"],
  ["win32", "x64", "anywhere-engine.exe"],
]) {
  test(`names the executable after the platform for ${platform}/${arch}: bin/${name}`, (t) => {
    mockCargo(t);
    const dirs = staged(t, [platform, arch]);
    const out = join(dirs.root, "pack");
    mkdirSync(out);
    const result = packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]);
    assert.equal(result.name, `@anywhere-x/engine-${platform}-${arch}`);
    const device = `anywhere-device${suffixFor(platform)}`;
    assert.deepEqual(readdirSync(join(out, "bin")), [device, name]);
    const pkg = JSON.parse(readFileSync(join(out, "package.json"), "utf8"));
    assert.deepEqual([pkg.os, pkg.cpu], [[platform], [arch]]);
    const manifest = JSON.parse(readFileSync(join(out, "manifest.json"), "utf8"));
    assert.equal(manifest.engine.path, `bin/${name}`);
    assert.equal(manifest.device.path, `bin/${device}`);
    assert.deepEqual(Object.keys(manifest).sort(), ["arch", "device", "device_protocol", "engine", "platform", "schema_version"]);
    // Exactly four regular files, and both executables are the ones named for this platform.
    assert.deepEqual(tarMembers(result.tarball).map((member) => member.path).sort(),
      [`package/bin/${device}`, `package/bin/${name}`, "package/manifest.json", "package/package.json"].sort());
    assert.deepEqual(tarMembers(result.tarball).map((member) => member.type), ["0", "0", "0", "0"]);
    if (platform !== "win32" && process.platform !== "win32") {
      const entry = tarMembers(result.tarball).find((member) => member.path === `package/bin/${name}`);
      assert.equal(entry.mode & 0o111, 0o111);
    }
  });
}

test("rejects a staged executable that no longer matches the manifest SHA-256", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const executable = join(dirs.stage, "bin", "anywhere-engine");
  const tampered = Buffer.from(dirs.engineBytes);
  tampered[tampered.length - 2] ^= 0xff;
  writeFileSync(executable, tampered);
  chmodSync(executable, 0o755);
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  assert.throws(() => packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), /does not match the manifest SHA-256/);
  assert.deepEqual(readdirSync(out), []);
});

test("rejects a staged executable without its execute bit and a non-empty output directory", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  if (process.platform !== "win32") {
    chmodSync(join(dirs.stage, "bin", "anywhere-engine"), 0o644);
    assert.throws(() => packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), /execute permission/);
    assert.deepEqual(readdirSync(out), []);
    chmodSync(join(dirs.stage, "bin", "anywhere-engine"), 0o755);
  }
  writeFileSync(join(out, "occupied"), "");
  assert.throws(() => packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), /--out-dir must be empty/);
  assert.deepEqual(readdirSync(out), ["occupied"]);
});

test("refuses an input that is not a staging directory and never runs npm", (t) => {
  const root = mkdtempSync(join(realpathSync(tmpdir()), "pack-engine-platform test-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const notStaged = join(root, "not-staged");
  mkdirSync(notStaged);
  writeFileSync(join(notStaged, "manifest.json"), JSON.stringify({ schema_version: 1, platform: "darwin", arch: "arm64" }));
  const out = join(root, "pack");
  mkdirSync(out);
  let ran = 0;
  t.mock.method(childProcess, "spawnSync", () => { ran += 1; return { status: 0, stdout: "[]" }; });
  assert.throws(() => packEnginePlatform(["--staging-dir", notStaged, "--out-dir", out]), /must carry the Engine at bin\/anywhere-engine/);
  assert.throws(() => packEnginePlatform(["--staging-dir", join(root, "absent"), "--out-dir", out]), /must be a directory/);
  assert.equal(ran, 0);
  assert.deepEqual(readdirSync(out), []);
});

test("rejects a staging manifest whose platform does not match the executable's own header", (t) => {
  mockCargo(t);
  // A genuine darwin/arm64 staging directory, then a manifest that claims it is linux/arm64.
  const dirs = staged(t, ["darwin", "arm64"]);
  const manifestPath = join(dirs.stage, "manifest.json");
  const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
  writeFileSync(manifestPath, JSON.stringify({ ...manifest, platform: "linux", arch: "arm64" }, null, 2));
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  assert.throws(() => packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]),
    /executable header declares darwin\/arm64, expected linux\/arm64/);
  assert.deepEqual(readdirSync(out), []);
});

test("rejects a win32 manifest that points at an executable without the .exe suffix, and a target stage cannot produce", (t) => {
  mockCargo(t);
  const dirs = staged(t, ["win32", "arm64"]);
  const manifestPath = join(dirs.stage, "manifest.json");
  const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
  writeFileSync(manifestPath, JSON.stringify({ ...manifest, engine: { ...manifest.engine, path: "bin/anywhere-engine" } }, null, 2));
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  assert.throws(() => packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]),
    /must carry the Engine at bin\/anywhere-engine\.exe/);
  // Freebsd/arm64 is not a target stage-native-artifacts.mjs produces.
  writeFileSync(manifestPath, JSON.stringify({ ...manifest, platform: "freebsd" }, null, 2));
  assert.throws(() => packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]),
    /Unsupported staging target "freebsd"\/"arm64"/);
  assert.deepEqual(readdirSync(out), []);
});

test("reads the staging manifest as a bounded regular file and refuses a symlink or an oversized manifest", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const manifestPath = join(dirs.stage, "manifest.json");
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  const elsewhere = join(dirs.root, "elsewhere.json");
  renameSync(manifestPath, elsewhere);
  symlinkSync(elsewhere, manifestPath);
  assert.throws(() => packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), /staging manifest must be a regular file/);
  assert.deepEqual(readdirSync(out), []);
  rmSync(manifestPath);
  writeFileSync(manifestPath, `${" ".repeat(8192)}{"schema_version":1}`);
  assert.throws(() => packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), /staging manifest is too large/);
  assert.deepEqual(readdirSync(out), []);
});

// ---- the version is one npm version shared by the platform package, the entry package and the launcher ----

test("refuses a staged Engine whose crate version differs from the npm version the launcher declares", (t) => {
  // Stage a crate at 9.9.9 while packages/engine-runtime/package.json declares the real version.
  const dirs = staged(t, ["darwin", "arm64"], { engineVersion: "9.9.9" });
  const out = join(dirs.root, "pack");
  mkdirSync(out);
  assert.throws(() => packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]),
    /staged Engine version 9\.9\.9 differs from the npm version .* declared by packages\/engine-runtime\/package\.json/);
  assert.deepEqual(readdirSync(out), []);
});

test("refuses a staging manifest that carries no Engine version or no hexadecimal SHA-256", (t) => {
  mockCargo(t);
  for (const [edit, expected] of [
    [(engine) => { engine.version = "not-semver"; }, /must carry a semantic Engine version/],
    [(engine) => { engine.sha256 = "ABC"; }, /lowercase hexadecimal Engine SHA-256/],
    [(engine) => { delete engine.version; }, /must carry a semantic Engine version/],
  ]) {
    const dirs = staged(t);
    const manifestPath = join(dirs.stage, "manifest.json");
    const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
    edit(manifest.engine);
    writeFileSync(manifestPath, JSON.stringify(manifest, null, 2));
    const out = join(dirs.root, `pack-${Math.random()}`);
    mkdirSync(out);
    assert.throws(() => packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", npmCli()]), expected);
    assert.deepEqual(readdirSync(out), []);
  }
});

test("checks the tarball inventory itself: an npm result with an extra or a missing member is refused", (t) => {
  mockCargo(t);
  const dirs = staged(t);
  const truth = join(dirs.root, "truth");
  mkdirSync(truth);
  packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", truth, "--npm", npmCli()]);
  const member = (path, mode) => ({ path, size: lstatSync(join(truth, path)).size, mode });
  const complete = [member("bin/anywhere-engine", 0o755), member("bin/anywhere-device", 0o755),
    member("manifest.json", 0o644), member("package.json", 0o644)];

  function forgedNpm(files) {
    const path = join(dirs.root, `forged-npm-${files.map((file) => file.path).join("_").replace(/[^a-z.]/gu, "-")}.mjs`);
    writeFileSync(path, `process.stdout.write(${JSON.stringify(JSON.stringify([{
      name: "@anywhere-x/engine-darwin-arm64", version: npmVersion, filename: "forged.tgz", files,
    }]))});\n`);
    return path;
  }
  const refused = /npm pack inventory must be exactly bin\/anywhere-engine, bin\/anywhere-device, manifest\.json, package\.json; got (.*)$/;
  // Each case names what npm reports that it must not: an extra member, or a member missing or renamed.
  for (const [label, files, reported] of [
    ["an extra member", [...complete, { path: "stray.txt", size: 1, mode: 0o644 }], ["bin/anywhere-engine", "bin/anywhere-device", "manifest.json", "package.json", "stray.txt"]],
    ["a missing manifest", [complete[0], complete[1], complete[3]], ["bin/anywhere-engine", "bin/anywhere-device", "package.json"]],
    // The package exists so that the Engine finds the Device beside it: a tarball without it is refused.
    ["a missing Device", [complete[0], complete[2], complete[3]], ["bin/anywhere-engine", "manifest.json", "package.json"]],
    ["a renamed Engine", [{ ...complete[0], path: "bin/anywhere-engine.exe" }, complete[1], complete[2], complete[3]],
      ["bin/anywhere-engine.exe", "bin/anywhere-device", "manifest.json", "package.json"]],
    ["a renamed Device", [complete[0], { ...complete[1], path: "bin/anywhere-device.exe" }, complete[2], complete[3]],
      ["bin/anywhere-engine", "bin/anywhere-device.exe", "manifest.json", "package.json"]],
  ]) {
    const out = join(dirs.root, `refused-${label.replace(/\s+/gu, "-")}`);
    mkdirSync(out);
    // The refusal quotes the inventory npm reported, in its order: the reader sees exactly what was wrong.
    assert.throws(() => packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", out, "--npm", forgedNpm(files)]),
      (error) => refused.test(error.message) && JSON.stringify(JSON.parse(error.message.match(refused)[1])) === JSON.stringify(reported), label);
    assert.deepEqual(readdirSync(out), [], label);
  }
  const accepted = join(dirs.root, "accepted-list");
  mkdirSync(accepted);
  assert.throws(() => packEnginePlatform(["--staging-dir", dirs.stage, "--out-dir", accepted, "--npm", forgedNpm(complete)]),
    /tarball must be a regular file|tarball is missing/);
});
