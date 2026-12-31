// @proves RT-02 RT-03
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

const entry = fileURLToPath(new URL("../src/index.js", import.meta.url));
const digest = (bytes) => createHash("sha256").update(bytes).digest("hex");

// The executable bytes only have to be opaque content here: the entry package checks the
// platform package's manifest and never opens the executable (scripts/pack-engine-platform.mjs
// proves the binary's own header before a package exists).
const executableBytes = Buffer.alloc(4096, 0x5a);
executableBytes.write("anywhere-engine fixture");

/**
 * A project outside the repository whose node_modules holds the entry package and one platform
 * package. The platform package carries the engine executable alone, as a packed one does: the
 * Device executor is another package, `@anywhere-x/device-<os>-<cpu>`, and is not installed here.
 */
function project(t, { platform = "darwin", arch = "arm64", executable = executableBytes } = {}) {
  const root = mkdtempSync(join(realpathSync(tmpdir()), "engine entry "));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const scope = join(root, "node_modules", "@anywhere-x");
  // The entry package is loaded through a copy, so `createRequire` resolves against this project,
  // exactly as it would for a consumer that installed the package from npm.
  mkdirSync(join(scope, "engine", "src"), { recursive: true });
  writeFileSync(join(scope, "engine", "package.json"), JSON.stringify({ name: "@anywhere-x/engine", type: "module", exports: { ".": "./src/index.js" } }));
  writeFileSync(join(scope, "engine", "src", "index.js"), readFileSync(entry));
  const name = `engine-${platform}-${arch}`;
  const directory = join(scope, name, "bin");
  mkdirSync(directory, { recursive: true });
  const entryName = platform === "win32" ? "anywhere-engine.exe" : "anywhere-engine";
  writeFileSync(join(directory, entryName), executable, { mode: 0o755 });
  chmodSync(join(directory, entryName), 0o755);
  const manifest = { schema_version: 1, platform, arch, engine: { path: `bin/${entryName}`, version: "0.1.0", sha256: digest(executable) } };
  writeFileSync(join(scope, name, "manifest.json"), `${JSON.stringify(manifest, null, 2)}\n`);
  writeFileSync(join(scope, name, "package.json"), JSON.stringify({ name: `@anywhere-x/${name}`, version: "0.1.0", os: [platform], cpu: [arch] }));
  return { root, name, manifest, packageDirectory: join(scope, name), load: () => import(pathToFileURL(join(scope, "engine", "src", "index.js")).href) };
}

test("resolves the executable of the platform it is asked about, from that platform's package alone", async (t) => {
  const world = project(t);
  const { engineExecutable } = await world.load();
  const executable = await engineExecutable({ platform: "darwin", arch: "arm64" });
  assert.equal(executable, join(world.packageDirectory, "bin", "anywhere-engine"));
  assert.ok(executable.startsWith(world.root));
  assert.deepEqual(readFileSync(executable), executableBytes);
  // The same bytes under the other macOS architecture are a different package: not asked for, not used.
  await assert.rejects(engineExecutable({ platform: "darwin", arch: "x64" }), { code: "ERR_ENGINE_PLATFORM_PACKAGE_MISSING", message: /@anywhere-x\/engine-darwin-x64/u });
  await assert.rejects(engineExecutable({ platform: "linux", arch: "arm64" }), { code: "ERR_ENGINE_PLATFORM_PACKAGE_MISSING", message: /@anywhere-x\/engine-linux-arm64/u });
});

test("names the Windows executable with its .exe suffix and refuses a platform this package does not declare", async (t) => {
  const world = project(t, { platform: "win32", arch: "x64" });
  const { engineExecutable } = await world.load();
  assert.equal(await engineExecutable({ platform: "win32", arch: "x64" }), join(world.packageDirectory, "bin", "anywhere-engine.exe"));
  // Asking for a declared os with a cpu that has no package names the cpu, and lists what is declared.
  await assert.rejects(engineExecutable({ platform: "darwin", arch: "ia32" }), RangeError);
  await assert.rejects(engineExecutable({ platform: "freebsd", arch: "x64" }), RangeError);
});

test("a platform package that is not installed is reported by name, before any file is read", async (t) => {
  const world = project(t);
  rmSync(world.packageDirectory, { recursive: true, force: true });
  const { engineExecutable } = await world.load();
  await assert.rejects(engineExecutable({ platform: "darwin", arch: "arm64" }),
    (error) => {
      assert.equal(error.code, "ERR_ENGINE_PLATFORM_PACKAGE_MISSING");
      assert.match(error.message, /Missing @anywhere-x\/engine-darwin-arm64/u);
      assert.match(error.message, /darwin\/arm64/u);
      return true;
    });
});

// ---- what the producer declared decides: the manifest, not the directory name or the binary ----

for (const [label, edit, expected] of [
  ["another platform", (m) => { m.platform = "linux"; }, /does not describe darwin\/arm64/u],
  ["another architecture", (m) => { m.arch = "x64"; }, /does not describe darwin\/arm64/u],
  ["the Windows entry on a POSIX platform", (m) => { m.engine.path = "bin/anywhere-engine.exe"; }, /executable at bin\/anywhere-engine/u],
  ["a non-hexadecimal digest", (m) => { m.engine.sha256 = "not-a-digest"; }, /does not describe darwin\/arm64/u],
  ["no engine entry", (m) => { delete m.engine; }, /does not describe darwin\/arm64/u],
  ["another manifest schema", (m) => { m.schema_version = 2; }, /does not describe darwin\/arm64/u],
]) {
  test(`refuses a platform package whose manifest states ${label}`, async (t) => {
    const world = project(t);
    edit(world.manifest);
    writeFileSync(join(world.packageDirectory, "manifest.json"), JSON.stringify(world.manifest));
    const { engineExecutable } = await world.load();
    await assert.rejects(engineExecutable({ platform: "darwin", arch: "arm64" }), { code: "ERR_ENGINE_PLATFORM_PACKAGE_INVALID", message: expected });
  });
}

test("refuses a platform package whose manifest cannot be read", async (t) => {
  const world = project(t);
  writeFileSync(join(world.packageDirectory, "manifest.json"), "{ not json");
  const { engineExecutable } = await world.load();
  await assert.rejects(engineExecutable({ platform: "darwin", arch: "arm64" }), { code: "ERR_ENGINE_PLATFORM_PACKAGE_INVALID", message: /manifest cannot be read/u });
  rmSync(join(world.packageDirectory, "manifest.json"));
  await assert.rejects(engineExecutable({ platform: "darwin", arch: "arm64" }), { code: "ERR_ENGINE_PLATFORM_PACKAGE_INVALID", message: /manifest cannot be read/u });
});

// The executable is the operating system's to judge, exactly as for a host-designated path: this
// package reads the manifest only. A gone, truncated or unrunnable file is reported by `spawn`
// as a structured error (ENOENT, EACCES), which is what RT-03 asks the mismatched-platform case
// to be handled like. Reading 60 MB on every start to re-verify a digest would also be the slowest
// part of launching, for a package npm already installed by content.
test("does not read the executable: a missing or altered file is handed out for the launcher's spawn to report", async (t) => {
  const world = project(t);
  const executable = join(world.packageDirectory, "bin", "anywhere-engine");
  rmSync(executable);
  const { engineExecutable } = await world.load();
  assert.equal(await engineExecutable({ platform: "darwin", arch: "arm64" }), executable);
  writeFileSync(executable, Buffer.alloc(16, 1), { mode: 0o755 });
  assert.equal(await engineExecutable({ platform: "darwin", arch: "arm64" }), executable);
});

// ---- verifyEngineExecutable: the opt-in proof that the file is the one the manifest digests ----

const current = { platform: "darwin", arch: "arm64" };

test("verifyEngineExecutable returns the path once the executable matches the digest in its manifest", async (t) => {
  const world = project(t);
  const { engineExecutable, verifyEngineExecutable } = await world.load();
  const executable = await engineExecutable(current);
  assert.equal(await verifyEngineExecutable(executable, current), executable);
});

test("verifyEngineExecutable refuses an executable whose content differs from the manifest digest", async (t) => {
  const world = project(t);
  const executable = join(world.packageDirectory, "bin", "anywhere-engine");
  const altered = Buffer.from(executableBytes);
  altered[altered.length - 1] ^= 0xff;
  writeFileSync(executable, altered, { mode: 0o755 });
  const { engineExecutable, verifyEngineExecutable } = await world.load();
  // Resolving still hands out the path: only the verification judges the content.
  assert.equal(await engineExecutable(current), executable);
  await assert.rejects(verifyEngineExecutable(executable, current),
    { code: "ERR_ENGINE_PLATFORM_PACKAGE_INVALID", message: /does not match the digest/u });
});

test("verifyEngineExecutable does not wrap a file the operating system cannot read", async (t) => {
  const world = project(t);
  const executable = join(world.packageDirectory, "bin", "anywhere-engine");
  const { engineExecutable, verifyEngineExecutable } = await world.load();
  assert.equal(await engineExecutable(current), executable);
  // Gone: the launcher would get ENOENT from spawning it; the verifier reports the very same error.
  rmSync(executable);
  await assert.rejects(verifyEngineExecutable(executable, current), (error) => {
    assert.equal(error.code, "ENOENT");
    assert.equal(error.path, executable);
    return true;
  });
  // Present but unreadable to this account (POSIX only): EACCES, again unwrapped.
  if (process.platform !== "win32" && typeof process.getuid === "function" && process.getuid() !== 0) {
    writeFileSync(executable, executableBytes, { mode: 0o000 });
    chmodSync(executable, 0o000);
    try {
      await assert.rejects(verifyEngineExecutable(executable, current), (error) => {
        assert.equal(error.code, "EACCES");
        return true;
      });
    } finally {
      chmodSync(executable, 0o755);
    }
  }
});

test("verifyEngineExecutable refuses a path that is not the one the platform package names", async (t) => {
  const world = project(t);
  const { verifyEngineExecutable } = await world.load();
  // A relative path, and an absolute path that is not the platform package's executable.
  await assert.rejects(verifyEngineExecutable("bin/anywhere-engine", current), TypeError);
  const elsewhere = join(world.root, "elsewhere", "anywhere-engine");
  mkdirSync(dirname(elsewhere), { recursive: true });
  writeFileSync(elsewhere, executableBytes, { mode: 0o755 });
  // The refusal spells the path the host's way: `bin\anywhere-engine` on Windows.
  await assert.rejects(verifyEngineExecutable(elsewhere, current),
    { code: "ERR_ENGINE_PLATFORM_PACKAGE_INVALID", message: /names .*bin[\\/]anywhere-engine, not/u });
  // The same bytes at the right path still verify: it is the location, not the content, that was refused.
  assert.equal(await verifyEngineExecutable(join(world.packageDirectory, "bin", "anywhere-engine"), current), join(world.packageDirectory, "bin", "anywhere-engine"));
});

// ---- the Device is not this package's to resolve ----
// The Device executor is distributed only through `@anywhere-x/device-<os>-<cpu>` (RT-02), and the
// entry package of that package resolves it. An Engine platform package carries the Engine alone,
// so "has no Device" is not a state an Engine package can be in and not one this entry package
// reports. What this entry package must not do is export anything that pretends otherwise.

test("the entry package exports nothing whose name mentions the device", async (t) => {
  const world = project(t);
  const api = await world.load();
  // The complete public surface, by name: four exports, none of them about the Device.
  assert.deepEqual(Object.keys(api).sort(), ["PLATFORMS", "engineExecutable", "platformPackageName", "verifyEngineExecutable"]);
  assert.deepEqual(Object.keys(api).filter((name) => /device/iu.test(name)), []);
  // The names that used to resolve the Device from an Engine package are gone, not merely renamed.
  for (const gone of ["deviceExecutable", "verifyDeviceExecutable"]) assert.equal(gone in api, false, gone);
  // And the module's own namespace agrees: a consumer cannot reach them through a named import.
  const source = readFileSync(entry, "utf8");
  for (const gone of ["deviceExecutable", "verifyDeviceExecutable", "ERR_ENGINE_PLATFORM_PACKAGE_NO_DEVICE"]) {
    assert.equal(source.includes(gone), false, `${gone} still appears in the entry package`);
  }
});

test("a platform package that also carries a Device entry does not change how the Engine is resolved", async (t) => {
  // The entry package reads the engine entry alone. A `device` key in the manifest is neither
  // required nor refused nor reported: it is simply not this package's business.
  const world = project(t);
  const { engineExecutable, verifyEngineExecutable } = await world.load();
  const before = await engineExecutable(current);
  world.manifest.device = { path: "bin/anywhere-device", version: "0.1.0", sha256: digest(Buffer.alloc(1)) };
  writeFileSync(join(world.packageDirectory, "manifest.json"), JSON.stringify(world.manifest));
  assert.equal(await engineExecutable(current), before);
  assert.equal(await verifyEngineExecutable(before, current), before);
  // Nothing named after the Device was resolved into existence by the entry package.
  assert.deepEqual(readdirSync(join(world.packageDirectory, "bin")), ["anywhere-engine"]);
});
