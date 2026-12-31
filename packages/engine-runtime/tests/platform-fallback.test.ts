/* @proves RT-02 RT-03
 * @scenario engine-runtime-platform-fallback@81e38bda840a09ac
 * @scenario engine-runtime-missing-platform@98bb72ea520410a9
 */
import test, { mock } from "node:test";
import assert from "node:assert/strict";
import childProcess, { spawnSync, type SpawnOptions } from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

import { createEngineFixture, fixtureUrl, readFixtureReport } from "./engine-fixture.ts";

// This file is packages/engine-runtime/tests/<file>: three levels up is the repository root.
const repository = fileURLToPath(new URL("../../../", import.meta.url));
const runtimeDirectory = join(repository, "packages/engine-runtime");
const entryDirectory = join(repository, "packages/engine");
const platform = process.platform;
const arch = process.arch;
const executableName = platform === "win32" ? "anywhere-engine.exe" : "anywhere-engine";
// The Device executor is not in an Engine platform package (RT-02): it comes from the Device platform
// package `@anywhere-x/device-<os>-<cpu>`, and the host names its path in the deployment configuration.
const deviceName = platform === "win32" ? "anywhere-device.exe" : "anywhere-device";
const platformPackage = `@anywhere-x/engine-${platform}-${arch}`;
const bothSources = /未指定引擎可执行文件路径.*StartEngineOptions\.executablePath.*@anywhere-x\/engine-<os>-<cpu>/u;
// A blank designation is refused with its own message: the platform package may be installed, and a host told
// to install it would be refused again. The message says what was wrong and still names both sources.
const blankDesignation = /为空或仅含空白.*StartEngineOptions\.executablePath.*@anywhere-x\/engine-<os>-<cpu>/u;

for (const key of Object.keys(process.env)) {
  if (key.startsWith("ANYWHERE_")) delete process.env[key];
}

const digest = (bytes: Buffer | string) => createHash("sha256").update(bytes).digest("hex");

/** The entries npm would ship for a workspace package: only those that exist in the built tree. */
function shipped(source: string, names: string[]): string[] {
  return names.filter((name) => existsSync(join(source, name)));
}

/**
 * A consumer project outside the repository. Every dependency of the launcher is laid out the
 * way `npm install` lays it out: real directories under node_modules, never a link into the
 * repository, so nothing can resolve back to the development tree.
 */
function consumer(t: { after: (fn: () => void) => void }, { entry = true, platformPackage: withPlatformPackage = true }: {
  entry?: boolean; platformPackage?: boolean;
} = {}) {
  const root = mkdtempSync(join(realpathSync(tmpdir()), "runtime platform fallback "));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const scope = join(root, "node_modules", "@anywhere-x");
  const copy = (name: string, source: string, files: string[]) => {
    mkdirSync(join(scope, name), { recursive: true });
    for (const file of files) cpSync(join(source, file), join(scope, name, file), { recursive: true });
  };
  copy("engine-runtime", runtimeDirectory, shipped(runtimeDirectory, ["dist", "package.json", "README.md"]));
  copy("engine-sdk", join(repository, "packages/engine-sdk"), shipped(join(repository, "packages/engine-sdk"), ["dist", "package.json", "src"]));
  if (entry) copy("engine", entryDirectory, shipped(entryDirectory, ["src", "package.json", "README.md"]));
  const fixture = createEngineFixture();
  let installed: string | undefined;
  if (withPlatformPackage) {
    installed = join(scope, `engine-${platform}-${arch}`);
    const bin = join(installed, "bin");
    mkdirSync(bin, { recursive: true });
    // The platform package carries the executable itself, not a link to it: the Engine alone.
    cpSync(fixture.executablePath, join(bin, executableName));
    chmodSync(join(bin, executableName), 0o755);
    // The copy stands for the fixture wherever the launcher starts it from.
    fixture.aliases.push(join(bin, executableName));
    // Its manifest states the Engine and the Device protocol the Engine was compiled with. No Device
    // entry: the Device executor is distributed only through the Device platform packages (RT-02).
    writeFileSync(join(installed, "manifest.json"), `${JSON.stringify({
      schema_version: 1, platform, arch,
      engine: { path: `bin/${executableName}`, version: "0.1.0", sha256: digest(readFileSync(join(bin, executableName))) },
      device_protocol: { protocol_version: 1, local_ipc_version: 1 },
    }, null, 2)}\n`);
    writeFileSync(join(installed, "package.json"), JSON.stringify({ name: platformPackage, version: "0.1.0", os: [platform], cpu: [arch] }));
  }
  return { root, installed, fixture, load: () => import(pathToFileURL(join(scope, "engine-runtime", "dist", "index.js")).href) as typeof import("../dist/index.js") };
}

test("the host designated nothing and the platform package is installed: its executable is the one started", async (t) => {
  const world = consumer(t);
  const launcher = await world.load();
  const dataDir = join(world.root, "data");
  mkdirSync(dataDir);
  // The Engine is resolved from the platform package; the Device is not. The host has resolved the Device
  // from the Device platform package `@anywhere-x/device-<os>-<cpu>` and names its path in the deployment
  // configuration (server.local_runtime.device_executable), exactly as a product does.
  const deviceExecutable = join(world.root, "device platform package", "bin", deviceName);
  mkdirSync(dirname(deviceExecutable), { recursive: true });
  writeFileSync(deviceExecutable, "#!/bin/sh\nexit 98\n", { mode: 0o755 });
  const config = {
    server: {
      deployment_mode: "single",
      local_devices: "allow",
      local_runtime: { profile_dir: join(dataDir, "local-runtime"), scope: {}, device_executable: deviceExecutable },
    },
  };
  const engine = await launcher.startEngine({ dataDir, config });
  try {
    assert.equal(engine.baseUrl, fixtureUrl);
    // The ready line came from the executable inside the platform package, started in the data root.
    const report = readFixtureReport(join(dataDir, "fixture.json"));
    assert.equal(realpathSync(report.cwd), realpathSync(dataDir));
    assert.equal(report.deploymentId, null);
  } finally {
    await engine.stop();
  }
  // The package was read, never written to.
  assert.equal(digest(readFileSync(join(world.installed!, "bin", executableName))), digest(readFileSync(world.fixture.executablePath)));
  // The Device is not in the Engine platform package, by the manifest or by the file.
  const installed = world.installed!;
  const manifest = JSON.parse(readFileSync(join(installed, "manifest.json"), "utf8")) as Record<string, unknown>;
  assert.equal("device" in manifest, false);
  assert.deepEqual(Object.keys(manifest).sort(), ["arch", "device_protocol", "engine", "platform", "schema_version"]);
  assert.deepEqual(readdirSync(join(installed, "bin")), [executableName]);
  // The Engine is started from the platform package; the Device path comes from the host. The launcher
  // hands the deployment configuration to the Engine as it was given: the path the host resolved from
  // the Device platform package is in the generated Engine configuration, verbatim. The launcher
  // resolves no Device of its own and invents no path.
  const generated = JSON.parse(readFileSync(join(dataDir, "engine-config.json"), "utf8")) as { server?: { local_runtime?: { device_executable?: string } } };
  assert.ok(generated.server?.local_runtime, "the generated Engine configuration carries the host's server.local_runtime");
  assert.equal(generated.server?.local_runtime?.device_executable, deviceExecutable);
  assert.equal(generated.server.local_runtime.device_executable === join(installed, "bin", deviceName), false);
});

test("the platform package is resolved from process.platform and process.arch, never by trying another platform", async (t) => {
  // Installed for the current platform is what the launcher must use. A package for another
  // os/cpu sits beside it with a differently named executable; it must never be picked up.
  const world = consumer(t);
  const other = join(world.root, "node_modules", "@anywhere-x", `engine-${platform === "darwin" ? "linux" : "darwin"}-${arch === "arm64" ? "x64" : "arm64"}`);
  mkdirSync(join(other, "bin"), { recursive: true });
  writeFileSync(join(other, "bin", "anywhere-engine"), "#!/bin/sh\nexit 99\n", { mode: 0o755 });
  writeFileSync(join(other, "manifest.json"), "{}");
  const launcher = await world.load();
  const engine = await launcher.startEngine({ dataDir: join(world.root, "data") });
  try {
    assert.equal(engine.baseUrl, fixtureUrl);
  } finally {
    await engine.stop();
  }
});

test("a host designation takes precedence over an installed platform package", async (t) => {
  const world = consumer(t);
  const designated = join(world.root, "host engine", "anywhere-engine");
  mkdirSync(join(world.root, "host engine"));
  cpSync(world.fixture.executablePath, designated);
  chmodSync(designated, 0o755);
  world.fixture.aliases.push(designated);
  // Make the platform package's executable distinguishable: it must not be the one that runs.
  writeFileSync(join(world.installed!, "bin", executableName), "#!/bin/sh\nexit 99\n", { mode: 0o755 });
  const launcher = await world.load();
  const dataDir = join(world.root, "explicit");
  mkdirSync(dataDir);
  const engine = await launcher.startEngine({ executablePath: designated, dataDir });
  try {
    assert.equal(engine.baseUrl, fixtureUrl);
    assert.equal(realpathSync(readFixtureReport(join(dataDir, "fixture.json")).cwd), realpathSync(dataDir));
  } finally {
    await engine.stop();
  }
  // A relative executablePath is resolved against the host's working directory, and still
  // designates the host's executable rather than the package's. The working directory is back
  // where it was before the test ends: on Windows a directory that is a working directory cannot
  // be removed, and the consumer's cleanup removes the root.
  const hostCwd = process.cwd();
  process.chdir(world.root);
  try {
    const relative = join("host engine", "anywhere-engine");
    const fromRelative = join(world.root, "from-relative");
    mkdirSync(fromRelative);
    const second = await launcher.startEngine({ executablePath: relative, dataDir: fromRelative });
    try {
      assert.equal(second.baseUrl, fixtureUrl);
      assert.equal(realpathSync(readFixtureReport(join(fromRelative, "fixture.json")).cwd), realpathSync(fromRelative));
    } finally {
      await second.stop();
    }
  } finally {
    process.chdir(hostCwd);
  }
});

test("a designation makes the entry package unnecessary: it is not loaded when the host names the executable", async (t) => {
  // No entry package and no platform package at all: a host that ships its own engine must still
  // be able to install and use the launcher.
  const world = consumer(t, { entry: false, platformPackage: false });
  const launcher = await world.load();
  const run = async (options: Parameters<typeof launcher.startEngine>[0]) => {
    const dataDir = join(world.root, `data-${readdirSync(world.root).length}`);
    mkdirSync(dataDir);
    const engine = await launcher.startEngine({ ...options, dataDir });
    try {
      assert.equal(engine.baseUrl, fixtureUrl);
    } finally {
      await engine.stop();
    }
  };
  await run({ executablePath: world.fixture.executablePath });
  // The same designation as a relative path, resolved against the host's working directory.
  const hostCwd = process.cwd();
  process.chdir(dirname(world.fixture.executablePath));
  try {
    await run({ executablePath: basename(world.fixture.executablePath) });
  } finally {
    process.chdir(hostCwd);
  }
});

// The usual shape of "not installed": the launcher and the entry package are there (npm installs
// them everywhere), but no platform package for this os/cpu has been published or installed.
test("the entry package is installed but the platform package of this platform is not: both sources are named", async (t) => {
  const world = consumer(t, { entry: true, platformPackage: false });
  const launcher = await world.load();
  const dataDir = join(world.root, "must-not-create");
  await assert.rejects(launcher.startEngine({ dataDir }), (error: Error) => {
    assert.match(error.message, bothSources);
    // The entry package's own error is the cause, not the public message.
    assert.equal((error as NodeJS.ErrnoException & { cause?: NodeJS.ErrnoException }).cause?.code, "ERR_ENGINE_PLATFORM_PACKAGE_MISSING");
    return true;
  });
  assert.equal(existsSync(dataDir), false, "the refused start created the data root");
});

test("no source at all names both sources and starts nothing", async (t) => {
  const world = consumer(t, { entry: false, platformPackage: false });
  const launcher = await world.load();
  const dataDir = join(world.root, "must-not-create");
  await assert.rejects(launcher.startEngine({ dataDir }), bothSources);
  assert.equal(existsSync(dataDir), false, "the refused start created the data root");
  assert.equal(existsSync(join(world.root, "node_modules", "@anywhere-x", "engine")), false, "the launcher fetched an engine by itself");
});

// RT-03: a designation that is empty or whitespace only is not an omitted one. The platform package is
// installed and runnable here and the start is still refused, naming both sources: a host whose path
// variable is unset must not have another engine started in place of the one it meant to name.
for (const [shape, designated] of [["empty", ""], ["whitespace only", "  "]] as const) {
  test(`a designation that is ${shape} is refused, not read as omitted, with the platform package installed`, async (t) => {
    const world = consumer(t);
    const launcher = await world.load();
    // The installed package is a real source: with nothing designated, it is the one that starts.
    const fromPackage = await launcher.startEngine({ dataDir: join(world.root, "control") });
    try {
      assert.equal(fromPackage.baseUrl, fixtureUrl);
    } finally {
      await fromPackage.stop();
    }
    const dataDir = join(world.root, "must-not-create");
    // Should the designation be read as omitted, the engine it starts must not outlive the test.
    let started: Awaited<ReturnType<typeof launcher.startEngine>> | undefined;
    const refusal = await launcher.startEngine({ executablePath: designated, dataDir })
      .then(engine => { started = engine; return undefined; }, (error: unknown) => error);
    t.after(() => started?.stop());
    assert.ok(refusal instanceof Error, "the start was not refused: the designation was read as omitted");
    assert.match((refusal as Error).message, blankDesignation);
    assert.equal(existsSync(dataDir), false, "the refused start created the data root");
  });
}

// `null` is outside the declared type, but it is what a JSON options object carries for an absent value, and
// it has always read as omitted: with the platform package installed, its executable is the one that starts.
test("a null designation reads as omitted: the platform package's executable is the one started", async (t) => {
  const world = consumer(t);
  const launcher = await world.load();
  const dataDir = join(world.root, "null");
  const { result: engine, files } = await spawnedFiles(() =>
    launcher.startEngine({ executablePath: null as unknown as string, dataDir }));
  try {
    assert.deepEqual(files, [join(world.installed!, "bin", executableName)]);
    assert.equal(engine.baseUrl, fixtureUrl);
    assert.equal(realpathSync(readFixtureReport(join(dataDir, "fixture.json")).cwd), realpathSync(dataDir));
  } finally {
    await engine.stop();
  }
});

/** The executable files the launcher spawns while `start` runs. On Windows the fixture runs its script in
 * place of the executable and leaves no path on the child, so the child alone cannot name its source. */
async function spawnedFiles<T>(start: () => Promise<T>): Promise<{ result: T; files: string[] }> {
  const { spawn } = childProcess;
  const files: string[] = [];
  const recording = mock.method(childProcess, "spawn", (file: string, args: string[], options: SpawnOptions) => {
    files.push(file);
    return spawn(file, args, options);
  });
  syncBuiltinESMExports();
  try {
    return { result: await start(), files };
  } finally {
    recording.mock.restore();
    syncBuiltinESMExports();
  }
}

test("the platform package is installed but its manifest names another platform: refused before any process starts", async (t) => {
  const world = consumer(t);
  // The manifest is the producer's declaration; the directory name and the executable are untouched.
  const manifestPath = join(world.installed!, "manifest.json");
  const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
  writeFileSync(manifestPath, JSON.stringify({ ...manifest, platform: platform === "darwin" ? "linux" : "darwin" }, null, 2));
  const launcher = await world.load();
  const dataDir = join(world.root, "mismatch");
  mkdirSync(dataDir);
  await assert.rejects(launcher.startEngine({ dataDir }), { code: "ERR_ENGINE_PLATFORM_PACKAGE_INVALID", message: /does not describe/u });
  assert.equal(readdirSync(dataDir).length, 0, "the refused start wrote into the data root");
  // A program on PATH is never a substitute, even with a platform package present but unusable.
  assert.equal(existsSync(join(dataDir, "fixture.json")), false, "the mismatched executable was started");
});

// RT-03: an executable the platform package resolved to that is missing or cannot be run is
// handled like a designated executable that cannot be run. That row keeps the operating system's
// structured error (RT-05): the same code and path a host-designated missing file produces.
test("the platform package's executable is gone: the spawn error is the operating system's, naming that file", async (t) => {
  const world = consumer(t);
  const gone = join(world.installed!, "bin", executableName);
  rmSync(gone);
  const launcher = await world.load();
  const dataDir = join(world.root, "gone");
  mkdirSync(dataDir);
  await assert.rejects(launcher.startEngine({ dataDir }), (error: NodeJS.ErrnoException) => {
    assert.equal(error.code, "ENOENT");
    assert.equal(error.path, gone);
    return true;
  });
  assert.equal(readdirSync(dataDir).length, 0);
});
