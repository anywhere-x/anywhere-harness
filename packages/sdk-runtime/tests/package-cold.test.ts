/* @proves RT-02 RT-07 RT-08
 * @scenario runtime-package-source-only@7a4bdd15f83dff88
 */
import test from "node:test";
import assert from "node:assert/strict";
import {
  existsSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, statSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import type { EngineProcess } from "../dist/index.js";
import { createEngineFixture, fixtureUrl, readFixtureReport } from "./engine-fixture.ts";
import { digestTree, extractRuntime, packageRoot, packRuntime } from "./package-install-fixture.ts";

// The isolated package must not recover missing inputs through the repository
// or pick up a developer's environment.
for (const key of Object.keys(process.env)) {
  if (key.startsWith("ANYWHERE_")) delete process.env[key];
}

function assertLauncherOnly(paths: string[]): void {
  for (const path of paths) {
    assert.ok(path === "package.json" || path === "README.md" || path.startsWith("dist/"),
      `npm archive contains an unexpected top-level input: ${path}`);
  }
}

function assertNoEngineBinaries(root: string): void {
  function walk(directory: string): void {
    for (const entry of readdirSync(directory).sort()) {
      const path = join(directory, entry);
      const stat = lstatSync(path);
      if (stat.isDirectory()) {
        walk(path);
        continue;
      }
      assert.ok(stat.isFile(), `unexpected non-file archive entry: ${entry}`);
      assert.ok(!/anywhere-(engine|device)(\.exe)?$/u.test(entry) && !/\.(exe|node)$/iu.test(entry),
        `archive ships a native executable: ${entry}`);
      const magic = readFileSync(path).subarray(0, 4);
      const executable = magic.readUInt32LE(0) === 0xfeedfacf || magic.readUInt32BE(0) === 0xfeedface
        || magic.readUInt32BE(0) === 0x7f454c46 || magic.readUInt16LE(0) === 0x5a4d;
      assert.equal(executable, false, `archive ships native executable bytes: ${entry}`);
    }
  }
  walk(root);
}

test("cold npm package ships only the launcher and runs the host-delivered engine outside the repository", { timeout: 120_000 }, async () => {
  const root = mkdtempSync(join(realpathSync(tmpdir()), "runtime cold package "));
  const developmentBefore = digestTree(join(packageRoot, "dist"));
  let engine: EngineProcess | undefined;
  try {
    const info = packRuntime(root);
    assertLauncherOnly(info.files.map(file => file.path));
    assert.ok(info.files.some(file => file.path === "package.json"), "npm archive omitted the package manifest");
    assert.ok(info.files.some(file => file.path.startsWith("dist/index.js")), "npm archive omitted the launcher entry");

    // Install outside the repository and re-check the extracted tree.
    const installed = extractRuntime(root, info.filename);
    assertNoEngineBinaries(installed);
    const manifest = JSON.parse(readFileSync(join(installed, "package.json"), "utf8")) as Record<string, Record<string, unknown>>;
    for (const field of ["dependencies", "optionalDependencies", "peerDependencies"]) {
      for (const name of Object.keys(manifest[field] ?? {})) {
        assert.ok(!/engine|platform|darwin|linux|win32|arm64|x64/iu.test(name),
          `the launcher must not depend on an engine platform package: ${name}`);
      }
    }
    const cacheBefore = digestTree(join(root, "npm-cache"));
    const installedBefore = digestTree(installed);

    // The engine arrives as a separate host delivery, never inside the package.
    // The callback keeps the fixture spawn portable on Windows.
    const delivery = createEngineFixture(() => {});
    const deliveryBefore = digestTree(delivery.root);

    const launcher = await import(pathToFileURL(join(installed, "dist", "index.js")).href) as typeof import("../dist/index.js");
    const dataDir = join(root, "data");
    mkdirSync(dataDir);
    const started: EngineProcess = await launcher.startEngine({
      executablePath: delivery.executablePath, dataDir, readyTimeoutMs: 15_000,
      config: { server: { deployment_mode: "single" }, auth: { allow_product_registration: false } },
    });
    engine = started;
    assert.equal(started.baseUrl, fixtureUrl);
    assert.ok(started.pid > 0);
    const report = readFixtureReport(join(dataDir, "fixture.json"));
    assert.equal(realpathSync(report.cwd), realpathSync(dataDir));
    const configPath = join(dataDir, "engine-config.json");
    assert.deepEqual(JSON.parse(readFileSync(configPath, "utf8")), {
      server: { deployment_mode: "single", port: 0 }, auth: { allow_product_registration: false },
    });
    if (process.platform !== "win32") {
      assert.equal(statSync(configPath).mode & 0o777, 0o600, "the cold deployment config must stay private");
    }
    assert.deepEqual(await started.stop(), { how: "terminated", code: 0 });
    engine = undefined;

    // Runtime data stays in the caller's data root; everything else is untouched.
    assert.ok(existsSync(join(dataDir, "fixture.json")), "engine data must stay in the caller's data directory");
    assert.deepEqual(digestTree(installed), installedBefore, "the cold start wrote into the installed SDK package");
    assert.deepEqual(digestTree(join(root, "npm-cache")), cacheBefore, "runtime data reached the npm cache");
    assert.deepEqual(digestTree(delivery.root), deliveryBefore, "the cold start modified the delivered engine");
    assert.deepEqual(digestTree(join(packageRoot, "dist")), developmentBefore, "packing or running modified the development tree");
  } finally {
    await engine?.stop();
    rmSync(root, { recursive: true, force: true });
  }
});
