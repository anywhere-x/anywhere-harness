/* The engine under test reaches this file only through ANYWHERE_TEST_ENGINE_BIN, which the suite
 * driver (scripts/test-engine.mjs) sets to the executable Cargo just built. It is a test-fixture
 * variable: the product never reads it, and no environment variable names an engine executable. */
import assert from "node:assert/strict";
import { once } from "node:events";
import { access, copyFile, mkdir, mkdtemp, readdir, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, isAbsolute, join } from "node:path";
import { pathToFileURL } from "node:url";
import test from "node:test";
import type { EngineProcess, StartEngineOptions } from "@anywhere-x/engine-runtime";
import { digestTree, extractRuntime, packRuntime } from "./package-install-fixture.ts";

assert.equal(process.platform, "win32", "the inherited runtime pipe requires a Windows test host");

// @scenario windows-engine-runtime@b3327a0d910f8865
test("installed Windows SDK runtime stops on the shutdown frame and parent pipe EOF", { timeout: 60_000 }, async () => {
  const binary = process.env.ANYWHERE_TEST_ENGINE_BIN;
  assert.ok(binary && isAbsolute(binary), "Set ANYWHERE_TEST_ENGINE_BIN to an absolute path to the built Windows engine");
  for (const key of Object.keys(process.env)) {
    if (/^(ANYWHERE_|PG|MYSQL_)/iu.test(key)) delete process.env[key];
  }
  const temporary = await mkdtemp(join(await realpath(tmpdir()), "Anywhere 安装验证 "));
  let engine: EngineProcess | undefined;
  try {
    const packed = extractRuntime(temporary, packRuntime(temporary).filename);
    const packageBefore = digestTree(packed);
    const delivery = join(temporary, "引擎 安装目录");
    await mkdir(delivery);
    const executablePath = join(delivery, basename(binary));
    await copyFile(binary, executablePath);
    const launcher = await import(pathToFileURL(join(packed, "dist", "index.js")).href) as typeof import("../dist/index.js");
    const config: StartEngineOptions["config"] = {
      server: { deployment_mode: "single", host: "127.0.0.1", port: 0, local_devices: "deny" },
      components: { store: { type: "sqlite", config: { path: "runtime.db" } }, message_bus: { type: "in_process" } },
      auth: { allow_product_registration: false },
    };

    for (const stopWith of ["shutdown", "eof"] as const) {
      const dataDir = join(temporary, `${stopWith} 独立数据`);
      engine = await launcher.startEngine({ executablePath, dataDir, config });
      assert.equal(engine.child.spawnfile, executablePath);
      assert.ok(engine.child.spawnargs.includes("--parent-control"));
      assert.match(engine.baseUrl, /^http:\/\/127\.0\.0\.1:[1-9]\d*$/u);
      const health = await fetch(`${engine.baseUrl}/healthz`, { signal: AbortSignal.timeout(5_000) });
      assert.equal(health.status, 200);
      assert.deepEqual(await health.json(),
        { ok: true, store: "ok", components: { store: "sqlite" } });
      await access(join(dataDir, "runtime.db"));
      if (stopWith === "eof") {
        const ended = once(engine.child, "exit", { signal: AbortSignal.timeout(15_000) });
        engine.child.stdin!.end();
        assert.deepEqual(await ended, [0, null]);
      }
      assert.deepEqual(await engine.stop(), { how: "terminated", code: 0 });
      assert.equal(engine.child.exitCode, 0);
      engine = undefined;
    }

    const refusedRoot = join(temporary, "未创建的数据");
    await assert.rejects(launcher.startEngine({ dataDir: refusedRoot }), /StartEngineOptions\.executablePath.*@anywhere-x\/engine-<os>-<cpu>/u);
    await assert.rejects(access(refusedRoot), { code: "ENOENT" });
    assert.deepEqual(digestTree(packed), packageBefore);
    assert.deepEqual(await readdir(delivery), [basename(binary)]);
  } finally {
    try { await engine?.stop(); } finally { await rm(temporary, { recursive: true, force: true }); }
  }
});
