/* @proves RT-05 RT-06 RT-07 RT-08
 * @scenario runtime-stop-cleanup@6a9e8b26e2bf8392
 */
import test from "node:test";
import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { once } from "node:events";
import { join } from "node:path";

import { startEngine, stopEngine } from "../dist/index.js";
import { createEngineFixture, fixtureUrl, readFixtureReport } from "./engine-fixture.ts";

const { root, executablePath } = createEngineFixture();

for (const scenario of ["exited", "killed", "concurrent", "forced"]) {
  test(`stop preserves the actual exit result and cleans the private data directory: ${scenario}`, async () => {
    const reportPath = join(root, `${scenario}.json`);
    const engine = await startEngine({
      executablePath,
      config: { server: {} },
      stopTimeoutMs: scenario === "forced" ? 50 : undefined,
      env: {
        RUNTIME_FIXTURE_REPORT: reportPath,
        ...(scenario === "forced" ? { RUNTIME_FIXTURE_MODE: "ignore-shutdown" } : {}),
      },
    });
    try {
      assert.equal(engine.baseUrl, fixtureUrl);
      const { cwd } = readFixtureReport(reportPath);
      assert.ok(existsSync(join(cwd, "engine-config.json")));
      if (scenario === "exited" || scenario === "killed") {
        const exited = once(engine.child, "exit");
        if (scenario === "exited" && process.platform === "win32") engine.child.stdin!.end("shutdown\n");
        else engine.child.kill(scenario === "killed" ? "SIGKILL" : "SIGTERM");
        await exited;
      }
      const results = scenario === "concurrent"
        ? await Promise.all([stopEngine(engine), engine.stop()])
        : [await engine.stop()];
      const killed = scenario === "killed" || scenario === "forced";
      const expected = { how: killed ? "killed" : "terminated", code: killed ? null : 0 };
      for (const result of results) assert.deepEqual(result, expected);
      assert.deepEqual(await engine.stop(), expected);
      assert.equal(existsSync(cwd), false, "private temporary config survived stop");
    } finally {
      await engine.stop();
    }
  });
}
