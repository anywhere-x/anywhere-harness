/* @proves RT-04 RT-07 DI-02 */
import test from "node:test";
import assert from "node:assert/strict";
import { join } from "node:path";

import { startEngine, type StartEngineOptions } from "../dist/index.js";
import { createEngineFixture, readFixtureReport } from "./engine-fixture.ts";

const { root, executablePath } = createEngineFixture();

test("launcher does not create a deployment identity for any profile", async () => {
  // The test file runs in its own Node process.
  delete process.env.ANYWHERE_DEPLOYMENT_ID;
  const profiles: StartEngineOptions[] = [{}, {}, { dataDir: join(root, "caller-data") }, { config: { server: {} } }];
  for (const [index, options] of profiles.entries()) {
    const reportPath = join(root, `seed-${index}.json`);
    const engine = await startEngine({ executablePath, ...options, env: { RUNTIME_FIXTURE_REPORT: reportPath } });
    try {
      assert.equal(readFixtureReport(reportPath).deploymentId, null);
    } finally {
      await engine.stop();
    }
  }
});
