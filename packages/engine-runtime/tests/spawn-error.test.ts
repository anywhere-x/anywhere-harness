/* @proves RT-03 RT-05 RT-07
 * @scenario runtime-spawn-error@09c30cdfe47fa74a
 * @scenario engine-runtime-missing-platform@7c4158249063865e
 */
import test from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const launcher = new URL("../dist/index.js", import.meta.url).href;
for (const ownedData of [false, true]) {
  test(`missing explicit executable rejects without crashing its host (${ownedData ? "caller data" : "automatic data"})`, () => {
    const root = mkdtempSync(join(tmpdir(), "runtime-spawn-error-"));
    try {
      const temporary = join(root, "temporary");
      mkdirSync(temporary);
      const script = `import { startEngine } from ${JSON.stringify(launcher)};
import { existsSync, mkdirSync, readdirSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
const supplied = ${ownedData};
const dataDir = join(process.cwd(), 'caller-data');
const executablePath = join(process.cwd(), 'missing-engine.exe');
if (supplied) { mkdirSync(dataDir); writeFileSync(join(dataDir, 'retained.fixture'), 'keep'); }
let rejected = false;
try { await startEngine({ executablePath, ...(supplied ? {dataDir} : {}), config: {server: {}} }); }
catch(error) { rejected = error.code === 'ENOENT' && error.path === executablePath; }
console.log(JSON.stringify({ rejected, survived: true,
  automaticDirectories: readdirSync(tmpdir()).filter(name => name.startsWith('anywhere-')).length,
  retained: existsSync(join(dataDir, 'retained.fixture')) }));`;
      const result = spawnSync(process.execPath, ["--input-type=module", "--eval", script], {
        cwd: root, encoding: "utf8", timeout: 20000, windowsHide: true,
        env: {
          ...process.env,
          ANYWHERE_ENGINE_BIN: process.execPath,
          TMPDIR: temporary,
          TMP: temporary,
          TEMP: temporary,
        },
      });
      assert.ifError(result.error);
      assert.equal(result.status, 0, result.stderr || "spawn failure must not terminate the host");
      const report = JSON.parse(result.stdout);
      assert.equal(report.rejected, true, "the original spawn ENOENT must be observable by the caller");
      assert.equal(report.survived, true);
      assert.equal(report.automaticDirectories, 0, "spawn failure left automatic private config behind");
      assert.equal(report.retained, ownedData, "spawn cleanup removed caller-owned files");
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
}
