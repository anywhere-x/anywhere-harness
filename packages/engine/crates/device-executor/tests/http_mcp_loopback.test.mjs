// @proves TL-23 TL-24 TL-25 TL-26 TL-28 TL-29 TL-30 DV-28 DV-30
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { isAbsolute } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const run = promisify(execFile);
const fixture = fileURLToPath(new URL('../src/local_ipc/mcp/http_loopback.mjs', import.meta.url));
const device = process.env.ANYWHERE_FIXED_MCP_DEVICE_BIN;
assert(device && isAbsolute(device), 'Set ANYWHERE_FIXED_MCP_DEVICE_BIN to the built Device executable');

for (const mode of ['local', 'local-baseline', 'reverse']) {
  test(`Device HTTP MCP over ${mode}`, async () => {
    await run(process.execPath, [fixture, mode, device], { timeout: 40_000 });
  });
}
