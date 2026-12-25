import childProcess, { type ChildProcess, type SpawnOptions } from "node:child_process";
import { mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, mock } from "node:test";
import { fileURLToPath } from "node:url";

export const fixtureUrl = "http://127.0.0.1:32769";

export function createEngineFixture(onSplitReadySpawn?: (child: ChildProcess) => void) {
  const root = mkdtempSync(join(realpathSync(tmpdir()), "sdk runtime fixture "));
  const script = fileURLToPath(new URL("./engine-fixture.cjs", import.meta.url));
  const windows = process.platform === "win32";
  const executablePath = join(root, windows ? "fixture.exe" : "fixture");
  after(() => rmSync(root, { recursive: true, force: true }));

  if (!windows) {
    const quote = (arg: string) => "'" + arg.replaceAll("'", "'\\''") + "'";
    writeFileSync(executablePath, `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(script)} "$@"\n`, { mode: 0o700 });
  }

  if (windows || onSplitReadySpawn) {
    // Windows needs a Node executable to run the fixture script. The split
    // fixture also needs a test-controlled stdin pipe on every platform.
    const { spawn } = childProcess;
    const patched = mock.method(childProcess, "spawn", (file: string, args: string[], options: SpawnOptions) => {
      if (file !== executablePath) return spawn(file, args, options);
      const split = options.env?.RUNTIME_FIXTURE_MODE === "split-ready";
      const child = spawn(
        windows ? process.execPath : file,
        windows ? [script, ...args] : args,
        split ? { ...options, stdio: ["pipe", "pipe", "pipe"] } : options,
      );
      if (split) onSplitReadySpawn?.(child);
      return child;
    });
    syncBuiltinESMExports();
    after(() => {
      patched.mock.restore();
      syncBuiltinESMExports();
    });
  }

  return { root, executablePath };
}

export function readFixtureReport(path: string): {
  args: string[];
  cwd: string;
  deployment: string | null;
  deploymentId: string | null;
} {
  return JSON.parse(readFileSync(path, "utf8"));
}
