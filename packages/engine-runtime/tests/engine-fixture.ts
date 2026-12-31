import childProcess, { type ChildProcess, type SpawnOptions } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, mock } from "node:test";
import { fileURLToPath } from "node:url";

export const fixtureUrl = "http://127.0.0.1:32769";

/** The fixture Engine: a path that, started, runs the fixture script through Node and reports where
 * it was started. POSIX gets a script with a shebang, a real executable. Windows runs no script as an
 * executable: there the file is a stand-in a test can copy, digest, overwrite and delete, and every
 * start of it, or of a copy a test registers under `aliases`, runs the script instead. */
export function createEngineFixture(onSplitReadySpawn?: (child: ChildProcess) => void) {
  const root = mkdtempSync(join(realpathSync(tmpdir()), "sdk runtime fixture "));
  const script = fileURLToPath(new URL("./engine-fixture.cjs", import.meta.url));
  const windows = process.platform === "win32";
  const executablePath = join(root, windows ? "fixture.exe" : "fixture");
  // Paths that stand for this fixture once copied elsewhere (a platform package's bin entry, a host's
  // designated copy). A registered path that is gone is started for real, so the operating system's
  // error is what the caller sees.
  const aliases: string[] = [];
  after(() => rmSync(root, { recursive: true, force: true }));

  if (!windows) {
    const quote = (arg: string) => "'" + arg.replaceAll("'", "'\\''") + "'";
    writeFileSync(executablePath, `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(script)} "$@"\n`, { mode: 0o700 });
  } else {
    writeFileSync(executablePath, `${script}\n`);
  }

  if (windows || onSplitReadySpawn) {
    // Windows needs a Node executable to run the fixture script. The split
    // fixture also needs a test-controlled stdin pipe on every platform.
    const { spawn } = childProcess;
    const patched = mock.method(childProcess, "spawn", (file: string, args: string[], options: SpawnOptions) => {
      const stands = file === executablePath || aliases.includes(file);
      if (!stands || !existsSync(file)) return spawn(file, args, options);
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

  return { root, executablePath, aliases };
}

export function readFixtureReport(path: string): {
  args: string[];
  cwd: string;
  deployment: string | null;
  deploymentId: string | null;
} {
  return JSON.parse(readFileSync(path, "utf8"));
}
