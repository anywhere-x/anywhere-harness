/* @proves RT-02 RT-07
 * @scenario runtime-package-source-only@7a4bdd15f83dff88
 */
import test from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { spawnSync } from "node:child_process";
import { cpSync, existsSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, relative } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const packageRoot = dirname(dirname(fileURLToPath(import.meta.url)));

for (const key of Object.keys(process.env)) {
  if (key.startsWith("ANYWHERE_")) delete process.env[key];
}

// A decoy engine binary carrying real Mach-O magic bytes.
const machoHeader = Buffer.alloc(64);
machoHeader.writeUInt32LE(0xfeedfacf, 0);
machoHeader.writeUInt32LE(0x0100000c, 4);

function write(path: string, contents: string | Buffer, mode?: number): void {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, contents, mode === undefined ? undefined : { mode });
}

function digestTree(root: string): Map<string, string> {
  const files = new Map<string, string>();
  function walk(directory: string): void {
    for (const entry of readdirSync(directory).sort()) {
      const path = join(directory, entry);
      const name = relative(root, path).split("\\").join("/");
      const stat = lstatSync(path);
      if (stat.isSymbolicLink()) files.set(name, `symlink`);
      else if (stat.isDirectory()) walk(path);
      else files.set(name, createHash("sha256").update(readFileSync(path)).digest("hex"));
    }
  }
  walk(root);
  return files;
}

function pack(packageDir: string, root: string): { filename: string; files: { path: string }[] } {
  const packed = join(root, "packed");
  mkdirSync(packed);
  const npmConfig = join(root, "npmrc");
  writeFileSync(npmConfig, "");
  const packArgs = ["pack", "--json", "--offline", "--ignore-scripts", "--pack-destination", packed];
  const npmCli = process.env.npm_execpath;
  if (process.platform === "win32") assert.ok(npmCli, "Windows package test must inherit npm_execpath from the test runner");
  const result = spawnSync(npmCli ? process.execPath : "npm", npmCli ? [npmCli, ...packArgs] : packArgs, {
    cwd: packageDir, encoding: "utf8", timeout: 30000,
    env: { ...process.env, npm_config_cache: join(root, "npm-cache"), npm_config_userconfig: npmConfig },
  });
  assert.ifError(result.error);
  assert.equal(result.status, 0, result.stderr || "local offline npm pack failed");
  const packedInfo = Object.values(JSON.parse(result.stdout));
  assert.equal(packedInfo.length, 1, "npm pack must describe exactly one package");
  return packedInfo[0] as { filename: string; files: { path: string }[] };
}

test("a checkout littered with engines, databases, locks and caches packs none of them", { timeout: 60_000 }, () => {
  const root = mkdtempSync(join(realpathSync(tmpdir()), "runtime source only "));
  try {
    const sandbox = join(root, "package");
    mkdirSync(sandbox);
    cpSync(join(packageRoot, "package.json"), join(sandbox, "package.json"));
    cpSync(join(packageRoot, "README.md"), join(sandbox, "README.md"));
    cpSync(join(packageRoot, "dist"), join(sandbox, "dist"), { recursive: true });
    const litter: Record<string, string | Buffer> = {
      "anywhere-engine": machoHeader,
      "anywhere-engine.exe": machoHeader,
      "engine.db": "fixture database bytes",
      "engine.db-wal": "fixture wal bytes",
      "engine.db-shm": "fixture shm bytes",
      "node-local.lock": "fixture lock",
      "__pycache__/launcher.pyc": "fixture bytecode",
      ".env": "fixture environment",
      "private.pem": "fixture key file",
      "debug.log": "fixture log",
      "cache/sessions.json": "fixture runtime state",
      "engine/bin/anywhere-engine": machoHeader,
      "engine/manifest.json": "{\"schema_version\":1}",
    };
    for (const [name, contents] of Object.entries(litter)) {
      write(join(sandbox, name), contents, name.startsWith("anywhere-engine") || name.startsWith("engine/bin/") ? 0o755 : undefined);
    }
    const litterBefore = digestTree(sandbox);
    const info = pack(sandbox, root);
    for (const file of info.files) {
      assert.ok(file.path === "package.json" || file.path === "README.md" || file.path.startsWith("dist/"),
        `npm archive contains an unexpected top-level input: ${file.path}`);
    }
    for (const name of Object.keys(litter)) {
      assert.ok(!info.files.some(file => file.path === name), `development state shipped into the archive: ${name}`);
    }
    // The development data itself survives packing untouched.
    assert.deepEqual(digestTree(sandbox), litterBefore);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("an installed package without a host-delivered engine refuses to start and materializes nothing", { timeout: 60_000 }, async () => {
  const root = mkdtempSync(join(realpathSync(tmpdir()), "runtime no engine "));
  try {
    const info = pack(packageRoot, root);
    const installed = join(root, "node_modules", "@anywhere-x", "engine-runtime");
    mkdirSync(installed, { recursive: true });
    // The system tar by its full path on Windows (GNU tar from Git Bash reads `C:` as a remote host).
    const tar = process.platform === "win32"
      ? join(process.env.SystemRoot ?? process.env.SYSTEMROOT ?? "C:\\Windows", "System32", "tar.exe") : "tar";
    const extracted = spawnSync(tar, ["-xzf", join(root, "packed", info.filename), "--strip-components=1", "-C", installed],
      { encoding: "utf8", timeout: 15000 });
    assert.equal(extracted.status, 0, "local npm archive extraction failed");
    const installedBefore = digestTree(installed);
    const launcher = await import(pathToFileURL(join(installed, "dist", "index.js")).href) as typeof import("../dist/index.js");
    const dataDir = join(root, "data");
    mkdirSync(dataDir);
    // No host designation and no platform package beside this installation: the error names both sources.
    await assert.rejects(launcher.startEngine({ dataDir }), /未指定引擎可执行文件路径.*executablePath.*@anywhere-x\/engine-<os>-<cpu>/u);
    assert.deepEqual(digestTree(installed), installedBefore, "the refused start still wrote into the installed package");
    const unexpected = readdirSync(root).filter(entry => !["data", "node_modules", "packed", "npm-cache", "npmrc"].includes(entry));
    assert.deepEqual(unexpected, [], "the refused start created unexpected state");
    assert.equal(readdirSync(dataDir).length, 0, "the refused start created data before having an engine");
    assert.equal(existsSync(join(installed, "engine")), false, "the package materialized an engine by itself");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
