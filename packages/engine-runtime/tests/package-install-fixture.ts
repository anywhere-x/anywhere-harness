import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { lstatSync, mkdirSync, readFileSync, readlinkSync, readdirSync, writeFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";

export const packageRoot = dirname(dirname(fileURLToPath(import.meta.url)));

/** The tar that extracts a local archive. On Windows the system copy by its full path, as
 * `scripts/host-tools.mjs` names it: under Git Bash the PATH puts GNU tar first, and that tar reads
 * the `C:` of an archive path as a remote host. On every other host the name is the program. */
export const tar = process.platform === "win32"
  ? join(process.env.SystemRoot ?? process.env.SYSTEMROOT ?? "C:\\Windows", "System32", "tar.exe")
  : "tar";

export function digestTree(root: string): Map<string, string> {
  const files = new Map<string, string>();
  function walk(directory: string): void {
    for (const entry of readdirSync(directory).sort()) {
      const path = join(directory, entry);
      const name = relative(root, path).split("\\").join("/");
      const stat = lstatSync(path);
      if (stat.isSymbolicLink()) {
        files.set(name, `symlink:${readlinkSync(path)}`);
      } else if (stat.isDirectory()) {
        walk(path);
      } else {
        files.set(name, createHash("sha256").update(readFileSync(path)).digest("hex"));
      }
    }
  }
  walk(root);
  return files;
}

export function packRuntime(root: string): { filename: string; files: { path: string }[] } {
  const packed = join(root, "packed");
  mkdirSync(packed);
  const npmConfig = join(root, "npmrc");
  writeFileSync(npmConfig, "");
  const packArgs = ["pack", "--json", "--offline", "--ignore-scripts", "--pack-destination", packed];
  const npmCli = process.env.npm_execpath;
  if (process.platform === "win32") assert.ok(npmCli, "Windows package test must inherit npm_execpath from the test runner");
  const result = spawnSync(npmCli ? process.execPath : "npm", npmCli ? [npmCli, ...packArgs] : packArgs, {
    cwd: packageRoot, encoding: "utf8", timeout: 30_000,
    env: { ...process.env, npm_config_cache: join(root, "npm-cache"), npm_config_userconfig: npmConfig },
  });
  assert.ifError(result.error);
  assert.equal(result.status, 0, result.stderr || "local offline npm pack failed");
  const packedInfo = Object.values(JSON.parse(result.stdout));
  assert.equal(packedInfo.length, 1, "npm pack must describe exactly one package");
  return packedInfo[0] as { filename: string; files: { path: string }[] };
}

export function extractRuntime(root: string, filename: string): string {
  const installed = join(root, "node_modules", "@anywhere-x", "engine-runtime");
  mkdirSync(installed, { recursive: true });
  // System tar can misread non-ASCII command-line paths on Windows. Pass
  // the Unicode temporary root to the OS as cwd and use relative operands.
  const extracted = spawnSync(tar, ["-xzf", join("packed", filename), "--strip-components=1", "-C", relative(root, installed)],
    { cwd: root, encoding: "utf8", timeout: 15_000 });
  assert.ifError(extracted.error);
  assert.equal(extracted.status, 0, extracted.stderr || "local npm archive extraction failed");
  return installed;
}
