#!/usr/bin/env node
// Build and pack the seven library packages: the workspace packages that are not a platform package.
//
// A release publishes nineteen packages, not twelve: the twelve platform packages carry the binaries,
// and the seven library packages carry everything the product imports. The version of one is the
// version of all, so one release publishes them together, and this is the one step that packs the
// seven.
//
// Why this does not run the root `npm ci`. The root workspace's entry packages depend on the platform
// packages, and a root install resolves those against the registry: it downloads the previous
// release's binaries, or, on a platform that was never published, nothing. A build that must first
// download the previous release cannot publish the next one, and a release that depends on what the
// registry happens to hold is not reproducible from its tag. Each library package is instead given
// its own install, which resolves its `@anywhere-x` dependencies to the workspace siblings, and is
// built in dependency order:
//
//   device-protocol -> engine-sdk -> { engine-runtime, conversation-data -> conversation-skeleton }
//
// `engine` and `device` are source only and are not built. Every tarball is packed by npm itself
// (`npm pack --ignore-scripts`), straight into --out-dir, so what the registry receives is what npm
// would pack for that package and nothing a script of ours has rearranged.
//
// Usage: node scripts/pack-library-packages.mjs --out-dir <empty-dir> [--npm <npm-cli-js>] [--skip-install]
//   --skip-install  each package's dependencies are already installed (a developer machine); build and pack only.
import { existsSync, mkdirSync, readdirSync, readFileSync } from "node:fs";
import { spawnSync } from "node:child_process";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const root = fileURLToPath(new URL("..", import.meta.url));
/** The library packages in build order: a package is listed after everything it depends on. */
export const LIBRARY_PACKAGES = Object.freeze([
  { name: "device-protocol", build: true },
  { name: "engine-sdk", build: true },
  { name: "engine-runtime", build: true },
  { name: "conversation-data", build: true },
  { name: "conversation-skeleton", build: true },
  { name: "engine", build: false },
  { name: "device", build: false },
]);
const usage = "Usage: node scripts/pack-library-packages.mjs --out-dir <empty-dir> [--npm <npm-cli-js>] [--skip-install]";

// Throws only when the condition fails, and only then reads the message (the release scripts' convention).
function requireCondition(condition, message) {
  if (!condition) throw new Error(typeof message === "function" ? message() : message);
}

function run(command, args, cwd) {
  const env = { ...process.env, npm_config_update_notifier: "false", NO_COLOR: "1", CI: "true" };
  const result = spawnSync(command, args, { cwd, encoding: "utf8", env, stdio: ["ignore", "pipe", "pipe"] });
  return { status: result.status ?? 1, stdout: (result.stdout ?? "").replace(/\u001b\[[0-9;]*m/gu, ""), stderr: (result.stderr ?? "").replace(/\u001b\[[0-9;]*m/gu, "") };
}

/** The npm CLI to pack with: --npm when given, else npm's own lifecycle variable. Refused when neither is set. */
function npmCli(npm) {
  const cli = npm ?? process.env.npm_execpath;
  requireCondition(cli && existsSync(cli), "npm pack requires --npm <npm-cli-js> or the npm lifecycle variable npm_execpath; run through `npm run pack:libraries -- ...`");
  return cli;
}

/**
 * Install each library package's own dependencies where asked to, build the ones that have a build,
 * and pack all seven into a fresh `outDir`. Returns one entry per tarball, in LIBRARY_PACKAGES order.
 * `run` is injectable for tests; the default spawns the real commands.
 */
export function packLibraryPackages({ outDir, npm, skipInstall = false, run: runImpl = run }) {
  requireCondition(outDir, "--out-dir is required");
  const out = resolve(outDir);
  mkdirSync(out, { recursive: true });
  requireCondition(readdirSync(out).length === 0, "--out-dir must be empty");
  const cli = npmCli(npm);
  const packed = [];
  for (const { name, build } of LIBRARY_PACKAGES) {
    const dir = join(root, "packages", name);
    const manifest = JSON.parse(readFileSync(join(dir, "package.json"), "utf8"));
    requireCondition(manifest.name === `@anywhere-x/${name}`, () => `${dir} is ${manifest.name}, not @anywhere-x/${name}`);
    if (!skipInstall) {
      // --ignore-scripts: a dependency's install script is not this release's to run. The package's own
      // build runs on the next line, on purpose, and only for a package that has one.
      const installed = runImpl(process.execPath, [cli, "install", "--no-audit", "--no-fund", "--ignore-scripts"], dir);
      requireCondition(installed.status === 0, () => `npm install for ${name} failed (exit ${installed.status})\n${installed.stderr.trim()}`);
    }
    if (build) {
      const built = runImpl(process.execPath, [cli, "run", "build"], dir);
      requireCondition(built.status === 0, () => `the build of ${name} failed (exit ${built.status})\n${(built.stderr || built.stdout).trim().slice(-2000)}`);
    }
    // `npm pack --json` prints one JSON document: the tarball's name, size, shasum and file list.
    const result = runImpl(process.execPath, [cli, "pack", "--json", "--ignore-scripts", "--pack-destination", out], dir);
    requireCondition(result.status === 0, () => `npm pack for ${name} failed (exit ${result.status})\n${result.stderr.trim()}`);
    const [entry] = JSON.parse(result.stdout);
    requireCondition(entry && entry.filename && existsSync(join(out, entry.filename)), () => `npm pack for ${name} named no tarball in ${out}`);
    packed.push({ name: entry.name, version: entry.version, tarball: join(out, entry.filename), filename: entry.filename, files: entry.entryCount });
  }
  return packed;
}

function main() {
  const { values } = parseArgs({ args: process.argv.slice(2), options: {
    "out-dir": { type: "string" }, npm: { type: "string" }, "skip-install": { type: "boolean", default: false },
  } });
  try {
    const packed = packLibraryPackages({ outDir: values["out-dir"], npm: values.npm, skipInstall: values["skip-install"] });
    for (const item of packed) console.log(`${item.name}@${item.version}  ${item.files} files  ${item.tarball}`);
    console.log(`${packed.length} package(s)`);
  } catch (error) {
    console.error(`[pack-library-packages] ${error.message}\n${usage}`);
    process.exit(1);
  }
}

if (process.argv[1] && dirname(process.argv[1]) === dirname(fileURLToPath(import.meta.url)) && process.argv[1].endsWith("pack-library-packages.mjs")) main();
export { usage, root };
