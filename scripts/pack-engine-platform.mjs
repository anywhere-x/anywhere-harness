#!/usr/bin/env node
// Build the Engine npm platform package from a staging directory that
// scripts/stage-native-artifacts.mjs already verified (real Mach-O/ELF/PE
// header, entry point, execute bit, same platform for all artifacts, SHA-256).
//
// The package carries only the Engine: its executable, the platform os/cpu,
// the Rust crate version and the executable's SHA-256. Like the Device platform
// package it declares no dependency of any kind and exposes no `bin`: the
// executable is reached through the entry package `@anywhere-x/engine`, which
// lists this package as an optional dependency and resolves it by platform.
//
// Usage: node scripts/pack-engine-platform.mjs --staging-dir <dir> --out-dir <empty-dir>
import { lstatSync, mkdirSync, readdirSync } from "node:fs";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { inspectNativeArtifact } from "./stage-native-artifacts.mjs";
import {
  allTargets, copyExecutable, digestFile, directory, executableName, npmPack, platforms, readBounded, readStagingManifest,
  regularFile, requireCondition, rollback, writeNew,
} from "./native-platform-package.mjs";

const root = resolve(import.meta.dirname, "..");
const scope = "@anywhere-x";
// The package carries the Engine only; `anywhere-<role>` is how stage-native-artifacts.mjs names its artifacts.
const role = "engine";
const manifestName = "manifest.json";
// The npm version every @anywhere-x package shares. The staged Rust crate version must equal it:
// the platform package, the entry package and the launcher are released as one set.
const npmVersionFile = join(root, "packages", "engine-runtime", "package.json");
const usage = "Usage: node scripts/pack-engine-platform.mjs --staging-dir <dir> --out-dir <empty-dir> [--npm <npm-cli-js>]";

function packageName(platform, arch) {
  return `${scope}/engine-${platform}-${arch}`;
}

/** The repository's npm version: the one the launcher declares, which every platform package must match. */
function npmVersion() {
  const stat = regularFile(npmVersionFile, "packages/engine-runtime/package.json");
  const { version } = JSON.parse(readBounded(npmVersionFile, stat, 16384, "packages/engine-runtime/package.json").toString("utf8"));
  requireCondition(typeof version === "string" && /^\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?$/u.test(version),
    "packages/engine-runtime/package.json must declare a semantic version");
  return version;
}

/**
 * Re-verify the Engine entry of the staging manifest against the real file and the repository's
 * npm version. The target is established by the executable's own header, not by the manifest:
 * the manifest may only claim the platform the binary proves it is.
 */
function readStaging(staging, manifest, version) {
  const { platform, arch } = manifest;
  const name = executableName(role, platform, arch);
  const { engine } = manifest;
  requireCondition(engine && typeof engine === "object" && engine.path === `bin/${name}`,
    `staging manifest must carry the Engine at bin/${name}`);
  requireCondition(typeof engine.version === "string" && /^\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?$/u.test(engine.version),
    "staging manifest must carry a semantic Engine version");
  requireCondition(engine.version === version,
    `staged Engine version ${engine.version} differs from the npm version ${version} declared by packages/engine-runtime/package.json`);
  requireCondition(typeof engine.sha256 === "string" && /^[0-9a-f]{64}$/u.test(engine.sha256),
    "staging manifest must carry a lowercase hexadecimal Engine SHA-256");

  // The staging script's own header, suffix and permission checks decide what this file is.
  inspectNativeArtifact(join(staging.path, "bin"), role, { platform, arch });
  const sha256 = digestFile(join(staging.path, "bin", name));
  requireCondition(sha256 === engine.sha256, `${name}: staged executable does not match the manifest SHA-256`);
  return { name, platform, arch, version: engine.version, sha256 };
}

function publish(out, engine) {
  const { platform, arch, name, sha256 } = engine;
  const created = [];
  const ownsOutput = () => sameFileOwned(out);
  try {
    requireCondition(ownsOutput() && readdirSync(out.path).length === 0, "--out-dir must remain empty until publication");
    const copied = copyExecutable(out, join(engine.stagingPath, "bin", name), name, sha256);
    created.push(...copied.created);
    const pkg = {
      name: packageName(platform, arch), version: engine.version,
      description: "Rust anywhere engine executable for this platform (RT-02)",
      license: "MIT",
      repository: { type: "git", url: "https://github.com/anywhere-x/anywhere-harness.git", directory: "packages/engine" },
      os: [platform], cpu: [arch],
      files: ["bin", manifestName, "package.json"],
      publishConfig: { access: "public" },
    };
    writeNew(join(out.path, "package.json"), 0o644, `${JSON.stringify(pkg, null, 2)}\n`, created);
    // The manifest carries the Engine entry only: a Device may be staged beside it, but this
    // package does not ship it and must not claim it.
    const manifest = { schema_version: 1, platform, arch, engine: { path: `bin/${name}`, version: engine.version, sha256 } };
    writeNew(join(out.path, manifestName), 0o644, `${JSON.stringify(manifest, null, 2)}\n`, created);
    return created;
  } catch (error) {
    rollback(out, created, error);
    throw error;
  }
}

function sameFileOwned(out) {
  const current = lstatSync(out.path, { throwIfNoEntry: false });
  return current && current.dev === out.stat.dev && current.ino === out.stat.ino;
}

export function packEnginePlatform(args) {
  const { values, tokens } = parseArgs({ args, tokens: true, options: {
    "staging-dir": { type: "string" }, "out-dir": { type: "string" }, npm: { type: "string" },
  } });
  requireCondition(new Set(tokens.map((token) => token.name)).size === tokens.length, "duplicate option");
  const staging = directory(values["staging-dir"], "--staging-dir");
  const out = directory(values["out-dir"], "--out-dir", { allowMissing: true });
  if (out.missing) {
    mkdirSync(out.path, { mode: 0o700, recursive: true });
    out.stat = lstatSync(out.path);
    out.missing = false;
  }
  requireCondition(readdirSync(out.path).length === 0, "--out-dir must be empty");

  // The staging manifest is untrusted input: bounded, non-symlinked, and never the source of truth for the target.
  const staged = readStagingManifest(staging);
  const engine = readStaging(staging, staged, npmVersion());
  const name = packageName(engine.platform, engine.arch);
  const created = publish(out, { ...engine, stagingPath: staging.path });
  let packed;
  try {
    packed = npmPack(out, { identity: { name, version: engine.version, platform: engine.platform },
      expected: [`bin/${engine.name}`, manifestName, "package.json"], executable: `bin/${engine.name}` }, values.npm);
  } catch (error) {
    // A refused tarball leaves no half-package behind: the same rollback the publish step uses.
    rollback(out, created, error);
    throw error;
  }
  const tarball = join(out.path, packed.filename);
  requireCondition(regularFile(tarball, "tarball"), "npm pack did not produce the tarball inside --out-dir");
  return { name, version: engine.version, platform: engine.platform, arch: engine.arch, sha256: engine.sha256,
    directory: out.path, tarball };
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  if (args.length === 1 && args[0] === "--help") {
    console.log(usage);
  } else {
    try {
      console.log(JSON.stringify(packEnginePlatform(args), null, 2));
    } catch (error) {
      console.error(`[pack-engine-platform] ${error.message}\n${usage}`);
      process.exitCode = 1;
    }
  }
}
