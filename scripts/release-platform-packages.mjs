#!/usr/bin/env node
// Stage, check and pack the platform packages for built binaries: one tarball per role per target.
//
// This is the one packaging step every release path goes through, so that no path packs a binary
// the staging script did not check. For each target it runs, per role:
//
//   scripts/stage-native-artifacts.mjs --<role>-only   (header, target, execute bit, glibc guard)
//   scripts/pack-<role>-platform.mjs                 (manifest, npm pack, tarball inventory)
//
// exactly as `npm run pack:engine` and `npm run pack:device` do, into directories of its own.
// Nothing here is a second implementation of a check: a binary the guard refuses stops this
// script, because the staging script exits non-zero and nothing is packed.
//
// Usage: node scripts/release-platform-packages.mjs --native-dir <dir> --out-dir <empty-dir> --target <triple>...
//        npm run release:platforms -- --native-dir <dir> --out-dir <dir> --target <triple>...
import { mkdirSync, readdirSync } from "node:fs";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { TARGETS } from "./build-native.mjs";
import { packDevicePlatform } from "./pack-device-platform.mjs";
import { packEnginePlatform } from "./pack-engine-platform.mjs";
import { stageNativeArtifacts } from "./stage-native-artifacts.mjs";

const root = resolve(import.meta.dirname, "..");
const usage = "Usage: node scripts/release-platform-packages.mjs --native-dir <dir> --out-dir <empty-dir> --target <triple>...";
const roles = Object.freeze({
  engine: Object.freeze({ pack: packEnginePlatform, flag: "--engine-only", dir: "--engine-dir" }),
  device: Object.freeze({ pack: packDevicePlatform, flag: "--device-only", dir: "--device-dir" }),
});

function requireCondition(condition, message) {
  if (!condition) throw new Error(message);
}

/** One `<out>/<target>-<role>/` holding the package directory and its tarball. */
function packageDirectory(out, target, role) {
  const directory = join(out, `${target}-${role}`);
  mkdirSync(directory, { recursive: true });
  return directory;
}

/**
 * For each target, for the engine and then the device: stage the binary from
 * `<native>/<target>/`, which is where scripts/build-native.mjs puts it, and pack it. Returns
 * one entry per tarball. The staging directory and the pack directory are fresh each, so a
 * previous run's manifest can never be read as this run's.
 */
export function releasePlatformPackages({ nativeDir, outDir, targets, npm }) {
  requireCondition(nativeDir, "--native-dir is required");
  requireCondition(outDir, "--out-dir is required");
  requireCondition(Array.isArray(targets) && targets.length > 0, `--target is required: one of ${Object.keys(TARGETS).join(", ")}`);
  for (const target of targets) requireCondition(Object.hasOwn(TARGETS, target), `Unsupported target ${JSON.stringify(target)}; build-native.mjs builds ${Object.keys(TARGETS).join(", ")}`);
  const native = resolve(nativeDir);
  const out = resolve(outDir);
  mkdirSync(out, { recursive: true });
  requireCondition(readdirSync(out).length === 0, "--out-dir must be empty");
  const npmArgs = npm ? ["--npm", npm] : [];
  const packed = [];
  for (const target of targets) {
    for (const [role, { pack, flag, dir }] of Object.entries(roles)) {
      const binaryDir = join(native, target);
      const directory = packageDirectory(out, target, role);
      const staging = join(directory, "stage");
      const packOut = join(directory, "package");
      mkdirSync(staging);
      mkdirSync(packOut);
      // --engine-root . names this tree as the source of the version and the protocol the
      // manifest states, as `npm run pack:<role>` does.
      stageNativeArtifacts([flag, dir, binaryDir, "--staging-dir", staging, "--target", target, "--engine-root", root]);
      const result = pack(["--staging-dir", staging, "--out-dir", packOut, ...npmArgs]);
      packed.push({ role, target, platform: result.platform, arch: result.arch, name: result.name, version: result.version, tarball: result.tarball });
    }
  }
  return packed;
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  if (args.length === 1 && args[0] === "--help") {
    console.log(usage);
  } else {
    try {
      const { values } = parseArgs({ args, options: {
        "native-dir": { type: "string" }, "out-dir": { type: "string" },
        target: { type: "string", multiple: true }, npm: { type: "string" },
      } });
      const npm = values.npm ?? process.env.npm_execpath;
      const packed = releasePlatformPackages({ nativeDir: values["native-dir"], outDir: values["out-dir"], targets: values.target, npm });
      for (const item of packed) console.log(`${item.name}@${item.version}  ${item.tarball}`);
      console.log(`${packed.length} package(s)`);
    } catch (error) {
      console.error(`[release-platform-packages] ${error.message}\n${usage}`);
      process.exitCode = 1;
    }
  }
}
