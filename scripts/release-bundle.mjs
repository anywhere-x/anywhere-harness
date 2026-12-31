#!/usr/bin/env node
// Assemble the nineteen tarballs of a release into one directory that is then read only, and
// verify such a directory before anything is published from it.
//
// A release is built once. `assemble` takes the directory the workflow laid its tarballs out in —
// the twelve platform packages as the three build jobs packed them, and the seven library
// packages — checks that they are exactly the nineteen at one version (RT-12), and writes
// `release-<version>/`:
//
//   <name>-<version>.tgz          the nineteen, copied in
//   manifest.json                 the version, and per package its name, version, file, shasum,
//                                 sha512, size and file count, in a fixed order
//   checksums.sha512              one `<sha512>  <file>` line per tarball, in manifest order
//   verification-report.json      what the checks found, and with --registry the publish plan
//
// `verify` reads such a directory back before a publish: the manifest is well-formed and names
// exactly the nineteen at one version, every file is there, every digest is the tarball's on disk,
// and checksums.sha512 agrees with the manifest. It prints the tarballs in manifest order, one
// per line, so the publisher is handed exactly what was verified. Nothing is published here.
//
// The tarballs are read, not trusted: name and version come from each tarball's own
// package/package.json, the shasum is the SHA-1 the registry reports back (dist.shasum), and the
// sha512 is for a person or a later run checking a copy of the bundle.
//
// Usage: node scripts/release-bundle.mjs assemble --packages <dir> --out-dir <release-<version>> [--source <json>]
//                                            [--registry <url> --npm <npm-cli-js>]
//        node scripts/release-bundle.mjs verify --bundle <release-<version>> [--source <json>]
import { createHash } from "node:crypto";
import { spawnSync } from "node:child_process";
import { copyFileSync, existsSync, mkdirSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { basename, join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { gunzipSync } from "node:zlib";

import { checkSource } from "./release-source.mjs";
import { TARGETS } from "./build-native.mjs";
import { LIBRARY_PACKAGES } from "./pack-library-packages.mjs";

const usage = [
  "Usage: node scripts/release-bundle.mjs assemble --packages <dir> --out-dir <release-<version>> [--source <json>] [--registry <url> --npm <npm-cli-js>]",
  "       node scripts/release-bundle.mjs verify --bundle <release-<version>> [--source <json>]",
].join("\n");

// Throws only when the condition fails, and only then reads the message (the release scripts' convention).
function requireCondition(condition, message) {
  if (!condition) throw new Error(typeof message === "function" ? message() : message);
}

/** The nineteen packages of a release, in the order the bundle lists them: the seven library
 * packages in build order, then the platform packages, the engine's before the device's, each in
 * TARGETS order. One entry per package; the tarball is `anywhere-x-<name>-<version>.tgz`. */
export const RELEASE_PACKAGES = Object.freeze([
  ...LIBRARY_PACKAGES.map(({ name }) => `anywhere-x-${name}`),
  ...["engine", "device"].flatMap(role => Object.values(TARGETS).map(({ platform, arch }) => `anywhere-x-${role}-${platform}-${arch}`)),
]);
/** The scoped package a tarball base names: `anywhere-x-engine-sdk` is `@anywhere-x/engine-sdk`. */
const packageName = (base) => `@anywhere-x/${base.replace(/^anywhere-x-/u, "")}`;
const manifestName = "manifest.json";
const checksumsName = "checksums.sha512";
const reportName = "verification-report.json";

/** The name a tarball file carries (`anywhere-x-engine-linux-x64`), without version and suffix. */
function tarballBase(filename) {
  return filename.replace(/-\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?\.tgz$/u, "");
}

/** The files of a tarball: every non-directory entry's path. Reads the ustar, pax and GNU-long-name
 * headers npm's tar writes; a tarball that is not a gzip of a tar is refused. */
export function tarballEntries(file) {
  let tar;
  try {
    tar = gunzipSync(readFileSync(file));
  } catch (error) {
    throw new Error(`${basename(file)}: not a gzip archive (${error.message})`);
  }
  const entries = [];
  let pendingLongName;
  let pendingPax;
  for (let offset = 0; offset + 512 <= tar.length;) {
    const header = tar.subarray(offset, offset + 512);
    if (header.every(byte => byte === 0)) break;
    const text = (start, end) => header.subarray(start, end).toString("utf8").replace(/\0.*$/su, "");
    const size = Number.parseInt(text(124, 136).trim(), 8) || 0;
    const type = text(156, 157);
    const body = tar.subarray(offset + 512, offset + 512 + size);
    offset += 512 + Math.ceil(size / 512) * 512;
    if (type === "L") { pendingLongName = body.toString("utf8").replace(/\0.*$/su, ""); continue; }
    if (type === "x") {
      // Each pax record is `<length> <key>=<value>\n`; only `path` and `linkpath` rename an entry.
      pendingPax = Object.assign(pendingPax ?? {}, Object.fromEntries(body.toString("utf8").split("\n").filter(Boolean).map((record) => {
        const pair = record.slice(record.indexOf(" ") + 1);
        return [pair.slice(0, pair.indexOf("=")), pair.slice(pair.indexOf("=") + 1)];
      })));
      continue;
    }
    if (type === "g") continue;
    const name = pendingLongName ?? pendingPax?.path ?? [text(345, 500), text(0, 100)].filter(Boolean).join("/");
    pendingLongName = undefined;
    pendingPax = undefined;
    if (type === "5" || name.endsWith("/")) continue;
    entries.push({ path: name, body });
  }
  return entries;
}

/** What a tarball says it is: read from its own package/package.json, with the digests of the file. */
export function describeTarball(file) {
  const bytes = readFileSync(file);
  const entries = tarballEntries(file);
  const manifest = entries.find(entry => entry.path === "package/package.json");
  requireCondition(manifest, () => `${basename(file)}: carries no package/package.json`);
  let pkg;
  try { pkg = JSON.parse(manifest.body.toString("utf8")); } catch (error) { throw new Error(`${basename(file)}: its package/package.json is not JSON (${error.message})`); }
  requireCondition(typeof pkg.name === "string" && typeof pkg.version === "string", () => `${basename(file)}: its package.json names no package and version`);
  return { name: pkg.name, version: pkg.version, filename: basename(file), shasum: createHash("sha1").update(bytes).digest("hex"),
    sha512: createHash("sha512").update(bytes).digest("hex"), size: bytes.length, files: entries.length };
}

/** The nineteen tarballs of `directory`, described and checked: exactly the expected names, one
 * version, each file named for the package it holds. A directory with anything else in it, or
 * without one of the nineteen, is refused here, before any file is written. */
export function readPackages(directory) {
  const files = readdirSync(directory).filter(file => file.endsWith(".tgz")).sort();
  const described = files.map(file => describeTarball(join(directory, file)));
  const byName = new Map(described.map(entry => [entry.name, entry]));
  const expected = new Set(RELEASE_PACKAGES.map(packageName));
  const missing = RELEASE_PACKAGES.filter(base => !byName.has(packageName(base)));
  requireCondition(missing.length === 0, () => `no tarball for ${missing.join(", ")}`);
  const extra = described.filter(entry => !expected.has(entry.name));
  requireCondition(extra.length === 0, () => `tarballs that are not among the nineteen: ${extra.map(entry => entry.filename).join(", ")}`);
  const versions = new Set(described.map(entry => entry.version));
  requireCondition(versions.size === 1, () => `the tarballs carry more than one version: ${[...versions].sort().join(", ")}`);
  const [version] = versions;
  for (const entry of described) {
    requireCondition(entry.filename === `${entry.name.replace("@", "").replace("/", "-")}-${version}.tgz`,
      () => `${entry.filename}: expected ${entry.name.replace("@", "").replace("/", "-")}-${version}.tgz for the package it holds`);
  }
  // The order of the bundle is fixed: RELEASE_PACKAGES, not the directory listing.
  return { version, packages: RELEASE_PACKAGES.map(base => byName.get(packageName(base))) };
}

/** The publish plan against a registry (`publish-packages.mjs --plan`), for the report: what the
 * registry holds for each package and whether the run would publish, replace or stop. */
function publishPlan({ registry, npm, files }) {
  const result = spawnSync(process.execPath, [resolve(import.meta.dirname, "publish-packages.mjs"), "--registry", registry,
    ...(npm ? ["--npm", npm] : []), "--plan", ...files], { encoding: "utf8", env: { ...process.env, npm_config_update_notifier: "false", NO_COLOR: "1" } });
  return { status: result.status ?? 1, output: `${result.stdout ?? ""}${result.stderr ?? ""}`.trim() };
}

/**
 * Write the bundle for the tarballs in `packagesDir` into `outDir`, which must not exist or be
 * empty, and return the manifest. `plan` is injectable for tests; the default asks the registry.
 */
export function assembleBundle({ packagesDir, outDir, registry, npm, source, plan = publishPlan }) {
  requireCondition(packagesDir, "--packages is required");
  requireCondition(outDir, "--out-dir is required");
  const out = resolve(outDir);
  mkdirSync(out, { recursive: true });
  requireCondition(readdirSync(out).length === 0, "--out-dir must be empty");
  const { version, packages } = readPackages(resolve(packagesDir));
  if (source !== undefined) checkSource(source, version);
  const checks = { nineteen: RELEASE_PACKAGES.length, one_version: version, expected_names: true };
  // The plan is asked before anything is written: a registry that cannot be read, or a tarball npm
  // would refuse, stops here with nothing on disk, the way a missing package does.
  let planned;
  if (registry) {
    requireCondition(/^https?:\/\//u.test(registry), "--registry must be an http(s) URL");
    planned = plan({ registry, npm, files: packages.map(entry => join(resolve(packagesDir), entry.filename)) });
    requireCondition(planned.status === 0, () => `the publish plan against ${registry} was refused (exit ${planned.status}):\n${planned.output}`);
  }
  for (const entry of packages) copyFileSync(join(resolve(packagesDir), entry.filename), join(out, entry.filename));
  const manifest = { schema_version: 1, version, source, created: new Date().toISOString(), packages };
  writeFileSync(join(out, manifestName), `${JSON.stringify(manifest, null, 2)}\n`, { flag: "wx" });
  writeFileSync(join(out, checksumsName), packages.map(entry => `${entry.sha512}  ${entry.filename}\n`).join(""), { flag: "wx" });
  const report = { checks, ...(planned ? { registry, plan_status: planned.status, plan: planned.output } : {}) };
  writeFileSync(join(out, reportName), `${JSON.stringify(report, null, 2)}\n`, { flag: "wx" });
  return manifest;
}

/**
 * Read a bundle back and refuse it unless it is whole: a well-formed manifest that names exactly
 * the nineteen at one version, each file present with the manifest's digests, and checksums.sha512
 * agreeing with the manifest. Returns the manifest; the tarballs are `join(bundle, package.filename)`.
 */
export function verifyBundle(bundleDir, expectedSource) {
  requireCondition(bundleDir, "--bundle is required");
  const bundle = resolve(bundleDir);
  const manifestPath = join(bundle, manifestName);
  requireCondition(existsSync(manifestPath), () => `${bundle} carries no ${manifestName}`);
  let manifest;
  try { manifest = JSON.parse(readFileSync(manifestPath, "utf8")); } catch (error) { throw new Error(`${manifestPath} is not JSON (${error.message})`); }
  requireCondition(manifest.schema_version === 1 && Array.isArray(manifest.packages), `${manifestPath} is not a release manifest`);
  requireCondition(manifest.packages.length === RELEASE_PACKAGES.length, () => `${manifestPath} lists ${manifest.packages.length} packages, not ${RELEASE_PACKAGES.length}`);
  const names = manifest.packages.map(entry => entry.name);
  requireCondition(names.every((name, index) => name === packageName(RELEASE_PACKAGES[index])),
    () => `${manifestPath} does not list the nineteen in the bundle's order: ${names.join(", ")}`);
  const versions = new Set(manifest.packages.map(entry => entry.version));
  requireCondition(versions.size === 1 && manifest.version === [...versions][0], () => `${manifestPath} carries more than one version, or a version that is not its packages': ${manifest.version}, ${[...versions].join(", ")}`);
  if (expectedSource !== undefined) {
    checkSource(expectedSource, manifest.version);
    checkSource(manifest.source, manifest.version);
    for (const field of ["repository", "commit", "tree", "run_id", "version"]) {
      requireCondition(manifest.source[field] === expectedSource[field], () => `release source mismatch for ${field}: expected ${expectedSource[field]}, got ${manifest.source[field]}`);
    }
  }
  for (const entry of manifest.packages) {
    requireCondition(entry.filename === `${entry.name.replace("@", "").replace("/", "-")}-${manifest.version}.tgz`, "unexpected tarball filename");
    const file = join(bundle, entry.filename);
    requireCondition(existsSync(file), () => `${entry.filename} is missing from ${bundle}`);
    const described = describeTarball(file);
    requireCondition(described.name === entry.name && described.version === entry.version,
      () => `${entry.filename} holds ${described.name}@${described.version}, the manifest says ${entry.name}@${entry.version}`);
    requireCondition(described.shasum === entry.shasum && described.sha512 === entry.sha512,
      () => `${entry.filename} is not the tarball the manifest recorded (shasum ${described.shasum.slice(0, 12)}, manifest ${String(entry.shasum).slice(0, 12)})`);
  }
  const tgz = readdirSync(bundle).filter(file => file.endsWith(".tgz"));
  requireCondition(tgz.length === manifest.packages.length, () => `${bundle} holds ${tgz.length} tarballs, the manifest lists ${manifest.packages.length}`);
  const checksums = readFileSync(join(bundle, checksumsName), "utf8");
  requireCondition(checksums === manifest.packages.map(entry => `${entry.sha512}  ${entry.filename}\n`).join(""),
    () => `${checksumsName} does not agree with ${manifestName}`);
  return manifest;
}

if (import.meta.main) {
  const { values, positionals } = parseArgs({ args: process.argv.slice(2), allowPositionals: true, options: {
    packages: { type: "string" }, "out-dir": { type: "string" }, registry: { type: "string" }, npm: { type: "string" }, bundle: { type: "string" }, source: { type: "string" },
  } });
  try {
    const source = values.source === undefined ? undefined : JSON.parse(readFileSync(values.source, "utf8"));
    if (positionals.length === 1 && positionals[0] === "verify") {
      const manifest = verifyBundle(values.bundle, source);
      for (const entry of manifest.packages) console.log(join(resolve(values.bundle), entry.filename));
    } else if (positionals.length === 1 && positionals[0] === "assemble") {
      const manifest = assembleBundle({ source, packagesDir: values.packages, outDir: values["out-dir"], registry: values.registry, npm: values.npm });
      console.log(`release ${manifest.version}: ${manifest.packages.length} packages in ${resolve(values["out-dir"])}`);
    } else {
      throw new Error(positionals.length === 1 ? `unknown command ${positionals[0]}` : "a command is required");
    }
  } catch (error) {
    console.error(`[release-bundle] ${error.message}\n${usage}`);
    process.exit(1);
  }
}
