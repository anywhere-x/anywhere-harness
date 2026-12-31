import { execFile, execFileSync } from "node:child_process";
import { copyFileSync, existsSync, lstatSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve, sep } from "node:path";

/* The lockfile must install a working engine and device on every platform the workspace declares
 * a platform package for, not only on the machine that wrote it. A lock entry that is
 * `{"optional": true}` and nothing else is what npm writes for an optional dependency it could
 * not resolve. With a warm cache `npm ci` refuses such a lock with `Invalid Version:`; with a
 * cold one — a fresh clone — it installs and silently leaves the executable out.
 *
 * Two checks, in this order, over a copy of the tree that holds only what git tracks:
 *
 *   1. `auditPlatformEntries` reads the lockfile as data. It needs no npm, no cache and no
 *      registry, so it gives the same answer on a fresh clone as on a machine that has installed
 *      a thousand times. An entry of a published platform that cannot be installed blocks, on
 *      the running platform and on every other alike. A platform with no package on the
 *      registry is reported; its repair is to publish the package.
 *   2. `npm ci --dry-run --offline` once per platform. A complete lock carries `resolved` and
 *      `integrity` for everything it installs, so this needs no network and no cache either, and
 *      it plans the whole install without writing a `node_modules`. Offline matters: the lock
 *      names platform packages that were never published, and confirming that online is a round
 *      trip per platform that measured from 3 s to 103 s for one and the same lock, and once
 *      timed out a lock that installs.
 *
 * The dry run is a plan, not an install: it fetches nothing, so it cannot tell an integrity
 * hash that is merely wrong from a right one. That is why check 1 reads the hash's shape and
 * why the test that proves an install also unpacks one.
 */

const PLATFORM_PACKAGE = /^@anywhere-x\/(?:engine|device)-([a-z0-9]+)-([a-z0-9]+)$/;
const REGISTRY = "https://registry.npmjs.org/";

/* The platforms a plan is made for, read from the entry packages' manifests and not written here. The
 * manifest is the authority for the lockfile: `optionalDependencies` is what npm reads to write the lock
 * and what `npm ci` installs from it, so a platform named there is one the lock must carry, whoever builds
 * it. (`TARGETS` in scripts/build-native.mjs is the authority for what is built and published, a step
 * earlier; the test holds the two lists equal.) The list used to be written out by hand, and win32-arm64
 * reached both entry packages and not this file, so the dry run never planned that platform. */

/** The platforms a manifest declares a platform package for, as `[os, cpu]` pairs in its own order. Only
 * platform package names count, the ones `auditPlatformEntries` reads; any other optional dependency is
 * not a platform and is passed over. */
function declaredPlatforms(manifest) {
  return Object.keys(manifest?.optionalDependencies ?? {}).map(name => PLATFORM_PACKAGE.exec(name)).filter(Boolean)
    .map(match => Object.freeze([match[1], match[2]]));
}

/* The engine's platforms and the device's must be the same set, because an install needs the engine and
 * the device on each. Manifests that disagree are refused by name, before any plan is made: a plan for
 * only one of them would pass a lock that leaves the other entry package without its platform package. */
export function entryPlatforms(engine, device) {
  const mine = declaredPlatforms(engine);
  const theirs = declaredPlatforms(device);
  const names = platforms => platforms.map(([os, cpu]) => `${os}-${cpu}`).sort().join(", ");
  if (names(mine) !== names(theirs)) {
    throw new Error(`packages/engine and packages/device declare different platforms: engine ${names(mine)}; device ${names(theirs)}`);
  }
  return Object.freeze(mine);
}

const manifest = entry => JSON.parse(readFileSync(new URL(`../packages/${entry}/package.json`, import.meta.url), "utf8"));

export const PLATFORMS = entryPlatforms(manifest("engine"), manifest("device"));

/** Where npm records a package of this name and version: `<registry><name>/-/<name without its
 * scope>-<version>.tgz`. The scope stays in the directory and is dropped from the file name:
 * `@anywhere-x/engine-darwin-arm64@0.1.0` is `@anywhere-x/engine-darwin-arm64/-/engine-darwin-arm64-0.1.0.tgz`.
 * Built from the entry's own name and version, so a `resolved` that points anywhere else —
 * another package's tarball, another host, another version — does not match. */
export const tarballUrl = (name, version) => `${REGISTRY}${name}/-/${name.replace(/^@[^/]+\//, "")}-${version}.tgz`;

/* A sha512 digest is 64 bytes. Anything else under a `sha512-` prefix is not one, whatever its
 * characters: npm then either warns and leaves the package out, or fetches what the URL names. */
function sha512Digest(value) {
  if (typeof value !== "string") return false;
  const [algorithm, encoded] = value.split("-", 2);
  if (algorithm !== "sha512" || !encoded || !/^[A-Za-z0-9+/]+={0,2}$/.test(encoded)) return false;
  return Buffer.byteLength(Buffer.from(encoded, "base64")) === 64 && Buffer.from(encoded, "base64").toString("base64") === encoded;
}

/** Why an entry cannot be installed, or null when it can. */
export function entryProblem(entry, name) {
  if (!entry || typeof entry !== "object") return "no lock entry";
  const fields = Object.keys(entry).sort();
  if (typeof entry.version !== "string" || !entry.version) return `no version (${fields.join(", ") || "no fields"})`;
  if (typeof entry.resolved !== "string") return `no resolved URL (version ${entry.version})`;
  if (entry.resolved !== tarballUrl(name, entry.version)) {
    const expected = tarballUrl(name, entry.version);
    const why = !/^https:\/\//.test(entry.resolved) ? "is not https"
      : !entry.resolved.startsWith(REGISTRY) ? "is not on the public registry"
      // Same registry, some other file: another package's tarball or another version of this one.
      : entry.resolved.slice(REGISTRY.length).split("/-/")[0] !== name ? "names another package"
      : "names another version";
    return `resolved ${why}: ${entry.resolved} (expected ${expected})`;
  }
  if (typeof entry.integrity !== "string" || !/^sha512-/.test(entry.integrity)) return `integrity is not sha512 (${entry.integrity ? String(entry.integrity).split("-")[0] : "none"})`;
  if (!sha512Digest(entry.integrity)) return `integrity is not a 64-byte sha512 digest (${entry.integrity.length > 24 ? entry.integrity.slice(0, 24) + "…" : entry.integrity})`;
  // The package's own name says which platform it is for, and npm installs it only where
  // `os` and `cpu` both match the host. An entry that names one platform and declares another is
  // skipped there with no message and exit 0 — the same silent "no engine" as a missing version.
  // A missing field is as wrong as a wrong one: it is what a hand-merged or hand-written entry
  // looks like, and nothing then ties the tarball to the platform its name claims.
  const expected = PLATFORM_PACKAGE.exec(name);
  if (expected) {
    for (const [field, want] of [["os", expected[1]], ["cpu", expected[2]]]) {
      const got = entry[field];
      const list = value => (Array.isArray(value) ? `[${value.join(", ")}]` : JSON.stringify(value));
      if (got === undefined) return `no ${field} (expected ["${want}"])`;
      if (!Array.isArray(got) || got.length !== 1 || got[0] !== want) return `${field} is ${list(got)}, expected ["${want}"]`;
    }
  }
  return null;
}

/* The platforms that have no platform package on the registry. npm records an optional dependency
 * it cannot resolve as `{"optional": true}` and nothing else, and that is the correct lockfile for
 * a platform that was never published: an install there simply has no engine, which the entry
 * package then reports by name. Every other platform is published, and an entry of its engine or
 * device that cannot be installed is a broken lockfile.
 *
 * A list, and not something read off the lockfile: "is this package published" must not depend on
 * whether its own entry is intact, or breaking the one complete entry would turn the finding from
 * a broken lockfile into "not published" and let it through. When a package is published, remove
 * its platform here; the audit then refuses a lockfile that still records it as unresolvable. */
export const UNPUBLISHED_PLATFORMS = Object.freeze([]);

/**
 * Read the lockfile as data and name every platform package it cannot install. No npm, no cache,
 * no registry: the same answer on a fresh clone as on a machine that has installed a thousand
 * times. `npm ci --dry-run` alone cannot give that answer — with a cold cache it accepts a lock
 * whose platform entries carry no version, and it never notices a `resolved` that points at the
 * wrong tarball, because a plan downloads nothing.
 *
 * An entry is installable only when `version` is set, `resolved` is exactly the tarball of that
 * name and version on the public registry, and `integrity` is a 64-byte sha512 digest. Anything
 * else is named and, for a published platform, blocks — on the running platform and on every
 * other alike, because each of them installs without its engine or device otherwise.
 *
 * A third state is a release in progress. On a release branch the entry packages name the platform
 * packages at the version that branch is about to publish, which is not on the registry until the same
 * release puts it there, and npm records such an entry as `{"optional": true}` and nothing else —
 * word for word what it records for a platform that was never published. That is the one state a
 * release branch is allowed to be in (CONTRIBUTING.md, "Branches and releases"), so it is named
 * `pending`, reported, and does not block. It is recognised without asking the registry, from two
 * facts the lockfile itself states: the entry resolves to nothing at all, and the version the
 * workspace row declares for it equals that row's own version. A declaration of any other version, or
 * an entry that names a version without resolving it, is broken as before: nothing is on its way to
 * the registry under those.
 *
 * `release` says whether this checkout is a release branch, where that state is allowed. Off a release
 * branch the same entry is broken: there, a version nobody is publishing is a version bumped by mistake,
 * and reading it as "pending" would hide it. The lockfile cannot tell the two apart, so the caller does.
 *
 * Returns `{ blocking: [...], unpublished: [...], pending: [...] }`, each item `{ package, where, state, version, host }`.
 */
export function auditPlatformEntries(lockfile, { os = process.platform, cpu = process.arch, unpublished = UNPUBLISHED_PLATFORMS, release = false } = {}) {
  const packages = lockfile?.packages ?? {};
  const blocking = [];
  const absent = [];
  const pending = [];
  const seen = new Set();
  for (const [directory, entry] of Object.entries(packages)) {
    if (!/^packages\/[^/]+$/.test(directory)) continue;
    for (const name of Object.keys(entry.optionalDependencies ?? {})) {
      const match = PLATFORM_PACKAGE.exec(name);
      if (!match || seen.has(name)) continue;
      seen.add(name);
      const candidates = [`node_modules/${name}`, `${directory}/node_modules/${name}`];
      const where = candidates.find(path => packages[path]) ?? candidates[0];
      const state = entryProblem(packages[where], name);
      if (!state) continue;
      const problem = { package: name, where, state, version: entry.optionalDependencies[name], host: match[1] === os && match[2] === cpu };
      if (unpublished.includes(`${match[1]}-${match[2]}`)) absent.push(problem);
      else if (release && isPendingRelease(packages[where], entry.optionalDependencies[name], entry.version)) pending.push(problem);
      else blocking.push(problem);
    }
  }
  const order = (a, b) => a.where.localeCompare(b.where);
  return { blocking: blocking.sort(order), unpublished: absent.sort(order), pending: pending.sort(order) };
}

/* Whether an unusable platform entry is a release waiting to happen. `declared` is the version the
 * workspace row asks for and `rowVersion` that row's own version (`packages/engine` carries the release
 * version); the entry is pending when the two are equal and the entry records nothing at all, which is
 * what npm writes for a package the registry does not have yet. The message is compared with, so the
 * two cannot drift. */
function isPendingRelease(entry, declared, rowVersion) {
  if (typeof declared !== "string" || !declared || declared !== rowVersion) return false;
  return entryProblem(entry, "") === "no version (optional)";
}

function git(root, args) {
  return execFileSync("git", args, { cwd: root, encoding: "utf8", maxBuffer: 64 * 1024 * 1024 });
}

/** Whether `root` is checked out on a release branch (`release/<version>`), the one kind of branch
 * allowed to carry a version that is not on the registry yet. A tag or a detached head is not one. */
export function isReleaseBranch(root) {
  try {
    const branch = execFileSync("git", ["rev-parse", "--abbrev-ref", "HEAD"], { cwd: root, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }).trim();
    return /^release\/.+/.test(branch);
  } catch {
    return false;
  }
}

/** The paths git tracks: staged-or-committed content as the working tree holds it. Untracked
 * and ignored files (`node_modules`, build output) are left out, so a checkout's uncommitted
 * edit to a tracked file is what gets checked and nothing that is not in the repository can
 * make the check pass. A tree with no Git metadata falls back to every file on disk. */
export function trackedPaths(root) {
  if (!existsSync(join(root, ".git"))) {
    const found = [];
    const walk = directory => {
      for (const entry of readdirSync(directory, { withFileTypes: true })) {
        if (["node_modules", ".git"].includes(entry.name)) continue;
        const path = join(directory, entry.name);
        if (entry.isDirectory()) walk(path);
        else if (entry.isFile()) found.push(path);
      }
    };
    walk(root);
    return found;
  }
  const listed = git(root, ["ls-files", "-z", "--cached", "--others", "--exclude-standard"]);
  return listed.split("\0").filter(file => file && statSync(join(root, file), { throwIfNoEntry: false })?.isFile())
    // A symbolic link copies the file it names, not what the repository holds; git tracks links as links.
    .filter(file => !lstatIsLink(join(root, file)))
    .map(file => join(root, file));
}

function lstatIsLink(path) {
  return lstatSync(path, { throwIfNoEntry: false })?.isSymbolicLink() ?? true;
}

/** Copy the tracked tree into a fresh temporary directory and return it. The caller removes it.
 * `filter` keeps a source path out of the copy; `manifestsOnly` keeps everything an install reads
 * (the root manifest and lockfile and every workspace manifest) and nothing else. Both read the
 * path as git lists it, relative to `root` and spelled with `/`, whatever the host's separator. */
const MANIFEST = /(?:^|\/)package(?:-lock)?\.json$/;
export function materialize(root, { filter = () => true, manifestsOnly = false } = {}) {
  const keep = manifestsOnly ? path => MANIFEST.test(path) && filter(path) : filter;
  const base = resolve(root);
  const directory = mkdtempSync(join(tmpdir(), "anywhere-lockfile-"));
  try {
    for (const source of trackedPaths(root)) {
      const relative = resolve(root, source).slice(base.length + 1).split(sep).join("/");
      if (!keep(relative)) continue;
      const target = join(directory, relative);
      mkdirSync(dirname(target), { recursive: true });
      copyFileSync(source, target);
    }
  } catch (error) {
    rmSync(directory, { recursive: true, force: true });
    throw error;
  }
  return directory;
}

function runNpm(command, args, cwd, env) {
  return new Promise((done, reject) => {
    execFile(command, args, { cwd, env, encoding: "utf8", maxBuffer: 64 * 1024 * 1024, timeout: 60_000 }, (error, stdout, stderr) => {
      if (error && error.code === undefined) return reject(new Error(
        `npm ${args.filter(arg => arg.startsWith("--os=") || arg.startsWith("--cpu=")).join(" ")} did not finish in 60 s: ${error.message}`));
      done({ status: error ? (error.status ?? 1) : 0, output: `${stdout}\n${stderr}`.trim() });
    });
  });
}

/**
 * Plan an `npm ci` on every platform for the lockfile of `root`.
 * Resolves to `{ ok, platforms: [{ os, cpu, status, output, duration_ms }], duration_ms }`.
 */
export async function checkLockfilePlatforms(root, {
  platforms = PLATFORMS, npm = process.env.npm_execpath, env = process.env, release,
} = {}) {
  const lockPath = join(root, "package-lock.json");
  if (!existsSync(lockPath)) {
    return { ok: false, error: "package-lock.json is missing", audit: { blocking: [], unpublished: [], pending: [] }, platforms: [], duration_ms: 0 };
  }
  const started = performance.now();
  // Check 1, on the file as it stands. It decides whether a platform can install at all; the dry
  // run below cannot, because a plan fetches nothing and so has nothing to check an entry against.
  let audit;
  try {
    // Whether this is a release branch is read from git when the caller does not say: the branch name
    // is the one place the repository states it (CONTRIBUTING.md, "Branches and releases"). Off a
    // branch, or where git cannot answer, it is not a release.
    const onRelease = release ?? isReleaseBranch(root);
    audit = auditPlatformEntries(JSON.parse(readFileSync(lockPath, "utf8")), { release: onRelease });
  } catch (error) {
    return { ok: false, error: `package-lock.json cannot be read: ${error.message}`, audit: { blocking: [], unpublished: [], pending: [] }, platforms: [], duration_ms: 0 };
  }
  if (!npm) throw new Error("npm ci --dry-run needs the npm CLI; run through npm so npm_execpath points at it");
  // npm is a script: the copy has no `npm` on its own PATH, so run the same CLI through Node.
  const command = /\.(?:[cm]?js)$/.test(npm) ? process.execPath : npm;
  const prefix = command === process.execPath ? [npm] : [];
  const results = new Array(platforms.length);
  // One copy of the tree, and the platforms one after another. A dry run plans the whole install
  // and writes nothing (verified: the copy is byte-identical afterwards), so every platform can
  // plan against the same copy. Copying the tree once per platform and running the plans in
  // parallel measured 96 s where this measures 16 s.
  const directory = materialize(root);
  try {
    for (const [index, [os, cpu]] of platforms.entries()) {
      const began = performance.now();
      const run = await runNpm(command, [...prefix, "ci", "--dry-run", "--ignore-scripts", "--no-audit", "--no-fund",
        "--loglevel=error", "--offline", `--os=${os}`, `--cpu=${cpu}`], directory, env);
      results[index] = { os, cpu, status: run.status, output: run.output, duration_ms: Math.round(performance.now() - began) };
    }
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
  const duration_ms = Math.round(performance.now() - started);
  const planned = results.every(result => result.status === 0);
  // The running platform is the one this checkout installs on, so an entry that cannot install
  // there is a broken lockfile wherever the blame lies. Other platforms are named and not hidden.
  return { ok: planned && audit.blocking.length === 0, planned, audit, platforms: results, duration_ms };
}

/** One line per finding, for the gate's error output. The lockfile's own entries come first:
 * they are the cause, and a dry run that fails after them is a symptom. */
export function describeFailures(result) {
  if (result.error) return [result.error];
  const lines = [];
  for (const { package: name, where, state } of result.audit.blocking) {
    lines.push(`${where}: ${state}. ${name} is published, so this entry must be installable; until it is, that platform has no ${name.includes("/engine-") ? "engine" : "device"}.`);
  }
  for (const { package: name, where, state } of result.audit.unpublished) {
    lines.push(`${where}: ${state}. ${name} has no platform package on the registry, so that platform installs without it.`);
  }
  for (const platform of result.platforms.filter(item => item.status !== 0)) {
    const detail = platform.output.split("\n").find(line => /^npm error/.test(line));
    lines.push(`npm ci ${platform.os}-${platform.cpu} (exit ${platform.status}): ${detail ?? platform.output.split("\n").at(-1)}`);
  }
  return lines;
}

/** The platforms of the entries recorded as unresolvable. A report, not a verdict. */
export function unpublishedPlatforms(result) {
  return [...new Set(result.audit.unpublished.map(({ package: name }) => name.replace("@anywhere-x/", "").replace(/^(?:engine|device)-/, "")))].sort();
}

/* Run directly (`node scripts/lockfile-platforms.mjs [root]`) this exits 1 when a published
 * platform cannot install from the lockfile or a plan fails, naming each finding. */
if (process.argv[1] && realpathSync(process.argv[1]) === realpathSync(import.meta.filename)) {
  const root = resolve(process.argv[2] ?? join(import.meta.dirname, ".."));
  const result = await checkLockfilePlatforms(root);
  console.log(`[lockfile] entries: ${result.audit.blocking.length} blocking, ${result.audit.unpublished.length} on unpublished platforms (reported)`);
  for (const platform of result.platforms) {
    console.log(`[lockfile] npm ci ${platform.os}-${platform.cpu}: ${platform.status === 0 ? "planned" : "FAIL"} (${platform.duration_ms} ms)`);
  }
  for (const line of describeFailures(result)) console.error(`[lockfile] ${line}`);
  if (!result.ok) {
    console.error("[lockfile] package-lock.json cannot give this checkout a working install. Regenerate it: delete package-lock.json, run `npm install --package-lock-only` against the default registry from a clean tree, and review the diff.");
    process.exitCode = 1;
  } else {
    const absent = unpublishedPlatforms(result);
    console.log(`[lockfile] npm ci planned on ${result.platforms.length} platforms in ${result.duration_ms} ms.`
      + (absent.length ? ` No complete entry for: ${absent.join(", ")} (reported, not blocking).` : ""));
  }
}
