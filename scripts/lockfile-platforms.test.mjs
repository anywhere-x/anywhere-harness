import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
import { test } from "node:test";
import { TARGETS } from "./build-native.mjs";
import { auditPlatformEntries, entryPlatforms, isReleaseBranch, PLATFORMS, UNPUBLISHED_PLATFORMS } from "./lockfile-platforms.mjs";

// The version this tree is about to publish: the entry package states it. A platform entry that
// names it and resolves to nothing is waiting for this release, which is a state, not a fault.
const releaseVersion = JSON.parse(readFileSync(new URL("../packages/engine/package.json", import.meta.url), "utf8")).version;
const older = "0.0.1";
const registry = "https://registry.npmjs.org/";
const sha = "sha512-" + "A".repeat(86) + "==";
const tarball = (name, version) => `${registry}${name}/-/${name.split("/")[1]}-${version}.tgz`;

/** A lockfile with one `packages/<entry>` workspace and the given platform entries. */
function lockfile(entries, { declared = {} } = {}) {
  const packages = {};
  for (const [entry, deps] of Object.entries(entries)) {
    packages[`packages/${entry}`] = { version: releaseVersion, optionalDependencies: deps };
    for (const name of Object.keys(deps)) packages[`packages/${entry}/node_modules/${name}`] = { version: deps[name], optional: true };
  }
  for (const [name, entry] of Object.entries(declared)) packages[`packages/${Object.keys(entries)[0]}/node_modules/${name}`] = entry;
  return { packages };
}
// A complete entry carries the platform in its own fields too: npm installs it only where os and cpu
// both match, so an entry that names one platform and declares another is the silent "no engine".
const platformOf = (name) => /^@anywhere-x\/(?:engine|device)-([a-z0-9]+)-([a-z0-9]+)$/.exec(name).slice(1);
const complete = (name, version) => { const [os, cpu] = platformOf(name); return { version, resolved: tarball(name, version), integrity: sha, os: [os], cpu: [cpu] }; };
// What npm writes for a package the registry does not have yet: no version, no resolution, no platform.
const unresolved = { optional: true };
const engineDeps = { "@anywhere-x/engine-linux-x64": releaseVersion, "@anywhere-x/engine-darwin-arm64": releaseVersion };
const where = (lf, name) => `packages/engine/node_modules/${name}`;

test("a published platform whose entry is complete installs; one that names no version blocks", () => {
  const lf = lockfile({ engine: engineDeps }, { declared: {
    "@anywhere-x/engine-linux-x64": complete("@anywhere-x/engine-linux-x64", releaseVersion),
    "@anywhere-x/engine-darwin-arm64": { optional: true },
  } });
  const audit = auditPlatformEntries(lf);
  assert.deepEqual(audit.blocking.map(item => item.package), ["@anywhere-x/engine-darwin-arm64"]);
  assert.deepEqual(audit.unpublished, []);
});

test("a platform that was never published is reported and does not block", () => {
  // None is unpublished today: the list is empty since 0.3.1 put win32 on the registry. The state is still
  // one a release can be in, so the audit is asked about a platform it is told is not published, and the
  // empty default is what keeps a lockfile honest once the packages exist.
  assert.deepEqual([...UNPUBLISHED_PLATFORMS], []);
  const name = "@anywhere-x/engine-win32-x64";
  const audit = auditPlatformEntries(lockfile({ engine: { [name]: releaseVersion } }, { declared: { [name]: { optional: true } } }),
    { unpublished: ["win32-x64"] });
  assert.deepEqual(audit.blocking, []);
  assert.deepEqual(audit.unpublished.map(item => item.package), [name]);
});

// @scenario release-one-version@c623a1f880506e74
// @proves RT-12
test("an entry the workspace declares at its own version and that records nothing is pending, not broken", () => {
  assert.deepEqual(unresolved, { optional: true }, "the fixture is what npm writes for an unresolved entry");
  const lf = lockfile({ engine: engineDeps }, { declared: {
    "@anywhere-x/engine-linux-x64": unresolved,
    "@anywhere-x/engine-darwin-arm64": unresolved,
  } });
  const audit = auditPlatformEntries(lf, { release: true });
  assert.deepEqual(audit.blocking, [], "nothing blocks: the release that puts the version on the registry has not run yet");
  assert.deepEqual(audit.pending.map(item => [item.package, item.version]), [
    ["@anywhere-x/engine-darwin-arm64", releaseVersion],
    ["@anywhere-x/engine-linux-x64", releaseVersion],
  ]);
});

test("an entry that names a version without resolving it is broken, not pending: only an entry that records nothing is pending", () => {
  const name = "@anywhere-x/engine-linux-x64";
  const lf = lockfile({ engine: { [name]: releaseVersion } }, { declared: { [name]: { ...complete(name, releaseVersion), resolved: undefined } } });
  const audit = auditPlatformEntries(lf);
  assert.deepEqual(audit.pending, [], "a version with no tarball behind it is on no one's way to the registry");
  assert.equal(audit.blocking.length, 1);
  assert.match(audit.blocking[0].state, /no resolved URL/);
});

test("a declaration that does not equal the workspace's own version is broken, not pending", () => {
  const name = "@anywhere-x/engine-linux-x64";
  const lf = lockfile({ engine: { [name]: older } }, { declared: { [name]: unresolved } });
  const audit = auditPlatformEntries(lf);
  assert.deepEqual(audit.pending, [], "the row asks for a version it is not itself at: that is a half-edited lockfile, not a release");
  assert.equal(audit.blocking.length, 1);
  assert.equal(audit.blocking[0].version, older);
});

test("a resolved URL that names another version is broken, whatever the declaration", () => {
  const name = "@anywhere-x/engine-linux-x64";
  const lf = lockfile({ engine: { [name]: releaseVersion } }, { declared: { [name]: { ...complete(name, releaseVersion), resolved: tarball(name, older) } } });
  const audit = auditPlatformEntries(lf);
  assert.deepEqual(audit.pending, []);
  assert.equal(audit.blocking.length, 1);
  assert.match(audit.blocking[0].state, /names another version/);
});

test("a pending entry keeps its platform: it is the host's own engine that is waiting", () => {
  const name = "@anywhere-x/engine-linux-x64";
  const audit = auditPlatformEntries(lockfile({ engine: { [name]: releaseVersion } }, { declared: { [name]: unresolved } }), { os: "linux", cpu: "x64", release: true });
  assert.equal(audit.pending[0].host, true);
});

test("off a release branch the same entry is broken: a version nobody is publishing was bumped by mistake", () => {
  const name = "@anywhere-x/engine-linux-x64";
  const lf = lockfile({ engine: { [name]: releaseVersion } }, { declared: { [name]: unresolved } });
  assert.deepEqual(auditPlatformEntries(lf, { release: true }).blocking, [], "on a release branch it is pending");
  const off = auditPlatformEntries(lf);
  assert.deepEqual(off.pending, []);
  assert.deepEqual(off.blocking.map(item => item.package), [name], "anywhere else nothing is on its way to the registry, so it blocks");
});

test("the real lockfile resolves all declared platforms or records this release as pending", () => {
  const root = fileURLToPath(new URL("../", import.meta.url));
  const lock = JSON.parse(readFileSync(join(root, "package-lock.json"), "utf8"));
  const release = isReleaseBranch(root);
  const audit = auditPlatformEntries(lock, { release });
  assert.deepEqual(audit.blocking, [], "no broken platform entries");
  assert.deepEqual(audit.unpublished, []);
  const pending = new Set(audit.pending.map(item => item.package));
  assert.equal(pending.size, audit.pending.length);
  const expected = ["engine", "device"].flatMap(entry => {
    const name = "packages/" + entry;
    const manifest = JSON.parse(readFileSync(join(root, name, "package.json"), "utf8"));
    assert.equal(manifest.version, releaseVersion);
    assert.deepEqual(lock.packages[name].optionalDependencies, manifest.optionalDependencies);
    return Object.keys(manifest.optionalDependencies);
  });
  assert.equal(expected.length, 12);
  for (const name of expected) {
    if (pending.has(name)) {
      assert.ok(release);
      const entry = audit.pending.find(item => item.package === name);
      assert.equal(entry.version, releaseVersion);
      assert.deepEqual(lock.packages[entry.where], unresolved);
    } else {
      assert.equal(lock.packages["node_modules/" + name]?.version, releaseVersion, name);
    }
  }
  const off = auditPlatformEntries(lock);
  assert.deepEqual(off.blocking.map(item => item.package).sort(), [...pending].sort(),
    "every pending package must block outside the release branch");
});

// The dry runs are planned for the platforms the entry packages declare, read from their manifests. The
// list used to be written out by hand beside these tests: five platforms, where six were declared, and
// win32-arm64 was never planned. Read here again, straight from the manifests and with nothing from the
// module, so that a derivation which dropped a platform could not agree with itself.
const entryManifest = entry => JSON.parse(readFileSync(new URL(`../packages/${entry}/package.json`, import.meta.url), "utf8"));
const platformsOf = manifest => Object.keys(manifest.optionalDependencies).map(name => name.replace(/^@anywhere-x\/(?:engine|device)-/, "")).sort();

test("a plan is made for every platform both entry packages declare, and for none the build does not build", () => {
  const engine = platformsOf(entryManifest("engine"));
  assert.deepEqual(engine, platformsOf(entryManifest("device")), "an install needs the engine and the device on the same platforms");
  assert.deepEqual(PLATFORMS.map(([os, cpu]) => `${os}-${cpu}`).sort(), engine, "the dry runs cover exactly what the entry packages declare");
  assert.ok(engine.includes("win32-arm64"), "the platform the hand-written list left out is declared, and so planned");
  // The build list is the mirror of the install list: a platform built and not declared installs nothing,
  // and one declared and not built is a lock entry that resolves to nothing.
  assert.deepEqual(Object.values(TARGETS).map(({ platform, arch }) => `${platform}-${arch}`).sort(), engine);
});

test("entry packages that declare different platforms are refused by name, before any plan is made", () => {
  const engine = { optionalDependencies: { "@anywhere-x/engine-linux-x64": releaseVersion, "@anywhere-x/engine-darwin-arm64": releaseVersion } };
  assert.throws(() => entryPlatforms(engine, { optionalDependencies: { "@anywhere-x/device-linux-x64": releaseVersion } }),
    /declare different platforms: engine darwin-arm64, linux-x64; device linux-x64/);
  // Same platforms in another order, and a dependency that is no platform package: both are fine.
  assert.deepEqual(entryPlatforms(engine, { optionalDependencies: {
    "@anywhere-x/device-darwin-arm64": releaseVersion, "@anywhere-x/device-linux-x64": releaseVersion, "some-other-package": "1.0.0" } }),
  [["linux", "x64"], ["darwin", "arm64"]], "the engine's own order, and nothing that is not a platform");
});
