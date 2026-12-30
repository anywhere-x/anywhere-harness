import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import { auditPlatformEntries, UNPUBLISHED_PLATFORMS } from "./lockfile-platforms.mjs";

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
  const name = "@anywhere-x/engine-win32-x64";
  assert.ok(UNPUBLISHED_PLATFORMS.includes("win32-x64"));
  const audit = auditPlatformEntries(lockfile({ engine: { [name]: releaseVersion } }, { declared: { [name]: { optional: true } } }));
  assert.deepEqual(audit.blocking, []);
  assert.deepEqual(audit.unpublished.map(item => item.package), [name]);
});

// @scenario release-one-version@a399a2896cc2b707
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

test("the real lockfile is read the same way: every platform entry lands in exactly one of the three states", () => {
  const audit = auditPlatformEntries(JSON.parse(readFileSync(new URL("../package-lock.json", import.meta.url), "utf8")), { release: true });
  const all = [...audit.blocking, ...audit.unpublished, ...audit.pending];
  assert.equal(new Set(all.map(item => item.package)).size, all.length, "no entry is reported twice");
  for (const item of audit.pending) {
    assert.equal(item.version, releaseVersion, `${item.package} is pending only because it is declared at the release version`);
  }
  // On this tree the eight published platforms are declared at 0.3.0, which is not on the registry yet.
  const published = ["darwin-arm64", "darwin-x64", "linux-x64", "linux-arm64"].flatMap(p => ["engine", "device"].map(r => `@anywhere-x/${r}-${p}`));
  for (const name of published) {
    const entry = audit.pending.find(item => item.package === name) || audit.blocking.find(item => item.package === name);
    assert.ok(entry, `${name} is unresolved on this tree, so it is reported somewhere`);
  }
});
