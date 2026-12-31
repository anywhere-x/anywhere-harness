import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { GLIBC_FLOOR, TARGETS, ZIG_DOWNLOAD_TIMEOUT_MS, ZIG_RELEASES, ZIG_VERSION, hostTargets, installZig, zigReleaseFor } from "./build-native.mjs";
import { systemTool } from "./host-tools.mjs";
import { GLIBC_FLOOR as STAGING_FLOOR } from "./stage-native-artifacts.mjs";

// Every host a Linux target may be cross-built on has an official zig archive recorded with a
// digest, so the pipeline never uses whichever zig a machine happens to have. zig names its
// archives by cpu and its own OS spelling (macos for darwin). The zig installed is the one that
// runs on the build machine, whatever the target: a Mac cross-building Linux needs the macOS zig.
const zigName = { "linux-x64": "x86_64-linux", "linux-arm64": "aarch64-linux", "darwin-arm64": "aarch64-macos", "darwin-x64": "x86_64-macos" };
test("every host a Linux target may be cross-built on has a digest-pinned zig release", () => {
  for (const [key, name] of Object.entries(zigName)) {
    const release = zigReleaseFor(key);
    assert.ok(release, `${key} has no zig release recorded`);
    assert.equal(release.url, `https://ziglang.org/download/${ZIG_VERSION}/zig-${name}-${ZIG_VERSION}.tar.xz`);
    assert.match(release.sha256, /^[0-9a-f]{64}$/u);
    assert.equal(release.archive, "tar.xz");
  }
  assert.deepEqual(Object.keys(ZIG_RELEASES).sort(), Object.keys(zigName).sort());
  assert.equal(zigReleaseFor("win32-x64"), null, "a win32 host builds with its own toolchain and installs no zig");
  assert.equal(zigReleaseFor("sunos-sparc"), null);
});

// The floor is stated in two places: the builder targets it, the staging guard enforces it. They
// are one number, and the guard would refuse a binary built against a floor higher than its own,
// so the two must agree or every build is refused at staging.
test("the builder's glibc floor is the staging guard's floor", () => {
  assert.equal(GLIBC_FLOOR, STAGING_FLOOR.join("."));
});

// Six platforms, two binaries each: the twelve platform packages. Only the Linux pair goes
// through zig; the others build on their own OS with its toolchain, and nowhere else.
test("six targets cover the twelve platform packages, and each darwin or win32 target builds only on its own OS", () => {
  const platforms = Object.values(TARGETS).map(({ platform, arch }) => `${platform}-${arch}`).sort();
  assert.deepEqual(platforms, ["darwin-arm64", "darwin-x64", "linux-arm64", "linux-x64", "win32-arm64", "win32-x64"]);
  assert.deepEqual(Object.keys(TARGETS).filter((t) => TARGETS[t].zig).sort(), ["aarch64-unknown-linux-gnu", "x86_64-unknown-linux-gnu"]);
  // Every host that builds a Linux target has a digest-pinned zig release; a win32 host builds
  // no Linux target and needs none.
  for (const [triple, { host }] of Object.entries(TARGETS)) {
    if (hostTargets(host).some((t) => TARGETS[t].zig)) assert.ok(zigReleaseFor(host), `${triple}: host ${host} builds a Linux target and has no zig release`);
  }
  assert.equal(zigReleaseFor("win32-x64"), null);
});

test("the targets built on a host are that host's, and only that host's", () => {
  assert.deepEqual(hostTargets("linux-x64").sort(), ["aarch64-unknown-linux-gnu", "x86_64-unknown-linux-gnu"]);
  assert.deepEqual(hostTargets("darwin-arm64").sort(), ["aarch64-apple-darwin", "x86_64-apple-darwin"]);
  assert.deepEqual(hostTargets("win32-x64").sort(), ["aarch64-pc-windows-msvc", "x86_64-pc-windows-msvc"]);
  assert.deepEqual(hostTargets("sunos-sparc"), []);
  // Every target names a host, so nothing is orphaned.
  for (const triple of Object.keys(TARGETS)) assert.ok(hostTargets(TARGETS[triple].host).includes(triple), `${triple} is not built on its own host`);
});

// installZig is tested against a Linux host on purpose: it installs zig only for a Linux host, and
// which machine the test runs on must not decide the answer.
const ZIG_HOST = "linux-x64";

/** A tar.xz that unpacks to `<dir>/zig --version` printing the pinned version. Built with the real tar. */
function fakeZigArchive(t, directoryName, version) {
  const staging = mkdtempSync(join(realpathSync(tmpdir()), "build-native-zig-src-"));
  t.after(() => rmSync(staging, { recursive: true, force: true }));
  const inner = join(staging, directoryName);
  mkdirSync(inner);
  writeFileSync(join(inner, "zig"), `#!/bin/sh\necho "${version}"\n`, { mode: 0o755 });
  const archive = join(staging, "zig.tar.xz");
  const packed = spawnSync(systemTool("tar"), ["-cJf", archive, "-C", staging, directoryName], { encoding: "utf8" });
  assert.equal(packed.status, 0, packed.stderr);
  return readFileSync(archive);
}

/** A fetch that serves the given bytes at the recorded URL, and counts the downloads. */
function registry(t, bytes) {
  let downloads = 0;
  const fetchImpl = async (url) => {
    assert.equal(url, zigReleaseFor(ZIG_HOST).url);
    downloads += 1;
    return { ok: true, arrayBuffer: async () => bytes };
  };
  return { fetchImpl, downloads: () => downloads };
}

test("an archive whose digest is not the recorded one is refused before anything is unpacked", async (t) => {
  // A real tar.xz whose digest is simply not the one recorded for this host: all the guard needs.
  const bytes = fakeZigArchive(t, "zig-fake-0.17.1", ZIG_VERSION);
  const cache = mkdtempSync(join(realpathSync(tmpdir()), "build-native-zig-cache-"));
  t.after(() => rmSync(cache, { recursive: true, force: true }));
  const { fetchImpl, downloads } = registry(t, bytes);
  await assert.rejects(installZig({ cache, key: ZIG_HOST, fetch: fetchImpl }), /has sha256 [0-9a-f]{64}, expected/);
  assert.equal(downloads(), 1);
  assert.deepEqual(readdirSync(cache), []);
});

test("a cached zig of the pinned version is reused and nothing is downloaded", async (t) => {
  // Build the cache layout installZig reads, with a zig that reports the pinned version.
  const release = zigReleaseFor(ZIG_HOST);
  const inner = release.url.slice(release.url.lastIndexOf("/") + 1).replace(/\.tar\.xz$/u, "");
  const cache = mkdtempSync(join(realpathSync(tmpdir()), "build-native-zig-cache-"));
  t.after(() => rmSync(cache, { recursive: true, force: true }));
  const directory = join(cache, `zig-${ZIG_VERSION}-${ZIG_HOST}`, inner);
  mkdirSync(directory, { recursive: true });
  // The stand-in zig is a `#!/bin/sh` file on POSIX; Windows cannot run one, so there it is the
  // bare `.exe` name installZig looks for and the test answers `zig version` for it.
  const windows = process.platform === "win32";
  const zig = join(directory, windows ? "zig.exe" : "zig");
  writeFileSync(zig, windows ? "" : `#!/bin/sh\necho "${ZIG_VERSION}"\n`, { mode: 0o755 });
  chmodSync(zig, 0o755);
  let downloads = 0;
  const found = await installZig({ cache, key: ZIG_HOST, fetch: async () => { downloads += 1; return { ok: false, status: 500 }; },
    ...(windows && { versionOf: () => ZIG_VERSION }) });
  assert.equal(found.cached, true);
  assert.equal(downloads, 0);
  assert.equal(found.zig, join(directory, windows ? "zig.exe" : "zig"));
});

test("a host with no recorded release is refused before any download", async () => {
  let downloads = 0;
  await assert.rejects(installZig({ key: "sunos-sparc", fetch: async () => { downloads += 1; return { ok: true }; } }),
    /no zig 0\.17\.1 release is recorded for host sunos-sparc/);
  assert.equal(downloads, 0);
});

test("the zig download carries a finite deadline, so a stalled socket fails instead of waiting forever", async () => {
  // A fetch that never resolves on its own: only the signal can end it. With the real ten-minute
  // budget the test would wait ten minutes, so the budget is injected instead of waited out.
  const hanging = async (_url, { signal }) => new Promise((_resolve, reject) => {
    signal.addEventListener("abort", () => reject(signal.reason), { once: true });
  });
  const cache = mkdtempSync(join(realpathSync(tmpdir()), "build-native-zig-dead-"));
  const began = Date.now();
  await assert.rejects(installZig({ cache, key: ZIG_HOST, fetch: hanging, timeoutMs: 200 }), (error) => error?.name === "TimeoutError");
  assert.ok(Date.now() - began < 5_000, "the abort must come from the deadline, not from the test's own timeout");
  assert.deepEqual(readdirSync(cache), [], "a dead download leaves nothing behind");
  // The signal handed to fetch is a live AbortSignal: not yet fired, and armed — it fires by itself
  // once its budget passes, which is what a stalled socket needs.
  let seen;
  await assert.rejects(installZig({ cache: mkdtempSync(join(realpathSync(tmpdir()), "build-native-zig-dead-")), key: ZIG_HOST, timeoutMs: 100,
    fetch: async (_url, { signal }) => { seen = signal; throw new Error("stop here"); } }), /stop here/);
  assert.ok(seen instanceof AbortSignal);
  assert.equal(seen.aborted, false, "not fired while the fetch is still in flight");
  // It fires on its own once the budget passes, without anyone calling abort: that is what ends a
  // stalled socket. 100 ms, so the test waits no longer than it must.
  await new Promise((resolve) => seen.addEventListener("abort", resolve, { once: true }));
  assert.equal(seen.reason?.name, "TimeoutError");
  // And the default is the module's stated budget, so production never waits forever either.
  assert.ok(ZIG_DOWNLOAD_TIMEOUT_MS > 0 && ZIG_DOWNLOAD_TIMEOUT_MS <= 30 * 60 * 1000);
});

test("a download the server refuses is an error, not an empty archive", async (t) => {
  const cache = mkdtempSync(join(realpathSync(tmpdir()), "build-native-zig-cache-"));
  t.after(() => rmSync(cache, { recursive: true, force: true }));
  await assert.rejects(installZig({ cache, key: ZIG_HOST, fetch: async () => ({ ok: false, status: 503 }) }),
    /downloading zig from .* answered 503/);
});
