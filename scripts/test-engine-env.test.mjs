import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import test from "node:test";
import { CACHE_MARKER } from "./rust-target-cache.mjs";

const root = resolve(import.meta.dirname, "..");

function runMode(mode, targetDir) {
  return spawnSync(process.execPath, [resolve(root, "scripts/test-engine.mjs"), mode], {
    cwd: root, encoding: "utf8",
    env: { ...process.env, ANYWHERE_DRIVER_TARGET_DIR: targetDir },
  });
}

/* `test:env` only resolves the locked dependency graph: it compiles nothing and
 * adds no artifact to the shared target. The build cache charges every driver a
 * full-tree walk on entry and exit, so a read-only check must not open it. */
const runEnv = targetDir => runMode("env", targetDir);

test("the offline dependency check never creates the Rust build cache", () => {
  const parent = mkdtempSync(join(tmpdir(), "test-env-cache-"));
  const cache = join(parent, "missing");
  try {
    const result = runEnv(cache);
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, /Cargo resolved locked Rust dependencies offline/);
    assert.equal(existsSync(cache), false, "env published a cache marker or workspace");
  } finally {
    rmSync(parent, { recursive: true, force: true });
  }
});

test("the offline dependency check keeps an existing cache byte-for-byte", () => {
  const cache = mkdtempSync(join(tmpdir(), "test-env-cache-"));
  const lock = join(cache, ".access", "reclaim-999999-fixture");
  try {
    writeFileSync(join(cache, ".anywhere-test-cache"), CACHE_MARKER);
    mkdirSync(lock, { recursive: true });
    const before = readdirSync(cache).sort();
    const result = runEnv(cache);
    assert.equal(result.status, 0, result.stderr);
    assert.deepEqual(readdirSync(cache).sort(), before);
    assert.equal(existsSync(lock), true, "env neither clears nor holds another driver's lock");
  } finally {
    rmSync(cache, { recursive: true, force: true });
  }
});

/* Doctor must not keep naming an entry that stopped reclaiming: the advice it
 * prints for a dead lock is the entry the test above actually runs. */
test("doctor names the reclaiming entry when it reports a dead lock", () => {
  const cache = mkdtempSync(join(tmpdir(), "test-env-cache-"));
  try {
    writeFileSync(join(cache, ".anywhere-test-cache"), CACHE_MARKER);
    mkdirSync(join(cache, ".access", "reclaim-999999-fixture"), { recursive: true });
    const doctor = spawnSync(process.execPath, [resolve(root, "scripts/doctor.mjs")], {
      cwd: root, encoding: "utf8",
      env: { ...process.env, ANYWHERE_DRIVER_TARGET_DIR: cache },
    });
    const line = doctor.stdout.split("\n").find(entry => entry.startsWith("Cache reclaim ownership "));
    assert.equal(line, "Cache reclaim ownership FAIL  npm run test:evidence");
  } finally {
    rmSync(cache, { recursive: true, force: true });
  }
});

/* Doctor names an entry as the repair for that lock, so the named entry has to
 * be one a user can actually run: its reclaim drops a dead owner's entry, and it
 * opens the cache without rebuilding the frozen SDK `dist`. */
test("the entry doctor suggests releases a dead reclaim lock", () => {
  const cache = mkdtempSync(join(tmpdir(), "test-env-cache-"));
  const access = join(cache, ".access");
  const lock = join(access, "reclaim-999999-fixture");
  try {
    writeFileSync(join(cache, ".anywhere-test-cache"), CACHE_MARKER);
    mkdirSync(lock, { recursive: true });
    const result = runMode("evidence", cache);
    assert.equal(result.status, 0, result.stdout + result.stderr);
    assert.deepEqual(readdirSync(access), []);
  } finally {
    rmSync(cache, { recursive: true, force: true });
  }
});
