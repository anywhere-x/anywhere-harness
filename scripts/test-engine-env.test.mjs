import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import test from "node:test";
import { CACHE_MARKER } from "./rust-target-cache.mjs";
import { nodeInstall, nodeMinimum, satisfiesNode } from "./machine.mjs";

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

/* The floor is 24.2.0 and not "anything that says 24": `import.meta.main` arrived in that release, and
 * every script that decides whether it is the program with it does nothing, successfully, on 24.0 and
 * 24.1. The check used to read only the major, which let exactly those two through. */
test("the Node version check wants 24.2.0 or later inside the 24 line, and nothing else", () => {
  assert.equal(nodeMinimum, "24.2.0");
  for (const accepted of ["24.2.0", "24.16.0", "24.2.1", "24.3.0", "24.99.0"]) {
    assert.equal(satisfiesNode(accepted), true, accepted);
  }
  // The two releases that have no `import.meta.main`, the other majors, and anything that is not a version.
  for (const refused of ["24.1.9", "24.0.0", "24.0.2", "24.1.0", "25.0.0", "23.11.0", "22.0.0", "26.0.0",
    "24", "24.2", "v24.2.0", "", "not-a-version", undefined, null]) {
    assert.equal(satisfiesNode(refused), false, String(refused));
  }
  assert.equal(satisfiesNode(process.versions.node), true, "the Node running this test is one the repository accepts");
  // The install advice names the floor, so a person on 24.1 is not told to install 24 again.
  assert.equal(nodeInstall, "fnm install 24.2.0 && fnm use 24.2.0");
});

/* A child that reports a different Node than the one running it: `process.versions.node` is writable
 * through `Object.defineProperty` before the entry module loads. `privateHome` gives the child a HOME
 * and a RUSTUP_HOME of its own, for a script that must be shown to write nothing: with neither, `setup`
 * finds no toolchain however this machine is set up, and stops at its Rust check, the one after Node. */
function asNode(version, { privateHome = false } = {}) {
  const home = mkdtempSync(join(tmpdir(), "test-env-home-"));
  const preload = join(home, "reported-node.cjs");
  writeFileSync(preload, 'Object.defineProperty(process.versions, "node", { value: process.env.REPORTED_NODE, configurable: true });\n');
  return {
    home,
    run: script => spawnSync(process.execPath, ["--require", preload, resolve(root, "scripts", script)], {
      cwd: root, encoding: "utf8", timeout: 60_000,
      env: { ...process.env, ...(privateHome && { HOME: home, RUSTUP_HOME: join(home, ".rustup") }), REPORTED_NODE: version },
    }),
    cleanup: () => rmSync(home, { recursive: true, force: true }),
  };
}

/* Doctor's exit code sums every check it makes, and the rest of them read this machine's toolchain and
 * databases; only the Node line is this test's business, so that is all it reads. */
test("doctor reports a Node without import.meta.main as a failure, and 24.2.0 as ready", () => {
  const node = asNode("24.1.9");
  try {
    const old = node.run("doctor.mjs");
    assert.equal(old.stdout.split("\n")[0], `Node ${nodeMinimum}+ (24.x) FAIL  ${nodeInstall}`);
  } finally { node.cleanup(); }
  // The major stays pinned: a 25 that is newer than the floor is still not a 24.
  const future = asNode("25.0.0");
  try {
    const other = future.run("doctor.mjs");
    assert.equal(other.stdout.split("\n")[0], `Node ${nodeMinimum}+ (24.x) FAIL  ${nodeInstall}`);
  } finally { future.cleanup(); }
  const floor = asNode("24.2.0");
  try {
    const ready = floor.run("doctor.mjs");
    assert.equal(ready.stdout.split("\n")[0], `Node ${nodeMinimum}+ (24.x) OK`);
  } finally { floor.cleanup(); }
});

/* Only the refusal is exercised for `setup`: the version check is its first statement, so an accepted
 * Node would go on to install dependencies and rewrite the machine configuration. The proof that it
 * stops there is that nothing was written, and that the exit is the refusal's own 1. */
test("setup refuses a Node without import.meta.main before it changes anything", () => {
  const node = asNode("24.0.2", { privateHome: true });
  try {
    const refused = node.run("setup.mjs");
    assert.equal(refused.status, 1, refused.stdout + refused.stderr);
    assert.equal(refused.stderr.trim(), nodeInstall);
    assert.equal(refused.stdout, "");
    assert.equal(existsSync(join(node.home, ".config", "anywhere-harness", "machine.json")), false,
      "a refused setup must not have written the machine configuration");
  } finally { node.cleanup(); }
});

/* The same child with a private HOME and a Node that passes the check is what the refusal above has to
 * be compared with: it is the proof that the private HOME did not itself stop `setup`, and that the
 * refusal is the version's doing. `setup` then runs for real, so the test stops it at the next thing it
 * reads: with no toolchain under the private HOME or RUSTUP_HOME it stops at the Rust check, which is the
 * line after the Node one, before any dependency is installed, and still writes no machine configuration. */
test("setup gets past the Node check on 24.2.0 and stops at the next one", () => {
  const node = asNode("24.2.0", { privateHome: true });
  try {
    const stopped = node.run("setup.mjs");
    assert.equal(stopped.status, 1, stopped.stdout + stopped.stderr);
    assert.equal(stopped.stderr.trim().startsWith("rustup toolchain install "), true, stopped.stderr);
    assert.equal(stopped.stderr.includes(nodeInstall), false, "the Node check must have passed");
    assert.equal(stopped.stdout, "", "it must have stopped before installing or building anything");
    assert.equal(existsSync(join(node.home, ".config", "anywhere-harness", "machine.json")), false);
  } finally { node.cleanup(); }
});
