import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, utimesSync, writeFileSync } from "node:fs";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { tmpdir } from "node:os";
import { join, sep } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { createHash } from "node:crypto";
import { basename } from "node:path";
import { CACHE_MARKER, cacheChildEnvironment, prepareSharedTarget, unitKey, spawnCacheCargo, reclaimLeastRecentlyUsed, roundCapBytes, withCacheUse, workspaceCargoPaths } from "./rust-target-cache.mjs";
import { hostTriple, resolveCargo } from "./with-cargo.mjs";

const runFile = promisify(execFile);

if (process.platform !== "win32") {
  test("the workspace compiler wrapper preserves hyphenated Cargo executable paths", async t => {
    const directory = mkdtempSync(join(tmpdir(), "rustc-wrapper-"));
    t.after(() => rmSync(directory, { recursive: true, force: true }));
    const { RUSTC_WORKSPACE_WRAPPER } = workspaceCargoPaths(directory, directory);
    const key = "CARGO_BIN_EXE_anywhere-device";
    const binary = join(directory, "target with spaces", "anywhere-device");
    const { stdout } = await runFile(RUSTC_WORKSPACE_WRAPPER, [
      process.execPath, "-e", "process.stdout.write(process.env[process.argv[1]])", key,
    ], { env: { ...process.env, [key]: binary } });
    assert.equal(stdout, binary);
  });
}

test("a dead reclaim lock is taken over and a newer file survives", () => {
  const root = mkdtempSync(join(tmpdir(), "rust-target-cache-"));
  try {
    const directory = prepareSharedTarget(root);
    writeFileSync(join(directory, "old.o"), "old");
    writeFileSync(join(directory, "new.o"), "ok");
    const oldTime = new Date("2020-01-01T00:00:00Z");
    utimesSync(join(directory, "old.o"), oldTime, oldTime);
    mkdirSync(join(directory, ".access", "reclaim-999999-fixture"), { recursive: true });
    const result = reclaimLeastRecentlyUsed(directory, 4);
    assert.equal(readFileSync(join(directory, "new.o"), "utf8"), "ok");
    assert.equal(result.removed.some((path) => path.endsWith("old.o")), true);
    assert.equal(readFileSync(join(directory, ".anywhere-test-cache"), "utf8"), CACHE_MARKER);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("a Cargo unit is reclaimed with all its outputs and its fingerprint", () => {
  const root = mkdtempSync(join(tmpdir(), "rust-target-cache-"));
  try {
    const directory = prepareSharedTarget(root);
    const build = join(directory, "debug/build/exacl-aaaaaaaaaaaaaaaa/out");
    const finger = join(directory, "debug/.fingerprint/exacl-aaaaaaaaaaaaaaaa");
    mkdirSync(build, { recursive: true });
    mkdirSync(finger, { recursive: true });
    writeFileSync(join(build, "bindings.rs"), "x".repeat(80));
    writeFileSync(join(finger, "build-script-build-script-build"), "fp");
    const old = new Date("2020-01-01T00:00:00Z");
    utimesSync(join(build, "bindings.rs"), old, old);
    utimesSync(join(finger, "build-script-build-script-build"), old, old);
    mkdirSync(join(directory, "debug/deps"), { recursive: true });
    const dependency = join(directory, "debug/deps/libexacl-aaaaaaaaaaaaaaaa.rlib");
    writeFileSync(dependency, "lib");
    utimesSync(dependency, old, old);
    writeFileSync(join(directory, "debug/deps/keep.o"), "ok");
    const cargoLock = join(directory, "debug/.cargo-lock");
    writeFileSync(cargoLock, "");
    utimesSync(cargoLock, old, old);
    const result = reclaimLeastRecentlyUsed(directory, 10);
    assert.equal(existsSync(join(directory, "debug/build/exacl-aaaaaaaaaaaaaaaa")), false);
    assert.equal(existsSync(finger), false);
    assert.equal(existsSync(dependency), false);
    assert.equal(existsSync(cargoLock), true);
    assert.equal(readFileSync(join(directory, "debug/deps/keep.o"), "utf8"), "ok");
    assert.equal(result.removed.some((path) => path.endsWith("bindings.rs")), true);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

/* A `--target <triple>` build puts the same profile layout under the triple:
 * <triple>/<profile>/{build,.fingerprint,incremental,deps}. The stale unit is
 * written under a different root than the fresh one, so the fresh one proves
 * that eviction is scoped to one profile root, including across triples. */
for (const [staleProfile, freshProfile] of [
  ["release", "debug"], ["debug", "release"],
  ["aarch64-apple-darwin/release", "debug"],
  ["x86_64-apple-darwin/release", "aarch64-apple-darwin/release"],
  ["aarch64-apple-darwin/debug", "release"],
]) {
  test(`reclaim removes the stale ${staleProfile} unit without touching same-hash units`, async () => {
    const cache = prepareSharedTarget(mkdtempSync(join(tmpdir(), "rust-target-profile-")));
    try {
      const unit = "libsqlite3-sys-aaaaaaaaaaaaaaaa";
      const old = new Date("2020-01-01T00:00:00Z");
      const writeUnit = (target, profile, time) => [
        `build/${unit}/out/bindgen.rs`,
        `.fingerprint/${unit}/run-build-script-build-script-build`,
        `incremental/${unit}/state.bin`,
        "deps/liblibsqlite3_sys-aaaaaaaaaaaaaaaa.rlib",
      ].map(name => {
        const path = join(target, profile, name);
        mkdirSync(join(path, ".."), { recursive: true });
        writeFileSync(path, "data");
        utimesSync(path, time, time);
        return path;
      });
      const stale = writeUnit(cache, staleProfile, old);
      // A newer fingerprint must still be invalidated when its output is evicted.
      const fingerprintTime = new Date("2021-01-01T00:00:00Z");
      utimesSync(stale[1], fingerprintTime, fingerprintTime);
      const fresh = writeUnit(cache, freshProfile, new Date("2019-01-01T00:00:00Z"));
      const { CARGO_TARGET_DIR } = workspaceCargoPaths(cache, join(cache, "fixture"));
      const workspace = writeUnit(CARGO_TARGET_DIR, staleProfile, new Date("2022-01-01T00:00:00Z"));

      await withCacheUse(cache, async lease => {
        const event = JSON.stringify({ reason: "build-script-executed", out_dir: join(fresh[0], "..") });
        const child = spawnCacheCargo(process.execPath, ["-e", "console.log(process.argv[1])", event], {
          env: cacheChildEnvironment(process.env, lease), stdio: ["ignore", "ignore", "inherit"],
        });
        assert.deepEqual(await once(child, "close"), [0, null]);
        assert.equal(reclaimLeastRecentlyUsed(cache, 0), null);
      });

      const { total } = reclaimLeastRecentlyUsed(cache, Number.MAX_SAFE_INTEGER);
      const { removed } = reclaimLeastRecentlyUsed(cache, total - 1);
      assert.equal(existsSync(stale[1]), false, "evicting bindgen.rs must invalidate its fingerprint");
      assert.deepEqual(new Set(removed), new Set(stale));
      for (const path of stale.slice(0, 3)) assert.equal(existsSync(join(path, "..")), false);
      for (const path of [...fresh, ...workspace]) assert.equal(readFileSync(path, "utf8"), "data");
    } finally {
      rmSync(cache, { recursive: true, force: true });
    }
  });
}

test("the cap is twice the measured footprint rounded up to 1 GiB", () => {
  const gib = 1024 ** 3;
  assert.equal(roundCapBytes(gib + 1), 3 * gib);
  assert.equal(roundCapBytes(2 * gib), 4 * gib);
});

test("two drivers can share the cache and reclaim waits for the last reader", async () => {
  const directory = prepareSharedTarget(mkdtempSync(join(tmpdir(), "rust-target-cache-")));
  try {
    const file = join(directory, "artifact");
    writeFileSync(file, "cached");
    await withCacheUse(directory, async () => {
      await withCacheUse(directory, () => {
        assert.equal(reclaimLeastRecentlyUsed(directory, 0), null);
        assert.equal(readFileSync(file, "utf8"), "cached");
      });
      assert.equal(reclaimLeastRecentlyUsed(directory, 0), null);
    });
    assert.deepEqual(reclaimLeastRecentlyUsed(directory, 0).removed, [file]);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

for (const profile of ["debug", "release"]) {
  test(`two Cargo workspaces rebuild after reclaiming a real ${profile} build-script unit`,
    () => verifyCargoRebuild(profile));
}

/* Cargo puts a `--target <triple>` build under <triple>/<profile>. libsqlite3-sys and
 * exacl copy a 2006-dated file from the registry into OUT_DIR, and `fs::copy` keeps
 * that mtime, so that output is the oldest file in the whole cache. Reclaim evicted it
 * alone, left the unit's fingerprint, and the next build failed on
 * `couldn't read .../out/bindgen.rs` instead of rerunning the build script. */
test("a --target build script output is reclaimed with its unit and the next build reruns it",
  () => verifyTargetTripleRebuild(hostTriple()));

async function verifyTargetTripleRebuild(triple) {
  const root = mkdtempSync(join(tmpdir(), "rust-target-triple-"));
  try {
    const cargo = resolveCargo(join(import.meta.dirname, ".."), {
      ...process.env, RUSTUP_AUTO_INSTALL: "0",
    });
    assert.ok(cargo, "Cargo matching the engine's toolchain is required");
    const cache = prepareSharedTarget(join(root, "shared"));
    const dependency = join(root, "dep-copied-bindings");
    const app = join(root, "app");
    for (const directory of [dependency, app]) mkdirSync(join(directory, "src"), { recursive: true });
    const prebuilt = join(dependency, "prebuilt");
    mkdirSync(prebuilt);
    writeFileSync(join(prebuilt, "bindings.rs"), 'pub const LABEL: &str = "dep";\n');
    // Crate sources keep their original timestamps in the registry.
    const ancient = new Date("2006-07-24T09:21:28Z");
    utimesSync(join(prebuilt, "bindings.rs"), ancient, ancient);
    writeFileSync(join(dependency, "Cargo.toml"),
      '[package]\nname = "dep-copied-bindings"\nversion = "0.1.0"\nedition = "2021"\n');
    writeFileSync(join(dependency, "build.rs"), `
      fn main() {
          println!("cargo:rerun-if-changed=prebuilt/bindings.rs");
          let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
          std::fs::copy("prebuilt/bindings.rs", out.join("bindings.rs")).unwrap();
      }
    `);
    writeFileSync(join(dependency, "src", "lib.rs"), 'include!(concat!(env!("OUT_DIR"), "/bindings.rs"));\n');
    writeFileSync(join(app, "Cargo.toml"), `[package]
name = "triple-fixture"
version = "0.1.0"
edition = "2021"

[dependencies]
dep-copied-bindings = { path = "../dep-copied-bindings" }
`);
    writeFileSync(join(app, "src", "main.rs"), 'fn main() { println!("{}", dep_copied_bindings::LABEL); }');
    const env = { ...cargo.env, CARGO_INCREMENTAL: "0", CARGO_TARGET_DIR: join(root, "target"), CARGO_BUILD_BUILD_DIR: cache };
    const build = () => runFile(cargo.cargo, ["build", "--offline", "--locked", "--target", triple, "--release"],
      { cwd: app, env });
    // Create the lock file the locked rebuild below relies on.
    await runFile(cargo.cargo, ["generate-lockfile", "--offline"], { cwd: app, env });
    await build();
    const buildDir = join(cache, triple, "release", "build");
    const bindings = readdirSync(buildDir, { recursive: true })
      .filter(name => name.endsWith("bindings.rs")).map(name => join(buildDir, name)).find(existsSync);
    assert.ok(bindings, "the copied output is under <triple>/<profile>/build");
    assert.ok(statSync(bindings).mtimeMs < ancient.getTime() + 1000,
      `fs::copy keeps the 2006 mtime (got ${statSync(bindings).mtime.toISOString()})`);
    const unit = bindings.slice(buildDir.length + 1).split(/[\\/]/)[0];
    const profile = join(cache, triple, "release");
    const fingerprint = join(profile, ".fingerprint", unit);
    assert.ok(existsSync(fingerprint));

    // Cargo reports a fresh unit by its fingerprint file, and the guardian records a
    // use receipt for exactly that path. The receipt must protect the whole unit: in
    // the incident the 2006-dated output beside it had no receipt of its own.
    await withCacheUse(cache, async lease => {
      const child = spawnCacheCargo(cargo.cargo, ["build", "--offline", "--locked", "--target", triple, "--release",
        "--message-format=json-render-diagnostics"], { cwd: app, env: cacheChildEnvironment(env, lease), stdio: ["ignore", "pipe", "inherit"] });
      const closed = once(child, "close");
      const events = [];
      for await (const line of createInterface({ input: child.stdout })) events.push(JSON.parse(line));
      assert.deepEqual(await closed, [0, null]);
      assert.ok(events.filter(event => event.reason === "compiler-artifact").every(event => event.fresh));
    }, cache);
    // The receipt is the durable fact this test rests on, so it is read back
    // before anything depends on it: the guardian wrote one for this unit.
    const receipts = join(cache, ".last-used");
    const receiptOf = (key) => join(receipts, createHash("sha256").update(key).digest("hex"));
    const protectedKey = unitKey(cache, join(profile, ".fingerprint", unit, "invoked.timestamp"));
    assert.ok(existsSync(receiptOf(protectedKey)), "the guardian records a use receipt for the protected unit");

    // The incident this guards against: the 2006-dated copy was a unit of its
    // own, with no receipt, and was evicted while its build script's receipt
    // stayed behind. Simulate that condition: every other unit loses its
    // receipt, so the protected unit is the only one a receipt vouches for. The
    // real incident produced that state on its own; here it is arranged, which
    // makes the outcome of evicting one unit independent of how four equally
    // fresh units happen to hash.
    const { total: warm } = reclaimLeastRecentlyUsed(cache, Number.MAX_SAFE_INTEGER);
    for (const name of readdirSync(receipts)) {
      if (name !== basename(receiptOf(protectedKey))) rmSync(join(receipts, name));
    }
    const { removed: warmRemoved } = reclaimLeastRecentlyUsed(cache, warm - 1);
    assert.ok(warmRemoved.length > 0, "one unit is evicted to come under the limit");
    assert.equal(warmRemoved.some(path => path.includes(`${sep}${unit}${sep}`)), false,
      "a unit whose fingerprint has a use receipt keeps its 2006-dated output");
    assert.ok(existsSync(bindings) && existsSync(join(fingerprint, "run-build-script-build-script-build")),
      "the protected unit is intact: its 2006-dated output and its fingerprint");

    // Once the unit is the oldest thing in the cache, as after other builds have
    // refreshed everything else, a cache barely over its limit evicts it as a whole.
    for (const directory of [join(buildDir, unit), fingerprint]) {
      for (const file of readdirSync(directory, { recursive: true, withFileTypes: true })) {
        if (file.isFile()) utimesSync(join(file.parentPath, file.name), ancient, ancient);
      }
    }
    for (const name of readdirSync(join(cache, ".last-used"))) rmSync(join(cache, ".last-used", name));
    const { total } = reclaimLeastRecentlyUsed(cache, Number.MAX_SAFE_INTEGER);
    const { removed } = reclaimLeastRecentlyUsed(cache, total - 1);
    assert.ok(removed.length >= 1);
    assert.equal(existsSync(bindings), false, "the oldest unit is the one evicted");
    // No unit may survive partially: Cargo would trust a leftover fingerprint and fail
    // on a missing output instead of rerunning the build script.
    for (const directory of ["build", ".fingerprint", "incremental"]) {
      const parent = join(profile, directory);
      for (const name of existsSync(parent) ? readdirSync(parent) : []) {
        const evicted = [...warmRemoved, ...removed].some(path => path.includes(`${sep}${directory}${sep}${name}${sep}`));
        assert.equal(existsSync(join(parent, name)), !evicted,
          `${directory}/${name} is evicted as a whole or untouched, never split`);
      }
    }
    assert.equal(existsSync(fingerprint), false, "its freshness record goes with it so Cargo reruns the build script");
    await build();
    const { stdout } = await runFile(join(root, "target", triple, "release",
      "triple-fixture" + (process.platform === "win32" ? ".exe" : "")));
    assert.equal(stdout.trim(), "dep");
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

async function verifyCargoRebuild(profile) {
  const root = mkdtempSync(join(tmpdir(), "rust-target-cargo-"));
  try {
    const cargo = resolveCargo(join(import.meta.dirname, ".."), {
      ...process.env, RUSTUP_AUTO_INSTALL: "0",
    });
    assert.ok(cargo, "Cargo matching the engine's toolchain is required");
    const cache = prepareSharedTarget(join(root, "shared"));
    const workspaces = ["first", "second"].map(label => {
      const cwd = join(root, label);
      mkdirSync(join(cwd, "src"), { recursive: true });
      writeFileSync(join(cwd, "Cargo.toml"),
        '[package]\nname = "cache-fixture"\nversion = "0.1.0"\nedition = "2021"\n');
      writeFileSync(join(cwd, "build.rs"), `
        fn main() {
            let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
            std::fs::write(out.join("bindings.rs"), r#"const LABEL: &str = "${label}";"#).unwrap();
        }
      `);
      writeFileSync(join(cwd, "src/main.rs"), `
        include!(concat!(env!("OUT_DIR"), "/bindings.rs"));
        fn main() { println!("{LABEL}"); }
      `);
      return { cwd, label };
    });
    async function build({ cwd, label }, locked = false) {
      return withCacheUse(cache, async () => {
        const paths = workspaceCargoPaths(cache, cwd);
        await runFile(cargo.cargo, ["build", "--offline",
          ...(profile === "release" ? ["--release"] : []), ...(locked ? ["--locked"] : [])], {
          cwd, env: { ...cargo.env, ...paths, CARGO_INCREMENTAL: "0" },
        });
        const executable = "cache-fixture" + (process.platform === "win32" ? ".exe" : "");
        const { stdout } = await runFile(join(paths.CARGO_TARGET_DIR, profile, executable));
        assert.equal(stdout.trim(), label);
        assert.equal(existsSync(join(cwd, "target")), false);
        return paths;
      }, cwd);
    }

    const paths = await Promise.all(workspaces.map(workspace => build(workspace)));
    assert.notEqual(paths[0].CARGO_TARGET_DIR, paths[1].CARGO_TARGET_DIR);
    const buildDir = join(paths[0].CARGO_BUILD_BUILD_DIR, profile, "build");
    const bindings = readdirSync(buildDir, { recursive: true })
      .filter(name => name.endsWith("bindings.rs"))
      .map(name => join(buildDir, name))
      .find(path => readFileSync(path, "utf8").includes('"first"'));
    assert.ok(bindings);
    const unit = bindings.slice(buildDir.length + 1).split(/[\\/]/)[0];
    const fingerprint = join(buildDir, "..", ".fingerprint", unit);
    const old = new Date("2020-01-01T00:00:00Z");
    for (const directory of [join(buildDir, unit), fingerprint]) {
      for (const file of readdirSync(directory, { recursive: true, withFileTypes: true })) {
        if (file.isFile()) utimesSync(join(file.parentPath, file.name), old, old);
      }
    }
    const { total } = reclaimLeastRecentlyUsed(cache, Number.MAX_SAFE_INTEGER);
    const result = reclaimLeastRecentlyUsed(cache, total - 1);
    assert.ok(result.removed.includes(bindings));
    assert.equal(existsSync(fingerprint), false);
    await Promise.all(workspaces.map(workspace => build(workspace, true)));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

for (const killed of ["driver", ...(process.platform === "win32" ? [] : ["guardian"])]) {
  test(`an active child protects the cache after its ${killed} is killed`, { timeout: 10000 }, async () => {
    const root = prepareSharedTarget(mkdtempSync(join(tmpdir(), "rust-target-interrupted-")));
    const marker = join(root, "finish-child");
    const artifact = join(root, "artifact");
    writeFileSync(artifact, "cached");
    const command = `
      import { once } from "node:events";
      import { withCacheUse, cacheChildEnvironment, spawnCacheChild }
        from ${JSON.stringify(new URL("./rust-target-cache.mjs", import.meta.url).href)};
      const [cache, finish, target] = process.argv.slice(1);
      await withCacheUse(cache, async lease => {
        const env = cacheChildEnvironment(process.env, lease);
        const child = spawnCacheChild(process.execPath, [
          "--input-type=module", "-e", ${JSON.stringify(`
            import { existsSync, readFileSync } from "node:fs";
            import { setTimeout as delay } from "node:timers/promises";
            const [finish, target] = process.argv.slice(1);
            console.log("ready");
            const deadline = Date.now() + 7000;
            while (!existsSync(finish) && Date.now() < deadline) await delay(10);
            if (existsSync(finish)) console.log(readFileSync(target, "utf8"));
          `)}, finish, target
        ], { detached: true, stdio: "inherit", env });
        console.log(child.pid);
        await once(child, "exit");
      }, cache);
    `;
    const driver = spawn(process.execPath, ["--input-type=module", "-e", command, root, marker, artifact], {
      stdio: ["ignore", "pipe", "inherit"],
    });
    const exit = once(driver, "exit");
    const closed = once(driver, "close");
    const output = createInterface({ input: driver.stdout })[Symbol.asyncIterator]();
    try {
      const guardian = Number((await output.next()).value);
      assert.equal((await output.next()).value, "ready");
      assert.ok(killed === "driver" ? driver.kill("SIGKILL") : process.kill(guardian, "SIGKILL"));
      await exit;
      assert.equal(reclaimLeastRecentlyUsed(root, 0), null);
      writeFileSync(marker, "");
      assert.equal((await output.next()).value, "cached");
      await closed;
      // Stdio closes with the guardian process. A process can close its file
      // descriptors just before exit, so wait on the actual exclusion condition.
      const deadline = Date.now() + 1000;
      let reclaimed;
      do {
        reclaimed = reclaimLeastRecentlyUsed(root, 0);
        if (reclaimed) break;
        await delay(10);
      } while (Date.now() < deadline);
      assert.ok(reclaimed?.removed.includes(artifact));
    } finally {
      driver.kill("SIGKILL");
      writeFileSync(marker, "");
      await closed;
      rmSync(root, { recursive: true, force: true });
    }
  });
}

test("a freshly reused build script survives reclaim without changing Cargo fingerprints", async () => {
  const root = mkdtempSync(join(tmpdir(), "rust-target-reuse-"));
  try {
    const cache = prepareSharedTarget(join(root, "cache"));
    const cwd = join(root, "fixture");
    mkdirSync(join(cwd, "src"), { recursive: true });
    writeFileSync(join(cwd, "Cargo.toml"), '[package]\nname = "reuse-fixture"\nversion = "0.1.0"\nedition = "2021"\n');
    writeFileSync(join(cwd, "src/main.rs"), "fn main() {}");
    writeFileSync(join(cwd, "build.rs"), 'fn main() { println!("cargo:rerun-if-changed=build.rs"); }');
    const cargo = resolveCargo(join(import.meta.dirname, ".."), { ...process.env, RUSTUP_AUTO_INSTALL: "0" });
    assert.ok(cargo, "Cargo matching the engine's toolchain is required");
    const paths = workspaceCargoPaths(cache, cwd);
    const args = ["build", "--offline", "--message-format=json-render-diagnostics"];
    const env = { ...cargo.env, ...paths, CARGO_INCREMENTAL: "0" };
    // Populate the cache without publishing a use receipt, as an older driver did.
    await runFile(cargo.cargo, args, { cwd, env });
    const stale = join(cache, "other-workspace.tmp");
    const prior = new Date();
    writeFileSync(stale, "one unused unit");
    utimesSync(stale, prior, prior);
    await withCacheUse(cache, async lease => {
      const child = spawnCacheCargo(cargo.cargo, args, {
        cwd, env: cacheChildEnvironment(env, lease), stdio: ["ignore", "pipe", "inherit"],
      });
      const closed = once(child, "close");
      const messages = createInterface({ input: child.stdout });
      const events = [];
      for await (const line of messages) events.push(JSON.parse(line));
      assert.deepEqual(await closed, [0, null]);
      assert.ok(events.some(event => event.reason === "build-script-executed"));
      assert.ok(events.filter(event => event.reason === "compiler-artifact").every(event => event.fresh));
    }, cwd);
    const before = reclaimLeastRecentlyUsed(cache, Number.MAX_SAFE_INTEGER);
    const result = reclaimLeastRecentlyUsed(cache, before.total - 1);
    assert.deepEqual(result.removed, [stale]);
    const { stdout } = await runFile(cargo.cargo, args, { cwd, env });
    assert.ok(stdout.split("\n").filter(Boolean).map(JSON.parse)
      .filter(event => event.reason === "compiler-artifact").every(event => event.fresh));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("a Cargo fingerprint between a long artifact and its newline preserves the full receipt", async () => {
  const root = mkdtempSync(join(tmpdir(), "rust-target-joined-"));
  try {
    const cache = prepareSharedTarget(join(root, "cache"));
    const artifact = JSON.stringify({ reason: "compiler-artifact", filenames: [], target: { name: "x".repeat(1080) } });
    const trace = "  12.571293875s DEBUG cargo::core::compiler::fingerprint: write fingerprint (abcdef) : /unit";
    const invalid = artifact.slice(0, -1) + trace;
    const unrelated = artifact + " compiler error";
    const input = [artifact + trace, "", invalid, unrelated, "test result: FAILED"].join("\n");
    await withCacheUse(cache, async lease => {
      const child = spawnCacheCargo(process.execPath, ["-e", "process.stdout.write(process.argv[1])", input], {
        env: cacheChildEnvironment(process.env, lease), stdio: ["ignore", "pipe", "inherit"],
      });
      const closed = once(child, "close");
      const lines = [];
      for await (const line of createInterface({ input: child.stdout })) lines.push(line);
      assert.deepEqual(await closed, [0, null]);
      assert.deepEqual(lines, [artifact, "", invalid, unrelated, "test result: FAILED"]);
    });
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("targeted Cargo runs use the shared cache, respect its exit limit and forward filters", async () => {
  const root = join(import.meta.dirname, "..");
  const temp = mkdtempSync(join(tmpdir(), "rust-target-focused-"));
  try {
    const cache = join(temp, "shared");
    const unmanaged = join(temp, "local");
    const env = { ...process.env, ANYWHERE_DRIVER_TARGET_DIR: cache, ANYWHERE_DRIVER_TARGET_LIMIT: "1",
      CARGO_BUILD_BUILD_DIR: unmanaged, CARGO_TARGET_DIR: unmanaged };
    const run = (...args) => runFile(process.execPath, [join(root, "scripts/test-engine.mjs"), "cargo", ...args],
      { cwd: root, env });
    const { stdout } = await run("test", "-p", "anywhere-engine-core", "--lib", "--", "orders_by_call_identity");
    assert.match(stdout, /1 passed; 0 failed/);
    assert.equal(existsSync(unmanaged), false);
    assert.equal(readFileSync(join(cache, ".anywhere-test-cache"), "utf8"), CACHE_MARKER);
    assert.equal(reclaimLeastRecentlyUsed(cache, Number.MAX_SAFE_INTEGER).total, 0);
    await assert.rejects(run("build", "--target-dir", unmanaged), { code: 2 });
    await assert.rejects(run("clean"), { code: 2 });
    await assert.rejects(run("check", "-p", "not-a-harness-crate"), { code: 101 });
    assert.equal(existsSync(unmanaged), false);
  } finally {
    rmSync(temp, { recursive: true, force: true });
  }
});

test("direct engine development builds do not accumulate incremental units or debug symbols", async () => {
  const root = join(import.meta.dirname, "..");
  const cargo = resolveCargo(root, { ...process.env, RUSTUP_AUTO_INSTALL: "0" });
  assert.ok(cargo);
  const target = mkdtempSync(join(tmpdir(), "rust-target-local-"));
  try {
    const env = { ...cargo.env, CARGO_TARGET_DIR: target, CARGO_BUILD_BUILD_DIR: target };
    for (const key of ["CARGO_INCREMENTAL", "CARGO_PROFILE_DEV_DEBUG", "CARGO_PROFILE_TEST_DEBUG",
      "CARGO_PROFILE_DEV_INCREMENTAL", "CARGO_PROFILE_TEST_INCREMENTAL", "RUSTC_WORKSPACE_WRAPPER"]) delete env[key];
    const { stdout } = await runFile(cargo.cargo, ["test", "--no-run", "--offline", "--locked", "-p",
      "anywhere-engine-core", "--lib", "--message-format=json"], { cwd: join(root, "packages/engine"), env });
    const built = stdout.trim().split("\n").map(line => JSON.parse(line)).find(row => row.executable);
    assert.ok(built);
    assert.equal(built.profile.debuginfo, 0);
    const incremental = join(target, "debug/incremental");
    assert.ok(!existsSync(incremental) || readdirSync(incremental).length === 0);
  } finally {
    rmSync(target, { recursive: true, force: true });
  }
});
