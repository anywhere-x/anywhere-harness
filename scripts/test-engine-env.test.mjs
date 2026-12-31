import assert from "node:assert/strict";
import childProcess from "node:child_process";
import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, delimiter, dirname, join, resolve } from "node:path";
import test from "node:test";
import { CACHE_MARKER, CACHE_MARKER_NAME } from "./rust-target-cache.mjs";
import { databaseProblem, databaseVersion, nodeInstall, nodeMinimum, posixShellPath, satisfiesNode } from "./machine.mjs";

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

// ---- PostgreSQL suitability is read from pg_config, and the cluster tier needs SSL too ----------
// The standard tier needs a server with LZ4 (AR-17). The cluster tier's store-contract fixture
// starts that server with `ssl=on` and connects with verify-full, so a build without SSL passes
// `npm run setup` and then dies the moment the cluster tier runs — with one line, "postgres 启动
// 失败", because the fixture removes its logs on failure. A PostgreSQL built with --with-lz4 but
// without --with-ssl=openssl did exactly this on 2026-12-29 and cost an afternoon. setup must
// refuse it up front, and say which of the two it is missing.

/** A bin directory of stand-ins answering `--version` the way the real tools do. POSIX runs the
 * scripts as they are. Windows cannot run a `#!/bin/sh` file: there the stand-ins are empty
 * `.exe` files, which is what the detection looks for, and `spawnSync` answers for them. */
function fakePostgresBin(t, configure) {
  const bin = mkdtempSync(join(realpathSync(tmpdir()), "machine-pg-"));
  t.after(() => rmSync(bin, { recursive: true, force: true }));
  if (process.platform !== "win32") {
    const script = (name, body) => writeFileSync(join(bin, name), `#!/bin/sh\n${body}\n`, { mode: 0o755 });
    for (const name of ["postgres", "initdb", "psql"]) script(name, 'echo "postgres (PostgreSQL) 16.9"');
    script("pg_config", `echo "${configure}"`);
    return bin;
  }
  const answers = {
    postgres: () => "postgres (PostgreSQL) 16.9",
    initdb: () => "postgres (PostgreSQL) 16.9",
    psql: () => "postgres (PostgreSQL) 16.9",
    pg_config: (args) => (args.includes("--configure") ? configure : ""),
  };
  for (const name of Object.keys(answers)) writeFileSync(join(bin, `${name}.exe`), "");
  const spawn = childProcess.spawnSync;
  t.mock.method(childProcess, "spawnSync", (...args) => {
    const answer = answers[basename(String(args[0])).replace(/\.exe$/, "")];
    return answer ? { status: 0, signal: null, stdout: `${answer(args[1] ?? [])}\n`, stderr: "" } : spawn(...args);
  });
  return bin;
}

const LZ4_ONLY = "'--prefix=/x' '--with-lz4' '--without-icu'";
const LZ4_AND_SSL = "'--prefix=/x' '--with-lz4' '--with-ssl=openssl' '--without-icu'";

test("a PostgreSQL with LZ4 but without SSL is refused, and the refusal names SSL rather than LZ4", (t) => {
  const lz4Only = fakePostgresBin(t, LZ4_ONLY);
  assert.equal(databaseVersion("postgres", lz4Only), null, "no SSL: not suitable for this repository's tiers");
  const problem = databaseProblem("postgres", lz4Only);
  assert.equal(problem.kind, "unsuitable");
  assert.match(problem.detail, /--with-ssl=openssl/);
  assert.doesNotMatch(problem.detail, /with-lz4/, "it HAS lz4; saying otherwise sends the person to rebuild the wrong thing");
});

test("a PostgreSQL with both LZ4 and SSL is suitable, and the old --with-openssl spelling counts too", (t) => {
  assert.match(databaseVersion("postgres", fakePostgresBin(t, LZ4_AND_SSL)) ?? "", /16\.9/);
  assert.match(databaseVersion("postgres", fakePostgresBin(t, "'--with-lz4' '--with-openssl'")) ?? "", /16\.9/, "the pre-16 spelling is the same option");
});

test("a PostgreSQL with SSL but without LZ4 is still refused for LZ4, and that is what it says", (t) => {
  const sslOnly = fakePostgresBin(t, "'--with-ssl=openssl' '--without-icu'");
  assert.equal(databaseVersion("postgres", sslOnly), null);
  assert.match(databaseProblem("postgres", sslOnly).detail, /--with-lz4/);
});

/** A MySQL base directory of stand-ins answering `--version` the way mysqld does, in the same two
 * ways as `fakePostgresBin`: scripts POSIX runs, empty `.exe` files Windows only names. */
function fakeMysqlBase(t, reported) {
  const base = mkdtempSync(join(realpathSync(tmpdir()), "machine-mysql-"));
  t.after(() => rmSync(base, { recursive: true, force: true }));
  mkdirSync(join(base, "bin"));
  for (const name of ["mysqld", "mysql"]) {
    const file = join(base, "bin", name);
    if (process.platform === "win32") writeFileSync(`${file}.exe`, "");
    else writeFileSync(file, `#!/bin/sh\necho "${reported}"\n`, { mode: 0o755 });
  }
  if (process.platform === "win32") {
    const spawn = childProcess.spawnSync;
    t.mock.method(childProcess, "spawnSync", (...args) => (/mysqld(?:\.exe)?$/i.test(basename(String(args[0])))
      ? { status: 0, signal: null, stdout: `${reported}\n`, stderr: "" } : spawn(...args)));
  }
  return base;
}

test("a MySQL older than 9 is refused, and the refusal says what its performance_schema leaves unreadable", (t) => {
  // Measured on 2026-12-31: 8.4.11 records NULL SQL_TEXT and DIGEST_TEXT for statement/com/Execute,
  // the binary protocol's prepared executes; 9.6.0 records both. The Store contracts' statement
  // accounts classify those events by text, so on 8.4 they count nothing and fail.
  const older = fakeMysqlBase(t, "/x/bin/mysqld  Ver 8.4.11 for Win64 on x86_64 (MySQL Community Server - GPL)");
  assert.equal(databaseVersion("mysql", older), null);
  const problem = databaseProblem("mysql", older);
  assert.equal(problem.kind, "unsuitable");
  assert.match(problem.detail, /older than 9/);
  assert.match(problem.detail, /statement\/com\/Execute/);
});

test("a MariaDB is refused as MariaDB, not as a MySQL older than 9: it reports a 10 through the same Ver", (t) => {
  // `mysqld --version` on MariaDB signs its number `-MariaDB`. Read by the number alone it is 10, past the 9
  // floor, and setup would accept a server the Store contracts' statement accounts were never measured on.
  const mariadb = fakeMysqlBase(t, "C:\\Program Files\\MariaDB 10.11\\bin\\mysqld.exe  Ver 10.11.6-MariaDB for Win64 on AMD64 (MariaDB Community Server - GPL)");
  assert.equal(databaseVersion("mysql", mariadb), null);
  const problem = databaseProblem("mysql", mariadb);
  assert.equal(problem.kind, "unsuitable");
  assert.match(problem.detail, /Ver 10\.11\.6-MariaDB .* is MariaDB, which is not supported here/u);
  assert.doesNotMatch(problem.detail, /older than 9/u, "it is not older: that sends the person to install a newer version of the wrong server");
});

test("a MySQL 9 is suitable", (t) => {
  const current = fakeMysqlBase(t, "/x/bin/mysqld  Ver 9.6.0 for macos.15 on arm64 (MySQL Community Server - GPL)");
  assert.match(databaseVersion("mysql", current) ?? "", /9\.6\.0/);
  assert.equal(databaseProblem("mysql", current).kind, "suitable");
});

/** A Git for Windows installation's shape under a temporary root: `mingw64/libexec/git-core` is what
 * `git --exec-path` answers, and the shell stands in the directory named, beside it; or nowhere. */
function fakeGit(t, shellDirectory) {
  const installation = mkdtempSync(join(realpathSync(tmpdir()), "machine-git-"));
  t.after(() => rmSync(installation, { recursive: true, force: true }));
  const core = join(installation, "mingw64", "libexec", "git-core");
  mkdirSync(core, { recursive: true });
  if (shellDirectory) {
    mkdirSync(join(installation, shellDirectory), { recursive: true });
    writeFileSync(join(installation, shellDirectory, "bash.exe"), "");
  }
  return { installation, core };
}

test("the POSIX shell on Windows is the variable's when set, else Git for Windows' bash where git is installed", (t) => {
  const { installation, core } = fakeGit(t, join("usr", "bin"));
  const ask = (env, execPath = core) => posixShellPath({ platform: "win32", env, execPath });
  assert.equal(ask({}), join(installation, "usr", "bin", "bash.exe"), "found two levels above git's exec path");
  assert.equal(ask({ ANYWHERE_TEST_POSIX_SHELL: "D:/shells/bash.exe" }), "D:/shells/bash.exe", "the variable wins, and is not looked at");
  assert.equal(ask({}, fakeGit(t, null).core), null, "no shell beside this git");
  assert.equal(posixShellPath({ platform: "linux", env: {}, execPath: core }), undefined, "a POSIX host has /bin/sh and asks for nothing");
});

test("asked without a path, the shell is looked up through `git --exec-path`, as the driver asks for it", (t) => {
  const { installation, core } = fakeGit(t, "bin");
  const spawn = childProcess.spawnSync;
  t.mock.method(childProcess, "spawnSync", (...args) => (args[0] === "git" && String(args[1]) === "--exec-path"
    ? { status: 0, signal: null, stdout: `${core}\n`, stderr: "" } : spawn(...args)));
  assert.equal(posixShellPath({ platform: "win32", env: {} }), join(installation, "bin", "bash.exe"));
});

test("without Git bash the Rust driver stops before the cache on Windows and reaches it on POSIX", (t) => {
  // An unowned cache makes the next boundary observable without compiling anything.
  const cache = mkdtempSync(join(tmpdir(), "test-shell-cache-"));
  t.after(() => rmSync(cache, { recursive: true, force: true }));
  const marker = join(cache, CACHE_MARKER_NAME);
  writeFileSync(marker, "not a driver cache");
  const windows = process.platform === "win32";
  const result = spawnSync(process.execPath, [resolve(root, "scripts/test-engine.mjs"), "cargo", "test", "-p", "anywhere-device-job-windows"], {
    cwd: root, encoding: "utf8",
    env: { ...process.env, ANYWHERE_TEST_POSIX_SHELL: "", ANYWHERE_DRIVER_TARGET_DIR: cache,
      PATH: windows ? [dirname(process.execPath), join(process.env.SystemRoot, "System32")].join(delimiter) : cache },
  });
  assert.equal(result.status, 1, result.stderr);
  if (windows) {
    assert.match(result.stderr, /POSIX shell missing for the Rust tests\. .*ANYWHERE_TEST_POSIX_SHELL/u);
  } else {
    assert.ok(result.stderr.includes(`Expected a test-driver cache marker at ${marker}`), result.stderr);
  }
  assert.doesNotMatch(result.stdout + result.stderr, /Compiling|Finished/u, "nothing was built");
});
