import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";
import test from "node:test";
import { systemTool } from "./host-tools.mjs";
import { archiveWorktree } from "./worktree.mjs";

const command = join(import.meta.dirname, "worktree.mjs");
const run = (cwd, binary, args, options) => spawnSync(binary, args, { cwd, encoding: "utf8", ...options });
function succeeded(result) {
  assert.ifError(result.error);
  assert.equal(result.status, 0, result.stderr);
  return result.stdout.trim();
}
const git = (cwd, ...args) => succeeded(run(cwd, "git", args));

function fixture(t, setupStatus = 0) {
  const directory = mkdtempSync(join(tmpdir(), "aw-worktree-lifecycle-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const repo = join(directory, "example");
  const home = join(directory, "home");
  const worktree = join(home, ".codex", "worktrees", "sample", "example");
  const archives = join(home, ".codex", "worktree-archives");
  const cache = join(directory, "rust-target");
  mkdirSync(repo);
  mkdirSync(home);
  mkdirSync(cache);
  writeFileSync(join(cache, "retained"), "cache");
  git(repo, "init", "-q", "-b", "main");
  git(repo, "config", "user.email", "test@example.org");
  git(repo, "config", "user.name", "Worktree Fixture");
  writeFileSync(join(repo, ".gitignore"), "dist/\n.harness/\n*.local\n");
  writeFileSync(join(repo, "tracked"), "committed\n");
  writeFileSync(join(repo, "deleted"), "committed deletion\n");
  writeFileSync(join(repo, "package.json"), JSON.stringify({ scripts: { setup: "node setup.mjs" } }));
  writeFileSync(join(repo, "setup.mjs"), `
    import { writeFileSync } from 'node:fs';
    writeFileSync('setup.log.local', process.env.ANYWHERE_DRIVER_TARGET_DIR);
    process.exitCode = ${setupStatus};
  `);
  git(repo, "add", ".");
  git(repo, "commit", "-qm", "base");
  const env = { ...process.env, HOME: home, USERPROFILE: home, ANYWHERE_DRIVER_TARGET_DIR: cache };
  const invoke = (...args) => run(repo, process.execPath, [command, ...args], { env });
  return { repo, worktree, archives, cache, invoke, directory, env };
}

test("creates a named branch worktree and runs setup in the new checkout", t => {
  const { repo, worktree, cache, invoke } = fixture(t);
  const base = git(repo, "rev-parse", "HEAD");
  writeFileSync(join(repo, "tracked"), "another commit\n");
  git(repo, "commit", "-qam", "second");
  succeeded(invoke("create", "sample", base));
  assert.equal(git(worktree, "branch", "--show-current"), "codex/sample");
  assert.equal(git(worktree, "rev-parse", "HEAD"), base);
  assert.equal(readFileSync(join(worktree, "setup.log.local"), "utf8"), cache);
  assert.equal(git(repo, "branch", "--show-current"), "main");
});

test("archives recoverable staged, unstaged and untracked changes before removing the worktree", t => {
  const { repo, worktree, archives, cache, invoke, directory } = fixture(t);
  succeeded(invoke("create", "sample"));
  writeFileSync(join(worktree, "tracked"), "staged\n");
  const binary = Buffer.from([0, 128, 255, 0]);
  writeFileSync(join(worktree, "new binary"), binary);
  git(worktree, "add", "tracked", "new binary");
  writeFileSync(join(worktree, "tracked"), "unstaged\n");
  writeFileSync(join(worktree, "intent"), "intent only\n");
  git(worktree, "add", "-N", "intent");
  rmSync(join(worktree, "deleted"));
  mkdirSync(join(worktree, ".harness"));
  writeFileSync(join(worktree, ".harness", "results.json"), "{}");
  writeFileSync(join(worktree, "draft with spaces.md"), "draft\n");
  symlinkSync("draft with spaces.md", join(worktree, "draft link"));
  succeeded(invoke("remove", "sample"));
  assert.equal(existsSync(worktree), false);
  assert.equal(existsSync(join(cache, "retained")), true);
  const [name, extra] = readdirSync(archives);
  assert.equal(extra, undefined);
  assert.match(name, /\.tar\.gz$/);
  const archive = join(archives, name);
  if (process.platform !== "win32") {
    assert.equal(statSync(archive).mode & 0o777, 0o600);
  } else {
    const sid = spawnSync(systemTool("whoami"), ["/user", "/fo", "csv", "/nh"], { encoding: "utf8", windowsHide: true });
    assert.equal(sid.status, 0, sid.stderr);
    const userSid = sid.stdout.match(/S-1-\d+(?:-\d+)+/u)?.[0];
    assert.ok(userSid);
    const normalizeSid = value => ({ SY: "S-1-5-18", BA: "S-1-5-32-544" })[value] ?? value;
    const icacls = join(process.env.SystemRoot ?? process.env.SYSTEMROOT, "System32", "icacls.exe");
    const acl = spawnSync(icacls, [archives],
      { encoding: "utf8", windowsHide: true });
    assert.equal(acl.status, 0, acl.stderr);
    const saved = join(directory, "archive-acl.txt");
    assert.equal(spawnSync(icacls, [archives, "/save", saved], { encoding: "utf8", windowsHide: true }).status, 0);
    const descriptor = readFileSync(saved, "utf16le").split(/\r?\n/u).find(line => line.startsWith("D:"));
    assert.ok(descriptor?.startsWith("D:P"));
    const entries = [...descriptor.matchAll(/\(([^)]*)\)/gu)].map(match => match[1].split(";"));
    assert.deepEqual(entries.map(parts => normalizeSid(parts[5])).sort(),
      [userSid, "S-1-5-18", "S-1-5-32-544"].sort());
    assert.ok(entries.every(parts => parts.length === 6 && parts[0] === "A" && parts[1] === "OICI" && parts[2] === "FA"));
    const archiveAcl = join(directory, "archive-file-acl.txt");
    assert.equal(spawnSync(icacls, [archive, "/save", archiveAcl], { encoding: "utf8", windowsHide: true }).status, 0);
    const archiveDescriptor = readFileSync(archiveAcl, "utf16le").split(/\r?\n/u).find(line => line.startsWith("D:"));
    const archiveEntries = [...archiveDescriptor.matchAll(/\(([^)]*)\)/gu)].map(match => match[1].split(";"));
    assert.deepEqual(archiveEntries.map(parts => normalizeSid(parts[5])).sort(),
      [userSid, "S-1-5-18", "S-1-5-32-544"].sort());
  }
  const extracted = join(directory, "extracted");
  mkdirSync(extracted);
  succeeded(run(extracted, systemTool("tar"), ["-xzf", archive]));
  const metadata = JSON.parse(readFileSync(join(extracted, "metadata.json"), "utf8"));
  assert.equal(metadata.head, git(repo, "rev-parse", "HEAD"));
  assert.equal(metadata.branch, "codex/sample");
  git(repo, "apply", "--index", join(extracted, "staged.patch"));
  git(repo, "apply", join(extracted, "unstaged.patch"));
  git(repo, "add", "-N", "--", ...metadata.intentToAdd);
  assert.equal(git(repo, "show", ":tracked"), "staged");
  assert.equal(readFileSync(join(repo, "tracked"), "utf8").replace(/\r\n/gu, "\n"), "unstaged\n");
  assert.equal(existsSync(join(repo, "deleted")), false);
  assert.deepEqual(readFileSync(join(repo, "new binary")), binary);
  assert.deepEqual(metadata.intentToAdd, ["intent"]);
  assert.match(git(repo, "diff", "--name-status"), /A\s+intent/);
  assert.equal(readFileSync(join(repo, "intent"), "utf8").replace(/\r\n/gu, "\n"), "intent only\n");
  assert.equal(readFileSync(join(extracted, "untracked", "draft link"), "utf8"), "draft\n");
  assert.equal(existsSync(join(extracted, "untracked", ".harness")), false);
});

test("failed archive creation keeps the worktree and its uncommitted files", t => {
  const { worktree, archives, invoke } = fixture(t);
  succeeded(invoke("create", "sample"));
  writeFileSync(join(worktree, "draft"), "keep me");
  writeFileSync(archives, "blocks creating the archive directory");
  assert.notEqual(invoke("remove", "sample").status, 0);
  assert.equal(readFileSync(join(worktree, "draft"), "utf8"), "keep me");
  assert.equal(git(worktree, "branch", "--show-current"), "codex/sample");
});

test("refuses removal when a file changes while the archive is being written", t => {
  const { worktree, archives, invoke, directory, env } = fixture(t);
  succeeded(invoke("create", "sample"));
  writeFileSync(join(worktree, "draft"), "first");
  const tar = process.platform === "win32"
    ? join(process.env.SystemRoot ?? process.env.SYSTEMROOT, "System32", "tar.exe")
    : succeeded(run(directory, "which", ["tar"]));
  assert.throws(() => archiveWorktree(worktree, "sample", { archiveDirectory: archives,
    createArchive(payload, pending) {
      writeFileSync(join(worktree, "draft"), "changed");
      return run(payload, tar, ["-czf", pending, "."]);
    },
  }), /changed during archiving/);
  assert.equal(readFileSync(join(worktree, "draft"), "utf8"), "changed");
  assert.deepEqual(readdirSync(archives), []);
});

test("refuses paths outside the worktree naming scheme and keeps a checkout when setup fails", t => {
  const { repo, worktree, invoke } = fixture(t, 7);
  assert.notEqual(invoke("remove", "../../example").status, 0);
  assert.equal(invoke("create", "sample").status, 7);
  assert.equal(git(worktree, "branch", "--show-current"), "codex/sample");
  assert.equal(git(repo, "branch", "--show-current"), "main");
});
