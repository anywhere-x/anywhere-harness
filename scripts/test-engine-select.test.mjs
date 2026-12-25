import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { changedPaths, rustDevelopmentSelection } from "./test-engine-select.mjs";

function repository(t) {
  const root = mkdtempSync(join(tmpdir(), "anywhere-dev-select-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const git = (...args) => execFileSync("git", args, { cwd: root, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
  const put = (file, data = file) => writeFileSync(join(root, file), data);
  const commit = (...files) => {
    git("add", "--", ...files);
    git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-m", "test");
  };
  git("init", "-b", "main");
  put(".gitignore", "ignored\n");
  put("deleted");
  put("unstaged");
  commit(".gitignore", "deleted", "unstaged");
  return { root, git, put, commit };
}

test("gets committed, staged, unstaged and untracked paths against an upstream merge base", t => {
  const { root, git, put, commit } = repository(t);
  git("switch", "-c", "feature");
  put("committed");
  commit("committed");
  put("staged");
  git("add", "staged");
  git("rm", "deleted");
  put("unstaged", "updated");
  put("untracked with space");
  put("ignored");
  git("branch", "--set-upstream-to=main");
  assert.deepEqual(changedPaths(root, []), ["committed", "deleted", "staged", "unstaged", "untracked with space"]);
});

test("requires --base without an upstream, and reports an empty change set", t => {
  const { root } = repository(t);
  assert.throws(() => changedPaths(root, []), /--base/);
  assert.deepEqual(changedPaths(root, ["--base", "HEAD"]), []);
});

test("explicit paths need no Git repository and reject paths outside it", t => {
  const root = mkdtempSync(join(tmpdir(), "anywhere-dev-paths-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  assert.deepEqual(changedPaths(root, ["--paths", "./relative file", "relative file"]), ["relative file"]);
  assert.throws(() => changedPaths(root, ["--paths", "../outside"]), /仓库内/);
  assert.throws(() => changedPaths(root, ["--paths"]), /--paths/);
});

test("a package's dev dependencies affect its tests without propagating to consumers", () => {
  const root = "/repo";
  const deviceSource = "packages/engine/crates/device/src/lib.rs";
  const makePackage = (name, kind = "lib") => ({
    id: name, name, source: null,
    manifest_path: `${root}/packages/engine/crates/${name}/Cargo.toml`,
    targets: [{
      name, kind: [kind], src_path: `${root}/packages/engine/crates/${name}/src/${kind === "lib" ? "lib" : "main"}.rs`,
      test: true,
    }],
  });
  const packages = [makePackage("device"), makePackage("runtime"), makePackage("server", "bin")];
  const dependency = (pkg, kind) => ({ pkg, dep_kinds: [{ kind }] });
  const metadata = {
    packages, workspace_members: packages.map(pkg => pkg.id),
    resolve: { nodes: [
      { id: "device", deps: [] },
      { id: "runtime", deps: [dependency("device", "dev")] },
      { id: "server", deps: [dependency("runtime", null)] },
    ] },
  };
  const names = paths => rustDevelopmentSelection(root, metadata, paths).targets.map(target => target.package);
  assert.deepEqual(names([deviceSource]), ["device", "runtime"]);
  assert.deepEqual(names(["packages/engine/crates/runtime/src/lib.rs"]), ["runtime", "server"]);
});
