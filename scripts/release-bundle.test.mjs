import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { copyFileSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { gzipSync } from "node:zlib";
import { test } from "node:test";
import { RELEASE_PACKAGES, assembleBundle, describeTarball, verifyBundle } from "./release-bundle.mjs";

// @scenario release-built-once@98fcc82e8bfe91fc
// @scenario release-one-version@c623a1f880506e74
// @proves RT-12
//
// A release is built once and then read from one directory: the nineteen tarballs, checked to be
// exactly the nineteen at one version before anything is written, with a manifest and checksums
// that a later publish verifies before it hands npm anything.

const script = fileURLToPath(new URL("./release-bundle.mjs", import.meta.url));
const version = "0.3.2";
const registry = "https://registry.example/";
const sha1 = (bytes) => createHash("sha1").update(bytes).digest("hex");
const sha512 = (bytes) => createHash("sha512").update(bytes).digest("hex");
// RELEASE_PACKAGES names a tarball (`anywhere-x-engine-sdk`); the package inside it is scoped (`@anywhere-x/engine-sdk`).
const pkgOf = (base) => `@anywhere-x/${base.replace(/^anywhere-x-/u, "")}`;
const fileOf = (name, at = version) => `${name}-${at}.tgz`;
const names = (dir) => readdirSync(dir).sort();
const makeDir = (t, prefix) => {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
};
// A fresh bundle output directory under a temporary parent.
const bundleOut = (t) => join(makeDir(t, "release-bundle-"), `release-${version}`);
// Runs `run`, which must throw, and returns its message.
const refused = (run) => {
  try { run(); } catch (error) { return error.message; }
  assert.fail("the run was expected to stop, and did not");
};

/** One ustar header, the way a tar writes a plain entry. */
function header(name, size) {
  const field = (text, width) => Buffer.from(text.padEnd(width - 1, "\0"), "utf8");
  const bytes = Buffer.alloc(512);
  field(name, 100).copy(bytes, 0);
  field("0000644\0", 8).copy(bytes, 100);
  field("0000000\0", 8).copy(bytes, 108);
  field("0000000\0", 8).copy(bytes, 116);
  field(`${size.toString(8).padStart(11, "0")}\0`, 12).copy(bytes, 124);
  field("00000000000\0", 12).copy(bytes, 136);
  bytes.fill(0x20, 148, 156);
  field("0", 1).copy(bytes, 156);
  field("ustar\0", 6).copy(bytes, 257);
  field("00", 2).copy(bytes, 263);
  const sum = bytes.reduce((total, byte) => total + byte, 0);
  field(`${sum.toString(8).padStart(6, "0")}\0 `, 8).copy(bytes, 148);
  return bytes;
}

/** The gzipped tar of one package: `package/package.json` naming it, and one file per `extra` entry. */
function tarballBytes(name, at, extra = { "index.js": "module.exports = 1;\n" }) {
  const entries = [["package/package.json", `${JSON.stringify({ name, version: at }, null, 2)}\n`], ...Object.entries(extra)];
  const blocks = entries.flatMap(([path, body]) => {
    const content = Buffer.from(body, "utf8");
    return [header(path, content.length), content, Buffer.alloc((512 - (content.length % 512)) % 512)];
  });
  return gzipSync(Buffer.concat([...blocks, Buffer.alloc(1024)]));
}

/** A directory holding the nineteen tarballs of a release, laid out the way the workflow lays them out. `write` may
 * substitute the bytes of one package's tarball. */
function packagesDir(t, { write } = {}) {
  const dir = makeDir(t, "release-packages-");
  for (const name of RELEASE_PACKAGES) {
    const bytes = tarballBytes(pkgOf(name), version, { "index.js": `module.exports = ${JSON.stringify(name)};\n` });
    writeFileSync(join(dir, fileOf(name)), write ? write(name, bytes) : bytes);
  }
  return dir;
}

test("assembles the nineteen at one version into one directory, with the manifest, the checksums and the report", (t) => {
  const packages = packagesDir(t);
  const out = bundleOut(t);
  const manifest = assembleBundle({ packagesDir: packages, outDir: out, registry, npm: "npm-cli.js",
    plan: ({ registry: asked, files }) => ({ status: 0, output: `planned ${files.length} against ${asked}` }) });
  assert.equal(manifest.version, version);
  assert.deepEqual(manifest.packages.map(entry => entry.name), RELEASE_PACKAGES.map(pkgOf), "the bundle's order is the release's, not the directory's");
  // The directory holds the nineteen and the three files beside them, and nothing else.
  assert.deepEqual(names(out).filter(file => !file.endsWith(".tgz")), ["checksums.sha512", "manifest.json", "verification-report.json"]);
  assert.equal(names(out).filter(file => file.endsWith(".tgz")).length, RELEASE_PACKAGES.length);
  for (const entry of manifest.packages) {
    const bytes = readFileSync(join(packages, entry.filename));
    assert.equal(readFileSync(join(out, entry.filename)).compare(bytes), 0, `${entry.filename}: copied as it was`);
    assert.equal(entry.shasum, sha1(bytes), "the shasum is the digest the registry reports back");
    assert.equal(entry.sha512, sha512(bytes));
    assert.equal(entry.size, bytes.length);
    assert.equal(entry.files, 2, "package.json and index.js");
  }
  assert.equal(readFileSync(join(out, "manifest.json"), "utf8"), `${JSON.stringify(manifest, null, 2)}\n`);
  assert.equal(readFileSync(join(out, "checksums.sha512"), "utf8"), manifest.packages.map(entry => `${entry.sha512}  ${entry.filename}\n`).join(""));
  const report = JSON.parse(readFileSync(join(out, "verification-report.json"), "utf8"));
  assert.deepEqual(report.checks, { nineteen: 19, one_version: version, expected_names: true });
  assert.equal(report.plan_status, 0);
  assert.equal(report.plan, `planned ${RELEASE_PACKAGES.length} against ${registry}`);
});

test("without --registry no plan is asked for, and the report says only what was checked", (t) => {
  const out = bundleOut(t);
  assembleBundle({ packagesDir: packagesDir(t), outDir: out, plan: () => assert.fail("no registry, no plan") });
  const report = JSON.parse(readFileSync(join(out, "verification-report.json"), "utf8"));
  assert.deepEqual(Object.keys(report), ["checks"]);
});

test("a refused publish plan stops the assembly before anything is written, and carries the plan's own words", (t) => {
  const out = bundleOut(t);
  const message = refused(() => assembleBundle({ packagesDir: packagesDir(t), outDir: out, registry,
    plan: () => ({ status: 1, output: "npm error code ENEEDAUTH" }) }));
  assert.match(message, /the publish plan against https:\/\/registry\.example\/ was refused \(exit 1\)/u);
  assert.match(message, /ENEEDAUTH/u);
  assert.deepEqual(names(out), [], "nothing was written");
  assert.match(refused(() => assembleBundle({ packagesDir: packagesDir(t), outDir: join(out, "x"), registry: "file:///tmp/registry",
    plan: () => assert.fail("a URL that is not http(s) is refused before the plan is asked") })), /--registry must be an http\(s\) URL/u);
});

test("a missing package is refused and named before anything is written", (t) => {
  const packages = packagesDir(t);
  rmSync(join(packages, fileOf("anywhere-x-engine-win32-arm64")));
  const out = bundleOut(t);
  assert.match(refused(() => assembleBundle({ packagesDir: packages, outDir: out })), /no tarball for anywhere-x-engine-win32-arm64/u);
  assert.deepEqual(names(out), []);
});

test("a tarball that is not among the nineteen is refused, and so is one at another version or under another name", (t) => {
  const stray = packagesDir(t);
  writeFileSync(join(stray, "anywhere-x-stray-0.3.2.tgz"), tarballBytes("@anywhere-x/stray", version));
  assert.match(refused(() => assembleBundle({ packagesDir: stray, outDir: bundleOut(t) })),
    /tarballs that are not among the nineteen: anywhere-x-stray-0\.3\.2\.tgz/u);

  const mixed = packagesDir(t);
  writeFileSync(join(mixed, fileOf("anywhere-x-device-protocol")), tarballBytes("@anywhere-x/device-protocol", "0.3.1"));
  assert.match(refused(() => assembleBundle({ packagesDir: mixed, outDir: bundleOut(t) })),
    /the tarballs carry more than one version: 0\.3\.1, 0\.3\.2/u);

  const misnamed = packagesDir(t);
  writeFileSync(join(misnamed, "anywhere-x-engine-sdk-9.9.9.tgz"), readFileSync(join(misnamed, fileOf("anywhere-x-engine-sdk"))));
  rmSync(join(misnamed, fileOf("anywhere-x-engine-sdk")));
  assert.match(refused(() => assembleBundle({ packagesDir: misnamed, outDir: bundleOut(t) })),
    /anywhere-x-engine-sdk-9\.9\.9\.tgz: expected anywhere-x-engine-sdk-0\.3\.2\.tgz for the package it holds/u);
});

test("a file that is not a tarball, or a tarball without a package.json, is refused in the same words", (t) => {
  const broken = packagesDir(t, { write: (name, bytes) => (name === "anywhere-x-engine-linux-x64" ? "this is not a tarball\n" : bytes) });
  assert.match(refused(() => assembleBundle({ packagesDir: broken, outDir: bundleOut(t) })),
    /anywhere-x-engine-linux-x64-0\.3\.2\.tgz: not a gzip archive/u);
  // A tarball of one other file, and no package.json.
  const oneFile = gzipSync(Buffer.concat([header("package/README", 2), Buffer.from("hi"), Buffer.alloc(510), Buffer.alloc(1024)]));
  const bare = packagesDir(t, { write: (name, bytes) => (name === "anywhere-x-engine-linux-x64" ? oneFile : bytes) });
  assert.match(refused(() => assembleBundle({ packagesDir: bare, outDir: bundleOut(t) })),
    /anywhere-x-engine-linux-x64-0\.3\.2\.tgz: carries no package\/package\.json/u);
});

/** A copy of a written bundle, to break one thing in. */
function copyOfBundle(t, from) {
  const dir = join(makeDir(t, "release-copy-"), "release");
  mkdirSync(dir, { recursive: true });
  for (const file of readdirSync(from)) copyFileSync(join(from, file), join(dir, file));
  return dir;
}

test("verify accepts the bundle as written and hands back the manifest the publisher reads the tarballs from", (t) => {
  const out = bundleOut(t);
  const written = assembleBundle({ packagesDir: packagesDir(t), outDir: out });
  const verified = verifyBundle(out);
  assert.deepEqual(verified.packages.map(entry => entry.filename), written.packages.map(entry => entry.filename));
  assert.equal(verified.version, version);
});

test("verify refuses a tarball replaced by another of the same name, a missing tarball, a tampered checksums file, a shortened manifest and no manifest", (t) => {
  const base = bundleOut(t);
  assembleBundle({ packagesDir: packagesDir(t), outDir: base });

  const swapped = copyOfBundle(t, base);
  writeFileSync(join(swapped, fileOf("anywhere-x-engine-runtime")), tarballBytes("@anywhere-x/engine-runtime", version, { "index.js": "module.exports = 2;\n" }));
  assert.match(refused(() => verifyBundle(swapped)), /anywhere-x-engine-runtime-0\.3\.2\.tgz is not the tarball the manifest recorded/u);

  const missing = copyOfBundle(t, base);
  rmSync(join(missing, fileOf("anywhere-x-device-linux-arm64")));
  assert.match(refused(() => verifyBundle(missing)), /anywhere-x-device-linux-arm64-0\.3\.2\.tgz is missing/u);

  const tampered = copyOfBundle(t, base);
  writeFileSync(join(tampered, "checksums.sha512"), `${"0".repeat(128)}  ${fileOf("anywhere-x-engine")}\n`);
  assert.match(refused(() => verifyBundle(tampered)), /checksums\.sha512 does not agree with manifest\.json/u);

  const shortened = copyOfBundle(t, base);
  const manifest = JSON.parse(readFileSync(join(shortened, "manifest.json"), "utf8"));
  manifest.packages.pop();
  writeFileSync(join(shortened, "manifest.json"), JSON.stringify(manifest));
  assert.match(refused(() => verifyBundle(shortened)), /lists 18 packages, not 19/u);

  const none = copyOfBundle(t, base);
  rmSync(join(none, "manifest.json"));
  assert.match(refused(() => verifyBundle(none)), /carries no manifest\.json/u);
});

test("a tarball npm itself packed is read: its name, version, file count and the shasum npm reports", (t) => {
  // Provided by the npm lifecycle (`npm test`). A missing npm is a failure, never a skip.
  assert.ok(process.env.npm_execpath, "run through npm so npm_execpath points at the npm CLI");
  const dir = makeDir(t, "release-npm-");
  // A path longer than ustar's 100 bytes makes npm's tar write a pax header, which the reader has to follow.
  const deep = Array(24).fill("deep");
  assert.ok(join("package", ...deep, "leaf.js").length > 100);
  const workspace = join(dir, "workspace");
  mkdirSync(join(workspace, ...deep), { recursive: true });
  writeFileSync(join(workspace, "package.json"), `${JSON.stringify({ name: "@anywhere-x/long-paths", version })}\n`);
  writeFileSync(join(workspace, ...deep, "leaf.js"), "module.exports = 1;\n");
  const packed = spawnSync(process.execPath, [process.env.npm_execpath, "pack", "--ignore-scripts", "--json", `--pack-destination=${dir}`],
    { cwd: workspace, encoding: "utf8", env: { ...process.env, npm_config_update_notifier: "false", NO_COLOR: "1" } });
  assert.equal(packed.status, 0, packed.stderr);
  const [fact] = JSON.parse(packed.stdout);
  const described = describeTarball(join(dir, fact.filename));
  assert.equal(described.name, "@anywhere-x/long-paths");
  assert.equal(described.version, version);
  assert.equal(described.shasum, fact.shasum, "the shasum is the one npm, and so the registry, reports");
  assert.equal(described.files, fact.entryCount);
});

test("run as a program: assemble writes the bundle, verify prints its tarballs one per line, and a bundle is written once", (t) => {
  const packages = packagesDir(t);
  const out = bundleOut(t);
  const assembled = spawnSync(process.execPath, [script, "assemble", "--packages", packages, "--out-dir", out], { encoding: "utf8" });
  assert.equal(assembled.status, 0, assembled.stderr);
  assert.match(assembled.stdout, new RegExp(`release ${version}: 19 packages in`, "u"));
  const verified = spawnSync(process.execPath, [script, "verify", "--bundle", out], { encoding: "utf8" });
  assert.equal(verified.status, 0, verified.stderr);
  assert.deepEqual(verified.stdout.trim().split("\n"), RELEASE_PACKAGES.map(name => resolve(out, fileOf(name))));
  const again = spawnSync(process.execPath, [script, "assemble", "--packages", packages, "--out-dir", out], { encoding: "utf8" });
  assert.equal(again.status, 1);
  assert.match(again.stderr, /\[release-bundle\] --out-dir must be empty/u);
});

test("run as the program the way the bundle job runs it, with --registry and --npm: a registry that does not answer stops the assembly with the connection's own reason, and nothing is written", (t) => {
  // Provided by the npm lifecycle (`npm test`). A missing npm is a failure, never a skip.
  assert.ok(process.env.npm_execpath, "run through npm so npm_execpath points at the npm CLI");
  // The invocation of the bundle job's step, through the real publish-packages.mjs and the real npm. Port 1 is
  // nobody's: Node's fetch refuses it before connecting (a bad port under the Fetch spec), and a connection that
  // was refused would say ECONNREFUSED; either way the reason is the connection's own, not a fixture's. npm's
  // dry run swallows a registry it cannot reach and passes, so the publisher's own read is what refuses.
  const packages = packagesDir(t);
  const out = bundleOut(t);
  const refused = spawnSync(process.execPath, [script, "assemble", "--packages", packages, "--out-dir", out,
    "--registry", "http://127.0.0.1:1/", "--npm", process.env.npm_execpath], { encoding: "utf8" });
  assert.equal(refused.status, 1, refused.stdout);
  assert.match(refused.stderr, /the publish plan against http:\/\/127\.0\.0\.1:1\/ was refused/u);
  assert.match(refused.stderr, /the registry at http:\/\/127\.0\.0\.1:1 did not answer \((?:ECONNREFUSED|bad port)\)/u,
    "the connection's own reason travels with the refusal, in the line of the package asked for");
  assert.deepEqual(names(out), [], "no tarball and no manifest was written");
});

const repository = "anywhere-x/anywhere-harness";
const source = { repository, version, commit: "a".repeat(40), tree: "b".repeat(40), run_id: "731" };
const release = { repository, version, commit: source.commit, tree: source.tree, ref: `refs/heads/release/${version}` };
const build = {
  id: 731, event: "push", path: ".github/workflows/platform-packages.yml",
  head_branch: `release/${version}`, head_repository: { full_name: repository },
  head_sha: source.commit, status: "completed", conclusion: "success",
};

test("release verification binds the tarballs to the build, including after download", (t) => {
  const out = bundleOut(t);
  assembleBundle({ packagesDir: packagesDir(t), outDir: out, source });
  assert.deepEqual(verifyBundle(out, source).source, source);
  for (const [field, value] of Object.entries({ repository: "other/project", commit: "c".repeat(40),
    tree: "d".repeat(40), run_id: "732", version: "0.3.3" })) {
    assert.throws(() => verifyBundle(out, { ...source, [field]: value }), /source/u);
  }
  const plain = bundleOut(t);
  assembleBundle({ packagesDir: packagesDir(t), outDir: plain });
  assert.throws(() => verifyBundle(plain, source), /source/u);
  assert.throws(() => assembleBundle({ packagesDir: packagesDir(t), outDir: bundleOut(t),
    source: { ...source, version: "0.3.3" } }), /version/u);
});

test("one release push supplies the PR, a merge with the same tree, the tag and an explicit retry", async () => {
  const { resolveSource } = await import("./release-source.mjs");
  const api = async path => {
    if (path === `git/commits/${source.commit}`) return { tree: { sha: source.tree } };
    if (path === "actions/runs/731") return build;
    assert.match(path, /platform-packages.yml\/runs\?.*branch=release%2F0.3.2/u);
    return { workflow_runs: [build] };
  };
  for (const target of [release, { ...release, runId: "731" },
    ...["refs/heads/main", `refs/tags/v${version}`, "refs/pull/42/merge"].map(ref =>
      ({ ...release, ref, commit: "e".repeat(40), prHead: ref.startsWith("refs/pull/") ? source.commit : undefined }))]) {
    assert.deepEqual(await resolveSource(target, api), source);
  }
});

test("an explicit run never bypasses the release branch, workflow, success, commit or tree checks", async () => {
  const { resolveSource } = await import("./release-source.mjs");
  const request = { ...release, runId: "731" };
  for (const invalid of [{ id: 732 }, { event: "pull_request" }, { path: "another.yml" }, { head_branch: "main" },
    { head_repository: { full_name: "other/project" } }, { head_sha: "f".repeat(40) }, { conclusion: "failure" }]) {
    await assert.rejects(resolveSource(request, async () => ({ ...build, ...invalid })), /release build/u);
  }
  for (const target of [{ ref: "refs/heads/develop" }, { ref: "refs/tags/v0.3.3" }, { runId: "12x" },
    { ref: "refs/heads/main", tree: "d".repeat(40) }, { ref: "refs/pull/4/merge", prHead: "d".repeat(40) }]) {
    await assert.rejects(resolveSource({ ...request, ...target }, async path =>
      path.startsWith("git/") ? { tree: { sha: source.tree } } : build), /release/u);
  }
  await assert.rejects(resolveSource(release, async () => ({ workflow_runs: [] })), /release build/u);
});

test("a release pull request waits only for its own push and refuses a missing result", async () => {
  const { resolveSource } = await import("./release-source.mjs");
  const pr = { ...release, ref: "refs/pull/4/merge", prHead: source.commit };
  const pending = { ...build, status: "in_progress", conclusion: null };
  const runs = [pending, build];
  const waited = [];
  const options = { wait: ms => waited.push(ms), attempts: 2 };
  const api = async path => path.startsWith("git/") ? { tree: { sha: source.tree } } : { workflow_runs: [runs.shift()] };
  assert.deepEqual(await resolveSource(pr, api, options), source);
  assert.equal(waited.length, 1);
  await assert.rejects(resolveSource(pr, async () => ({ workflow_runs: [pending] }), options), /release build/u);
  assert.equal(waited.length, 2);
});

test("only a release push builds for publication, while regular PRs still rehearse", async () => {
  const { pipelineMode } = await import("./release-source.mjs");
  const push = { event: "push", ref: release.ref, repository };
  const pr = { ...push, event: "pull_request", ref: "refs/pull/7/merge", headRepo: repository, headRef: `release/${version}` };
  assert.equal(pipelineMode(push), "build");
  assert.equal(pipelineMode(pr), "verify");
  assert.equal(pipelineMode({ ...pr, headRepo: "fork/project" }), "build");
  assert.equal(pipelineMode({ ...pr, headRef: "feat/test" }), "build");
  assert.equal(pipelineMode({ ...push, ref: "refs/heads/develop" }), "libraries");
  assert.equal(pipelineMode({ ...push, ref: "refs/heads/main" }), "verify");
  assert.equal(pipelineMode({ ...push, ref: `refs/tags/v${version}` }), "publish");
  assert.equal(pipelineMode({ ...push, event: "workflow_dispatch" }), "publish");
  assert.throws(() => pipelineMode({ ...push, event: "workflow_dispatch", ref: "refs/heads/develop" }), /release/u);
});
