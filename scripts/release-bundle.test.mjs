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

// @scenario release-built-once@ec385d03bef4efa5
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
