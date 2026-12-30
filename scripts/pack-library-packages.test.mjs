import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { LIBRARY_PACKAGES, packLibraryPackages } from "./pack-library-packages.mjs";

// @scenario release-one-version@a399a2896cc2b707
// @proves RT-12
//
// A release is one version of nineteen packages, and these are the seven library ones: built without the
// root install, in dependency order, packed by npm itself, and stopping at the first package that fails.

// Every published package carries the same version; the release is one version. Read it once from the
// entry package so the test follows a bump instead of pinning a number.
const releaseVersion = JSON.parse(readFileSync(new URL("../packages/engine-runtime/package.json", import.meta.url))).version;
const makeOut = () => mkdtempSync(join(tmpdir(), "pack-libraries-"));
// The script refuses an npm CLI that is not a file on disk, so the stand-in's `--npm` names one that is:
// an empty file created here, which the injected `run` never executes. How this test file was started
// (through npm or through node) must not decide whether the tests run.
const fakeNpmCli = join(makeOut(), "npm-cli.js");
writeFileSync(fakeNpmCli, "");

/** A stand-in for `npm`: records every call, writes a tarball where the real one would, answers like it. */
function fakeNpm({ failInstall, failBuild, failPack, noTarball } = {}) {
  const calls = [];
  const run = (command, args, cwd) => {
    const [cli, verb, ...rest] = args;
    assert.equal(command, process.execPath);
    assert.ok(cli && cli.endsWith("npm-cli.js"), "npm is invoked through the npm CLI the script was given");
    const pkg = JSON.parse(readFileSync(join(cwd, "package.json"), "utf8"));
    calls.push({ verb, pkg: pkg.name, cwd, args: rest });
    let stdout = "", status = 0, stderr = "";
    if (verb === "install") {
      if (failInstall === pkg.name.replace('@anywhere-x/', '')) { status = 1; stderr = "npm error code E404\nnpm error 404 Not Found"; }
    } else if (verb === "run") {
      assert.deepEqual(rest, ["build"], "the only lifecycle script run is the package's own build");
      if (failBuild === pkg.name.replace('@anywhere-x/', '')) { status = 1; stderr = "src/index.ts(3,1): error TS2322: Type 'string' is not assignable to type 'number'."; }
    } else if (verb === "pack") {
      if (failPack === pkg.name.replace('@anywhere-x/', '')) { status = 1; stderr = "npm error code EWORKSPACES"; }
      else {
        const dest = rest[rest.indexOf("--pack-destination") + 1];
        const filename = `${pkg.name.replace("@", "").replace("/", "-")}-${pkg.version}.tgz`;
        // The stand-in writes the tarball where npm would; --json then describes it the way npm does.
        writeFileSync(join(dest, filename), "tarball");
        stdout = noTarball ? "[]" : JSON.stringify([{ name: pkg.name, version: pkg.version, filename, entryCount: 3, size: 9, shasum: "0".repeat(40) }]);
      }
    } else assert.fail(`unexpected npm verb ${verb}`);
    return { status, stdout, stderr };
  };
  return { calls, run };
}

test("packs the seven library packages in dependency order, each at the release version", () => {
  const out = makeOut();
  const npm = fakeNpm();
  const packed = packLibraryPackages({ outDir: out, npm: fakeNpmCli, run: npm.run });
  assert.deepEqual(packed.map(item => item.name), LIBRARY_PACKAGES.map(item => `@anywhere-x/${item.name}`));
  for (const item of packed) {
    assert.equal(item.version, releaseVersion, `${item.name} is packed at the release version`);
    assert.equal(item.tarball, join(out, item.filename));
  }
  assert.equal(readdirSync(out).length, 7, "one tarball per library package lands in --out-dir");
});

test("installs each package's own dependencies and never the root workspace", () => {
  const npm = fakeNpm();
  packLibraryPackages({ outDir: makeOut(), npm: fakeNpmCli, run: npm.run });
  const installs = npm.calls.filter(call => call.verb === "install");
  assert.equal(installs.length, 7, "every library package gets its own install");
  for (const call of installs) {
    assert.equal(dirname(call.cwd), join(process.cwd(), "packages"), "the install runs inside the package, not at the repository root");
    assert.ok(call.args.includes("--ignore-scripts"), "a dependency's install script is not this release's to run");
  }
});

test("builds the five packages that have a build, and packs engine and device from source", () => {
  const npm = fakeNpm();
  packLibraryPackages({ outDir: makeOut(), npm: fakeNpmCli, run: npm.run });
  const built = npm.calls.filter(call => call.verb === "run").map(call => call.pkg);
  assert.deepEqual(built, ["@anywhere-x/device-protocol", "@anywhere-x/engine-sdk", "@anywhere-x/engine-runtime", "@anywhere-x/conversation-data", "@anywhere-x/conversation-skeleton"]);
  // And each build happens before the pack of the same package, after the install of it.
  const order = npm.calls.map(call => `${call.verb}:${call.pkg}`);
  const at = (verb, pkg) => order.indexOf(`${verb}:@anywhere-x/${pkg}`);
  assert.ok(at("install", "device-protocol") < at("run", "device-protocol") && at("run", "device-protocol") < at("pack", "device-protocol"));
  // A package is built only after the package it depends on is packed.
  assert.ok(at("pack", "engine-sdk") < at("install", "engine-runtime"), "engine-runtime starts after engine-sdk, its dependency, is packed");
  assert.ok(at("pack", "engine-sdk") < at("install", "conversation-data"));
  assert.ok(at("pack", "conversation-data") < at("install", "conversation-skeleton"));
});

test("--skip-install leaves the installs out and still builds and packs", () => {
  const npm = fakeNpm();
  const packed = packLibraryPackages({ outDir: makeOut(), npm: fakeNpmCli, run: npm.run, skipInstall: true });
  assert.equal(npm.calls.filter(call => call.verb === "install").length, 0);
  assert.equal(packed.length, 7);
  assert.equal(npm.calls.filter(call => call.verb === "run").length, 5);
});

test("refuses an --out-dir that is not empty, before touching npm", () => {
  const out = makeOut();
  writeFileSync(join(out, "leftover.tgz"), "a previous run's tarball");
  const npm = fakeNpm();
  assert.throws(() => packLibraryPackages({ outDir: out, npm: fakeNpmCli, run: npm.run }), /--out-dir must be empty/);
  assert.equal(npm.calls.length, 0, "nothing was run: a previous run's tarball can never be read as this run's");
});

test("a failed install, build or pack stops at that package, and nothing after it is packed", () => {
  // install
  let npm = fakeNpm({ failInstall: "engine-sdk" });
  assert.throws(() => packLibraryPackages({ outDir: makeOut(), npm: fakeNpmCli, run: npm.run }), (error) => /npm install for engine-sdk failed/.test(error.message) && /E404/.test(error.message));
  assert.ok(!npm.calls.some(call => call.pkg === "@anywhere-x/engine-runtime"), "nothing downstream of the failed package is started");
  // build
  npm = fakeNpm({ failBuild: "conversation-data" });
  assert.throws(() => packLibraryPackages({ outDir: makeOut(), npm: fakeNpmCli, run: npm.run }), (error) => /the build of conversation-data failed/.test(error.message) && /TS2322/.test(error.message));
  assert.ok(!npm.calls.some(call => call.verb === "pack" && call.pkg === "@anywhere-x/conversation-data"), "a package whose build failed is not packed");
  // pack
  npm = fakeNpm({ failPack: "engine" });
  assert.throws(() => packLibraryPackages({ outDir: makeOut(), npm: fakeNpmCli, run: npm.run }), /npm pack for engine failed/);
});

test("refuses a pack that named no tarball, rather than reporting a package that is not there", () => {
  const npm = fakeNpm({ noTarball: true });
  assert.throws(() => packLibraryPackages({ outDir: makeOut(), npm: fakeNpmCli, run: npm.run }), /named no tarball/);
});

test("without --npm it takes the npm CLI from npm's lifecycle variable, and refuses when that is unset too", () => {
  const saved = process.env.npm_execpath;
  try {
    // With the lifecycle variable set to a real file, the script uses it.
    process.env.npm_execpath = fakeNpmCli;
    assert.equal(packLibraryPackages({ outDir: makeOut(), run: fakeNpm().run }).length, 7);
    delete process.env.npm_execpath;
    assert.throws(() => packLibraryPackages({ outDir: makeOut(), run: fakeNpm().run }), /npm_execpath/);
  } finally {
    if (saved === undefined) delete process.env.npm_execpath; else process.env.npm_execpath = saved;
  }
});

test("the seven are exactly the workspace's published non-platform packages: no package is left out or added by hand", () => {
  // Read the workspace's own declaration of what it publishes, rather than a second list kept here.
  const lock = JSON.parse(readFileSync(new URL("../package-lock.json", import.meta.url), "utf8")).packages;
  // The workspace's own declaration of what it publishes: every top-level workspace package whose
  // manifest is public. `private` is read from each manifest, because the lockfile does not record it
  // for a workspace entry (admin-console is private and must not be in the list).
  const workspaces = Object.keys(lock).filter((path) => path.startsWith("packages/") && path.split("/").length === 2);
  const published = workspaces.filter((path) => {
    const manifest = JSON.parse(readFileSync(new URL(`../${path}/package.json`, import.meta.url), "utf8"));
    return manifest.version && !manifest.private;
  }).map((path) => path.slice("packages/".length));
  assert.deepEqual([...LIBRARY_PACKAGES.map(item => item.name)].sort(), published.sort());
  for (const { name } of LIBRARY_PACKAGES) {
    const manifest = JSON.parse(readFileSync(new URL(`../packages/${name}/package.json`, import.meta.url), "utf8"));
    assert.equal(manifest.version, releaseVersion, `${name} carries the release version`);
    assert.ok(manifest.publishConfig?.access === "public", `${name} publishes as public`);
  }
  // The lockfile agrees with the manifests on the version, so the two cannot drift.
  assert.equal(lock["packages/engine-runtime"].version, releaseVersion);
});
