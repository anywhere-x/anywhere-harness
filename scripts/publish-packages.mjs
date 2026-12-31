#!/usr/bin/env node
// Publish npm package tarballs to a registry, in an order that cannot leave a
// package half-replaced.
//
// The order is the point. A registry that forbids overwriting a version has to
// lose the old tarball before it can take the new one, and between those two
// steps the package does not exist. So nothing is removed until every check
// that can be made without touching the registry has passed: every tarball is
// packed by npm itself in a dry run, and a run that would remove something
// confirms a login npm has saved first. Only then, one package at a time:
// remove, publish,
// read the digest back and compare it with the tarball on disk. The first
// package whose digest does not read back is where this stops, and the last
// line says which package that is and whether the registry now holds nothing or
// the old one for it.
//
// `--replace` is what allows removing. Without it a version that already
// exists is refused and nothing is changed, which is what a public registry
// wants: there the first publish of a version is the only one. A plain publish
// means "this version is latest" for every package: one that is on the
// registry with these bytes and `latest` elsewhere has `latest` moved to it
// (the next plain publish finishes a promote that stopped midway, which is
// never reported green while `latest` still names the old version), and one
// that `latest` already names is released, whatever its bytes: it is never
// published over or replaced without `--replace`, and is left alone and said
// so. That is the tag run after a promoted candidate, which finds every
// package already latest and has nothing to do.
//
// `--tag <dist-tag>` publishes under another dist-tag than `latest`: the version is on the
// registry, and `npm install <name>` without a version does not see it yet. `--promote
// <dist-tag>` is the second half of that release: nothing is published, and for every tarball
// whose version is on the registry with these bytes the dist-tag is moved to it and read back.
// Together they let a release be installed by its exact version and checked before it becomes
// `latest`. `--promote` never removes a version, so `--replace` is refused beside it.
//
// Credentials come from npm itself; this script never reads or prints them. A
// package that is not on the registry yet is published by `npm publish`, which
// brings its own identity under trusted publishing and, having none, changes
// nothing. Removing a version is this script's own call, so a run that would
// remove one asks npm who it is first and stops if npm has no answer.
//
// The three calls this makes to the registry (read a package document, remove
// one, read the document again) go through one small client, so that a test can
// hand in one that keeps its state in memory. Nothing else about the order, the
// stopping points or the wording is substitutable: a test runs the real script.
//
// Usage: node scripts/publish-packages.mjs --registry <url> [--npm <npm-cli-js>] [--tag <dist-tag>] <tarball>...
//        node scripts/publish-packages.mjs --registry <url> [--npm <npm-cli-js>] --replace <tarball>...
//        node scripts/publish-packages.mjs --registry <url> [--npm <npm-cli-js>] --plan <tarball>...   (checks only)
//        node scripts/publish-packages.mjs --registry <url> [--npm <npm-cli-js>] --promote <dist-tag> [--plan] <tarball>...
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { basename, resolve } from "node:path";
import { parseArgs } from "node:util";

const usage = [
  "Usage: node scripts/publish-packages.mjs --registry <url> [--npm <npm-cli-js>] [--tag <dist-tag>] <tarball>...",
  "       node scripts/publish-packages.mjs --registry <url> [--npm <npm-cli-js>] --replace <tarball>...",
  "       node scripts/publish-packages.mjs --registry <url> [--npm <npm-cli-js>] --plan <tarball>...   (checks only)",
  "       node scripts/publish-packages.mjs --registry <url> [--npm <npm-cli-js>] --promote <dist-tag> [--plan] <tarball>...",
].join("\n");

// Throws only when the condition fails, and only then reads the message: several messages shorten a digest that
// exists only on the failing path, so the message is a function, evaluated once, here.
function requireCondition(condition, message) {
  if (!condition) throw new Error(typeof message === "function" ? message() : message);
}

// Runs npm and returns its status, stdout and stderr without the colour codes npm writes to a terminal.
function runNpm(cli, args, { cwd } = {}) {
  const env = { ...process.env, npm_config_update_notifier: "false", NO_COLOR: "1" };
  const result = spawnSync(process.execPath, [cli, ...args], { cwd, encoding: "utf8", env });
  return { status: result.status ?? 1, stdout: (result.stdout ?? "").replace(/\u001b\[[0-9;]*m/gu, ""), stderr: (result.stderr ?? "").replace(/\u001b\[[0-9;]*m/gu, "") };
}

// The lines of a dry run that name the package, its version, its file count and its shasum:
// `npm notice name: <scope>/<name>` and so on. A label npm did not print yields undefined, which the caller refuses.
// npm writes these notices to stdout when the run succeeds and to stderr when it refuses, so both are read.
// How long the read back after a publish may keep asking for a version the registry has not started to
// serve. registry.npmjs.org took about four minutes to serve the first package of a new scope (2026-12-27,
// measured twice); a local registry answers at once and never waits. 2 s apart, for up to 10 minutes.
const READ_BACK_STEP_MS = 2_000;
const READ_BACK_LIMIT_MS = 600_000;

function dryRunFacts(stdout, stderr) {
  const output = `${stdout ?? ""}\n${stderr ?? ""}`;
  const noticeLine = (label) => output.split("\n").find((candidate) => candidate.trim().startsWith(`npm notice ${label}:`));
  const pick = (label) => noticeLine(label)?.slice(noticeLine(label).indexOf(":") + 1).trim();
  const files = Number(pick("total files"));
  return { name: pick("name"), version: pick("version"), shasum: pick("shasum"), files: Number.isFinite(files) ? files : undefined };
}

// One call to the registry, with a failed connection said in full. Node's fetch rejects it with the bare
// `fetch failed` and keeps the reason in `cause`, so a stop that printed only that named neither the package,
// the registry nor why, as the bundle job's rehearsal did against a registry its runner could not reach.
function request(url, name, address, init) {
  return fetch(url, init).catch((error) => {
    const reason = error.cause?.code ?? error.cause?.message ?? error.message;
    throw new Error(`${name}: the registry at ${address} did not answer (${reason})`);
  });
}

// What the registry is asked, as three calls. The one used outside tests speaks the registry's HTTP API; a
// test keeps the same three in memory. Every answer names the package it is about.
export const httpRegistry = (address) => ({
  // The document of one package: its revision token, the versions it has, the shasum of one of them if present,
  // and its dist-tags, which say whether a version is released and which `--promote` reads back.
  async read(name, version) {
    const response = await request(`${address}/${encodeURIComponent(name)}`, name, address, { headers: { accept: "application/json" } });
    if (response.status === 404) return { present: false, versions: [], revision: undefined, onRegistry: undefined, tags: {} };
    requireCondition(response.ok, () => `${name}: the registry answered ${response.status} ${response.statusText}`);
    const document = await response.json();
    const versions = Object.keys(document.versions ?? {});
    const onRegistry = document.versions?.[version]?.dist?.shasum;
    // `present` is about this version: a document that exists without it neither blocks nor needs removing.
    return { present: onRegistry !== undefined, versions, revision: document._rev, onRegistry, tags: document["dist-tags"] ?? {} };
  },
  // The remove call npm's own publishing library makes: DELETE <name>/-rev/<token>. It accepts 201 and 200.
  async remove(name, revision) {
    const response = await request(`${address}/${encodeURIComponent(name)}/-rev/${encodeURIComponent(revision)}`, name, address, { method: "DELETE" });
    return response.status === 201 || response.status === 200;
  },
});

export async function main({ registry: client, run: npmRun, pause = (ms) => new Promise((done) => setTimeout(done, ms)), argv = process.argv.slice(2) } = {}) {
  const { values: args, positionals } = parseArgs({
    args: argv,
    allowPositionals: true,
    options: {
      registry: { type: "string" },
      npm: { type: "string" },
      tag: { type: "string" },
      replace: { type: "boolean", default: false },
      "exclude-new": { type: "boolean", default: false },
      plan: { type: "boolean", default: false },
      promote: { type: "string" },
    },
  });
  requireCondition(args.registry, "--registry is required");
  requireCondition(positionals.length >= 1, "at least one tarball is required");
  requireCondition(args.tag === undefined || !args.promote,
    "--tag publishes under a dist-tag and --promote moves one; a run does one or the other");
  requireCondition(!args.promote || !args.replace, "--promote moves a dist-tag and never removes a version; --replace is refused beside it");
  const cli = args.npm ?? process.env.npm_execpath;
  requireCondition(cli && existsSync(cli), "npm requires --npm <npm-cli-js> or the npm lifecycle variable npm_execpath");
  const address = args.registry.replace(/\/+$/u, "");
  const registry = client ?? httpRegistry(address);
  const npm = npmRun ?? ((cli, npmArgs) => runNpm(cli, npmArgs));

  // 1. Every tarball, read from disk and packed by npm in a dry run, one at a time. Nothing here changes
  //    the registry. npm asks the registry whether the version exists, and when it does, refuses the dry
  //    run with one sentence of its own. That is not a fault in the tarball: it is the fact step 2 is about
  //    to read from the registry, where the same bytes mean nothing to publish (and `latest` moved, where it is
  //    elsewhere), other bytes mean --replace, and a released version is left alone.
  //    Any other refusal is a tarball npm will not publish, and stops the run here.
  const packages = [];
  // Each argument is made absolute before npm sees it. `npm publish <path>` reads a path whose first
  // segment is not absolute as a GitHub shorthand, `owner/repo`: given `packages/<tarball>` it asks git
  // about `ssh://git@github.com/packages/<tarball>.git`, and on a runner with no SSH key that is the
  // error the first release of this workflow died on. An absolute path is a file to npm and nothing else.
  for (const file of positionals.map(argument => resolve(argument))) {
    const bytes = readFileSync(file);
    const shasum = createHash("sha1").update(bytes).digest("hex");
    // npm requires an explicit tag even for a dry run of a prerelease.
    // Bundle assembly plans before any publish tag is selected.
    const dryTag = args.tag ?? (args.plan ? "candidate" : undefined);
    const dry = await npm(cli, ["publish", "--dry-run", "--fetch-retries=0", "--registry", address,
      ...(dryTag ? ["--tag", dryTag] : []), file]);
    const facts = dryRunFacts(dry.stdout, dry.stderr);
    const versionExists = (dry.stderr ?? "").includes("cannot publish over the previously published versions");
    // Two different faults, said differently: npm refusing the tarball, and npm naming another tarball.
    requireCondition(dry.status === 0 || versionExists, () => `${basename(file)}: npm would not publish it\n${(dry.stderr ?? "").trim()}`);
    requireCondition(facts.name && facts.version && facts.shasum === shasum, () =>
      `${basename(file)}: npm's dry run did not name a package, a version and this tarball's shasum`);
    packages.push({ file, name: facts.name, version: facts.version, shasum, files: facts.files });
  }
  const names = new Set(packages.map((entry) => entry.name));
  requireCondition(names.size === packages.length, () => `one tarball per package: ${[...names].join(", ")}`);

  // 2. What the registry holds now, and what this run does with each package: publish, replace, move `latest`
  //    to it, or nothing.
  for (const entry of packages) {
    Object.assign(entry, await registry.read(entry.name, entry.version));
    // A version the registry's `latest` already names is released, whatever its bytes: `npm install <name>`
    // already gets it, so a plain run has nothing to add. The tag run after a promoted candidate finds all
    // nineteen here, with a bundle whose bytes need not be the registry's.
    entry.released = entry.tags?.latest === entry.version;
    // A version that is already there with other bytes is what --replace is for, a released one excepted. The
    // same bytes are not a conflict: there is nothing to replace, and the run says so below.
    entry.differs = entry.present && entry.shasum !== entry.onRegistry;
    // Under --promote the bytes are judged in that step's own words, before anything moves.
    requireCondition(!entry.differs || args.replace || args.plan || args.promote || entry.released, () =>      `${entry.name}@${entry.version} is already on the registry with other bytes (shasum ${entry.onRegistry.slice(0, 12)}). `
      + "Pass --replace to remove it first, or publish another version.");
    // A plain publish moves `latest` itself to a package that is there with these bytes and `latest` elsewhere;
    // under --tag, --replace and --promote nothing of the kind moves here.
    entry.action = !entry.present ? "publish"
      : entry.differs ? (args.replace ? "replace" : "idle")
      : !args.tag && !args.replace && !args.promote && !entry.released ? "move" : "idle";
  }
  // Said per package, before anything changes. A released package the registry holds with other bytes is left
  // alone and said so with those bytes: "identical" would be false, and a bare "left alone" sends the reader
  // looking for the publish that never came. Under --promote that step's own lines say what is already there.
  const stateOf = (entry) => !entry.present ? "not on the registry yet"
    : entry.action === "move" ? `already there, identical; latest ${args.plan ? "to be " : ""}moved here`
    : !entry.differs ? "already there, identical"
    : entry.released && !args.replace && !args.promote ? `already latest, left alone; the registry holds other bytes (shasum ${entry.onRegistry.slice(0, 12)})`
    : "replaces the one there";
  for (const entry of packages) {
    console.log(`${entry.name}@${entry.version}  ${entry.files} files  shasum ${entry.shasum.slice(0, 12)}  ${stateOf(entry)}`);
  }
  // 2b. --promote publishes nothing: it moves the dist-tag to each tarball's version and reads the move back.
  if (args.promote) return promote(packages, { tag: args.promote, plan: args.plan, registry, npm, cli, address });
  // A package the registry holds no document for at all is a new name. Trusted publishing cannot create
  // one: npm answers ENEEDAUTH for it and the run stops there, as it did for the four win32 packages of
  // v0.3.1 after eight others had been published, with seven existing packages still to go. Without
  // --exclude-new nothing changes here and npm's refusal is the stop. With it, those are named here and
  // left out, so the rest is published; they are published apart, once, by a login, after which the
  // trusted publisher applies to them as to any other package.
  const newName = args["exclude-new"] ? packages.filter((entry) => entry.versions.length === 0) : [];
  for (const entry of newName) console.log(`${entry.name}@${entry.version}  ${entry.files} files  shasum ${entry.shasum.slice(0, 12)}  new package, left out`);
  const toPublish = packages.filter((entry) => !newName.includes(entry) && entry.action !== "idle");
  if (args.plan || toPublish.length === 0) {
    console.log(args.plan ? "The plan is valid. Nothing was changed." : idleSummary(packages, newName));
    return 0;
  }

  // 3. The identity, before anything is removed. This is asked only when a removal is about to happen,
  //    because it cannot be asked otherwise: under trusted publishing npm exchanges a short-lived token
  //    inside each `npm publish` process, and no other command sees it. `npm whoami`, which reads a saved
  //    login, has no answer there, so asking it before a plain publish refused every release that used
  //    no token at all (v0.3.1, ENEEDAUTH with nineteen valid tarballs). A package that is not on the
  //    registry yet needs no check here: `npm publish` without an identity fails before it changes
  //    anything, and step 4 reports that as the package it stopped at. Nor does a dist-tag move: it is
  //    npm's own call, with npm's own identity, and stops at its package when it is refused.
  //    A replacement is different: it removes the old version first, with this script's own call, which
  //    carries no identity and cannot carry npm's short-lived one. A removal needs a login npm has saved,
  //    so that is what is asked for, and only then.
  const replacing = toPublish.filter((entry) => entry.action === "replace");
  if (replacing.length) {
    const who = await npm(cli, ["whoami", "--registry", address]);
    const identity = (who.stdout ?? "").split("\n").map((line) => line.trim()).find((line) => line && !line.startsWith("npm warn"));
    requireCondition(who.status === 0 && identity, () => `replacing a version needs a login npm has saved, and npm has none for ${address}\n`
      + "Under trusted publishing the identity exists only inside `npm publish`, and removing a version is not a publish.\n"
      + "Publish a new version instead, or run --replace where npm is logged in.\n" + `${(who.stderr ?? "").trim()}`);
    console.log(`Removing and replacing as ${identity}.`);
  }

  // 4. One package at a time: move `latest`, or remove, publish, read back.
  for (const [index, entry] of toPublish.entries()) {
    const label = `${index + 1}/${toPublish.length} ${entry.name}`;
    if (entry.action === "move") {
      await moveDistTag({ registry, npm, cli, address }, entry, "latest", label);
      console.log(`${label}  latest moved, read back`);
      continue;
    }
    if (entry.action === "replace") {
      // The token is read again right before the removal, not kept from step 2: a registry refuses a removal
      // that names a token older than its document, which is what stops this from deleting a version somebody
      // else replaced in the meantime. The version is re-checked for the same reason.
      const current = await registry.read(entry.name, entry.version);
      requireCondition(current.present, () => `${label}: it is no longer on the registry; nothing was removed here`);
      requireCondition(current.onRegistry === entry.onRegistry, () =>        `${label}: the version on the registry changed since it was read (shasum ${current.onRegistry.slice(0, 12)}, was ${entry.onRegistry.slice(0, 12)}); `
        + "nothing was removed. Run again to publish over what is there now.");
      const removed = await registry.remove(entry.name, current.revision);
      requireCondition(removed, () => `${label}: removing the old version was refused; it is still there, nothing was published`);
    }
    // Under --tag the version lands under that dist-tag instead of latest: npm sends the tag with the publish.
    const published = await npm(cli, ["publish", "--fetch-retries=0", "--registry", address,
      ...(args.tag ? ["--tag", args.tag] : []), entry.file]);
    // registry.npmjs.org answers a publish with 202 and keeps answering 404 for the version until its index
    // catches up (minutes for the first package of a new scope), while the tarball itself is already served.
    // A version that is not served yet is waited for, within a bound; a version that is served with another
    // tarball's digest is final and is not waited for.
    let after = await registry.read(entry.name, entry.version).catch(() => ({ present: false, onRegistry: undefined }));
    for (let waited = 0; published.status === 0 && !after.present && waited < READ_BACK_LIMIT_MS; waited += READ_BACK_STEP_MS) {
      await pause(READ_BACK_STEP_MS);
      after = await registry.read(entry.name, entry.version).catch(() => ({ present: false, onRegistry: undefined }));
    }
    const outcome = published.status !== 0 ? "npm did not publish it"
      : !after.present ? "published, but the registry still does not serve it"
      : "published, but the digest read back from the registry does not match";
    // What the registry holds, said by cause: another tarball's version; nothing, though npm says it published
    // (the index may not serve it yet); or nothing, because npm itself did not publish.
    const holds = after.present ? `a ${entry.name}@${entry.version} that is not this tarball`
      : published.status === 0 ? `no ${entry.name}@${entry.version} that can be read yet` : `no ${entry.name}@${entry.version}`;
    requireCondition(published.status === 0 && after.onRegistry === entry.shasum, () => `${label}: ${outcome}.\n`
      + `  The registry now holds ${holds}.\n`
      + `  Packages before this one are done; this one and the rest are not.\n${(published.stderr ?? "").trim()}`);
    console.log(`${label}  ${entry.action === "replace" ? "replaced" : "published"}  shasum read back ${after.onRegistry.slice(0, 12)}`);
  }
  return 0;
}

// What a run that published, replaced and moved nothing says at the end, in full: "every package is already
// latest" only when every one is, and "already there with these bytes" only when every one is. Otherwise what
// was left alone and why, in counts: a released package the registry holds with other bytes is neither of the
// first two, and a new name left out is on the registry in no sense at all. `newName` are the left-out ones.
function idleSummary(packages, newName) {
  const withOtherBytes = packages.filter((entry) => entry.differs);
  const identical = packages.filter((entry) => entry.present && !entry.differs);
  const count = (n) => `${n} package${n === 1 ? "" : "s"}`;
  if (newName.length === 0 && withOtherBytes.length === 0) return "Every package is already there with these bytes. Nothing was changed.";
  if (newName.length === 0 && packages.every((entry) => entry.released)) return "Every package is already latest. Nothing was changed.";
  const said = [
    withOtherBytes.length && `${count(withOtherBytes.length)} already latest, left alone (the registry holds other bytes for it)`,
    identical.length && `${count(identical.length)} already there with these bytes`,
    newName.length && `${count(newName.length)} new, left out`,
  ].filter(Boolean);
  return `Nothing was published: ${said.join(", ")}. Nothing was changed.`;
}

// Moves one dist-tag to the entry's version through npm, and reads the move back from the registry's document:
// the one way a dist-tag moves, for `--promote` and for a plain publish that finds a package there with these
// bytes and `latest` elsewhere. A move npm does not confirm, or the registry does not read back, stops the run
// at that package and names it, with what the registry's tag is instead.
async function moveDistTag({ registry, npm, cli, address }, entry, tag, label) {
  const moved = await npm(cli, ["dist-tag", "add", `${entry.name}@${entry.version}`, tag, "--registry", address]);
  const after = await registry.read(entry.name, entry.version).catch(() => ({ present: false, tags: {} }));
  requireCondition(moved.status === 0 && after.tags?.[tag] === entry.version, () => `${label}: ${tag} was not moved to ${entry.version}.\n`
    + `  The registry's ${tag} for it is ${after.tags?.[tag] ?? "unset"}.\n`
    + `  Packages before this one are done; this one and the rest are not.\n${(moved.stderr ?? "").trim()}`);
}

// Moves one dist-tag to each tarball's version, one package at a time, and reads each move back. Nothing is
// published and nothing is removed. Every version a move would point at must already be on the registry with
// the tarball's bytes, or the run stops before the first move: a dist-tag pointing at bytes nobody has is not
// a release. A package whose dist-tag is already at this version is left alone and said so.
async function promote(packages, { tag, plan, registry, npm, cli, address }) {
  const moving = packages.filter((entry) => entry.tags?.[tag] !== entry.version);
  for (const entry of packages) {
    console.log(`${entry.name}@${entry.version}  shasum ${entry.shasum.slice(0, 12)}  ${moving.includes(entry) ? `${tag} to be moved here` : `already ${tag}`}`);
  }
  const missing = moving.filter((entry) => !entry.present || entry.onRegistry !== entry.shasum);
  requireCondition(missing.length === 0, () => `${missing[0].name}@${missing[0].version} is not on the registry with these bytes; nothing was promoted`);
  if (plan || !moving.length) {
    console.log(plan ? "The plan is valid. Nothing was changed." : `Every package already carries ${tag}. Nothing was changed.`);
    return 0;
  }
  for (const [index, entry] of moving.entries()) {
    const label = `${index + 1}/${moving.length} ${entry.name}`;
    await moveDistTag({ registry, npm, cli, address }, entry, tag, label);
    console.log(`${label}  ${tag} -> ${entry.version}  read back`);
  }
  return 0;
}

// Runs when started as the program; a test imports main() and hands in its own registry and npm.
// `import.meta.main` is decided by the module loader from the entry URL itself, so it holds in a
// path with a space (where a `.pathname` keeps the `%20` and never equals `argv[1]`), on Windows
// (where `.pathname` carries a leading `/C:`), and through a symlink. It needs Node 24.2+.
if (import.meta.main) {
  try {
    process.exitCode = await main();
  } catch (error) {
    console.error(`[publish-packages] ${error.message}\n${usage}`);
    process.exitCode = 1;
  }
}
