#!/usr/bin/env node
// What scripts/publish-packages.mjs must do, and the one thing it must never do: leave a package
// half-replaced without saying so.
//
// Each test runs the real main() in this process with two things handed in: a registry that keeps
// its documents in memory and can be told to refuse or corrupt one call, and an npm that answers
// from a real tarball. The tarballs are real: `npm pack` makes them before the first test, so the
// shasum the script compares against is the digest of bytes on disk, not a number the test made up.
// Nothing reaches a registry, and no child process needs to reach this one.
//
// That npm itself can publish to a registry is a property of npm; it is shown by a real publish,
// not asserted here. What is asserted here is the order this script keeps around npm.
//
// Run through npm: `npm exec -- node --test scripts/publish-packages.test.mjs`.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { after, before, test } from "node:test";
import { httpRegistry, main } from "./publish-packages.mjs";

const script = fileURLToPath(new URL("./publish-packages.mjs", import.meta.url));
const scope = "@anywhere-x";
const version = "0.1.0";
const address = "http://127.0.0.1:1/";
const sha1 = (bytes) => createHash("sha1").update(bytes).digest("hex");

function npmCli() {
  // Provided by the npm lifecycle (`npm test`). A missing npm is a failure, never a skip.
  assert.ok(process.env.npm_execpath, "run through npm so npm_execpath points at the npm CLI");
  return process.env.npm_execpath;
}

// A directory above which no package.json is reachable: npm would otherwise take that project as its root.
function outsideAnyProject(directory) {
  let current = directory;
  for (;;) {
    let present = false;
    try { readFileSync(join(current, "package.json")); present = true; } catch { /* absent */ }
    assert.equal(present, false, `a package.json is reachable upward at ${current}`);
    const parent = dirname(current);
    if (parent === current) return current;
    current = parent;
  }
}

// One tarball per (package, mark). The content carries the mark, so no two share a digest by accident.
const facts = [
  ["first-a", "one"], ["first-b", "two"],
  ["refused", "old"], ["refused", "new"],
  ["identical", "same"],
  ["released", "one"], ["released", "other"],
  ["no-identity", "old"], ["no-identity", "new"],
  ["fails-midway", "old"], ["fails-midway", "new"], ["never-attempted", "one"],
  ["wrong-digest", "one"], ["after-wrong-digest", "one"],
  ["plan", "old"], ["plan", "new"], ["plan-missing", "one"],
  ["good-neighbour", "old"],
  ["twice", "one"], ["twice", "two"],
  ["changed-underneath", "old"], ["changed-underneath", "new"], ["changed-underneath", "other"],
  ["vanishes", "old"], ["vanishes", "new"],
  ["removal-refused", "old"], ["removal-refused", "new"],
  ["publish-refused", "old"], ["publish-refused", "new"],
  ["timed-out-but-stored", "one"], ["after-timed-out", "one"],
  ["swapped-after-dry-run", "one"],
];

let root;
const tarballs = new Map();

before(() => {
  const npm = npmCli();
  root = mkdtempSync(join(tmpdir(), "publish-packages-"));
  outsideAnyProject(root);
  const home = join(root, "home");
  const cache = join(root, "npm-cache");
  for (const directory of [home, cache]) mkdirSync(directory);
  // npm is isolated the way the pack tests isolate it: its own HOME and cache, and a registry nothing listens on.
  const env = { HOME: home, PATH: process.env.PATH, TMPDIR: root, LANG: "C.UTF-8", npm_config_cache: cache,
    npm_config_registry: "http://127.0.0.1:9/", npm_config_update_notifier: "false", NO_PROXY: "127.0.0.1,localhost,::1", CI: "true" };
  for (const [name, mark] of facts) {
    const directory = join(root, "pack", name, mark);
    mkdirSync(directory, { recursive: true });
    writeFileSync(join(directory, "package.json"), `${JSON.stringify({ name: `${scope}/${name}`, version }, null, 2)}\n`);
    writeFileSync(join(directory, "index.js"), `module.exports = ${JSON.stringify(mark)};\n`);
    // One directory per package and mark: npm names a tarball after the package and version only, so two marks
    // of one package would otherwise write the same file and the second would replace the first.
    const destination = join(root, "tarballs", name, mark);
    mkdirSync(destination, { recursive: true });
    const packed = spawnSync(process.execPath, [npm, "pack", "--ignore-scripts", "--json", `--pack-destination=${destination}`],
      { cwd: directory, encoding: "utf8", env });
    assert.equal(packed.status, 0, `npm pack failed: ${packed.stderr}`);
    const [fact] = JSON.parse(packed.stdout);
    const file = join(destination, fact.filename);
    tarballs.set(`${name}/${mark}`, { file, name: `${scope}/${name}`, version, shasum: sha1(readFileSync(file)) });
  }
});

after(() => rmSync(root, { recursive: true, force: true }));

const tgz = (key) => {
  assert.ok(tarballs.has(key), `no tarball was packed for ${key}`);
  return tarballs.get(key).file;
};
const digest = (key) => tarballs.get(key).shasum;

// The stand-in for npm. It answers the three calls the script makes from the tarball on disk, and a real publish
// stores into the registry unless the registry refuses it. `outcome` is what the last publish did.
function npmStandIn(registry) {
  return async (cli, args) => {
    assert.ok(cli && typeof cli === "string", "the script hands npm its entry file");
    const [command, ...rest] = args;
    if (command === "whoami") {
      registry.calls.push("whoami");
      return registry.identity === undefined
        ? { status: 1, stdout: "", stderr: "npm error code ENEEDAUTH\nnpm error need auth This command requires you to be logged in to http://127.0.0.1:1/\n" }
        : { status: 0, stdout: `${registry.identity}\n`, stderr: "" };
    }
    const file = rest.at(-1);
    const key = [...tarballs].find(([, fact]) => fact.file === file)?.[0];
    if (command === "publish" && rest.includes("--dry-run")) {
      registry.calls.push(`dry-run ${file === registry.broken ? file : tarballs.get(key).name}`);
      if (key !== undefined && registry.dryRunDigestOf) { registry.dryRunDigest = registry.dryRunDigestOf(tarballs.get(key)); }
      if (key === undefined) {
        // What npm says of a file that is not a package: a refusal, with no facts about any package.
        return { status: 1, stdout: "", stderr: `npm error code ENOTARBALL\nnpm error tarball ${file} is not a tarball\n` };
      }
      const fact = tarballs.get(key);
      const notices = ["npm notice", `npm notice name: ${fact.name}`, `npm notice version: ${fact.version}`,
        `npm notice shasum: ${registry.dryRunDigest ?? fact.shasum}`, "npm notice total files: 2", "npm notice"].join("\n");
      // What npm does when the registry already holds this version: status 1, one sentence on stderr, and its
      // notices on stderr as well. Seen against a real registry; a stand-in that answered differently let two
      // faults in the script pass unnoticed.
      if (registry.documents.get(fact.name)?.versions[fact.version] && registry.dryRunSeesRegistry !== false) {
        return { status: 1, stdout: "", stderr: `${notices}\nnpm error You cannot publish over the previously published versions: ${fact.version}.\n` };
      }
      return { status: 0, stdout: notices, stderr: "" };
    }
    if (command === "publish") {
      const fact = tarballs.get(key);
      // `--tag <name>` publishes under another dist-tag than latest; the registry then points that tag,
      // and no other, at the version. Without the flag the call is recorded exactly as it always was.
      const tag = rest.includes("--tag") ? rest[rest.indexOf("--tag") + 1] : "latest";
      registry.calls.push(tag === "latest" ? `publish ${fact.name}` : `publish ${fact.name} as ${tag}`);
      // `failAfterStore`: the registry stored the version and npm still reported a failure, as after a reply lost on the way back.
      const fails = registry.refuse("publish", fact.name) || fact.name === registry.failAfterStore;
      if (registry.refuse("publish", fact.name)) {
        return { status: 1, stdout: "", stderr: "npm error code E500\nnpm error 500 Internal Server Error\n" };
      }
      const document = registry.documents.get(fact.name) ?? { name: fact.name, versions: {}, tags: {} };
      registry.revision += 1;
      document._rev = `${registry.revision}-${fact.name.length}`;
      document.versions[fact.version] = { dist: { shasum: fact.shasum } };
      document.tags ??= {};
      document.tags[tag] = fact.version;
      registry.documents.set(fact.name, document);
      registry.afterStore(fact.name, document);
      return fails
        ? { status: 1, stdout: "", stderr: "npm error code ECONNRESET\nnpm error network request aborted\n" }
        : { status: 0, stdout: `+ ${fact.name}@${fact.version}\n`, stderr: "" };
    }
    if (command === "dist-tag") {
      // `npm dist-tag add <name>@<version> <tag>`: the whole document goes back with one dist-tag changed.
      const [, spec, tag] = rest;
      const name = spec.slice(0, spec.indexOf("@", 1));
      const at = spec.slice(name.length + 1);
      registry.calls.push(`dist-tag ${name} ${tag}`);
      const document = registry.documents.get(name);
      if (registry.refuse("dist-tag", name) || !document?.versions[at]) {
        return { status: 1, stdout: "", stderr: "npm error code E404\nnpm error 404 Not Found\n" };
      }
      document.tags[tag] = at;
      registry.revision += 1;
      document._rev = `${registry.revision}-${name.length}`;
      registry.afterDistTag?.(name, document);
      return { status: 0, stdout: `+ ${tag}: ${name}@${at}\n`, stderr: "" };
    }
    throw new Error(`the script asked npm for ${JSON.stringify(command)}, which this stand-in does not know`);
  };
}

// A registry that keeps its documents in memory and logs every call. `refuse(method, name)` refuses a call;
// `afterStore(name, document)` runs after a publish is stored and `afterDistTag(name, document)` after a
// dist-tag is moved, and either may alter the document; `identity` is who npm says it is, or undefined for no
// publishing identity.
function memoryRegistry({ refuse = () => false, afterStore = () => undefined, afterDistTag = () => undefined, hiddenReads = () => 0 } = {}) {
  const registry = { documents: new Map(), calls: [], revision: 0, identity: "tester", refuse, afterStore, afterDistTag, broken: undefined,
    // How many more reads of a package answer 404 before its document is served (hiddenReads(name, servedSoFar)).
    hiddenReads, readsOf: new Map() };
  registry.read = async (name, at) => {
    registry.calls.push(`read ${name}`);
    const served = registry.readsOf.get(name) ?? 0;
    registry.readsOf.set(name, served + 1);
    const document = served < registry.hiddenReads(name, served) ? undefined : registry.documents.get(name);
    const onRegistry = document?.versions?.[at]?.dist?.shasum;
    // `present` is about this version: a document that exists without it neither blocks nor needs removing.
    return { present: onRegistry !== undefined, versions: Object.keys(document?.versions ?? {}), revision: document?._rev, onRegistry,
      tags: { ...(document?.tags ?? {}) } };
  };
  registry.remove = async (name, token) => {
    registry.calls.push(`remove ${name}`);
    if (registry.refuse("remove", name)) return false;
    const document = registry.documents.get(name);
    if (!document || document._rev !== token) return false;
    registry.documents.delete(name);
    return true;
  };
  return registry;
}

// Runs the real main() with the registry and npm handed in, capturing what it prints and what it throws.
async function publish(registry, keys, ...flags) {
  const saved = { log: console.log, error: console.error };
  const printed = { stdout: "", stderr: "" };
  console.log = (line) => { printed.stdout += `${line}\n`; };
  console.error = (line) => { printed.stderr += `${line}\n`; };
  let status;
  try {
    status = await main({ registry, run: npmStandIn(registry), pause: async () => {}, argv: ["--registry", address, "--npm", npmCli(), ...flags, ...keys.map(tgz)] });
  } finally {
    console.log = saved.log; console.error = saved.error;
  }
  return { status, ...printed };
}

// The same, for a run that must stop: the rejection is returned, never thrown past here.
async function stopped(registry, keys, ...flags) {
  try { await publish(registry, keys, ...flags); } catch (error) { return error.message; }
  assert.fail("the run was expected to stop, and did not");
}

const installed = (registry, key) => registry.documents.get(tarballs.get(key).name)?.versions[version]?.dist.shasum;
const callsStarting = (registry, verb) => registry.calls.filter((call) => call.startsWith(verb));
const never = (registry, verb) => assert.deepEqual(callsStarting(registry, verb), [], `the registry was asked to ${verb}`);

test("publishes what is not there yet, and reads each digest back from the registry", async () => {
  const registry = memoryRegistry();
  const result = await publish(registry, ["first-a/one", "first-b/two"]);
  assert.equal(result.status, 0, result.stderr);
  // A progress line names the position, the package and what was read back; it does not repeat the version.
  assert.match(result.stdout, new RegExp(`1/2 ${scope}/first-a\\s+published\\s+shasum read back ${digest("first-a/one").slice(0, 12)}`, "u"));
  assert.match(result.stdout, new RegExp(`2/2 ${scope}/first-b\\s+published\\s+shasum read back ${digest("first-b/two").slice(0, 12)}`, "u"));
  assert.equal(installed(registry, "first-a/one"), digest("first-a/one"));
  assert.equal(installed(registry, "first-b/two"), digest("first-b/two"));
  // The order: every dry run and every read first, then per package a publish and a read. Nothing is asked
  // about an identity: under trusted publishing the identity exists only inside `npm publish`, and asking
  // `npm whoami` before a plain publish is what refused v0.3.1 with nineteen valid tarballs.
  assert.deepEqual(registry.calls, [
    `dry-run ${scope}/first-a`, `dry-run ${scope}/first-b`, `read ${scope}/first-a`, `read ${scope}/first-b`,
    `publish ${scope}/first-a`, `read ${scope}/first-a`, `publish ${scope}/first-b`, `read ${scope}/first-b`,
  ]);
});
test("a plain publish that has no identity still publishes: the identity is npm's to bring to each publish", async () => {
  // This is the release of v0.3.1 on a runner with no saved login and no token, where every package is new.
  const registry = memoryRegistry({ identity: undefined });
  const result = await publish(registry, ["first-a/one"]);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(installed(registry, "first-a/one"), digest("first-a/one"));
  never(registry, "whoami");
});

test("--exclude-new leaves out a package the registry holds no document for, and publishes the rest", async () => {
  // The v0.3.1 run: eight packages were published, then npm refused the first of four names it had never
  // held, and the run stopped with seven existing packages still to go. A registry that holds a package
  // under another version makes it an existing name; one that holds no document makes it a new name.
  const registry = memoryRegistry({ identity: undefined });
  registry.documents.set(`${scope}/first-a`, { name: `${scope}/first-a`, _rev: "2-x", versions: { "9.9.9": { dist: { shasum: "0".repeat(40) } } } });
  const result = await publish(registry, ["first-a/one", "first-b/two"], "--exclude-new");
  assert.equal(result.status, 0, result.stderr);
  assert.equal(installed(registry, "first-a/one"), digest("first-a/one"), "an existing name is published");
  assert.equal(installed(registry, "first-b/two"), undefined, "a new name is left out");
  assert.match(result.stdout, new RegExp(`${scope}/first-b@${version}\\s+33 files\\s+shasum ${digest("first-b/two").slice(0, 12)}\\s+new package, left out`.replace("33 files", "\\d+ files"), "u"),
    "the left-out package is named with its digest");
  assert.deepEqual(callsStarting(registry, "publish"), [`publish ${scope}/first-a`], "npm was not asked to publish the new name");
  // Without the flag nothing is left out: this is the default, and npm's own refusal is the stop.
  const plain = memoryRegistry({ identity: undefined });
  assert.equal((await publish(plain, ["first-a/one", "first-b/two"])).status, 0);
  assert.equal(installed(plain, "first-b/two"), digest("first-b/two"));
});

test("a version already there is refused without --replace; nothing is removed, published, or asked of an identity", async () => {
  // Published as a candidate, so that latest does not name the version: a version latest names is released and
  // left alone instead (the released tests below).
  const registry = memoryRegistry();
  assert.equal((await publish(registry, ["refused/old"], "--tag", "candidate")).status, 0);
  registry.calls.length = 0;
  const message = await stopped(registry, ["refused/new"]);
  assert.match(message, new RegExp(`${scope}/refused@${version} is already on the registry with other bytes \\(shasum ${digest("refused/old").slice(0, 12)}\\)`, "u"));
  assert.match(message, /Pass --replace to remove it first, or publish another version\./u);
  assert.equal(installed(registry, "refused/old"), digest("refused/old"), "the old version is still there");
  never(registry, "remove"); never(registry, "publish"); never(registry, "whoami");
});

test("a tarball that is already there byte for byte, and already latest, changes nothing and needs no identity, though npm refuses its dry run", async () => {
  const registry = memoryRegistry({ identity: undefined });
  // With `latest` on the version, as the tag run after a promoted candidate finds every package. Without it the
  // same bytes are a latest to move, which is the next test's.
  registry.documents.set(`${scope}/identical`, { name: `${scope}/identical`, _rev: "2-x", versions: { [version]: { dist: { shasum: digest("identical/same") } } }, tags: { latest: version } });
  // npm's dry run is refused here, as it is against a real registry, with its notices on stderr. The script reads
  // the digest from them, sees the registry holds the same bytes, and has nothing to do.
  const result = await publish(registry, ["identical/same"]);
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, new RegExp(`${scope}/identical@${version}\\s+\\d+ files\\s+shasum ${digest("identical/same").slice(0, 12)}\\s+already there, identical$`, "mu"), "identical, and nothing more on the line");
  assert.match(result.stdout, /Every package is already there with these bytes\. Nothing was changed\./u);
  never(registry, "remove"); never(registry, "publish"); never(registry, "whoami"); never(registry, "dist-tag");
});

test("a plain publish means this version is latest: a package there with these bytes and latest elsewhere has latest moved to it, read back, and nothing is published over it", async () => {
  // A promote that stopped midway: the version is on the registry with these bytes, under candidate, and
  // `latest` still names the old one. A run that only said "identical" and exited 0 left it there, green, while
  // `npm install <name>` still got the old version; the run that follows is this one.
  const registry = memoryRegistry({ identity: undefined });
  assert.equal((await publish(registry, ["first-a/one"], "--tag", "candidate")).status, 0);
  registry.calls.length = 0;
  const moved = await publish(registry, ["first-a/one"]);
  assert.equal(moved.status, 0, moved.stderr);
  assert.match(moved.stdout, new RegExp(`${scope}/first-a@${version}\\s+\\d+ files\\s+shasum ${digest("first-a/one").slice(0, 12)}\\s+already there, identical; latest moved here`, "u"));
  assert.match(moved.stdout, new RegExp(`1/1 ${scope}/first-a\\s+latest moved, read back`, "u"));
  assert.deepEqual(registry.documents.get(`${scope}/first-a`).tags, { candidate: version, latest: version }, "the candidate tag stays");
  assert.equal(installed(registry, "first-a/one"), digest("first-a/one"), "nothing was published over it: these are the bytes that were there");
  assert.deepEqual(registry.calls, [`dry-run ${scope}/first-a`, `read ${scope}/first-a`, `dist-tag ${scope}/first-a latest`, `read ${scope}/first-a`],
    "one dist-tag call and its read back: no publish, no removal, no identity");
  // Again: latest names it now, and the run has nothing to do.
  registry.calls.length = 0;
  const again = await publish(registry, ["first-a/one"]);
  assert.equal(again.status, 0, again.stderr);
  assert.match(again.stdout, /already there, identical/u);
  assert.match(again.stdout, /Every package is already there with these bytes\. Nothing was changed\./u);
  never(registry, "dist-tag");
});

test("under --tag nothing moves, and --plan names the move without making it", async () => {
  const registry = memoryRegistry();
  assert.equal((await publish(registry, ["first-a/one"], "--tag", "candidate")).status, 0);
  registry.calls.length = 0;
  const tagged = await publish(registry, ["first-a/one"], "--tag", "candidate");
  assert.equal(tagged.status, 0, tagged.stderr);
  assert.match(tagged.stdout, new RegExp(`${scope}/first-a@${version}\\s+\\d+ files\\s+shasum \\w+\\s+already there, identical$`, "mu"),
    "the same bytes under another tag, with latest elsewhere: identical, and that is all");
  never(registry, "dist-tag");
  const plan = await publish(registry, ["first-a/one"], "--plan");
  assert.equal(plan.status, 0, plan.stderr);
  assert.match(plan.stdout, new RegExp(`${scope}/first-a@${version}\\s+\\d+ files\\s+shasum \\w+\\s+already there, identical; latest to be moved here`, "u"));
  assert.match(plan.stdout, /The plan is valid\. Nothing was changed\./u);
  assert.deepEqual(registry.documents.get(`${scope}/first-a`).tags, { candidate: version }, "latest is where it was");
  never(registry, "dist-tag");
});

test("a latest move that is refused stops the run at that package, naming it, after the ones before it are done", async () => {
  const refusing = { on: true };
  const registry = memoryRegistry({ refuse: (method, name) => refusing.on && method === "dist-tag" && name === `${scope}/first-b` });
  assert.equal((await publish(registry, ["first-a/one", "first-b/two"], "--tag", "candidate")).status, 0);
  registry.calls.length = 0;
  const message = await stopped(registry, ["first-a/one", "first-b/two", "never-attempted/one"]);
  assert.match(message, new RegExp(`2/3 ${scope}/first-b: latest was not moved to ${version}`, "u"));
  assert.match(message, /Packages before this one are done; this one and the rest are not\./u);
  assert.equal(registry.documents.get(`${scope}/first-a`).tags.latest, version, "the first was moved and read back before the stop");
  assert.equal(registry.documents.get(`${scope}/first-b`).tags.latest, undefined);
  assert.equal(registry.documents.has(`${scope}/never-attempted`), false, "the third was never published");
  never(registry, "publish");
  // Resumed: the first is already latest and is left alone; the rest is done, each counted with the others.
  refusing.on = false;
  registry.calls.length = 0;
  const resumed = await publish(registry, ["first-a/one", "first-b/two", "never-attempted/one"]);
  assert.equal(resumed.status, 0, resumed.stderr);
  assert.match(resumed.stdout, new RegExp(`${scope}/first-a@${version}\\s+\\d+ files\\s+shasum \\w+\\s+already there, identical$`, "mu"));
  assert.match(resumed.stdout, new RegExp(`1/2 ${scope}/first-b\\s+latest moved, read back`, "u"));
  assert.match(resumed.stdout, new RegExp(`2/2 ${scope}/never-attempted\\s+published\\s+shasum read back ${digest("never-attempted/one").slice(0, 12)}`, "u"));
  assert.equal(registry.documents.get(`${scope}/never-attempted`).tags.latest, version, "a publish puts latest on it itself");
});

test("a version that latest already names is released: with these bytes it is identical, with other bytes it is left alone and said so, and the run succeeds", async () => {
  // The tag run after a promoted candidate finds every package on the registry at this version, with latest
  // naming it: there is nothing to publish, and that is a successful run, not a stop. The state is read from
  // the registry's dist-tags, not from the bytes: the bundle the tag built need not be the one that was promoted.
  const registry = memoryRegistry();
  assert.equal((await publish(registry, ["released/one"])).status, 0);
  registry.calls.length = 0;
  const same = await publish(registry, ["released/one"]);
  assert.equal(same.status, 0, same.stderr);
  assert.match(same.stdout, new RegExp(`${scope}/released@${version}\\s+\\d+ files\\s+shasum ${digest("released/one").slice(0, 12)}\\s+already there, identical$`, "mu"));
  assert.match(same.stdout, /Every package is already there with these bytes\. Nothing was changed\./u);
  never(registry, "remove"); never(registry, "publish"); never(registry, "whoami"); never(registry, "dist-tag");
  // Other bytes at a version latest names: not a conflict to refuse either. The version is out; it stays as it
  // is, and the line says the registry holds other bytes than this tarball's.
  registry.calls.length = 0;
  const other = await publish(registry, ["released/other"]);
  assert.equal(other.status, 0, other.stderr);
  assert.match(other.stdout, new RegExp(`${scope}/released@${version}\\s+\\d+ files\\s+shasum ${digest("released/other").slice(0, 12)}\\s+already latest, left alone; the registry holds other bytes \\(shasum ${digest("released/one").slice(0, 12)}\\)`, "u"));
  assert.match(other.stdout, /Every package is already latest\. Nothing was changed\./u);
  assert.doesNotMatch(other.stdout, /already there with these bytes|identical/u, "the registry does not hold these bytes, and the run does not say it does");
  assert.equal(installed(registry, "released/one"), digest("released/one"), "what is latest is still there, with these bytes");
  never(registry, "remove"); never(registry, "publish"); never(registry, "whoami"); never(registry, "dist-tag");
  // Under --tag candidate the same: a version latest already names is not published under another tag either.
  const tagged = memoryRegistry();
  assert.equal((await publish(tagged, ["released/one"])).status, 0);
  tagged.calls.length = 0;
  const candidate = await publish(tagged, ["released/other"], "--tag", "candidate");
  assert.equal(candidate.status, 0, candidate.stderr);
  assert.match(candidate.stdout, /already latest, left alone; the registry holds other bytes/u);
  assert.deepEqual(tagged.documents.get(`${scope}/released`).tags, { latest: version }, "nothing was published under candidate");
  never(tagged, "publish");
});

test("when nothing was published, the last line says what was left alone and why, and claims neither more nor less", async () => {
  // One released package the registry holds with other bytes, and one there with these bytes under a candidate
  // tag: neither "every package is already latest" nor "already there with these bytes" is true of both.
  const registry = memoryRegistry();
  assert.equal((await publish(registry, ["released/one"])).status, 0);
  assert.equal((await publish(registry, ["identical/same"], "--tag", "candidate")).status, 0);
  registry.calls.length = 0;
  const idle = await publish(registry, ["released/other", "identical/same"], "--tag", "candidate");
  assert.equal(idle.status, 0, idle.stderr);
  assert.match(idle.stdout, /Nothing was published: 1 package already latest, left alone \(the registry holds other bytes for it\), 1 package already there with these bytes\. Nothing was changed\./u);
  assert.doesNotMatch(idle.stdout, /Every package is/u, "neither summary is true of both packages");
  never(registry, "publish"); never(registry, "remove"); never(registry, "dist-tag");
  // Every new name left out is on the registry in no sense at all, and is said so too.
  const leftOut = memoryRegistry({ identity: undefined });
  const excluded = await publish(leftOut, ["first-a/one", "first-b/two"], "--exclude-new");
  assert.equal(excluded.status, 0, excluded.stderr);
  assert.match(excluded.stdout, /Nothing was published: 2 packages new, left out\. Nothing was changed\./u);
});

test("--replace is what replaces a released version: it is removed, published and read back as before", async () => {
  const registry = memoryRegistry();
  assert.equal((await publish(registry, ["released/one"])).status, 0);
  registry.calls.length = 0;
  const replaced = await publish(registry, ["released/other"], "--replace");
  assert.equal(replaced.status, 0, replaced.stderr);
  assert.match(replaced.stdout, new RegExp(`${scope}/released@${version}\\s+\\d+ files\\s+shasum ${digest("released/other").slice(0, 12)}\\s+replaces the one there`, "u"));
  assert.match(replaced.stdout, new RegExp(`1/1 ${scope}/released\\s+replaced\\s+shasum read back ${digest("released/other").slice(0, 12)}`, "u"));
  assert.equal(installed(registry, "released/other"), digest("released/other"), "the registry now holds the new tarball");
  assert.deepEqual(registry.documents.get(`${scope}/released`).tags, { latest: version }, "and latest names it again");
  assert.deepEqual(callsStarting(registry, "remove"), [`remove ${scope}/released`]);
  assert.deepEqual(callsStarting(registry, "publish"), [`publish ${scope}/released`]);
});

test("a run over packages already latest and packages not there yet publishes only the new ones", async () => {
  // The publisher sees the nineteen one by one: a released one is left alone, and the run goes on to the rest
  // instead of stopping.
  const registry = memoryRegistry();
  assert.equal((await publish(registry, ["released/one"])).status, 0);
  registry.calls.length = 0;
  const mixed = await publish(registry, ["released/one", "first-b/two"]);
  assert.equal(mixed.status, 0, mixed.stderr);
  assert.match(mixed.stdout, new RegExp(`${scope}/released@${version}\\s+\\d+ files\\s+shasum ${digest("released/one").slice(0, 12)}\\s+already there, identical$`, "mu"));
  assert.match(mixed.stdout, new RegExp(`${scope}/first-b@${version}\\s+\\d+ files\\s+shasum ${digest("first-b/two").slice(0, 12)}\\s+not on the registry yet`, "u"));
  assert.match(mixed.stdout, new RegExp(`1/1 ${scope}/first-b\\s+published\\s+shasum read back ${digest("first-b/two").slice(0, 12)}`, "u"), "the new one is counted alone");
  assert.deepEqual(callsStarting(registry, "publish"), [`publish ${scope}/first-b`], "the released one was not published over");
  assert.equal(installed(registry, "released/one"), digest("released/one"));
  assert.equal(installed(registry, "first-b/two"), digest("first-b/two"));
  assert.doesNotMatch(mixed.stdout, /Nothing was changed/u, "something was");
});

test("stops before removing anything when npm has no publishing identity, and says so", async () => {
  const registry = memoryRegistry();
  assert.equal((await publish(registry, ["no-identity/old"])).status, 0);
  registry.identity = undefined;
  registry.calls.length = 0;
  const message = await stopped(registry, ["no-identity/new"], "--replace");
    assert.match(message, new RegExp(`replacing a version needs a login npm has saved, and npm has none for ${address.replace(/\/$/u, "")}`, "u"));
    assert.match(message, /removing a version is not a publish/u, "the stop says why a publish's identity does not help here");
  assert.match(message, /ENEEDAUTH/u, "npm's own words travel with the stop");
  assert.equal(installed(registry, "no-identity/old"), digest("no-identity/old"), "the old version is still there");
  never(registry, "remove"); never(registry, "publish");
});

test("when the publish after a removal fails, stops there and names the package the registry no longer holds", async () => {
  const refusing = { on: false };
  const registry = memoryRegistry({ refuse: (method, name) => refusing.on && method === "publish" && name === `${scope}/fails-midway` });
  assert.equal((await publish(registry, ["fails-midway/old"])).status, 0);
  refusing.on = true;
  registry.calls.length = 0;
  const message = await stopped(registry, ["fails-midway/new", "never-attempted/one"], "--replace");
  assert.match(message, new RegExp(`1/2 ${scope}/fails-midway: npm did not publish it`, "u"));
  assert.match(message, new RegExp(`The registry now holds no ${scope}/fails-midway@${version}\\.`, "u"));
  assert.match(message, /Packages before this one are done; this one and the rest are not\./u);
  assert.match(message, /E500/u, "npm's own words travel with the stop");
  assert.equal(registry.documents.has(`${scope}/fails-midway`), false, "the old one was removed and the new one did not arrive");
  assert.equal(callsStarting(registry, "publish").some((call) => call.includes("never-attempted")), false, "the second package was never attempted");
});

test("when the digest read back is not the tarball's, it is reported as not this tarball and nothing further is published", async () => {
  const registry = memoryRegistry({ afterStore: (name, document) => { if (name === `${scope}/wrong-digest`) document.versions[version].dist.shasum = "0".repeat(40); } });
  const message = await stopped(registry, ["wrong-digest/one", "after-wrong-digest/one"]);
  assert.match(message, /published, but the digest read back from the registry does not match/u);
  assert.match(message, new RegExp(`The registry now holds a ${scope}/wrong-digest@${version} that is not this tarball`, "u"));
  assert.equal(callsStarting(registry, "publish").some((call) => call.includes("after-wrong-digest")), false);
});

test("a registry that serves the published version only after a few more reads is waited for, within a bound, and the run goes on", async () => {
  // registry.npmjs.org answers a publish with 202 and keeps answering 404 for the version until its index
  // catches up, while the tarball itself is already served. The read back is repeated until the digest is the
  // tarball's. `first-b/two` is published after it, so the wait ended and did not stop the run.
  const registry = memoryRegistry({ hiddenReads: (name) => (name === `${scope}/first-a` ? 5 : 0) });
  const result = await publish(registry, ["first-a/one", "first-b/two"]);
  assert.equal(result.status, 0);
  assert.equal(installed(registry, "first-a/one"), digest("first-a/one"));
  assert.match(result.stdout, new RegExp(`1/2 ${scope}/first-a\\s+published\\s+shasum read back ${digest("first-a/one").slice(0, 12)}`, "u"));
  assert.equal(callsStarting(registry, "publish").some((call) => call.includes("first-b")), true);
  // Five reads answer absent (the plan's read is the first), the sixth is served: the read back was repeated 5 times.
  assert.equal(callsStarting(registry, `read ${scope}/first-a`).length, 6);
});

test("a version that is still not served when the wait runs out is reported as not read back, and nothing further is published", async () => {
  const registry = memoryRegistry({ hiddenReads: () => Number.MAX_SAFE_INTEGER });
  const message = await stopped(registry, ["timed-out-but-stored/one", "never-attempted/one"]);
  assert.match(message, /published, but the registry still does not serve it/u);
  assert.match(message, new RegExp(`The registry now holds no ${scope}/timed-out-but-stored@${version} that can be read`, "u"));
  assert.equal(callsStarting(registry, "publish").some((call) => call.includes("never-attempted")), false);
});

test("a digest that is served and is another tarball's is not waited for", async () => {
  const registry = memoryRegistry({ afterStore: (name, document) => { if (name === `${scope}/wrong-digest`) document.versions[version].dist.shasum = "0".repeat(40); } });
  const message = await stopped(registry, ["wrong-digest/one"]);
  assert.match(message, /is not this tarball/u);
  assert.equal(callsStarting(registry, `read ${scope}/wrong-digest`).length, 2, "once for the plan, once after the publish: another tarball's digest is final");
});

test("npm's refusal of a dry run for an existing version does not excuse a digest that is not the tarball's", async () => {
  const registry = memoryRegistry();
  registry.documents.set(`${scope}/plan`, { name: `${scope}/plan`, _rev: "2-x", versions: { [version]: { dist: { shasum: digest("plan/old") } } } });
  // The version exists AND npm names another digest: the sentence about an existing version must not let it through.
  registry.dryRunDigestOf = (fact) => (fact.name === `${scope}/plan` ? digest("plan-missing/one") : fact.shasum);
  const message = await stopped(registry, ["plan/new"]);
  // The fault is the digest, so that is what the stop names; the version existing is not mentioned as a fault.
  assert.match(message, /plan-0\.1\.0\.tgz: npm's dry run did not name a package, a version and this tarball's shasum/u);
  never(registry, "read"); never(registry, "remove"); never(registry, "publish"); never(registry, "whoami");
});

test("--plan checks everything and changes nothing, and names what would happen", async () => {
  const registry = memoryRegistry();
  // Published as a candidate, so that latest does not name the version: a version latest names is released and
  // left alone. This one is on the registry with other bytes and not released, which a plan alone passes over
  // (release-bundle.mjs asks for the plan with no --replace) and names as the replacement a --replace run makes.
  assert.equal((await publish(registry, ["plan/old"], "--tag", "candidate")).status, 0);
  registry.calls.length = 0;
  const result = await publish(registry, ["plan/new", "plan-missing/one"], "--plan");
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, new RegExp(`${scope}/plan@${version}\\s+2 files\\s+shasum ${digest("plan/new").slice(0, 12)}\\s+replaces the one there`, "u"));
  assert.match(result.stdout, new RegExp(`${scope}/plan-missing@${version}\\s+2 files\\s+shasum ${digest("plan-missing/one").slice(0, 12)}\\s+not on the registry yet`, "u"));
  assert.match(result.stdout, /The plan is valid\. Nothing was changed\./u);
  assert.equal(installed(registry, "plan/old"), digest("plan/old"));
  assert.equal(registry.documents.has(`${scope}/plan-missing`), false);
  never(registry, "remove"); never(registry, "publish"); never(registry, "whoami");
});

test("a tarball npm would not publish stops the whole run before anything is removed", async () => {
  const registry = memoryRegistry();
  assert.equal((await publish(registry, ["good-neighbour/old"])).status, 0);
  registry.calls.length = 0;
  const broken = join(root, "broken.tgz");
  writeFileSync(broken, "this is not a tarball\n");
  registry.broken = broken;
  // publish() maps keys to packed tarballs, so a file that is not one is passed through main() directly.
  const saved = { log: console.log, error: console.error }; console.log = () => {}; console.error = () => {};
  let rejection;
  try { await main({ registry, run: npmStandIn(registry), argv: ["--registry", address, "--npm", npmCli(), "--replace", broken, tgz("good-neighbour/old")] }); }
  catch (error) { rejection = error.message; } finally { console.log = saved.log; console.error = saved.error; }
  assert.match(rejection, /broken\.tgz: npm would not publish it/u);
  assert.match(rejection, /ENOTARBALL/u, "npm's own words travel with the stop");
  assert.equal(installed(registry, "good-neighbour/old"), digest("good-neighbour/old"), "the good package was not touched");
  never(registry, "remove");
});

test("two tarballs of one package are refused: a package cannot be replaced twice in one run", async () => {
  const registry = memoryRegistry();
  const message = await stopped(registry, ["twice/one", "twice/two"]);
  assert.match(message, /one tarball per package/u);
  assert.equal(registry.documents.size, 0);
  never(registry, "read"); never(registry, "remove"); never(registry, "publish");
});

test("a version that changed on the registry between the read and the removal is left alone, and the run says why", async () => {
  const registry = memoryRegistry();
  assert.equal((await publish(registry, ["changed-underneath/old"])).status, 0);
  registry.calls.length = 0;
  // Somebody publishes another tarball of the same version while this run is between its read and its removal.
  const other = digest("changed-underneath/other");
  const originalRead = registry.read;
  let readsOfPresent = 0;
  registry.read = async (name, at) => {
    const answer = await originalRead(name, at);
    if (answer.present && ++readsOfPresent === 1) registry.documents.get(name).versions[at].dist.shasum = other;
    return answer;
  };
  const message = await stopped(registry, ["changed-underneath/new"], "--replace");
  assert.match(message, new RegExp(`the version on the registry changed since it was read \\(shasum ${other.slice(0, 12)}, was ${digest("changed-underneath/old").slice(0, 12)}\\); nothing was removed`, "u"));
  assert.equal(registry.documents.get(`${scope}/changed-underneath`).versions[version].dist.shasum, other, "what the other party published is still there");
  never(registry, "remove"); never(registry, "publish");
});

test("a version that disappeared from the registry before its removal is neither published over nor removed, and the run says so", async () => {
  const registry = memoryRegistry();
  assert.equal((await publish(registry, ["vanishes/old"])).status, 0);
  registry.calls.length = 0;
  const originalRead = registry.read;
  let readsOfPresent = 0;
  registry.read = async (name, at) => {
    const answer = await originalRead(name, at);
    if (answer.present && ++readsOfPresent === 1) registry.documents.delete(name);
    return answer;
  };
  const message = await stopped(registry, ["vanishes/new"], "--replace");
  assert.match(message, /it is no longer on the registry; nothing was removed here/u);
  never(registry, "remove"); never(registry, "publish");
});

test("a removal the registry refuses leaves the old version in place and publishes nothing", async () => {
  const registry = memoryRegistry({ refuse: (method, name) => method === "remove" && name === `${scope}/removal-refused` });
  assert.equal((await publish(registry, ["removal-refused/old"])).status, 0);
  registry.calls.length = 0;
  const message = await stopped(registry, ["removal-refused/new"], "--replace");
  assert.match(message, /removing the old version was refused; it is still there, nothing was published/u);
  assert.equal(installed(registry, "removal-refused/old"), digest("removal-refused/old"));
  never(registry, "publish");
});

test("the first package of two is done and the second is not: the stop is at a package, never inside one", async () => {
  const refusing = { on: false };
  const registry = memoryRegistry({ refuse: (method, name) => refusing.on && method === "publish" && name === `${scope}/publish-refused` });
  assert.equal((await publish(registry, ["publish-refused/old"])).status, 0);
  refusing.on = true;
  const message = await stopped(registry, ["first-a/one", "publish-refused/new"], "--replace");
  assert.match(message, new RegExp(`2/2 ${scope}/publish-refused: npm did not publish it`, "u"));
  assert.equal(installed(registry, "first-a/one"), digest("first-a/one"), "the first package was published and read back before the stop");
});

test("npm saying a publish failed is a stop even when the registry holds the right bytes: the run does not decide npm was wrong", async () => {
  const registry = memoryRegistry();
  registry.failAfterStore = `${scope}/timed-out-but-stored`;
  const message = await stopped(registry, ["timed-out-but-stored/one", "after-timed-out/one"]);
  assert.match(message, new RegExp(`1/2 ${scope}/timed-out-but-stored: npm did not publish it`, "u"));
  assert.match(message, new RegExp(`The registry now holds a ${scope}/timed-out-but-stored@${version} that is not this tarball`, "u"),
    "the message does not claim to know what is there: it was not verified against a successful publish");
  assert.match(message, /ECONNRESET/u, "npm's own words travel with the stop");
  assert.equal(installed(registry, "timed-out-but-stored/one"), digest("timed-out-but-stored/one"), "the registry did store it; the run still stopped");
  assert.equal(callsStarting(registry, "publish").some((call) => call.includes("after-timed-out")), false, "the second package was never attempted");
});

test("a dry run that names another digest than the tarball on disk stops the run before anything is removed", async () => {
  const registry = memoryRegistry();
  assert.equal((await publish(registry, ["good-neighbour/old"])).status, 0);
  registry.calls.length = 0;
  // The tarball was replaced between the read of its bytes and npm's dry run, or the dry run read another file:
  // npm names the digest of some other tarball, not the one the script read.
  const other = digest("good-neighbour/old");
  assert.notEqual(other, digest("swapped-after-dry-run/one"), "the two tarballs must not share a digest, or this test proves nothing");
  registry.dryRunDigestOf = (fact) => (fact.name === `${scope}/swapped-after-dry-run` ? other : fact.shasum);
  const message = await stopped(registry, ["swapped-after-dry-run/one", "good-neighbour/old"], "--replace");
  assert.match(message, /swapped-after-dry-run-0\.1\.0\.tgz: npm's dry run did not name a package, a version and this tarball's shasum/u);
  never(registry, "read"); never(registry, "remove"); never(registry, "publish"); never(registry, "whoami");
  assert.equal(installed(registry, "good-neighbour/old"), digest("good-neighbour/old"), "the package after it was not touched");
});

test("refuses a missing --registry, no tarballs, and a missing npm, before asking npm or the registry anything", async () => {
  const registry = memoryRegistry();
  const saved = { log: console.log, error: console.error }; console.log = () => {}; console.error = () => {};
  const refusals = [];
  try {
    for (const argv of [[], ["--registry", address], ["--registry", address, "--npm", "/nonexistent/npm-cli.js", tgz("first-a/one")]]) {
      try { await main({ registry, run: npmStandIn(registry), argv }); refusals.push("did not refuse"); }
      catch (error) { refusals.push(error.message); }
    }
  } finally { console.log = saved.log; console.error = saved.error; }
  assert.match(refusals[0], /--registry is required/u);
  assert.match(refusals[1], /at least one tarball is required/u);
  assert.match(refusals[2], /--npm <npm-cli-js> or the npm lifecycle variable npm_execpath/u);
  assert.deepEqual(registry.calls, [], "npm and the registry were asked nothing");
});

test("a registry that does not answer is stopped at with the connection's own reason, in the line of the package asked for", async () => {
  // The one registry that speaks HTTP, as the bundle job's plan meets it. Node's fetch rejects a failed call with
  // the bare `fetch failed` and keeps the reason in `cause`; a stop that printed only that named neither the
  // package, the registry nor why. Port 1: Node's fetch refuses it before connecting (a bad port under the Fetch
  // spec), and a connection that was refused would say ECONNREFUSED; either is the connection's own word.
  const unreachable = httpRegistry(address.replace(/\/+$/u, ""));
  await assert.rejects(unreachable.read(`${scope}/unreachable`, version),
    /@anywhere-x\/unreachable: the registry at http:\/\/127\.0\.0\.1:1 did not answer \((?:ECONNREFUSED|bad port)\)/u);
  await assert.rejects(unreachable.remove(`${scope}/unreachable`, "1-1"),
    /@anywhere-x\/unreachable: the registry at http:\/\/127\.0\.0\.1:1 did not answer \((?:ECONNREFUSED|bad port)\)/u,
    "a removal that cannot be made is said the same way");
});

test("run as a program, it reports a failure the way the shell sees it: one tagged line, the usage, exit 1", async () => {
  // The entry point is the part the in-process tests do not reach. This child needs no network and no npm.
  const child = spawnSync(process.execPath, [script], { encoding: "utf8", cwd: root, env: { HOME: root, PATH: process.env.PATH, TMPDIR: root } });
  assert.equal(child.status, 1);
  assert.match(child.stderr, /^\[publish-packages\] --registry is required\n/u);
  assert.match(child.stderr, /Usage: node scripts\/publish-packages\.mjs --registry <url>/u);
});

test("run as a program from a path with a space in it, the entry point still runs: it refuses, and never exits 0 in silence", () => {
  // The entry test decides whether this module is the program by comparing it with the entry path.
  // Read from `import.meta.url` as a `.pathname`, that path keeps a space percent-encoded (`%20`)
  // and on Windows carries a leading `/C:`, so the comparison never matches there and the module
  // is imported, prints nothing, and exits 0 — a publish that was never attempted reads as a
  // success. The directory name has a space; the script imports nothing of its own, so a copy is
  // the whole program. This child needs no network and no npm.
  const spaced = mkdtempSync(join(tmpdir(), "sp ace-"));
  const copied = join(spaced, "publish-packages.mjs");
  copyFileSync(script, copied);
  assert.match(copied, / /u, "the fixture must be in a path with a space, or this test proves nothing");
  const env = { HOME: root, PATH: process.env.PATH, TMPDIR: root };
  try {
    const bare = spawnSync(process.execPath, [copied], { encoding: "utf8", cwd: root, env });
    assert.equal(bare.status, 1, `no arguments must be a refusal, not silence (stdout ${JSON.stringify(bare.stdout)}, stderr ${JSON.stringify(bare.stderr)})`);
    assert.match(bare.stderr, /^\[publish-packages\] --registry is required\n/u);
    assert.match(bare.stderr, /Usage: node scripts\/publish-packages\.mjs --registry <url>/u);
    assert.equal(bare.stdout, "", "a refusal prints nothing to stdout");

    // With arguments that reach main(), a tarball that is not there is still a stop. What is
    // asserted is that the run is not a silent success; which check refuses first is main()'s
    // own order and is not this test's to pin.
    const missing = join(spaced, "not-there-0.1.0.tgz");
    assert.equal(missing.includes(" "), true);
    const planned = spawnSync(process.execPath,
      [copied, "--registry", address, "--npm", npmCli(), "--plan", missing], { encoding: "utf8", cwd: root, env });
    assert.notEqual(planned.status, 0, `--plan over a missing tarball must not exit 0 (stdout ${JSON.stringify(planned.stdout)})`);
    assert.match(planned.stderr, /^\[publish-packages\] /u, "the stop is the program's own tagged line, so main() ran");
    assert.match(planned.stderr, /Usage: node scripts\/publish-packages\.mjs --registry <url>/u);
    assert.equal(planned.stdout, "", "nothing was planned or published");
  } finally {
    rmSync(spaced, { recursive: true, force: true });
  }
});

test("a tarball named by a relative path whose first segment looks like a GitHub shorthand is planned", async () => {
  // The workflow lays the nineteen tarballs out in `packages/` and names them `packages/<tarball>`. npm
  // reads such a path as the shorthand `owner/repo` and asks git about `ssh://git@github.com/packages/
  // <tarball>.git`: the first release of v0.3.0 stopped there, on a runner with no SSH key. The script
  // hands npm an absolute path instead, whatever it was given, so npm sees a file and nothing else.
  // `root` is under the system's temporary directory, which on macOS is reached through a symbolic
  // link (`/var` -> `/private/var`); the tarball is named from its real directory, so the path the
  // script resolves is the very path the stand-in knows the tarball by.
  const key = "identical/same";
  const packed = tarballs.get(key);
  const fact = { ...packed, file: realpathSync(packed.file) };
  const relative = join(basename(dirname(fact.file)), basename(fact.file));
  const registry = memoryRegistry({ identity: undefined });
  registry.documents.set(fact.name, { name: fact.name, _rev: "2-x", versions: { [version]: { dist: { shasum: fact.shasum } } } });
  tarballs.set(key, fact);
  const cwd = process.cwd();
  process.chdir(dirname(dirname(fact.file)));
  try {
    const { status, stdout } = await publish(registry, [], "--plan", relative);
    assert.equal(status, 0, `--plan refused the relative path:\n${stdout}`);
    assert.deepEqual(callsStarting(registry, "dry-run"), [`dry-run ${fact.name}`],
      "the stand-in recognises a tarball only by the absolute path it was packed at, so a relative path handed on to npm unchanged is refused");
    assert.match(stdout, /already there, identical/u);
  } finally {
    process.chdir(cwd);
    tarballs.set(key, packed);
  }
});

test("--tag publishes every tarball under that dist-tag, and latest is not touched", async () => {
  const registry = memoryRegistry();
  const result = await publish(registry, ["first-a/one", "first-b/two"], "--tag", "candidate");
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(callsStarting(registry, "publish"), [`publish ${scope}/first-a as candidate`, `publish ${scope}/first-b as candidate`]);
  assert.equal(installed(registry, "first-a/one"), digest("first-a/one"));
  assert.deepEqual(registry.documents.get(`${scope}/first-a`).tags, { candidate: version }, "the version is a candidate and nothing else");
  // --tag and --promote are two halves of one release and never one run.
  assert.match(await stopped(registry, ["first-a/one"], "--tag", "candidate", "--promote", "latest"),
    /--tag publishes under a dist-tag and --promote moves one; a run does one or the other/u);
});

test("--promote moves the dist-tag to each tarball's version, one at a time, each read back", async () => {
  const registry = memoryRegistry();
  await publish(registry, ["first-a/one", "first-b/two"], "--tag", "candidate");
  registry.calls.length = 0;
  const result = await publish(registry, ["first-a/one", "first-b/two"], "--promote", "latest");
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, new RegExp(`${scope}/first-a@${version}\\s+shasum ${digest("first-a/one").slice(0, 12)}\\s+latest to be moved here`, "u"));
  assert.match(result.stdout, new RegExp(`1/2 ${scope}/first-a\\s+latest -> ${version}\\s+read back`, "u"));
  assert.match(result.stdout, new RegExp(`2/2 ${scope}/first-b\\s+latest -> ${version}\\s+read back`, "u"));
  assert.deepEqual(registry.documents.get(`${scope}/first-a`).tags, { candidate: version, latest: version }, "the candidate tag stays");
  // The order: every dry run and every read first, then per package a dist-tag and a read. Nothing is
  // published, removed, or asked of an identity.
  assert.deepEqual(registry.calls, [
    `dry-run ${scope}/first-a`, `dry-run ${scope}/first-b`, `read ${scope}/first-a`, `read ${scope}/first-b`,
    `dist-tag ${scope}/first-a latest`, `read ${scope}/first-a`, `dist-tag ${scope}/first-b latest`, `read ${scope}/first-b`,
  ]);
  // A package whose dist-tag is already at this version is left alone and said so.
  registry.calls.length = 0;
  const again = await publish(registry, ["first-a/one", "first-b/two"], "--promote", "latest");
  assert.equal(again.status, 0, again.stderr);
  assert.match(again.stdout, /Every package already carries latest\. Nothing was changed\./u);
  never(registry, "dist-tag");
});

test("--promote stops before the first move when a version is not on the registry with these bytes", async () => {
  // Nothing published yet: there is nothing a dist-tag could point at.
  const registry = memoryRegistry();
  const message = await stopped(registry, ["first-a/one", "first-b/two"], "--promote", "latest");
  assert.match(message, new RegExp(`${scope}/first-a@${version} is not on the registry with these bytes; nothing was promoted`, "u"));
  never(registry, "dist-tag");
  // The first is there and the second is not: still nothing moves, the first included.
  await publish(registry, ["first-a/one"], "--tag", "candidate");
  registry.calls.length = 0;
  assert.match(await stopped(registry, ["first-a/one", "first-b/two"], "--promote", "latest"), /first-b@0\.1\.0 is not on the registry with these bytes/u);
  never(registry, "dist-tag");
  // A version there with other bytes is not this tarball either.
  const other = memoryRegistry();
  other.documents.set(`${scope}/first-a`, { name: `${scope}/first-a`, _rev: "1-x", versions: { [version]: { dist: { shasum: "0".repeat(40) } } }, tags: {} });
  assert.match(await stopped(other, ["first-a/one"], "--promote", "latest"), /is not on the registry with these bytes/u);
  never(other, "dist-tag");
});

test("--promote --plan names what would move and moves nothing, and --replace is refused beside --promote", async () => {
  const registry = memoryRegistry();
  await publish(registry, ["first-a/one"], "--tag", "candidate");
  registry.calls.length = 0;
  const plan = await publish(registry, ["first-a/one"], "--promote", "latest", "--plan");
  assert.equal(plan.status, 0, plan.stderr);
  assert.match(plan.stdout, /latest to be moved here/u);
  assert.match(plan.stdout, /The plan is valid\. Nothing was changed\./u);
  never(registry, "dist-tag");
  assert.match(await stopped(registry, ["first-a/one"], "--promote", "latest", "--replace"),
    /--promote moves a dist-tag and never removes a version; --replace is refused beside it/u);
});

test("a dist-tag move that fails or does not read back stops the run at that package, naming it", async () => {
  const refusing = { on: true };
  const registry = memoryRegistry({ refuse: (method, name) => refusing.on && method === "dist-tag" && name === `${scope}/first-b` });
  await publish(registry, ["first-a/one", "first-b/two", "refused/old"], "--tag", "candidate");
  registry.calls.length = 0;
  const message = await stopped(registry, ["first-a/one", "first-b/two", "refused/old"], "--promote", "latest");
  assert.match(message, new RegExp(`2/3 ${scope}/first-b: latest was not moved to ${version}`, "u"));
  assert.match(message, /Packages before this one are done; this one and the rest are not\./u);
  assert.equal(registry.documents.get(`${scope}/first-a`).tags.latest, version, "the first was moved and read back before the stop");
  assert.equal(registry.documents.get(`${scope}/first-b`).tags.latest, undefined);
  assert.equal(registry.documents.get(`${scope}/refused`).tags.latest, undefined, "the third was never attempted");
  // Resumed: the first is already there and is left alone; the rest move.
  refusing.on = false;
  registry.calls.length = 0;
  const resumed = await publish(registry, ["first-a/one", "first-b/two", "refused/old"], "--promote", "latest");
  assert.equal(resumed.status, 0, resumed.stderr);
  assert.match(resumed.stdout, new RegExp(`${scope}/first-a@${version}\\s+shasum \\w+\\s+already latest`, "u"));
  assert.deepEqual(callsStarting(registry, "dist-tag"), [`dist-tag ${scope}/first-b latest`, `dist-tag ${scope}/refused latest`]);
  // The registry took the call and still did not move the tag: the read back is what says so.
  const stubborn = memoryRegistry({ afterDistTag: (name, document) => { if (name === `${scope}/first-b`) document.tags.latest = "0.0.1"; } });
  await publish(stubborn, ["first-a/one", "first-b/two"], "--tag", "candidate");
  assert.match(await stopped(stubborn, ["first-a/one", "first-b/two"], "--promote", "latest"),
    new RegExp(`2/2 ${scope}/first-b: latest was not moved to ${version}\\.\n  The registry's latest for it is 0\\.0\\.1\.`, "u"));
});

