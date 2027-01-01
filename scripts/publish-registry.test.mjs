import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { after, before, test } from "node:test";

// @scenario release-built-once@98fcc82e8bfe91fc
// @proves RT-12
//
// The publisher against a real npm and a registry of this test's own: the three registry calls the
// script makes and the publish npm makes are answered by a server here, in memory, speaking the
// registry's HTTP API the way npm expects it. Nothing reaches a public registry, and nothing stands
// in for npm: the tarballs npm packs are the tarballs npm publishes, the digest read back is the
// digest of the bytes the server received, and a release installed from this registry is installed
// by npm from what was published. The publish-packages tests hand main() a memory registry and an
// npm that answers from disk; this one closes the loop with npm itself.

const script = fileURLToPath(new URL("./publish-packages.mjs", import.meta.url));
const scope = "@anywhere-x";
const version = "0.1.0";
const sha1 = (bytes) => createHash("sha1").update(bytes).digest("hex");

/** A registry that keeps its documents in memory and speaks what `npm publish`, `npm dist-tag` and
 * `npm install` send and read: GET a document or a tarball, PUT a publish (the document with the
 * tarball under `_attachments`, and the dist-tag npm publishes under) or a dist-tag change (the whole
 * document back, by revision token), DELETE a document by revision token. `refuse(method, name)`
 * makes one call answer 403. */
async function startRegistry({ refuse = () => false } = {}) {
  const documents = new Map();
  const tarballs = new Map();
  const calls = [];
  let revision = 0;
  const json = (response, status, body) => {
    response.writeHead(status, { "content-type": "application/json" });
    response.end(JSON.stringify(body));
  };
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, "http://localhost");
    // `npm dist-tag add` reads `GET /-/package/<name>/dist-tags` and writes `PUT /-/package/<name>/dist-tags/<tag>`
    // with the version as the body.
    const tagsCall = url.pathname.match(/^\/-\/package\/([^/]+)\/dist-tags(?:\/([^/]+))?$/);
    if (tagsCall) {
      const name = decodeURIComponent(tagsCall[1]);
      calls.push(`${request.method} dist-tags ${name}${tagsCall[2] ? ` ${decodeURIComponent(tagsCall[2])}` : ""}`);
      const document = documents.get(name);
      if (!document) return json(response, 404, { error: "not found" });
      if (request.method === "GET") return json(response, 200, document["dist-tags"]);
      const chunks = [];
      for await (const chunk of request) chunks.push(chunk);
      const [tag, at] = [decodeURIComponent(tagsCall[2]), JSON.parse(Buffer.concat(chunks).toString("utf8"))];
      if (request.method !== "PUT" || !tag || !document.versions[at]) return json(response, 404, { error: "not found" });
      document["dist-tags"][tag] = at;
      document._rev = `${++revision}-${name.length}`;
      return json(response, 200, { ok: true });
    }
    const [, raw, rest] = url.pathname.match(/^\/([^/]+)(\/-\/.+|\/-rev\/.+)?$/) ?? [];
    const name = decodeURIComponent(raw);
    const tarball = rest?.startsWith("/-/") ? rest : undefined;
    calls.push(`${request.method} ${name}${tarball ?? ""}`);
    if (refuse(request.method, name)) {
      request.resume();
      return json(response, 403, { error: "Forbidden" });
    }
    if (request.method === "GET") {
      if (tarball) {
        const bytes = tarballs.get(`${name}${tarball}`);
        if (!bytes) return json(response, 404, { error: "not found" });
        response.writeHead(200, { "content-type": "application/octet-stream" });
        return response.end(bytes);
      }
      const document = documents.get(name);
      return document ? json(response, 200, document) : json(response, 404, { error: "not found" });
    }
    if (request.method === "DELETE") {
      const document = documents.get(name);
      if (!document || document._rev !== url.pathname.split("/-rev/")[1]) return json(response, 404, { error: "not found" });
      documents.delete(name);
      return json(response, 200, { ok: true });
    }
    if (request.method === "PUT") {
      const chunks = [];
      for await (const chunk of request) chunks.push(chunk);
      const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      const existing = documents.get(name) ?? { _id: name, name, versions: {}, "dist-tags": {} };
      // A dist-tag change sends the whole document back under its revision token; a stale token is refused.
      if (!body._attachments) {
        if (!documents.has(name) || body._rev !== existing._rev) return json(response, 409, { error: "revision mismatch" });
        existing["dist-tags"] = { ...body["dist-tags"] };
        existing._rev = `${++revision}-${name.length}`;
        documents.set(name, existing);
        return json(response, 200, { ok: true, id: name, rev: existing._rev });
      }
      // One publish carries one version, its tarball, and the dist-tag it goes under (`latest` unless
      // npm was given `--tag`).
      const [published] = Object.keys(body.versions);
      const [[filename, attachment]] = Object.entries(body._attachments);
      const bytes = Buffer.from(attachment.data, "base64");
      if (existing.versions[published]) {
        return json(response, 409, { error: existing.versions[published].dist.shasum === sha1(bytes)
          ? "cannot modify pre-existing version" : "cannot publish over previously published version" });
      }
      existing.versions[published] = { ...body.versions[published],
        dist: { ...body.versions[published].dist, shasum: sha1(bytes), tarball: `http://localhost/${name}/-/${filename}` } };
      existing["dist-tags"] = { ...existing["dist-tags"], ...(body["dist-tags"] ?? { latest: published }) };
      existing._rev = `${++revision}-${name.length}`;
      tarballs.set(`${name}/-/${filename}`, bytes);
      documents.set(name, existing);
      return json(response, 201, { ok: true, id: name, rev: existing._rev });
    }
    json(response, 405, { error: "method not allowed" });
  });
  await new Promise((done) => server.listen(0, "127.0.0.1", done));
  const address = `http://127.0.0.1:${server.address().port}`;
  // npm refuses to publish without a credential for the registry (ENEEDAUTH), as it refused v0.3.1's
  // unauthenticated run. A token for this registry alone, in the isolated home npm reads, is one; the
  // registry here does not look at it.
  writeFileSync(join(root, ".npmrc"), `//127.0.0.1:${server.address().port}/:_authToken=simulated-token\n`);
  const held = (entry) => documents.get(entry.name)?.versions[entry.version]?.dist.shasum;
  const tags = (name) => documents.get(name)?.["dist-tags"];
  const published = () => [...tarballs.keys()];
  return { address, documents, calls, held, tags, published,
    // The publisher's own reads keep a connection open; closing it here is what lets `close` return at once.
    close: () => new Promise((done) => { server.close(done); server.closeIdleConnections(); }) };
}

let root;
let npm;
let installs = 0;
const env = () => ({ HOME: root, USERPROFILE: root, PATH: process.env.PATH, TMPDIR: root, TEMP: root, TMP: root, LANG: "C.UTF-8", CI: "true",
  npm_config_cache: join(root, "npm-cache"), npm_config_update_notifier: "false", NO_COLOR: "1", NO_PROXY: "127.0.0.1,localhost,::1" });

/** What npm prints, collected from a child that talks to the registry in this process. */
function collect(child) {
  return new Promise((done, fail) => {
    const output = { stdout: "", stderr: "" };
    for (const stream of [child.stdout, child.stderr]) {
      stream.setEncoding("utf8").on("data", (chunk) => { output[stream === child.stdout ? "stdout" : "stderr"] += chunk; });
    }
    child.on("error", fail);
    child.on("close", (status) => done({ status, ...output }));
  });
}

/** A tarball npm packs of a one-file package whose content carries `mark`, in its own directory. */
function pack(name, mark, at = version) {
  const directory = join(root, "pack", name, mark);
  mkdirSync(directory, { recursive: true });
  writeFileSync(join(directory, "package.json"), `${JSON.stringify({ name: `${scope}/${name}`, version: at }, null, 2)}\n`);
  writeFileSync(join(directory, "index.js"), `module.exports = ${JSON.stringify(mark)};\n`);
  const destination = join(root, "tarballs", name, mark);
  mkdirSync(destination, { recursive: true });
  const packed = spawnSync(process.execPath, [npm, "pack", "--ignore-scripts", "--json", `--pack-destination=${destination}`],
    { cwd: directory, encoding: "utf8", env: env() });
  assert.equal(packed.status, 0, `npm pack failed: ${packed.stderr}`);
  const [fact] = JSON.parse(packed.stdout);
  return { file: join(destination, fact.filename), name: fact.name, version: at, shasum: fact.shasum, mark };
}

/** The real script, run as the program the workflow runs, against the given registry. Async on purpose:
 * the registry is a server in this process, and a synchronous spawn would wait on a child that is waiting
 * on this process to answer it. */
function publish(address, tarballs, ...flags) {
  return collect(spawn(process.execPath, [script, "--registry", address, "--npm", npm, ...flags, ...tarballs.map((entry) => entry.file)],
    { cwd: root, env: env() }));
}

/** `npm install <spec>` from the registry into a fresh project of its own, the way a host installs a release. */
async function install(spec, address, name) {
  const dir = join(root, "install", String(++installs));
  mkdirSync(dir, { recursive: true });
  writeFileSync(join(dir, "package.json"), `${JSON.stringify({ name: "install-probe", version: "0.0.0", private: true }, null, 2)}\n`);
  const result = await collect(spawn(process.execPath, [npm, "install", "--registry", address, "--no-audit", "--no-fund", "--ignore-scripts",
    "--loglevel=error", "--fetch-retries=0", spec], { cwd: dir, env: env() }));
  return { ...result, dir, installed: join(dir, "node_modules", scope, name) };
}
const puts = (reg) => reg.calls.filter((call) => call.startsWith("PUT "));

before(() => {
  // Provided by the npm lifecycle (`npm test`). A missing npm is a failure, never a skip.
  assert.ok(process.env.npm_execpath, "run through npm so npm_execpath points at the npm CLI");
  npm = process.env.npm_execpath;
  root = mkdtempSync(join(tmpdir(), "publish-registry-"));
  mkdirSync(join(root, "npm-cache"));
});
after(() => rmSync(root, { recursive: true, force: true }));

test("npm publishes the tarballs to a registry, the script reads each digest back, and a second run finds nothing to do", async (t) => {
  const reg = await startRegistry();
  t.after(() => reg.close());
  const first = pack("simulated-first", "one");
  const second = pack("simulated-second", "two");
  const result = await publish(reg.address, [first, second]);
  assert.equal(result.status, 0, result.stdout + result.stderr);
  assert.match(result.stdout, new RegExp(`1/2 ${scope}/simulated-first\\s+published\\s+shasum read back ${first.shasum.slice(0, 12)}`, "u"));
  assert.match(result.stdout, new RegExp(`2/2 ${scope}/simulated-second\\s+published\\s+shasum read back ${second.shasum.slice(0, 12)}`, "u"));
  // What the registry holds is the tarball's own digest: npm's shasum of the file it packed.
  assert.equal(reg.held(first), first.shasum);
  assert.equal(reg.held(second), second.shasum);
  assert.deepEqual(puts(reg), [`PUT ${scope}/simulated-first`, `PUT ${scope}/simulated-second`]);
  // The same tarballs again: each is already there byte for byte, and latest names it, and the run says so and
  // writes nothing.
  reg.calls.length = 0;
  const again = await publish(reg.address, [first, second]);
  assert.equal(again.status, 0, again.stdout + again.stderr);
  assert.match(again.stdout, /already there, identical/u);
  assert.match(again.stdout, /Every package is already there with these bytes\. Nothing was changed\./u);
  assert.deepEqual(puts(reg), []);
});

test("a run that stopped at one package is resumed by the next: what is there is left alone and the rest is published", async (t) => {
  // The v0.3.1 shape: the registry refuses the second of three names, the run stops there with the
  // third never attempted; the next run publishes on from where it stopped, without --replace.
  const refusing = { on: true };
  const reg = await startRegistry({ refuse: (method, name) => refusing.on && method === "PUT" && name === `${scope}/simulated-resumed-second` });
  t.after(() => reg.close());
  const a = pack("simulated-resumed-first", "a");
  const b = pack("simulated-resumed-second", "b");
  const c = pack("simulated-resumed-third", "c");
  const stopped = await publish(reg.address, [a, b, c]);
  assert.notEqual(stopped.status, 0, stopped.stdout);
  assert.match(stopped.stderr, new RegExp(`2/3 ${scope}/simulated-resumed-second: npm did not publish it`, "u"));
  assert.match(stopped.stderr, /Packages before this one are done; this one and the rest are not\./u);
  assert.equal(reg.held(a), a.shasum, "the first was published and read back before the stop");
  assert.equal(reg.held(b), undefined);
  assert.equal(reg.held(c), undefined, "the third was never attempted");
  refusing.on = false;
  const resumed = await publish(reg.address, [a, b, c]);
  assert.equal(resumed.status, 0, resumed.stdout + resumed.stderr);
  assert.match(resumed.stdout, new RegExp(`${scope}/simulated-resumed-first@${version}\\s+\\d+ files\\s+shasum ${a.shasum.slice(0, 12)}\\s+already there, identical`, "u"));
  assert.equal(reg.held(b), b.shasum);
  assert.equal(reg.held(c), c.shasum);
});

test("--plan reads the registry and names what a run would do, and publishes nothing", async (t) => {
  const reg = await startRegistry();
  t.after(() => reg.close());
  const there = pack("simulated-planned-there", "one");
  const missing = pack("simulated-planned-missing", "one");
  assert.equal((await publish(reg.address, [there])).status, 0);
  reg.calls.length = 0;
  const plan = await publish(reg.address, [there, missing], "--plan");
  assert.equal(plan.status, 0, plan.stdout + plan.stderr);
  assert.match(plan.stdout, new RegExp(`${scope}/simulated-planned-there@${version}\\s+\\d+ files\\s+shasum ${there.shasum.slice(0, 12)}\\s+already there, identical`, "u"));
  assert.match(plan.stdout, new RegExp(`${scope}/simulated-planned-missing@${version}\\s+\\d+ files\\s+shasum ${missing.shasum.slice(0, 12)}\\s+not on the registry yet`, "u"));
  assert.match(plan.stdout, /The plan is valid\. Nothing was changed\./u);
  assert.equal(reg.held(missing), undefined, "a plan publishes nothing");
  assert.deepEqual(puts(reg), []);
});

test("a semver prerelease can be planned and published as candidate without changing latest", async (t) => {
  const reg = await startRegistry();
  t.after(() => reg.close());
  const previous = pack("simulated-rc", "stable", "0.3.2");
  const rc = pack("simulated-rc", "candidate", "0.3.3-rc.0");
  assert.equal((await publish(reg.address, [previous])).status, 0);
  const plan = await publish(reg.address, [rc], "--plan");
  assert.equal(plan.status, 0, plan.stdout + plan.stderr);
  assert.equal(reg.held(rc), undefined);
  const published = await publish(reg.address, [rc], "--tag", "candidate");
  assert.equal(published.status, 0, published.stdout + published.stderr);
  assert.deepEqual(reg.tags(rc.name), { latest: previous.version, candidate: rc.version });
});

test("a candidate release: --tag puts the version under that dist-tag, the exact version installs while a plain install still gets the previous release, then --promote makes it latest, and a plain publish after it changes nothing", async (t) => {
  const reg = await startRegistry();
  t.after(() => reg.close());
  const name = "simulated-candidate";
  // The registry holds the previous release as latest, as it does on the day of a real one.
  const previous = pack(name, "previous", "0.0.9");
  assert.equal((await publish(reg.address, [previous])).status, 0);
  const first = pack(name, "one");
  const contentOf = (mark) => `module.exports = ${JSON.stringify(mark)};\n`;
  const installedContent = (result) => readFileSync(join(result.installed, "index.js"), "utf8");
  const published = await publish(reg.address, [first], "--tag", "candidate");
  assert.equal(published.status, 0, published.stdout + published.stderr);
  assert.match(published.stdout, new RegExp(`1/1 ${scope}/${name}\\s+published\\s+shasum read back ${first.shasum.slice(0, 12)}`, "u"));
  assert.deepEqual(reg.tags(first.name), { latest: previous.version, candidate: version }, "the new version is a candidate; latest is still the previous release");
  // The same tarball under the same tag again: the same bytes, with latest elsewhere. Under --tag nothing moves,
  // so it is "identical" and no more; said in that word, and nothing is sent.
  reg.calls.length = 0;
  const same = await publish(reg.address, [first], "--tag", "candidate");
  assert.equal(same.status, 0, same.stdout + same.stderr);
  assert.match(same.stdout, new RegExp(`${first.name}@${version}\\s+\\d+ files\\s+shasum ${first.shasum.slice(0, 12)}\\s+already there, identical`, "u"));
  assert.match(same.stdout, /Every package is already there with these bytes\. Nothing was changed\./u);
  assert.deepEqual(puts(reg), []);
  // Installed by its exact version, the candidate is the package npm packed.
  const exact = await install(`${first.name}@${version}`, reg.address, name);
  assert.equal(exact.status, 0, exact.stderr);
  assert.equal(installedContent(exact), contentOf(first.mark));
  // A plain `npm install` asks for latest and gets the previous release, not the candidate.
  const plain = await install(first.name, reg.address, name);
  assert.equal(plain.status, 0, plain.stderr);
  assert.equal(installedContent(plain), contentOf(previous.mark), "a plain install still gets the previous release");
  // Promote: the dist-tag moves and reads back, nothing is published again, and the same plain install works.
  reg.calls.length = 0;
  const promoted = await publish(reg.address, [first], "--promote", "latest");
  assert.equal(promoted.status, 0, promoted.stdout + promoted.stderr);
  assert.match(promoted.stdout, new RegExp(`1/1 ${first.name}\\s+latest -> ${version}\\s+read back`, "u"));
  assert.deepEqual(reg.tags(first.name), { latest: version, candidate: version }, "the candidate tag stays");
  assert.equal(reg.published().length, 2, "promoting published nothing: the previous release and the candidate are all there is");
  const now = await install(first.name, reg.address, name);
  assert.equal(now.status, 0, now.stderr);
  assert.equal(installedContent(now), contentOf(first.mark), "the same plain install now gets the promoted release");
  // Again: every package already carries latest, and the registry is asked for nothing.
  reg.calls.length = 0;
  const again = await publish(reg.address, [first], "--promote", "latest");
  assert.equal(again.status, 0, again.stdout + again.stderr);
  assert.match(again.stdout, /Every package already carries latest\. Nothing was changed\./u);
  assert.deepEqual(puts(reg), []);
  // The tag run after the promote, in one package: a third tarball of the same version with other content, and
  // latest already naming that version. It is released, so a plain publish leaves it alone and succeeds: the
  // line says the registry holds other bytes than this tarball's, the registry still holds the promoted tarball,
  // and no publish was sent.
  const third = pack(name, "three");
  assert.notEqual(third.shasum, first.shasum, "the third tarball is other bytes, or this proves nothing");
  reg.calls.length = 0;
  const over = await publish(reg.address, [third]);
  assert.equal(over.status, 0, over.stdout + over.stderr);
  assert.match(over.stdout, new RegExp(`${scope}/${name}@${version}\\s+\\d+ files\\s+shasum ${third.shasum.slice(0, 12)}\\s+already latest, left alone; the registry holds other bytes \\(shasum ${first.shasum.slice(0, 12)}\\)`, "u"));
  assert.match(over.stdout, /Every package is already latest\. Nothing was changed\./u);
  assert.doesNotMatch(over.stdout, /already there with these bytes|identical/u, "the registry does not hold these bytes, and the run does not say it does");
  assert.equal(reg.held(first), first.shasum, "the promoted tarball is still what the registry holds");
  assert.equal(reg.published().length, 2, "nothing was replaced: no tarball arrived");
  assert.deepEqual(puts(reg), [], "nothing was sent, with or without attachments");
});

test("a plain publish after a candidate moves latest itself: the same tarball, one dist-tag change and no publish, so the promote after it has nothing to do", async (t) => {
  // A promote that stopped midway leaves the version on the registry with these bytes and `latest` still on
  // the old one. A run that only said "identical" and exited 0 was green while `npm install <name>` still got
  // the old version; the run that follows moves `latest` itself, publishes nothing over what is there, and is
  // read back from the registry's own document.
  const reg = await startRegistry();
  t.after(() => reg.close());
  const name = "simulated-half-promoted";
  const previous = pack(name, "previous", "0.0.9");
  const first = pack(name, "one");
  assert.equal((await publish(reg.address, [previous])).status, 0);
  assert.equal((await publish(reg.address, [first], "--tag", "candidate")).status, 0);
  assert.deepEqual(reg.tags(first.name), { latest: previous.version, candidate: version }, "the promote's starting point");
  reg.calls.length = 0;
  const moved = await publish(reg.address, [first]);
  assert.equal(moved.status, 0, moved.stdout + moved.stderr);
  assert.match(moved.stdout, new RegExp(`${first.name}@${version}\\s+\\d+ files\\s+shasum ${first.shasum.slice(0, 12)}\\s+already there, identical; latest moved here`, "u"));
  assert.match(moved.stdout, new RegExp(`1/1 ${first.name}\\s+latest moved, read back`, "u"));
  assert.deepEqual(reg.tags(first.name), { latest: version, candidate: version }, "latest names the version now; the candidate tag stays");
  assert.equal(reg.held(first), first.shasum, "the same tarball is still what the registry holds");
  assert.equal(reg.published().length, 2, "no tarball arrived");
  assert.deepEqual(puts(reg), [`PUT dist-tags ${first.name} latest`], "one dist-tag change and no publish: nothing with attachments was sent");
  // The promote that was to do it finds nothing left to move, and a plain install gets the release.
  reg.calls.length = 0;
  const promoted = await publish(reg.address, [first], "--promote", "latest");
  assert.equal(promoted.status, 0, promoted.stdout + promoted.stderr);
  assert.match(promoted.stdout, /Every package already carries latest\. Nothing was changed\./u);
  assert.deepEqual(puts(reg), []);
  const plain = await install(first.name, reg.address, name);
  assert.equal(plain.status, 0, plain.stderr);
  assert.equal(readFileSync(join(plain.installed, "index.js"), "utf8"), `module.exports = ${JSON.stringify(first.mark)};\n`,
    "a plain install now gets the release, which is what the move was for");
});
