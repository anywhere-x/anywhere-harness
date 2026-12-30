import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { after, before, test } from "node:test";

// @scenario release-built-once@8b34345dbe0d0c61
// @proves RT-12
//
// The publisher against a real npm and a registry of this test's own: the three registry calls the
// script makes and the publish npm makes are answered by a server here, in memory, speaking the
// registry's HTTP API the way npm expects it. Nothing reaches a public registry, and nothing stands
// in for npm: the tarballs npm packs are the tarballs npm publishes, and the digest read back is the
// digest of the bytes the server received. The publish-packages tests hand main() a memory registry
// and an npm that answers from disk; this one closes the loop with npm itself.

const script = fileURLToPath(new URL("./publish-packages.mjs", import.meta.url));
const scope = "@anywhere-x";
const version = "0.1.0";
const sha1 = (bytes) => createHash("sha1").update(bytes).digest("hex");

/** A registry that keeps its documents in memory and speaks what `npm publish` sends and what the
 * script reads: GET a document, PUT a publish (the document with the tarball under `_attachments`),
 * DELETE a document by revision token. `refuse(method, name)` makes one call answer 403. */
async function startRegistry({ refuse = () => false } = {}) {
  const documents = new Map();
  const calls = [];
  let revision = 0;
  const json = (response, status, body) => {
    response.writeHead(status, { "content-type": "application/json" });
    response.end(JSON.stringify(body));
  };
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, "http://localhost");
    const name = decodeURIComponent(url.pathname.replace(/^\//u, "").replace(/\/-rev\/.*$/u, ""));
    calls.push(`${request.method} ${name}`);
    if (refuse(request.method, name)) {
      request.resume();
      return json(response, 403, { error: "Forbidden" });
    }
    if (request.method === "GET") {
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
      // One publish carries one version and its tarball.
      const [published] = Object.keys(body.versions);
      const [[filename, attachment]] = Object.entries(body._attachments);
      const tarball = Buffer.from(attachment.data, "base64");
      if (existing.versions[published]) {
        return json(response, 409, { error: existing.versions[published].dist.shasum === sha1(tarball)
          ? "cannot modify pre-existing version" : "cannot publish over previously published version" });
      }
      existing.versions[published] = { ...body.versions[published],
        dist: { ...body.versions[published].dist, shasum: sha1(tarball), tarball: `http://localhost/${name}/-/${filename}` } };
      existing["dist-tags"].latest = published;
      existing._rev = `${++revision}-${name.length}`;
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
  const held = (entry) => documents.get(entry.name)?.versions[version]?.dist.shasum;
  return { address, documents, calls, held,
    // The publisher's own reads keep a connection open; closing it here is what lets `close` return at once.
    close: () => new Promise((done) => { server.close(done); server.closeIdleConnections(); }) };
}

let root;
let npm;
const env = () => ({ HOME: root, USERPROFILE: root, PATH: process.env.PATH, TMPDIR: root, TEMP: root, TMP: root, LANG: "C.UTF-8", CI: "true",
  npm_config_cache: join(root, "npm-cache"), npm_config_update_notifier: "false", NO_COLOR: "1", NO_PROXY: "127.0.0.1,localhost,::1" });

/** A tarball npm packs of a one-file package whose content carries `mark`, in its own directory. */
function pack(name, mark) {
  const directory = join(root, "pack", name, mark);
  mkdirSync(directory, { recursive: true });
  writeFileSync(join(directory, "package.json"), `${JSON.stringify({ name: `${scope}/${name}`, version }, null, 2)}\n`);
  writeFileSync(join(directory, "index.js"), `module.exports = ${JSON.stringify(mark)};\n`);
  const destination = join(root, "tarballs", name, mark);
  mkdirSync(destination, { recursive: true });
  const packed = spawnSync(process.execPath, [npm, "pack", "--ignore-scripts", "--json", `--pack-destination=${destination}`],
    { cwd: directory, encoding: "utf8", env: env() });
  assert.equal(packed.status, 0, `npm pack failed: ${packed.stderr}`);
  const [fact] = JSON.parse(packed.stdout);
  return { file: join(destination, fact.filename), name: fact.name, shasum: fact.shasum };
}

/** The real script, run as the program the workflow runs, against the given registry. Async on purpose:
 * the registry is a server in this process, and a synchronous spawn would wait on a child that is waiting
 * on this process to answer it. */
function publish(address, tarballs, ...flags) {
  return new Promise((done, fail) => {
    const child = spawn(process.execPath, [script, "--registry", address, "--npm", npm, ...flags, ...tarballs.map((entry) => entry.file)],
      { cwd: root, env: env() });
    const output = { stdout: "", stderr: "" };
    for (const stream of [child.stdout, child.stderr]) {
      stream.setEncoding("utf8").on("data", (chunk) => { output[stream === child.stdout ? "stdout" : "stderr"] += chunk; });
    }
    child.on("error", fail);
    child.on("close", (status) => done({ status, ...output }));
  });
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
  // The same tarballs again: each is already there byte for byte, and the run says so and writes nothing.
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
