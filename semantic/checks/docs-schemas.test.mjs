import assert from "node:assert/strict";
import { copyFileSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { basename, dirname, join, resolve } from "node:path";
import { tmpdir } from "node:os";
import { test } from "node:test";
import check, { DOCS_ONLY, PAIRS, SPEC_ONLY } from "./docs-schemas.mjs";
/* The gate reads every file through the harness `read`, which folds CRLF to LF. The test reads the same files the
 * same way, so a case built on a "\n" literal finds its text on a CRLF checkout exactly as it does here. */
import { read as readNormalized } from "../../.agents/skills/develop-harness/scripts/lib.mjs";

const root = resolve(import.meta.dirname, "../..");
const sem = join(root, "semantic");
const DOCS = "docs/integration/references/schemas/";
const SPEC = "semantic/specs/05-sdk/contracts/next-design-schemas/sessions/";
const TOP = "semantic/specs/05-sdk/contracts/";

/* Run the gate over the real tree with one file's content replaced by `change`. */
function failures(path, change) {
  const errors = [];
  check({
    root,
    sem,
    read(file) {
      const source = readNormalized(file);
      return file === join(root, path ?? ".") ? change(source) : source;
    },
    fail(id, message) { errors.push({ id, message }); },
  });
  return errors;
}

/* Rewrite a JSON file through a function on the parsed object. */
const edit = (change) => (source) => JSON.stringify(change(JSON.parse(source)), null, 2) + "\n";

test("the published handbook schemas match the specification they are copied from", () => {
  assert.deepEqual(failures(), []);
});

test("a copy missing a property the specification declares is blocked", () => {
  const actual = failures(DOCS + "agent-stream.schema.json", edit((schema) => {
    delete schema.$defs.committedSubagent.properties.agent_name;
    return schema;
  }));
  // Exactly two findings: the structural one asked for, and the text one — `edit` re-serialises the whole copy.
  assert.equal(actual.length, 2);
  assert.ok(actual.every((e) => e.id === "接入手册 Schema"));
  const structural = actual.filter((e) => /不一致（已忽略 \$ref 路径前缀）/.test(e.message));
  assert.equal(structural.length, 1);
  assert.match(structural[0].message, /agent-stream\.schema\.json 与规范 .*\$\/\$defs\/committedSubagent\/properties\/agent_name: 副本缺少规范里的这个键/);
  assert.equal(actual.filter((e) => /文本不同（已忽略 \$ref 路径前缀）/.test(e.message)).length, 1);
});

test("a copy whose prose differs from the specification is blocked", () => {
  const actual = failures(DOCS + "create.schema.json", edit((schema) => {
    schema.$defs.backgroundMessages.description = "an older sentence";
    return schema;
  }));
  assert.equal(actual.length, 2);
  const structural = actual.filter((e) => /不一致（已忽略 \$ref 路径前缀）/.test(e.message));
  assert.equal(structural.length, 1);
  assert.match(structural[0].message, /\$\/\$defs\/backgroundMessages\/description: 规范 .*，副本 "an older sentence"/);
});

test("a $ref that only differs by directory prefix is accepted, one naming another file is not", () => {
  const docs = JSON.parse(readNormalized(join(root, DOCS, "mcp.schema.json")));
  assert.equal(docs.properties.tools.items.$ref, "tool-input.schema.json#/$defs/toolDefinition");
  assert.deepEqual(failures(), []);
  const actual = failures(DOCS + "mcp.schema.json", edit((schema) => {
    schema.properties.tools.items.$ref = "state.schema.json#/$defs/projection";
    return schema;
  }));
  assert.equal(actual.length, 2);
  const structural = actual.filter((e) => /不一致（已忽略 \$ref 路径前缀）/.test(e.message));
  assert.equal(structural.length, 1);
  assert.match(structural[0].message, /\$\/properties\/tools\/items\/\$ref: 规范 "tool-input\.schema\.json#\/\$defs\/toolDefinition"，副本 "state\.schema\.json#\/\$defs\/projection"/);
});

/* Text, not just structure. The copy is synchronised by hand, and JSON.parse forgives a stray comma, a reordered
 * key and a re-indent; none of those changes what the file means, so the structural comparison above lets each
 * through. These cases pin the text assertion: it normalises only the $ref path prefix and then wants the two
 * files to be the same bytes. */
test("a copy that parses the same but is not the same text is blocked, naming the first differing line", () => {
  // The comma after "remaining_s" moved onto a line of its own — the shape a hand sync once left in the copy.
  // JSON.parse accepts it: it is the same object, one line longer.
  const moved = failures(DOCS + "observation.schema.json", (source) => source.replace('                },\n                "percent": {\n', '                }\n ,\n                "percent": {\n'));
  assert.equal(moved.length, 1);
  assert.equal(moved[0].id, "接入手册 Schema");
  const source = readNormalized(join(root, DOCS + "observation.schema.json"));
  const line = source.split('                },\n                "percent": {\n')[0].split("\n").length;
  assert.match(moved[0].message, new RegExp(String.raw`observation\.schema\.json 与规范 .*文本不同（已忽略 \$ref 路径前缀）：规范第 ${line} 行 "                },"，副本第 ${line} 行 "                }"（规范共 \d+ 行，副本共 \d+ 行）`));
  // The structural comparison is silent: the copy still parses to exactly the specification's object.
  assert.doesNotMatch(moved[0].message, /不一致（已忽略 \$ref 路径前缀）/);
  assert.doesNotMatch(moved[0].message, /不是合法 JSON/);
});

test("re-indenting a copy, or reordering its keys, is blocked although both parse to the specification", () => {
  // Re-indent: same object, different bytes (this is the shape the submit copy was once left in).
  const reindented = failures(DOCS + "submit.schema.json", (source) => JSON.stringify(JSON.parse(source), null, 4) + "\n");
  assert.equal(reindented.length, 1);
  assert.match(reindented[0].message, /submit\.schema\.json 与规范 .*文本不同/);
  // Reorder two sibling keys: same object, different bytes.
  const reordered = failures(DOCS + "create.schema.json", (source) => {
    const schema = JSON.parse(source);
    const { $schema, ...rest } = schema;
    return JSON.stringify({ ...rest, $schema }, null, 2) + "\n";
  });
  assert.equal(reordered.length, 1);
  assert.match(reordered[0].message, /create\.schema\.json 与规范 .*文本不同/);
});

test("the text assertion ignores only the $ref path prefix, nothing else in the file", () => {
  // The real copies differ from the specification by a path prefix inside $ref and by nothing else.
  for (const [name, source] of PAIRS) {
    const docs = readNormalized(join(root, DOCS, name));
    const spec = readNormalized(join(root, source));
    const prefix = /("\$ref"\s*:\s*")([^"]*)(")/g;
    const norm = (text) => text.replace(prefix, (whole, open, value, close) => {
      const [file, ...rest] = value.split("#");
      return open + (file ? basename(file) : "") + (rest.length ? "#" + rest.join("#") : "") + close;
    });
    assert.equal(norm(docs), norm(spec), `${name}: differs from ${source} by more than the $ref path prefix`);
  }
  // And a $ref that really names another file is still the structural check's finding, not a text one.
  assert.deepEqual(failures(), []);
});

/* A throwaway tree per case: the gate reads only root/ + sem/, so the registry branches can be exercised
 * without touching the repository. */
function fixture(setup) {
  const dir = mkdtempSync(join(tmpdir(), "docs-schemas-"));
  try {
    const docs = join(dir, "docs/integration/references/schemas");
    const specs = join(dir, "semantic/specs/05-sdk/contracts");
    mkdirSync(docs, { recursive: true });
    mkdirSync(specs, { recursive: true });
    const errors = [];
    let summary;
    const write = (rel, obj) => { mkdirSync(dirname(join(dir, rel)), { recursive: true }); writeFileSync(join(dir, rel), JSON.stringify(obj)); };
    setup({ write, docs, specs, dir });
    summary = check({
      root: dir, sem: join(dir, "semantic"),
      read: readNormalized,
      fail(id, message) { errors.push({ id, message }); },
    });
    return { errors, summary };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test("an unregistered copy, a missing copy and a missing source are each blocked", () => {
  const agentStream = { $defs: { x: { type: "string" } } };
  const unknown = fixture(({ write }) => {
    write("docs/integration/references/schemas/agent-stream.schema.json", agentStream);
    write("docs/integration/references/schemas/mystery.schema.json", {});
  });
  // Every PAIRS entry whose copy is absent is reported, plus the unregistered file.
  assert.ok(unknown.errors.some((e) => /mystery\.schema\.json 既没有登记规范来源/.test(e.message)), unknown.errors.map((e) => e.message).join("\n"));
  assert.ok(unknown.errors.some((e) => /登记了规范来源 .*create\.schema\.json，但副本 .*create\.schema\.json 不存在/.test(e.message)));
  /* Like every extension, the summary is still returned; check.mjs gates on the collected errors, not on it. */
  assert.match(unknown.summary, /接入手册 Schema：/);
  assert.ok(unknown.errors.every((e) => e.id === "接入手册 Schema"));

  const missingSource = fixture(({ write }) => {
    write("docs/integration/references/schemas/agent-stream.schema.json", agentStream);
    write("docs/integration/references/schemas/create.schema.json", {});
  });
  assert.ok(missingSource.errors.some((e) => /agent-stream\.schema\.json 的规范来源不存在：semantic\/specs\/05-sdk\/contracts\/agent-stream\.schema\.json/.test(e.message)));
});

test("a handbook-only schema is compared once the specification has a file of that name", () => {
  const callback = { title: "Hook callback", $defs: { request: { type: "object" } } };
  const before = fixture(({ write }) => {
    write("docs/integration/references/schemas/hook-callback.schema.json", callback);
    write("docs/integration/references/schemas/tool-result.schema.json", {});
  });
  assert.ok(!before.errors.some((e) => /hook-callback/.test(e.message)), before.errors.map((e) => e.message).join("\n"));

  const after = fixture(({ write }) => {
    write("docs/integration/references/schemas/hook-callback.schema.json", callback);
    write("docs/integration/references/schemas/tool-result.schema.json", {});
    write("semantic/specs/05-sdk/contracts/next-design-schemas/sessions/hook-callback.schema.json", callback);
  });
  assert.ok(after.errors.some((e) => /hook-callback\.schema\.json 登记为手册独有，但规范侧已有同名契约 semantic\/specs\/05-sdk\/contracts\/next-design-schemas\/sessions\/hook-callback\.schema\.json/.test(e.message)), after.errors.map((e) => e.message).join("\n"));
});

// Every top-level contract the registry names, written where the specification keeps it. A healthy
// fixture needs them: a registered SPEC_ONLY entry whose contract is missing is itself a finding.
function topLevelContracts(write) {
  for (const [name, source] of PAIRS) {
    if (source.startsWith(TOP)) write(source, { $id: name, $ref: source, $defs: { a: { const: name } } });
  }
  for (const name of SPEC_ONLY.keys()) write(`${TOP}${name}`, { $id: name });
}

// The whole tree with every copy in place, so that a case can add or remove exactly one thing.
function healthyTree(write) {
  for (const [name, source] of PAIRS) {
    write(`docs/integration/references/schemas/${name}`, { $id: name, $ref: `../elsewhere/${source}`, $defs: { a: { const: name } } });
    write(source, { $id: name, $ref: source, $defs: { a: { const: name } } });
  }
  for (const name of DOCS_ONLY.keys()) write(`docs/integration/references/schemas/${name}`, {});
  topLevelContracts(write);
}

const HEALTHY_SUMMARY = `接入手册 Schema：${PAIRS.size} 份副本与规范一致（结构与文本都相同，仅 $ref 路径前缀不同），${DOCS_ONLY.size} 份手册独有，${SPEC_ONLY.size} 份规范独有`;

test("a healthy tree reports a count instead of an error", () => {
  const ok = fixture(({ write }) => {
    healthyTree(write);
  });
  assert.deepEqual(ok.errors, []);
  assert.equal(ok.summary, HEALTHY_SUMMARY);
});

test("the registry names exactly the top-level contracts that have no handbook copy", () => {
  // The check is only honest while its registry matches the tree. A copy that exists must not be
  // listed as spec-only, a spec-only name must be a top-level 05-sdk contract, and no name twice.
  const present = new Set(readdirSync(join(root, DOCS)).filter((name) => name.endsWith(".json")));
  const topLevel = readdirSync(join(root, TOP)).filter((name) => name.endsWith(".schema.json"));
  for (const name of SPEC_ONLY.keys()) {
    assert.ok(topLevel.includes(name), `SPEC_ONLY names ${name}, which is not a top-level 05-sdk contract`);
    assert.ok(!present.has(name), `SPEC_ONLY names ${name}, but a handbook copy exists: move it to PAIRS`);
    assert.ok(!PAIRS.has(name) && !DOCS_ONLY.has(name), `${name} is registered twice`);
    assert.equal(typeof SPEC_ONLY.get(name), "string");
    assert.ok(SPEC_ONLY.get(name).trim().length > 0, `SPEC_ONLY gives no reason for ${name}`);
  }
  for (const name of topLevel) {
    assert.ok(PAIRS.has(name) || SPEC_ONLY.has(name), `${name}: add a handbook copy in PAIRS or register it in SPEC_ONLY`);
  }
  assert.deepEqual(
    [...SPEC_ONLY.keys()].sort(),
    ["admin.schema.json", "device-endpoints.schema.json", "request-config.schema.json", "result-certainty.schema.json"],
  );
});

test("a new top-level contract with neither a copy nor a spec-only registration is blocked", () => {
  const added = fixture(({ write }) => {
    healthyTree(write);
    write(`${TOP}mystery.schema.json`, { $id: "mystery" });
  });
  assert.deepEqual(
    added.errors.map((e) => e.message),
    ["semantic/specs/05-sdk/contracts/mystery.schema.json 既没有手册副本 docs/integration/references/schemas/mystery.schema.json，也不在 SPEC_ONLY：请发布副本并在 PAIRS 登记，或登记不发布的理由"],
  );
  assert.equal(added.summary, HEALTHY_SUMMARY);
});

test("a spec-only registration whose contract is gone is blocked, naming the contract", () => {
  const gone = [...SPEC_ONLY.keys()][0];
  const without = fixture(({ write, dir }) => {
    healthyTree(write);
    rmSync(join(dir, TOP, gone));
  });
  assert.deepEqual(
    without.errors.map((e) => e.message),
    [`SPEC_ONLY 登记了 semantic/specs/05-sdk/contracts/${gone}，但规范侧没有这份契约：请删掉登记`],
  );
});

test("a contract registered both as a pair and as spec-only is blocked; publishing it means moving the entry", () => {
  const name = [...SPEC_ONLY.keys()][0];
  const source = `${TOP}${name}`;
  const before = PAIRS.has(name);
  try {
    PAIRS.set(name, source);
    const both = fixture(({ write }) => {
      healthyTree(write);
      write(`docs/integration/references/schemas/${name}`, { $id: name });
    });
    assert.deepEqual(
      both.errors.map((e) => e.message),
      [`${TOP}${name} 同时登记在 PAIRS 与 SPEC_ONLY`],
    );
  } finally {
    if (!before) PAIRS.delete(name);
  }
  // Publishing a copy is the other way to stop being spec-only: the pair is registered with a copy
  // equal to its source, and the spec-only entry is dropped.
  const reason = SPEC_ONLY.get(name);
  SPEC_ONLY.delete(name);
  PAIRS.set(name, source);
  try {
    const ok = fixture(({ write, dir }) => {
      healthyTree(write);
      copyFileSync(join(dir, source), join(dir, "docs/integration/references/schemas", name));
    });
    assert.deepEqual(ok.errors, []);
    assert.equal(ok.summary, `接入手册 Schema：${PAIRS.size} 份副本与规范一致（结构与文本都相同，仅 $ref 路径前缀不同），${DOCS_ONLY.size} 份手册独有，${SPEC_ONLY.size} 份规范独有`);
  } finally {
    PAIRS.delete(name);
    SPEC_ONLY.set(name, reason);
  }
});
