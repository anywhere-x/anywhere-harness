import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { tmpdir } from "node:os";
import { test } from "node:test";
import check, { DOCS_ONLY, PAIRS } from "./docs-schemas.mjs";

const root = resolve(import.meta.dirname, "../..");
const sem = join(root, "semantic");
const DOCS = "docs/integration/references/schemas/";
const SPEC = "semantic/specs/05-sdk/contracts/next-design-schemas/sessions/";

/* Run the gate over the real tree with one file's content replaced by `change`. */
function failures(path, change) {
  const errors = [];
  check({
    root,
    sem,
    read(file) {
      const source = readFileSync(file, "utf8");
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
  assert.equal(actual.length, 1);
  assert.equal(actual[0].id, "接入手册 Schema");
  assert.match(actual[0].message, /agent-stream\.schema\.json 与规范 .*不一致.*\$\/\$defs\/committedSubagent\/properties\/agent_name: 副本缺少规范里的这个键/);
});

test("a copy whose prose differs from the specification is blocked", () => {
  const actual = failures(DOCS + "create.schema.json", edit((schema) => {
    schema.$defs.backgroundMessages.description = "an older sentence";
    return schema;
  }));
  assert.equal(actual.length, 1);
  assert.match(actual[0].message, /\$\/\$defs\/backgroundMessages\/description: 规范 .*，副本 "an older sentence"/);
});

test("a $ref that only differs by directory prefix is accepted, one naming another file is not", () => {
  const docs = JSON.parse(readFileSync(join(root, DOCS, "mcp.schema.json"), "utf8"));
  assert.equal(docs.properties.tools.items.$ref, "tool-input.schema.json#/$defs/toolDefinition");
  assert.deepEqual(failures(), []);
  const actual = failures(DOCS + "mcp.schema.json", edit((schema) => {
    schema.properties.tools.items.$ref = "state.schema.json#/$defs/projection";
    return schema;
  }));
  assert.equal(actual.length, 1);
  assert.match(actual[0].message, /\$\/properties\/tools\/items\/\$ref: 规范 "tool-input\.schema\.json#\/\$defs\/toolDefinition"，副本 "state\.schema\.json#\/\$defs\/projection"/);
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
      read: (file) => readFileSync(file, "utf8"),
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

test("a healthy tree reports a count instead of an error", () => {
  const ok = fixture(({ write }) => {
    for (const [name, source] of PAIRS) {
      write(`docs/integration/references/schemas/${name}`, { $id: name, $ref: `../elsewhere/${source}`, $defs: { a: { const: name } } });
      write(source, { $id: name, $ref: source, $defs: { a: { const: name } } });
    }
    for (const name of DOCS_ONLY.keys()) write(`docs/integration/references/schemas/${name}`, {});
  });
  assert.deepEqual(ok.errors, []);
  assert.equal(ok.summary, `接入手册 Schema：${PAIRS.size} 份副本与规范一致（仅 $ref 路径前缀不同），${DOCS_ONLY.size} 份手册独有`);
});
