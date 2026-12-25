import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { test } from "node:test";
import check, { collectStoreWrites } from "./rust-store-writes.mjs";

const root = resolve(import.meta.dirname, "../..");
const sem = join(root, "semantic");
const crates = "packages/engine/crates/";
const providers = crates + "engine-store/src/providers/";
const read = file => readFileSync(file, "utf8");

function failures(path, addition) {
  const errors = [];
  check({
    root,
    sem,
    read(file) {
      const source = read(file);
      return file === join(root, path ?? "") ? source + "\n" + addition : source;
    },
    fail(id, message) { errors.push({ id, message }); },
  });
  return errors;
}

test("the registry matches the three production providers and their trigger bodies", () => {
  assert.deepEqual(failures(), []);
  const writes = collectStoreWrites(root, read);
  assert.equal(writes.get(providers + "mysql/commit_projection.rs")["update view_timeline"], 2);
  for (const provider of ["sqlite", "postgres", "mysql"]) {
    assert.equal(writes.get(providers + provider + "/admission.rs")["insert journal"], 1);
    assert.equal(writes.get(providers + provider + "/schema.sql")["insert hook_boundary_position"], 1);
  }
});

test("a write copied into a different Store module is rejected", () => {
  const path = providers + "sqlite/input_result.rs";
  assert.deepEqual(failures(path, 'const SQL: &str = concat!("INSERT ", "INTO ", "main.journal DEFAULT VALUES");'), [
    { id: "ARC-05", message: `${path} 的 insert journal 写入数为 1，登记为 0` },
  ]);
});

test("the same file cannot add a second write under an existing owner", () => {
  const path = providers + "mysql/commit_projection.rs";
  const added = 'fn write() { statement.push("JOIN view_timeline AS t ON t.seq = ").push_bind(1).push(" SET t.rev = 2"); }';
  assert.deepEqual(failures(path, added), [
    { id: "ARC-05", message: `${path} 的 update view_timeline 写入数为 3，登记为 2` },
  ]);
});

test("a schema trigger that writes an unregistered view is rejected", () => {
  const path = providers + "sqlite/schema.sql";
  const added = 'CREATE TRIGGER fixture AFTER INSERT ON journal BEGIN DELETE FROM "view_run_step"; END;';
  assert.deepEqual(failures(path, added), [
    { id: "ARC-05", message: `${path} 的 delete view_run_step 写入数为 1，登记为 0` },
  ]);
});

test("test-only module braces and SQL-looking comments do not mask the following production write", () => {
  const path = crates + "engine-runtime/src/execution/record.rs";
  const added = [
    "// INSERT INTO journal DEFAULT VALUES",
    '#[cfg(all(test, feature = "database-contract-tests"))]',
    "mod fixture {",
    '    const SQL: &str = r#"DELETE FROM view_agent /* } */"#;',
    "}",
    'const SQL: &str = r#"UPDATE "public"."view_agent" SET rev = 1"#;',
  ].join("\n");
  assert.deepEqual(failures(path, added), [
    { id: "ARC-02", message: `${path} 直接写入流水或已提交投影` },
    { id: "ARC-05", message: `${path} 的 update view_agent 写入数为 1，登记为 0` },
  ]);
});
