import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import check, { stateItems } from "./rust-kernel-state.mjs";
import { allFiles } from "../../.agents/skills/develop-harness/scripts/lib.mjs";

const root = fileURLToPath(new URL("../../", import.meta.url)).replace(/[\\/]$/, "");
const core = "packages/engine/crates/engine-core/src/";

function failuresAt(at) {
  const failures = [];
  // The reader the consistency check hands its extensions normalises line endings; so does this one.
  const summary = check({ root: at, read: (file) => readFileSync(file, "utf8").replaceAll("\r\n", "\n"), fail: (id, message) => failures.push(`${id}: ${message}`) });
  return { failures, summary };
}

test("the real kernel holds no static and no thread_local", () => {
  const { failures, summary } = failuresAt(root);
  assert.deepEqual(failures, []);
  const files = allFiles(root).filter((path) => path.startsWith(core) && path.endsWith(".rs"));
  assert.ok(files.length > 0, "the kernel sources are found");
  assert.equal(summary, `K-02 内核无状态：${files.length} 个源文件，0 处 static / thread_local!`);
});

test("every spelling of a process- or thread-level item is found, with the line it is declared on", () => {
  const found = stateItems([
    "const LIMIT: u8 = 1;",
    "pub static mut COUNTER: u32 = 0;",
    "fn f() { let s = \"static X: u8;\"; }",
    "thread_local! {",
    "    static DEPTH: Cell<u32> = const { Cell::new(0) };",
    "}",
    "pub(crate) static TABLE: OnceLock<Vec<u8>> = OnceLock::new();",
    "extern \"C\" {",
    "    static FOREIGN: u8;",
    "}",
    "unsafe static RAW: u8 = 0;",
  ].join("\n"));
  assert.deepEqual(found, [
    { line: 2, text: "static COUNTER" },
    { line: 4, text: "thread_local!" },
    { line: 7, text: "static TABLE" },
    { line: 9, text: "static FOREIGN" },
    { line: 11, text: "static RAW" },
  ]);
});

test("comments, literals, identifiers and test modules are not state", () => {
  const source = [
    "// static COMMENT: u8 = 1;",
    "/// The kernel keeps no `static` state between calls: static ITEMS: u8 would break K-02.",
    "/* static BLOCK: u8; /* static NESTED: u8; */ still a comment */",
    "const RAW: &str = r#\"",
    "static IN_RAW: u8;",
    "\"#;",
    "const TEXT: &str = \"a // not a comment, static IN_STRING: u8;\",\n    MORE: &str = \"'\";",
    "struct S { r#static: u8 }",
    "fn static_table() {}",
    "let lifetime: &'a str = \"x\";",
    "let ch = 's'; let nl = '\\n';",
    "#[cfg(test)]",
    "mod tests {",
    "    static CALLS: AtomicU32 = AtomicU32::new(0);",
    "    thread_local! { static T: u8 = 0; }",
    "}",
    "",
  ].join("\n");
  assert.deepEqual(stateItems(source), []);
  // A real item after the test module is still reported on its own line: blanking keeps every newline in place.
  assert.deepEqual(stateItems(source + "static LATE: u8 = 0;\n"), [{ line: 18, text: "static LATE" }]);
  // An unterminated literal cannot be scanned: null, so the caller reports the file instead of passing it.
  assert.equal(stateItems("const X: &str = \"unterminated;\nstatic Y: u8 = 0;\n"), null);
  assert.equal(stateItems("/* never closed\nstatic Y: u8 = 0;\n"), null);
});

test("a static anywhere under the kernel sources fails K-02 by file and line", t => {
  const at = mkdtempSync(join(tmpdir(), "kernel-state-"));
  t.after(() => rmSync(at, { recursive: true, force: true }));
  mkdirSync(join(at, core, "steps"), { recursive: true });
  writeFileSync(join(at, core, "lib.rs"), "// fine\nconst N: u8 = 1;\n");
  writeFileSync(join(at, core, "steps/mod.rs"), "pub fn step() {}\nstatic CACHE: u8 = 0;\n");
  const { failures, summary } = failuresAt(at);
  assert.deepEqual(failures, [`K-02: ${core}steps/mod.rs:2 声明了 static CACHE：内核不得在调用之间保存状态（K-02）`]);
  assert.equal(summary, undefined);
  writeFileSync(join(at, core, "steps/mod.rs"), "pub fn step() {}\n");
  assert.equal(failuresAt(at).summary, "K-02 内核无状态：2 个源文件，0 处 static / thread_local!");
  // A tree with no kernel sources cannot be scanned: said so, not passed.
  rmSync(join(at, "packages"), { recursive: true });
  assert.deepEqual(failuresAt(at).failures, [`K-02: ${core} 下没有找到内核源码，无法扫描`]);
});
