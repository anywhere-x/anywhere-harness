import { join } from "node:path";
import { allFiles } from "../../.agents/skills/develop-harness/scripts/lib.mjs";

export const proves = ["ARC-02", "ARC-05"];

const crates = "packages/engine/crates/";
const providers = crates + "engine-store/src/providers/";
const registration = "specs/01-foundation/contracts/store-write-owners.json";
const testFile = /(?:^|\/)tests\/|(?:^|\/)(?:tests|[^/]+_tests|test_compat)\.rs$/;
const protectedTable = /^(?:journal|view_[a-z_0-9]+|run_source_identity|run_identity|hook_boundary_position|compaction_receipt|completed_tool_call_identity|tool_result_identity)$/;

// Rust strings are extracted before inspecting SQL. Braces inside a string or
// comment cannot end a test-only module. Lifetimes remain ordinary code tokens.
function rustTokens(source) {
  const tokens = [];
  const pattern = /\/\*|\/\/[^\n]*|(?:br|cr|r)(#*)"[\s\S]*?"\1|(?:b|c)?"(?:\\[\s\S]|[^"\\])*"|(?:b)?'(?:\\.|[^'\\\n])'|[A-Za-z_][A-Za-z_0-9]*|[^\s]/g;
  for (let match; (match = pattern.exec(source));) {
    const raw = match[0];
    if (raw === "/*") {
      const delimiters = /\/\*|\*\//g;
      delimiters.lastIndex = pattern.lastIndex;
      let depth = 1;
      while (depth && (match = delimiters.exec(source))) {
        depth += match[0] === "/*" ? 1 : -1;
      }
      pattern.lastIndex = depth ? source.length : delimiters.lastIndex;
    } else if (!raw.startsWith("//")) {
      const quote = raw.indexOf('"');
      const string = raw.length > 1 && quote >= 0 && !raw.startsWith("'");
      const closing = string ? raw.lastIndexOf('"') : -1;
      const value = string ? raw.slice(quote + 1, closing) : raw;
      tokens.push({ raw, sql: !string ? null : raw.startsWith("r") || /^[bc]r/.test(raw)
        ? value : value.replace(/\\\n\s*|\\["nt]/g, escaped => ({ '\\"': '"', "\\n": "\n", "\\t": "\t" })[escaped] ?? "") });
    }
  }
  return tokens;
}

function testModuleEnd(tokens, start) {
  if (tokens[start]?.raw !== "#" || tokens[start + 1]?.raw !== "[" || tokens[start + 2]?.raw !== "cfg") return start;
  let end = start + 3;
  while (end < tokens.length && tokens[end].raw !== "]") end++;
  const condition = tokens.slice(start + 3, end).map(token => token.raw).join("");
  if (!/^\((?:test\)|all\(test(?:,|\)))/.test(condition)) return start;
  while (tokens[end + 1]?.raw === "#") {
    end += 2;
    while (end < tokens.length && tokens[end].raw !== "]") end++;
  }
  const item = tokens[end + 1]?.raw === "pub" ? end + 2 : end + 1;
  if (tokens[item]?.raw !== "mod" || tokens[item + 2]?.raw !== "{") return start;
  let depth = 1;
  end = item + 3;
  while (depth && end < tokens.length) {
    const raw = tokens[end++].raw;
    if (raw === "{") depth++;
    if (raw === "}") depth--;
  }
  return end - 1;
}

function rustSql(source) {
  const tokens = rustTokens(source);
  const statements = [];
  for (let index = 0; index < tokens.length; index++) {
    const end = testModuleEnd(tokens, index);
    if (end > index) {
      index = end;
    } else if (tokens[index].raw === "concat" && tokens[index + 1]?.raw === "!" && tokens[index + 2]?.raw === "(") {
      const parts = [];
      index += 2;
      let depth = 1;
      while (depth && ++index < tokens.length) {
        const { raw, sql } = tokens[index];
        if (depth === 1 && sql !== null) parts.push(sql);
        else if (depth === 1 && raw !== "," && raw !== ")") parts.push(" ");
        if (raw === "(") depth++;
        if (raw === ")") depth--;
      }
      statements.push(parts.join(""));
    } else if (tokens[index].raw === "." && tokens[index + 1]?.raw === "push"
        && tokens[index + 3]?.sql != null && tokens[index + 4]?.raw === ")") {
      const parts = [];
      let next = index;
      while (tokens[next]?.raw === "." && tokens[next + 2]?.raw === "(") {
        const method = tokens[next + 1].raw;
        if (method === "push" && tokens[next + 3]?.sql != null && tokens[next + 4]?.raw === ")") {
          parts.push(tokens[next + 3].sql);
          next += 5;
        } else if (method === "push_bind") {
          let depth = 1;
          next += 3;
          while (depth && next < tokens.length) {
            const raw = tokens[next++].raw;
            if (raw === "(") depth++;
            if (raw === ")") depth--;
          }
          parts.push(" ? ");
        } else {
          break;
        }
      }
      statements.push(parts.join(""));
      index = next - 1;
    } else if (tokens[index].sql !== null) {
      statements.push(tokens[index].sql);
    }
  }
  return statements;
}

const identifier = String.raw`(?:"[a-z_][a-z_0-9]*"|[\x60][a-z_][a-z_0-9]*[\x60]|[a-z_][a-z_0-9]*)`;
const table = String.raw`(?:${identifier}\s*\.\s*)?(${identifier})`;
const normalize = value => value.replace(/["`]/g, "").toLowerCase();
const directWrite = new RegExp(String.raw`\b(INSERT\s+(?:OR\s+\w+\s+|IGNORE\s+)?INTO|REPLACE\s+INTO|UPDATE\s+(?:OR\s+\w+\s+|LOW_PRIORITY\s+|IGNORE\s+|ONLY\s+)?|DELETE\s+FROM\s+(?:ONLY\s+)?|TRUNCATE\s+(?:TABLE\s+)?|MERGE\s+INTO)\s*${table}(?![\w.])`, "gi");
const joinTarget = new RegExp(String.raw`\b(?:JOIN|STRAIGHT_JOIN)\s+${table}\s+(?:AS\s+)?(${identifier})(?=\s|$)`, "gi");
const setClause = /\bSET\s+(\w+)\s*\.\s*\w+\s*=/i;
const deleteAlias = /\bDELETE\s+(\w+)\s+FROM\b/i;

export function collectStoreWrites(root, read) {
  const files = new Map();
  for (const path of allFiles(root)) {
    if (!path.startsWith(crates) || !/\/src\/.*\.(?:rs|sql)$/.test(path) || testFile.test(path)) continue;
    const text = read(join(root, path));
    const counts = new Map();
    function add(verb, target) {
      const name = normalize(target);
      if (!protectedTable.test(name)) return;
      const key = verb.toLowerCase() + " " + name;
      counts.set(key, (counts.get(key) ?? 0) + 1);
    }
    for (const statement of path.endsWith(".rs") ? rustSql(text) : [text]) {
      const sql = statement.replace(/'(?:''|[^'])*'|--[^\n]*|\/\*[\s\S]*?\*\//g, " ");
      for (const [, operation, target] of sql.matchAll(directWrite)) {
        add(operation.trim().split(/\s/)[0], target);
      }
      // MySQL's derived-table UPDATE identifies the table being written by
      // the alias on the left of SET. An aliased DELETE names it after DELETE.
      const targetAlias = sql.match(deleteAlias)?.[1];
      const alias = targetAlias ?? sql.match(setClause)?.[1];
      if (alias) {
        for (const [, target, joinedAlias] of sql.matchAll(joinTarget)) {
          if (normalize(joinedAlias) === normalize(alias)) add(targetAlias ? "delete" : "update", target);
        }
      }
    }
    if (counts.size) files.set(path, Object.fromEntries([...counts].sort()));
  }
  return files;
}

export default function checkRustStoreWrites({ root, sem, read, fail }) {
  const declared = new Map(Object.entries(JSON.parse(read(join(sem, registration)))));
  const observed = collectStoreWrites(root, read);
  const paths = new Set([...observed.keys(), ...declared.keys()]);
  for (const path of paths) {
    const counts = observed.get(path) ?? {};
    const ownership = declared.get(path);
    if (!path.startsWith(providers) && Object.keys(counts).length) {
      fail("ARC-02", `${path} 直接写入流水或已提交投影`);
    }
    if (ownership && (!path.startsWith(providers) || ownership.module !== path.slice(providers.length).split("/")[0]
        || !ownership.writes || !Object.values(ownership.writes).every(count => Number.isSafeInteger(count) && count > 0))) {
      fail("ARC-05", path + " 的模块或写入登记无效");
      continue;
    }
    const allowed = ownership?.writes ?? {};
    for (const write of new Set([...Object.keys(counts), ...Object.keys(allowed)])) {
      const actual = counts[write] ?? 0;
      const expected = allowed[write] ?? 0;
      if (actual !== expected) fail("ARC-05", `${path} 的 ${write} 写入数为 ${actual}，登记为 ${expected}`);
    }
  }
  return `ARC-05 核对 ${observed.size} 个 Rust 或建表文件的流水、派生索引和视图写入`;
}
