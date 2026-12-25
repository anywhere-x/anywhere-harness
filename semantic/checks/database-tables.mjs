import { join } from "node:path";

export const proves = ["DB-01", "ARC-03", "ARC-04", "TB-02", "AG-03"];

const providers = new Map([
  ["SQLite", "sqlite"],
  ["PostgreSQL", "postgres"],
  ["MySQL", "mysql"],
]);

const sharedAdminTables = ["admin_account", "admin_session", "admin_prelogin", "admin_request", "admin_audit"];

const authoritativeTables = new Map([
  ["engine_schema", "结构版本"],
  ["journal", "事实"],
  ["inbox", "输入"],
  ["inbox_receipt", "输入"],
  ["lease", "运行设施"],
  ["delivery_outbox", "运行设施"],
  ["delivery_order", "运行设施"],
  ["background_process", "运行设施"],
  ["archive_block", "归档"],
  ["products", "接入"],
  ["product_rotation_receipts", "接入"],
  ["device_endpoint_bindings", "接入"],
  ["device_endpoint_connections", "接入"],
  ...sharedAdminTables.map(name => [name, "接入"]),
]);
const commitIndexes = new Set([
  "run_source_identity", "run_identity", "hook_boundary_position", "compaction_receipt",
  "completed_tool_call_identity", "tool_result_identity",
]);

function checkRole(name, role, fail) {
  if (name.startsWith("view_") || commitIndexes.has(name)) {
    const required = name.startsWith("view_") ? "视图" : "提交索引";
    if (role !== required) fail("ARC-04", `派生表 ${name} 必须登记为${required}`);
  } else if (authoritativeTables.get(name) !== role) {
    fail("ARC-03", `表 ${name} 的事实职责 ${role} 未登记为允许的权威来源`);
  }
  if (role === "运行设施" && !["lease", "delivery_outbox", "delivery_order", "background_process"].includes(name)) {
    fail("TB-02", `表 ${name} 不属于已登记的运行设施`);
  }
}

export default function checkDatabaseTables({ root, sem, read, fail }) {
  const spec = read(join(sem, "specs/01-foundation/README.md"));
  const table = spec.match(/<!-- engine-tables:begin -->\r?\n([\s\S]*?)\r?\n<!-- engine-tables:end -->/);
  if (!table) {
    fail("DB-01", "地基规范缺少三库表清单");
    return;
  }
  const expected = new Map([...providers.keys()].map(name => [name, new Set()]));
  const registered = new Set();
  for (const line of table[1].split(/\r?\n/).slice(2)) {
    const row = line.match(/^\| `([a-z_][a-z_0-9]*)` \| (.*?) \| ([^|]+?) \| [^|]+ \|$/);
    if (!row) {
      fail("DB-01", "地基表清单存在无法识别的行");
      continue;
    }
    const [, name, scope, role] = row;
    const stores = scope === "三库" ? [...providers.keys()] : scope.split("、");
    if (registered.has(name) || stores.some(store => !providers.has(store))) {
      fail("DB-01", `表 ${name} 重复登记或适用库无效`);
      continue;
    }
    registered.add(name);
    checkRole(name, role, fail);
    for (const store of stores) expected.get(store).add(name);
  }

  for (const [name, directory] of providers) {
    for (const tableName of sharedAdminTables) {
      if (!expected.get(name).has(tableName)) {
        fail("DB-01", `${name} 未登记共享管理员表 ${tableName}`);
      }
    }
    const schema = read(join(root, "packages/engine/crates/engine-store/src/providers", directory, "schema.sql"));
    const actual = new Set();
    const ddl = schema.replace(/\/\*[\s\S]*?\*\/|^[ \t]*--[^\r\n]*/gm, "");
    const declarations = ddl.matchAll(/^[ \t]*CREATE\s+(?:(?:TEMP(?:ORARY)?|UNLOGGED)\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([^\s(]+)/gim);
    for (const [, identifier] of declarations) {
      const tableName = identifier.replace(/^[`"]|[`"]$/g, "");
      if (actual.has(tableName)) fail("DB-01", `${name} 重复建表 ${tableName}`);
      actual.add(tableName);
    }
    for (const tableName of expected.get(name).difference(actual)) {
      fail("DB-01", `${name} 缺少已登记的表 ${tableName}`);
    }
    for (const tableName of actual.difference(expected.get(name))) {
      fail("DB-01", `${name} 存在未登记的表 ${tableName}`);
    }

    const sequence = directory === "mysql"
      ? /\bUNIQUE\s+KEY\s+journal_session_sequence\s*\(\s*product_id\s*,\s*session_id\s*,\s*seq\s*\)/i
      : /\bCREATE\s+UNIQUE\s+INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?journal_session_sequence\s+ON\s+journal\s*\(\s*product_id\s*,\s*session_id\s*,\s*seq\s*\)\s*;/i;
    const journal = ddl.match(/\bCREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?journal\s*\([^;]*;/i)?.[0] ?? "";
    if (!sequence.test(directory === "mysql" ? journal : ddl)) {
      fail("AG-03", `${name} 缺少按产品、会话和序号唯一的流水索引`);
    }
  }
  return "DB-01 / AG-03 检查三库表职责和会话流水序号";
}
