import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { loadSpecs } from "../../.agents/skills/develop-harness/scripts/lib.mjs";
import check from "./openapi.mjs";

/* The openapi contract check, driven over the real tree. The three sources it reads (the contract, the SDK's
 * error module and the specification chapters) are redirected to mutated copies in memory, so every case
 * starts from the real text and changes exactly one thing. */
const root = fileURLToPath(new URL("../../", import.meta.url)).replace(/[\\/]$/, "");
const specDir = join(root, "semantic/specs/05-sdk");
const CONTRACT = join(specDir, "contracts/openapi.json");
const ERRORS = join(root, "packages/engine-sdk/src/errors.ts");
// LF on every host: the mutations below are written against line breaks.
const real = { contract: readFileSync(CONTRACT, "utf8"), errors: readFileSync(ERRORS, "utf8").replaceAll("\r\n", "\n") };
const realSpec = () => loadSpecs(root, join(root, "semantic"), { specs: [{ name: "服务接口", dir: "05-sdk" }] })[0];

function run({ contract, errors, chapters = {} } = {}) {
  const spec = realSpec();
  spec.files = spec.files.map((file) => chapters[file.name] ? { ...file, text: chapters[file.name](file.text) } : file);
  const failures = [];
  const summary = check({ root, sem: join(root, "semantic"), options: {}, specs: [spec],
    read(path) {
      if (path === CONTRACT) return contract ?? real.contract;
      if (path === ERRORS) return errors ?? real.errors;
      return readFileSync(path, "utf8");
    },
    fail: (where, message) => failures.push(`${where}:${message}`) });
  return { failures, summary };
}
/* The real contract with one path added or removed; the rest of the document stays as it is. */
const parsed = JSON.parse(real.contract);
const withPath = (path, operations = { post: {} }) => JSON.stringify({ ...parsed, paths: { ...parsed.paths, [path]: operations } });
const withoutPath = (path) => JSON.stringify({ ...parsed, paths: Object.fromEntries(Object.entries(parsed.paths).filter(([key]) => key !== path)) });
const withCatalog = (...codes) => JSON.stringify({ ...parsed, "x-errors": { ...parsed["x-errors"], catalog: codes.map((code) => ({ code })) } });
/* The line a mutation lands on in a chapter, read back from the mutated text so the cases do not pin line numbers. */
const lineOf = (text, needle) => text.slice(0, text.indexOf(needle)).split("\n").length;
const sdk = realSpec().files.find((file) => file.name === "sdk.md").text;

test("the real tree is consistent: the catalogue is the SDK's, and every route table row is a contract path", () => {
  const { failures, summary } = run();
  assert.deepEqual(failures, []);
  const paths = Object.keys(parsed.paths).length;
  assert.match(summary, new RegExp(`^openapi 契约一致：错误码 ${parsed["x-errors"].catalog.length} 个与 SDK 目录一致；路由表 (\\d+) 行与 paths ${paths} 条对得上$`));
  // The rows counted are those of the two route tables. The four contract paths outside them are the ones the
  // specification writes in prose (the device channel upgrade, the node dispatch, the admin page and the
  // product-identity probe): a fifth prose-only route must be a deliberate change, not an accident.
  const rows = Number(summary.match(/路由表 (\d+) 行/)[1]);
  const tableRows = realSpec().files.flatMap(({ text }) => [...text.matchAll(/^\| *`\/[^`]+` *\| *(?:GET|POST) *\|/gm)]).length;
  assert.equal(rows, tableRows);
  assert.equal(paths - rows, 4);
  // A route the specification names in prose alone needs no table row.
  const prose = run({ contract: withPath("/v1/prose-route", { get: {} }), chapters: { "sdk.md": (text) => `${text}\nSee \`GET /v1/prose-route\`.\n` } });
  assert.ok(prose.failures.every((failure) => !failure.includes("/v1/prose-route")), prose.failures.join("\n"));
});

test("a route table row that names a path the contract lacks is reported with its file, line and method", () => {
  // The shape of the old `/v1/stream` row after the route moved to `/sessions/updates/subscribe`.
  const row = "| `/v1/stream` | POST |";
  const { failures } = run({ chapters: { "sdk.md": (text) => text.replace("| `/sessions/updates/subscribe` | POST |", row) } });
  assert.deepEqual(failures.filter((failure) => failure.includes("/v1/stream")),
    [`openapi 路由表:sdk.md:${lineOf(sdk, "| `/sessions/updates/subscribe` | POST |")} 的 \`POST /v1/stream\` 不在 openapi.json 的 paths 里`]);
});

test("a route table row whose method disagrees with the contract is reported with both methods", () => {
  const { failures } = run({ chapters: { "sdk.md": (text) => text.replace("| `/v1/transport-key` | GET |", "| `/v1/transport-key` | POST |") } });
  assert.deepEqual(failures, [`openapi 路由表:sdk.md:${lineOf(sdk, "| `/v1/transport-key` | GET |")} 写的是 \`POST /v1/transport-key\`，契约上是 GET /v1/transport-key`]);
});

test("a contract path the specification never names is reported by name, in either direction", () => {
  const unnamed = (path) => [`openapi 路由表:契约里的 ${path} 没有被规范点到名：既不在路由表里，也不在正文代码里`];
  assert.deepEqual(run({ contract: withPath("/v1/nowhere") }).failures, unnamed("/v1/nowhere"));
  // A prose mention counts only as a whole path: `/admin/v1/csrf` does not document `/v1/csrf`.
  assert.deepEqual(run({ contract: withPath("/v1/csrf") }).failures, unnamed("/v1/csrf"));
  // A path the contract drops leaves its table row dangling, named like any other.
  assert.deepEqual(run({ contract: withoutPath("/healthz") }).failures,
    [`openapi 路由表:sdk.md:${lineOf(sdk, "| `/healthz` | GET |")} 的 \`GET /healthz\` 不在 openapi.json 的 paths 里`]);
});

test("a route table row that is not a backticked path is refused instead of being skipped", () => {
  const { failures } = run({ chapters: { "sdk.md": (text) => text.replace("\n| `/sessions/create` | POST |", "\n| POST /sessions/create | POST |\n| `/sessions/create` | POST |") } });
  assert.deepEqual(failures, [`openapi 路由表:sdk.md:${lineOf(sdk, "| `/sessions/create` | POST |")} 是路由表的一行，第一列不是反引号包住的路径：\`POST /sessions/create\``]);
});

test("a table inside a code fence is an example, not a route table", () => {
  const example = "\n```markdown\n| Route | Method | What |\n|---|---|---|\n| `/v1/only-in-example` | POST | nothing |\n```\n";
  assert.deepEqual(run({ chapters: { "sdk.md": (text) => text + example } }).failures, []);
});

test("the contract catalogue and the SDK's ERROR_CODES must name each other exactly", () => {
  const where = "openapi 错误码目录:";
  assert.deepEqual(run({ errors: real.errors.replace('  "FORBIDDEN",\n', "") }).failures, [`${where}契约目录与 SDK ERROR_CODES 不一致：SDK 缺 FORBIDDEN；契约缺 无`]);
  assert.deepEqual(run({ errors: real.errors.replace('  "FORBIDDEN",', '  "FORBIDDEN",\n  "MADE_UP",') }).failures, [`${where}契约目录与 SDK ERROR_CODES 不一致：SDK 缺 无；契约缺 MADE_UP`]);
  // A code that survives only in a comment is not in the catalogue.
  assert.deepEqual(run({ errors: real.errors.replace('  "FORBIDDEN",', '  /* "FORBIDDEN" */') }).failures,
    [`${where}契约目录与 SDK ERROR_CODES 不一致：SDK 缺 FORBIDDEN；契约缺 无`]);
  assert.deepEqual(run({ errors: real.errors.replace("] as const;", ", ...more] as const;") }).failures,
    [`${where}SDK 的 ERROR_CODES 必须明确声明完整的字面量数组，无法据非字面量推断封闭集合`]);
  const catalog = parsed["x-errors"].catalog;
  assert.deepEqual(run({ contract: withCatalog(...catalog.map((entry) => entry.code), catalog[0].code) }).failures,
    [`${where}契约目录里重复的码：${catalog[0].code}`]);
});
