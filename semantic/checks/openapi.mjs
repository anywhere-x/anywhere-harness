/* openapi 契约检查（develop-harness 扩展）：拿机器契约 openapi.json 与"便宜且精确"的几份对照互相比对。
 *
 * 比什么：
 *   1. `x-errors.catalog` ↔ SDK 暴露的目录 `ERROR_CODES`（packages/engine-sdk/src/errors.ts），双向：
 *      契约目录里的每个码 SDK 都认识，SDK 目录里的每个码契约都登记；契约目录里的码不重复。
 *      这与 sdk-contract.mjs 的第 1 项是同一比对，规范把它记在本模块名下，两处同错同报。
 *   2. 规范的路由表 ↔ `paths`，双向：
 *      - 路由表（表头 `Route | Method` 的 Markdown 表）的每一行：路径必须是 `paths` 的键，方法必须是
 *        该路径上的操作；每一处不一致按文件、行号、路径、方法点名。
 *      - `paths` 里的每条路径规范必须点到名：在路由表里，或在正文反引号代码里。设备通道升级、节点
 *        转发、管理页、产品身份探针这几条写在约束正文里而不在表里，所以正文里的代码片段也算。
 *
 * 故意不比、留给引擎自己的测试的：Rust 侧的路由字面量和每条路由实际抛出的码——解析 Rust 字面量很脆，
 * 一处写法变化就会误报或漏报；`catalog[].routes`（描述性文字，含"产品面的全部路由"一类的概括，还有
 * 契约 paths 里并不存在的 `/v1/sessions/{sid}/…` 写法）；引擎设备出口的码与 SDK 开放码表（sdk-contract.mjs）。
 * options: { spec: 规范名, sdkDir: SDK 源码目录（相对仓库根）, errorsFile: errors.ts 路径（相对仓库根） }
 */
import { join, resolve } from "node:path";

/* 本检查核对的是契约文档与 SDK 目录的记账，不守护单条约束的行为；它不声明 proves。 */
export const proves = [];

const METHODS = ["get", "put", "post", "delete", "options", "head", "patch", "trace"];
const ROW = /^`([^`]+)`$/;

/* 一行 Markdown 表的单元格（去掉首尾的竖线）。不是表格行返回 null。 */
function cellsOf(line) {
  if (!line.startsWith("|")) return null;
  return line.slice(1, line.endsWith("|") ? -1 : undefined).split("|").map((cell) => cell.trim());
}

/* 每一行是否在代码围栏之外：围栏里的示例是字面内容，其中的竖线行不是表。保留原行号。 */
function proseMask(lines) {
  let fence = null;
  return lines.map((line) => {
    const marker = line.match(/^\s*(`{3,}|~{3,})/);
    if (fence) { if (marker && marker[1][0] === fence[0] && marker[1].length >= fence.length) fence = null; return false; }
    if (marker) { fence = marker[1]; return false; }
    return true;
  });
}

/* 规范正文里的路由表：每张表头为 `Route | Method` 的表，每行 { file, line, path, method }。
 * 第一列不是反引号包住的路径的行原样交给调用方报出来，不让一行悄悄漏比。 */
function routeRows(files) {
  const rows = [];
  for (const { name, text } of files) {
    const lines = text.split("\n");
    const prose = proseMask(lines);
    for (let i = 0; i < lines.length; i++) {
      if (!prose[i]) continue;
      const header = cellsOf(lines[i]);
      if (!header || header[0] !== "Route" || header[1] !== "Method") continue;
      // 表头之后是分隔行，然后是表体：以竖线开头的每一行，直到第一行非表格内容。
      let k = i + 2;
      for (; k < lines.length && prose[k]; k++) {
        const cells = cellsOf(lines[k]);
        if (!cells) break;
        const route = ROW.exec(cells[0]);
        rows.push(route
          ? { file: name, line: k + 1, path: route[1], method: cells[1].toUpperCase() }
          : { file: name, line: k + 1, unparsed: cells[0] });
      }
      i = k - 1;
    }
  }
  return rows;
}

/* `text` 里反引号代码片段是否点名 `path`：整个路径作为一个记号出现，不是另一条路径的前缀
 * （`/admin` 不算点到了 `/admin/v1/csrf`）。 */
function namesPath(text, path) {
  const escaped = path.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const token = new RegExp(`(?<![A-Za-z0-9_/-])${escaped}(?![/A-Za-z0-9_-])`);
  return [...text.matchAll(/`([^`\n]+)`/g)].some((match) => token.test(match[1]));
}

/* errors.ts 里的 `ERROR_CODES` 字面量数组；读不出完整字面量返回 null。注释先去掉，注释里的码不算。 */
function sdkCatalogue(source) {
  const uncommented = source.replace(/\/\*[\s\S]*?\*\/|\/\/[^\n]*/g, "");
  const declaration = uncommented.match(/\bexport\s+const\s+ERROR_CODES\s*=\s*\[([^\]]*)\]/);
  if (!declaration) return null;
  const entries = declaration[1].split(",").map((entry) => entry.trim()).filter(Boolean);
  const codes = entries.map((entry) => entry.match(/^(?:"([A-Z][A-Z0-9_]*)"|'([A-Z][A-Z0-9_]*)')$/)?.slice(1).find(Boolean));
  return codes.some((code) => !code) ? null : codes;
}

export default function checkOpenApi({ root, read, options, specs, fail }) {
  const specName = options.spec ?? "服务接口";
  const spec = specs.find((s) => s.name === specName);
  if (!spec) return `规范「${specName}」不存在，跳过 openapi 契约检查`;

  const contract = JSON.parse(read(join(spec.dir, "contracts", "openapi.json")));
  const paths = contract.paths ?? {};
  const methodsOf = (path) => Object.keys(paths[path] ?? {}).filter((key) => METHODS.includes(key));

  /* 1. 错误码目录。 */
  const catalog = (contract["x-errors"]?.catalog ?? []).map((entry) => entry.code);
  const seen = new Set();
  const duplicates = catalog.filter((code) => seen.has(code) || !seen.add(code));
  if (duplicates.length) fail("openapi 错误码目录", `契约目录里重复的码：${duplicates.join(", ")}`);
  const sdkDir = options.sdkDir ?? "packages/engine-sdk/src";
  const sdkCodes = sdkCatalogue(read(resolve(root, options.errorsFile ?? `${sdkDir}/errors.ts`)));
  if (!sdkCodes) {
    fail("openapi 错误码目录", "SDK 的 ERROR_CODES 必须明确声明完整的字面量数组，无法据非字面量推断封闭集合");
  } else {
    const sdk = new Set(sdkCodes);
    if (sdk.size !== sdkCodes.length) fail("openapi 错误码目录", "SDK 的 ERROR_CODES 含重复条目");
    const missing = catalog.filter((code) => !sdk.has(code));
    const extra = sdkCodes.filter((code) => !catalog.includes(code));
    if (missing.length || extra.length) {
      fail("openapi 错误码目录", `契约目录与 SDK ERROR_CODES 不一致：SDK 缺 ${missing.join(", ") || "无"}；契约缺 ${extra.join(", ") || "无"}`);
    }
  }

  /* 2. 路由表 ↔ paths。 */
  const rows = routeRows(spec.files);
  for (const row of rows.filter((row) => row.unparsed)) {
    fail("openapi 路由表", `${row.file}:${row.line} 是路由表的一行，第一列不是反引号包住的路径：\`${row.unparsed}\``);
  }
  const tablePaths = new Set();
  for (const { file, line, path, method } of rows.filter((row) => row.path)) {
    tablePaths.add(path);
    const methods = methodsOf(path);
    if (!methods.length) fail("openapi 路由表", `${file}:${line} 的 \`${method} ${path}\` 不在 openapi.json 的 paths 里`);
    else if (!methods.includes(method.toLowerCase())) {
      fail("openapi 路由表", `${file}:${line} 写的是 \`${method} ${path}\`，契约上是 ${methods.map((m) => m.toUpperCase()).join(" / ")} ${path}`);
    }
  }
  const prose = spec.files.map(({ text }) => {
    const lines = text.split("\n");
    return lines.filter((_, index) => proseMask(lines)[index]).join("\n");
  }).join("\n");
  for (const path of Object.keys(paths)) {
    if (!tablePaths.has(path) && !namesPath(prose, path)) {
      fail("openapi 路由表", `契约里的 ${path} 没有被规范点到名：既不在路由表里，也不在正文代码里`);
    }
  }
  const listed = rows.filter((row) => row.path).length;
  return `openapi 契约一致：错误码 ${catalog.length} 个与 SDK 目录一致；路由表 ${listed} 行与 paths ${Object.keys(paths).length} 条对得上`;
}
