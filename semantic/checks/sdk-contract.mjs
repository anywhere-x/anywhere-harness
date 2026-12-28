/* SDK 契约检查（develop-harness 扩展）：SDK 的类型层与服务接口机器契约一一对应。
 *
 * openapi.json 的路由字段使用描述性契约；请求配置则引用可生成的 JSON Schema。
 * 本检查核对封闭错误码、设备出口错误码的反向包含、产品面路由覆盖，以及请求配置的类型、
 * 静态校验模块与发布资产是否从同一权威 schema 生成；只读检查不得顺手重生成过期产物。
 * options: { sdkDir: SDK 源码目录（相对仓库根）, spec: 规范名,
 *   deviceEgressFile: 引擎 /v1/devices/* 出口源码（相对仓库根） }
 */
import { join } from "node:path";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

/* 本检查守护的约束：SDK 只依赖服务接口契约（生态层边界，README 规范分层）。 */
export const proves = ["SV-01", "SK-14"];

/* errors.ts 里登记设备生产方开放码的表：每张都是字面量数组。 */
export const OPEN_CODE_TABLES = ["DEVICE_AUTH_CODES", "DEVICE_PROTOCOL_CODES", "TRANSIENT_CODES"];

/* 引擎设备出口上不是错误码的大写字面量（例如 HTTP 头名）。现在没有。 */
const NOT_ERROR_CODES = new Set();

/* 供把 errors.ts 整体替换掉的调用方（测试夹具）取回当前源码里三张表的声明原文。 */
export function readOpenCodeTables(errorsSrc) {
  const uncommented = errorsSrc.replace(/\/\*[\s\S]*?\*\/|\/\/[^\n]*/g, "");
  return OPEN_CODE_TABLES
    .map((table) => uncommented.match(new RegExp(`\\bconst\\s+${table}\\s*=\\s*\\[[^\\]]*\\]`))?.[0])
    .filter(Boolean).join("\n");
}

export default function checkSdkContract({ root, sem, read, options, specs, fail }) {
  const sdkDir = options.sdkDir ?? "packages/engine-sdk/src";
  const specName = options.spec ?? "服务接口";
  const spec = specs.find((s) => s.name === specName);
  if (!spec) return `规范「${specName}」不存在，跳过 SDK 契约检查`;

  const contract = JSON.parse(read(join(spec.dir, "contracts", "openapi.json")));
  const errorsSrc = read(join(root, options.errorsFile ?? `${sdkDir}/errors.ts`));
  const clientSrc = read(join(root, options.clientFile ?? `${sdkDir}/client.ts`));

  /* 1. Read the declaration itself, not all uppercase strings in the module: comments and
   * unrelated error handling must neither prove a missing code nor hide an extra one. */
  const catalog = new Set(contract["x-errors"].catalog.map((e) => e.code));
  const uncommented = errorsSrc.replace(/\/\*[\s\S]*?\*\/|\/\/[^\n]*/g, "");
  const declaration = uncommented.match(/\bexport\s+const\s+ERROR_CODES\s*=\s*\[([^\]]*)\]/);
  const entries = declaration?.[1].split(",").map(s => s.trim()).filter(Boolean) || [];
  const literals = entries.map(s => s.match(/^(?:"([A-Z][A-Z0-9_]*)"|'([A-Z][A-Z0-9_]*)')$/));
  if (!declaration || literals.some(x => !x)) {
    fail("SDK 错误码目录", "ERROR_CODES 必须明确声明完整的字面量数组，无法据非字面量推断封闭集合");
  }
  const sdkCodes = new Set(literals.filter(Boolean).map(m => m[1] || m[2]));
  if (sdkCodes.size !== entries.length) fail("SDK 错误码目录", "ERROR_CODES 含重复或无法识别的条目");
  const missing = [...catalog].filter((code) => !sdkCodes.has(code));
  const extra = [...sdkCodes].filter((code) => !catalog.has(code));
  if (missing.length || extra.length) {
    fail("SDK 错误码目录",
      `SDK 错误码目录与契约不一致：缺 ${missing.join(", ") || "无"}；多 ${extra.join(", ") || "无"}`,
    );
  }

  /* 1b. 设备出口的反向包含。/v1/devices/* 把设备生产方的码原样转发，契约把该码声明为
   * 开放 pattern（result-certainty.schema.json 的 device_mutation_failure.error），所以这些
   * 路由上的码可以不在目录里——但引擎在出口上自己写死的每一个码，SDK 都必须认识：要么是
   * 目录码，要么登记在 errors.ts 的开放码表里（给它类别和恢复动作）。目录本身不因此扩容。 */
  const openCodes = new Set();
  for (const table of OPEN_CODE_TABLES) {
    const declaration = uncommented.match(new RegExp(`\\bconst\\s+${table}\\s*=\\s*\\[([^\\]]*)\\]`));
    const literals = declaration?.[1].split(",").map(s => s.trim()).filter(Boolean)
      .map(s => s.match(/^(?:"([A-Z][A-Z0-9_]*)"|'([A-Z][A-Z0-9_]*)')$/)) || [];
    if (!declaration || literals.some(x => !x)) {
      fail("SDK 开放错误码表", `${table} 必须明确声明完整的字面量数组，无法据非字面量推断开放码集`);
      continue;
    }
    for (const literal of literals) openCodes.add(literal[1] || literal[2]);
  }
  const catalogued = [...openCodes].filter((code) => catalog.has(code));
  if (catalogued.length) {
    fail("SDK 开放错误码表", `开放码表不得收录目录码（目录码由 ERROR_CODES 负责）：${catalogued.join(", ")}`);
  }
  // 只看内联测试模块（`#[cfg(test)]` + `mod … {`）之前的出口代码；文件头的 `#[cfg(test)] mod x;`
  // 只是外部测试模块的声明，不是边界。该出口上不是错误码的大写字面量在此登记并说明它是什么（现在没有）。
  const egressSrc = readFileSync(join(root,
    options.deviceEgressFile ?? "packages/engine/crates/engine-server/src/product_device/mod.rs"), "utf8")
    .split(/#\[cfg\(test\)\]\s*\n\s*mod\s+\w+\s*\{/)[0];
  const egressCodes = new Set([...egressSrc.matchAll(/"([A-Z][A-Z0-9_]*)"/g)].map(m => m[1]));
  /* 这一问与第 1 项相互独立：它问的是"引擎出口上的码 SDK 认不认识"，参照的是磁盘上的真实目录，
   * 而不是调用方经 `read` 交给第 1 项比对的那份。一个只替换目录来验证 ERROR_CODES 的调用方，
   * 不应因此让这一问失去参照。 */
  const diskCatalog = new Set(JSON.parse(readFileSync(join(root, options.contractFile ??
    "semantic/specs/05-sdk/contracts/openapi.json"), "utf8"))["x-errors"].catalog.map(e => e.code));
  const unlisted = [...egressCodes].filter((code) => !diskCatalog.has(code) && !openCodes.has(code) && !NOT_ERROR_CODES.has(code));
  if (unlisted.length) {
    fail("SDK 开放错误码表",
      `引擎设备出口的码既不在契约目录也不在 SDK 开放码表：${unlisted.join(", ")}（在 errors.ts 登记，或先入契约目录）`,
    );
  }

  /* 2. 产品面路由全覆盖（按 operation 名） */
  const productRoutes = [];
  for (const [path, methods] of Object.entries(contract.paths)) {
    if (!path.startsWith("/v1/") && !path.startsWith("/sessions/") && path !== "/healthz") continue;
    for (const op of Object.values(methods)) {
      if (op?.operation) productRoutes.push({ path, operation: op.operation });
    }
  }
  const uncovered = productRoutes.filter((r) => !clientSrc.includes(r.operation)
    || (r.path.startsWith("/sessions/") && !clientSrc.includes(JSON.stringify(r.path))));
  if (uncovered.length) {
    fail(
      `SDK client 未覆盖契约路由（按 operation 名）：${uncovered.map((r) => `${r.path} (${r.operation})`).join("；")}`,
    );
  }

  /* 3. Wire configuration has a real schema. Types, static validation module and
   * packaged assets must be current; checking must never regenerate stale evidence. */
  const submit = contract.paths["/sessions/inputs/submit"]?.post;
  if (submit?.request?.$ref !== "next-design-schemas/sessions/submit.schema.json#/$defs/request") {
    fail("SDK 请求配置契约", "输入提交必须引用现行请求 Schema");
  }
  try {
    execFileSync(process.execPath, [join(root, "packages/engine-sdk/scripts/build-config-contract.mjs"), "--check"],
      { cwd: root, timeout: 10_000, stdio: "pipe" });
  } catch {
    fail("SDK 请求配置契约", "配置契约、生成类型、静态校验模块或发布副本不一致；先运行 SDK build，再重新验证当前输入");
  }

  return `SDK 契约一致：错误码 ${catalog.size} 个、产品面路由 ${productRoutes.length} 条全覆盖；请求配置生成物只读核对`;
}
