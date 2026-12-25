/* SDK 契约检查（develop-harness 扩展）：SDK 的类型层与服务接口机器契约一一对应。
 *
 * openapi.json 的路由字段使用描述性契约；请求配置则引用可生成的 JSON Schema。
 * 本检查核对封闭错误码、产品面路由覆盖，以及请求配置的类型、静态校验模块与发布资产
 * 是否从同一权威 schema 生成；只读检查不得顺手重生成过期产物。
 * options: { sdkDir: SDK 源码目录（相对仓库根）, spec: 规范名 }
 */
import { join } from "node:path";
import { execFileSync } from "node:child_process";

/* 本检查守护的约束：SDK 只依赖服务接口契约（生态层边界，README 规范分层）。 */
export const proves = ["SV-01", "SK-14"];

export default function checkSdkContract({ root, sem, read, options, specs, fail }) {
  const sdkDir = options.sdkDir ?? "packages/sdk-typescript/src";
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
    execFileSync(process.execPath, [join(root, "packages/sdk-typescript/scripts/build-config-contract.mjs"), "--check"],
      { cwd: root, timeout: 10_000, stdio: "pipe" });
  } catch {
    fail("SDK 请求配置契约", "配置契约、生成类型、静态校验模块或发布副本不一致；先运行 SDK build，再重新验证当前输入");
  }

  return `SDK 契约一致：错误码 ${catalog.size} 个、产品面路由 ${productRoutes.length} 条全覆盖；请求配置生成物只读核对`;
}
