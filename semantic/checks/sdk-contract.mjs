/* SDK 契约检查（develop-harness 扩展）：SDK 的类型层与服务接口机器契约一一对应。
 *
 * openapi.json 的路由字段使用描述性契约；请求配置则引用可生成的 JSON Schema。
 * 本检查核对封闭错误码、设备出口错误码的反向包含、产品面路由覆盖，以及请求配置的类型、
 * 静态校验模块与发布资产是否从同一权威 schema 生成；只读检查不得顺手重生成过期产物。
 * options: { sdkDir: SDK 源码目录（相对仓库根）, spec: 规范名,
 *   deviceEgressFile: 引擎 /v1/devices/* 出口源码（相对仓库根，或绝对路径） }
 */
import { join, resolve } from "node:path";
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

/* 引擎 `LivePatch` 结构体的字段名，按声明读出。这条比对的全部价值是"不漏"，所以边界不能靠
 * `[^}]*` 之类吞到第一个 `}` 的写法：字段类型本身可以含 `}`（如常量泛型 `[u8; { N }]`），那会
 * 提前截断、丢掉其后的每个字段；`^pub(crate)` 的行首锚又会漏掉同一行的第二个字段。
 *
 * 做法：先把注释、字符串和字符字面量抹成等长空白（blankRust，保留换行），再在抹过的文本上
 * 手写配对找到与开括号配对的闭括号，并在边界内按出现顺序抽每个 `pub(crate) <name> :`。配对与
 * 抽取读的是同一份抹过的文本，所以注释或字符串里形似字段的文本（`// pub(crate) fake: u8`、
 * `#[doc = "pub(crate) fake: u8"]`）不会被当成字段——否则会多抽、报成"不在白名单"。
 * 不引入依赖。读不到结构体、或有字面量/注释/括号配不上，返回 null，由调用方报"无法比对"
 * 而不是当成零字段。 */
export function livePatchFields(source) {
  const blanked = blankRust(source);
  if (blanked === null) return null;
  source = blanked;
  /* `struct LivePatch` 与主体 `{` 之间只允许空白和一份泛型参数表（`<'a>`、`<T: Bound>`）；遇到
   * `;`、`(` 或 `where` 就不是这份声明。参数表按尖括号配对：生命周期 `'a` 不含尖括号，数 `<`/`>` 就够。 */
  const head = source.match(/\bstruct\s+LivePatch\b([^;{(]*)\{/);
  if (!head) return null;
  const generics = head[1];
  let angleDepth = 0;
  for (const char of generics) {
    if (char === "<") angleDepth += 1;
    else if (char === ">") angleDepth -= 1;
    if (angleDepth < 0) return null;
  }
  if (angleDepth !== 0 || /\bwhere\b/.test(generics)) return null;
  const bodyStart = head.index + head[0].length;
  let depth = 1;
  let index = bodyStart;
  while (index < source.length && depth > 0) {
    /* 此处只剩代码：注释与字面量已被抹掉，括号配对无需再区分它们。 */
    const char = source[index];
    if (char === "{") depth += 1;
    else if (char === "}") depth -= 1;
    index += 1;
  }
  if (depth !== 0) return null;
  const body = source.slice(bodyStart, index - 1);
  /* 字段：`pub(crate) <name> :`。不锚行首，同一行写几个就抽几个。注释与字符串已抹成空白，其中的
   * 形似字段不会命中；属性行（`#[…]`）的参数若是字面量也已被抹掉。 */
  return [...body.matchAll(/\bpub(?:\([^)]*\))?\s+([A-Za-z_]\w*)\s*:/g)].map((m) => m[1]);
}

/* 把 Rust 源文本里的注释、字符串字面量、字符字面量抹成等长空白：换行保留（行号不变，行注释才
 * 能在行尾终止），其余每个字符换成一个空格。抹掉后 `{`/`}` 的配对与字段抽取看到的只有代码。
 * 有未闭合的字面量或注释时返回 null。已覆盖：行注释、块注释（Rust 允许嵌套，按深度配对）、
 * 普通与字节字符串（`"…"`、`b"…"`，反斜杠转义）、原始字符串（`r"…"`、`br"…"`、`r#"…"#` 等
 * 任意数量 `#`）、字符字面量（`'{'`、`'\''`、`'\u{7b}'`）；生命周期 `'a` 不是字符字面量，不抹。
 * 不处理：macro 调用里的非 Rust 语法（`serde_json::json!({...})` 的括号会被当代码配对）。 */
function blankRust(source) {
  let out = "";
  let index = 0;
  const blank = (text) => text.replace(/[^\n]/g, " ");
  while (index < source.length) {
    const char = source[index];
    /* 行注释：到行尾（不含换行）。 */
    if (char === "/" && source[index + 1] === "/") {
      const end = source.indexOf("\n", index);
      const stop = end === -1 ? source.length : end;
      out += blank(source.slice(index, stop));
      index = stop;
      continue;
    }
    /* 块注释：按深度配对——外层开注释后内层再开一层，要两层闭注释才结束，整体是一个注释。 */
    if (char === "/" && source[index + 1] === "*") {
      let depth = 1;
      let cursor = index + 2;
      while (cursor < source.length && depth > 0) {
        if (source[cursor] === "/" && source[cursor + 1] === "*") { depth += 1; cursor += 2; continue; }
        if (source[cursor] === "*" && source[cursor + 1] === "/") { depth -= 1; cursor += 2; continue; }
        cursor += 1;
      }
      if (depth !== 0) return null;
      out += blank(source.slice(index, cursor));
      index = cursor;
      continue;
    }
    /* 原始字符串：`r`、`br`、`r#`、`br##`… 开头，到第一个同数量的 `"`+`#`×n 结束；内部无转义。 */
    const raw = source.slice(index).match(/^(b?r)(#*)"/);
    if (raw && !/[A-Za-z0-9_]/.test(source[index - 1] ?? "")) {
      const opener = raw[0];
      const hashes = raw[2];
      /* 从开引号之后到第一个闭合序列 `"#+` 为止：按 Rust 规则，这样的内容里不可能出现该序列，
       * 所以第一个就是闭合（`r##"a "# b"##` 里的 `"#` 对两个 `#` 的串不是闭合）。 */
      const close = source.indexOf(`"${hashes}`, index + opener.length);
      if (close === -1) return null;
      const stop = close + 1 + hashes.length;
      out += blank(source.slice(index, stop));
      index = stop;
      continue;
    }
    /* 普通与字节字符串：`"…"`、`b"…"`，反斜杠转义其后一个字符。 */
    if ((char === '"' || (char === "b" && source[index + 1] === '"'))
      && (char === '"' || !/[A-Za-z0-9_]/.test(source[index - 1] ?? ""))) {
      let cursor = char === "b" ? index + 2 : index + 1;
      while (cursor < source.length) {
        if (source[cursor] === "\\") { cursor += 2; continue; }
        if (source[cursor] === '"') break;
        cursor += 1;
      }
      if (cursor >= source.length) return null;
      out += blank(source.slice(index, cursor + 1));
      index = cursor + 1;
      continue;
    }
    /* 字符字面量：`'{'`、`'\n'`、`'\''`、`'\u{7b}'`。生命周期 `'a` 不在此列，留给代码。 */
    const length = char === "'" ? charLiteralLength(source, index) : 0;
    if (length) {
      out += blank(source.slice(index, index + length));
      index += length;
      continue;
    }
    out += char;
    index += 1;
  }
  return out;
}

/* 从 `source[at] === "'"` 起若是合法 Rust 字符字面量，返回其长度；否则返回 0（生命周期标注、
 * 标签等）。合法形态：`'x'`（任一非引号非反斜杠字符）、`'\n'`、`'\''`、`'\\'`、`'\u{7b}'`。 */
function charLiteralLength(source, at) {
  if (source[at] !== "'") return 0;
  if (source[at + 1] === "\\") {
    if (source[at + 2] === "u" && source[at + 3] === "{") {
      const close = source.indexOf("}", at + 4);
      return close === -1 || source[close + 1] !== "'" ? 0 : close + 2 - at;
    }
    return source[at + 2] === "'" ? 0 : (source[at + 3] === "'" ? 4 : 0);
  }
  const second = source[at + 1];
  return second && second !== "'" && second !== "\\" && source[at + 2] === "'" ? 3 : 0;
}

export default function checkSdkContract({ root, sem, read, options, specs, fail }) {
  const sdkDir = options.sdkDir ?? "packages/engine-sdk/src";
  const specName = options.spec ?? "服务接口";
  const spec = specs.find((s) => s.name === specName);
  if (!spec) return `规范「${specName}」不存在，跳过 SDK 契约检查`;

  const contract = JSON.parse(read(join(spec.dir, "contracts", "openapi.json")));
  const errorsSrc = read(resolve(root, options.errorsFile ?? `${sdkDir}/errors.ts`));
  const clientSrc = read(resolve(root, options.clientFile ?? `${sdkDir}/client.ts`));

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
  const egressSrc = readFileSync(resolve(root,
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

  /* 4. A live `patch` the engine can write is one the observation schema accepts. The schema closes
   * `set` (`additionalProperties: false`), so a field the engine's `LivePatch` serialises but the
   * schema omits is a frame every validating consumer rejects (the review found `label` this way:
   * three frame shapes the engine emits were INVALID). Read-only: the engine's field set must be a
   * subset of the schema's; the schema is allowed to name more. The Rust struct is the producer's
   * own declaration, so it is read as written and not inferred from what any emitter happens to send
   * today; its braces are paired by hand (see livePatchFields), so a field type containing `}` or a
   * second field on the same line is still read. */
  const livePatchSrc = readFileSync(resolve(root,
    options.livePatchFile ?? "packages/engine/crates/engine-server/src/message_bus/live.rs"), "utf8");
  const engineFields = livePatchFields(livePatchSrc);
  const schemaPath = options.observationSchemaFile ?? "semantic/specs/05-sdk/contracts/next-design-schemas/sessions/observation.schema.json";
  if (engineFields === null) {
    fail("live patch 白名单", "未在 live.rs 里找到 `pub(crate) struct LivePatch { … }` 的声明，无法据以比对");
  } else {
    if (!engineFields.length) fail("live patch 白名单", "LivePatch 没有可识别的字段（每个字段应写作 `pub(crate) <name>: <type>`）");
    const setProperties = JSON.parse(readFileSync(resolve(root, schemaPath), "utf8")).$defs?.livePatch?.properties?.patch?.properties?.set?.properties ?? {};
    const schemaFields = new Set(Object.keys(setProperties));
    const unlisted = engineFields.filter((field) => !schemaFields.has(field));
    if (unlisted.length) {
      fail("live patch 白名单",
        `引擎 LivePatch 的字段不在 observation.schema.json 的 livePatch.set.properties 白名单里：${unlisted.join(", ")}（引擎会发、按 schema 校验的接入方会拒；在规范侧与 docs 副本同步补上）`);
    }
  }

  return `SDK 契约一致：错误码 ${catalog.size} 个、产品面路由 ${productRoutes.length} 条全覆盖；请求配置生成物只读核对`;
}
