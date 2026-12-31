/* 接入手册里的 Schema ↔ 规范机器契约 的一致性检查（develop-harness 扩展）。
 *
 * `docs/integration/references/schemas/` 是规范契约面向接入方的发布副本：文件拍平到一个目录，
 * 因此 `$ref` 只差相对路径前缀，结构必须与规范侧逐字相同。没有任何脚本同步这批副本，
 * 所以这里把"副本 = 规范"钉成门禁：规范改了而副本没跟上（或反过来）就阻塞。
 *
 *   1. 目录里的每个文件要么在 PAIRS 里有规范来源，要么登记在 DOCS_ONLY（手册独有的契约）；
 *      两者都不是 → 出现了未登记来源的副本，无法判断对错；
 *   2. 有规范来源的副本，规范化 `$ref`（去掉文件路径，只留文件名和片段）后必须与规范来源深度相等；
 *      此外两份文件的文本（同样只规范化 `$ref` 的路径前缀）必须逐字相同——结构相等会放过多出的逗号、
 *      键序调换和重新排版，副本是手工同步的，这些痕迹一旦留下就无人察觉；
 *   3. 登记在 DOCS_ONLY 的文件如果规范侧出现了同名契约，登记必须改成 PAIRS——否则它会一直逃过比对；
 *   4. PAIRS / DOCS_ONLY 指向的文件必须存在；
 *   5. 规范 `05-sdk/contracts/` 顶层的每份 `*.schema.json` 要么有手册副本（在 PAIRS 里），要么登记在
 *      SPEC_ONLY（有意不发布副本的契约）；两者都不是 → 新增了一份接入方看不到、也没人决定要不要发布的契约。
 *      只看顶层：`next-design-schemas/` 的各份按目录逐一登记在 PAIRS，新增时由副本那一侧带进来。
 */
import { existsSync, readdirSync } from "node:fs";
import { basename, join, sep } from "node:path";

export const proves = [];

const DOCS_DIR = "docs/integration/references/schemas";
const NDS = "semantic/specs/05-sdk/contracts/next-design-schemas";

/* 副本文件名 → 规范来源（相对仓库根目录）。 */
export const PAIRS = new Map([
  ["agent-stream.schema.json", "semantic/specs/05-sdk/contracts/agent-stream.schema.json"],
  ["archive-lifecycle.schema.json", `${NDS}/sessions/archive-lifecycle.schema.json`],
  ["background-messages.schema.json", "semantic/specs/01-foundation/contracts/background-messages.schema.json"],
  ["create.schema.json", `${NDS}/sessions/create.schema.json`],
  ["deployment-identity.schema.json", "semantic/specs/05-sdk/contracts/deployment-identity.schema.json"],
  ["devices.schema.json", `${NDS}/sessions/devices.schema.json`],
  ["fork.schema.json", `${NDS}/sessions/fork.schema.json`],
  ["hooks.schema.json", `${NDS}/sessions/hooks.schema.json`],
  ["input-receipt.schema.json", `${NDS}/sessions/input-receipt.schema.json`],
  ["mcp-timeouts.schema.json", `${NDS}/sessions/mcp-timeouts.schema.json`],
  ["mcp.schema.json", `${NDS}/sessions/mcp.schema.json`],
  ["observation.schema.json", `${NDS}/sessions/observation.schema.json`],
  ["respond.schema.json", `${NDS}/sessions/respond.schema.json`],
  ["rewind.schema.json", `${NDS}/sessions/rewind.schema.json`],
  ["skill.schema.json", `${NDS}/sessions/skill.schema.json`],
  ["state.schema.json", `${NDS}/state.schema.json`],
  ["stop.schema.json", `${NDS}/sessions/stop.schema.json`],
  ["submit.schema.json", `${NDS}/sessions/submit.schema.json`],
  ["tool-input.schema.json", `${NDS}/mcp/tool-input.schema.json`],
  ["withdraw.schema.json", `${NDS}/sessions/withdraw.schema.json`],
  ["workspaces.schema.json", `${NDS}/sessions/workspaces.schema.json`],
]);

/* 手册独有的契约：规范侧没有同名文件，不参与比对。规范侧一旦出现同名契约，检查 3 会要求改成 PAIRS。 */
export const DOCS_ONLY = new Map([
  ["hook-callback.schema.json", "Hook 回调请求与同步答复（HK-02 引用）"],
  ["tool-result.schema.json", "MCP tools/call 结果扩展（TL-27）"],
]);

/* 规范 `05-sdk/contracts/` 顶层有意不发布手册副本的契约：副本文件名 → 不发布的理由。
 * 要发布时删掉这一行并在 PAIRS 里登记来源（检查 5 随即要求副本存在）。 */
export const SPEC_ONLY = new Map([
  ["admin.schema.json", "管理接口契约：由 packages/engine-sdk/scripts/build-identity-contract.mjs 发布到 SDK 的 contracts/，接入手册按接口文字引用"],
  ["request-config.schema.json", "请求配置契约：由 packages/engine-sdk/scripts/build-config-contract.mjs 发布到 SDK 的 contracts/，接入手册按字段说明引用"],
  ["device-endpoints.schema.json", "反向 WS 设备接入契约：由 packages/device-protocol/scripts/build-contracts.mjs 发布到 device-protocol 的 contracts/（RT-09）"],
  ["result-certainty.schema.json", "结果确定性契约：被同目录 openapi.json 以 $ref 引用，随 openapi.json 一起读；engine-sdk 只在源码里引用它（src/errors.ts），不另发副本"],
]);

const SPEC_CONTRACTS_DIR = "05-sdk/contracts";

/* 副本目录是拍平的：`../mcp/tool-input.schema.json#/$defs/x` 与 `tool-input.schema.json#/$defs/x` 指同一份文件。
 * 只归一化 `$ref` 的文件部分，其余键值（含 $id、title、description）原样比对。 */
function normalize(node) {
  if (Array.isArray(node)) return node.map(normalize);
  if (node && typeof node === "object") {
    return Object.fromEntries(Object.keys(node).sort().map((key) => {
      if (key !== "$ref" || typeof node[key] !== "string") return [key, normalize(node[key])];
      const [file, ...rest] = node[key].split("#");
      return [key, (file ? basename(file) : "") + (rest.length ? "#" + rest.join("#") : "")];
    }));
  }
  return node;
}

/* 与 normalize() 同一条规则，但作用在文本上：只把 `$ref` 值里的文件路径换成文件名，其余一个字节不动。
 * 不能对解析后的对象做——JSON.parse 会丢掉空白、键序和多出的逗号，而这些正是这条断言要抓的。 */
function normalizeRefPrefixInText(text) {
  /* 只会命中真正的键：JSON 字符串值里的每个引号都写成 `\"`，所以值内部不可能出现 `"$ref"`（`$ref` 后紧跟未转义的引号）；
   * 而 `$ref` 的值本身不含未转义的引号，`[^"]*` 正好取到它的结尾。pattern 或 description 里出现的 `\"$ref\"` 不受影响。 */
  return text.replace(/("\$ref"\s*:\s*")([^"]*)(")/g, (whole, open, value, close) => {
    const [file, ...rest] = value.split("#");
    return open + (file ? basename(file) : "") + (rest.length ? "#" + rest.join("#") : "") + close;
  });
}

/* 文本不一致时，报第一处不同的行（两边各自的行号），方便对着改。 */
function firstTextLine(expected, actual) {
  const left = expected.split("\n");
  const right = actual.split("\n");
  const count = Math.max(left.length, right.length);
  for (let i = 0; i < count; i += 1) {
    if (left[i] !== right[i]) return { line: i + 1, expected: left[i], actual: right[i], expectedLines: left.length, actualLines: right.length };
  }
  return null;
}

function firstDifference(expected, actual, path = "$") {
  if (expected === actual) return null;
  if (Array.isArray(expected) && Array.isArray(actual)) {
    if (expected.length !== actual.length) return `${path}: 规范 ${expected.length} 项，副本 ${actual.length} 项`;
    for (let i = 0; i < expected.length; i += 1) {
      const hit = firstDifference(expected[i], actual[i], `${path}[${i}]`);
      if (hit) return hit;
    }
    return null;
  }
  if (expected && actual && typeof expected === "object" && typeof actual === "object") {
    for (const key of Object.keys(expected)) {
      if (!(key in actual)) return `${path}/${key}: 副本缺少规范里的这个键`;
    }
    for (const key of Object.keys(actual)) {
      if (!(key in expected)) return `${path}/${key}: 副本多出规范里没有的键`;
    }
    for (const key of Object.keys(expected)) {
      const hit = firstDifference(expected[key], actual[key], `${path}/${key}`);
      if (hit) return hit;
    }
    return null;
  }
  return `${path}: 规范 ${JSON.stringify(expected)}，副本 ${JSON.stringify(actual)}`;
}

export default function checkDocsSchemas({ root, sem, read, fail }) {
  const dir = join(root, DOCS_DIR);
  const present = new Set(existsSync(dir) ? readdirSync(dir).filter((name) => name.endsWith(".json")) : []);
  const where = "接入手册 Schema";
  if (!present.size) return fail(where, `${DOCS_DIR} 不存在或没有 JSON 文件`);

  for (const name of [...present].sort()) {
    const docsPath = `${DOCS_DIR}/${name}`;
    const source = PAIRS.get(name);
    if (!source && !DOCS_ONLY.has(name)) {
      fail(where, `${docsPath} 既没有登记规范来源，也不在 DOCS_ONLY：无法判断它是否与规范一致`);
      continue;
    }
    if (!source) continue;
    if (DOCS_ONLY.has(name)) {
      fail(where, `${docsPath} 同时登记在 PAIRS 与 DOCS_ONLY`);
      continue;
    }
    const specPath = join(root, source);
    if (!existsSync(specPath)) {
      fail(where, `${docsPath} 的规范来源不存在：${source}`);
      continue;
    }
    let docs; let spec; let docsText; let specText;
    try {
      docsText = read(join(root, docsPath));
      docs = JSON.parse(docsText);
    } catch (error) {
      fail(where, `${docsPath} 不是合法 JSON：${error.message}`);
      continue;
    }
    specText = read(specPath);
    spec = JSON.parse(specText);
    const hit = firstDifference(normalize(spec), normalize(docs));
    if (hit) fail(where, `${docsPath} 与规范 ${source} 不一致（已忽略 $ref 路径前缀）：${hit}`);
    /* 结构相等不等于文本相同：多出的逗号、调换的键序、重新排版都能通过 JSON.parse。副本必须连文本都和规范一样。 */
    const textHit = firstTextLine(normalizeRefPrefixInText(specText), normalizeRefPrefixInText(docsText));
    if (textHit) {
      fail(where, `${docsPath} 与规范 ${source} 文本不同（已忽略 $ref 路径前缀）：规范第 ${textHit.line} 行 ${JSON.stringify(textHit.expected)}，副本第 ${textHit.line} 行 ${JSON.stringify(textHit.actual)}（规范共 ${textHit.expectedLines} 行，副本共 ${textHit.actualLines} 行）`);
    }
  }

  for (const [name, source] of PAIRS) {
    if (!present.has(name)) fail(where, `登记了规范来源 ${source}，但副本 ${DOCS_DIR}/${name} 不存在`);
  }
  /* 规范侧出现同名契约后，DOCS_ONLY 必须改成 PAIRS，否则这份副本会一直逃过比对。 */
  const specContracts = [];
  const walk = (d) => {
    for (const entry of readdirSync(d, { withFileTypes: true })) {
      if (entry.name === "invariants.json") continue;
      const full = join(d, entry.name);
      if (entry.isDirectory()) walk(full);
      else if (entry.name.endsWith(".json")) specContracts.push(full);
    }
  };
  walk(join(sem, "specs"));
  for (const name of DOCS_ONLY.keys()) {
    const sameName = specContracts.filter((file) => basename(file) === name);
    // The path is spelled the way every other finding here spells it, with `/`, whatever the host's separator.
    if (sameName.length) fail(where, `${DOCS_DIR}/${name} 登记为手册独有，但规范侧已有同名契约 ${sameName.map((f) => f.slice(root.length + 1).split(sep).join("/")).join("、")}：请改为 PAIRS 并核对结构`);
  }

  /* 规范顶层新增契约时没有人决定要不要发布副本：这里要求副本或登记二选一，不让它悄悄留在规范里。 */
  const top = join(sem, "specs", SPEC_CONTRACTS_DIR);
  const published = new Set(PAIRS.keys());
  for (const name of existsSync(top) ? readdirSync(top).filter((entry) => entry.endsWith(".schema.json")).sort() : []) {
    if (published.has(name)) {
      if (SPEC_ONLY.has(name)) fail(where, `semantic/specs/${SPEC_CONTRACTS_DIR}/${name} 同时登记在 PAIRS 与 SPEC_ONLY`);
      continue;
    }
    if (!SPEC_ONLY.has(name)) {
      fail(where, `semantic/specs/${SPEC_CONTRACTS_DIR}/${name} 既没有手册副本 ${DOCS_DIR}/${name}，也不在 SPEC_ONLY：请发布副本并在 PAIRS 登记，或登记不发布的理由`);
    }
  }
  for (const name of SPEC_ONLY.keys()) {
    if (!specContracts.some((file) => join(sem, "specs", SPEC_CONTRACTS_DIR, name) === file)) {
      fail(where, `SPEC_ONLY 登记了 semantic/specs/${SPEC_CONTRACTS_DIR}/${name}，但规范侧没有这份契约：请删掉登记`);
    }
  }
  return `接入手册 Schema：${PAIRS.size} 份副本与规范一致（结构与文本都相同，仅 $ref 路径前缀不同），${DOCS_ONLY.size} 份手册独有，${SPEC_ONLY.size} 份规范独有`;
}
