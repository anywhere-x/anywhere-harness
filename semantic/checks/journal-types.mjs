/* 流水类型注册表 ↔ 地基规范 的一致性检查（develop-harness 扩展）。
 * options: { spec: 规范名, registry: 注册表路径（相对 semantic/） }
 *
 * 契约值的权威是注册表（contracts/journal-types.json）：类型集合、提交点、写权、成对关系、view 段
 * 都从它取，不用正则从规范正文里抠句子。规范正文只通过内联契约标记参与比对——
 *   <!-- contract:<name> -->…<!-- /contract -->
 * 检查读标记里的内容，或类型目录表里的契约值列，不读句子措辞；正文是英文权威后，检查不依赖任何
 * 一种语言的句式。类型目录表的 group / commit 两列是注册表契约值的人读呈现，保留注册表的拼写。 */
import { join } from "node:path";
import { extractViewTable, renderViewTable } from "./view-table.mjs";

/* 本检查守护的约束：注册表与规范对类型集合、提交点、写权的规定一致；
 * C-05 的"哪些类型是 follow"由注册表唯一声明（提交口按它分流）；
 * DC-02 的字段必填与缺省声明只认注册表（提交口与生产方都从它取）。
 * T-10..T-12 的成对与行序关系就是注册表的 pair 声明（第 33..40 行逐一
 * 校验对称与完整性）；C-04 的提交时机是 commit.kind 声明。 */
export const proves = ["DC-05", "M-02", "TS-04", "L-07", "J-06", "C-03", "C-05", "C-09", "DC-02",
                       "T-10", "T-11", "T-12", "C-04", "V-18"];

/* 正文里名为 name 的契约标记的内容（去掉首尾空白）；没有返回 null。 */
export function contractMarker(text, name) {
  const m = text.match(new RegExp(`<!-- contract:${name} -->\\s*([\\s\\S]*?)\\s*<!-- /contract -->`));
  return m ? m[1] : null;
}

/* 一段文字里反引号包住的标识符，保持出现顺序。 */
const ticked = (s) => [...(s ?? "").matchAll(/`([^`]+)`/g)].map((m) => m[1]);

// Only inspect the declared envelope. Provider payloads and user content are opaque.
export function checkMessageContracts(byType, fail) {
  const input = byType.get("input.received")?.content;
  const kinds = input?.kind?.values;
  const expected = ["user_message", "subagent_result", "subagent_message", "background_process", "system_notice", "config_update"];
  if (input?.kind?.type !== "enum" || input.kind.required !== true || !Array.isArray(kinds)
      || kinds.length !== expected.length || !expected.every(kind => kinds.includes(kind))
      || input.title?.type !== "string" || input.title.required !== false) {
    fail("DC-05", "input.received must declare its input kind and optional title");
  }
  for (const name of ["session.created", "input.received", "model.call", "tool.ended", "context.compaction", "run.ended", "session.forked"]) {
    const field = ["session.created", "input.received"].includes(name) ? "messages" : "message";
    if (byType.get(name)?.content?.[field]?.type !== field) fail("M-02", name + " must carry kernel " + field);
  }
  for (const { type, content } of byType.values()) {
    for (const key of Object.keys(content ?? {})) {
      if (/^(?:lease|lease_token|lease_credential|credential|token)$/.test(key)) fail("L-07", type + " exposes " + key);
    }
  }
  const resolved = byType.get("tools.resolved")?.content;
  const source = resolved?.sources?.items;
  const envelope = new Set(["kind", "name", "status", "tools", "config_seq", "definition_seq", "reason", "detail"]);
  if (resolved?.sources?.type !== "array" || resolved.sources.required !== true || !resolved.mode
      || Object.keys(resolved).length !== 2 || !source || Object.keys(source).some(key => !envelope.has(key))
      || !["kind", "name", "status"].every(key => source[key]?.required === true)
      || source.kind.type !== "string" || source.tools?.type !== "array") {
    fail("TS-04", "tools.resolved must keep the source-neutral envelope and an open source kind");
  }
}

export default function checkJournalTypes({ sem, read, options, specs, defined, fail }) {
  const spec = specs.find((s) => s.name === options.spec).text;
  const registry = JSON.parse(read(join(sem, options.registry)));

  /* ---------- 注册表自身 ---------- */
  const types = registry.types;
  const byType = new Map(types.map((t) => [t.type, t]));
  checkMessageContracts(byType, fail);
  const POINTS = Object.keys(registry.vocab.commit_points);

  /* J-06：类型数就是注册表的 types.length。正文用契约标记声明同一个数；标记缺失或与注册表不一致都报错。 */
  const declaredTypeCount = contractMarker(spec, "journal-type-count");
  if (declaredTypeCount === null) fail("注册表↔规范", "规范正文缺 <!-- contract:journal-type-count --> 标记（J-06 声明的类型数）");
  else if (+declaredTypeCount !== types.length) fail("注册表↔规范", `J-06 声明 ${declaredTypeCount} 种类型，注册表 ${types.length} 种`);
  if (byType.size !== types.length) fail("注册表", "类型名有重复");
  /* V-18 的取值域（`view.context` / `view.timeline` 的封闭取值）登记在注册表
   * `vocab.view` 里：每个取值域写成一个 `{ desc, values }` 对象——desc 给人读，
   * values 是检查脚本用的封闭集合。这里只从注册表读，不再抄一份常量：抄第二份
   * 的话新增取值要改两处，且报表里说不出这个取值是什么意思。 */
  const viewValues = {};
  for (const key of ["context", "timeline"]) {
    const values = registry.vocab?.view?.[key]?.values;
    if (!Array.isArray(values) || !values.length) {
      fail("注册表", `注册表缺 vocab.view.${key}.values——${key} 的封闭取值域在那里登记一次（V-18）`);
      viewValues[key] = null;
    } else {
      viewValues[key] = values;
    }
  }
  types.forEach((t, i) => {
    if (t.order !== i + 1) fail("注册表", `${t.type} 的 order=${t.order}，应为 ${i + 1}`);
    if (![0, 1, 2, 3].includes(t.level)) fail("注册表", `${t.type} 的层级不在 0..3`);
    if (!(t.scope in registry.vocab.scope)) fail("注册表", `${t.type} 的 scope 未定义：${t.scope}`);
    if (!(t.write in registry.vocab.write)) fail("注册表", `${t.type} 的 write 未定义：${t.write}`);
    const c = t.commit || {};
    if (!(c.kind in registry.vocab.commit)) fail("注册表", `${t.type} 的 commit.kind 未定义：${c.kind}`);
    if (c.kind === "point" && !POINTS.includes(c.point)) fail("注册表", `${t.type} 的提交点未定义：${c.point}`);
    if (c.kind === "with" && !["copied_prefix", "restored_rows"].includes(c.of) && !byType.has(c.of)) fail("注册表", `${t.type} 的 commit.of 不是类型：${c.of}`);
    if (c.kind === "follow" && c.until !== "next_point" && !POINTS.includes(c.until)) fail("注册表", `${t.type} 的 commit.until 未定义：${c.until}`);
    if (t.pair?.role === "start") {
      for (const e of t.pair.ends) {
        if (byType.get(e)?.pair?.starts !== t.type) fail("注册表", `${t.type} → ${e} 的成对关系不对称`);
      }
    }
    if (t.pair?.role === "end") {
      if (!byType.get(t.pair.starts)?.pair?.ends?.includes(t.type)) fail("注册表", `${t.type} ← ${t.pair.starts} 的成对关系不对称`);
    }
    (t.rules || []).forEach((id) => defined.has(id) || fail("注册表", `${t.type} 引用了未定义的约束 ${id}`));
    /* V-18：每种类型必须声明它派生什么（view 段）。缺一条就等于"没人说过这行
     * 该不该产生上下文/时间线/代理状态改动"——折叠漏写与有意沉默无从区分。 */
    const view = t.view;
    if (!view) fail("注册表↔视图", `${t.type} 没有 view 声明（V-18：每种类型都要说清它派生什么）`);
    else {
      for (const [key, allowed] of Object.entries(viewValues)) {
        if (!allowed) continue;              /* 缺声明已在上面报过，不再逐类型重复 */
        if (!allowed.includes(view[key])) {
          fail("注册表↔视图", `${t.type}.view.${key} 取值 ${view[key]} 不在 ${allowed.join(" / ")} 里`);
        }
      }
      if (!Array.isArray(view.agent)) fail("注册表↔视图", `${t.type}.view.agent 应为数组（空数组表示不改代理状态）`);
      if (typeof view.tool_state !== "boolean") fail("注册表↔视图", `${t.type}.view.tool_state 应为布尔`);
    }
    /* DC-02：content 的字段声明本身要自洽——必填才有缺省，缺省取值要能按
     * 字段类型解析（布尔/整数），when 只用"字段=取值"或"字段=A|B"两种写法。 */
    for (const [name, f] of Object.entries(t.content || {})) {
      if (!("required" in f)) fail("注册表", `${t.type}.${name} 缺 required 声明`);
      if ("default" in f && !f.required) fail("注册表", `${t.type}.${name} 声明了 default 但不是必填——缺省只对必填字段有意义（DC-02）`);
      if ("when" in f && !/^[a-z_]+=[a-z_|]+$/.test(f.when)) fail("注册表", `${t.type}.${name} 的 when 不是"字段=取值"或"字段=A|B"：${f.when}`);
      if ("default" in f && f.type === "boolean" && typeof f.default !== "boolean") fail("注册表", `${t.type}.${name} 的 default 应为布尔`);
      if ("default" in f && f.type === "integer" && !Number.isInteger(f.default)) fail("注册表", `${t.type}.${name} 的 default 应为整数`);
    }
  });
  const usedPoints = new Set(types.filter((t) => t.commit.kind === "point").map((t) => t.commit.point));
  types.forEach((t) => {
    const lands = t.commit?.lands_at;
    if (!lands) return;
    if (!Array.isArray(lands)) fail("注册表", `${t.type} 的 commit.lands_at 应为数组`);
    else lands.forEach((point) => {
      if (!POINTS.includes(point)) fail("注册表", `${t.type} 的落点未定义：${point}`);
      else usedPoints.add(point);
    });
  });
  POINTS.forEach((p) => usedPoints.has(p) || fail("注册表", `提交点 ${p} 没有类型使用`));

  /* C-03：提交点数就是注册表 vocab.commit_points 的键数。正文用契约标记声明同一个数。 */
  const declaredPointCount = contractMarker(spec, "commit-point-count");
  if (declaredPointCount === null) fail("注册表↔规范", "规范正文缺 <!-- contract:commit-point-count --> 标记（C-03 声明的提交点数）");
  else if (+declaredPointCount !== POINTS.length) fail("注册表↔规范", `规范 C-03 声明 ${declaredPointCount} 个提交点，注册表 ${POINTS.length} 个`);

  /* C-09：每个类型的写权以注册表的 write 字段为准（取值域已在上面校验）。正文用契约标记列出"要租约"
   * 的类型前缀，这里双向对照：标记里每个前缀都命中 write=lease 的类型，且每个 write=lease 的类型都被
   * 某个前缀命中——两边说的是同一个集合。 */
  const leaseMarker = contractMarker(spec, "lease-write-prefixes");
  if (leaseMarker === null) fail("规范", "规范正文缺 <!-- contract:lease-write-prefixes --> 标记（C-09 要租约的类型前缀）");
  else {
    const pats = ticked(leaseMarker);
    if (!pats.length) fail("规范", "C-09 的租约类型标记里没有反引号包住的前缀");
    const needLease = (name) => pats.some((p) => (p.endsWith("*") ? name.startsWith(p.slice(0, -1)) : name === p));
    types.forEach((t) => {
      const want = needLease(t.type) ? "lease" : "free";
      if (t.write !== want) fail("注册表↔规范", `${t.type} 的写权是 ${t.write}，按 C-09 应为 ${want}`);
    });
    pats.forEach((p) => {
      const hits = types.some((t) => t.write === "lease" && (p.endsWith("*") ? t.type.startsWith(p.slice(0, -1)) : t.type === p));
      if (!hits) fail("注册表↔规范", `C-09 标记里的前缀 \`${p}\` 没有命中任何 write=lease 的类型`);
    });
  }

  /* ---------- views.md 的投影表 ↔ 注册表 view 段（V-18） ----------
   * 表由 view-table.mjs 渲染；这里逐字比对，手改表格会失败。查的是 views.md
   * ——规范里唯一描述"一行派生什么"的地方。 */
  /* 按标记块找那篇规范（views.md 属于「地基」，不按名字找——改了名字也不失效） */
  const viewsSpec = specs.find((s) => extractViewTable(s.text) !== null);
  if (!viewsSpec) {
    fail("注册表↔视图", "没有任何规范文件含 <!-- view-table:begin --> 标记块（投影表无处比对）");
  } else {
    const rendered = renderViewTable(registry);
    const inSpec = extractViewTable(viewsSpec.text);
    if (inSpec === null) {
      fail("注册表↔视图", "views.md 里找不到 <!-- view-table:begin --> 标记块（那张表应由 view-table.mjs 渲染）");
    } else if (inSpec.trim() !== rendered.trim()) {
      fail("注册表↔视图", "views.md 的投影表与注册表 view 段渲染结果不一致——改注册表后跑 node semantic/checks/view-table.mjs 重新生成");
    }
  }

  /* ---------- 成对规则：注册表 pair 段 ↔ 正文契约标记（T-10、T-11） ----------
   * 成对关系的权威是注册表的 pair 段。正文用两个契约标记声明同一个集合：
   *   pair-starts —— 成对的 started 类型（T-10："每个 started 恰好有一个结束"）；
   *   pair-exact  —— 逐对点名的 start → end（T-11）。
   * 这里先校验 pair 段自洽（start 的每个 end 都已注册、end 的 starts 回指它、start 至少一个 end），
   * 再把标记与 pair 段逐对比对：标记少一个或多一个都报错。不解析正文句式。 */
  const pairMarker = contractMarker(spec, "pair-starts");
  const exactMarker = contractMarker(spec, "pair-exact");
  if (pairMarker === null) fail("成对规则", "规范正文缺 <!-- contract:pair-starts --> 标记（T-10 成对的 started 类型）");
  if (exactMarker === null) fail("成对规则", "规范正文缺 <!-- contract:pair-exact --> 标记（T-11 逐对点名的成对关系）");
  const have = new Map(types.filter((t) => t.pair?.role === "start").map((t) => [t.type, [...t.pair.ends]]));
  /* pair 段自洽。 */
  types.forEach((t) => {
    if (t.pair?.role === "start") {
      if (!t.pair.ends?.length) fail("成对规则", `${t.type} 声明为成对 start 但没有结束行`);
      (t.pair.ends || []).forEach((e) => byType.has(e) || fail("成对规则", `${t.type} 的结束行 ${e} 不是注册类型`));
    }
    if (t.pair?.role === "end") {
      const s = byType.get(t.pair.starts);
      if (!s) fail("成对规则", `${t.type} 的 starts ${t.pair.starts} 不是注册类型`);
      else if (!s.pair?.ends?.includes(t.type)) fail("成对规则", `${t.type} ← ${t.pair.starts} 的成对关系不对称`);
    }
  });
  /* 两个标记都在才比对；缺的那个已在上面报过，这里不重复报。 */
  if (pairMarker !== null && exactMarker !== null) {
    /* pair-starts 标记里的类型集合必须等于注册表声明为 start 的类型集合。 */
    const declaredStarts = new Set(ticked(pairMarker));
    if (!declaredStarts.size) fail("成对规则", "pair-starts 标记里没有反引号包住的类型");
    declaredStarts.forEach((name) => {
      if (!byType.has(name)) fail("成对规则", `pair-starts 标记里的 ${name} 不是注册类型`);
      else if (!have.has(name)) fail("成对规则", `pair-starts 标记里的 ${name} 在注册表没有声明为成对 start`);
    });
    have.forEach((_, name) => declaredStarts.has(name) || fail("成对规则", `注册表声明 ${name} 成对，正文 pair-starts 标记没列（T-10）`));
    /* pair-exact 标记：每个 start → end 都必须在注册表 pair 段里。 */
    const exact = [...exactMarker.matchAll(/`([a-z_.]+)`\s*→\s*`([a-z_.]+)`/g)].map((m) => [m[1], m[2]]);
    if (!exact.length) fail("成对规则", "pair-exact 标记里没有抽到任何 start → end");
    exact.forEach(([a, b]) => {
      if (!have.get(a)?.includes(b)) fail("成对规则", `pair-exact 标记说 ${a} → ${b}，注册表 pair 段没声明（T-11）`);
    });
  }

  /* ---------- 规范的类型目录 ↔ 注册表 ----------
   * 目录表的 type / level 列与注册表逐行比对。group 与 commit 两列是注册表契约值的人读呈现
   * （vocab 的中文拼写，与 edge 表同一性质，不翻译），按注册表原值比对；说明列不参与。
   * commit 列允许在契约短语之外带补充说明，所以用"包含"——与改动前同一严格度。 */
  const rows = [...spec.matchAll(/^\| (\d+) \| `([a-z_.]+)` \| ([^|]+) \| (\d) \| ([^|]+) \|/gm)].map((m) => ({
    order: +m[1], type: m[2], group: m[3].trim(), level: +m[4], commit: m[5].trim(),
  }));
  if (rows.length !== types.length) fail("注册表↔规范", `规范类型目录 ${rows.length} 行，注册表 ${types.length} 种`);
  const ZH_POINT = registry.vocab.commit_points;
  rows.forEach((r) => {
    const t = types[r.order - 1];
    if (!t || t.type !== r.type) return fail("注册表↔规范", `第 ${r.order} 种：规范是 ${r.type}，注册表是 ${t?.type}`);
    if (t.group !== r.group) fail("注册表↔规范", `${t.type} 的组：规范「${r.group}」，注册表「${t.group}」`);
    if (t.level !== r.level) fail("注册表↔规范", `${t.type} 的层级：规范 ${r.level}，注册表 ${t.level}`);
    const c = t.commit;
    const ok =
      (c.kind === "alone" && r.commit.includes("单独")) ||
      (c.kind === "with" && r.commit.includes("同事务")) ||
      (c.kind === "point" && r.commit === ZH_POINT[c.point]) ||
      (c.kind === "follow" && r.commit.startsWith("跟随") && (c.until === "next_point" ? r.commit.includes("下一个提交点") : r.commit.includes(ZH_POINT[c.until])));
    if (!ok) fail("注册表↔规范", `${t.type} 的提交时机：规范「${r.commit}」，注册表 ${JSON.stringify(c)}`);
  });

  /* 规范里写到的类型名都必须在注册表里（允许 run.* 这样的通配和 context.compaction 这样的族名）。 */
  const FAMILIES = [...new Set(types.map((t) => t.type.split(".")[0]))];
  /* NOT_TYPES：形状像类型但不是的写法。model.max_tokens、model.extra_body
   * 是配置键，不是流水类型。规范里写到它们时在这里放行。 */
  const NOT_TYPES = new Set(["model.call", "tools.execute", "model.id", "model.name", "model.max_tokens", "model.max_retries", "model.timeout_s", "model.output_idle_timeout_s", "model.api_key", "model.input_types", "model.extra_body", "model.extra_headers", "model.response_header_forwarding", "model.provider", "devices.list.token", "hooks.auth_secret", "mcps.auth", "context.trigger_ratio", "context.window", "context.tool_result_limit", "context.tool_result_batch_limit", "context.compaction_archive_limit"]);
  const TYPE_LIKE = new RegExp(`(?<![\\w-])(${FAMILIES.join("|")})\\.([a-z_]+\\*?|\\*)`, "g");
  const known = (name) =>
    byType.has(name) ||
    NOT_TYPES.has(name) ||
    (name.endsWith("*") && types.some((t) => t.type.startsWith(name.slice(0, -1)))) ||
    types.some((t) => t.type.startsWith(name + "_"));
  const checkNames = (where, s) =>
    new Set([...s.matchAll(TYPE_LIKE)].map((m) => m[0])).forEach((n) => known(n) || fail(where, `写到的 ${n} 不是注册表里的类型`));
  specs.forEach(({ name, text }) => checkNames(name, text));

  return `${types.length} 种流水类型`;
}
