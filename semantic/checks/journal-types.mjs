/* 流水类型注册表 ↔ 地基规范 的一致性检查（develop-harness 扩展）。
 * options: { spec: 规范名, registry: 注册表路径（相对 semantic/） } */
import { join } from "node:path";
import { extractViewTable, renderViewTable } from "./view-table.mjs";

/* 本检查守护的约束：注册表与规范对类型集合、提交点、写权的规定一致；
 * C-05 的"哪些类型是 follow"由注册表唯一声明（提交口按它分流）；
 * DC-02 的字段必填与缺省声明只认注册表（提交口与生产方都从它取）。
 * T-10..T-12 的成对与行序关系就是注册表的 pair 声明（第 33..40 行逐一
 * 校验对称与完整性）；C-04 的提交时机是 commit.kind 声明。 */
export const proves = ["J-06", "C-03", "C-05", "C-09", "DC-02",
                       "T-10", "T-11", "T-12", "C-04", "V-18"];

export default function checkJournalTypes({ sem, read, options, specs, defined, fail }) {
  const spec = specs.find((s) => s.name === options.spec).text;
  const registry = JSON.parse(read(join(sem, options.registry)));

  /* ---------- 注册表自身 ---------- */
  const types = registry.types;
  const byType = new Map(types.map((t) => [t.type, t]));
  const POINTS = Object.keys(registry.vocab.commit_points);

  const typeCount = +spec.match(/\*\*J-06\*\*[^\n]*?列出的 (\d+) 种/)?.[1];
  if (types.length !== typeCount) fail("注册表↔规范", `J-06 规定 ${typeCount} 种类型，注册表 ${types.length} 种`);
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

  const pointCount = spec.match(/提交点只有(.)种/)?.[1];
  const ZH_NUM = { 七: 7, 八: 8, 九: 9 };
  if (ZH_NUM[pointCount] !== POINTS.length) fail("注册表↔规范", `规范 C-03 的提交点数（${pointCount}）与注册表（${POINTS.length}）不一致`);

  /* C-09：要租约的行按前缀列出，逐个对照。 */
  const leaseLine = spec.match(/\*\*C-09\*\*[^\n]*?必须带有效租约凭证才能写：[^（]*（([^）]+)）/);
  if (!leaseLine) fail("规范", "找不到 C-09 的租约类型列表");
  else {
    const pats = [...leaseLine[1].matchAll(/`([^`]+)`/g)].map((m) => m[1]);
    const needLease = (name) => pats.some((p) => (p.endsWith("*") ? name.startsWith(p.slice(0, -1)) : name === p));
    types.forEach((t) => {
      const want = needLease(t.type) ? "lease" : "free";
      if (t.write !== want) fail("注册表↔规范", `${t.type} 的写权是 ${t.write}，按 C-09 应为 ${want}`);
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

  /* ---------- 成对规则：T-10/T-11 的正文 ↔ 注册表 pair 段（T-10、T-11） ----------
   * 规范正文是成对关系的权威表述，注册表是它的机器形态。两边必须给出同一个
   * 集合：注册表少声明一条（不会"恰好一个结束"）、或把结束行换成另一个已注册
   * 类型，都在这里被抓住。之前这份对照是检查脚本里的手抄常量，手抄的第二份
   * 会和规范正文漂移，所以改成从正文抽。 */
  const pairSpec = spec.match(/\*\*T-10\*\*([^\n]*)\n- \*\*T-11\*\*([^\n]*)/);
  if (!pairSpec) fail("成对规则", "找不到 T-10 / T-11 的正文");
  else {
    /* T-10：「`a`、`b` 的每个 started 恰好有一个结束」——前缀名的 started 型成对；
     * 额外一句「…也可以由 `x` 结束」声明某个 started 型的第二个结束行。 */
    const t10 = pairSpec[1];
    const extra = [...t10.matchAll(/也可以由 `([a-z_.]+)` 结束/g)].map((m) => m[1]);
    /* 家族名只取「的每个 started」之前那一段；之后的句子会点名不成对的类型 */
    const families = [...t10.replace(/也可以由 `[a-z_.]+` 结束/g, "")
      .split("的每个 started")[0]
      .matchAll(/`([a-z_.]+)`/g)].map((m) => m[1]);
    /* 开始行两种拼法：`run.started` 与 `x_started` */
    const startOf = (prefix) => types
      .map((x) => x.type)
      .find((name) => name === `${prefix}.started` || name === `${prefix}_started`);
    const fromT10 = new Map();
    families.forEach((prefix) => {
      const start = startOf(prefix);
      if (!start) {
        fail("成对规则", `T-10 点名的 ${prefix} 找不到对应的 started 类型`);
        return;
      }
      const ends = byType.get(start)?.pair?.ends;
      if (!ends) fail("成对规则", `T-10 点名的 ${prefix} 没有 ${start} 的结束行声明`);
      else fromT10.set(start, [...ends]);
    });
    extra.forEach((name) => {
      const owner = [...fromT10.keys()].find((k) => k.startsWith("model."));
      if (!owner) fail("成对规则", `T-10 的「也可以由 ${name} 结束」找不到主体`);
      else if (!fromT10.get(owner).includes(name)) {
        fail("成对规则", `T-10 说 ${owner} 也可由 ${name} 结束，注册表没声明`);
      }
    });
    /* T-11：「`a` 恰好对应一个 `b`」逐对点名 */
    const fromT11 = new Map();
    for (const m of pairSpec[2].matchAll(/`([a-z_.]+)`\s*恰好对应一个\s*`([a-z_.]+)`/g)) {
      fromT11.set(m[1], [m[2]]);
    }
    if (fromT11.size === 0) fail("成对规则", "T-11 的正文里没有抽到任何成对关系");
    const want = new Map([...fromT10, ...fromT11]);
    /* 注册表：所有声明了 pair.role=start 的类型 */
    const have = new Map(types.filter((t) => t.pair?.role === "start")
                              .map((t) => [t.type, [...t.pair.ends]]));
    for (const [start, ends] of want) {
      const actual = have.get(start);
      if (!actual) fail("成对规则", `规范点名 ${start} 成对，注册表没声明`);
      else if (JSON.stringify([...actual].sort()) !== JSON.stringify([...ends].sort())) {
        fail("成对规则", `${start} 的结束行：规范 ${ends.join("、")}，注册表 ${actual.join("、")}（T-10/T-11）`);
      }
    }
    for (const start of have.keys()) {
      if (!want.has(start)) fail("成对规则", `注册表声明 ${start} 成对，规范正文没说（T-10/T-11）`);
    }
  }

  /* ---------- 规范的类型目录 ↔ 注册表 ---------- */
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
