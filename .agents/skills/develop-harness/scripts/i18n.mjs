/* Output language for the develop-harness CLI and UI.
 *
 * Only prose the tool prints around the data is switched here. Everything that is a contract value —
 * constraint ids, file paths, field names, status and state values pinned by schemas/semantic-map.schema.json,
 * section headings, error codes — keeps the spelling the schema and the semantic material use, in every
 * language, so the check result never depends on the selected language.
 *
 * Resolution order: --lang <tag> on the command line, then the LANG-tag env vars below, then zh-CN (the
 * language this repository's semantic material is written in). The choice is process-local: it is never
 * written to semantic/config.json, to the test results, or anywhere else that persists. */
const TAGS = ["zh-CN", "en"];

/* An environment variable that is set but empty is not a choice: the next variable in the order decides.
 * (?? alone would stop at "" and silently select the default for someone whose shell exports
 * DEVELOP_HARNESS_LANG= while LANG asks for English.) The explicit --lang value is never skipped this way. */
const set = (value) => (typeof value === "string" && value.trim() ? value : undefined);

export function resolveLang(args = [], env = process.env) {
  const at = args.indexOf("--lang");
  const fromFlag = at === -1 ? undefined : args[at + 1];
  const raw = fromFlag ?? set(env.DEVELOP_HARNESS_LANG) ?? set(env.ANYWHERE_LANG) ?? set(env.LANG);
  if (raw === undefined || raw === "C" || raw === "C.UTF-8" || raw === "POSIX") return "zh-CN";
  /* Locale spellings differ: zh_CN.UTF-8, zh-CN, en_US.UTF-8, en-GB. The explicit --lang flag must name
   * a supported tag exactly; a locale taken from the environment only has to name a supported language,
   * so an unrelated regional variant such as en-GB still selects English. */
  const [language, region] = String(raw).split(".")[0].split("_")[0].split("-");
  const exact = TAGS.includes(String(raw)) || TAGS.includes(`${language}-${region ?? ""}`.replace(/-$/, ""));
  const byLanguage = TAGS.find((tag) => tag.split("-")[0] === language);
  const tag = fromFlag !== undefined ? (exact ? TAGS.includes(String(raw)) ? String(raw) : `${language}-${region}` : undefined) : (exact || byLanguage ? (byLanguage ?? String(raw)) : undefined);
  if (tag === undefined && fromFlag === undefined) return "zh-CN";
  if (tag === undefined || !TAGS.includes(tag)) {
    throw new Error(`unsupported language "${raw}"; expected one of: ${TAGS.join(", ")}`);
  }
  return tag;
}

const ZH = {
  title: "语义地图",
  nav: { overview: "总览", modules: "模块", edges: "异常场景", graph: "关系图" },
  searchPlaceholder: "搜编号或原文，回车",
  computing: "正在计算地图…",
  noSuchPage: "没有这个页面：",
  noSuchConstraint: "没有这条约束：",
  noSuchModule: "没有这个模块：",
  mapFormat: "地图格式是",
  pageOnlyKnows: "本页面只认",
  viewLoadFailed: "视图",
  viewLoadFailedTail: "加载失败：",
  lastComputeFailed: "最近一次计算失败，下面是上一次成功的地图：",
  updated: "更新于",
  readonlyHint: "只读视图，修改请改 semantic/ 下的材料",
  gate: "门禁",
  resultsCurrent: "测试结果对应当前代码",
  resultsStale: "测试结果已过期",
  resultsNone: "没有测试结果",
  live: "实时更新中",
  liveOff: "实时连接已断开",
  stopped: "服务已停止",
  none: "无",
  abolished: "已废除",
  spec: "规范",
  file: "文件",
  section: "小节",
  owner: "归属模块",
  checks: "检查方式",
  state: "状态",
  evidence: "证据",
  noChecks: "没有检查方式",
  missingEvidence: "缺证据",
  source: "来源",
  target: "指向",
  result: "结果",
  cites: "引用的约束",
  citedBy: "被哪些约束引用",
  notInMap: "地图里没有这条约束",
  edgeScenarios: "异常场景",
  noEdgeScenarios: "没有异常场景",
  scenario: "场景",
  noScenario: "没有场景",
  issues: "问题",
  issueId: "编号",
  issueKind: "类型",
  issueTitle: "标题",
  noIssues: "没有相关问题",
  constraintsProgress: "约束落实进度",
  activeConstraints: "有效约束",
  closedRatio: "闭环比例",
  bySpec: "按规范",
  closed: "闭环",
  evidenceSurface: "证据面",
  startedModules: "已开工模块",
  edgesProved: "异常场景有场景证明",
  scenarios: "场景",
  codeDigest: "代码指纹",
  openIssues: "未解决问题",
  noOpenIssues: "没有未解决问题",
  attachedTo: "挂在",
  modulesCount: "模块",
  started: "已开工",
  progress: "进度",
  constraints: "约束",
  noModules: "没有模块",
  yes: "是",
  no: "否",
  paths: "代码路径",
  noPaths: "没有代码路径",
  allConstraints: "全部约束",
  noConstraints: "没有约束",
  text: "原文",
  openIssuesCount: "未解决问题",
  noOpenIssuesFor: "没有未解决问题",
  outgoing: "出：本模块引用的模块",
  incoming: "入：引用本模块的模块",
  module: "模块",
  count: "条数",
  proved: "已证明",
  provedByScenario: "有场景证明",
  provedRatio: "有场景证明比例",
  blocksWhenTouched: "改到会阻塞",
  onlyGaps: "只看没有场景证明的",
  all: "全部",
  noMatchingEdges: "没有符合筛选的异常场景",
  noScenarioProof: "没有场景证明",
  moduleGraph: "模块关系",
  noModulesWithConstraints: "没有带有效约束的模块",
  directedDeps: "条有向依赖；图上画出引用至少",
  strongestDeps: "最强的 10 条依赖",
  from: "从",
  to: "到",
  noCrossModuleRefs: "没有跨模块引用",
  colorClosedRatio: "颜色表示闭环比例，全闭环为绿",
  ringFailed: "橙边表示有「有证据未通过」",
  biggerMoreConstraints: "圆越大，有效约束越多",
  thickerMoreRefs: "线越粗，引用条数越多",
  arrowDirection: "箭头从引用方指向被引用方",
  searchPrompt: "请输入搜索词。可搜约束编号、约束原文、模块名、问题编号和标题。",
  noMatch: "没有匹配",
  shown: "显示",
  total: "共",
  rows: "条",
  matches: "条",
  reviewPending: "当前待核对",
  reviewPendingItems: "项",
  reviewPendingSep: "：",
  reviewReadOnly: "只读诊断；摘要是待审输入身份，不表示通过，不写入review记录。",
  reviewSource: "来源：",
  reviewBasis: "依据类别：",
  reviewOldBy: "旧by：",
  reviewOldDigest: "旧digest：",
  reviewFirstDigest: "当前首行digest：",
  reviewFullDigest: "当前全文digest：",
  noneValue: "无",
  basisNoRecord: "缺核对记录",
  basisAlgorithm: "完整多行正文算法影响",
  basisTextChange: "规范正文变更（多行时可能叠加算法影响）",
  exclusivePathChanged: "专属路径已改，该库集群证据不是当前指纹上的 pass",
  followUpItem: "待完善",
  followUpsHeading: "待完善（记录项）",
  implementationProgress: "implementation progress",
  activeWord: "active constraints",
  gateWord: "gate",
  openIssuesWord: "open issues",
  consistency: "consistent",
  inconsistenciesInTotal: "inconsistencies in total",
  graphMeta: "{modules} 个模块 · {all} 条有向依赖；图上画出引用至少 {min} 条的 {shown} 条，模块按主要约束所在的规范分区",
  groupTruncated: "{title}（显示 {shown} 条，共 {total} 条）",
  groupCount: "{title}（{count} 条）",
  constraintsLabel: "约束",
  clusterPending: "待集群验证",
  clusterPendingNote: "待集群验证（由 `npm run check` 的 scenario-evidence 阻塞；`--with-cluster=pg|mysql` 单库档不等价于完整集群档）：",
  windowsDeferred: "Windows native evidence deferred:",   // contract line shared by check.mjs and map.mjs: same spelling in every language
  posixDeferred: "POSIX native evidence deferred:",     // the mirror line, shared the same way
  /* Summaries of the project extension checks. The Chinese column repeats the exact spelling each extension
   * in semantic/checks/ returns, so --lang zh-CN prints what it always printed; check.mjs matches a summary
   * against these and rebuilds it from the same numbers in the selected language. */
  sumJournalTypes: "{n} 种流水类型",
  sumMockScenarios: "mock 场景 {total} 个（服务于语义场景 {linked} 个）",
  sumKernelDeps: "{ids} 检查内核依赖与引擎生产依赖方向",
  sumDatabaseTables: "{ids} 检查三库表职责和会话流水序号",
  sumFacilities: "{ids} 检查空闲回执、巡检、数据库时钟、消息总线和跨代理投递边界",
  sumStoreWrites: "{id} 核对 {n} 个 Rust 或建表文件的流水、派生索引和视图写入",
  sumSdkContract: "SDK 契约一致：错误码 {codes} 个、产品面路由 {routes} 条全覆盖；请求配置生成物只读核对",
  sumSdkSkipped: "规范「{spec}」不存在，跳过 SDK 契约检查",
};

const EN = {
  title: "Semantic map",
  nav: { overview: "Overview", modules: "Modules", edges: "Edge scenarios", graph: "Graph" },
  searchPlaceholder: "Search ids or text, Enter",
  computing: "Computing the map…",
  noSuchPage: "No such page: ",
  noSuchConstraint: "No such constraint: ",
  noSuchModule: "No such module: ",
  mapFormat: "Map format is",
  pageOnlyKnows: "this page only reads",
  viewLoadFailed: "View",
  viewLoadFailedTail: "failed to load: ",
  lastComputeFailed: "The latest computation failed; below is the last successful map:\n",
  updated: "Updated",
  readonlyHint: "read-only view; edit the material under semantic/",
  gate: "gates",
  resultsCurrent: "test results match the current code",
  resultsStale: "test results are stale",
  resultsNone: "no test results",
  live: "live",
  liveOff: "live connection lost",
  stopped: "service stopped",
  none: "none",
  abolished: "abolished",
  spec: "Spec",
  file: "File",
  section: "Section",
  owner: "Owning module",
  checks: "Checks",
  state: "State",
  evidence: "Evidence",
  noChecks: "No check kinds",
  missingEvidence: "missing evidence",
  source: "Source",
  target: "Target",
  result: "Result",
  cites: "References",
  citedBy: "Referenced by",
  notInMap: "not in the map",
  edgeScenarios: "Edge scenarios",
  noEdgeScenarios: "No edge scenarios",
  scenario: "Scenario",
  noScenario: "no scenario",
  issues: "Issues",
  issueId: "Id",
  issueKind: "Kind",
  issueTitle: "Title",
  noIssues: "No related issues",
  constraintsProgress: "Constraint progress",
  activeConstraints: "active constraints",
  closedRatio: "closed ratio",
  bySpec: "By spec",
  closed: "closed",
  evidenceSurface: "Evidence surface",
  startedModules: "started modules",
  edgesProved: "edge scenarios with a proving scenario",
  scenarios: "scenarios",
  codeDigest: "Code digest",
  openIssues: "Open issues",
  noOpenIssues: "No open issues",
  attachedTo: "Attached to",
  modulesCount: "modules",
  started: "started",
  progress: "progress",
  constraints: "constraints",
  noModules: "No modules",
  yes: "yes",
  no: "no",
  paths: "Code paths",
  noPaths: "No code paths",
  allConstraints: "All constraints",
  noConstraints: "No constraints",
  text: "Text",
  openIssuesCount: "open issues",
  noOpenIssuesFor: "No open issues",
  outgoing: "Out: modules this module references",
  incoming: "In: modules referencing this module",
  module: "Module",
  count: "Count",
  proved: "proved",
  provedByScenario: "proved by a scenario",
  provedRatio: "proved ratio",
  blocksWhenTouched: "blocks when touched",
  onlyGaps: "only rows without a proving scenario",
  all: "All",
  noMatchingEdges: "No edge scenario matches the filter",
  noScenarioProof: "no proving scenario",
  moduleGraph: "Module graph",
  noModulesWithConstraints: "No module has active constraints",
  directedDeps: "directed dependencies; the graph draws those with at least",
  strongestDeps: "The 10 strongest dependencies",
  from: "From",
  to: "To",
  noCrossModuleRefs: "No cross-module references",
  colorClosedRatio: "Color is the closed ratio; fully closed is green",
  ringFailed: "An orange ring marks evidence that does not pass",
  biggerMoreConstraints: "A larger circle means more active constraints",
  thickerMoreRefs: "A thicker line means more references",
  arrowDirection: "Arrows point from the referencing module to the referenced one",
  searchPrompt: "Enter a search term. Searches constraint ids, constraint text, module names, issue ids and titles.",
  noMatch: "No match",
  shown: "showing",
  total: "of",
  rows: "rows",
  matches: "rows",
  reviewPending: "Pending review",
  reviewPendingItems: "items",
  reviewPendingSep: ": ",
  reviewReadOnly: "Read-only diagnostic; the digests are the identity of the input to review, not a verdict, and nothing is written to review records.",
  reviewSource: "Source: ",
  reviewBasis: "Basis: ",
  reviewOldBy: "Previous by: ",
  reviewOldDigest: "Previous digest: ",
  reviewFirstDigest: "Current first-line digest: ",
  reviewFullDigest: "Current full-text digest: ",
  noneValue: "none",
  basisNoRecord: "no review record",
  basisAlgorithm: "full multi-line body (algorithm impact)",
  basisTextChange: "spec text changed (multi-line text may add algorithm impact)",
  exclusivePathChanged: "exclusive paths changed; this database's cluster evidence is not a pass on the current digest",
  followUpItem: "follow-up",
  followUpsHeading: "Follow-ups (recorded)",
  implementationProgress: "implementation progress",
  activeWord: "active constraints",
  gateWord: "gate",
  openIssuesWord: "open issues",
  consistency: "consistent",
  inconsistenciesInTotal: "inconsistencies in total",
  graphMeta: "{modules} modules · {all} directed dependencies; the graph draws the {shown} with at least {min} references, partitioned by each module's dominant spec",
  groupTruncated: "{title} (showing {shown} of {total})",
  groupCount: "{title} ({count})",
  constraintsLabel: "Constraints",
  clusterPending: "cluster verification pending",
  clusterPendingNote: "Cluster verification pending (blocked by scenario-evidence in `npm run check`; a single-database `--with-cluster=pg|mysql` run is not the complete cluster lane):",
  windowsDeferred: "Windows native evidence deferred:",   // contract line shared by check.mjs and map.mjs: same spelling in every language
  posixDeferred: "POSIX native evidence deferred:",     // the mirror line, shared the same way
  sumJournalTypes: "{n} journal types",
  sumMockScenarios: "{total} mock scenarios ({linked} serving a semantic scenario)",
  sumKernelDeps: "{ids} check the kernel and engine production dependency directions",
  sumDatabaseTables: "{ids} check the three database table responsibilities and the session journal sequence",
  sumFacilities: "{ids} check the idle receipt, patrol, database clock, message bus and cross-agent delivery boundaries",
  sumStoreWrites: "{id} verifies journal, derived index and view writes across {n} Rust or table-creation files",
  sumSdkContract: "SDK contract is consistent: {codes} error codes and all {routes} product routes covered; generated request configuration checked read-only",
  sumSdkSkipped: "spec \"{spec}\" does not exist; SDK contract check skipped",
};

const TABLES = { "zh-CN": ZH, en: EN };

/** The message table for a resolved language tag. */
export function messages(lang) {
  const table = TABLES[lang];
  if (!table) throw new Error(`no messages for language "${lang}"`);
  return table;
}

/** Strip `--lang <tag>` from an argument list so the remaining flags parse unchanged. */
export function withoutLangFlag(args) {
  const at = args.indexOf("--lang");
  return at === -1 ? [...args] : [...args.slice(0, at), ...args.slice(at + 2)];
}

/* The extension summaries check.mjs knows how to re-render, most specific first. A summary that matches none of
 * the Chinese templates (a project adds its own extension, or re-words one) is printed exactly as returned. */
const SUMMARY_KEYS = ["sumMockScenarios", "sumSdkContract", "sumSdkSkipped", "sumJournalTypes", "sumKernelDeps",
  "sumDatabaseTables", "sumFacilities", "sumStoreWrites"];
const NUMERIC = new Set(["n", "codes", "routes", "total", "linked"]);
const PLACEHOLDER = /\{(\w+)\}/g;
const escapeRe = (text) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
/* split() interleaves the captured placeholder names, so take only the literal text between them and escape
 * that into the pattern. Each placeholder then matches a number (numeric ones) or non-empty text. */
const templateMatcher = (template) => {
  const parts = template.split(PLACEHOLDER);
  const literals = parts.filter((_, i) => i % 2 === 0);
  const names = parts.filter((_, i) => i % 2 === 1);
  const pattern = literals.map((text, i) => escapeRe(text) + (i < names.length ? (NUMERIC.has(names[i]) ? "(\\d+)" : "(.+?)") : "")).join("");
  return new RegExp(`^${pattern}$`);
};
const fill = (template, values) => template.replace(PLACEHOLDER, (_, name) => values[name]);

/** Re-render one extension summary in the resolved language.
 *
 * `names` optionally translates a spec name the summary quotes (the skipped-SDK summary names a spec), so the
 * display name is used instead of the contract spelling. An unknown summary is returned unchanged, in every
 * language: guessing at text this table does not describe would silently misreport a check. */
export function summaryText(summary, lang, names) {
  const zh = TABLES["zh-CN"];
  for (const key of SUMMARY_KEYS) {
    const match = summary.match(templateMatcher(zh[key]));
    if (!match) continue;
    const values = {};
    [...zh[key].matchAll(PLACEHOLDER)].forEach(([, name], i) => { values[name] = match[i + 1]; });
    if (names && "spec" in values) values.spec = names.spec(values.spec);
    return lang === "zh-CN" ? summary : fill(TABLES[lang][key], values);
  }
  return summary;
}
