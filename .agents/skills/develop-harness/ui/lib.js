/* 各视图共用的小工具；视图只读地图（semantic-map/2），不自己解析 Markdown。 */
export const FORMAT = "semantic-map/2";
export const STATES = ["闭环", "有证据未通过", "缺证据", "待集群验证"];

export const esc = (s) => String(s ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);

/* 视图之间的地址：模块名和搜索词要编码，约束编号原样。 */
export const href = {
  overview: () => "#/",
  modules: () => "#/modules",
  module: (name) => `#/module/${encodeURIComponent(name)}`,
  constraint: (id) => `#/c/${id}`,
  search: (q) => `#/search/${encodeURIComponent(q)}`,
  edges: () => "#/edges",
  graph: () => "#/graph",
};

export const idLink = (id) => `<a href="${href.constraint(id)}"><code>${esc(id)}</code></a>`;
export const moduleLink = (name) => `<a href="${href.module(name)}">${esc(name)}</a>`;

/* 显示名：英文模式下界面文字用 config.json 的英文名（由 serve.mjs 经 /api/map 的 names 字段给出），
 * 中文模式或没有英文名时原样显示。只用于给人看的文字；地址、匹配、筛选、data-* 属性一律继续用地图里的契约值
 * （模块名、规范名是约束登记表 owner 和异常场景键的拼写），这样链接和筛选在任何语言下都指向同一条数据。 */
export function displayNames(names, lang) {
  if (lang !== "en" || !names) return { spec: (name) => name, module: (name) => name };
  return {
    spec: (name) => names.spec?.[name] || name,
    module: (name) => names.module?.[name] || name,
  };
}

export function tally(list) {
  return Object.fromEntries(STATES.map((s) => [s, list.filter((c) => c.state === s).length]));
}
export function countBy(list, key) {
  return list.reduce((acc, x) => ((acc[key(x)] = (acc[key(x)] || 0) + 1), acc), {});
}
export function pct(n, total) {
  return total ? Math.round((n / total) * 100) : 0;
}
export function bar(counts, total) {
  return `<div class="bar">${STATES.map((s) => `<i class="s-${s}" style="width:${total ? (counts[s] / total) * 100 : 0}%" title="${s} ${counts[s]}"></i>`).join("")}</div>`;
}
export function num(n, label) {
  return `<div class="num">${esc(n)}<small>${esc(label)}</small></div>`;
}
export function tag(kind, text) {
  return `<span class="tag ${kind}">${esc(text)}</span>`;
}
/* 约束状态徽标；已废除的约束 state 为 null。 */
export function stateTag(state) {
  return state ? `<span class="state s-${state}">${esc(state)}</span>` : `<span class="state">已废除</span>`;
}
