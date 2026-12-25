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
