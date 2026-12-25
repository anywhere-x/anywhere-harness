/* 搜索约束编号与原文、模块名、问题编号与标题。界面文字取自 ctx.t。 */
import { esc, href, idLink, stateTag } from "../lib.js";

const LIMIT = 100;

function group(title, list, head, row, t) {
  const shown = list.slice(0, LIMIT);
  const label = list.length > LIMIT ? t.groupTruncated.replace("{title}", title).replace("{shown}", shown.length).replace("{total}", list.length) : t.groupCount.replace("{title}", title).replace("{count}", list.length);
  const body = shown.length ? `<table><tr>${head}</tr>${shown.map(row).join("")}</table>` : `<p class="empty">${t.noMatch}</p>`;
  return `<section><h2>${label}</h2>${body}</section>`;
}

export function render({ map, params, t, names }) {
  const q = (params[0] ?? "").trim();
  if (!q) return `<p class="empty">${esc(t.searchPrompt)}</p>`;
  const needle = q.toLowerCase();
  const has = (value) => String(value).toLowerCase().includes(needle);
  const constraints = map.constraints.filter((c) => has(c.id) || has(c.text));
  const modules = map.modules.filter((m) => has(m.name) || has(names.module(m.name)));
  const issues = map.issues.filter((i) => has(i.id) || has(i.title));
  return [
    group(t.constraints, constraints, `<th>${t.issueId}</th><th>${t.state}</th><th>${t.text}</th>`, (c) => `<tr><td>${idLink(c.id)}</td><td>${stateTag(c.state)}</td><td>${esc(c.text)}</td></tr>`, t),
    group(t.module, modules, `<th>${t.module}</th><th>${t.started}</th><th>${t.constraints}</th>`, (m) => `<tr><td><a href="${href.module(m.name)}">${esc(names.module(m.name))}</a></td><td>${m.started ? t.yes : t.no}</td><td>${m.constraints}</td></tr>`, t),
    group(t.issues, issues, `<th>${t.issueId}</th><th>${t.state}</th><th>${t.issueKind}</th><th>${t.issueTitle}</th>`, (i) => `<tr><td><code>${esc(i.id)}</code></td><td>${esc(i.status)}</td><td>${esc(i.kind)}</td><td>${esc(i.title)}</td></tr>`, t),
  ].join("");
}
