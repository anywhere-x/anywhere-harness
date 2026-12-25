/* 单个模块：代码路径、名下约束、未解决问题和关联模块。界面文字取自 ctx.t；状态值来自地图。 */
import { STATES, bar, esc, href, idLink, num, stateTag } from "../lib.js";

function brief(text) {
  const head = text.split(/[。；]/)[0];
  return head.length > 60 ? `${head.slice(0, 60)}…` : head;
}

function compareConstraints(a, b) {
  const ao = a.state === "闭环" ? 1 : 0;
  const bo = b.state === "闭环" ? 1 : 0;
  return ao - bo || a.id.localeCompare(b.id);
}

function relationTable(counts, t, names) {
  const rows = [...counts.entries()].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0], "zh"));
  if (!rows.length) return `<p class="empty">${t.none}</p>`;
  return `<table><tr><th>${t.module}</th><th>${t.count}</th></tr>${rows
    .map(([name, n]) => `<tr><td><a href="${href.module(name)}">${esc(names.module(name))}</a></td><td>${n}</td></tr>`)
    .join("")}</table>`;
}

export function render({ map, params, t, names }) {
  const name = params[0];
  const mod = map.modules.find((m) => m.name === name);
  if (!mod) return `<p class="empty">${esc(t.noSuchModule)}${esc(name)}</p>`;

  const byId = new Map(map.constraints.map((c) => [c.id, c]));
  const mine = map.constraints.filter((c) => c.owner === name);
  const mineIds = new Set(mine.map((c) => c.id));
  const listed = [...mine].sort(compareConstraints);
  const out = new Map();
  for (const c of mine) {
    for (const ref of c.refs) {
      const owner = byId.get(ref)?.owner;
      if (!owner || owner === name) continue;
      out.set(owner, (out.get(owner) || 0) + 1);
    }
  }
  const incoming = new Map();
  for (const c of map.constraints) {
    if (!c.owner || c.owner === name) continue;
    for (const ref of c.refs) {
      if (!mineIds.has(ref)) continue;
      incoming.set(c.owner, (incoming.get(c.owner) || 0) + 1);
    }
  }
  const issues = map.issues.filter((i) => i.status === "未解决" && i.refs.some((id) => mineIds.has(id)));

  return `
    <style>
      .v-module .paths code { white-space: normal; overflow-wrap: anywhere; }
      .v-module td:nth-child(3), .v-module td:nth-child(4) { white-space: nowrap; }
    </style>
    <section class="v-module">
      <h2>${esc(names.module(mod.name))}</h2>
      <div class="hero">
        ${num(mod.started ? t.yes : t.no, t.started)}
        ${num(mod.constraints, t.constraints)}
        ${STATES.map((s) => num(mod.states[s], s)).join("")}
      </div>
      ${bar(mod.states, mod.constraints)}
    </section>
    <section class="v-module">
      <h2>${t.paths}</h2>
      ${mod.paths.length ? `<div class="paths">${mod.paths.map((p) => `<div><code>${esc(p)}</code></div>`).join("")}</div>` : `<p class="empty">${t.noPaths}</p>`}
    </section>
    <section class="v-module">
      <h2>${t.allConstraints} ${listed.length}</h2>
      ${
        listed.length
          ? `<table>
              <tr><th>${t.issueId}</th><th>${t.state}</th><th>${t.spec}</th><th>${t.section}</th><th>${t.text}</th></tr>
              ${listed
                .map(
                  (c) => `<tr>
                    <td>${idLink(c.id)}</td>
                    <td>${stateTag(c.state)}</td>
                    <td>${esc(names.spec(c.spec))}</td>
                    <td>${esc(c.section)}</td>
                    <td>${esc(brief(c.text))}</td>
                  </tr>`,
                )
                .join("")}
            </table>`
          : `<p class="empty">${t.noConstraints}</p>`
      }
    </section>
    <section class="v-module">
      <h2>${t.openIssuesCount} ${issues.length}</h2>
      ${
        issues.length
          ? `<table>
              <tr><th>${t.issueId}</th><th>${t.issueKind}</th><th>${t.issueTitle}</th><th>${t.attachedTo}</th></tr>
              ${issues
                .map((i) => `<tr><td><code>${esc(i.id)}</code></td><td>${esc(i.kind)}</td><td>${esc(i.title)}</td><td>${i.refs.map(idLink).join(" ")}</td></tr>`)
                .join("")}
            </table>`
          : `<p class="empty">${t.noOpenIssuesFor}</p>`
      }
    </section>
    <div class="grid2">
      <section class="v-module">
        <h2>${esc(t.outgoing)}</h2>
        ${relationTable(out, t, names)}
      </section>
      <section class="v-module">
        <h2>${esc(t.incoming)}</h2>
        ${relationTable(incoming, t, names)}
      </section>
    </div>`;
}
