/* 单条约束：原文、证据、引用、异常场景和问题。界面文字取自 ctx.t；状态值来自地图。 */
import { esc, href, idLink, stateTag } from "../lib.js";

function linkText(text, ids) {
  return esc(text).replace(/[A-Z]+-\d{2}/g, (id) => (ids.has(id) ? idLink(id) : id));
}

/* 模块链接的地址用契约名，链接文字用当前语言的显示名。 */
function moduleCell(name, t, names) {
  return name ? `<a href="${href.module(name)}">${esc(names.module(name))}</a>` : `<span class="empty">${t.none}</span>`;
}

function refRow(c, t, names) {
  return `<tr><td>${idLink(c.id)}</td><td>${stateTag(c.state)}</td><td>${moduleCell(c.owner, t, names)}</td></tr>`;
}

function refTable(items, t, names) {
  if (!items.length) return `<p class="empty">${t.none}</p>`;
  return `<table><tr><th>${t.issueId}</th><th>${t.state}</th><th>${t.module}</th></tr>${items.map((c) => refRow(c, t, names)).join("")}</table>`;
}

function outgoingTable(refs, byId, t, names) {
  if (!refs.length) return `<p class="empty">${t.none}</p>`;
  const rows = refs.map((ref) => {
    const item = byId.get(ref);
    return item ? refRow(item, t, names) : `<tr><td><code>${esc(ref)}</code></td><td class="empty" colspan="2">${t.notInMap}</td></tr>`;
  });
  return `<table><tr><th>${t.issueId}</th><th>${t.state}</th><th>${t.module}</th></tr>${rows.join("")}</table>`;
}

function scenarioBits(scenarioById, sid) {
  const s = scenarioById.get(sid);
  return s ? `<code>${esc(s.id)}</code> ${esc(s.title)} <code>${esc(s.file)}</code>` : `<code>${esc(sid)}</code>`;
}

export function render({ map, params, t, names }) {
  const id = params[0];
  const c = map.constraints.find((item) => item.id === id);
  if (!c) return `<p class="empty">${esc(t.noSuchConstraint)}${esc(id)}</p>`;

  const ids = new Set(map.constraints.map((item) => item.id));
  const byId = new Map(map.constraints.map((item) => [item.id, item]));
  const scenarioById = new Map(map.scenarios.map((s) => [s.id, s]));
  const citedBy = map.constraints.filter((item) => item.refs.includes(id));
  const edges = map.edges.filter((e) => e.refs.includes(id));
  const issues = map.issues.filter((i) => i.refs.includes(id));
  const evidence = c.checks.flatMap((check) => {
    const list = c.evidence.filter((e) => e.check === check);
    if (!list.length) return [`<tr><td><code>${esc(check)}</code></td><td class="empty" colspan="3">${t.missingEvidence}</td></tr>`];
    return list.map((e) => {
      const ref = e.source === "scenario" ? scenarioBits(scenarioById, e.ref) : `<code>${esc(e.ref)}</code>`;
      return `<tr><td><code>${esc(check)}</code></td><td>${esc(e.source)}</td><td>${ref}</td><td>${esc(e.result)}</td></tr>`;
    });
  });

  return `
    <style>
      .v-constraint .file, .v-constraint td:nth-child(3) code { white-space: normal; overflow-wrap: anywhere; }
    </style>
    <section class="v-constraint">
      <h2>${idLink(c.id)} ${stateTag(c.state)}</h2>
      <p>${linkText(c.text, ids)}</p>
      <table>
        <tr><td>${t.spec}</td><td>${esc(names.spec(c.spec))}</td></tr>
        <tr><td>${t.file}</td><td><code class="file">${esc(c.file)}</code></td></tr>
        <tr><td>${t.section}</td><td>${esc(c.section)}</td></tr>
        <tr><td>${t.owner}</td><td>${moduleCell(c.owner, t, names)}</td></tr>
        <tr><td>${t.checks}</td><td>${c.checks.length ? c.checks.map((k) => `<code>${esc(k)}</code>`).join(" ") : `<span class="empty">${t.none}</span>`}</td></tr>
        <tr><td>${t.state}</td><td>${stateTag(c.state)}</td></tr>
      </table>
    </section>
    <section class="v-constraint">
      <h2>${t.evidence}</h2>
      ${
        c.checks.length
          ? `<table><tr><th>${t.checks}</th><th>${t.source}</th><th>${t.target}</th><th>${t.result}</th></tr>${evidence.join("")}</table>`
          : `<p class="empty">${t.noChecks}</p>`
      }
    </section>
    <div class="grid2">
      <section class="v-constraint">
        <h2>${t.cites}</h2>
        ${outgoingTable(c.refs, byId, t, names)}
      </section>
      <section class="v-constraint">
        <h2>${t.citedBy}</h2>
        ${refTable(citedBy, t, names)}
      </section>
    </div>
    <section class="v-constraint">
      <h2>${t.edgeScenarios}</h2>
      ${
        edges.length
          ? `<table>
              <tr><th>${t.edgeScenarios}</th><th>${t.spec}</th><th>${t.scenario}</th></tr>
              ${edges
                .map((e) => {
                  const scenarios = e.scenarios.length
                    ? e.scenarios.map((sid) => scenarioBits(scenarioById, sid)).join("<br>")
                    : `<span class="empty">${t.noScenario}</span>`
                  return `<tr><td>${esc(e.name)}</td><td>${esc(names.spec(e.spec))}</td><td>${scenarios}</td></tr>`;
                })
                .join("")}
            </table>`
          : `<p class="empty">${t.noEdgeScenarios}</p>`
      }
    </section>
    <section class="v-constraint">
      <h2>${t.issues}</h2>
      ${
        issues.length
          ? `<table>
              <tr><th>${t.issueId}</th><th>${t.state}</th><th>${t.issueKind}</th><th>${t.issueTitle}</th></tr>
              ${issues
                .map((i) => `<tr><td><code>${esc(i.id)}</code></td><td>${esc(i.status)}</td><td>${esc(i.kind)}</td><td>${esc(i.title)}</td></tr>`)
                .join("")}
            </table>`
          : `<p class="empty">${t.noIssues}</p>`
      }
    </section>
`;
}
