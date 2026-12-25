/* 总览：约束状态、按规范进度、证据面、未解决问题。界面文字取自 ctx.t；状态值来自地图。 */
import { STATES, bar, countBy, esc, idLink, num, pct, tally } from "../lib.js";

export function render({ map, t, names }) {
  const valid = map.constraints.filter((c) => c.status === "有效");
  const counts = tally(valid);
  const openIssues = map.issues.filter((i) => i.status === "未解决");
  const started = map.modules.filter((m) => m.started).length;
  const covered = map.edges.filter((e) => e.scenarios.length).length;
  const scenarioResults = countBy(map.scenarios, (s) => s.result);

  return `
    <section>
      <h2>${t.constraintsProgress}</h2>
      <div class="hero">
        ${num(valid.length, t.activeConstraints)}
        ${STATES.map((s) => num(counts[s], s)).join("")}
        ${num(`${pct(counts.闭环, valid.length)}%`, t.closedRatio)}
      </div>
      ${bar(counts, valid.length)}
      <div class="legend">${STATES.map((s) => `<span><b class="s-${s}"></b>${s}</span>`).join("")}</div>
    </section>
    <section>
      <h2>${t.bySpec}</h2>
      <div class="rows">
        ${map.specs
          .map((s) => {
            const mine = valid.filter((c) => c.spec === s.name);
            const c = tally(mine);
            return `<div>${esc(names.spec(s.name))}</div>${bar(c, mine.length)}<div class="count">${t.closed} ${c.闭环} / ${mine.length}</div>`;
          })
          .join("")}
      </div>
    </section>
    <div class="grid2">
      <section>
        <h2>${t.evidenceSurface}</h2>
        <table>
          <tr><td>${t.startedModules}</td><td>${started} / ${map.modules.length}</td></tr>
          <tr><td>${t.edgesProved}</td><td>${covered} / ${map.edges.length}</td></tr>
          <tr><td>${t.scenarios}</td><td>${map.scenarios.length} · ${Object.entries(scenarioResults).map(([k, v]) => `${esc(k)} ${v}`).join("，") || "无"}</td></tr>
          <tr><td>${t.codeDigest}</td><td><code>${esc(map.source.digest)}</code></td></tr>
        </table>
      </section>
      <section>
        <h2>${t.openIssues} ${openIssues.length}</h2>
        ${
          openIssues.length
            ? `<table><tr><th>${t.issueId}</th><th>${t.issueKind}</th><th>${t.issueTitle}</th><th>${t.attachedTo}</th></tr>${openIssues
                .map((i) => `<tr><td><code>${esc(i.id)}</code></td><td>${esc(i.kind)}</td><td>${esc(i.title)}</td><td>${i.refs.map(idLink).join(" ")}</td></tr>`)
                .join("")}</table>`
            : `<p class="empty">${t.noOpenIssues}</p>`
        }
      </section>
    </div>`;
}
