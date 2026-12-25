/* 异常场景：按规范看每一行有没有场景证明，以及会不会阻塞。界面文字取自 ctx.t；状态值来自地图。 */
import { esc, idLink, num, pct, stateTag, tag } from "../lib.js";

function ownerStarted(map) {
  const started = new Set(map.modules.filter((m) => m.started).map((m) => m.name));
  const owner = new Map(map.constraints.map((c) => [c.id, c.owner]));
  return (id) => started.has(owner.get(id));
}

function blocks(edge, started) {
  return !edge.scenarios.length && edge.refs.some(started);
}

function resultMark(result) {
  if (result === "pass") return tag("ok", result);
  if (result === "fail" || result === "缺测试") return tag("bad", result);
  return `<span class="state">${esc(result)}</span>`;
}

function refList(ids, byId, t) {
  if (!ids.length) return `<span class="empty">${t.none}</span>`;
  return ids
    .map((id) => {
      const c = byId.get(id);
      return `<span class="ref">${idLink(id)}${c ? ` ${stateTag(c.state)}` : ""}</span>`;
    })
    .join("");
}

function sceneList(ids, byScenario, t) {
  if (!ids.length) return `<span class="missing">${t.noScenarioProof}</span>`;
  return ids
    .map((id) => {
      const s = byScenario.get(id);
      if (!s) return `<div class="scene"><code>${esc(id)}</code></div>`;
      return `<div class="scene"><code>${esc(s.id)}</code> ${esc(s.title)} ${resultMark(s.result)}</div>`;
    })
    .join("");
}

export function render({ map, t, names }) {
  const started = ownerStarted(map);
  const byId = new Map(map.constraints.map((c) => [c.id, c]));
  const byScenario = new Map(map.scenarios.map((s) => [s.id, s]));
  const total = map.edges.length;
  const covered = map.edges.filter((e) => e.scenarios.length).length;
  const blocking = map.edges.filter((e) => blocks(e, started)).length;
  const specNames = [];
  for (const s of map.specs) if (!specNames.includes(s.name)) specNames.push(s.name);
  for (const e of map.edges) if (!specNames.includes(e.spec)) specNames.push(e.spec);
  const groups = specNames.map((name) => ({ name, rows: map.edges.filter((e) => e.spec === name) })).filter((g) => g.rows.length);

  return `
    <div class="v-edges">
      <section>
        <h2>${t.edgeScenarios}</h2>
        <div class="hero">
          ${num(total, t.edgeScenarios)}
          ${num(covered, t.provedByScenario)}
          ${num(`${pct(covered, total)}%`, t.provedRatio)}
          ${num(blocking, t.blocksWhenTouched)}
        </div>
        <div class="filters">
          <label><input class="only-gap" type="checkbox" checked> ${t.onlyGaps}</label>
          <label>${t.spec}
            <select class="by-spec">
              <option value="">${t.all}</option>
              ${groups.map((g) => `<option value="${esc(g.name)}">${esc(names.spec(g.name))}</option>`).join("")}
            </select>
          </label>
        </div>
      </section>
      ${groups
        .map((g) => {
          const proved = g.rows.filter((e) => e.scenarios.length).length;
          const width = g.rows.length ? (proved / g.rows.length) * 100 : 0;
          return `<section data-group data-spec="${esc(g.name)}">
            <h2>${esc(names.spec(g.name))}<span class="count">${t.proved} ${proved} / ${g.rows.length}</span></h2>
            <div class="proof" title="${t.proved} ${proved} / ${g.rows.length}"><i style="width:${width}%"></i></div>
            <table>
              <tr><th>${t.edgeScenarios}</th><th>${t.file}</th><th>${t.constraints}</th><th>${t.scenario}</th></tr>
              ${g.rows
                .map((e) => {
                  const has = e.scenarios.length > 0;
                  const blockingRow = blocks(e, started);
                  return `<tr data-edge data-spec="${esc(e.spec)}" data-covered="${has ? "1" : "0"}"${has ? "" : ` class="gap"`}>
                    <td class="name">${esc(e.name)}${blockingRow ? ` ${tag("bad", t.blocksWhenTouched)}` : ""}</td>
                    <td class="file"><code>${esc(e.file)}</code></td>
                    <td><div class="refs">${refList(e.refs, byId, t)}</div></td>
                    <td>${sceneList(e.scenarios, byScenario, t)}</td>
                  </tr>`;
                })
                .join("")}
            </table>
          </section>`;
        })
        .join("")}
      <p class="empty none" hidden>${t.noMatchingEdges}</p>
      <style>
        .v-edges .filters { display: flex; flex-wrap: wrap; gap: 16px 28px; align-items: center; margin-top: 16px; }
        .v-edges .filters label { display: inline-flex; gap: 8px; align-items: center; }
        .v-edges select { font: inherit; padding: 4px 8px; border: 1px solid var(--line); border-radius: 6px; background: #fff; }
        .v-edges h2 { display: flex; justify-content: space-between; align-items: baseline; gap: 12px; }
        .v-edges h2 .count { color: var(--mute); font-size: 12px; font-weight: 400; white-space: nowrap; }
        .v-edges .proof { display: flex; height: 12px; border-radius: 6px; overflow: hidden; background: var(--none); margin-bottom: 14px; }
        .v-edges .proof i { display: block; background: var(--ok); }
        .v-edges td.name, .v-edges td.file { white-space: normal; }
        .v-edges td.file code { white-space: normal; word-break: break-all; }
        .v-edges tr.gap td { background: #fdeee0; }
        .v-edges tr.gap td.name { box-shadow: inset 3px 0 0 #d9822b; }
        .v-edges .missing { color: #9a5512; font-weight: 600; }
        .v-edges .refs { display: flex; flex-wrap: wrap; gap: 6px 12px; }
        .v-edges .ref { display: inline-flex; gap: 6px; align-items: center; }
        .v-edges .scene { display: flex; flex-wrap: wrap; gap: 6px 8px; align-items: baseline; }
        .v-edges .scene + .scene { margin-top: 4px; }
      </style>
    </div>`;
}

export function mount(el) {
  const root = el.querySelector(".v-edges");
  const only = root.querySelector(".only-gap");
  const spec = root.querySelector(".by-spec");
  const rows = [...root.querySelectorAll("tr[data-edge]")];
  const groups = [...root.querySelectorAll("section[data-group]")];
  const blank = root.querySelector(".none");
  const apply = () => {
    const name = spec.value;
    for (const row of rows) {
      const hideCovered = only.checked && row.dataset.covered === "1";
      const hideSpec = name !== "" && row.dataset.spec !== name;
      row.hidden = hideCovered || hideSpec;
    }
    for (const group of groups) group.hidden = [...group.querySelectorAll("tr[data-edge]")].every((row) => row.hidden);
    blank.hidden = rows.some((row) => !row.hidden);
  };
  only.addEventListener("change", apply);
  spec.addEventListener("change", apply);
  apply();
}
