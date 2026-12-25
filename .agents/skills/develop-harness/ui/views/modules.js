/* 全部模块：已开工、落实进度和各状态的条数。界面文字取自 ctx.t；状态值来自地图。 */
import { STATES, bar, esc, href } from "../lib.js";

const open = (m) => m.states.缺证据 + m.states.有证据未通过;

export function render({ map, t, names }) {
  const rows = [...map.modules].sort((a, b) => open(b) - open(a));
  return `
    <style>.v-modules td:nth-child(3) { width: 14em; }</style>
    <section class="v-modules">
      <h2>${t.modulesCount} ${rows.length}</h2>
      ${
        rows.length
          ? `<table>
              <tr><th>${t.module}</th><th>${t.started}</th><th>${t.progress}</th>${STATES.map((s) => `<th>${s}</th>`).join("")}<th>${t.constraints}</th></tr>
              ${rows
                .map(
                  (m) => `<tr>
                    <td><a href="${href.module(m.name)}">${esc(names.module(m.name))}</a></td>
                    <td>${m.started ? t.yes : t.no}</td>
                    <td>${bar(m.states, m.constraints)}</td>
                    <td>${m.states.闭环}</td>
                    <td>${m.states.有证据未通过}</td>
                    <td>${m.states.缺证据}</td>
                    <td>${m.states.待集群验证}</td>
                    <td>${m.constraints}</td>
                  </tr>`,
                )
                .join("")}
            </table>`
          : `<p class="empty">${t.noModules}</p>`
      }
    </section>`;
}
