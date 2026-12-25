/* 页面外壳：拉取 /api/map，按地址栏 # 后的路径选视图渲染；收到 /events 通知就重新拉取并重绘当前视图。
 * 视图模块导出 render(ctx) → HTML 字符串，可选导出 mount(el, ctx) 绑定交互；ctx = { map, params, t, names }；
 * t 是当前语言的文案表（ui/i18n.js），视图只用它取界面文字；names.spec / names.module 把规范名和模块名
 * 换成当前语言的显示名，只用在给人看的文字上；其余契约值仍从 map 里原样读。 */
import { FORMAT, displayNames, esc, href, tag } from "./lib.js";
import { messages } from "./i18n.js";
import { applyDocumentLang, langButtons, readLang, saveLang } from "./i18n-boot.js";

const ROUTES = [
  [/^$/, "overview"],
  [/^modules$/, "modules"],
  [/^module\/(.+)$/, "module"],
  [/^c\/([A-Z]+-\d{2})$/, "constraint"],
  [/^search\/(.*)$/, "search"],
  [/^edges$/, "edges"],
  [/^graph$/, "graph"],
];
const NAV = [
  ["overview", href.overview(), "overview"],
  ["modules", href.modules(), "modules"],
  ["edges", href.edges(), "edges"],
  ["graph", href.graph(), "graph"],
];
let lang = readLang() ?? "zh-CN";
let t = messages(lang);
let names = null;
let langFromServer = false;
const $ = (id) => document.getElementById(id);
let data = null;
let live = false;

async function load() {
  data = await (await fetch("/api/map")).json();
  $("root").textContent = data.root;
  names = data.names;
  if (!langFromServer && readLang() === null) { langFromServer = true; lang = data.lang ?? "zh-CN"; t = messages(lang); }
  applyDocumentLang(lang);
  drawChrome();
  draw();
}

async function draw() {
  const main = $("main");
  if (!data?.map) {
    main.innerHTML = data?.error ? `<div class="error">${esc(data.error)}</div>` : `<p class="empty">${esc(t.computing)}</p>`;
    return;
  }
  const { map, error, at } = data;
  if (map.format !== FORMAT) {
    main.innerHTML = `<div class="error">${esc(t.mapFormat)} ${esc(map.format)}${lang === "en" ? "; " : "，"}${esc(t.pageOnlyKnows)} ${FORMAT}</div>`;
    return;
  }
  const results = { 当前: ["ok", t.resultsCurrent], 过期: ["bad", t.resultsStale], 无: ["bad", t.resultsNone] }[map.source.results];
  $("tags").innerHTML = [tag(map.source.gates === "pass" ? "ok" : "bad", `${t.gate} ${map.source.gates}`), tag(...results), tag(live ? "ok" : "bad", live ? t.live : t.liveOff)].join("");

  const path = decodeURIComponent(location.hash.replace(/^#\/?/, ""));
  const route = ROUTES.find(([re]) => re.test(path));
  const name = route?.[1];
  document.querySelectorAll("nav a").forEach((a) => a.classList.toggle("on", a.dataset.view === (name === "module" ? "modules" : name)));
  if (!route) {
    main.innerHTML = `<p class="empty">${esc(t.noSuchPage)}${esc(path)}</p>`;
    return;
  }
  const ctx = { map, params: path.match(route[0]).slice(1), t, names: displayNames(names, lang) };
  let view;
  try {
    view = await import(`./views/${name}.js`);
  } catch (e) {
    main.innerHTML = `<div class="error">${esc(t.viewLoadFailed)} ${esc(name)} ${esc(t.viewLoadFailedTail)}${esc(e.message)}</div>`;
    return;
  }
  const banner = error ? `<div class="error">${esc(t.lastComputeFailed)}\n${esc(error)}</div>` : "";
  main.innerHTML = banner + view.render(ctx) + `<footer>${esc(t.updated)} ${new Date(at).toLocaleString(lang === "en" ? "en" : "zh-CN")} · ${esc(t.readonlyHint)}</footer>`;
  view.mount?.(main, ctx);
}

/* 导航和语言切换器依赖当前语言：语言在首次拿到 /api/map（或用户点击切换）时才最终确定，所以每次都重画。 */
const drawChrome = () => {
  $("nav").innerHTML = NAV.map(([key, link, view]) => `<a href="${link}" data-view="${view}">${esc(t.nav[key])}</a>`).join("");
  $("lang").innerHTML = langButtons(lang);
};
$("lang").addEventListener("click", (e) => {
  const next = e.target.closest("button[data-lang]")?.dataset.lang;
  if (!next || next === lang) return;
  lang = next; t = messages(lang); saveLang(lang);
  applyDocumentLang(lang);
  drawChrome();
  draw();
});
$("search").addEventListener("submit", (e) => {
  e.preventDefault();
  location.hash = href.search($("q").value.trim());
});
window.addEventListener("hashchange", () => {
  draw();
  window.scrollTo(0, 0);
});

/* 首次绘制：浏览器里已有选择就立即生效；否则先用默认语言画出外壳，/api/map 返回后再按服务端默认值重画一次。 */
applyDocumentLang(lang ?? "zh-CN");
drawChrome();

const events = new EventSource("/events");
events.onopen = () => (live = true);
events.onerror = () => {
  live = false;
  load().catch(() => ($("tags").innerHTML = tag("bad", t.stopped)));
};
events.onmessage = () => {
  live = true;
  load();
};
