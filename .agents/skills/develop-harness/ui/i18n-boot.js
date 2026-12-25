/* 在页面绘制前就确定语言，避免先闪一帧默认语言：先读浏览器里保存的选择，没有则等服务端 /api/map 给出的默认值。 */
import { LANGS, messages } from "./i18n.js";
const KEY = "develop-harness.lang";
export const readLang = () => { try { return localStorage.getItem(KEY); } catch { return null; } };
export const saveLang = (lang) => { try { localStorage.setItem(KEY, lang); } catch { /* 存储被禁用时只对本次访问生效 */ } };
export const langButtons = (current) =>
  LANGS.map(([tag, label]) => `<button type="button" data-lang="${tag}" lang="${tag}" class="${tag === current ? "on" : ""}" aria-pressed="${tag === current}">${label}</button>`).join("");
export const applyDocumentLang = (lang) => {
  document.documentElement.lang = lang === "en" ? "en" : "zh-CN";
  document.documentElement.dataset.lang = lang;
  const t = messages(lang);
  document.title = t.title;
  document.getElementById("title").textContent = t.title;
  document.getElementById("q").placeholder = t.searchPlaceholder;
  /* #boot 只在首次计算期间存在；地图画出来后它已被替换，这时没有"正在计算"占位可更新。 */
  const boot = document.getElementById("boot");
  if (boot) boot.textContent = t.computing;
};
