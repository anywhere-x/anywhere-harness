/* Output language of the develop-harness CLI and UI: --lang resolution, the two message tables, extension
 * summaries, English display names, and the rule that the language never changes a check result or --json. */
import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { displayNames } from "../scripts/model.mjs";
import { messages, resolveLang, summaryText, withoutLangFlag } from "../scripts/i18n.mjs";

const scripts = new URL("../scripts/", import.meta.url);

/* A minimal but valid project: one spec with one constraint, so check.mjs and map.mjs run end to end. */
function project(t, { extraConfig = {}, english = true } = {}) {
  const root = mkdtempSync(join(tmpdir(), "harness-lang-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const chapter = join(root, "semantic/specs/01-probe");
  mkdirSync(join(chapter, "contracts"), { recursive: true });
  mkdirSync(join(root, "src"));
  writeFileSync(join(chapter, "README.md"), "# Probe\n\n## Rules\n\n- **AB-01** Must preserve input.\n\n## 术语表\n");
  writeFileSync(join(chapter, "contracts/invariants.json"), JSON.stringify({ title: "probe", format_version: 1, items: [
    { id: "AB-01", owner: "探测", checks: ["review"], status: "有效" },
  ] }));
  const config = {
    specs: [{ name: "探测规范", name_en: "Probe spec", dir: "01-probe" }],
    sources: ["src/**"],
    owners: { 探测: ["src/**"] },
    module_names_en: { 探测: "Probing" },
    tests: [],
    results: "results.json",
    ...extraConfig,
  };
  if (!english) {
    delete config.specs[0].name_en;
    delete config.module_names_en;
  }
  writeFileSync(join(root, "semantic/config.json"), JSON.stringify(config));
  return { root, config };
}

// The script as a path for node to run: `fileURLToPath`, not `.pathname`, which keeps a space as `%20`
// and, on Windows, carries a leading `/C:`.
const run = (script, args, root, env = {}) => spawnSync(process.execPath, [fileURLToPath(new URL(script, scripts)), ...args], {
  cwd: root, encoding: "utf8", timeout: 20000,
  env: { ...process.env, DEVELOP_HARNESS_LANG: "", ANYWHERE_LANG: "", LANG: "", ...env },
});

test("--lang resolution order and locale spellings", () => {
  const resolved = (args, env) => resolveLang(args, env);
  // --lang wins over every environment variable.
  assert.equal(resolved(["--lang", "en"], { DEVELOP_HARNESS_LANG: "zh-CN", ANYWHERE_LANG: "zh-CN", LANG: "zh_CN.UTF-8" }), "en");
  // Then DEVELOP_HARNESS_LANG, then ANYWHERE_LANG, then LANG.
  assert.equal(resolved([], { DEVELOP_HARNESS_LANG: "en", ANYWHERE_LANG: "zh-CN", LANG: "zh_CN.UTF-8" }), "en");
  assert.equal(resolved([], { ANYWHERE_LANG: "en", LANG: "zh_CN.UTF-8" }), "en");
  assert.equal(resolved([], { LANG: "en_US.UTF-8" }), "en");
  // Locale spellings: language alone, with a region, with an encoding, either separator.
  for (const locale of ["zh", "zh-CN", "zh_CN.UTF-8"]) assert.equal(resolved([], { LANG: locale }), "zh-CN", locale);
  for (const locale of ["en", "en_US.UTF-8", "en-GB", "en.UTF-8"]) assert.equal(resolved([], { LANG: locale }), "en", locale);
});

test("C, C.UTF-8, POSIX and unrecognised locales use the default language without an error", () => {
  const silent = { DEVELOP_HARNESS_LANG: "", ANYWHERE_LANG: "" };
  for (const locale of ["C", "C.UTF-8", "POSIX", "posix", "", "xx", "ru_RU.UTF-8", "zh-TW", "fr_FR"]) {
    assert.equal(resolveLang([], { ...silent, LANG: locale }), "zh-CN", `LANG=${locale}`);
  }
  // An unrecognised value in the dedicated variables is equally silent.
  for (const name of ["DEVELOP_HARNESS_LANG", "ANYWHERE_LANG"]) {
    assert.equal(resolveLang([], { ...silent, [name]: "klingon" }), "zh-CN", name);
  }
});

test("an environment variable that is set but empty does not end the resolution order", () => {
  // A shell that exports DEVELOP_HARNESS_LANG= must not silently select the default over LANG.
  const silent = { DEVELOP_HARNESS_LANG: "", ANYWHERE_LANG: "" };
  assert.equal(resolveLang([], { DEVELOP_HARNESS_LANG: "", ANYWHERE_LANG: "", LANG: "en_US.UTF-8" }), "en");
  assert.equal(resolveLang([], { DEVELOP_HARNESS_LANG: "", LANG: "en_US.UTF-8" }), "en");
  assert.equal(resolveLang([], { DEVELOP_HARNESS_LANG: "  ", ANYWHERE_LANG: "en" }), "en");
  assert.equal(resolveLang([], { DEVELOP_HARNESS_LANG: "en", ANYWHERE_LANG: "", LANG: "" }), "en");
  assert.equal(resolveLang([], { ANYWHERE_LANG: "", LANG: "en" }), "en");
  // The first variable with a value still wins, whatever it says.
  assert.equal(resolveLang([], { ...silent, ANYWHERE_LANG: "zh-CN", LANG: "en_US.UTF-8" }), "zh-CN");
  assert.equal(resolveLang([], { ...silent, DEVELOP_HARNESS_LANG: "fr", ANYWHERE_LANG: "en" }), "zh-CN");
  // Nothing set, or everything empty: the default, without an error.
  assert.equal(resolveLang([], silent), "zh-CN");
  assert.equal(resolveLang([], { ...silent, LANG: "   " }), "zh-CN");
  // Only the environment is forgiving: an explicit --lang "" is an unsupported value.
  assert.throws(() => resolveLang(["--lang", ""], {}), /unsupported language ""/);
});

test("only an explicit --lang with an unsupported value is an error", () => {
  assert.equal(resolveLang(["--lang", "en"], {}), "en");
  assert.equal(resolveLang(["--lang", "zh-CN"], {}), "zh-CN");
  for (const value of ["fr", "EN", "en-US", "en_US.UTF-8", "xx"]) {
    assert.throws(() => resolveLang(["--lang", value], {}), /unsupported language/, `--lang ${value}`);
    assert.throws(() => resolveLang(["--lang", value], {}), /expected one of: zh-CN, en/, `--lang ${value}`);
  }
  // A --lang with no value is not an explicit choice: the environment decides.
  assert.equal(resolveLang(["--lang"], {}), "zh-CN");
  assert.equal(resolveLang(["--lang"], { ANYWHERE_LANG: "en" }), "en");
});

test("--lang is removed from the argument list without disturbing the remaining flags", () => {
  assert.deepEqual(withoutLangFlag(["--json", "--lang", "en", "--all"]), ["--json", "--all"]);
  assert.deepEqual(withoutLangFlag(["--json"]), ["--json"]);
  assert.deepEqual(withoutLangFlag([]), []);
  const original = ["--lang", "en", "--json"];
  withoutLangFlag(original);
  assert.deepEqual(original, ["--lang", "en", "--json"], "the input array is not mutated");
});

test("the Chinese and English message tables carry exactly the same keys", () => {
  const zh = Object.keys(messages("zh-CN")).sort();
  const en = Object.keys(messages("en")).sort();
  assert.deepEqual(en, zh);
  assert.ok(zh.length > 100, `expected a populated table, got ${zh.length} keys`);
  // Nested tables (nav) are compared the same way.
  assert.deepEqual(Object.keys(messages("en").nav).sort(), Object.keys(messages("zh-CN").nav).sort());
  assert.throws(() => messages("fr"), /no messages for language/);
});

test("English output text contains no Chinese, and contract lines are spelled the same in both languages", () => {
  const zh = messages("zh-CN");
  const en = messages("en");
  const cjk = /[\u4e00-\u9fff]/;
  const templateKeys = /\{(\w+)\}/g;
  const keys = (text) => [...text.matchAll(templateKeys)].map((m) => m[1]).sort();
  let examined = 0;
  for (const [key, value] of Object.entries(en)) {
    if (typeof value !== "string") continue;
    examined += 1;
    assert.equal(cjk.test(value), false, `en.${key} = ${JSON.stringify(value)}`);
    assert.deepEqual(keys(value), keys(zh[key]), `en.${key} and zh.${key} use different placeholders`);
  }
  assert.equal(examined, Object.values(en).filter((v) => typeof v === "string").length);
  for (const key of ["windowsDeferred"]) assert.equal(en[key], zh[key], `${key} is a contract line`);
});

test("extension summaries are re-rendered from their numbers and round-trip unchanged in Chinese", () => {
  const names = displayNames({ specs: [{ name: "服务接口", name_en: "Service interface" }], module_names_en: {} }, "en");
  const cases = [
    ["21 种流水类型", "21 journal types"],
    ["mock 场景 10 个（服务于语义场景 1 个）", "10 mock scenarios (1 serving a semantic scenario)"],
    ["K-01 / ARC-01 检查内核依赖与引擎生产依赖方向", "K-01 / ARC-01 check the kernel and engine production dependency directions"],
    ["DB-01 / AG-03 检查三库表职责和会话流水序号", "DB-01 / AG-03 check the three database table responsibilities and the session journal sequence"],
    ["H-01 / P-05 / N-04 检查空闲回执、巡检、数据库时钟、消息总线和跨代理投递边界", "H-01 / P-05 / N-04 check the idle receipt, patrol, database clock, message bus and cross-agent delivery boundaries"],
    ["ARC-05 核对 64 个 Rust 或建表文件的流水、派生索引和视图写入", "ARC-05 verifies journal, derived index and view writes across 64 Rust or table-creation files"],
    ["SDK 契约一致：错误码 37 个、产品面路由 40 条全覆盖；请求配置生成物只读核对", "SDK contract is consistent: 37 error codes and all 40 product routes covered; generated request configuration checked read-only"],
    // Already English: left alone.
    ["evidence closure covers 4 fixture directories", "evidence closure covers 4 fixture directories"],
    ["coverage: 531 constraints marked test, 531 with evidence; 65 owners and 848/848 edge scenario rows traced", "coverage: 531 constraints marked test, 531 with evidence; 65 owners and 848/848 edge scenario rows traced"],
  ];
  for (const [chinese, english] of cases) {
    assert.equal(summaryText(chinese, "zh-CN", names), chinese, `zh round trip: ${chinese}`);
    assert.equal(summaryText(chinese, "en", names), english);
  }
  // The numbers come from the summary, not from a constant.
  assert.equal(summaryText("7 种流水类型", "en"), "7 journal types");
  assert.equal(summaryText("mock 场景 3 个（服务于语义场景 2 个）", "en"), "3 mock scenarios (2 serving a semantic scenario)");
  // A spec name quoted in a summary takes its display name.
  const skipped = "规范「服务接口」不存在，跳过 SDK 契约检查";
  assert.equal(summaryText(skipped, "zh-CN", names), skipped);
  assert.equal(summaryText(skipped, "en", names), 'spec "Service interface" does not exist; SDK contract check skipped');
  assert.equal(summaryText(skipped, "en", undefined), 'spec "服务接口" does not exist; SDK contract check skipped');
});

test("an unknown or re-worded summary is printed exactly as returned, in every language", () => {
  for (const text of ["自定义扩展：一切正常", "21 种流水类型（已校验）", "种流水类型", "ARC-05 核对 x 个文件", "", "21 journal types"]) {
    assert.equal(summaryText(text, "en"), text);
    assert.equal(summaryText(text, "zh-CN"), text);
  }
});

test("display names are taken from config, used only in English, and fall back to the contract value", () => {
  const config = { specs: [{ name: "地基", name_en: "Foundation" }, { name: "无英文" }], module_names_en: { 租约: "Lease" } };
  const en = displayNames(config, "en");
  assert.equal(en.spec("地基"), "Foundation");
  assert.equal(en.module("租约"), "Lease");
  // No entry: the contract spelling, never blank and never an exception.
  assert.equal(en.spec("无英文"), "无英文");
  assert.equal(en.spec("不存在"), "不存在");
  assert.equal(en.module("不存在"), "不存在");
  // Chinese and a missing config are the identity.
  for (const [cfg, lang] of [[config, "zh-CN"], [undefined, "en"], [{}, "en"], [null, "en"], [{ specs: [{}] }, "en"]]) {
    const names = displayNames(cfg, lang);
    assert.equal(names.spec("地基"), "地基");
    assert.equal(names.module("租约"), "租约");
  }
});

test("module_names_en must name exactly the owners, in both languages", (t) => {
  const valid = project(t);
  assert.equal(run("check.mjs", [], valid.root).status, 0);
  // A given table must cover the owners and name nothing else, and the schema rejects an empty or non-string
  // value. (The fields themselves are optional; see the test below.)
  for (const [mutate, expected] of [
    [(c) => delete c.module_names_en.探测, /module_names_en has no entry for owner "探测"/],
    [(c) => { c.module_names_en.幽灵 = "Ghost"; }, /module_names_en names "幽灵", which is not an owner/],
    [(c) => { c.module_names_en.探测 = ""; }, /module_names_en\.探测: must not be empty/],
    [(c) => { c.module_names_en.探测 = 7; }, /module_names_en\.探测: expected string, got integer/],
    // A table that is given but empty covers none of the owners.
    [(c) => { c.module_names_en = {}; }, /module_names_en has no entry for owner "探测"/],
  ]) {
    const broken = project(t);
    const config = JSON.parse(JSON.stringify(broken.config));
    mutate(config);
    writeFileSync(join(broken.root, "semantic/config.json"), JSON.stringify(config));
    for (const lang of ["zh-CN", "en"]) {
      const result = run("check.mjs", ["--lang", lang], broken.root);
      assert.equal(result.status, 1, `${lang}: expected exit 1\n${result.stdout}${result.stderr}`);
      assert.match(result.stderr, expected);
    }
  }
});

test("the language never changes a check result or the map contract", (t) => {
  const { root } = project(t);
  const results = {};
  for (const lang of ["zh-CN", "en"]) {
    const check = run("check.mjs", ["--lang", lang], root);
    const receipt = run("check.mjs", ["--json", "--lang", lang], root);
    const map = run("map.mjs", ["--json", "--lang", lang], root);
    results[lang] = { check, receipt, map };
    assert.equal(check.status, 0, `${lang}: ${check.stderr}`);
    assert.equal(receipt.status, 0, `${lang}: ${receipt.stderr}`);
    assert.equal(map.status, 0, `${lang}: ${map.stderr}`);
  }
  const [zh, en] = [results["zh-CN"], results.en];
  // The machine-readable outputs are byte-identical; only the prose summary differs.
  assert.equal(en.receipt.stdout, zh.receipt.stdout);
  assert.equal(en.map.stdout, zh.map.stdout);
  const map = JSON.parse(en.map.stdout);
  assert.equal(map.format, "semantic-map/2");
  assert.deepEqual(map.specs.map((s) => s.name), ["探测规范"]);
  assert.deepEqual(map.modules.map((m) => m.name), ["探测"]);
  assert.equal(map.constraints[0].owner, "探测");
  assert.ok(!("name_en" in map.specs[0]), "the English name is not part of the contract");
  // The summary carries the same facts in both languages.
  assert.match(zh.check.stdout, /^consistent: 1 specs, 1 files, 1 constraints, 0 edge scenarios · 0 scenarios · map matches semantic-map\/2$/m);
  assert.equal(en.check.stdout, zh.check.stdout, "a project without Chinese extensions prints the same summary");
});

test("English display names reach the readable views but never the contract", (t) => {
  const { root } = project(t);
  const en = run("map.mjs", ["--index", "--lang", "en"], root);
  assert.equal(en.status, 0, en.stderr);
  assert.match(en.stdout, /^# Probe spec \(semantic\/specs\/01-probe\)$/m);
  const zh = run("map.mjs", ["--index"], root);
  assert.equal(zh.status, 0, zh.stderr);
  assert.match(zh.stdout, /^# 探测规范 \(semantic\/specs\/01-probe\)$/m);
  // Constraint listings show the English spec and owner around the unchanged constraint text.
  const list = run("map.mjs", ["--all", "--lang", "en"], root);
  assert.match(list.stdout, /^AB-01 \(Probe spec · Probing\) /m);
  const table = run("map.mjs", [], root);
  assert.match(table.stdout, /^\| 探测 \| /m);
  const tableEn = run("map.mjs", ["--lang", "en"], root);
  assert.match(tableEn.stdout, /^\| Probing \| /m);
});

test("the environment selects the language the same way --lang does", (t) => {
  const { root } = project(t);
  const pick = (env) => run("map.mjs", [], root, env).stdout.split("\n").find((line) => /^\| (探测|Probing) \|/.test(line));
  assert.match(pick({ LANG: "en_US.UTF-8" }), /^\| Probing \| /);
  assert.match(pick({ ANYWHERE_LANG: "en", LANG: "zh_CN.UTF-8" }), /^\| Probing \| /);
  assert.match(pick({ DEVELOP_HARNESS_LANG: "zh-CN", ANYWHERE_LANG: "en" }), /^\| 探测 \| /);
  for (const locale of ["C", "C.UTF-8", "POSIX", "ru_RU.UTF-8"]) assert.match(pick({ LANG: locale }), /^\| 探测 \| /, locale);
  // --lang overrides the environment, and an unsupported --lang is the only failure.
  assert.match(run("map.mjs", ["--lang", "en"], root, { LANG: "zh_CN.UTF-8" }).stdout, /^\| Probing \| /m);
  const rejected = run("map.mjs", ["--lang", "fr"], root);
  assert.equal(rejected.status, 1);
  assert.match(rejected.stderr, /unsupported language "fr"/);
});

test("a project without English names checks, maps and stays readable in both languages", (t) => {
  // The English names are optional: adopting the skill, or an older project, must keep passing check.mjs.
  const { root } = project(t, { english: false });
  for (const lang of ["zh-CN", "en"]) {
    const check = run("check.mjs", ["--lang", lang], root);
    assert.equal(check.status, 0, `${lang}: ${check.stdout}${check.stderr}`);
    assert.doesNotMatch(check.stdout + check.stderr, /name_en|module_names_en/);
    assert.equal(run("map.mjs", ["--json", "--lang", lang], root).status, 0);
  }
  // In English the views fall back to the contract spelling, visibly, rather than blank or failing.
  const index = run("map.mjs", ["--index", "--lang", "en"], root);
  assert.equal(index.status, 0, index.stderr);
  assert.match(index.stdout, /^# 探测规范 \(semantic\/specs\/01-probe\)$/m);
  const list = run("map.mjs", ["--all", "--lang", "en"], root);
  assert.match(list.stdout, /^AB-01 \(探测规范 · 探测\) /m);
});

test("a partial English name table is reported, and only when the table is given", (t) => {
  // A spec may have name_en without module_names_en, and the reverse: neither is an error by itself.
  for (const extraConfig of [
    { specs: [{ name: "探测规范", dir: "01-probe" }] },     // no spec name_en
    { module_names_en: undefined },                          // no module table at all
  ]) {
    const { root } = project(t, { extraConfig });
    assert.equal(run("check.mjs", [], root).status, 0, JSON.stringify(extraConfig));
  }
  // A given table that does not cover the owners, or names something that is not an owner, is an inconsistency.
  for (const [table, expected] of [
    [{ 幽灵: "Ghost" }, /module_names_en has no entry for owner "探测"/],
    [{ 探测: "Probing", 幽灵: "Ghost" }, /module_names_en names "幽灵", which is not an owner/],
  ]) {
    const { root } = project(t, { extraConfig: { module_names_en: table } });
    for (const lang of ["zh-CN", "en"]) {
      const result = run("check.mjs", ["--lang", lang], root);
      assert.equal(result.status, 1, `${lang}: ${result.stdout}${result.stderr}`);
      assert.match(result.stderr, expected);
    }
  }
});
