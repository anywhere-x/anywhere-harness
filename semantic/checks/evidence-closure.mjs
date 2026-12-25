/* Declared evidence closure: fixture directories named in config must be covered by global_impact,
 * and a Rust `mod name;` that does not resolve is a broken link. Paths come only from semantic/config.json. */

import { existsSync, readFileSync, readdirSync, statSync } from "node:fs";
import { basename, dirname, join, relative } from "node:path";
import { allFiles, matchAny } from "../../.agents/skills/develop-harness/scripts/lib.mjs";

const MOD = /^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*;/;
const PATH_ATTR = /#\[\s*path\s*=\s*"([^"]+)"\s*\]/;

function walkDirs(root, directory, names, found) {
  let entries;
  try { entries = readdirSync(directory, { withFileTypes: true }); } catch { return; }
  for (const entry of entries) {
    if (!entry.isDirectory() || entry.name === "target" || entry.name === "node_modules") continue;
    const path = join(directory, entry.name);
    if (names.includes(entry.name)) found.push(relative(root, path).split("\\").join("/"));
    walkDirs(root, path, names, found);
  }
}

function moduleHome(file) {
  const base = basename(file);
  const parent = basename(dirname(file));
  const inSourceTree = file.includes("/src/");
  if (base === "lib.rs" || base === "main.rs" || base === "mod.rs" || (!inSourceTree && (parent === "tests" || parent === "examples" || parent === "benches"))) {
    return dirname(file);
  }
  return join(dirname(file), base.slice(0, -".rs".length));
}

function pathAttribute(lines, index) {
  for (let cursor = index - 1; cursor >= 0; cursor -= 1) {
    const line = lines[cursor].trim();
    if (!line || line.startsWith("//")) continue;
    if (!line.startsWith("#[")) return null;
    const match = line.match(PATH_ATTR);
    if (match) return match[1];
  }
  return null;
}

function unresolved(root, file) {
  const absolute = join(root, file);
  if (!file.endsWith(".rs") || !existsSync(absolute) || !statSync(absolute).isFile()) return [];
  const lines = readLines(absolute);
  const missing = [];
  lines.forEach((line, index) => {
    if (line.trimStart().startsWith("//")) return;
    const match = line.match(MOD);
    if (!match) return;
    const declared = pathAttribute(lines, index);
    const base = declared ? dirname(absolute) : join(root, moduleHome(file));
    const candidates = declared
      ? [join(base, declared)]
      : [join(base, `${match[1]}.rs`), join(base, match[1], "mod.rs")];
    if (!candidates.some((candidate) => existsSync(candidate) && statSync(candidate).isFile())) {
      missing.push(`${file}: mod ${match[1]}`);
    }
  });
  return missing;
}

function readLines(path) {
  return statSync(path).isFile() ? readFileSync(path, "utf8").replaceAll("\r\n", "\n").split("\n") : [];
}

export default function evidenceClosure({ root, read, fail }) {
  const config = JSON.parse(read(join(root, "semantic/config.json")));
  const evidence = config.evidence;
  if (!evidence) return;
  const globs = evidence.global_impact || [];
  const names = evidence.fixture_dir_names || [];
  const found = [];
  for (const scan of evidence.fixture_scan || []) {
    const directory = join(root, scan);
    if (existsSync(directory)) walkDirs(root, directory, names, found);
  }
  for (const directory of found) {
    const files = allFiles(root).filter((file) => file === directory || file.startsWith(`${directory}/`));
    const uncovered = (files.length ? files : [`${directory}/.keep`]).filter((file) => !matchAny(file, globs));
    if (uncovered.length) fail(directory, `全影响清单没有盖住 ${uncovered[0]}`);
  }
  const broken = [];
  for (const scan of evidence.module_scan || []) {
    for (const file of allFiles(root).filter((item) => item.startsWith(scan.replace(/\/$/, "") + "/") && item.endsWith(".rs"))) {
      broken.push(...unresolved(root, file));
    }
  }
  for (const item of broken) fail(item, "模块声明没有对应文件，该目标按全影响处理");
  return broken.length ? undefined : `evidence closure covers ${found.length} fixture directories`;
}
