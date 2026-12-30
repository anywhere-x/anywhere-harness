/* Reading logic shared by check.mjs, map.mjs and model.mjs: config, specs, scenarios, issues, test marks,
 * binding digests, code digests, schema validation. Semantic material always lives under semantic/ at the repo
 * root; the layout is in references/map.md. */
import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { existsSync, lstatSync, readdirSync, readFileSync, realpathSync, statSync } from "node:fs";
import { createRequire } from "node:module";
import { basename, dirname, isAbsolute, join, posix, relative, resolve, sep } from "node:path";

/* What counts as a constraint id is declared by the registries, not guessed from prose. The English specification
 * names standards such as UTF-16, which has the same shape as an id (letters, hyphen, two digits); a shape-based
 * pattern reads it as a reference to an undefined constraint. Where the registries exist, only prefixes they declare
 * are ids; the pattern is global, for use with matchAll. */
export function constraintIdRegex(root, sem, config) {
  const key = resolve(root);
  if (!idPrefixes.has(key)) {
    const prefixes = new Set();
    for (const spec of config.specs ?? []) {
      const path = join(sem, "specs", spec.dir, "contracts", "invariants.json");
      if (!existsSync(path)) continue;
      for (const item of JSON.parse(read(path)).items ?? []) {
        const m = /^([A-Z]{1,3})-\d{2}$/.exec(item?.id ?? "");
        if (m) prefixes.add(m[1]);
      }
    }
    idPrefixes.set(key, prefixes);
  }
  const prefixes = idPrefixes.get(key);
  // A corpus with no registry yet (a test fixture that writes only specification prose) keeps the shape-based pattern:
  // there is nothing better to go on, and loadSpecs must not require a registry it never required before.
  return prefixes.size
    ? new RegExp(`\\b(?:${[...prefixes].sort().join("|")})-\\d{2}\\b`, "g")
    : /\b[A-Z]{1,3}-\d{2}\b/g;
}
const idPrefixes = new Map();
// Git checkouts may use CRLF. Parse and fingerprint the same logical text on every host.
const normalizeNewlines = text => text.replaceAll("\r\n", "\n");
export const read = (p) => normalizeNewlines(readFileSync(p, "utf8"));
export const sha = (s) => createHash("sha256").update(s).digest("hex").slice(0, 16);
export const SEMANTIC = "semantic";
const SCHEMAS = join(import.meta.dirname, "..", "schemas");
export const loadSchema = (name) => JSON.parse(read(join(SCHEMAS, `${name}.schema.json`)));

export function loadConfig() {
  const root = resolve(process.cwd());
  const sem = join(root, SEMANTIC);
  const path = join(sem, "config.json");
  if (!existsSync(path)) {
    console.error(`cannot find ${path}: run this from the repo root`);
    process.exit(2);
  }
  return { root, sem, config: JSON.parse(read(path)) };
}

const SKIP = new Set([".git", "node_modules", ".venv", "__pycache__", ".harness", "dist", ".idea"]);
/* One suite writes a fingerprint per test file. Each fingerprint used to rescan
 * the worktree and rehash the global-impact set. The memo lives only around that
 * write: the staleness check before it still reads the worktree afresh. */
let digestMemo = null;

export function withDigestMemo(run) {
  const previous = digestMemo;
  digestMemo = new Map();
  try { return run(); }
  finally { digestMemo = previous; }
}

function memoized(key, compute) {
  if (!digestMemo) return compute();
  if (digestMemo.has(key)) return digestMemo.get(key);
  const value = compute();
  digestMemo.set(key, value);
  return value;
}
/* Git projects read only the declared source files; projects without Git are scanned by directory, skipping
 * dependencies and caches. */
export function allFiles(root) {
  return memoized(`files:${resolve(root)}`, () => listFiles(root));
}

function listFiles(root) {
  if (existsSync(join(root, ".git"))) {
    const declared = execFileSync("git", ["ls-files", "-z", "--cached", "--others", "--exclude-standard"], {
      cwd: root, encoding: "utf8",
    });
    const projectRoot = resolve(root), checkedParents = new Set([projectRoot]);
    return [...new Set(declared.split("\0").filter(Boolean))].filter((file) => {
      const path = resolve(projectRoot, file);
      if (!existsSync(path)) return false;
      // Git can enumerate files below Windows junctions instead of declaring the
      // directory link itself. Check ancestors too, caching within this scan only.
      for (let parent = dirname(path); !checkedParents.has(parent); parent = dirname(parent)) {
        if (lstatSync(parent).isSymbolicLink()) {
          throw new Error('Git 源码路径必须是文件，不支持目录链接或子模块：' + file);
        }
        checkedParents.add(parent);
      }
      if (!statSync(path).isFile()) throw new Error(`Git 源码路径必须是文件，不支持目录链接或子模块：${file}`);
      return true;
    }).sort();
  }
  const out = [];
  const walk = (dir) => {
    for (const name of readdirSync(dir)) {
      if (SKIP.has(name)) continue;
      const p = join(dir, name);
      if (statSync(p).isDirectory()) walk(p);
      else out.push(relative(root, p).split(sep).join("/"));
    }
  };
  walk(root);
  return out.sort();
}

// glob: `**/` matches zero or more directories, `**` matches content at any depth, `*` does not cross directories.
export function globToRegex(glob) {
  const esc = glob.replace(/[.+^${}()|[\]\\]/g, "\\$&");
  return new RegExp("^" + esc.replace(/\*\*\//g, "\u0000").replace(/\*\*/g, "\u0001").replace(/\*/g, "[^/]*").replace(/\u0000/g, "(?:.*/)?").replace(/\u0001/g, ".*") + "$");
}
export const matchAny = (file, globs) => globs.some((g) => globToRegex(g).test(file));
/* Every file under a directory pattern (the directory pattern itself may contain *). */
const directoryGlob = (dir) => dir + "/**/*";
/* An entry that names one file — no glob characters and a file that is in the inventory — matches
 * that file. Every other entry is a directory, possibly with wildcards in its name, and matches
 * everything under it, as before. Before this an exact file was also turned into a directory
 * pattern under itself, matched nothing, and the tests it named ran and passed inside their
 * stage but never reached `results`: the constraints they proved stayed "no evidence" however
 * many times the suite passed. An entry with a wildcard keeps the directory meaning: a pattern
 * like "packages, any segment, tests" names directories and matches what is under them, not the
 * files inside them — because that is what the repository's config and every fixture built on it
 * mean by it. */
const hasGlob = (entry) => /[*?[{]/.test(entry);
export const filesUnder = (root, dirGlobs, ext, inventory = allFiles(root)) => {
  const present = new Set(inventory);
  const exact = new Set(dirGlobs.filter((d) => !hasGlob(d) && present.has(d)));
  const patterns = dirGlobs.filter((d) => !exact.has(d)).map((d) => globToRegex(directoryGlob(d)));
  return inventory.filter((f) => (!ext || f.endsWith(ext)) && (exact.has(f) || patterns.some((re) => re.test(f))));
};

/* ---------- specs ---------- */
/* One directory per spec: README.md is the overview and each remaining .md is a chapter. Constraints, headings and
 * edge scenarios all carry the file they live in.
 * Only the English file is authoritative. A chapter's Chinese translation lives beside it as <name>.zh.md; it is
 * derived from the English text and is never loaded, so the same constraint id cannot be read twice. */
const isAuthoritativeMarkdown = (name) => name.endsWith(".md") && !isTranslation(name);
const isTranslation = (name) => name.endsWith(".zh.md");
/* Constraint bodies follow Markdown list-item boundaries. Keep their original continuation text so
 * review fingerprints and every map view cover exactly the same complete statement. Line ranges are
 * internal parsing facts; semantic-map/1 still exposes only the existing public fields. */
/* A fence delimiter and all of its code lines are literal content, never Markdown
 * headings/constraint declarations. The mask is shared by block and chapter parsing. */
function structuralLines(lines) {
  let fence = null;
  return lines.map(line => {
    const marker = line.match(/^\s*(`{3,}|~{3,})(.*)$/);
    if (fence) {
      if (marker && marker[1][0] === fence.char && marker[1].length >= fence.length && !marker[2].trim()) fence = null;
      return false;
    }
    if (marker && !(marker[1][0] === "`" && marker[2].includes("`"))) {
      fence = { char: marker[1][0], length: marker[1].length };
      return false;
    }
    return true;
  });

}

/* The whole body of an abolished constraint, in the spelling each language's files use. The registry records the
 * status separately ("已废除" in invariants.json) and check.mjs compares the two. */
const ABOLISHED_BODIES = ["已废除。", "Abolished."];

export function constraintBlocks(text, file = "") {
  text = normalizeNewlines(text);
  const lines = text.split("\n");
  const structural = structuralLines(lines);
  const startPattern = /^( {0,3})- \*\*([A-Z]{1,3}-\d{2})\*\* (.*)$/;
  const out = [];
  for (let i = 0; i < lines.length; i += 1) {
    const start = structural[i] && lines[i].match(startPattern);
    if (!start) continue;
    const indent = start[1].length;
    let end = i + 1;
    for (; end < lines.length; end += 1) {
      if (!structural[end]) continue;
      const line = lines[end];
      const nextConstraint = line.match(startPattern);
      if ((nextConstraint && nextConstraint[1].length <= indent) || /^#{1,6}\s/.test(line)) break;
      if (/^\s*$/.test(line)) {
        let next = end + 1;
        while (next < lines.length && /^\s*$/.test(lines[next])) next += 1;
        if (next === lines.length || !new RegExp(`^\\s{${indent + 1},}\\S`).test(lines[next])) break;
      } else if (line.search(/\S/) <= indent && /^(?:[-*+]\s|\d+[.)]\s|\|)/.test(line.trimStart())) break;
    }
    while (end > i + 1 && !lines[end - 1].trim()) end -= 1;
    const body = [start[3], ...lines.slice(i + 1, end)].join("\n");
    out.push({ id: start[2], text: body, file, startLine: i + 1, endLine: end,
      abolished: ABOLISHED_BODIES.includes(body.trim()) });
    i = end - 1;
  }
  return out;
}

/* Compare complete old/new blocks rather than looking for ids on +/- lines. This also handles
 * continuation-only edits, deleted blocks/files and newly added or abolished constraints. */
export function changedConstraintIds(before, after) {
  const old = new Map(constraintBlocks(before).map(c => [c.id, c.text]));
  const now = new Map(constraintBlocks(after).map(c => [c.id, c.text]));
  return [...new Set([...old.keys(), ...now.keys()])].filter(id => old.get(id) !== now.get(id));
}

export function loadSpecs(root, sem, config) {
  return memoized(`specs:${resolve(root)}`, () => (config.specs || []).map((x) => {
    const dir = join(sem, "specs", x.dir);
    const names = readdirSync(dir)
      .filter(isAuthoritativeMarkdown)
      .sort((a, b) => (a === "README.md" ? -1 : b === "README.md" ? 1 : a.localeCompare(b)));
    const files = [];
    const constraints = [];
    const edges = [];
    // every registry, not only this spec's: an edge row may cite another module's constraint
    const idInEdge = constraintIdRegex(root, sem, config);
    for (const name of names) {
      const file = relative(root, join(dir, name)).split(sep).join("/");
      const text = read(join(dir, name));
      const blocks = new Map(constraintBlocks(text, file).map(c => [c.startLine, c]));
      let h2 = "";
      let h3 = "";
      let inEdge = false;
      const sections = [];
      const lines = text.split("\n");
      const structural = structuralLines(lines);
      lines.forEach((line, index) => {
        if (!structural[index]) return;
        const h = line.match(/^(#{2,3}) (.+)$/);
        if (h) {
          if (h[1] === "##") [h2, h3] = [h[2], ""];
          else h3 = h[2];
          if (h[1] === "##") sections.push(h[2]);
          inEdge = h2 === "异常和边界场景";
          return;
        }
        const c = blocks.get(index + 1);
        if (c) constraints.push({ ...c, section: h3 ? `${h2} / ${h3}` : h2 });
        if (inEdge && line.startsWith("|") && !/^\|\s*-/.test(line)) {
          const cells = line.split("|").slice(1, -1).map((s) => s.trim());
          if (cells[0] !== "场景") edges.push({ name: cells[0], file, refs: [...(cells.at(-1) || "").matchAll(idInEdge)].map((m) => m[0]) });
        }
      });
      files.push({ file, name, title: text.match(/^# (.+)$/m)?.[1] || "", text, sections });
    }
    const invPath = join(dir, "contracts", "invariants.json");
    return { ...x, dir, files, text: files.map((f) => f.text).join("\n"), invPath, invariants: JSON.parse(read(invPath)), constraints, edges };
  }));
}

/* ---------- Front Matter: only `key: value` and `key: [a, b]`; anything after `#` is a comment ---------- */
export function parseFrontMatter(src) {
  src = normalizeNewlines(src);
  const m = src.match(/^---\n([\s\S]*?)\n---\n([\s\S]*)$/);
  const meta = {};
  (m?.[1] || "").split("\n").forEach((line) => {
    const kv = line.replace(/\s+#.*$/, "").match(/^(\w+):\s*(.*)$/);
    if (!kv) return;
    const v = kv[2].trim();
    meta[kv[1]] = v.startsWith("[") ? v.slice(1, -1).split(",").map((s) => s.trim()).filter(Boolean) : v;
  });
  return { meta, body: m?.[2] || "", hasFrontMatter: !!m };
}
const loadFrontMatterFiles = (root, files) =>
  files.map((file) => ({ file, ...parseFrontMatter(read(join(root, file))) }));

/* ---------- scenario stories and issues ---------- */
function scenarioFileMatcher() {
  const directory = globToRegex(directoryGlob(`${SEMANTIC}/scenarios`));
  // Only the English story is a scenario. <id>.zh.md is its derived translation: loading it would report the same
  // id twice, and it never takes part in a fingerprint.
  return (file) => isAuthoritativeMarkdown(file) && !file.endsWith("/README.md") && directory.test(file);
}

export function loadScenarios(root, inventory) {
  if (inventory !== undefined) return loadFrontMatterFiles(root, inventory.filter(scenarioFileMatcher()));
  return memoized(`scenarios:${resolve(root)}`, () => loadFrontMatterFiles(root, allFiles(root).filter(scenarioFileMatcher())));
}
export const loadIssues = (root) => loadFrontMatterFiles(root,
  filesUnder(root, [`${SEMANTIC}/issues`], ".md").filter((f) => /\/Q-\d{4}\.md$/.test(f)));

/* ---------- test marks: @proves <ids…> and @scenario <id>@<binding digest> ---------- */
export function loadMarks(root, config, inventory) {
  const proves = [];
  const scenarios = [];
  filesUnder(root, config.tests || [], undefined, inventory).forEach((file) => {
    const src = read(join(root, file));
    for (const m of src.matchAll(/@proves((?:[ \t]+[A-Z]{1,3}-\d{2})+)/g)) proves.push({ file, ids: m[1].trim().split(/\s+/) });
    for (const m of src.matchAll(/@scenario((?:[ \t]+[a-z0-9]+(?:-[a-z0-9]+)*(?:@[0-9a-fA-F]+)?)+)/g)) {
      scenarios.push({ file, bindings: m[1].trim().split(/\s+/).filter(Boolean).map(parseScenarioBinding) });
    }
  });
  return { proves, scenarios };
}

function parseScenarioBinding(token) {
  const m = token.match(/^([a-z0-9]+(?:-[a-z0-9]+)*)(?:@([0-9a-fA-F]+))?$/);
  return { id: m[1], digest: m[2] ? m[2].toLowerCase() : null };
}

/* Binding digest. The hash matches the manual-review text digest: the first 16 hex characters of sha256 (sha).
 * There are exactly three parts, separated by a line containing only ---:
 *   1. the front matter proves, sorted by id, one per line;
 *   2. the body's When section ("## 经过", or "## When" in an English story);
 *   3. the body's Then section ("## 应该看到", or "## Then" in an English story).
 * A section starts at its heading line and runs to the next level-2 heading, excluding trailing blank lines.
 * Preconditions, the title, the glossary and other sections do not take part.
 * The story sections may be written under either language's heading (check.mjs keeps the one canonical order).
 * The digest is defined on the authoritative English story: a translation is never loaded, so its wording cannot
 * change a binding. */
const STORY_SECTION_HEADINGS = { 经过: ["经过", "When"], 应该看到: ["应该看到", "Then"] };
export function scenarioBindingDigest({ meta, body }) {
  const proves = [...(Array.isArray(meta?.proves) ? meta.proves : [])].map(String).sort().join("\n");
  const course = storySection(body || "", ...STORY_SECTION_HEADINGS.经过);
  const expect = storySection(body || "", ...STORY_SECTION_HEADINGS.应该看到);
  return sha(`${proves}\n---\n${course}\n---\n${expect}`);
}

function headingName(line) {
  const m = line.match(/^## ([^#\s].*)$/);
  return m ? m[1].trim() : null;
}

function storySection(body, ...names) {
  const lines = body.split("\n");
  const start = lines.findIndex((line) => names.includes(headingName(line)));
  if (start < 0) return "";
  let end = lines.findIndex((line, i) => i > start && headingName(line) !== null);
  if (end < 0) end = lines.length;
  while (end > start && lines[end - 1].trim() === "") end -= 1;
  return lines.slice(start, end).join("\n");
}

/* The bindings whose digest matches the current story. scenario id → test files (deduplicated, in mark order).
 * A missing digest, a mismatched digest or a missing scenario is left out. The semantic map and the coverage
 * check both use only this, so evidence is defined in exactly one place. */
export function scenarioTests(marks, stories) {
  const digestOf = new Map();
  for (const story of stories) {
    if (!story.hasFrontMatter || !story.meta?.id) continue;
    digestOf.set(story.meta.id, scenarioBindingDigest(story));
  }
  const out = new Map();
  for (const mark of marks.scenarios) {
    for (const binding of mark.bindings) {
      const current = digestOf.get(binding.id);
      if (!current || binding.digest !== current) continue;
      const list = out.get(binding.id) || [];
      if (!list.includes(mark.file)) list.push(mark.file);
      out.set(binding.id, list);
    }
  }
  return out;
}

// A missing or inapplicable file leaves the scenario incomplete, unless another file failed.
export function scenarioResult(files, results, notApplicable) {
  const verdicts = files.map((file) => Object.hasOwn(notApplicable ?? {}, file) ? undefined : results?.[`test:${file}`]);
  if (verdicts.includes("fail")) return "fail";
  if (verdicts.length && verdicts.every((verdict) => verdict === "pass")) return "pass";
  return undefined;
}

export async function loadExtensions(sem, config) {
  const out = [];
  for (const ext of config.extensions || []) {
    const mod = await import(new URL(`file://${join(sem, "checks", ext.module)}`).href);
    out.push({ ...ext, path: `${SEMANTIC}/checks/${ext.module}`, mod });
  }
  return out;
}

function globMatcher(globs) {
  const compiled = [];
  // Compile each glob on first use, preserving short-circuiting across patterns.
  return (file) => globs.some((glob, i) => {
    const regex = compiled[i] ??= globToRegex(glob);
    return regex.test(file);
  });
}

const INVARIANT_FILES = ["semantic/specs/*/contracts/invariants.json"];

function stable(value) {
  if (Array.isArray(value)) return value.map(stable);
  if (value && typeof value === "object") {
    return Object.fromEntries(Object.keys(value).sort().map((key) => [key, stable(value[key])]));
  }
  return value;
}

function hashedFiles(root, files) {
  return files.sort().flatMap((file) => {
    const path = join(root, file);
    const digest = memoized("file-content:" + path, () =>
      statSync(path, { throwIfNoEntry: false })?.isFile() ? sha(read(path)) : null);
    return digest === null ? [] : [[file, digest]];
  });
}

/* Whole-repo verification input, used when a project has not declared per-target evidence. */
export function verificationInputDigest(root, config) {
  const globs = [...config.sources, ...Object.values(config.owners || {}).flat()];
  const inventory = allFiles(root);
  const tests = new Set(inventory.filter(globMatcher((config.tests || []).map(directoryGlob))));
  const matchesSource = globMatcher(globs);
  const matchesScenario = scenarioFileMatcher();
  const files = inventory.filter((f) => matchesSource(f) || tests.has(f) || matchesScenario(f));
  const specs = loadSpecs(root, join(root, SEMANTIC), config)
    .flatMap((spec) => spec.files.map(({ file, text }) => [file, sha(text)]))
    .sort(([a], [b]) => a.localeCompare(b));
  return sha(JSON.stringify({ files: files.map((f) => [f, sha(read(join(root, f)))]), specs }));
}

/* Files that invalidate every target. Registry rows are not in this set. */
export function globalImpactDigest(root, config) {
  return memoized(`global:${resolve(root)}`, () => {
    const globs = config.evidence?.global_impact || [];
    const skip = config.evidence?.invariant_files || INVARIANT_FILES;
    const files = allFiles(root).filter((file) => matchAny(file, globs) && !matchAny(file, skip));
    return sha(JSON.stringify(hashedFiles(root, files)));
  });
}

export function digest(root, config) {
  if (config.evidence?.global_impact) return globalImpactDigest(root, config);
  return verificationInputDigest(root, config);
}

function marksIn(root, file) {
  const proves = [];
  const scenarios = [];
  const absolute = join(root, file);
  if (!existsSync(absolute) || !statSync(absolute).isFile()) return { proves, scenarios };
  const src = read(absolute);
  for (const m of src.matchAll(/@proves((?:[ \t]+[A-Z]{1,3}-\d{2})+)/g)) proves.push(...m[1].trim().split(/\s+/));
  for (const m of src.matchAll(/@scenario((?:[ \t]+[a-z0-9]+(?:-[a-z0-9]+)*(?:@[0-9a-fA-F]+)?)+)/g)) {
    scenarios.push(...m[1].trim().split(/\s+/).filter(Boolean).map(parseScenarioBinding));
  }
  return { proves: [...new Set(proves)].sort(), scenarios };
}

function invariantRows(root, config, ids) {
  const wanted = new Set(ids);
  const rows = [];
  for (const [file, item] of invariantItems(root, config)) {
    if (!wanted.has(item.id)) continue;
    const { reviewed, ...rest } = item;
    rows.push([file, stable(rest)]);
  }
  return rows;
}

function invariantItems(root, config) {
  return memoized(`invariants:${resolve(root)}`, () => {
    const globs = config.evidence?.invariant_files || INVARIANT_FILES;
    const items = [];
    for (const file of allFiles(root).filter((item) => matchAny(item, globs)).sort()) {
      let parsed;
      try { parsed = JSON.parse(read(join(root, file))); } catch { continue; }
      for (const item of parsed.items || []) items.push([file, item]);
    }
    return items;
  });
}

const require = createRequire(import.meta.url);
const NODE_SOURCE = /\.(?:[cm]?[jt]s|[jt]sx)$/;
const RUST_MODULE = /(?:^|\n)[ \t]*(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_]\w*)\s*;/g;
const RUST_PATH = /#\[\s*path\s*=\s*"([^"]+)"\s*\]/;
const repoPath = (root, path) => relative(root, path).split(sep).join("/");
const insideRepo = file => Boolean(file) && !isAbsolute(file) && !file.startsWith("../") && file !== "..";

function knownFiles(root) {
  return memoized("known-files:" + root, () => new Set(allFiles(root)));
}

function declaredFile(root, file) {
  if (!insideRepo(file) || !knownFiles(root).has(file)) return false;
  const realRoot = memoized("real-root:" + root, () => realpathSync(root));
  return insideRepo(repoPath(realRoot, realpathSync(join(root, file))));
}

function visitPackages(packages, name, visit, seen = new Set()) {
  if (seen.has(name)) return;
  seen.add(name);
  const pkg = packages.get(name);
  if (!pkg) return;
  visit(pkg);
  for (const dependency of pkg.dependencies) visitPackages(packages, dependency, visit, seen);
}

function nodePackages(root) {
  return memoized("node-packages:" + root, () => {
    const packages = new Map();
    for (const file of allFiles(root).filter(file => /^packages\/[^/]+\/package\.json$/.test(file))) {
      const manifest = JSON.parse(read(join(root, file)));
      if (typeof manifest.name !== "string") continue;
      const directory = posix.dirname(file);
      const tsconfig = posix.join(directory, "tsconfig.json");
      const tsc = existsSync(join(root, tsconfig)) ? JSON.parse(read(join(root, tsconfig))).compilerOptions : undefined;
      packages.set(manifest.name, {
        name: manifest.name, directory, manifest: file, tsc, tsconfig,
        dependencies: Object.keys({ ...manifest.dependencies, ...manifest.devDependencies }),
      });
    }
    return packages;
  });
}

function resolveNodeImport(root, file, entry, packages) {
  const resolved = posix.normalize(posix.join(posix.dirname(file), entry));
  const candidates = [resolved, resolved.replace(/\.mjs$/, ".mts"), resolved.replace(/\.cjs$/, ".cts"),
    resolved.replace(/\.js$/, ".ts"), ...[".ts", ".js", ".mjs", ".json"].map(extension => resolved + extension),
    posix.join(resolved, "index.ts"), posix.join(resolved, "index.js")];
  for (const pkg of packages.values()) {
    const out = pkg.tsc?.outDir && posix.join(pkg.directory, pkg.tsc.outDir) + "/";
    if (!out || !pkg.tsc?.rootDir || !resolved.startsWith(out)) continue;
    const source = posix.join(pkg.directory, pkg.tsc.rootDir, resolved.slice(out.length));
    candidates.unshift(source.replace(/\.mjs$/, ".mts").replace(/\.cjs$/, ".cts").replace(/\.js$/, ".ts"));
    break;
  }
  return candidates.find(candidate => declaredFile(root, candidate));
}

function nodeImports(root, file, packages, files, visited) {
  if (visited.has(file)) return;
  visited.add(file);
  files.add(file);
  if (!NODE_SOURCE.test(file)) return;
  const { importedFiles } = require("typescript").preProcessFile(read(join(root, file)), true, true);
  for (const { fileName } of importedFiles) {
    if (!fileName.startsWith("./") && !fileName.startsWith("../")) continue;
    const dependency = resolveNodeImport(root, file, fileName, packages);
    if (!dependency) throw new Error("Unresolved import " + fileName + " in " + file);
    nodeImports(root, dependency, packages, files, visited);
  }
}

function nodeInputFiles(root, config, file) {
  const packages = nodePackages(root);
  const owner = [...packages.values()].find(pkg => file.startsWith(pkg.directory + "/"));
  const source = globMatcher(config.sources ?? []);
  const files = new Set();
  if (owner) visitPackages(packages, owner.name, pkg => {
    files.add(pkg.manifest);
    if (pkg.tsc) files.add(pkg.tsconfig);
    for (const input of allFiles(root)) {
      if (input.startsWith(pkg.directory + "/") && source(input)) files.add(input);
    }
  });
  nodeImports(root, file, packages, files, new Set());
  return files;
}

function rustPackages(root) {
  return memoized("rust-packages:" + root, () => {
    const checkout = realpathSync(root);
    const cwd = join(checkout, "packages/engine");
    if (!existsSync(join(cwd, "Cargo.toml")) || !existsSync(join(root, "scripts/with-cargo.mjs"))) {
      return new Map();
    }
    const { resolveCargo } = require(join(root, "scripts/with-cargo.mjs"));
    const selected = resolveCargo(root, { ...process.env, RUSTUP_AUTO_INSTALL: "0" });
    if (!selected) return new Map();
    let metadata;
    try {
      metadata = JSON.parse(execFileSync(selected.cargo,
        ["metadata", "--format-version=1", "--locked", "--offline", "--all-features"], {
          cwd, env: selected.env, encoding: "utf8", maxBuffer: 64 * 1024 * 1024,
          timeout: 30_000, stdio: ["ignore", "pipe", "pipe"],
        }));
    } catch {
      return new Map();
    }
    const graph = new Map(metadata.resolve.nodes.map(node => [node.id, node.dependencies]));
    const packages = new Map();
    for (const pkg of metadata.packages.filter(pkg => pkg.source === null)) {
      const manifest = repoPath(checkout, pkg.manifest_path);
      if (!insideRepo(manifest)) continue;
      packages.set(pkg.id, {
        directory: posix.dirname(manifest),
        manifest,
        dependencies: graph.get(pkg.id) ?? [],
        targets: pkg.targets.map(target => repoPath(checkout, target.src_path)),
      });
    }
    return packages;
  });
}

function rustModules(root, file, moduleDir, files, visited) {
  if (visited.has(file)) return;
  visited.add(file);
  files.add(file);
  const source = read(join(root, file));
  for (const match of source.matchAll(RUST_MODULE)) {
    const name = match[1];
    let path;
    for (const line of source.slice(0, match.index).split("\n").reverse()) {
      const attribute = line.trim();
      if (!attribute || attribute.startsWith("//")) continue;
      if (!attribute.startsWith("#[")) break;
      path = attribute.match(RUST_PATH)?.[1];
      if (path) break;
    }
    const candidates = path
      ? [posix.join(posix.dirname(file), path)]
      : [posix.join(moduleDir, name + ".rs"), posix.join(moduleDir, name, "mod.rs")];
    const dependency = candidates.find(candidate => declaredFile(root, candidate));
    if (!dependency) throw new Error("Unresolved module " + name + " in " + file);
    const base = posix.dirname(dependency);
    const childModules = basename(dependency) === "mod.rs" ? base : posix.join(base, name);
    rustModules(root, dependency, childModules, files, visited);
  }
}

function rustInputFiles(root, file) {
  const packages = rustPackages(root);
  const owner = [...packages].filter(([, pkg]) => file.startsWith(pkg.directory + "/"))
    .sort(([, a], [, b]) => b.directory.length - a.directory.length)[0];
  if (!owner) return null;
  const [id, pkg] = owner;
  const files = new Set([file]);
  visitPackages(packages, id, dependency => {
    files.add(dependency.manifest);
    for (const input of allFiles(root)) {
      if (input.startsWith(dependency.directory + "/src/")) files.add(input);
    }
  });
  if (file.startsWith(pkg.directory + "/src/")) return files;
  // Cargo owns target identity. Included test modules have no target of their
  // own, so follow each target and retain the closures that contain the file.
  const targets = pkg.targets.includes(file) ? [file] : pkg.targets;
  let located = false;
  for (const target of targets) {
    const modules = memoized(`rust-modules:${root}:${target}`, () => {
      const modules = new Set();
      rustModules(root, target, posix.dirname(target), modules, new Set());
      return modules;
    });
    if (!modules.has(file)) continue;
    located = true;
    for (const module of modules) files.add(module);
  }
  return located ? files : null;
}

// A null closure requests the conservative fingerprint for a target whose
// manifest, source module or import could not be resolved.
export function targetInputFiles(root, config, file) {
  try {
    if (!declaredFile(root, file)) return null;
    const files = file.endsWith(".rs") ? rustInputFiles(root, file)
      : NODE_SOURCE.test(file) ? nodeInputFiles(root, config, file) : null;
    if (!files) return null;
    for (const rule of config.evidence?.target_inputs ?? []) {
      if (!matchAny(file, rule.targets)) continue;
      const matches = globMatcher(rule.inputs);
      for (const input of allFiles(root).filter(matches)) files.add(input);
    }
    return files;
  } catch {
    return null;
  }
}

/* One target's fingerprint: its closure, the constraints it proves, linked scenarios,
 * and only the registry rows for those constraints, with review signatures removed. */
export function targetDigest(root, config, { file, proves = [], closure, scenarioTexts = [] }) {
  const ids = [...new Set(proves)].sort();
  const files = [...new Set([file, ...(closure ?? [])])].filter(Boolean);
  const constraints = [];
  if (ids.length && config.specs?.length) {
    const byId = new Map(loadSpecs(root, join(root, SEMANTIC), config).flatMap((spec) => spec.constraints.map((item) => [item.id, item.text])));
    for (const id of ids) if (byId.has(id)) constraints.push([id, byId.get(id)]);
  }
  const fallback = closure === null ? memoized("fallback-inputs:" + root, () => {
    const globs = [...(config.sources ?? []), ...(config.tests ?? []).map(directoryGlob)];
    const include = globMatcher(globs);
    const exclude = globMatcher(config.evidence?.invariant_files || INVARIANT_FILES);
    return sha(JSON.stringify(hashedFiles(root, allFiles(root).filter(file => include(file) && !exclude(file)))));
  }) : undefined;
  return sha(JSON.stringify({
    fallback,
    global: config.evidence?.global_impact ? globalImpactDigest(root, config) : "",
    closure: hashedFiles(root, files),
    constraints,
    scenarios: [...scenarioTexts].sort(),
    registry: invariantRows(root, config, ids),
  }));
}

export function targetDigestForFile(root, config, file) {
  const marks = marksIn(root, file);
  const stories = loadScenarios(root).filter((story) => marks.scenarios.some((binding) => binding.id === story.meta?.id));
  return targetDigest(root, config, {
    file,
    closure: targetInputFiles(root, config, file),
    proves: [...marks.proves, ...stories.flatMap((story) => story.meta.proves ?? [])],
    scenarioTexts: stories.map((story) => read(join(root, story.file))),
  });
}

export function clusterDatabase(config, file) {
  const tables = config.evidence?.cluster_files || {};
  for (const name of ["postgres", "mysql", "shared"]) {
    if (matchAny(file, tables[name] || [])) return name;
  }
  return null;
}

function readEvidenceRecords(root, config) {
  const directory = join(root, config.results);
  if (!existsSync(directory) || !statSync(directory).isDirectory()) return [];
  return readdirSync(directory).filter((name) => name.endsWith(".json")).sort().map((name) => {
    try { return JSON.parse(read(join(directory, name))); } catch { return null; }
  }).filter(Boolean);
}

/* Per-target records stay current on their own digest. A cluster miss is not a stale non-cluster result. */
function loadEvidenceResults(root, config) {
  const records = {};
  let nonCluster = 0;
  let staleNonCluster = 0;
  let stored = 0;
  for (const record of readEvidenceRecords(root, config)) {
    stored += 1;
    const file = record.file;
    if (typeof file !== "string") continue;
    // A record whose test file is gone (a package was renamed or removed)
    // proves nothing about any test that exists. It is neither fresh nor
    // stale, so it must not turn the whole result state into "stale".
    if (!existsSync(join(root, file))) continue;
    const fresh = record.digest === targetDigestForFile(root, config, file);
    const database = record.database || clusterDatabase(config, file);
    records[file] = { ...record, fresh, database };
    if (!database) {
      nonCluster += 1;
      if (!fresh) staleNonCluster += 1;
    }
  }
  const listed = Object.values(config.evidence?.cluster_files || {}).flat();
  for (const file of listed) {
    if (records[file]) continue;
    records[file] = { file, fresh: false, outcome: null, database: clusterDatabase(config, file) };
  }
  const results = {};
  for (const [file, record] of Object.entries(records)) {
    if (record.fresh && (record.outcome === "pass" || record.outcome === "fail")) results[`test:${file}`] = record.outcome;
  }
  if (!stored) return { state: "无", results: Object.keys(results).length ? results : null, records };
  return { state: staleNonCluster ? "过期" : "当前", results, records, nonCluster, staleNonCluster };
}

/* Results and platform exclusions are usable only when the digest matches. */
export function loadResults(root, config) {
  if (config.evidence) return withDigestMemo(() => loadEvidenceResults(root, config));
  const p = config.results && join(root, config.results);
  if (!p || !existsSync(p)) return { state: "无", results: null };
  const r = JSON.parse(read(p));
  if (r.digest !== digest(root, config)) return { state: "过期", results: null };
  return { state: "当前", results: r.results || {}, notApplicable: r.not_applicable };
}

/* ---------- JSON Schema validation (the subset this skill's schemas use) ----------
 * Supports: type, enum, const, pattern, minLength, minimum, minItems, uniqueItems, required, properties,
 * additionalProperties, items, $ref (#/$defs/…). Returns an array of error descriptions. */
export function validate(schema, data, root = schema, at = "") {
  if (schema.$ref) return validate(root.$defs[schema.$ref.replace("#/$defs/", "")], data, root, at);
  const errs = [];
  const where = at || "(root)";
  const typeOf = (v) => (v === null ? "null" : Array.isArray(v) ? "array" : Number.isInteger(v) ? "integer" : typeof v);
  if (schema.type) {
    const want = [schema.type].flat();
    const got = typeOf(data);
    if (!want.includes(got) && !(got === "integer" && want.includes("number"))) return [`${where}: expected ${want.join("|")}, got ${got}`];
  }
  if ("const" in schema && data !== schema.const) errs.push(`${where}: must be ${JSON.stringify(schema.const)}`);
  if (schema.enum && !schema.enum.includes(data)) errs.push(`${where}: ${JSON.stringify(data)} is not one of ${schema.enum.map((x) => JSON.stringify(x)).join(" / ")}`);
  if (typeof data === "string") {
    if (schema.pattern && !new RegExp(schema.pattern).test(data)) errs.push(`${where}: ${JSON.stringify(data)} does not match ${schema.pattern}`);
    if (schema.minLength && data.length < schema.minLength) errs.push(`${where}: must not be empty`);
  }
  if (typeof data === "number" && "minimum" in schema && data < schema.minimum) errs.push(`${where}: must not be less than ${schema.minimum}`);
  if (Array.isArray(data)) {
    if (schema.minItems && data.length < schema.minItems) errs.push(`${where}: at least ${schema.minItems} items required`);
    if (schema.uniqueItems && new Set(data.map((x) => JSON.stringify(x))).size !== data.length) errs.push(`${where}: contains duplicates`);
    if (schema.items) data.forEach((x, i) => errs.push(...validate(schema.items, x, root, `${at}[${i}]`)));
  }
  if (typeOf(data) === "object") {
    (schema.required || []).forEach((k) => k in data || errs.push(`${where}: missing field ${k}`));
    Object.entries(data).forEach(([k, v]) => {
      const p = `${at ? at + "." : ""}${k}`;
      if (schema.properties?.[k]) errs.push(...validate(schema.properties[k], v, root, p));
      else if (schema.additionalProperties === false) errs.push(`${where}: unknown field ${k}`);
      else if (typeof schema.additionalProperties === "object") errs.push(...validate(schema.additionalProperties, v, root, p));
    });
  }
  return errs;
}
