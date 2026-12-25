import { spawnSync } from "node:child_process";
import { dirname, isAbsolute, relative, resolve, sep } from "node:path";
import { matchAny } from "../.agents/skills/develop-harness/scripts/lib.mjs";

function git(root, ...args) {
  return spawnSync("git", args, { cwd: root, encoding: "utf8", maxBuffer: 16 * 1024 * 1024 });
}

function names(root, ...args) {
  const result = git(root, ...args);
  if (result.status !== 0) throw new Error(result.error?.message || result.stderr.trim() || `git ${args[0]} failed`);
  return result.stdout.split("\0").filter(Boolean);
}

export function changedPaths(root, args) {
  if (args[0] === "--paths") {
    if (args.length < 2 || args.slice(1).some(path => !path || path.startsWith("--"))) {
      throw new Error("--paths 需要至少一个仓库内相对路径");
    }
    const paths = args.slice(1).map(path => {
      const file = relative(root, resolve(root, path));
      if (isAbsolute(path) || !file || isAbsolute(file) || file.split(sep)[0] === "..") {
        throw new Error(`需要仓库内相对路径：${path}`);
      }
      return file.split(sep).join("/");
    });
    return [...new Set(paths)].sort();
  }
  if (args.length && (args.length !== 2 || args[0] !== "--base" || !args[1] || args[1].startsWith("-"))) {
    throw new Error("用法：npm run test:dev -- [--base <ref> | --paths <path> ...]");
  }
  const base = args[1] || git(root, "rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{upstream}").stdout?.trim();
  if (!base) throw new Error("当前分支没有上游，请传入 --base <ref>");
  const mergeBase = git(root, "merge-base", "HEAD", base);
  if (mergeBase.status !== 0) throw new Error(`无法计算 HEAD 与 ${base} 的共同祖先`);
  const diff = ["diff", "--name-only", "-z", "--no-renames"];
  return [...new Set([
    ...names(root, ...diff, mergeBase.stdout.trim(), "HEAD", "--"),
    ...names(root, ...diff, "--cached", "--"),
    ...names(root, ...diff, "--"),
    ...names(root, "ls-files", "-z", "--others", "--exclude-standard"),
  ])].sort();
}

export function globalDevelopmentChange(path, config) {
  const { global_impact = [], invariant_files = [] } = config.evidence ?? {};
  return matchAny(path, global_impact) && !matchAny(path, invariant_files);
}

function localPackages(metadata, root) {
  const nodes = new Map(metadata.resolve.nodes.map(node => [node.id, node.deps]));
  return new Map(metadata.packages.filter(pkg => pkg.source === null).map(pkg => {
    const manifest = relative(root, pkg.manifest_path).split(sep).join("/");
    return [pkg.id, {
      name: pkg.name, directory: dirname(manifest), manifest, targets: pkg.targets,
      dependencies: nodes.get(pkg.id) ?? [],
    }];
  }));
}

function coverage(packages, id, includeDev = true, seen = new Set()) {
  if (seen.has(id)) return seen;
  const pkg = packages.get(id);
  if (!pkg) return seen;
  seen.add(id);
  for (const dependency of pkg.dependencies) {
    if (includeDev || dependency.dep_kinds.some(({ kind }) => kind !== "dev")) {
      coverage(packages, dependency.pkg, false, seen);
    }
  }
  return seen;
}

export function rustDevelopmentSelection(root, metadata, paths) {
  const packages = localPackages(metadata, root);
  const rustPaths = paths.filter(path => path.startsWith("packages/engine/"));
  const withinSource = (path, pkg) => path === pkg.manifest || path.startsWith(pkg.directory + "/src/");
  const targets = [];
  const missing = new Set(rustPaths.filter(path => /\.rs$/.test(path)));
  for (const id of metadata.workspace_members) {
    const pkg = packages.get(id);
    if (!pkg) continue;
    const sources = [...coverage(packages, id)].map(dependency => packages.get(dependency));
    const broad = rustPaths.some(path => sources.some(source => withinSource(path, source)));
    for (const target of pkg.targets) {
      const file = relative(root, target.src_path).split(sep).join("/");
      const directory = dirname(file);
      const byFile = rustPaths.filter(path => path === file ||
        path.startsWith(`${directory}/${target.name}/`));
      if (broad || byFile.length) targets.push({ name: target.name, package: pkg.name, file,
        kind: target.kind[0], features: target["required-features"] ?? [], broad, doc: target.doctest, test: target.test });
      for (const path of missing) if (withinSource(path, pkg) || byFile.includes(path)) missing.delete(path);
    }
  }
  for (const path of missing) {
    if ([...packages.values()].some(pkg => withinSource(path, pkg))) missing.delete(path);
  }
  return { targets, fallback: missing.size > 0 };
}
