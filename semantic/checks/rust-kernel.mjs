import { spawnSync } from "node:child_process";
import { join } from "node:path";
import { withCargo } from "../../scripts/with-cargo.mjs";

export const proves = ["ARC-01", "ARC-02", "K-01"];

const core = "anywhere-engine-core";
const runtime = "anywhere-engine-runtime";
const store = "anywhere-engine-store";
const server = "anywhere-engine-server";

// The Store crate exposes Runtime's persistence ports. The server assembles
// their implementations and uses core types at the runtime boundary.
const engineDependencies = new Map([
  [core, []],
  [runtime, [core, store]],
  [store, []],
  [server, [core, runtime, store]],
]);

export default function checkRustKernel({ root, fail }) {
  const options = {
    cwd: join(root, "packages/engine"),
    encoding: "utf8",
    timeout: 5000,
    env: { ...process.env, RUSTUP_AUTO_INSTALL: "0" },
  };
  const result = withCargo(root, options, (cargo, spawnOptions) => spawnSync(
    cargo, ["metadata", "--no-deps", "--locked", "--offline", "--format-version=1"], spawnOptions,
  ));
  if (result.status !== 0) {
    fail("K-01 / ARC-01", `Cargo 元数据读取失败（${result.error?.code ?? result.signal ?? result.status}）`);
    return;
  }
  let members;
  try {
    const { packages, workspace_members } = JSON.parse(result.stdout);
    members = packages.filter(pkg => workspace_members.includes(pkg.id));
  } catch {
    fail("K-01 / ARC-01", "Cargo 元数据无效");
    return;
  }

  for (const [name, allowed] of engineDependencies) {
    const candidates = members.filter(pkg => pkg.name === name);
    if (candidates.length !== 1 || !Array.isArray(candidates[0].dependencies)) {
      fail("ARC-01", `工作区必须声明唯一且可检查的 ${name} 成员`);
      if (name === core) fail("K-01", `工作区必须声明唯一且可检查的 ${core} 成员`);
      continue;
    }

    const { dependencies } = candidates[0];
    if (name === core && dependencies.length) {
      fail("K-01", `内核只能引用标准库，当前 Cargo 依赖为 ${dependencies.map(dep => dep.name).join("、")}`);
    }
    if (name === core || name === runtime) {
      const drivers = dependencies.filter(dep => dep.kind !== "dev"
        && /^(?:sqlx(?:-|$)|rusqlite$|libsqlite3-sys$|postgres$|tokio-postgres$|mysql(?:_async)?$)/.test(dep.name));
      for (const driver of drivers) fail("ARC-02", `${name} 直接依赖数据库驱动 ${driver.name}`);
    }

    // Cargo reports the package name separately from a dependency's alias.
    const forbidden = new Set(dependencies
      .filter(dep => dep.kind !== "dev" && engineDependencies.has(dep.name) && !allowed.includes(dep.name))
      .map(dep => dep.name));
    for (const dependency of forbidden) {
      fail("ARC-01", `引擎生产依赖方向不允许 ${name} → ${dependency}`);
    }
  }
  return "K-01 / ARC-01 检查内核依赖与引擎生产依赖方向";
}
