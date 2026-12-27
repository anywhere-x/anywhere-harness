import childProcess from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { arch, homedir, platform } from "node:os";
import { delimiter, dirname, resolve } from "node:path";

const cargoName = platform() === "win32" ? "cargo.exe" : "cargo";

export function hostTriple() {
  const cpu = arch() === "arm64" ? "aarch64" : arch() === "x64" ? "x86_64" : arch();
  if (platform() === "darwin") return `${cpu}-apple-darwin`;
  if (platform() === "linux") return `${cpu}-unknown-linux-gnu`;
  if (platform() === "win32") return `${cpu}-pc-windows-msvc`;
  return `${cpu}-unknown`;
}

export function hostTriples() {
  const primary = hostTriple();
  return platform() === "win32" && primary.endsWith("-msvc")
    ? [primary, primary.replace(/-msvc$/, "-gnu"), primary.replace(/-msvc$/, "-gnullvm")]
    : [primary];
}

export function toolchainChannel(root) {
  const text = readFileSync(resolve(root, "packages/engine/rust-toolchain.toml"), "utf8");
  const channel = text.match(/^\s*channel\s*=\s*"([^"]+)"/m)?.[1];
  if (!channel) throw new Error("packages/engine/rust-toolchain.toml has no channel");
  return channel;
}

function withBinOnPath(env, bin) {
  return { ...env, PATH: [bin, env.PATH].filter(Boolean).join(delimiter) };
}

/* Whether a spawn is resolveCargo asking a cargo for its version. The one place that knows the shape
 * of the probe: a test standing in for cargo answers it with cargoVersionReply and need not guess. */
export function isCargoVersionProbe(args) {
  return Array.isArray(args) && args.length === 1 && args[0] === "--version";
}

/* What a cargo of the channel the repository pins answers to `cargo --version`. */
export function cargoVersionReply(root) {
  return `cargo ${toolchainChannel(root)} (stand-in)`;
}

function usable(cargo, env, cwd, channel) {
  // Through the default export, as every other script in this directory does, so that a test which stands in for
  // cargo by replacing `childProcess.spawnSync` sees this probe too instead of the real cargo being asked.
  const probed = childProcess.spawnSync(cargo, ["--version"], { cwd, env, encoding: "utf8" });
  return probed.status === 0 && (!channel || probed.stdout?.split(/\s+/)[1] === channel);
}

/* PATH, then the machine file, then the toolchain named by rust-toolchain.toml, then a
 * worktree-local rustup. Callers keep using withCargo; they do not assemble PATH themselves. */
export function resolveCargo(root, env = process.env) {
  const engine = resolve(root, "packages/engine");
  const cwd = existsSync(engine) ? engine : root;
  const channel = existsSync(resolve(engine, "rust-toolchain.toml")) ? toolchainChannel(root) : undefined;
  if (usable(cargoName, env, cwd, channel)) return { cargo: cargoName, env };
  const candidates = [];
  const machine = resolve(homedir(), ".config/anywhere-harness/machine.json");
  if (existsSync(machine)) {
    try {
      const parsed = JSON.parse(readFileSync(machine, "utf8"));
      if (typeof parsed.cargo === "string") candidates.push(parsed.cargo);
      if (typeof parsed.toolchainBin === "string") candidates.push(resolve(parsed.toolchainBin, cargoName));
    } catch {
      // A broken machine file is doctor’s job. Keep looking.
    }
  }
  if (channel) {
    const rustupHome = env.RUSTUP_HOME || resolve(homedir(), ".rustup");
    for (const triple of hostTriples()) {
      candidates.push(resolve(rustupHome, "toolchains", `${channel}-${triple}`, "bin", cargoName));
    }
  }
  const harnessHome = resolve(root, ".harness/cargo");
  const harnessRustup = resolve(root, ".harness/rustup");
  const harnessCargo = resolve(harnessHome, "bin", cargoName);
  for (const cargo of candidates) {
    if (!existsSync(cargo)) continue;
    const next = withBinOnPath(env, dirname(cargo));
    if (usable(cargo, next, cwd, channel)) return { cargo, env: next };
  }
  if (existsSync(harnessCargo) && existsSync(harnessRustup)) {
    const next = withBinOnPath({ ...env, CARGO_HOME: harnessHome, RUSTUP_HOME: harnessRustup }, dirname(harnessCargo));
    if (usable(harnessCargo, next, cwd, channel)) return { cargo: harnessCargo, env: next };
  }
  return null;
}

export function withCargo(root, options, run) {
  const found = resolveCargo(root, options.env ?? process.env);
  if (!found) {
    throw new Error("Cargo matching packages/engine/rust-toolchain.toml is missing. Run npm run doctor.");
  }
  const next = { ...options, env: found.env };
  return run(found.cargo, next);
}
