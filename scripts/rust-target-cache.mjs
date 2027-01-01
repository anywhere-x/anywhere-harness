import { spawn, spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { createInterface } from "node:readline";
import { createHash } from "node:crypto";
import { existsSync, linkSync, lstatSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, utimesSync, writeFileSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import { constants, homedir } from "node:os";
import { basename, isAbsolute, join, relative, sep } from "node:path";

export const SHARED_TARGET = join(homedir(), ".cache/anywhere-harness/rust-target");

/* Harness fixtures set this so they do not touch the machine cache. Production leaves it unset. */
export function driverTargetDir() {
  return process.env.ANYWHERE_DRIVER_TARGET_DIR || SHARED_TARGET;
}
export const CACHE_MARKER_NAME = ".anywhere-test-cache";
export const CACHE_MARKER = "anywhere-rust-test-cache\n";

/* A clean cache with the regular and cluster suites contains 10,245,187,492 bytes.
 * The cap is twice that footprint, rounded up to 1 GiB. */
export const TEST_CACHE_LIMIT_BYTES = 20 * 1024 ** 3;

export function roundCapBytes(usedBytes) {
  const gib = 1024 ** 3;
  return Math.ceil((usedBytes * 2) / gib) * gib;
}

function pidAlive(pid, group = false) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(group ? -pid : pid, 0);
    return true;
  } catch (error) {
    return error.code === "EPERM";
  }
}

function liveEntries(directory, kind, except, workspace) {
  const entries = readdirSync(directory).filter((name) => name.startsWith(kind + "-")
    || (kind === "run" && /^(child|group)-/.test(name)));
  return entries.some((name) => {
    const path = join(directory, name);
    if (path === except || (workspace && name.split("-")[2] !== workspace)) return false;
    const pid = Number(name.split("-")[1]);
    if (pidAlive(pid, name.startsWith("group-"))) return true;
    rmSync(path, { force: true, recursive: true });
    return false;
  });
}

/* Register before checking the opposite kind. Overlapping drivers may both run;
 * reclaim yields to a driver or another reclaim attempt already registered. */
function workspaceId(root) {
  return createHash("sha256").update(root).digest("hex").slice(0, 24);
}

export function workspaceCargoPaths(directory, root) {
  const workspace = join(directory, "workspaces", workspaceId(root));
  mkdirSync(workspace, { recursive: true });
  const target = join(workspace, "target");
  if (process.platform === "win32") return { CARGO_TARGET_DIR: target, CARGO_BUILD_BUILD_DIR: target };
  // Cargo hashes the workspace wrapper's path into workspace crate artifacts.
  // The stable path also keeps env!("CARGO_BIN_EXE_…") correct on a warm build.
  const wrapper = join(workspace, "rustc");
  // Ubuntu's /bin/sh drops inherited names containing '-' (including the
  // CARGO_BIN_EXE_anywhere-device that rustc needs for integration tests).
  const shell = process.platform === "linux" ? "/bin/bash" : "/bin/sh";
  writeFileSync(wrapper, '#!' + shell + '\nexec "$@"\n', { mode: 0o755 });
  return { CARGO_TARGET_DIR: target, CARGO_BUILD_BUILD_DIR: directory, RUSTC_WORKSPACE_WRAPPER: wrapper };
}

export async function withCacheUse(directory, run, root) {
  const workspace = root && workspaceId(root);
  const access = join(directory, ".access");
  mkdirSync(access, { recursive: true });
  for (;;) {
    const entry = mkdtempSync(join(access, `run-${process.pid}-${workspace ?? "fixture"}-`));
    try {
      if (!liveEntries(access, "reclaim") && (!workspace || !liveEntries(access, "run", entry, workspace))) return await run(entry);
    } finally {
      rmSync(entry, { force: true, recursive: true });
    }
    await delay(50);
  }
}

// Child leases belong to the driver’s workspace but survive the driver.
const leaseKey = "ANYWHERE_TEST_CACHE_LEASE";

export function cacheChildEnvironment(env, lease) {
  return { ...env, [leaseKey]: lease };
}

function cacheProtectedCommand(executable, args, options, cargo) {
  if (!(options.env ?? process.env)[leaseKey]) return [executable, args, options];
  const grouped = process.platform !== "win32";
  const stdio = options.stdio;
  const merged = grouped && Array.isArray(stdio) && Number.isInteger(stdio[1]) && stdio[1] === stdio[2];
  return [process.execPath, [
    fileURLToPath(import.meta.url), grouped ? "group" : "child", merged ? "merged" : "separate",
    cargo ? "cargo" : "command", executable, ...args,
  ], { ...options, detached: grouped || options.detached }];
}

export function spawnCacheChild(executable, args, options, cargo = false) {
  return spawn(...cacheProtectedCommand(executable, args, options, cargo));
}

export function spawnCacheChildSync(executable, args, options, cargo = false) {
  return spawnSync(...cacheProtectedCommand(executable, args, options, cargo));
}

export function spawnCacheCargo(executable, args, options) {
  return spawnCacheChild(executable, args, options, true);
}

export function spawnCacheCargoSync(executable, args, options) {
  return spawnCacheChildSync(executable, args, options, true);
}

const fingerprintLog = "cargo::core::compiler::fingerprint";

async function runProtectedCommand() {
  const driver = process.env[leaseKey];
  const [, parentPid, workspace] = basename(driver).split("-");
  const access = join(driver, "..");
  const [kind, output, command, executable, ...args] = process.argv.slice(2);
  // The POSIX group stays alive while its Cargo children run, even if the
  // guardian itself is killed between spawning Cargo and reading its result.
  const lease = mkdtempSync(join(access, kind + "-" + process.pid + "-" + workspace + "-"));
  try {
    if (!existsSync(driver) || !pidAlive(Number(parentPid))) return { code: 1 };
    const track = command === "cargo";
    const merged = track && output === "merged";
    const env = track ? {
      ...process.env,
      CARGO_LOG: [process.env.CARGO_LOG, fingerprintLog + "=debug"].filter(Boolean).join(","),
    } : process.env;
    // A script in Cargo's place is run by Node: macOS executes a `.mjs` with a shebang straight
    // from its path, Windows answers EFTYPE. (The cluster tier hands the driver its Cargo proxy.)
    const script = process.platform === "win32" && /\.(?:m?js)$/i.test(executable);
    const child = merged
      ? spawn("/bin/sh", ["-c", 'exec "$@" 2>&1', "cargo", executable, ...args], { stdio: [0, "pipe", 2], env })
      : spawn(script ? process.execPath : executable, script ? [executable, ...args] : args,
        { stdio: track ? [0, "pipe", "pipe"] : "inherit", env });
    const signals = ["SIGINT", "SIGTERM"];
    const listeners = signals.map(signal => {
      const forward = () => child.kill(signal);
      process.on(signal, forward);
      return [signal, forward];
    });
    try {
      const closed = new Promise(resolve => {
        child.once("error", error => console.error(`[test-engine] ${error.message}`));
        child.once("close", (code, signal) => resolve({ code, signal }));
      });
      if (track) {
        const directory = join(access, "..");
        const units = new Set();
        await Promise.all([
          forwardCargoOutput(child.stdout, process.stdout, directory, units),
          ...(!merged ? [forwardCargoOutput(child.stderr, process.stderr, directory, units)] : []),
        ]);
        recordUse(directory, units);
      }
      return await closed;
    } finally {
      for (const [signal, forward] of listeners) process.off(signal, forward);
    }
  } finally {
    // Leave group registrations for the next gate to remove after the OS has
    // reaped the entire group, including descendants surviving their parent.
    if (kind === "child") rmSync(lease, { force: true, recursive: true });
  }
}

function recordPaths(paths, directory, units) {
  for (const path of paths) {
    if (typeof path !== "string" || !isAbsolute(path)) continue;
    const inside = relative(directory, path);
    if (!inside || inside.split(sep)[0] === ".." || isAbsolute(inside)) continue;
    const key = unitKey(directory, path);
    units.add(key);
    if (key === "file:" + path) units.add(key + ".d");
  }
}

async function forwardCargoOutput(input, output, directory, units) {
  const lines = createInterface({ input, crlfDelay: Infinity });
  for await (const raw of lines) {
    // On the merged pipe Cargo may write the newline separately from a
    // long JSON artifact. Its fingerprint trace can land in between. Split
    // only after a complete artifact and keep malformed output unchanged.
    let line = raw;
    if (raw.startsWith("{") && raw.includes(fingerprintLog)) {
      const split = raw.search(/(?<=\})\s*\d+\.\d+s +(DEBUG|INFO) +cargo::core::compiler::fingerprint: /);
      if (split > 0) {
        const candidate = raw.slice(0, split);
        let artifact;
        try { artifact = JSON.parse(candidate); } catch { /* forward the original line */ }
        if (artifact?.reason === "compiler-artifact") {
          line = candidate;
          const fingerprint = raw.slice(split).split(fingerprintLog + ": fingerprint at: ")[1];
          if (fingerprint) recordPaths([fingerprint], directory, units);
        }
      }
    }
    // Cargo 1.95 reports the real hashed unit here even when its JSON gives
    // only the final copied executable or library in the workspace target.
    if (/^\s*\d+\.\d+s +(DEBUG|INFO) /.test(line) && line.includes(fingerprintLog + ":")) {
      const fingerprint = line.split(fingerprintLog + ": fingerprint at: ")[1];
      if (fingerprint) recordPaths([fingerprint], directory, units);
      continue;
    }
    if (!output.write(line + "\n")) {
      await new Promise(resolve => output.once("drain", resolve));
    }
    if (!line.startsWith("{")) continue;
    let event;
    try { event = JSON.parse(line); } catch { continue; }
    if (event.reason === "compiler-artifact" && Array.isArray(event.filenames)) {
      recordPaths(event.filenames, directory, units);
      // On Windows Cargo emits a bin's dep-info beside the extensionless
      // target name, while compiler-artifact reports the `.exe` path, and it
      // writes a bin's outputs unhashed beside the hashed ones in `deps/`
      // (`<crate>.exe`, `<crate>.d`, ...). The event names none of them; each
      // is protected with the executable's cache-use receipt.
      if (process.platform === "win32" && typeof event.executable === "string") {
        const executable = event.executable;
        const companions = [executable.replace(/\.exe$/iu, "") + ".d"];
        const parts = relative(directory, executable).split(sep);
        const deps = parts.lastIndexOf("deps");
        // The executable is reported either uplifted under the profile or in its `deps/`.
        const profile = join(directory, ...(deps >= 0 ? parts.slice(0, deps) : parts.slice(0, -1)));
        if (typeof event.target?.name === "string") {
          const crate = event.target.name.replaceAll("-", "_");
          const hashed = join(profile, "deps");
          try {
            for (const entry of readdirSync(hashed, { withFileTypes: true })) {
              if (entry.isFile() && entry.name.startsWith(`${crate}.`)) companions.push(join(hashed, entry.name));
            }
          } catch { /* no deps directory: nothing to protect */ }
        }
        for (const companion of companions) {
          const inside = relative(directory, companion);
          if (inside && inside.split(sep)[0] !== ".." && !isAbsolute(inside)) units.add("file:" + companion);
        }
      }
    } else if (event.reason === "build-script-executed") {
      recordPaths([event.out_dir], directory, units);
    }
  }
}

function recordUse(directory, units) {
  if (units.size === 0) return;
  const receipts = join(directory, ".last-used");
  mkdirSync(receipts, { recursive: true });
  const used = new Date();
  for (const key of units) {
    const path = useReceipt(receipts, key);
    writeFileSync(path, "", { flag: "a" });
    utimesSync(path, used, used);
  }
}

function useReceipt(directory, key) {
  return join(directory, createHash("sha256").update(key).digest("hex"));
}

function withReclaimLock(directory, run) {
  const access = join(directory, ".access");
  mkdirSync(access, { recursive: true });
  const entry = mkdtempSync(join(access, `reclaim-${process.pid}-`));
  try {
    if (liveEntries(access, "reclaim", entry) || liveEntries(access, "run")) return null;
    return run();
  } finally {
    rmSync(entry, { force: true, recursive: true });
  }
}

function walkFiles(directory) {
  const files = [];
  const pending = [directory];
  while (pending.length) {
    let entries;
    try { entries = readdirSync(pending.pop(), { withFileTypes: true }); } catch { continue; }
    for (const entry of entries) {
      if ([CACHE_MARKER_NAME, ".access", ".last-used", ".cargo-lock", "CACHEDIR.TAG", ".rustc_info.json", "rustc"].includes(entry.name)) continue;
      const path = join(entry.parentPath, entry.name);
      if (entry.isDirectory()) pending.push(path);
      else if (entry.isFile()) {
        try {
          const stat = lstatSync(path);
          files.push({ path, size: stat.size, mtime: stat.mtimeMs });
        } catch { /* raced with another cargo */ }
      }
    }
  }
  return files;
}

const cargoUnitDirectories = new Set(["build", ".fingerprint", "incremental"]);
const cargoProfiles = new Set(["debug", "release"]);

/* Cargo treats a build-script directory and its fingerprint as one output.
 * Deleting one file inside it leaves the fingerprint pointing at a missing
 * `bindings.rs`, and the next compile fails instead of rebuilding.
 *
 * A profile's artifacts live under `<profile>/`, or under `<triple>/<profile>/` for a
 * `--target` build, in the cache root or under `workspaces/<id>/target/`.
 * `root` is that profile directory, `parts` the path below it and `profile` null
 * when the file is outside any profile. */
function artifactParts(directory, path) {
  const all = relative(directory, path).split(sep);
  const workspace = all[0] === "workspaces" && all[2] === "target" ? 3 : 0;
  const parts = all.slice(workspace);
  const triple = cargoProfiles.has(parts[1]) ? 1 : 0;
  const profile = parts[triple];
  if (!cargoProfiles.has(profile)) return { root: null, profile: null, parts, targeted: false };
  return {
    root: join(directory, ...all.slice(0, workspace + triple + 1)), profile, parts: parts.slice(triple + 1), targeted: triple === 1,
  };
}

export function unitKey(directory, path) {
  const { root, profile, parts, targeted } = artifactParts(directory, path);
  if (!profile) return `file:${path}`;
  const [kind, name] = parts;
  // Keep the receipts written before `--target` layouts were tracked: the plain
  // debug profile is keyed by the cache or workspace root, everything else by
  // its profile directory, so no two profiles share a unit hash.
  const scope = profile === "debug" && !targeted ? join(root, "..") : root;
  if (cargoUnitDirectories.has(kind) && name) {
    const hash = name.match(/-([0-9a-f]{16})(?:$|-)/);
    return hash ? `${scope}:cargo:${hash[1]}` : `${scope}:${kind}/${name}`;
  }
  if (kind === "deps" && parts.length === 2) {
    const hash = name.match(/-([0-9a-f]{16})/);
    if (hash) return `${scope}:cargo:${hash[1]}`;
  }
  return `file:${path}`;
}

function collectUnits(directory) {
  const units = new Map();
  for (const file of walkFiles(directory)) {
    const key = unitKey(directory, file.path);
    const unit = units.get(key) ?? { key, files: [], size: 0, mtime: 0 };
    unit.files.push(file.path);
    unit.size += file.size;
    unit.mtime = Math.max(unit.mtime, file.mtime);
    units.set(key, unit);
  }
  return [...units.values()];
}

/* Use Cargo's last artifact receipt when present and fall back to write time
 * for previously cached outputs. A use receipt never changes Cargo files. */
export function reclaimLeastRecentlyUsed(directory, limitBytes = TEST_CACHE_LIMIT_BYTES) {
  if (!Number.isFinite(limitBytes) || limitBytes < 0) throw new Error("Invalid Rust test cache limit.");
  return withReclaimLock(directory, () => reclaim(directory, limitBytes));
}

function reclaim(directory, limitBytes) {
  const receipts = join(directory, ".last-used");
  const units = collectUnits(directory);
  const activeReceipts = new Set();
  for (const unit of units) {
    const path = useReceipt(receipts, unit.key);
    activeReceipts.add(basename(path));
    const lastUsed = lstatSync(path, { throwIfNoEntry: false })?.mtimeMs ?? 0;
    unit.mtime = Math.max(unit.mtime, lastUsed);
  }
  if (existsSync(receipts)) {
    for (const name of readdirSync(receipts)) {
      if (!activeReceipts.has(name)) rmSync(join(receipts, name), { force: true });
    }
  }
  units.sort((a, b) => a.mtime - b.mtime || a.key.localeCompare(b.key));
  let total = units.reduce((sum, unit) => sum + unit.size, 0);
  const removed = [];
  for (const unit of units) {
    if (total <= limitBytes) break;
    const dirs = new Set(unit.files.map((path) => {
      const { root, profile, parts } = artifactParts(directory, path);
      const [kind, name] = parts;
      return profile && cargoUnitDirectories.has(kind) && name ? join(root, kind, name) : "";
    }).filter(Boolean));
    // Invalidate Cargo's freshness record before removing any of its outputs.
    for (const dir of dirs) {
      if (dir.includes(sep + ".fingerprint" + sep)) {
        rmSync(dir, { recursive: true, force: true });
      }
    }
    for (const path of unit.files) rmSync(path, { force: true });
    for (const dir of dirs) rmSync(dir, { recursive: true, force: true });
    rmSync(useReceipt(receipts, unit.key), { force: true });
    total -= unit.size;
    removed.push(...unit.files);
  }
  return { total, removed };
}

export function prepareSharedTarget(directory = SHARED_TARGET) {
  mkdirSync(directory, { recursive: true });
  const marker = join(directory, CACHE_MARKER_NAME);
  if (!existsSync(marker)) {
    // Publish the completed marker atomically when two drivers initialize together.
    const temporary = mkdtempSync(join(directory, ".marker-"));
    try {
      const path = join(temporary, CACHE_MARKER_NAME);
      writeFileSync(path, CACHE_MARKER);
      try {
        linkSync(path, marker);
      } catch (error) {
        if (error.code !== "EEXIST") throw error;
      }
    } finally {
      rmSync(temporary, { recursive: true, force: true });
    }
  }
  if (readFileSync(marker, "utf8") !== CACHE_MARKER) {
    throw new Error(`Expected a test-driver cache marker at ${marker}`);
  }
  return directory;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { code, signal } = await runProtectedCommand();
  process.exitCode = code ?? (signal ? 128 + constants.signals[signal] : 1);
  // Preserve POSIX's termination receipt after releasing the cache lease.
  if (signal && process.platform !== "win32") process.kill(process.pid, signal);
}
