/* 运行时入口：产品侧用宿主提供的可执行文件启动引擎子进程。
 *
 * 只做进程管理：spawn、等就绪行、交回连接信息、停止。不内嵌引擎、不做
 * 进程内调用、不缓存引擎状态——引擎与产品之间仍只经 HTTP 服务接口。
 */

import { spawn, type ChildProcess } from "node:child_process";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { mkdtemp, mkdir, rm, open, lstat } from "node:fs/promises";
import { constants } from "node:fs";

import { secureWindowsFile } from "./windows-private-file.js";

/** Engine stdout ready line: `Engine started: http://host:port (…)` */
const READY_PREFIX = "Engine started: ";
/** Regex parsing the listen address out of the ready line (including CRLF). */
const READY_URL_RE = /(https?:\/\/\S+?)(?:\s|\(|$)/;
const MAX_READY_LINE_LENGTH = 64 * 1024;
const MAX_STARTUP_DIAGNOSTIC_LENGTH = 256;
// After the child exits, its stderr can still deliver a final chunk, so the rejection waits for `close`.
// `close` also waits for every stream to end, and a descendant that inherited the streams keeps them
// open after the Engine itself is gone. That wait is bounded: the diagnostic is whatever arrived by then.
const EXIT_STDERR_DRAIN_MS = 2_000;
// Only known complete engine diagnostics are safe to expose.
const SCHEMA_VERSION_DIAGNOSTIC_RE = /^Engine failed: cannot initialize SQLite store: SQLite schema version mismatch \(found -?[0-9]{1,10}, expected -?[0-9]{1,10}\)\. Use a compatible engine or back up and upgrade the database\.$/;
const DEPLOYMENT_GUARD_DIAGNOSTIC = "Engine failed: local deployment guard is already held by another process";

/** Startup timed out or the child exited before readiness. Spawn errors remain OS errors. */
export class EngineStartupError extends Error {
  constructor(message: string, /** Engine-authored text for human logs only. */ readonly diagnostic?: string) {
    super(message);
  }
}

function captureStartupDiagnostic(stderr: NonNullable<ChildProcess["stderr"]>) {
  let diagnostic: string | undefined;
  // Discard an oversized line until its next LF, without retaining its prefix or suffix.
  let pending: string | undefined = "";
  const onChunk = (chunk: string) => {
    if (diagnostic !== undefined) return;
    let start = 0;
    while (start < chunk.length) {
      const newline = chunk.indexOf("\n", start);
      const end = newline === -1 ? chunk.length : newline;
      if (pending !== undefined) {
        pending = pending.length + end - start <= MAX_STARTUP_DIAGNOSTIC_LENGTH
          ? pending + chunk.slice(start, end) : undefined;
      }
      if (newline === -1) return;
      if (pending !== undefined) {
        const line = pending.endsWith("\r") ? pending.slice(0, -1) : pending;
        if (line === DEPLOYMENT_GUARD_DIAGNOSTIC || SCHEMA_VERSION_DIAGNOSTIC_RE.exec(line)?.[0] === line) {
          diagnostic = line;
          pending = "";
          return;
        }
      }
      pending = "";
      start = newline + 1;
    }
  };
  stderr.setEncoding("utf8");
  stderr.on("data", onChunk);
  return {
    get diagnostic() { return diagnostic; },
    stop() {
      stderr.off("data", onChunk);
      stderr.resume();
    },
  };
}

export interface StartEngineOptions {
  /** 引擎可执行文件路径（RT-03 两个来源之一：宿主指定）。省略时解析当前平台的 npm 平台包
   * `@anywhere-x/engine-<os>-<cpu>` 里的可执行文件。相对路径按宿主工作目录解析。
   * 给了但为空或仅含空白时拒绝启动，不当作省略。 */
  executablePath?: string;
  /** 引擎数据根（RT-07）：引擎实例的地盘——SQLite 库（配置里相对路径按它解析）、
   * 锁文件、临时配置都落在它下面。不给则用临时目录，停止时清理。
   * 它只决定引擎自己的数据落点；设备侧运行内容（媒体、进程日志）按设备定义的
   * data_root 落，不受它影响。 */
  dataDir?: string;
  /** 监听端口，缺省 0（引擎自选空闲端口，就绪行里带实际地址，RT-05）。
   * 显式给出时覆盖 config 里的 `server.port`（RT-08）。 */
  port?: number;
  /** 监听地址，缺省 127.0.0.1。显式给出时覆盖 config 里的 `server.host`（RT-08）。 */
  host?: string;
  /** 部署配置对象（RT-08）：形状就是部署配置树（server / components / auth，
   * 与 YAML 同构）。给了就以它为准（不走环境变量兜底），序列化成 JSON 落在
   * 数据根传给 `--config`；host/port 参数仍可覆盖 server.host/port。 */
  config?: Record<string, unknown>;
  /** 等就绪行的毫秒数，缺省 30000。 */
  readyTimeoutMs?: number;
  /** 请求优雅退出后等待的毫秒数，超时才强制终止（RT-06）。缺省 10000。 */
  stopTimeoutMs?: number;
  /** 额外环境变量（合并进子进程环境）。 */
  env?: Record<string, string>;
}

export interface EngineProcess {
  /** 引擎的 HTTP 基地址（来自就绪行，RT-05）。 */
  baseUrl: string;
  /** 引擎子进程 PID。 */
  pid: number;
  /** 原始子进程对象（高级用法：自己接管 stdio）。 */
  child: ChildProcess;
  /** 停止引擎（幂等，RT-06）。 */
  stop: () => Promise<StopResult>;
}

export interface StopResult {
  /** 实际退出方式：`terminated`（SIGTERM 生效）或 `killed`（超时后 SIGKILL）。 */
  how: "terminated" | "killed";
  /** 退出码（SIGKILL 时为 null）。 */
  code: number | null;
}

/**
 * 启动引擎子进程（单机形态：SQLite + 进程内总线，RT-04）。
 *
 * 只按 stdout 上换行结束的就绪行 `Engine started: http://…` 判定就绪（RT-05）。
 * 启动失败报告超时或退出状态，并收尾子进程。`EngineStartupError.diagnostic`
 * 仅包含引擎在退出前报告的白名单诊断，供宿主写入人可读日志。
 */
export async function startEngine(options: StartEngineOptions = {}): Promise<EngineProcess> {
  const executable = await engineExecutable(options);

  // 数据根（RT-07）：相对路径只按宿主工作目录解析一次，配置与子进程共用此根；
  // 不给则临时目录（停止时清理），调用方目录在启动前创建并保留。
  const dataDir = resolve(options.dataDir ?? (await mkdtemp(join(tmpdir(), "anywhere-"))));
  const cleanupDataDir = options.dataDir === undefined;
  await mkdir(dataDir, { recursive: true });

  // RT-08：给了 config 就以它为准（不走环境变量兜底），JSON 落在数据根；
  // host/port 显式参数覆盖 config 里的 server.host/port（与引擎 --host/--port 同语义）
  const configArgs: string[] = [];
  const hostFlags: string[] = [];
  const portFlags: string[] = [];
  if (options.config !== undefined) {
    try {
      const merged = structuredClone(options.config);
      merged.server = { ...(merged.server as object ?? {}) };
      if (options.host !== undefined) (merged.server as Record<string, unknown>).host = options.host;
      // 缺省 port 0 = 引擎自选空闲端口（与无 config 路径同一缺省，避免并行实例撞 8787）
      const server = merged.server as Record<string, unknown>;
      server.port = options.port ?? server.port ?? 0;
      const configPath = join(dataDir, "engine-config.json");
      const encoded = JSON.stringify(merged, null, 2);
      const previous = await lstat(configPath).catch((error: NodeJS.ErrnoException) => {
        if (error.code === 'ENOENT') return undefined;
        throw error;
      });
      if (previous && (!previous.isFile() || previous.nlink !== 1 || previous.isSymbolicLink())) throw new Error('Runtime config must be an ordinary unlinked file');
      const file = await open(configPath, constants.O_RDWR | constants.O_CREAT, 0o600);
      try {
        // mode on open only affects new files. Tighten an existing file before
        // writing deployment secrets, not afterwards.
        if (process.platform === 'win32') await secureWindowsFile(configPath);
        else await file.chmod(0o600);
        const [held, named] = await Promise.all([file.stat({bigint:true}), lstat(configPath,{bigint:true})]);
        if (!named.isFile() || named.isSymbolicLink() || named.nlink !== 1n || held.dev !== named.dev || held.ino !== named.ino) throw new Error('Runtime config changed before private write');
        await file.truncate(0);
        await file.writeFile(encoded, "utf8");
      } finally {
        await file.close();
      }
      configArgs.push("--config", configPath);
    } catch (error) {
      if (cleanupDataDir) await rm(dataDir, { recursive: true, force: true });
      throw error;
    }
  } else {
    // 无配置路径：环境变量兜底 + 显式参数（缺省 port 0 = 引擎自选空闲端口）
    configArgs.push("--config", "");
    hostFlags.push("--host", options.host ?? "127.0.0.1");
    portFlags.push("--port", String(options.port ?? 0));
  }

  let child: ChildProcess;
  try {
    child = spawn(
      executable,
      [...configArgs, ...hostFlags, ...portFlags, ...(process.platform === "win32" ? ["--parent-control"] : [])],
      {
        cwd: dataDir,
        env: {
          ...process.env,
          ...(options.config === undefined
            ? { ANYWHERE_DEPLOYMENT: "single" } // RT-04：无配置时单机形态兜底
            : {}),
          ...options.env,
        },
        stdio: [process.platform === "win32" ? "pipe" : "ignore", "pipe", "pipe"],
        windowsHide: true,
      },
    );
  } catch (error) {
    if (cleanupDataDir) await rm(dataDir, { recursive: true, force: true }).catch(() => {});
    throw error;
  }

  // Observe close before readiness: failed spawn emits error without an exit,
  // then close. Both startup rejection and timeout cleanup wait for this one end.
  const closed = new Promise<void>(resolveClosed => child.once("close", () => resolveClosed()));
  const stdout = child.stdout!;
  stdout.setEncoding("utf8");
  const startupStderr = captureStartupDiagnostic(child.stderr!);
  // A failed Windows control write still leaves stop() waiting for actual exit,
  // with its existing forced-exit deadline.
  child.stdin?.on("error", () => {});

  const readyTimeoutMs = options.readyTimeoutMs ?? 30_000;
  const baseUrl = await new Promise<string>((resolveReady, rejectReady) => {
    // undefined means an oversized line is being discarded until its newline.
    let pending: string | undefined = "";
    const timer = setTimeout(() => {
      cleanup();
      rejectReady(new EngineStartupError(`引擎 ${readyTimeoutMs}ms 内未就绪。`));
    }, readyTimeoutMs);

    const onError = (error: Error) => {
      cleanup();
      // Preserve ENOENT/EACCES as structured spawn failures for the caller.
      rejectReady(error);
    };
    const onExit = (code: number | null, signal: NodeJS.Signals | null) => {
      cleanup();
      const status = signal === null ? `退出码 ${code}` : `信号 ${signal}`;
      // Stderr can deliver its final chunk after the process exit event, so the rejection waits for the
      // streams to close; but only for so long. The timer above is cleared by now, and nothing else would
      // ever reject if a descendant of the Engine still held the streams open.
      void Promise.race([closed, new Promise<void>((resolveTimedOut) => setTimeout(resolveTimedOut, EXIT_STDERR_DRAIN_MS))])
        .then(() => rejectReady(new EngineStartupError(`引擎启动即退（${status}）。`, startupStderr.diagnostic)));
    };

    const onChunk = (chunk: string) => {
      const parts = chunk.split("\n");
      const tail = parts.pop()!;
      for (const part of parts) {
        const line = pending === undefined ? undefined : pending + part;
        pending = "";
        if (line === undefined || line.length > MAX_READY_LINE_LENGTH || !line.startsWith(READY_PREFIX)) continue;
        const match = READY_URL_RE.exec(line.slice(READY_PREFIX.length));
        if (match === null) continue;
        cleanup();
        resolveReady(match[1]);
        return;
      }
      if (pending !== undefined) {
        pending = pending.length + tail.length > MAX_READY_LINE_LENGTH ? undefined : pending + tail;
      }
    };

    function cleanup() {
      clearTimeout(timer);
      stdout.off("data", onChunk);
      stdout.resume();
      child.off("exit", onExit);
      child.off("error", onError);
    }

    stdout.on("data", onChunk);
    child.on("exit", onExit);
    child.once("error", onError);
  }).catch(async (err: Error) => {
    // 失败路径统一收尾：杀掉子进程、清理临时目录
    if (child.pid !== undefined && child.exitCode === null && child.signalCode === null && !child.killed) {
      child.kill("SIGKILL");
    }
    // `close` follows the exit once the streams have ended. A descendant of the Engine that inherited them
    // keeps them open after the Engine is gone, and killing the Engine cannot reach it; so this wait is
    // bounded by the same margin as the one after an exit. The error is the caller's either way.
    await Promise.race([closed, new Promise<void>((resolveTimedOut) => setTimeout(resolveTimedOut, EXIT_STDERR_DRAIN_MS))]);
    if (cleanupDataDir) await rm(dataDir, { recursive: true, force: true }).catch(() => {});
    throw err;
  }).finally(() => startupStderr.stop());

  let stopping: Promise<StopResult> | undefined;
  const stop = (): Promise<StopResult> => {
    stopping ??= (async () => {
      const hasExited = () => child.exitCode !== null || child.signalCode !== null;
      try {
        if (!hasExited()) {
          // Windows cannot deliver POSIX SIGTERM: use the inherited SDK-only
          // control pipe to reach the same drain, then keep the bounded fallback.
          if (process.platform === 'win32') child.stdin!.end('shutdown\n');
          else child.kill("SIGTERM");
          const exited = await new Promise<boolean>((resolveExit) => {
            const finish = (value: boolean) => {
              clearTimeout(timer);
              child.off("exit", onExit);
              resolveExit(value);
            };
            const onExit = () => finish(true);
            const timer = setTimeout(() => finish(false), options.stopTimeoutMs ?? 10_000);
            child.once("exit", onExit);
            if (hasExited()) finish(true);
          });
          if (!exited && !hasExited()) {
            child.kill("SIGKILL");
            await new Promise<void>(resolveKill => child.once("exit", () => resolveKill()));
          }
        }
        return { how: child.signalCode === "SIGKILL" ? "killed" : "terminated", code: child.exitCode };
      } finally {
        // Also clean automatic private config when the child exited before stop.
        if (cleanupDataDir) await rm(dataDir, { recursive: true, force: true }).catch(() => {});
      }
    })();
    return stopping;
  };

  return { baseUrl, pid: child.pid!, child, stop };
}

/** 停止引擎（等价于 `engineProcess.stop()`，RT-06 幂等）。 */
export async function stopEngine(engine: EngineProcess): Promise<StopResult> {
  return engine.stop();
}

/**
 * 引擎可执行文件恰好来自两个来源之一，顺序固定（RT-03）：宿主以 executablePath 参数指定
 * （相对路径按宿主工作目录解析），否则当前平台的 npm 平台包。没有任何环境变量指名引擎可执行文件。
 * 不搜索 PATH，不在文件系统上按约定位置查找，不使用同级的源码或构建目录。
 * 只有省略（undefined；JSON 选项对象里表示缺省的 null 也一样）才算未指定：给了但为空或仅含空白，是指定却
 * 没指名任何文件，在创建数据根和子进程之前拒绝，指名两个来源并说明给的是空白，不退回平台包。
 * 宿主的路径变量没配上时，不能悄悄启动平台包里的另一个引擎。
 */
async function engineExecutable(options: Pick<StartEngineOptions, "executablePath">): Promise<string> {
  const designated = options.executablePath;
  // `null` is outside the declared type, but it is what a JSON options object carries for an absent value,
  // and it reads as omitted, as it always has. Any other non-string throws the TypeError it always threw.
  // The blank designation is refused here, before the entry package is loaded, so that nothing is
  // imported, created or started for it.
  if (designated != null && !designated.trim()) throw new Error(blankDesignation());
  if (designated != null) {
    // Resolve against the host cwd before starting the child in its data directory.
    return resolve(designated);
  }
  // The entry package is an optional dependency: it is loaded only here, on the fallback path,
  // so a host that designates its own engine never depends on it being installed.
  let entry: typeof import("@anywhere-x/engine");
  try {
    entry = await import("@anywhere-x/engine");
  } catch (error) {
    throw new Error(noEngineSource(), { cause: error });
  }
  let executable: string;
  try {
    executable = await entry.engineExecutable();
  } catch (error) {
    // A missing platform package is "no source". Anything else (the executable is gone, cannot
    // be read, or its manifest does not describe this platform) is handled like a designated
    // executable that cannot be executed: the structured error is kept, no other source is tried.
    if ((error as NodeJS.ErrnoException).code !== "ERR_ENGINE_PLATFORM_PACKAGE_MISSING") throw error;
    throw new Error(noEngineSource(), { cause: error });
  }
  return executable;
}

function noEngineSource(): string {
  return "未指定引擎可执行文件路径，当前平台也未安装可用的引擎平台包。"
    + "请设置 StartEngineOptions.executablePath，"
    + "或安装当前平台的 @anywhere-x/engine-<os>-<cpu>。";
}

// Its own message, not `noEngineSource()`: the platform package may well be installed here, and a host
// told to install it would install it and be refused again. What was wrong is the blank designation.
function blankDesignation(): string {
  return "StartEngineOptions.executablePath 给了但为空或仅含空白，未指名任何引擎可执行文件，不退回平台包。"
    + "请设置非空的 StartEngineOptions.executablePath，"
    + "或省略它并安装当前平台的 @anywhere-x/engine-<os>-<cpu>。";
}

/** RT-10: explicit offline operation. Never infer a remote store from the host environment. */
export async function upgradeEngineDatabase(options: {
  executablePath?: string;
  dataDir: string;
  sqlitePath: string;
}): Promise<void> {
  const executable = await engineExecutable(options);
  const cwd = resolve(options.dataDir);
  if (!options.sqlitePath.trim() || options.sqlitePath === ":memory:") {
    throw new Error("升级需要指定本机 SQLite 文件。");
  }
  await mkdir(cwd, { recursive: true, mode: 0o700 });
  await new Promise<void>((resolve, reject) => {
    const child = spawn(executable, ["db", "upgrade", "--sqlite", options.sqlitePath], {
      cwd, stdio: "ignore", windowsHide: true,
      env: { PATH: process.env.PATH, HOME: process.env.HOME, SystemRoot: process.env.SystemRoot,
        USERPROFILE: process.env.USERPROFILE, TEMP: process.env.TEMP, TMP: process.env.TMP },
    });
    child.once("error", reject);
    child.once("close", (code, signal) => {
      if (code === 0) resolve();
      else reject(new EngineStartupError(`引擎数据库升级失败（${signal ?? code}），请确认引擎已停止并检查数据库版本和备份。`));
    });
  });
}
