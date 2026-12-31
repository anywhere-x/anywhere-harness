/* @proves RT-01 RT-04 RT-05 RT-06 RT-07 RT-08
 * @scenario runtime-private-config@a7d702c6a5bc06f0
 * @scenario engine-runtime-launch@cadfed099384cd94
 */
import test from "node:test";
import assert from "node:assert/strict";
import { spawnSync, type ChildProcess } from "node:child_process";
import { on } from "node:events";
import { chmodSync, cpSync, existsSync, linkSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, statSync, writeFileSync } from "node:fs";
import { basename, dirname, join } from "node:path";
import { tmpdir } from "node:os";
import { setImmediate, setTimeout as delay } from "node:timers/promises";
import { fileURLToPath, pathToFileURL } from "node:url";

import { startEngine, stopEngine, upgradeEngineDatabase } from "../dist/index.js";
import { createEngineFixture, fixtureUrl, readFixtureReport } from "./engine-fixture.ts";

let onSplitReadySpawn: ((child: ChildProcess) => void) | undefined;
const { root, executablePath } = createEngineFixture(child => onSplitReadySpawn?.(child));
const parentControlArgs = process.platform === "win32" ? ["--parent-control"] : [];

function assertPrivateConfig(file: string): void {
  if (process.platform !== "win32") {
    assert.equal(statSync(file).mode & 0o777, 0o600);
    return;
  }
  const systemRoot = process.env.SystemRoot ?? process.env.SYSTEMROOT;
  assert.ok(systemRoot, "SystemRoot is required for checking a Windows DACL");
  const quoted = "'" + file.replaceAll("'", "''") + "'";
  const powershell = join(systemRoot, "System32/WindowsPowerShell/v1.0/powershell.exe");
  const script = [
    "$ErrorActionPreference='Stop'",
    "$sid=[Security.Principal.SecurityIdentifier]",
    "$user=[Security.Principal.WindowsIdentity]::GetCurrent().User.Value",
    "$acl=Get-Acl -LiteralPath " + quoted,
    "$rules=@($acl.GetAccessRules($true,$true,$sid) | ForEach-Object { [ordered]@{sid=$_.IdentityReference.Value; allow=($_.AccessControlType -eq 'Allow'); full=($_.FileSystemRights -eq 'FullControl'); inherited=$_.IsInherited} })",
    "[ordered]@{ owner=$acl.GetOwner($sid).Value; user=$user; protected=$acl.AreAccessRulesProtected; rules=$rules } | ConvertTo-Json -Compress -Depth 4",
  ].join("; ");
  const result = spawnSync(powershell, ["-NoLogo", "-NoProfile", "-NonInteractive", "-EncodedCommand", Buffer.from(script, "utf16le").toString("base64")],
    { windowsHide: true, encoding: "utf8", timeout: 10000 });
  assert.ifError(result.error);
  assert.equal(result.status, 0, result.stderr);
  const acl = JSON.parse(result.stdout) as { owner: string; user: string; protected: boolean; rules: { sid: string; allow: boolean; full: boolean; inherited: boolean }[] };
  assert.equal(acl.owner, acl.user);
  assert.equal(acl.protected, true);
  assert.deepEqual(acl.rules.map(rule => rule.sid).sort(), [acl.user, "S-1-5-18", "S-1-5-32-544"].sort());
  for (const rule of acl.rules) assert.deepEqual({ allow: rule.allow, full: rule.full, inherited: rule.inherited }, { allow: true, full: true, inherited: false });
}

// @scenario engine-runtime-missing-platform@98bb72ea520410a9
test("宿主未指定引擎、当前平台也没有平台包时明确报错并指出两个来源，且不创建数据根", async t => {
  // The scenario's given: the launcher and the entry package are installed and the platform package
  // of this platform is not. That is constructed here, in a consumer project of its own, and not
  // read off this checkout: the repository's own install does carry the platform package of the
  // machine it runs on (engine-runtime declares it optional), so a test that relied on its absence
  // passed only until the lockfile was repaired.
  const repository = fileURLToPath(new URL("../../../", import.meta.url));
  const root = mkdtempSync(join(realpathSync(tmpdir()), "runtime missing platform "));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const scope = join(root, "node_modules", "@anywhere-x");
  // Every dependency of the launcher, laid out the way `npm install` lays it out: real directories
  // under node_modules, never a link into the repository, so nothing resolves back to this tree.
  const copy = (name: string, source: string, files: string[]) => {
    mkdirSync(join(scope, name), { recursive: true });
    for (const file of files) cpSync(join(source, file), join(scope, name, file), { recursive: true });
  };
  copy("engine-runtime", join(repository, "packages/engine-runtime"), ["dist", "package.json"]);
  copy("engine-sdk", join(repository, "packages/engine-sdk"), ["dist", "package.json", "src"]);
  copy("engine", join(repository, "packages/engine"), ["src", "package.json"]);
  const launcher = await import(pathToFileURL(join(scope, "engine-runtime", "dist", "index.js")).href) as typeof import("../dist/index.js");
  assert.equal(existsSync(join(scope, `engine-${process.platform}-${process.arch}`)), false, "the consumer project holds a platform package");
  // The fixture executable is on disk and named in the CHILD's environment: neither is a way to
  // designate the engine.
  const dataDir = join(root, "must-not-create");
  // No environment variable names an engine any more (RT-03): the variable that once did is
  // deliberately handed to the child here, as a decoy proving the launcher no longer reads it.
  // Should the start not be refused, the engine it started must not outlive the test: a launcher
  // that resolved an engine here would leave one running with no one to stop it, and hold the
  // whole test process open after its last case.
  let started: Awaited<ReturnType<typeof launcher.startEngine>> | undefined;
  const refusal = await launcher.startEngine({ dataDir, env: { ANYWHERE_ENGINE_BIN: executablePath } })
    .then(engine => { started = engine; return undefined; }, (error: unknown) => error);
  t.after(() => started?.stop());
  assert.ok(refusal instanceof Error, "the start was not refused: an engine was found where the scenario says there is none");
  assert.match((refusal as Error).message, /未指定引擎可执行文件路径.*StartEngineOptions\.executablePath.*@anywhere-x\/engine-<os>-<cpu>/u);
  assert.equal(existsSync(dataDir), false);
});

test("相对 executablePath 按宿主工作目录解析，缺省参数为单机形态", async t => {
  const hostCwd = process.cwd();
  process.chdir(root);
  t.after(() => {
    process.chdir(hostCwd);
  });
  const dataDir = "from-relative";
  const engine = await startEngine({ executablePath: basename(executablePath), dataDir });
  try {
    assert.equal(engine.baseUrl, fixtureUrl);
    const report = readFixtureReport(join(root, dataDir, "fixture.json"));
    assert.deepEqual(report.args, ["--config", "", "--host", "127.0.0.1", "--port", "0", ...parentControlArgs]);
    assert.equal(report.deployment, "single");
  } finally {
    assert.deepEqual(await stopEngine(engine), { how: "terminated", code: 0 });
  }
});

test("绝对 executablePath 按原样启动，实际就绪地址与请求端口独立", async () => {
  const dataDir = join(root, "explicit");
  const engine = await startEngine({ executablePath, dataDir, port: 0, host: "localhost" });
  try {
    assert.equal(engine.baseUrl, fixtureUrl);
    assert.ok(engine.pid > 0);
    const report = readFixtureReport(join(dataDir, "fixture.json"));
    assert.deepEqual(report.args, ["--config", "", "--host", "localhost", "--port", "0", ...parentControlArgs]);
  } finally {
    await engine.stop();
  }
});

test("就绪地址按完整行读取，兼容跨块端口和 CRLF", async () => {
  let child: ChildProcess | undefined;
  const spawned = new Promise<ChildProcess>(resolve => {
    onSplitReadySpawn = process => {
      child = process;
      resolve(process);
    };
  });
  let settled = false;
  const markSettled = () => { settled = true; };
  const startup = startEngine({ executablePath, env: { RUNTIME_FIXTURE_MODE: "split-ready" } });
  void startup.then(markSettled, markSettled);
  try {
    const fixture = await Promise.race([spawned, startup.then(() => assert.fail("fixture process was not observed"))]);
    const output = on(fixture.stdout!, "data", { signal: AbortSignal.timeout(10_000) });
    try {
      for (const expected of ["Engine started: http://127.0.0.1:32", "769\r"]) {
        let received = "";
        while (received.length < expected.length) {
          const { value, done } = await output.next();
          if (done) assert.fail("fixture stdout ended before the expected fragment");
          received += value[0];
        }
        assert.equal(received, expected);
        // Let all promise reactions from this stdout event run before unblocking the next write.
        await setImmediate();
        assert.equal(settled, false, "startup must wait for the newline");
        fixture.stdin!.write("next\n");
      }
      assert.equal((await startup).baseUrl, fixtureUrl);
    } finally {
      await output.return?.();
    }
  } finally {
    onSplitReadySpawn = undefined;
    if (!settled) child?.kill("SIGKILL");
    const engine = await startup.catch(() => undefined);
    await engine?.stop();
  }
});

test("启动即退只报告退出码，避免泄露子进程输出", async () => {
  await assert.rejects(startEngine({ executablePath, env: { RUNTIME_FIXTURE_MODE: "exit" } }), {
    message: "引擎启动即退（退出码 23）。",
  });
});

test("引擎即退而后代仍持有其标准流时，启动失败仍在有界时间内报告，不随流一起挂住", async () => {
  // `close` waits for the streams to end as well as for the exit, and a descendant that inherited them
  // keeps them open. The rejection used to wait for that and nothing else: with the ready timer already
  // cleared, nothing was left to reject. The whole standard suite once stood still on a test that
  // started such an Engine. The wait is bounded now; the exit status is still what is reported.
  const holderStop = join(mkdtempSync(join(tmpdir(), "engine-fixture-holder-")), "stop");
  try {
    const started = Date.now();
    await assert.rejects(startEngine({
      executablePath,
      env: { RUNTIME_FIXTURE_MODE: "exit-with-holder", RUNTIME_FIXTURE_HOLDER_STOP: holderStop },
    }), { message: "引擎启动即退（退出码 23）。" });
    const elapsed = Date.now() - started;
    // Far below the ready timeout, which is not what ends this wait; and never unbounded, which is the point.
    assert.ok(elapsed < 10_000, `rejection took ${elapsed}ms; the wait for the streams is not bounded`);
  } finally {
    writeFileSync(holderStop, "");
    // Wait for the holder to be gone rather than for a fixed sleep: it polls the stop file every
    // 50ms and leaves an `.exited` marker right before exiting. Bounded so a stuck holder fails
    // the test instead of hanging the suite.
    await waitForFile(holderStop + ".exited", 10_000);
  }
});

/** Poll for a file the test cannot be notified about, with a deadline that fails loudly. */
async function waitForFile(file: string, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!existsSync(file)) {
    assert.ok(Date.now() < deadline, `timed out waiting for ${basename(file)} to appear`);
    await delay(10);
  }
}

test("启动即退仅透传完整白名单诊断行，保持实际退出码", async () => {
  const diagnostic = "Engine failed: cannot initialize SQLite store: SQLite schema version mismatch (found -12, expected 27). Use a compatible engine or back up and upgrade the database.";
  const stderr = [
    `${"x".repeat(4096)}${diagnostic.replace("-12", "10")}\nconfig password=fixture-secret\n${diagnostic.slice(0, 80)}`,
    `${diagnostic.slice(80)}\r\nBearer fixture-token\n`,
  ];
  await assert.rejects(startEngine({ executablePath, env: {
    RUNTIME_FIXTURE_MODE: "exit", RUNTIME_FIXTURE_STDERR: JSON.stringify(stderr),
  } }), (error: Error & { diagnostic?: string }) => {
    assert.equal(error.message, "引擎启动即退（退出码 23）。");
    assert.equal(error.diagnostic, diagnostic);
    return true;
  });
});

test("启动即退时保留部署锁占用诊断，忽略带有附加内容的行", async () => {
  const diagnostic = "Engine failed: local deployment guard is already held by another process";
  await assert.rejects(startEngine({ executablePath, env: {
    RUNTIME_FIXTURE_MODE: "exit",
    RUNTIME_FIXTURE_STDERR: JSON.stringify([`${diagnostic} token=fixture-secret\n${diagnostic.slice(0, 48)}`, `${diagnostic.slice(48)}\r\n`]),
  } }), (error: Error & { diagnostic?: string }) => {
    assert.equal(error.message, "引擎启动即退（退出码 23）。");
    assert.equal(error.diagnostic, diagnostic);
    return true;
  });
});

test("拒绝附带凭证、控制字符、超长字段或不完整的相似诊断", async () => {
  const diagnostic = "Engine failed: cannot initialize SQLite store: SQLite schema version mismatch (found 10, expected 11). Use a compatible engine or back up and upgrade the database.";
  const stderr = [
    `${diagnostic} path=/private/database\n`,
    `token=fixture-secret ${diagnostic}\n`,
    `${diagnostic}\u2028\n`,
    `${diagnostic.replace("found 10", `found ${"1".repeat(300)}`)}\n`,
    diagnostic, // Rust's diagnostic is always terminated by a newline.
  ].join("");
  await assert.rejects(startEngine({ executablePath, env: {
    RUNTIME_FIXTURE_MODE: "exit", RUNTIME_FIXTURE_STDERR: JSON.stringify([stderr, ""]),
  } }), (error: Error & { diagnostic?: string }) => {
    assert.equal(error.message, "引擎启动即退（退出码 23）。");
    assert.equal(error.diagnostic, undefined);
    return true;
  });
});

test("stderr 诊断不改变 stdout 就绪或超时的结果", async () => {
  const diagnostic = "Engine failed: cannot initialize SQLite store: SQLite schema version mismatch (found 10, expected 11). Use a compatible engine or back up and upgrade the database.";
  const env = { RUNTIME_FIXTURE_STDERR: JSON.stringify([`${diagnostic}\n`, ""]) };
  const engine = await startEngine({ executablePath, env });
  try {
    assert.equal(engine.baseUrl, fixtureUrl);
  } finally {
    await engine.stop();
  }
  await assert.rejects(startEngine({ executablePath, readyTimeoutMs: 500, env: { ...env, RUNTIME_FIXTURE_MODE: "no-ready" } }),
    (error: Error & { diagnostic?: string }) => {
      assert.match(error.message, /500ms 内未就绪/);
      assert.equal(error.diagnostic, undefined);
      return true;
    });
});

test("部署配置在写入前收紧权限，显式 host / port 覆盖原配置", async () => {
  const dataDir = join(root, "private-config");
  mkdirSync(dataDir);
  const configPath = join(dataDir, "engine-config.json");
  writeFileSync(configPath, "{}");
  if (process.platform !== "win32") chmodSync(configPath, 0o644);
  const config = {
    server: { deployment_mode: "single", host: "127.0.0.1", port: 1 },
    auth: { allow_product_registration: true },
  };
  const engine = await startEngine({ executablePath, dataDir, config, host: "localhost", port: 0 });
  try {
    assertPrivateConfig(configPath);
    assert.deepEqual(readFixtureReport(join(dataDir, "fixture.json")).args, ["--config", configPath, ...parentControlArgs]);
    assert.deepEqual(JSON.parse(readFileSync(configPath, "utf8")), {
      server: { deployment_mode: "single", host: "localhost", port: 0 },
      auth: config.auth,
    });
    assert.equal(config.server.host, "127.0.0.1");
    assert.equal(config.server.port, 1);
  } finally {
    await engine.stop();
  }
});

test("硬链接部署配置在截断前拒绝", async () => {
  const dataDir = join(root, "linked-config");
  mkdirSync(dataDir);
  const target = join(dataDir, "external.json");
  writeFileSync(target, "must remain unchanged");
  linkSync(target, join(dataDir, "engine-config.json"));
  await assert.rejects(startEngine({ executablePath, dataDir, config: {} }), /ordinary unlinked file/);
  assert.equal(readFileSync(target, "utf8"), "must remain unchanged");
});

// @scenario runtime-data-dir-paths@45c26b1056d6544d
for (const absolute of [false, true]) {
  for (const existing of [true, false]) {
    for (const configured of [true, false]) {
      const profile = `${absolute ? "absolute" : "relative"}-${existing ? "existing" : "new"}-${configured ? "config" : "no-config"}`;
      test(`dataDir paths: ${profile}`, async () => {
        const hostCwd = process.cwd();
        const relativeDir = join(profile, "data");
        const dataDir = join(root, relativeDir);
        const retainedPath = join(dataDir, "caller.txt");
        if (existing) {
          mkdirSync(dataDir, { recursive: true });
          writeFileSync(retainedPath, "keep caller data");
        }
        process.chdir(root);
        try {
          const engine = await startEngine({
            executablePath,
            dataDir: absolute ? dataDir : relativeDir,
            ...(configured ? { config: { server: { deployment_mode: "single" } } } : {}),
          });
          try {
            assert.equal(realpathSync(readFixtureReport(join(dataDir, "fixture.json")).cwd), realpathSync(dataDir));
          } finally {
            await engine.stop();
          }
          assert.ok(existsSync(join(dataDir, "fixture.json")), "stop removed the caller-owned data root");
          assert.equal(existsSync(join(dataDir, "engine-config.json")), configured);
          if (existing) assert.equal(readFileSync(retainedPath, "utf8"), "keep caller data");
        } finally {
          process.chdir(hostCwd);
        }
      });
    }
  }
}

// @scenario database-offline-upgrade@68d356cab11cefa7
test("升级显式调用同一个程序，使用宿主目录，拒绝非零退出", async () => {
  const dataDir = join(root, "upgrade fixture");
  await upgradeEngineDatabase({ executablePath, dataDir, sqlitePath: "local engine.db" });
  const report = readFixtureReport(join(dataDir, "fixture.json"));
  assert.equal(report.cwd, realpathSync(dataDir));
  assert.deepEqual(report.args, ["db", "upgrade", "--sqlite", "local engine.db"]);
  await assert.rejects(upgradeEngineDatabase({ executablePath, dataDir, sqlitePath: "reject.db" }), /升级失败.*23/);
});
