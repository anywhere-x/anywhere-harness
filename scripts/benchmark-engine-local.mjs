import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { closeSync, constants, openSync } from 'node:fs';
import { access, mkdir, mkdtemp, open, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { delimiter, isAbsolute, join } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

import { BenchmarkError, binarySettings, pinBinary } from './benchmark-engine-fixture.mjs';

const driver = fileURLToPath(new URL('./benchmark-engine.mjs', import.meta.url));
const database = 'bench_fixture';
const REPORT_LIMIT_BYTES = 128 * 1024 * 1024;
const help = `Usage: node scripts/benchmark-engine-local.mjs postgres|mysql|both [benchmark options]

Start fresh loopback SQL and Redis fixtures, then run the benchmark driver.
Both runs PostgreSQL and MySQL serially with a new Redis process each time.
A supplied binary hash is checked before starting the services.

Set ANYWHERE_BENCH_ENGINE_BIN, ANYWHERE_BENCH_ENGINE_SHA256 and
ANYWHERE_BENCH_ENGINE_BUILD to identify the verified cloud build.
Pass absolute installation paths in ANYWHERE_BENCH_PG_BIN (initdb, postgres,
psql), ANYWHERE_BENCH_MYSQL_BASE (bin/mysqld, bin/mysql), and
ANYWHERE_BENCH_REDIS_BIN (redis-server, redis-cli). Only the selected SQL
installation and Redis are required. ANYWHERE_BENCH_SQL_MAX_CONNECTIONS
sets max_connections on the disposable SQL instance when specified.

  --pg-tuned            Start the disposable PostgreSQL fixture on the tuned
                        server tier: shared_buffers=1GB, max_wal_size=4GB.
  --mysql-cached        Give the private MySQL fixture a 1 GiB buffer pool.
                        Leave commit flushing and redo log capacity at their defaults.
  --mysql-tuned         Start the disposable MySQL fixture on the tuned server
                        tier: innodb_flush_log_at_trx_commit=2,
                        innodb_buffer_pool_size=1g, innodb_redo_log_capacity=1g
                        (requires MySQL 8.0.30 or newer; the conda-forge team
                        fixture is 9.7.4).
By default every server setting keeps its original value so new
reports stay comparable with the existing formal batch. The tiers only change
the fixture postgres/mysqld process arguments, never the engine connection
parameters. Every report records the selected tier and its exact server
arguments under sql_fixture_tuning.

For wave, model delay, pool and timeout options run
  node scripts/benchmark-engine.mjs --help

Use --report PATH to save the full JSON to a new file and print only the summary.
`;

function isolatedEnvironment(extra = {}) {
  return { PATH: process.env.PATH, LC_ALL: 'C', ...extra };
}

function installation(env, name) {
  const dir = env[name];
  if (!dir || !isAbsolute(dir)) throw new BenchmarkError(`set ${name} to an absolute installation path`);
  return dir;
}

async function requireExecutable(path, label) {
  try { await access(path, constants.X_OK); }
  catch { throw new BenchmarkError(`${label} is unavailable in the specified installation`); }
}

async function ports() {
  const listeners = [createServer(), createServer()];
  try {
    for (const listener of listeners) await new Promise((resolve, reject) => {
      listener.once('error', reject);
      listener.listen(0, '127.0.0.1', resolve);
    });
    return listeners.map(listener => listener.address().port);
  } finally {
    await Promise.all(listeners.filter(listener => listener.listening).map(listener =>
      new Promise(resolve => listener.close(resolve))));
  }
}

function observeExit(child) {
  const state = { stopped: false, result: null };
  state.done = new Promise(resolve => {
    function finish(code, signal) {
      state.result = { code, signal };
      state.stopped = true;
      resolve(state.result);
    }
    child.once('exit', finish);
    child.once('error', () => { if (child.pid === undefined) finish(null, null); });
  });
  return state;
}

function launch(label, binary, args, root, children, stopSignal = 'SIGTERM') {
  const log = join(root, `${label}.log`);
  const fd = openSync(log, 'wx', 0o600);
  try {
    const child = spawn(binary, args, { cwd: root, env: isolatedEnvironment(), stdio: ['pipe', fd, fd] });
    child.stdin.on('error', () => {});
    const service = { label, child, log, exit: observeExit(child), stopSignal };
    children.push(service);
    return service;
  } finally {
    closeSync(fd);
  }
}

async function deadline(promise, ms, signal) {
  const timeout = new AbortController();
  const waitSignal = signal ? AbortSignal.any([signal, timeout.signal]) : timeout.signal;
  try { return await Promise.race([promise, delay(ms, null, { signal: waitSignal })]); }
  finally { timeout.abort(); }
}

async function stop(service) {
  if (service.exit.stopped) return;
  service.child.kill(service.stopSignal);
  if (await deadline(service.exit.done, 8_000)) return;
  service.child.kill('SIGKILL');
  if (!await deadline(service.exit.done, 5_000)) throw new BenchmarkError(`${service.label} did not exit`);
}

async function initialize(service, signal) {
  service.child.stdin.end();
  const result = await deadline(service.exit.done, 60_000, signal);
  if (result?.code !== 0) throw new BenchmarkError(`${service.label} failed`);
}

async function waitReady(service, marker, signal) {
  const until = performance.now() + 30_000;
  while (performance.now() < until) {
    signal?.throwIfAborted();
    if (service.exit.stopped) break;
    if ((await readFile(service.log, 'utf8')).includes(marker)) return;
    await delay(100, undefined, { signal });
  }
  throw new BenchmarkError(`${service.label} did not start its private listener`);
}

// Explicit SQL fixture tuning tiers. The default tier passes no server
// arguments so new reports stay comparable with the existing formal batch.
// The tuned tiers exist to separate engine-side amplification from
// server-side flush and cache behavior; sizes target the 51.5GB benchmark
// host (about 2% of host memory each).
export const sqlTuningTiers = {
  postgres: {
    default: [],
    // 1g shared_buffers keeps the journal tails, inboxes and view rows of a
    // full benchmark run cached instead of missing through the 128MB default.
    // 4g max_wal_size spreads checkpoints so 120-way commit waves do not
    // stall on full-page-write flush bursts; one run writes far less WAL.
    tuned: ['-c', 'shared_buffers=1GB', '-c', 'max_wal_size=4GB'],
  },
  mysql: {
    default: [],
    cached: ['--innodb_buffer_pool_size=1g'],
    // innodb_flush_log_at_trx_commit=2: the default 1 fsyncs the redo log on
    // every commit, serializing the 120-way commit phase on disk flushes;
    // 2 writes redo to the OS page cache per commit (disposable fixture,
    // 1s OS-crash window).
    // innodb_buffer_pool_size=1g: the 128MB default churns on the benchmark
    // working set.
    // innodb_redo_log_capacity=1g: roomy redo avoids checkpoint flush stalls
    // in commit bursts; requires MySQL 8.0.30+ and supersedes
    // innodb_log_file_size (the team fixture is 9.7.4).
    tuned: [
      '--innodb_flush_log_at_trx_commit=2',
      '--innodb_buffer_pool_size=1g',
      '--innodb_redo_log_capacity=1g',
    ],
  },
};

export function sqlTuningServerArgs(backend, tier) {
  const args = sqlTuningTiers[backend]?.[tier];
  if (!Array.isArray(args)) throw new BenchmarkError(`choose a supported SQL fixture tier for ${backend}`);
  return args.slice();
}

// Splits the launcher-only tuning flags out of the driver argument list and
// returns the selected tier per backend. A flag must match the started
// backend, so a mismatched flag never reaches the benchmark driver.
export function parseSqlTuning(backend, argv) {
  const flags = { '--pg-tuned': 'postgres', '--mysql-tuned': 'mysql', '--mysql-cached': 'mysql' };
  const tier = { postgres: 'default', mysql: 'default' };
  const args = [];
  for (const arg of argv) {
    const target = flags[arg];
    if (!target) { args.push(arg); continue; }
    if (!['postgres', 'mysql', 'both'].includes(backend)) {
      throw new BenchmarkError('choose postgres, mysql or both (see --help)');
    }
    if (backend !== 'both' && backend !== target) {
      throw new BenchmarkError(`${arg} requires the ${target} or both backend`);
    }
    const selected = arg === '--mysql-cached' ? 'cached' : 'tuned';
    if (tier[target] === selected) throw new BenchmarkError(`supply ${arg} at most once`);
    if (tier[target] !== 'default') throw new BenchmarkError('choose one MySQL fixture tier');
    tier[target] = selected;
  }
  return { tier, args };
}

function sqlFixtureTuningRecord(backend, tier) {
  return { backend, tier, server_args: sqlTuningServerArgs(backend, tier) };
}

export async function startPrivateServices(backend, env = process.env, signal, sqlTuning = 'default', stepStats = false) {
  if (backend !== 'postgres' && backend !== 'mysql') throw new BenchmarkError('choose postgres or mysql');
  const postgres = backend === 'postgres';
  const tuningArgs = sqlTuningServerArgs(backend, sqlTuning);
  const sqlLimit = env.ANYWHERE_BENCH_SQL_MAX_CONNECTIONS;
  const maxConnections = Number(sqlLimit);
  let capacityArgs = [];
  if (sqlLimit !== undefined) {
    if (!/^\d+$/.test(sqlLimit) || !Number.isInteger(maxConnections) || maxConnections < 16 || maxConnections > 512) {
      throw new BenchmarkError('ANYWHERE_BENCH_SQL_MAX_CONNECTIONS must be an integer from 16 through 512');
    }
    capacityArgs = postgres ? ['-c', `max_connections=${maxConnections}`] : [`--max-connections=${maxConnections}`];
  }
  const sqlInstall = installation(env, postgres ? 'ANYWHERE_BENCH_PG_BIN' : 'ANYWHERE_BENCH_MYSQL_BASE');
  const sqlBin = postgres ? sqlInstall : join(sqlInstall, 'bin');
  const redisBin = installation(env, 'ANYWHERE_BENCH_REDIS_BIN');
  const installed = postgres ? ['initdb', 'postgres', 'psql'] : ['mysqld', 'mysql'];
  await Promise.all([
    ...installed.map(name => requireExecutable(join(sqlBin, name), name)),
    ...['redis-server', 'redis-cli'].map(name => requireExecutable(join(redisBin, name), name)),
  ]);
  const root = await mkdtemp(join(tmpdir(), 'aw-bench-services-'));
  const children = [];
  let closed;
  function close() {
    return closed ??= (async () => {
      const stopped = await Promise.allSettled(children.map(stop));
      if (stopped.some(result => result.status === 'rejected')) throw new BenchmarkError('a private service did not exit');
      await rm(root, { recursive: true, force: true });
    })();
  }
  try {
    const [sqlPort, redisPort] = await ports();
    const user = `bench_${randomBytes(8).toString('hex')}`;
    const password = randomBytes(24).toString('hex');
    const redisPassword = randomBytes(24).toString('hex');
    const data = join(root, 'sql');
    const sqlInit = join(root, 'sql-auth');
    signal?.throwIfAborted();
    if (postgres) {
      await writeFile(sqlInit, `${password}\n`, { mode: 0o600 });
      await initialize(launch('postgres-init', join(sqlBin, 'initdb'), [
        '-D', data, '-U', user, '--auth-local=trust', '--auth-host=scram-sha-256',
        `--pwfile=${sqlInit}`, '--no-locale', '--encoding=UTF8',
      ], root, children), signal);
      const pg = launch('postgres', join(sqlBin, 'postgres'), [
        '-D', data, '-h', '127.0.0.1', '-p', String(sqlPort), '-k', root, ...capacityArgs, ...tuningArgs,
        ...(stepStats ? ['-c', 'shared_preload_libraries=pg_stat_statements', '-c', 'pg_stat_statements.max=5000'] : []),
      ], root, children, 'SIGINT');
      pg.child.stdin.end();
      await waitReady(pg, 'database system is ready to accept connections', signal);
      const create = launch('postgres-database', join(sqlBin, 'psql'), [
        '-X', '-w', '-h', root, '-p', String(sqlPort), '-U', user, '-d', 'postgres',
        '-v', 'ON_ERROR_STOP=1', '-c', `CREATE DATABASE ${database}`,
      ], root, children);
      await initialize(create, signal);
      if (stepStats) {
        const stats = launch('postgres-statements', join(sqlBin, 'psql'), [
          '-X', '-w', '-h', root, '-p', String(sqlPort), '-U', user, '-d', database,
          '-v', 'ON_ERROR_STOP=1', '-c', 'CREATE EXTENSION pg_stat_statements',
        ], root, children);
        await initialize(stats, signal);
      }
    } else {
      await mkdir(data, { mode: 0o700 });
      await initialize(launch('mysql-init', join(sqlBin, 'mysqld'), [
        '--no-defaults', '--initialize-insecure', `--basedir=${sqlInstall}`, `--datadir=${data}`,
      ], root, children), signal);
      await writeFile(sqlInit, `CREATE DATABASE ${database};\nCREATE USER '${user}'@'127.0.0.1' IDENTIFIED BY '${password}';\nGRANT ALL PRIVILEGES ON *.* TO '${user}'@'127.0.0.1';\n`, { mode: 0o600 });
      const mysql = launch('mysql', join(sqlBin, 'mysqld'), [
        '--no-defaults', `--basedir=${sqlInstall}`, `--datadir=${data}`, '--bind-address=127.0.0.1',
        `--port=${sqlPort}`, `--socket=${join(root, 'mysql.sock')}`, `--pid-file=${join(root, 'mysql.pid')}`,
        '--skip-log-bin', '--mysqlx=OFF', '--skip-name-resolve', `--init-file=${sqlInit}`, ...capacityArgs, ...tuningArgs,
      ], root, children);
      mysql.child.stdin.end();
      await waitReady(mysql, 'ready for connections', signal);
    }
    const redis = launch('redis', join(redisBin, 'redis-server'), ['-'], root, children);
    redis.child.stdin.end(`bind 127.0.0.1\nport ${redisPort}\nrequirepass ${redisPassword}\nsave ""\nappendonly no\ndir "${root.replaceAll('\\', '\\\\').replaceAll('"', '\\"')}"\n`);
    await waitReady(redis, 'Ready to accept connections', signal);
    return { close, environment: isolatedEnvironment({
      ...(postgres && stepStats ? { ANYWHERE_BENCH_PRIVATE_PG_STATS: '1' } : {}),
      PATH: [sqlBin, redisBin, process.env.PATH].filter(Boolean).join(delimiter),
      ANYWHERE_BENCH_ISOLATED: '1',
      [postgres ? 'ANYWHERE_BENCH_POSTGRES_URL' : 'ANYWHERE_BENCH_MYSQL_URL']:
        `${postgres ? 'postgres' : 'mysql'}://${user}:${password}@127.0.0.1:${sqlPort}/${database}`,
      ANYWHERE_BENCH_REDIS_URL: `redis://:${redisPassword}@127.0.0.1:${redisPort}/7`,
    }) };
  } catch (error) {
    await close();
    throw error;
  }
}

export async function collectDriverReport(child, file, path, signal) {
  const exit = observeExit(child);
  const closed = new Promise(resolve => child.once('close', resolve));
  const interrupt = () => child.kill('SIGTERM');
  signal.addEventListener('abort', interrupt, { once: true });
  if (signal.aborted) interrupt();

  const transport = { stdout_bytes: 0, stderr_bytes: 0, limit_bytes: REPORT_LIMIT_BYTES };
  child.stderr.on('data', chunk => { transport.stderr_bytes += chunk.length; });
  let spooled = false;
  try {
    await pipeline(child.stdout, async function* (source) {
      for await (const chunk of source) {
        transport.stdout_bytes += chunk.length;
        if (transport.stdout_bytes > REPORT_LIMIT_BYTES) {
          throw new BenchmarkError('benchmark driver report exceeded the output limit');
        }
        yield chunk;
      }
    }, file.createWriteStream());
    spooled = true;
  } catch {
    interrupt();
  } finally {
    await closed;
    const { code, signal: exitSignal } = await exit.done;
    transport.exit_code = code;
    transport.exit_signal = exitSignal;
    signal.removeEventListener('abort', interrupt);
  }

  const incomplete = (stage, reason) => ({
    version: 1, status: 'incomplete', reason, driver_transport: { ...transport, stage },
  });
  if (signal.aborted) {
    return incomplete('interrupted', 'benchmark interrupted');
  }
  if (transport.stdout_bytes > REPORT_LIMIT_BYTES) {
    return incomplete('output_limit', 'benchmark driver report exceeded the output limit');
  }
  if (!spooled) {
    return incomplete('output_write', 'could not capture benchmark driver report');
  }
  if (transport.exit_signal || ![0, 1, 2].includes(transport.exit_code)) {
    return incomplete('exit', 'benchmark driver exited unexpectedly');
  }
  let contents;
  try {
    contents = await readFile(path, 'utf8');
  } catch {
    return incomplete('output_read', 'could not read benchmark driver report');
  }
  let report;
  try {
    report = JSON.parse(contents);
  } catch {
    return incomplete('json', 'benchmark driver returned invalid JSON');
  }
  if ({ pass: 0, fail: 1, incomplete: 2 }[report?.status] !== transport.exit_code) {
    return incomplete('status', 'benchmark driver report status did not match its exit code');
  }
  return { ...report, driver_transport: { ...transport, stage: 'complete' } };
}

async function runDriver(backend, args, verified, services, signal, root) {
  signal.throwIfAborted();
  const path = join(root, `${backend}-driver-report.json`);
  const handle = await open(path, 'wx', 0o600);
  try {
    const child = spawn(process.execPath, [driver, '--backend', backend, ...args], {
      env: { ...services.environment, ANYWHERE_BENCH_ENGINE_BIN: verified.binary,
        ANYWHERE_BENCH_ENGINE_SHA256: verified.sha256, ANYWHERE_BENCH_ENGINE_BUILD: verified.build,
        ANYWHERE_BENCH_DEVICE_BIN: process.env.ANYWHERE_BENCH_DEVICE_BIN,
        ANYWHERE_BENCH_DEVICE_SHA256: process.env.ANYWHERE_BENCH_DEVICE_SHA256 },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const report = await collectDriverReport(child, handle, path, signal);
    return { ...report, backend };
  } finally {
    await handle.close();
    await rm(path, { force: true });
  }
}

async function main(backend, args, sqlTuning) {
  const verified = binarySettings(process.env);
  const abort = new AbortController();
  const interrupt = () => abort.abort();
  for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, interrupt);
  const root = await mkdtemp(join(tmpdir(), 'aw-bench-artifact-'));
  try {
    verified.binary = await pinBinary(verified, root);
    const reports = [];
    for (const name of backend === 'both' ? ['postgres', 'mysql'] : [backend]) {
      if (abort.signal.aborted) break;
      const tier = sqlTuning[name] ?? 'default';
      let services;
      try {
        const stepStats = args.some((arg, i) => ['--workload=steps', '--workload=workflow', '--workload=coordination'].includes(arg) ||
          (arg === '--workload' && ['steps', 'workflow', 'coordination'].includes(args[i + 1])));
        services = await startPrivateServices(name, process.env, abort.signal, tier, stepStats);
        const report = await runDriver(name, args, verified, services, abort.signal, root);
        report.sql_fixture_tuning = sqlFixtureTuningRecord(name, tier);
        reports.push(report);
      } catch (error) {
        reports.push({ backend: name, status: 'incomplete', sql_fixture_tuning: sqlFixtureTuningRecord(name, tier),
          reason: error instanceof BenchmarkError ? error.message : 'private benchmark launcher failed' });
      } finally {
        if (services) {
          try { await services.close(); }
          catch {
            const report = reports.at(-1);
            report.fixture_cleanup_error = 'a private service did not exit cleanly';
            if (report.status === 'pass') report.status = 'incomplete';
          }
        }
      }
    }
    const status = reports.some(report => report.status === 'fail') ? 'fail'
      : abort.signal.aborted || reports.some(report => report.status !== 'pass') ? 'incomplete' : 'pass';
    return backend === 'both' || reports.length !== 1 ? { version: 1, status, reports } : { ...reports[0], status };
  } finally {
    for (const signal of ['SIGINT', 'SIGTERM']) process.removeListener(signal, interrupt);
    await rm(root, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  const [backend, ...args] = process.argv.slice(2);
  if (backend === '--help') process.stdout.write(help);
  else {
    let report;
    let output;
    let outputPath;
    try {
      if (!['postgres', 'mysql', 'both'].includes(backend) || args.some(arg => /^--(?:backend|help)(?:=|$)/.test(arg))) {
        throw new BenchmarkError('choose postgres, mysql or both (see --help)');
      }
      const { tier: sqlTuning, args: driverArgs } = parseSqlTuning(backend, args);
      const at = driverArgs.indexOf('--report');
      if (at !== -1) {
        [, outputPath] = driverArgs.splice(at, 2);
        if (!outputPath || outputPath.startsWith('-') || driverArgs.includes('--report')) throw new BenchmarkError('supply one --report PATH');
        try { output = await open(outputPath, 'wx', 0o600); }
        catch { throw new BenchmarkError('could not create a new benchmark report file'); }
      }
      report = await main(backend, driverArgs, sqlTuning);
    } catch (error) {
      report = { version: 1, status: 'incomplete', reason: error instanceof BenchmarkError ? error.message : 'private benchmark launcher failed' };
    }
    if (output) {
      const summary = { version: report.version, status: report.status, reports: (report.reports ?? [report]).map(item => ({
        backend: item.backend, build: item.build, status: item.status, reason: item.reason,
        driver_transport: item.driver_transport,
        sql_fixture_tuning: item.sql_fixture_tuning,
        groups: item.groups, comparisons: item.comparisons,
      })) };
      try {
        await output.writeFile(`${JSON.stringify(report, null, 2)}\n`);
        await output.close();
        summary.report_path = outputPath;
      } catch {
        await output.close().catch(() => {});
        summary.report_error = 'could not persist the full report';
        if (summary.status === 'pass') summary.status = 'incomplete';
      }
      report = summary;
    }
    process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
    process.exitCode = { pass: 0, fail: 1, incomplete: 2 }[report.status];
  }
}
