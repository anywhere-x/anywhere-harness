import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { closeSync, openSync } from 'node:fs';
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { createInterface } from 'node:readline';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { spawnCacheCargo, spawnCacheChild } from '../../../../../../scripts/rust-target-cache.mjs';
import { storeContractSelections } from '../../../../../../scripts/cluster-selection.mjs';
import { resolveCargo } from '../../../../../../scripts/with-cargo.mjs';
import { systemTool } from '../../../../../../scripts/host-tools.mjs';
import { databasePath, databaseTools, databaseVersion, readMachine } from '../../../../../../scripts/machine.mjs';

const options = process.argv.slice(2);
const modes = new Set(['--admin', '--device-endpoint', '--device-endpoint-public', '--store-error-classification', '--store-blocking', '--store-contracts', '--tool-manifest', '--p0-exact-fault']);
const selected = options.filter(arg => modes.has(arg));
const [mode] = selected;
const admin = mode === '--admin';
const deviceEndpoint = mode === '--device-endpoint';
const devicePublic = mode === '--device-endpoint-public';
const storeErrors = mode === '--store-error-classification';
const storeBlocking = mode === '--store-blocking';
const storeContracts = mode === '--store-contracts';
const toolManifest = mode === '--tool-manifest';
const p0ExactFault = mode === '--p0-exact-fault';
const observationMetrics = mode === undefined || toolManifest;
const windows = process.platform === 'win32';
const targetPrefix = '--store-target=';
const storeTargets = storeContracts
  ? options.slice(options.indexOf(mode) + 1).filter(arg => arg.startsWith(targetPrefix))
      .map(arg => arg.slice(targetPrefix.length))
  : [];
const databasePrefix = '--database=';
const databases = options.filter(arg => arg.startsWith(databasePrefix)).map(arg => arg.slice(databasePrefix.length));
const [database] = databases;
const testArgs = options.filter(arg => !modes.has(arg) && !arg.startsWith(databasePrefix)
  && !(storeContracts && arg.startsWith(targetPrefix)));
if (storeTargets.some(name => !/^[a-zA-Z0-9_-]+$/.test(name))) {
  console.error('Store test targets must be Cargo integration test names.');
  process.exitCode = 2;
} else if (selected.length > 1) {
  console.error('Choose at most one cluster test mode.');
  process.exitCode = 2;
} else if (databases.length && (databases.length !== 1 || !['postgres', 'mysql'].includes(database)
    || !storeContracts || storeTargets.length || testArgs.length)) {
  console.error('Use --store-contracts --database=postgres|mysql without additional test selections.');
  process.exitCode = 2;
} else if (testArgs.includes('--help')) {
  console.log(`Run isolated PostgreSQL/MySQL contract tests on macOS.

Usage: node packages/engine/crates/engine-server/tests/cluster_support/run.mjs [mode] [test arguments]

--admin runs the two-node administrator HTTP contracts on PostgreSQL/MySQL with Redis.

--store-error-classification checks real lock contention and permanent commit errors in PostgreSQL and MySQL.
--store-blocking runs the blocking Store contracts against isolated PostgreSQL and MySQL fixtures.
--store-contracts runs the complete Store crate suite with the database contract feature enabled.
  Repeat --store-target=<name> to build and run selected Store integration test targets.
  Use --database=postgres|mysql to run the declared targets with that database and Redis.
--tool-manifest runs the SV-15 tool-manifest takeover contract: node A parks on an approval after
committing tools.resolved, node B takes the approval over into an external Wait, a third node answers it.
--p0-exact-fault runs two terminal fault cuts on independent Engine nodes. Before COMMIT, the
successor resumes the same Run after lease expiry. After COMMIT and before publication, a reader
recovers the one durable result. The runner builds these fixtures with exact-fault-hooks.
--device-endpoint runs the two-node reverse Device broker tests and the production Engine smoke test.
--device-endpoint-public runs the signed product Device API across real Engine nodes with the SDK's
Rust reverse Device. Set ANYWHERE_TEST_WS_ENGINE_BIN and ANYWHERE_TEST_WS_RUST_DEVICE_BIN to absolute
paths for matching Engine and Device executables. ANYWHERE_TEST_WS_RUST_DEVICE_KIND defaults to file
and also accepts run. Pass Node test arguments in this mode and libtest arguments in the other modes.
ANYWHERE_TEST_WS_PRODUCT_SMOKE_ENTRY adds the product backend's rust-engine-smoke.mjs while A, B and C
are alive. Pass its absolute path. The runner provides separate Engine origins and a fresh product key
over FD 3.

Set ANYWHERE_REVERSE_FIXTURE_SDK_DIST when the read-only SDK artifacts were built outside the workspace dist.

Optional tool paths overriding ~/.config/anywhere-harness/machine.json:
  ANYWHERE_TEST_POSTGRES_BIN  directory containing initdb and postgres
  ANYWHERE_TEST_MYSQL_BASE    installation directory containing bin/mysqld
  ANYWHERE_TEST_REDIS_SERVER  redis-server executable
  ANYWHERE_TEST_CARGO         cargo executable

The runner starts private PostgreSQL, MySQL, and Redis instances. It reserves
Redis databases 7 and 8 for the ordinary modes, and 11 through 24 for the
exact-fault cases (the two live-stream cases take 15 and 16; the private Redis
is started with enough logical databases for all reserved slots to exist). The default process
mode enables SQL statistics for the long-session fixtures. Cargo uses --locked --offline.`);
} else {
  try {
    await run();
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}

async function run() {
  const engine = fileURLToPath(new URL('../../../../', import.meta.url));
  const workspace = fileURLToPath(new URL('../../../../../../', import.meta.url));
  const lane = database
    ? storeContractSelections(JSON.parse(await readFile(join(workspace, 'semantic/config.json'), 'utf8'))
        .evidence?.cluster_files?.[database])
    : undefined;
  const services = database ? [database, 'redis'] : ['postgres', 'mysql', 'redis'];
  const machine = readMachine();
  const installations = {};
  for (const name of services) {
    const path = databasePath(name, machine);
    if (!databaseVersion(name, path)) throw new Error(`${name}: ${databaseTools[name].repair}`);
    installations[name] = path;
  }
  // The lanes that drive the Rust Device run its command execution through macOS sandbox-exec.
  // The Store lanes speak only to the three services and start wherever their binaries are recorded.
  if (process.platform !== 'darwin' && !(storeContracts || storeErrors || storeBlocking)) throw new Error('The cluster contract requires macOS sandbox-exec');
  const { postgres: pgBin, mysql: mysqlBase, redis: redisServer } = installations;
  const mysql = mysqlBase && join(mysqlBase, 'bin/mysqld');
  const mysqlBaseArg = [`--basedir=${mysqlBase}`];
  const pg = bin => resolve(pgBin, bin);
  const baseEnv = { ...process.env, RUSTUP_AUTO_INSTALL: '0' };
  const overrideCargo = process.env.ANYWHERE_TEST_CARGO;
  const rust = overrideCargo
    ? { cargo: resolve(overrideCargo), env: baseEnv }
    : resolveCargo(workspace, baseEnv);
  if (!rust && !devicePublic) throw new Error('Cargo is missing. Run npm run doctor.');
  const cargo = rust?.cargo;
  const cargoEnv = { ...(rust?.env ?? baseEnv) };
  if (!pgBin) {
    delete cargoEnv.ANYWHERE_TEST_POSTGRES_URL;
    delete cargoEnv.ANYWHERE_TEST_POSTGRES_CA;
    delete cargoEnv.ANYWHERE_TEST_WS_PSQL;
  }
  if (!mysqlBase) {
    delete cargoEnv.ANYWHERE_TEST_MYSQL_URL;
    delete cargoEnv.ANYWHERE_TEST_WS_MYSQL;
  }

  const root = await mkdtemp(join(tmpdir(), 'aw-cluster-'));
  const processes = [];
  const abort = new AbortController();
  let interrupted;
  const onSignal = (signal) => {
    interrupted = signal;
    if (windows) {
      // The abort below ends each spawned process on its own, and the tree kill that reaches
      // what a process started can only walk from a parent still there to be found: a taskkill
      // on an exited PID finds nothing and its children live on. So the trees of the processes
      // still running go first, and the abort follows them.
      const living = processes.filter((owned) => owned.child.pid !== undefined
        && owned.child.exitCode === null && owned.child.signalCode === null);
      Promise.all(living.map((owned) => killTree(owned.child.pid))).then(() => abort.abort(), () => abort.abort());
    } else {
      abort.abort();
    }
  };
  process.once('SIGINT', onSignal);
  process.once('SIGTERM', onSignal);
  const serviceEnv = { PATH: process.env.PATH, LC_ALL: 'C' };

  function start(label, bin, args, opts = {}, launch = spawn) {
    const log = join(root, `${label}.log`);
    const fd = opts.stdio ? undefined : openSync(log, 'wx', 0o600);
    try {
      const child = launch(bin, args, {
        cwd: root,
        env: serviceEnv,
        stdio: ['pipe', fd, fd],
        signal: abort.signal,
        ...opts,
      });
      let spawnError;
      const closed = new Promise((done) => {
        child.on('error', (error) => { spawnError = error.code; });
        child.once('close', (code, signal) => done({ code, signal, spawnError }));
      });
      const owned = { label, child, log, closed, processGroup: opts.detached === true };
      processes.push(owned);
      return owned;
    } finally {
      if (fd !== undefined) closeSync(fd);
    }
  }

  async function initialize(label, bin, args) {
    const owned = start(label, bin, args);
    owned.child.stdin.end();
    const result = await owned.closed;
    assertSuccess(label, result);
  }

  async function postgresFixture(port, user) {
    const data = join(root, 'pg');
    const password = randomBytes(24).toString('hex');
    const passwordFile = join(root, 'pg.pass');
    await writeFile(passwordFile, `${password}\n`, { mode: 0o600 });
    await initialize('postgres-init', pg('initdb'), [
      '-D', data, '-U', user, '--auth-host=scram-sha-256', '--auth-local=trust',
      `--pwfile=${passwordFile}`, '--no-locale', '--encoding=UTF8',
    ]);

    const tls = [];
    const certificate = join(root, 'pg.crt');
    if (storeContracts) {
      const key = join(root, 'pg.key');
      const config = join(root, 'pg-tls.cnf');
      await writeFile(config, [
        '[req]', 'distinguished_name = dn', 'prompt = no', 'x509_extensions = tls',
        '[dn]', 'CN = localhost', '[tls]', 'basicConstraints = critical,CA:FALSE',
        'subjectAltName = DNS:localhost',
      ].join('\n'), { mode: 0o600 });
      // macOS names its system OpenSSL; elsewhere the one on PATH is asked for (Git for Windows
      // and every Linux distribution ship one).
      await initialize('postgres-test-certificate', windows ? 'openssl' : '/usr/bin/openssl', [
        'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-sha256', '-days', '1',
        '-config', config, '-out', certificate, '-keyout', key,
      ]).catch((error) => {
        if (/\bENOENT\b/.test(String(error.message))) {
          throw new Error('OpenSSL was not found on PATH; the store contracts need it for the PostgreSQL TLS certificate. '
            + 'Install OpenSSL (Git for Windows brings one) and run from a shell where it is on PATH.');
        }
        throw error;
      });
      await chmod(key, 0o600);
      tls.push('-c', 'ssl=on', '-c', `ssl_cert_file=${certificate}`, '-c', `ssl_key_file=${key}`);
    }

    const postgres = start('postgres', pg('postgres'), [
      '-D', data, '-h', '127.0.0.1', '-p', String(port), '-k', root,
      ...tls,
      // Store contracts peaked at 1306 rows with dealloc 0. Keep twice that
      // headroom, rounded to 3000, for exact statement counts.
      ...(storeContracts || observationMetrics ? ['-c', 'shared_preload_libraries=pg_stat_statements',
        '-c', 'pg_stat_statements.track_utility=on', '-c', 'pg_stat_statements.max=3000'] : []),
    ]);
    postgres.child.stdin.end();
    await waitReady(postgres, 'database system is ready to accept connections', abort.signal);
    if (storeContracts) {
      await initialize('postgres-statement-statistics', pg('psql'), [
        '-X', '-w', '-h', root, '-p', String(port), '-U', user, '-d', 'postgres',
        '-v', 'ON_ERROR_STOP=1', '-c', 'CREATE EXTENSION pg_stat_statements',
      ]);
    }
    return {
      ANYWHERE_TEST_POSTGRES_URL: `postgres://${user}:${password}@127.0.0.1:${port}/postgres?sslmode=disable`,
      ...(storeContracts ? { ANYWHERE_TEST_POSTGRES_CA: certificate } : {}),
      ANYWHERE_TEST_WS_PSQL: pg('psql'),
    };
  }

  async function mysqlFixture(port, user) {
    const data = join(root, 'mysql');
    const auth = join(root, 'mysql-auth.sql');
    const password = randomBytes(24).toString('hex');
    await mkdir(data, { mode: 0o700 });
    // Windows mysqld keeps its log for the event log and the data directory's .err file unless
    // it is told to write the console, which is where its readiness is read below.
    const console = windows ? ['--console'] : [];
    await initialize('mysql-init', mysql, ['--no-defaults', ...mysqlBaseArg, ...console, '--initialize-insecure', `--datadir=${data}`]);
    const mysqlInstrumentation = storeContracts ? `
UPDATE performance_schema.setup_consumers SET ENABLED = 'YES'
WHERE NAME IN ('events_statements_current', 'events_statements_history_long', 'events_transactions_current');
UPDATE performance_schema.setup_instruments SET ENABLED = 'YES', TIMED = 'YES'
WHERE NAME LIKE 'statement/%' OR NAME = 'transaction' OR NAME = 'wait/lock/metadata/sql/mdl';
` : '';
    const mysqlTableStats = observationMetrics ? `
UPDATE performance_schema.setup_instruments SET ENABLED = 'YES'
WHERE NAME = 'wait/io/table/sql/handler';
` : '';
    await writeFile(auth, `CREATE USER '${user}'@'127.0.0.1' IDENTIFIED BY '${password}';\nGRANT ALL PRIVILEGES ON *.* TO '${user}'@'127.0.0.1';\n${mysqlInstrumentation}${mysqlTableStats}`, { mode: 0o600 });

    const mysqld = start('mysql', mysql, [
      '--no-defaults', ...mysqlBaseArg, `--datadir=${data}`, '--bind-address=127.0.0.1',
      `--port=${port}`, `--socket=${join(root, 'mysql.sock')}`, `--pid-file=${join(root, 'mysql.pid')}`,
      '--skip-log-bin', '--mysqlx=OFF', '--skip-name-resolve', ...console, `--init-file=${auth}`,
    ]);
    mysqld.child.stdin.end();
    await waitReady(mysqld, 'ready for connections', abort.signal);
    return {
      ANYWHERE_TEST_MYSQL_URL: `mysql://${user}:${password}@127.0.0.1:${port}/mysql?ssl-mode=disabled`,
      ANYWHERE_TEST_WS_MYSQL: join(mysqlBase, 'bin/mysql'),
    };
  }

  async function redisFixture(port) {
    const password = randomBytes(24).toString('hex');
    const redis = start('redis', redisServer, ['-']);
    // Exact-fault cases use logical databases through slot 24.
    redis.child.stdin.end(`bind 127.0.0.1\nport ${port}\nrequirepass ${password}\nsave ""\nappendonly no\ndatabases ${p0ExactFault ? 25 : 16}\n`);
    await waitReady(redis, 'Ready to accept connections', abort.signal);
    return { ANYWHERE_TEST_REDIS_URL: `redis://:${password}@127.0.0.1:${port}/${p0ExactFault ? 11 : 7}` };
  }

  try {
    const ports = await reservePorts(services.length);
    const user = `cluster_${randomBytes(8).toString('hex')}`;
    const fixtures = { postgres: postgresFixture, mysql: mysqlFixture, redis: redisFixture };
    // Settle all startup promises before cleaning up so a fixture cannot
    // start a new process after another fixture has already failed.
    const prepared = await Promise.allSettled(services.map((name, index) => fixtures[name](ports[index], user)));
    const failed = prepared.find(result => result.status === 'rejected');
    if (failed) throw failed.reason;
    const fixtureEnv = Object.assign({}, ...prepared.map(result => result.value));
    console.log(database ? `独立的 ${database} 和 Redis 已就绪。` : '独立的 PostgreSQL、MySQL 和 Redis 已就绪。');
    let deviceBinary;
    // The p0 exact-fault suite also drives the real Rust HTTP Device for its
    // combined-dispatch cases, so it needs the built executable too.
    if (mode === undefined || p0ExactFault) {
      const build = start('Rust HTTP Device build', cargo ?? 'cargo', [
        'build', '--locked', '--offline', '-p', 'anywhere-device-executor',
        '--bin', 'anywhere-device', '--message-format=json-render-diagnostics',
      ], { cwd: engine, detached: true, stdio: ['ignore', 'pipe', 'inherit'], env: cargoEnv }, spawnCacheCargo);
      const messages = createInterface({ input: build.child.stdout });
      for await (const line of messages) {
        const event = JSON.parse(line);
        if (event.reason === 'compiler-message' && event.message.rendered) {
          process.stderr.write(event.message.rendered);
        }
        if (event.reason === 'compiler-artifact' && event.target.name === 'anywhere-device'
            && event.target.kind.includes('bin')) {
          deviceBinary = event.executable;
        }
      }
      assertSuccess(build.label, await build.closed);
      if (!deviceBinary) throw new Error('Cargo did not report the Rust HTTP Device executable');
    }
    let target;
    if (admin) {
      target = ['-p', 'anywhere-engine-server', '--test', 'admin_surface'];
    } else if (storeErrors) {
      target = ['-p', 'anywhere-engine-store', '--test', 'postgres_error_classification', '--test', 'mysql_error_classification'];
    } else if (storeBlocking) {
      target = ['-p', 'anywhere-engine-store', '--test', 'postgres_blocking', '--test', 'mysql_blocking'];
    } else if (storeContracts) {
      target = ['--no-fail-fast', '-p', 'anywhere-engine-store',
        ...storeTargets.flatMap(name => ['--test', name])];
    } else if (toolManifest) {
      target = ['-p', 'anywhere-engine-server', '--test', 'cluster_tool_manifest'];
    } else if (p0ExactFault) {
      target = ['-p', 'anywhere-engine-server', '--test', 'p0_cluster'];
    } else if (deviceEndpoint) {
      target = ['-p', 'anywhere-engine-server', '--bin', 'anywhere-engine', '--test', 'device_endpoint_process'];
    } else {
      target = ['-p', 'anywhere-engine-server', '--test', 'cluster_process'];
    }
    const libtestArgs = storeContracts ? ['--include-ignored', '--test-threads=1', ...testArgs] : testArgs;
    const runs = lane
      // Each selection names its own package: the declared Store sources and a gated
      // integration test of another crate cannot share one Cargo call, whose `--test`
      // names a target of every package it selects.
      ? lane.map(({ targets, filters }) => ({
        targets: ['--no-fail-fast', ...targets],
        args: [...libtestArgs, ...filters],
      }))
      : [{ targets: target, args: libtestArgs }];
    let code = 0;
    for (const { targets, args } of runs) {
      if (interrupted) break;
      const test = start(devicePublic ? 'public reverse Device test' : 'cluster contract test',
        devicePublic ? process.execPath : (cargo ?? 'cargo'), devicePublic
          ? ['--test', ...testArgs, join(engine, 'crates/engine-server/tests/device_endpoint_public.test.mjs')]
          : ['test', '--locked', '--offline', '--features',
            p0ExactFault ? 'database-contract-tests,exact-fault-hooks' : 'database-contract-tests',
            ...targets, '--', ...args], {
          cwd: engine,
          detached: true,
          // The collector consumes a single ordered Cargo and libtest transcript.
          stdio: devicePublic ? 'inherit' : [0, 1, 1],
          env: { ...cargoEnv, ...fixtureEnv, ...(deviceBinary ? { ANYWHERE_TEST_DEVICE_BIN: deviceBinary } : {}) },
        }, devicePublic ? spawnCacheChild : spawnCacheCargo);
      const result = await test.closed;
      if (interrupted) break;
      if (result.spawnError) throw new Error(`无法启动 ${test.label} (${result.spawnError})`);
      code ||= result.code ?? 1;
    }
    if (!interrupted) process.exitCode = code;
  } catch (error) {
    if (!interrupted) throw error;
  } finally {
    try {
      await Promise.all(processes.map((owned) => stop(owned, interrupted)));
      // A terminated Windows process lets go of its files a moment after it is gone.
      await rm(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
    } finally {
      process.off('SIGINT', onSignal);
      process.off('SIGTERM', onSignal);
      if (interrupted) process.exitCode = interrupted === 'SIGINT' ? 130 : 143;
    }
  }
}

async function reservePorts(count) {
  const listeners = Array.from({ length: count }, () => createServer());
  try {
    return await Promise.all(listeners.map((server) => new Promise((done, fail) => {
      server.once('error', fail);
      server.listen(0, '127.0.0.1', () => done(server.address().port));
    })));
  } finally {
    await Promise.all(listeners.map((server) => new Promise((done) => server.close(done))));
  }
}

async function waitReady(owned, marker, signal) {
  const deadline = performance.now() + 20_000;
  while (performance.now() < deadline) {
    signal.throwIfAborted();
    if (owned.child.pid === undefined || owned.child.exitCode !== null || owned.child.signalCode !== null) {
      assertSuccess(owned.label, await owned.closed);
      throw new Error(`${owned.label} 在就绪前退出`);
    }
    if ((await readFile(owned.log, 'utf8')).includes(marker)) return;
    await delay(100, undefined, { signal });
  }
  throw new Error(`${owned.label} 未在期限内就绪`);
}

function assertSuccess(label, { code, signal, spawnError }) {
  if (code !== 0) throw new Error(`${label} 启动失败 (${spawnError ?? signal ?? code})`);
}

async function stop({ label, child, closed, processGroup }, interrupted) {
  if (child.pid === undefined) return;
  const running = () => child.exitCode === null && child.signalCode === null;
  // Nothing more to send once it has exited. On Windows that is also too late for the tree kill
  // below: it walks from a parent still there to be found, which is why `onSignal` ends the
  // trees of the running processes before the abort that ends their roots.
  if (!running() && !(interrupted && processGroup)) return;
  // Windows has neither process groups nor signals to send: a tree kill ends the process and
  // everything it started, which matters because mysqld runs its server as a child of the process
  // started here and a Cargo test run is the parent of its test binaries.
  const send = windows
    ? () => killTree(child.pid)
    : (signal) => {
      try {
        if (processGroup) process.kill(-child.pid, signal);
        else if (running()) child.kill(signal);
      } catch (error) {
        if (error.code !== 'ESRCH') throw error;
      }
    };
  send(label === 'postgres' ? 'SIGINT' : 'SIGTERM');
  const timer = setTimeout(() => send('SIGKILL'), 8000);
  try {
    await closed;
  } finally {
    clearTimeout(timer);
  }
}

function killTree(pid) {
  return new Promise((done) => {
    const killer = spawn(systemTool('taskkill'), ['/PID', String(pid), '/T', '/F'], { stdio: 'ignore' });
    killer.once('error', done);
    killer.once('close', done);
  });
}
