import { execFile, fork, spawn } from 'node:child_process';
import { createHash, generateKeyPairSync, randomBytes, sign } from 'node:crypto';
import { channel } from 'node:diagnostics_channel';
import { createReadStream } from 'node:fs';
import { chmod, copyFile, readFile, writeFile } from 'node:fs/promises';
import { availableParallelism, cpus, freemem, totalmem } from 'node:os';
import { isAbsolute, join } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as sleep } from 'node:timers/promises';
import { promisify } from 'node:util';

import { stepScenario, stepTurns } from './benchmark-engine-matrix.mjs';
import { startMockModel } from '../packages/mock-model/src/server.mjs';

const exec = promisify(execFile);
const tracePrefix = 'ENGINE_BENCH_V1 ';
const budgetMs = 15_000;
const productId = 'engine-benchmark';
export const REQUEST_HEADER = 'x-engine-bench-request';
export const AGENT = 'm';
export const SESSION_ID = /^s-[a-f0-9]{32}$/;
const SHA256 = /^[a-f0-9]{64}$/;
const traceFields = new Set(['type', 'node_id', 'admission', 'execution', 'admitted_ns',
  'admission_committed_ns', 'run_bound_ns', 'terminal_ns', 'external_waits', 'waits_complete',
  'sql_samples', 'sql_samples_truncated', 'lease_status_reads', 'children']);

export class BenchmarkError extends Error {}

export class FixtureCommandError extends BenchmarkError {
  constructor(executable, error) {
    const missing = error.code === 'ENOENT';
    super(missing ? `missing fixture command ${executable}` : `${executable} fixture command failed`);
    const code = Number.isInteger(error.code) ? error.code : null;
    const signal = typeof error.signal === 'string' && /^SIG[A-Z0-9]+$/.test(error.signal) ? error.signal : null;
    let category = 'spawn_failed';
    if (missing) category = 'command_missing';
    else if (error.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER') category = 'output_limit';
    else if (error.killed) category = 'timeout';
    else if (signal) category = 'signal';
    else if (executable === 'psql' && code === 2) category = 'connection_failed';
    else if (executable === 'psql' && code === 3) category = 'statement_failed';
    else if (code !== null) category = 'nonzero_exit';
    this.diagnostic = { category, code, signal };
  }
}

export function traceKey(sessionId, agentId, id) {
  return createHash('sha256').update(JSON.stringify([sessionId, agentId, id])).digest('hex');
}

export function parseTraceLine(line) {
  if (!line.startsWith(tracePrefix)) return undefined;
  try {
    const record = JSON.parse(line.slice(tracePrefix.length));
    if (record?.type !== 'run' || Object.keys(record).some(k => !traceFields.has(k)) ||
      typeof record.admission !== 'string' || !SHA256.test(record.admission) ||
      typeof record.execution !== 'string' || !SHA256.test(record.execution)) return null;
    return record;
  } catch { return null; }
}

function requireThat(condition, message) {
  if (!condition) throw new BenchmarkError(message);
}

function decode(value) {
  try { return decodeURIComponent(value); } catch { return ''; }
}

function fixtureUrl(input, name, protocols) {
  let url;
  try { url = new URL(input); } catch { /* Emit a field name, never a DSN. */ }
  requireThat(url && protocols.includes(url.protocol) && url.hostname === '127.0.0.1' &&
    Number(url.port) > 0 && !url.search && !url.hash,
  `${name} requires an explicit private 127.0.0.1 TCP port and no URL options`);
  return url;
}

export function binarySettings(env) {
  const binary = env.ANYWHERE_BENCH_ENGINE_BIN;
  const sha256 = env.ANYWHERE_BENCH_ENGINE_SHA256;
  const build = env.ANYWHERE_BENCH_ENGINE_BUILD;
  requireThat(typeof binary === 'string' && isAbsolute(binary) && /^[a-f0-9]{64}$/.test(sha256) &&
    typeof build === 'string' && /^[a-zA-Z0-9._+-]{1,128}$/.test(build),
  'set ANYWHERE_BENCH_ENGINE_BIN, ANYWHERE_BENCH_ENGINE_SHA256 and ANYWHERE_BENCH_ENGINE_BUILD from the verified current cloud build');
  return { binary, sha256, build };
}

export function fixtureSettings(env, backend) {
  requireThat(env.ANYWHERE_BENCH_ISOLATED === '1', 'set ANYWHERE_BENCH_ISOLATED=1 only for disposable SQL and Redis fixtures');
  requireThat(['postgres', 'mysql'].includes(backend), 'choose postgres or mysql');
  const verified = binarySettings(env);
  const sqlEnv = backend === 'postgres' ? 'ANYWHERE_BENCH_POSTGRES_URL' : 'ANYWHERE_BENCH_MYSQL_URL';
  const sql = fixtureUrl(env[sqlEnv], sqlEnv, backend === 'postgres' ? ['postgres:', 'postgresql:'] : ['mysql:']);
  requireThat(/^\/bench_[a-z0-9_]{1,45}$/.test(sql.pathname) && /^[A-Za-z0-9_.-]+$/.test(decode(sql.username)),
    `${sqlEnv} requires explicit credentials and a disposable database named bench_*`);
  const redis = fixtureUrl(env.ANYWHERE_BENCH_REDIS_URL, 'ANYWHERE_BENCH_REDIS_URL', ['redis:']);
  requireThat(/^\/(0|[1-9][0-9]{0,2})$/.test(redis.pathname) && !redis.username,
    'ANYWHERE_BENCH_REDIS_URL requires an explicit DB number and the default Redis user');
  for (const u of [sql, redis]) {
    requireThat(!u.password || (decode(u.password) && !decode(u.password).includes('\0')), 'invalid fixture password encoding');
  }
  return { ...verified, backend, sql, redis, pgStats: backend === 'postgres' && env.ANYWHERE_BENCH_PRIVATE_PG_STATS === '1' };
}

export async function pinBinary(settings, root) {
  const binary = join(root, 'anywhere-engine');
  const digest = createHash('sha256');
  try {
    await copyFile(settings.binary, binary);
    for await (const bytes of createReadStream(binary)) digest.update(bytes);
    await chmod(binary, 0o500);
  } catch { throw new BenchmarkError('could not pin the verified cloud binary'); }
  requireThat(digest.digest('hex') === settings.sha256, 'cloud binary SHA-256 mismatch');
  return binary;
}

function cleanEnv(extra = {}) {
  return { PATH: process.env.PATH, LC_ALL: 'C', ...extra };
}

async function command(executable, args, root, extra = {}) {
  try {
    return (await exec(executable, args, {
      env: cleanEnv(extra), cwd: root, timeout: budgetMs, maxBuffer: 4 * 1024 * 1024,
    })).stdout;
  } catch (error) {
    throw new FixtureCommandError(executable, error);
  }
}

const pgCounters = [
  'numbackends', 'xact_commit', 'xact_rollback', 'blks_read', 'blks_hit',
  'tup_returned', 'tup_fetched', 'tup_inserted', 'tup_updated', 'tup_deleted', 'temp_bytes', 'deadlocks',
];
const mysqlCounters = [
  'Bytes_received', 'Bytes_sent', 'Com_commit', 'Com_rollback', 'Com_select', 'Com_insert', 'Com_update',
  'Com_delete', 'Questions', 'Connections', 'Innodb_rows_read', 'Innodb_rows_inserted',
  'Innodb_rows_updated', 'Innodb_rows_deleted', 'Innodb_row_lock_waits', 'Innodb_row_lock_time', 'Uptime',
  'Innodb_buffer_pool_reads', 'Innodb_buffer_pool_read_requests', 'Innodb_buffer_pool_wait_free', 'Innodb_log_waits',
  'Com_stmt_prepare', 'Com_stmt_close', 'Com_stmt_execute', 'Com_stmt_reprepare', 'Prepared_stmt_count',
];

function safeCounter(value) {
  if (!/^[0-9]+$/.test(String(value))) return null;
  const count = Number(value);
  return Number.isSafeInteger(count) ? count : null;
}

export function counterDelta(before, after) {
  return Object.fromEntries(Object.keys(before).sort().map(name => {
    const start = before[name], end = after[name];
    return [name, start != null && end != null && end >= start ? end - start : null];
  }));
}

const stepKinds = "'run.started','step.started','model.call','tool.dispatched','tool.ended','step.ended','run.ended','wait.started','wait.ended'";

// Keep the same compact projection on all three backends. Only the synthetic
// draft is checked in memory; never pass messages or tool output to the report.
function stepQuery(field) {
  const fields = { session_id: 'session_id', agent_id: 'agent_id', run_id: 'run_id', seq: 'seq', kind: 'type',
    step: 'step', call_id: `coalesce(call_id,${field('call_id')})`, outcome: field('outcome'),
    request_id: `CASE WHEN type='run.started' THEN ${field('trigger.request_id')} ELSE ${field('request_id')} END`,
    stop: field('stop_reason.kind'), child: field('child_agent_id'), origin: field('origin.agent_id'),
    block: field('block_id'), mode: field('resolved_file.mode'),
    read: `CASE WHEN type='tool.ended' THEN substr(${field('message.content')},1,32) END` };
  const where = `(type IN (${stepKinds}) OR (type='input.received' AND ${field('kind')}='subagent_result'))`;
  return { fields, where };
}

export async function sqliteFixtures(root) {
  const { DatabaseSync } = await import('node:sqlite');
  const path = join(root, 'steps.db');
  let db, pending;
  const read = (ids, columns, predicate) => db.prepare(`SELECT ${columns} FROM journal
    WHERE product_id = ? AND session_id IN (${ids.map(() => '?').join(',')})
    AND ${predicate} ORDER BY session_id,seq`).all(productId, ...ids);
  return {
    mode: 'single', deployment: { store: { type: 'sqlite', config: { path } }, message_bus: { type: 'in_process' } },
    async prepare() {},
    // Only the test-feature build emits this numeric sample, on its private stderr.
    // Request one health probe at each window boundary, not a poll per statement.
    onCounterLine(line) {
      const match = /^ENGINE_BENCH_SQLITE_V1 \[(\d+), (\d+), (\d+), (\d+), (\d+)\]$/.exec(line);
      if (match) pending?.resolve(match.slice(1).map(safeCounter));
    },
    async sqlStats(baseUrl) {
      pending = Promise.withResolvers();
      try {
        const reply = await fetch(`${baseUrl}/healthz`, { redirect: 'error', signal: AbortSignal.timeout(2000) });
        requireThat((await reply.json()).ok, 'SQLite probe unavailable');
        const [total, reads, writes, commits, with_statements] = await withDeadline(pending.promise, 2000,
          'SQLite step counts require database-contract-tests');
        return { counters: { total, reads, writes, commits, with_statements }, gauge: {} };
      } finally { pending = null; }
    },
    statementCounts(delta) { return delta?.total && delta.commits ? delta : null; },
    async seed(key) {
      db = new DatabaseSync(path, { timeout: 750 });
      db.prepare('INSERT INTO products (id,name,public_key_pem,created_at) VALUES (?,?,?,?)')
        .run(productId, 'Engine benchmark', key, new Date().toISOString());
      db.exec('PRAGMA query_only=ON');
    },
    async terminals(ids) { return read(ids, 'session_id', `agent_id='${AGENT}' AND type='run.ended'`).map(row => row.session_id); },
    async stepFacts(ids) {
      const { fields, where } = stepQuery(path => `json_extract(content,'$.${path}')`);
      return read(ids, Object.entries(fields).map(([name, expr]) => `${expr} AS "${name}"`).join(','), where);
    },
    async close() { db?.close(); },
  };
}

// Digest identities accumulate across waves, including different group sizes
// and cache management. Request a sentinel row to reject truncated snapshots.
const mysqlDigestLimit = 1024;
export function parseMysqlDigests(raw) {
  const rows = raw.trim() ? raw.trim().split('\n') : [];
  requireThat(rows.length <= mysqlDigestLimit, 'the MySQL digest sample exceeds its bound');
  const sample = new Map();
  for (const row of rows) {
    const [digest, hex, count, elapsed, lock, examined, extra] = row.split('\t');
    requireThat(extra === undefined && /^[0-9a-f]{64}$/.test(digest) && !sample.has(digest)
      && /^(?:[0-9A-F]{2})+$/.test(hex) && [count, elapsed, lock, examined].every(value => /^\d{1,20}$/.test(value)),
    'invalid MySQL digest sample');
    sample.set(digest, { statement: Buffer.from(hex, 'hex').toString('utf8'),
      count: BigInt(count), elapsed: BigInt(elapsed), lock: BigInt(lock), examined: BigInt(examined) });
  }
  return sample;
}

export function externalFixtures(settings, root, { minPoolSize, poolSize, sampleSqlPool, sampleMysqlStatements }) {
  const postgres = settings.backend === 'postgres';
  const namespace = `bench_${randomBytes(12).toString('hex')}`;
  const database = settings.sql.pathname.slice(1);
  const privateDsn = new URL(settings.sql);
  if (!postgres) privateDsn.pathname = `/${namespace}`;
  // Only the launcher-owned PG instance has the extension. Keep all driver SQL out of the engine counters.
  const pgEnv = { ...(settings.pgStats ? { PGOPTIONS: '-c pg_stat_statements.track=none' } : {}),
    PGPASSWORD: decode(settings.sql.password), PGPASSFILE: join(root, 'unused-pgpass'),
    PGCONNECT_TIMEOUT: '3', PGSSLMODE: 'disable', PGAPPNAME: 'anywhere_bench_fixture' };
  const mysqlEnv = { MYSQL_PWD: decode(settings.sql.password), MYSQL_TEST_LOGIN_FILE: join(root, 'unused-mylogin') };
  const baseArgs = ['-h', '127.0.0.1', '-P', settings.sql.port, '-u', decode(settings.sql.username)];
  const sql = (statement, admin = false) => postgres
    ? command('psql', ['-X', '-w', '-h', '127.0.0.1', '-p', settings.sql.port, '-U', decode(settings.sql.username),
      '-d', database, '-At', '-v', 'ON_ERROR_STOP=1', '-c', statement], root, pgEnv)
    : command('mysql', ['--no-defaults', '--protocol=TCP', '--connect-timeout=3', ...baseArgs,
      '--default-character-set=utf8mb4', '--batch', '--raw', '--skip-column-names', '-D', admin ? database : namespace, '-e', statement], root, mysqlEnv);
  // Disable PG TLS for this explicitly local fixture in both the CLI and the engine.
  if (postgres) privateDsn.searchParams.set('sslmode', 'disable');
  const redis = (...args) => command('redis-cli', ['--raw', '-h', '127.0.0.1', '-p', settings.redis.port,
    '-n', settings.redis.pathname.slice(1), ...args], root, { REDISCLI_AUTH: decode(settings.redis.password) || undefined });
  let owned = false;
  // All nodes in the same private deployment must accept the same encrypted configuration.
  const keys = { transport: pair().privateKey, master: randomBytes(32).toString('base64') };
  let publications;
  let hasPublicationProbe = false;

  function filterSessions(ids, allAgents = false) {
    requireThat(ids.length > 0 && ids.every(id => SESSION_ID.test(id)), 'invalid benchmark session identities');
    const scope = allAgents ? '' : `agent_id='${AGENT}' AND `;
    return `product_id='${productId}' AND ${scope}session_id IN (${ids.map(id => `'${id}'`).join(',')})`;
  }

  return {
    sqlDsn: privateDsn.href, keys,
    onCounterLine(line) {
      const prefix = 'ENGINE_BENCH_PUBLICATIONS_V1 ';
      if (!line.startsWith(prefix)) return;
      hasPublicationProbe = true;
      try { publications?.resolve(JSON.parse(line.slice(prefix.length))); }
      catch { publications?.resolve(null); }
    },
    async publicationStats(baseUrl) {
      // The driver's initial health check discovers the optional private pipe.
      if (!hasPublicationProbe) return null;
      publications = Promise.withResolvers();
      try {
        const reply = await fetch(`${baseUrl}/healthz`, { redirect: 'error', signal: AbortSignal.timeout(2000) });
        requireThat((await reply.json()).ok, 'publication probe unavailable');
        return await withDeadline(publications.promise, 2000, 'publication counters unavailable');
      } finally { publications = null; }
    },
    redisPassword: decode(settings.redis.password),
    deployment: {
      store: { type: settings.backend, config: { dsn: '${BENCH_SQL_DSN}', min_pool_size: minPoolSize,
        max_pool_size: poolSize, ...(postgres ? { schema: namespace } : {}) } },
      message_bus: { type: 'redis', config: { host: '127.0.0.1', port: Number(settings.redis.port),
        db: Number(settings.redis.pathname.slice(1)), ...(settings.redis.password ? { password: '${BENCH_REDIS_PASSWORD}' } : {}) } },
    },
    async prepare() {
      requireThat((await redis('PING')).trim() === 'PONG' && (await redis('DBSIZE')).trim() === '0',
        'the selected private Redis fixture DB must be reachable and empty');
      await sql(`CREATE ${postgres ? 'SCHEMA' : 'DATABASE'} ${namespace}`, true);
      owned = true;
    },
    async seed(publicKey) {
      const hex = Buffer.from(publicKey).toString('hex');
      const key = postgres ? `convert_from(decode('${hex}','hex'),'UTF8')` : `CONVERT(UNHEX('${hex}') USING utf8mb4)`;
      await sql(`INSERT INTO ${namespace}.products (id,name,public_key_pem,created_at) VALUES
        ('${productId}','Engine benchmark',${key},'${new Date().toISOString()}')`);
    },
    async terminals(ids) {
      const rows = await sql(`SELECT session_id FROM ${namespace}.journal
        WHERE ${filterSessions(ids)} AND type='run.ended'`, sampleSqlPool || sampleMysqlStatements);
      return rows.trim() ? rows.trim().split('\n') : [];
    },
    async executionHolders(ids, counts = false) {
      // Observe active main agents only, in a single statement snapshot.
      // Never export credentials or include probes in the engine's digests.
      const now = postgres ? 'EXTRACT(EPOCH FROM statement_timestamp())' : 'UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))';
      const rows = await sql(`SELECT l.holder, COUNT(*) FROM ${namespace}.lease l
        WHERE ${filterSessions(ids)} AND l.expires_at > ${now}
          AND EXISTS (SELECT 1 FROM ${namespace}.view_agent a
            WHERE a.product_id=l.product_id AND a.session_id=l.session_id
              AND a.agent_id=l.agent_id AND a.status='running' AND a.parent_agent_id IS NULL)
        GROUP BY l.holder ORDER BY l.holder`, true);
      const result = rows.trim() ? rows.trim().split('\n').map(line => {
        const [id, count] = line.split(postgres ? '|' : '\t');
        return { id, count: safeCounter(count) };
      }) : [];
      return counts ? result : result.map(row => row.id);
    },
    async stepFacts(ids) {
      const rows = [];
      const json = postgres ? 'json_build_array' : 'JSON_ARRAY';
      const field = path => postgres ? `content::json #>> '{${path.replaceAll('.', ',')}}'`
        : `JSON_UNQUOTE(JSON_EXTRACT(content, '$.${path}'))`;
      const { fields, where } = stepQuery(field);
      const keys = Object.keys(fields);
      // Bound CLI output independently of the number of concurrent sessions.
      for (let offset = 0; offset < ids.length; offset += 16) {
        const scope = filterSessions(ids.slice(offset, offset + 16), true);
        const raw = await sql(`SELECT ${json}(${Object.values(fields).join(',')})
          FROM ${namespace}.journal WHERE ${scope} AND ${where} ORDER BY session_id,seq`, true);
        if (raw.trim()) for (const line of raw.trim().split('\n')) {
          const values = JSON.parse(line);
          rows.push(Object.fromEntries(keys.map((key, i) => [key, values[i]])));
        }
      }
      return rows;
    },
    async mysqlStatements() {
      requireThat(!postgres && owned, 'statement sampling requires an owned MySQL fixture');
      // The observer uses the fixture database, so its queries are outside this digest scope.
      const raw = await sql(`SELECT DIGEST, HEX(LEFT(DIGEST_TEXT, 1024)), COUNT_STAR,
        SUM_TIMER_WAIT, SUM_LOCK_TIME, SUM_ROWS_EXAMINED
        FROM performance_schema.events_statements_summary_by_digest
        WHERE SCHEMA_NAME = '${namespace}' AND DIGEST IS NOT NULL LIMIT ${mysqlDigestLimit + 1}`, true);
      return parseMysqlDigests(raw);
    },
    async sqlPoolSample() {
      // The diagnostic query uses the fixture database, outside the engine's MySQL namespace.
      // PostgreSQL has one disposable database and can exclude both kinds of probe by application name.
      const statement = postgres ? `SELECT current_setting('track_activities') = 'on', count(*),
          count(*) FILTER (WHERE state = 'active'),
          count(*) FILTER (WHERE state LIKE 'idle in transaction%'),
          count(*) FILTER (WHERE wait_event_type = 'Lock')
        FROM pg_stat_activity
        WHERE datname = current_database() AND backend_type = 'client backend'
          AND pid <> pg_backend_pid() AND application_name NOT IN ('anywhere_bench_fixture','anywhere-engine-probe')`
        : `SELECT @@performance_schema, COUNT(*),
          COALESCE(SUM(t.PROCESSLIST_COMMAND <> 'Sleep'), 0), NULL,
          COALESCE(SUM(EXISTS (SELECT 1 FROM performance_schema.data_lock_waits w
            WHERE w.REQUESTING_THREAD_ID = t.THREAD_ID)), 0)
        FROM performance_schema.threads t
        WHERE t.TYPE = 'FOREGROUND' AND t.PROCESSLIST_DB = '${namespace}'`;
      const [enabled, connected, active, idleInTransaction, lockWaiting] =
        (await sql(statement, true)).trim().split(postgres ? '|' : '\t');
      requireThat(enabled === (postgres ? 't' : '1'), 'SQL activity monitoring is disabled');
      const counters = { connected: safeCounter(connected), active: safeCounter(active),
        idle_in_transaction: safeCounter(idleInTransaction), lock_waiting: safeCounter(lockWaiting) };
      requireThat(counters.connected !== null && counters.active !== null, 'SQL activity sample is incomplete');
      return counters;
    },
    async facts(ids, allAgents = false) {
      // Keep each CLI response below its byte budget even for 400 complete workflows.
      if (ids.length > 32) {
        const facts = [];
        for (let i = 0; i < ids.length; i += 32) facts.push(...await this.facts(ids.slice(i, i + 32), allAgents));
        return facts;
      }
      const json = postgres ? 'json_build_array' : 'JSON_ARRAY';
      // Read only the private fixture. Its fact bodies are never included in the report.
      const rows = await sql(`SELECT ${json}(session_id,agent_id,seq,type,run_id,step,occurred_at,content) FROM ${namespace}.journal
        WHERE ${filterSessions(ids, allAgents)} ORDER BY session_id,agent_id,seq`);
      try {
        return rows.trim() ? rows.trim().split('\n').map(line => {
          const [session_id, agent_id, seq, kind, run_id, step, occurred_at, content] = JSON.parse(line);
          return { session_id, agent_id, seq, kind, run_id, step, occurred_at, content: JSON.parse(content) };
        }) : [];
      } catch { throw new BenchmarkError('invalid SQL fixture journal projection'); }
    },
    async sqlLimits() {
      const raw = await sql(postgres ? 'SHOW max_connections' : 'SELECT @@GLOBAL.max_connections', true);
      return { server_max_connections: safeCounter(raw.trim()), engine_pool_min: minPoolSize, engine_pool_max: poolSize };
    },
    statementCounts(delta) {
      if (!settings.pgStats || !delta || delta.dealloc !== 0 || !delta.statements || !delta.commits) return null;
      return { total: delta.statements, reads: delta.reads, writes: delta.writes,
        commits: delta.commits, with_statements: delta.with_statements };
    },
    async sqlStats() {
      if (!postgres) {
        const gauges = ['Uptime', 'Threads_connected', 'Threads_running', 'Max_used_connections'];
        const fields = [...mysqlCounters.filter(k => k !== 'Uptime'), ...gauges];
        const rows = await sql(`SHOW GLOBAL STATUS WHERE Variable_name IN (${fields.map(k => `'${k}'`).join(',')})`, true);
        const stats = Object.fromEntries(rows.trim().split('\n').map(line => line.split('\t')));
        return { counters: Object.fromEntries(mysqlCounters.filter(k => k !== 'Uptime').map(k => [k, safeCounter(stats[k])])),
          gauge: { uptime_s: safeCounter(stats.Uptime), connections: safeCounter(stats.Threads_connected),
            running: safeCounter(stats.Threads_running), peak_connections_since_fixture_boot: safeCounter(stats.Max_used_connections) } };
      }
      if (settings.pgStats) {
        // Count top-level executions in the disposable database. Never export query text.
        const raw = await sql(`WITH commands AS (
          SELECT upper(substring(regexp_replace(query, '^([[:space:]]|--[^\\n]*\\n)*', '') FROM '^[a-zA-Z]+')) AS op, calls
          FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) AND toplevel
        ) SELECT sum(calls),sum(calls) FILTER (WHERE op='SELECT'),
          coalesce(sum(calls) FILTER (WHERE op IN ('INSERT','UPDATE','DELETE','MERGE')),0),
          coalesce(sum(calls) FILTER (WHERE op='COMMIT'),0),coalesce(sum(calls) FILTER (WHERE op='WITH'),0),
          (SELECT dealloc FROM pg_stat_statements_info), (SELECT stats_reset FROM pg_stat_statements_info),
          pg_postmaster_start_time() FROM commands`);
        const fields = raw.trim().split('|');
        const names = ['statements','reads','writes','commits','with_statements','dealloc'];
        requireThat(fields.length === names.length + 2, 'invalid statement counters');
        const counters = Object.fromEntries(names.map((name, i) => [name, safeCounter(fields[i])]));
        return { counters, reset: fields.slice(-2).join('|'), gauge: {} };
      }
      const columns = pgCounters.join(',');
      const row = (await sql(`SELECT ${columns},stats_reset,pg_postmaster_start_time() FROM pg_stat_database WHERE datname=current_database()`)).trim().split('|');
      requireThat(row.length === pgCounters.length + 2, 'missing PostgreSQL database statistics');
      const counters = Object.fromEntries(pgCounters.slice(1).map((name, i) => [name, safeCounter(row[i + 1])]));
      return { counters, reset: row.slice(-2).join('|'), gauge: { connections: safeCounter(row[0]) } };
    },
    async redisStats() {
      const text = await redis('INFO', 'ALL');
      requireThat(text.startsWith('# Server'), 'missing Redis INFO counters');
      const totals = ['total_commands_processed', 'total_net_input_bytes', 'total_net_output_bytes', 'total_connections_received'];
      const counters = Object.fromEntries(totals.map(key => [key, null]));
      const gauge = {};
      let reset;
      for (const line of text.split(/\r?\n/)) {
        const [name, value] = line.split(':', 2);
        if (totals.includes(name)) counters[name] = safeCounter(value);
        else if (['used_memory', 'connected_clients', 'pubsub_channels'].includes(name)) gauge[name] = safeCounter(value);
        else if (name === 'run_id') reset = value;
        else if (/^cmdstat_[a-z0-9_|-]+$/.test(name)) counters[name] = safeCounter(/^calls=(\d+),/.exec(value ?? '')?.[1]);
      }
      return { counters, reset, gauge };
    },
    async close() {
      if (owned) await sql(`DROP ${postgres ? `SCHEMA ${namespace} CASCADE` : `DATABASE ${namespace}`}`, true);
      // The external fixture owner disposes of Redis. Never flush a Redis DB here.
    },
  };
}

function pair() {
  return generateKeyPairSync('rsa', { modulusLength: 2048,
    publicKeyEncoding: { type: 'spki', format: 'pem' }, privateKeyEncoding: { type: 'pkcs8', format: 'pem' } });
}

export function createProduct() {
  const key = pair();
  return {
    id: productId, publicKey: key.publicKey,
    token() {
      const iat = Math.floor(Date.now() / 1000);
      const b64 = object => Buffer.from(JSON.stringify(object)).toString('base64url');
      const payload = `${b64({ alg: 'RS256', typ: 'JWT' })}.${b64({ iss: productId, aud: 'anywhere-engine',
        iat, exp: iat + 300, product_auth_version: '1', product_key_version: '1' })}`;
      return `${payload}.${sign('RSA-SHA256', Buffer.from(payload), key.privateKey).toString('base64url')}`;
    },
  };
}

function childExit(child, waitForPipes = true) {
  return new Promise(resolve => {
    child.once('error', () => { if (child.pid === undefined) resolve({ code: null, signal: null }); });
    child.once(waitForPipes ? 'close' : 'exit', (code, signal) => resolve({ code, signal }));
  });
}

async function withDeadline(promise, millis, message) {
  const controller = new AbortController();
  try {
    return await Promise.race([promise, sleep(millis, undefined, { signal: controller.signal }).then(() => {
      throw new BenchmarkError(message);
    })]);
  } finally { controller.abort(); }
}

async function closeChild(child, exited, notify) {
  if (child.exitCode === null && child.signalCode === null) notify();
  try { return await withDeadline(exited, 5_000, 'fixture child did not exit'); }
  catch {
    child.kill('SIGKILL');
    return withDeadline(exited, 5_000, 'fixture child did not exit after SIGKILL');
  }
}

export async function startEngine(binary, fixtures, root, { sampleStorePhases = false, workload, maxActiveRuns, secretSlots } = {}) {
  const config = join(root, 'engine-config.json');
  await writeFile(config, JSON.stringify({
    server: { deployment_mode: fixtures.mode ?? 'cluster', host: '127.0.0.1', port: 0, local_devices: 'deny',
      transport_key: '${BENCH_TRANSPORT_KEY}', master_keys: { active: 'bench', keys: [{ kid: 'bench', key: '${BENCH_MASTER_KEY}' }] },
      // Deployment limits (EW-01). Omitted unless given, so the default run measures
      // the engine's own defaults; the engine loader validates the ranges again.
      ...(maxActiveRuns !== undefined && { max_active_runs: maxActiveRuns }),
      ...(secretSlots !== undefined && { secret_preparation_slots: secretSlots }) },
    auth: { allow_product_registration: false }, components: fixtures.deployment,
  }), { mode: 0o400, flag: 'wx' });
  const child = spawn(binary, ['--config', config, '--parent-control'], {
    cwd: root, stdio: ['pipe', 'pipe', 'pipe'], env: cleanEnv({
      BENCH_SQL_DSN: fixtures.sqlDsn, BENCH_REDIS_PASSWORD: fixtures.redisPassword,
      BENCH_TRANSPORT_KEY: fixtures.keys?.transport ?? pair().privateKey, BENCH_MASTER_KEY: fixtures.keys?.master ?? randomBytes(32).toString('base64'),
      ANYWHERE_ENGINE_BENCH_TRACE: '1',
      ...(fixtures.mode === 'single' ? { ANYWHERE_TEST_SQLITE_STEP_COUNTS: '1' } : {}),
      ...(workload === 'workflow' || workload === 'coordination' ? { ANYWHERE_ENGINE_BENCH_WORKFLOW: '1' } : {}),
      ...(sampleStorePhases ? { ANYWHERE_ENGINE_BENCH_STORE_TIMING: '1' } : {}),
    }),
  });
  child.stdin.on('error', () => {});
  const trace = new Map();
  let malformed = 0;
  let fatal = null;
  const exited = childExit(child);
  const started = Promise.withResolvers();
  function line(text) {
    fixtures.onCounterLine?.(text);
    if (text === 'fatal runtime error: stack overflow, aborting' || /has overflowed its stack[!.]?$/.test(text)) fatal = 'stack_overflow';
    else if (/^thread '[^']+'(?: \(\d+\))? panicked at /.test(text)) fatal ??= 'rust_panic';
    else if (text.startsWith('Engine failed: ')) fatal ??= 'engine_failed';
    const address = /^Engine started: (http:\/\/127\.0\.0\.1:[1-9]\d{0,4})$/.exec(text)?.[1];
    if (address) started.resolve(address);
    const event = parseTraceLine(text);
    if (event === undefined) return;
    if (event === null) { malformed += 1; return; }
    const entries = trace.get(event.admission) ?? [];
    entries.push(event);
    trace.set(event.admission, entries);
  }
  for (const pipe of [child.stdout, child.stderr]) createInterface({ input: pipe }).on('line', line);
  const close = () => closeChild(child, exited, () => child.stdin.write('shutdown\n'));
  try {
    const baseUrl = await withDeadline(Promise.race([started.promise, exited.then(() => {
      throw new BenchmarkError('cluster engine exited before announcing a loopback listener');
    })]), 30_000, 'cluster engine startup timed out');
    return { baseUrl, pid: child.pid, trace, malformed: () => malformed, close,
      exit: () => child.exitCode === null && child.signalCode === null ? null
        : { code: child.exitCode, signal: child.signalCode, diagnostic: fatal } };
  } catch (error) {
    await close();
    throw error;
  }
}

// Closed Mock rejection code only. The message and request body stay out of the report.
export function mockErrorCode(status, chunk) {
  if (!Number.isInteger(status) || status < 400) return null;
  let text = '';
  if (typeof chunk === 'string') text = chunk;
  else if (Buffer.isBuffer(chunk)) text = chunk.toString('utf8');
  else return null;
  if (text.length > 512) return null;
  let body;
  try { body = JSON.parse(text); } catch { return null; }
  const code = body?.error?.code;
  return typeof code === 'string' && /^[A-Z][A-Z0-9_]{0,63}$/.test(code) ? code : null;
}

// `process.send` returns false under backpressure and still queues the message.
// The child never emits `drain` for that case, so a false return must not hold
// the rest of the observation queue.
export function acceptParentSend(connected, transportSend, message) {
  if (!connected) return false;
  transportSend(message);
  return true;
}

export function deliverParentMessage(state, send, message) {
  if (message !== undefined) state.pending.push(message);
  while (state.pending.length) {
    if (!send(state.pending[0])) return;
    state.pending.shift();
  }
}

// Observe the real Mock without proxying or changing its requests or replies.
export function observeMockHttp(baseUrl, onCall) {
  const port = Number(new URL(baseUrl).port);
  const starts = channel('http.server.request.start');
  function observe({ request, response }) {
    if (request.socket.localPort !== port) return;
    const chunks = [];
    let bytes = 0;
    const call = { request_id: request.headers[REQUEST_HEADER], method: request.method, path: request.url,
      scenario: request.headers['x-mock-scenario'], turn: request.headers['x-mock-turn'] ?? null,
      authorization_present: request.headers.authorization !== undefined };
    request.on('data', chunk => {
      bytes += chunk.length;
      if (bytes <= 64 * 1024) chunks.push(chunk);
    });
    request.once('end', () => { call.body_end_ms = performance.now(); });
    const writeHead = response.writeHead;
    response.writeHead = function (...args) {
      call.response_write_ms ??= performance.now();
      return Reflect.apply(writeHead, this, args);
    };
    // The paced Mock writes one complete Responses event per write/end. A
    // single concatenated response must not qualify as incremental output.
    call.frames = call.deltas = 0;
    function recordFrame(chunk) {
      if (typeof chunk !== 'string' || !chunk.startsWith('event: ')) return;
      const type = chunk.slice(7, chunk.indexOf('\n'));
      if (!call.frames && type === 'response.created') call.first_frame_ms = performance.now();
      call.frames++;
      if (type === 'response.output_text.delta' || type === 'response.function_call_arguments.delta') call.deltas++;
      call.stream_completed = type === 'response.completed';
    }
    const write = response.write;
    response.write = function (chunk, ...rest) {
      recordFrame(chunk);
      return Reflect.apply(write, this, [chunk, ...rest]);
    };
    let sent = false;
    function finish(finished) {
      if (sent) return;
      sent = true;
      let body;
      try { if (bytes <= 64 * 1024) body = JSON.parse(Buffer.concat(chunks)); } catch { /* validation fails */ }
      onCall({ ...call, bytes, status: response.statusCode, finished,
        model: body?.model, stream: body?.stream, input: body?.input,
        tool_count: body?.tools?.length ?? 0,
        tool_names: Array.isArray(body?.tools) ? body.tools.map(tool => tool?.name) : null });
    }
    const end = response.end;
    response.end = function (chunk, ...rest) {
      recordFrame(chunk);
      const code = mockErrorCode(response.statusCode, chunk);
      if (code) call.mock_error_code = code;
      return Reflect.apply(end, this, [chunk, ...rest]);
    };
    response.once('finish', () => { call.response_end_ms = performance.now(); finish(true); });
    response.once('close', () => { call.response_end_ms ??= performance.now(); finish(false); });
  }
  starts.subscribe(observe);
  return () => starts.unsubscribe(observe);
}

export async function startMockWorker(delayMs, root, stepCount) {
  const child = fork(new URL(import.meta.url), ['mock', String(delayMs), String(stepCount ?? 0)], {
    cwd: root, env: cleanEnv(), execArgv: [], stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
  });
  // This child has no output pipes. With a manually closed IPC channel, Node may emit exit without close.
  const exited = childExit(child, false);
  const started = Promise.withResolvers();
  const close = () => closeChild(child, exited, () => { if (child.connected) child.disconnect(); });
  const calls = [];
  child.on('message', message => {
    if (message?.baseUrl) started.resolve(message.baseUrl);
    else if (message?.call) calls.push(message.call);
  });
  try {
    const baseUrl = await withDeadline(Promise.race([started.promise, exited.then(() => {
      throw new BenchmarkError('real Mock worker exited during startup');
    })]), 10_000, 'real Mock startup timed out');
    return { baseUrl, pid: child.pid, calls, close };
  } catch (error) {
    await close();
    throw error;
  }
}

async function textOrNull(path) {
  return readFile(path, 'utf8').then(text => text.trim(), () => null);
}

export async function nodeResources(pid) {
  const cgroup = (await textOrNull(`/proc/${pid}/cgroup`))?.match(/^0::(\/[^\n]*)$/m)?.[1];
  const base = cgroup ? join('/sys/fs/cgroup', cgroup) : undefined;
  const cgroup_v2 = {};
  if (base) {
    for (const file of ['cpu.max', 'cpuset.cpus.effective', 'memory.max']) {
      cgroup_v2[file] = await textOrNull(join(base, file));
    }
  }
  const status = await textOrNull(`/proc/${pid}/status`);
  return { platform: process.platform, architecture: process.arch, logical_cpus: cpus().length,
    driver_available_parallelism: availableParallelism(), host_memory_bytes: totalmem(), cgroup_v2,
    engine_cpu_affinity: status?.match(/^Cpus_allowed_list:\s*([^\n]+)/m)?.[1] ?? null,
    engine_memory_affinity: status?.match(/^Mems_allowed_list:\s*([^\n]+)/m)?.[1] ?? null };
}

export function startResourceSampler(pid, root, intervalMs = 100) {
  const rows = [];
  let stopping = false;
  let missed = 0;
  let sleepController;
  const start = performance.now();
  const ticks = process.platform === 'linux'
    ? command('getconf', ['CLK_TCK'], root).then(value => Number(value), () => null)
    : Promise.resolve(null);
  let source = null;
  async function sample() {
    const frequency = await ticks;
    if (frequency > 0) {
      const [stat, status] = await Promise.all([
        readFile(`/proc/${pid}/stat`, 'utf8'), readFile(`/proc/${pid}/status`, 'utf8'),
      ]);
      // Field 3 follows the closing paren of comm. CPU fields 14 and 15 cover the thread group.
      const fields = stat.slice(stat.lastIndexOf(')') + 2).split(' ');
      const cpu = (Number(fields[11]) + Number(fields[12])) / frequency;
      const rss = Number(/^VmRSS:\s+(\d+) kB$/m.exec(status)?.[1]);
      if (!Number.isFinite(cpu) || !Number.isFinite(rss)) throw new Error();
      rows.push({ at: performance.now(), cpu, rss: rss * 1024 });
      source = '/proc thread-group CPU ticks and sampled VmRSS';
      return;
    }
    const text = await command('ps', ['-p', String(pid), '-o', 'time=,rss='], root);
    const match = /^\s*([\d:.-]+)\s+(\d+)\s*$/.exec(text);
    if (!match) throw new Error();
    const [days, time] = match[1].includes('-') ? match[1].split('-') : ['0', match[1]];
    const seconds = Number(days) * 86400 + time.split(':').reduce((n, part) => n * 60 + Number(part), 0);
    rows.push({ at: performance.now(), cpu: seconds, rss: Number(match[2]) * 1024 });
    source = 'ps user+system CPU and sampled RSS';
  }
  const host = [];
  async function trySample() {
    try { await sample(); } catch { missed += 1; return; }
    const times = cpus().map(cpu => cpu.times);
    const total = times.reduce((n, t) => n + t.user + t.nice + t.sys + t.idle + t.irq, 0);
    const idle = times.reduce((n, t) => n + t.idle, 0);
    host.push({ total, idle, free: freemem() });
  }
  const ready = trySample();
  const loop = (async () => {
    await ready;
    while (!stopping) {
      sleepController = new AbortController();
      await sleep(intervalMs, undefined, { signal: sleepController.signal }).catch(() => {});
      if (!stopping) await trySample();
    }
  })();
  return { ready, async finish() {
    stopping = true;
    sleepController?.abort();
    await loop;
    await trySample();
    const gaps = rows.slice(1).map((row, i) => row.at - rows[i].at);
    const busy = host.slice(1).flatMap((row, i) => {
      const total = row.total - host[i].total;
      const idle = row.idle - host[i].idle;
      return gaps[i] >= intervalMs / 2 && total > 0 && idle >= 0 && idle <= total ? [100 * (1 - idle / total)] : [];
    });
    // ps/tick precision can inflate peaks when the final sample immediately follows a tick.
    const cores = gaps.flatMap((ms, i) => ms >= intervalMs / 2 ? [(rows[i + 1].cpu - rows[i].cpu) * 1000 / ms] : []);
    return { scope: 'engine PID only', source, sample_interval_ms: intervalMs,
      host: { cpu_busy_peak_percent: busy.length ? Math.max(...busy) : null,
        min_free_bytes: host.length ? Math.min(...host.map(row => row.free)) : null },
      max_sample_gap_ms: gaps.length ? Math.max(...gaps) : null, samples: rows.length, missed,
      cpu_peak_cores: cores.length && cores.every(n => n >= 0) ? Math.max(...cores) : null,
      wall_ms_including_endpoint_samples: performance.now() - start,
      cpu_seconds: rows.length > 1 && rows.at(-1).cpu >= rows[0].cpu ? rows.at(-1).cpu - rows[0].cpu : null,
      peak_rss_bytes: rows.length ? Math.max(...rows.map(row => row.rss)) : null };
  } };
}

if (import.meta.main && process.argv[2] === 'mock' && process.send) {
  const steps = Number(process.argv[4]);
  const mock = await startMockModel({ delayMs: Number(process.argv[3]),
    extraScenario: steps ? { name: stepScenario, turns: stepTurns(steps) } : undefined });
  const ipc = { pending: [] };
  const send = message => acceptParentSend(process.connected, message => process.send(message), message);
  const deliver = message => deliverParentMessage(ipc, send, message);
  const closeObserver = observeMockHttp(mock.baseUrl, call => deliver({ call: steps ? { ...call, input: undefined } : call }));
  process.once('disconnect', async () => { closeObserver(); await mock.close(); });
  deliver({ baseUrl: mock.baseUrl });
}
