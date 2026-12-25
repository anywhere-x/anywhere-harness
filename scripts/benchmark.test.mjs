import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { cpSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { delimiter, join } from 'node:path';
import test from 'node:test';

const script = join(import.meta.dirname, 'benchmark.mjs');
function run(script, args, env) {
  const result = spawnSync(process.execPath, [script, ...args], { encoding: 'utf8', env, timeout: 10_000 });
  assert.ifError(result.error);
  return result;
}

test('bench advertises the fixed workflow and supported databases', () => {
  const result = run(script, ['--help']);
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /mysql\|postgres\|both/);
  assert.match(result.stdout, /2,32,120/);
  assert.match(result.stdout, /1000/);
});

if (process.platform !== 'win32') {
  test('bench forwards fixed parameters and database installations and preserves launcher status', t => {
    const fixture = launcherFixture(t);
    const report = join(fixture.root, 'report.json');
    const result = run(fixture.script, ['both', '--report', report], fixture.env);
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, /Load average/);
    assert.deepEqual(JSON.parse(result.stdout), {
      args: ['both', '--workload', 'workflow', '--mock-delay-ms', '1000',
        '--concurrency-staircase', '2,32,120', '--report', report],
      pg: '/fixture/pg/bin', mysql: '/fixture/mysql', redis: '/fixture/redis/bin',
    });
  });

  test('bench refuses compiler activity and reports inside aliased temporary directories', t => {
    const fixture = launcherFixture(t);
    const report = join(fixture.root, 'report.json');
    for (const compiler of ['cargo', 'rustc']) {
      fixture.env.BENCH_FIXTURE_PROCESS = `/fixture/toolchain/${compiler}`;
      const compiling = run(fixture.script, ['postgres', '--report', report], fixture.env);
      assert.equal(compiling.status, 2);
      assert.match(compiling.stderr, /Cargo or rustc is running/);
      assert.equal(compiling.stdout, '');
    }
    delete fixture.env.BENCH_FIXTURE_PROCESS;
    const alias = join(fixture.root, 'report-alias');
    symlinkSync('/tmp', alias);
    const temporary = run(fixture.script, ['postgres', '--report', join(alias, 'report.json')], fixture.env);
    assert.equal(temporary.status, 2);
    assert.match(temporary.stderr, /outside \/tmp/);
    assert.equal(temporary.stdout, '');
  });
}

function launcherFixture(t) {
  const root = mkdtempSync(join(homedir(), '.aw-bench-entry-test-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  for (const file of ['benchmark.mjs', 'machine.mjs', 'with-cargo.mjs']) {
    cpSync(join(import.meta.dirname, file), join(root, file));
  }
  writeFileSync(join(root, 'ps'), '#!/bin/sh\nprintf "%s\\n" "${BENCH_FIXTURE_PROCESS:-/fixture/worker}"\n', { mode: 0o700 });
  writeFileSync(join(root, 'benchmark-engine-local.mjs'), `
console.log(JSON.stringify({ args: process.argv.slice(2), pg: process.env.ANYWHERE_BENCH_PG_BIN,
  mysql: process.env.ANYWHERE_BENCH_MYSQL_BASE, redis: process.env.ANYWHERE_BENCH_REDIS_BIN }));
process.exitCode = 1;
`);
  return { root, script: join(root, 'benchmark.mjs'), env: {
    PATH: [root, process.env.PATH].filter(Boolean).join(delimiter),
    ANYWHERE_TEST_POSTGRES_BIN: '/fixture/pg/bin',
    ANYWHERE_TEST_MYSQL_BASE: '/fixture/mysql',
    ANYWHERE_TEST_REDIS_SERVER: '/fixture/redis/bin/redis-server',
  } };
}
