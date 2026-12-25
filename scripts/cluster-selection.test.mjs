import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { storeContractSelections } from './cluster-selection.mjs';

const { evidence: { cluster_files: files } } =
  JSON.parse(readFileSync(new URL('../semantic/config.json', import.meta.url), 'utf8'));

for (const database of ['postgres', 'mysql']) {
  test(`selects each declared ${database} contract source and only its library modules`, () => {
    const [library, integration] = storeContractSelections(files[database]);
    const libraryFiles = files[database].filter(file => file.includes('/src/'));
    const integrationFiles = files[database].filter(file => /\/tests\/[^/]+\.rs$/.test(file));
    assert.deepEqual(library.targets, ['--lib']);
    assert.equal(library.filters.length, libraryFiles.length);
    assert(library.filters.every(filter => filter.startsWith(`providers::${database}::`)));
    assert.deepEqual(integration, {
      filters: [],
      targets: integrationFiles.flatMap(file => ['--test', file.split('/').at(-1).slice(0, -3)]),
    });
  });
}

test('rejects an unrecognized library test source', () => {
  assert.throws(() => storeContractSelections([
    'packages/engine/crates/engine-store/src/providers/mysql/future.rs',
  ]), /No Store contract target is declared/);
});

test('collects the PostgreSQL wake module through its integration binary once', () => {
  const root = 'packages/engine/crates/engine-store/tests/';
  assert.deepEqual(storeContractSelections([
    root + 'postgres_run.rs', root + 'support/postgres_wake.rs',
  ]), [{ targets: ['--test', 'postgres_run'], filters: [] }]);
});

test('single-database preflight reports the selected missing executable only', () => {
  const fixture = new URL('../packages/engine/crates/engine-server/tests/cluster_support/run.mjs', import.meta.url);
  const child = spawnSync(process.execPath, [fileURLToPath(fixture), '--store-contracts', '--database=mysql'], {
    encoding: 'utf8',
    env: { ...process.env, ANYWHERE_TEST_POSTGRES_BIN: '/nonexistent/postgres', ANYWHERE_TEST_MYSQL_BASE: '/nonexistent/mysql' },
  });
  assert.equal(child.status, 1, child.stderr);
  assert.match(child.stderr, /^mysql: ANYWHERE_TEST_MYSQL_BASE=.+ npm run setup\r?\n$/);
});
