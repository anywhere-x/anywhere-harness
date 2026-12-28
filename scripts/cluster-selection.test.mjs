import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { gatedStoreCases, storeContractSelections } from './cluster-selection.mjs';

const { evidence: { cluster_files: files } } =
  JSON.parse(readFileSync(new URL('../semantic/config.json', import.meta.url), 'utf8'));

for (const database of ['postgres', 'mysql']) {
  test(`selects each declared ${database} contract source, its own library modules and no other`, () => {
    const [library, integration] = storeContractSelections(files[database]);
    const own = library.filters.filter(filter => filter.startsWith(`providers::${database}::`));
    const libraryFiles = files[database].filter(file => file.includes('/src/'));
    const integrationFiles = files[database].filter(file => /\/tests\/[^/]+\.rs$/.test(file));
    assert.deepEqual(library.targets, ['--lib']);
    assert.equal(own.length, libraryFiles.length);
    // Everything else in the library selection is the shared gated set.
    assert.deepEqual(library.filters.filter(filter => !filter.startsWith(`providers::${database}::`)), gatedStoreCases);
    for (const filter of own) assert(filter.endsWith('::'), 'a declared module is selected as a whole-module prefix');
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

test('every single-database lane also runs the Store cases gated behind the contract feature', () => {
  for (const database of ['postgres', 'mysql']) {
    const [library] = storeContractSelections(files[database]);
    assert.deepEqual(library.targets, ['--lib']);
    // Exactly the gated cases, never a whole module: the lane does not run the
    // uninstrumented neighbours the standard lane already covers.
    for (const name of gatedStoreCases) assert.ok(library.filters.includes(name), `${database}: ${name}`);
    // The database's own declared modules stay, each as a whole-module prefix.
    assert.equal(library.filters.length, new Set(library.filters).size, 'a case is selected once');
  }
});

test('each gated Store case is declared behind the feature in the crate source', () => {
  const root = new URL('../packages/engine/crates/engine-store/', import.meta.url);
  const fileOf = (name) => name.startsWith('bench_sql::') ? 'src/bench_sql.rs'
    : name.startsWith('providers::') ? 'src/providers/sqlite/health.rs'
    : name.startsWith('store::commit::') ? 'src/store/commit/queue.rs'
    : name.startsWith('store::read_batch::') ? 'src/store/read_batch.rs' : 'src/store/start_queue.rs';
  for (const name of gatedStoreCases) {
    const fn = name.split('::').at(-1);
    const text = readFileSync(new URL(fileOf(name), root), 'utf8');
    // Either the feature attribute sits directly above the case's own `#[test]`,
    // or the case lives in a module the feature gates as a whole (`mod tests`).
    const ownGate = new RegExp(`#\\[cfg\\(feature = "database-contract-tests"\\)\\]\\s*(?:#\\[[^\\]]*\\]\\s*)*(?:pub\\s+)?(?:async\\s+)?fn\\s+${fn}\\b`);
    const module = name.slice(0, name.lastIndexOf('::')).split('::').at(-1);
    const moduleGate = new RegExp(`#\\[cfg\\((?:feature = "database-contract-tests"|all\\(test, feature = "database-contract-tests"\\))\\)\\]\\s*(?:pub(?:\\([^)]*\\))?\\s+)?mod\\s+${module}\\s*\\{`);
    assert.ok(ownGate.test(text) || moduleGate.test(text),
      `${name}: not behind #[cfg(feature = "database-contract-tests")]`);
  }
});

test('collects the PostgreSQL wake module through its integration binary once', () => {
  const root = 'packages/engine/crates/engine-store/tests/';
  const [, integration] = storeContractSelections([
    root + 'postgres_run.rs', root + 'support/postgres_wake.rs',
  ]);
  assert.deepEqual(integration, { targets: ['--test', 'postgres_run'], filters: [] });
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
