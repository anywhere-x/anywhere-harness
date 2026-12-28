import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync, readdirSync } from 'node:fs';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { gatedStoreCases, storeContractSelections } from './cluster-selection.mjs';

const { evidence: { cluster_files: files } } =
  JSON.parse(readFileSync(new URL('../semantic/config.json', import.meta.url), 'utf8'));

const CRATES = 'packages/engine/crates/';
// `packages/engine/crates/<crate>/tests/<name>.rs` -> [crate, test target name]
const targetOf = file => /^packages\/engine\/crates\/([a-z0-9-]+)\/tests\/([a-zA-Z0-9_-]+)\.rs$/.exec(file)?.slice(1) ?? null;
// The `--test <name>` targets of one selection, without the `-p` that leads it.
const testsOf = selection => selection.targets.filter((_, index, all) => all[index - 1] === '--test');

for (const database of ['postgres', 'mysql']) {
  test(`selects each declared ${database} contract source, its own library modules and no other`, () => {
    const [library, ...integration] = storeContractSelections(files[database]);
    const own = library.filters.filter(filter => filter.startsWith(`providers::${database}::`));
    const libraryFiles = files[database].filter(file => file.includes('/src/'));
    assert.deepEqual(library, { package: 'anywhere-engine-store',
      targets: ['-p', 'anywhere-engine-store', '--lib'], filters: library.filters });
    assert.equal(own.length, libraryFiles.length);
    // Everything else in the library selection is the shared gated set.
    assert.deepEqual(library.filters.filter(filter => !filter.startsWith(`providers::${database}::`)), gatedStoreCases);
    for (const filter of own) assert(filter.endsWith('::'), 'a declared module is selected as a whole-module prefix');
    // One Cargo call per crate, each led by its own package, and every declared
    // integration file is exactly one `--test` of the crate it lives in.
    const expected = new Map();
    for (const file of files[database]) {
      const target = targetOf(file);
      if (!target) continue;
      const crate = `anywhere-${target[0]}`;
      if (!expected.has(crate)) expected.set(crate, []);
      expected.get(crate).push(target[1]);
    }
    assert.deepEqual(integration.map(selection => selection.package), [...expected.keys()]);
    for (const selection of integration) {
      assert.deepEqual(selection.targets.slice(0, 2), ['-p', selection.package]);
      assert.deepEqual(selection.targets.slice(2).length % 2, 0);
      assert.deepEqual(testsOf(selection), expected.get(selection.package));
      assert.deepEqual(selection.filters, []);
    }
  });
}

test('rejects an unrecognized library test source', () => {
  assert.throws(() => storeContractSelections([
    'packages/engine/crates/engine-store/src/providers/mysql/future.rs',
  ]), /No anywhere-engine-store target is declared for/);
});

test('rejects a source outside the crates a single-database lane builds', () => {
  // Not a crate the lane knows how to build: it must be declared here, not silently taken for one.
  assert.throws(() => storeContractSelections([
    'packages/engine/crates/engine-core/tests/kernel_steps.rs',
  ]), /No single-database target is declared for a source outside engine-store, engine-server: /);
  assert.throws(() => storeContractSelections([
    'packages/engine/tests/kernel_steps.rs',
  ]), /No single-database target is declared for a source outside engine-store, engine-server: /);
});

test('every single-database lane also runs the Store cases gated behind the contract feature', () => {
  for (const database of ['postgres', 'mysql']) {
    const [library] = storeContractSelections(files[database]);
    assert.deepEqual(library.targets, ['-p', 'anywhere-engine-store', '--lib']);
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

/* A test binary gated as a whole file exists only in the instrumented build, so no standard
 * lane compiles it. If no cluster lane lists it either, it runs nowhere at all and nothing
 * reports that: the result file holds `{passed: 0, failed: 0}` for it and `check` sees no
 * scenario to miss. Three such binaries were dead that way. The declaration is the only
 * thing that places a file in a lane, so the declaration is what this holds to the source. */
const integrationBinaries = () => {
  const found = [];
  for (const crate of readdirSync(new URL('../packages/engine/crates/', import.meta.url), { withFileTypes: true })) {
    if (!crate.isDirectory()) continue;
    let names;
    try { names = readdirSync(new URL(`../packages/engine/crates/${crate.name}/tests/`, import.meta.url)); } catch { continue; }
    for (const name of names.filter(file => file.endsWith('.rs'))) {
      const file = `${CRATES}${crate.name}/tests/${name}`;
      const text = readFileSync(new URL(`../${file}`, import.meta.url), 'utf8');
      // The inner attribute at the start of a line: it gates the whole file. A plain `#[cfg(…)]`
      // above one `fn` or `mod` gates only that item, which the per-case rules cover.
      if (/^#!\[cfg\([^\n]*\bfeature\s*=\s*"database-contract-tests"/m.test(text)) found.push(file);
    }
  }
  return found.sort();
};

test('every test binary gated as a whole file behind the contract feature is listed in a cluster lane', () => {
  const gated = integrationBinaries();
  assert.ok(gated.length > 0, 'no gated binary found: the scan is broken, not the tree clean');
  const listed = new Set(Object.values(files).flat());
  const dead = gated.filter(file => !listed.has(file));
  assert.deepEqual(dead, [], `gated test binaries that no cluster lane runs:\n${dead.join('\n')}\nAdd each to the cluster_files lane of its database in semantic/config.json.`);
});

test('the three binaries that ran nowhere are selected by the lane of their database', () => {
  // The dead ones of the second audit, by name: the lane must actually build them.
  const selected = database => storeContractSelections(files[database]).flatMap(testsOf);
  assert.ok(selected('postgres').includes('postgres_notice_intake_snapshot'));
  assert.ok(selected('postgres').includes('notice_intake_postgres'));
  assert.ok(selected('mysql').includes('mysql_config_provenance'));
});

test('each selected test target belongs to one crate only', () => {
  // `--test <name>` names a target of every package the Cargo call selects. Two crates with a
  // test of the same name (engine-store and engine-server both have `tests/observe.rs`) would
  // make a call ask each for the other's target. The lane selects one package per call, so a
  // name must not be declared for two crates at once.
  const ownerOf = new Map();
  for (const crate of readdirSync(new URL('../packages/engine/crates/', import.meta.url), { withFileTypes: true })) {
    if (!crate.isDirectory()) continue;
    let names;
    try { names = readdirSync(new URL(`../packages/engine/crates/${crate.name}/tests/`, import.meta.url)); } catch { continue; }
    for (const name of names.filter(file => file.endsWith('.rs')).map(file => file.slice(0, -3))) {
      if (ownerOf.has(name)) ownerOf.get(name).push(crate.name); else ownerOf.set(name, [crate.name]);
    }
  }
  for (const database of ['postgres', 'mysql']) {
    for (const selection of storeContractSelections(files[database])) {
      const crate = selection.package.replace(/^anywhere-/, '');
      for (const name of testsOf(selection)) {
        assert.deepEqual(ownerOf.get(name), [crate],
          `${database}: --test ${name} exists in [${ownerOf.get(name)}], so it cannot be selected for ${crate} alone`);
      }
    }
  }
});

test('collects the PostgreSQL wake module through its integration binary once', () => {
  const root = 'packages/engine/crates/engine-store/tests/';
  const [, integration] = storeContractSelections([
    root + 'postgres_run.rs', root + 'support/postgres_wake.rs',
  ]);
  assert.deepEqual(integration, { package: 'anywhere-engine-store',
    targets: ['-p', 'anywhere-engine-store', '--test', 'postgres_run'], filters: [] });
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
