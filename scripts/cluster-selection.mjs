
// The crates a single-database lane builds, by directory under `packages/engine/crates/`.
// The Store crate is the one whose library harness the gated Store cases run through; any
// other declared source is a standalone integration test of the crate it lives in. Each
// crate is its own Cargo call: `--test <name>` names a target of every package the call
// selects, so two crates in one call would each be asked for the other's targets.
const crates = new Map([
  ['engine-store', 'anywhere-engine-store'],
  ['engine-server', 'anywhere-engine-server'],
]);
const store = 'packages/engine/crates/engine-store/';
const storeCrate = crates.get('engine-store');

// Key: the file that holds the gated module, relative to the Store crate. Value: the module
// path prefix the lib harness runs it under. The file is what `cluster_files` names; the
// prefix is what the lane filters on. Every `#[cfg(…database-contract-tests…)] mod …` under
// `src/` must be here — `cluster-selection.test.mjs` holds this list to the source, because
// a gated module no lane selects runs zero cases and nothing reports that.
export const libraryModules = new Map([
  ['src/providers/postgres/database/tests.rs', 'providers::postgres::database::tests::'],
  // `mod delivery_tests;` (not `mod tests;`), so the module is `delivery_tests`, not `delivery::tests`.
  ['src/providers/postgres/delivery_tests.rs', 'providers::postgres::delivery_tests::'],
  ['src/providers/postgres/observe/tests.rs', 'providers::postgres::observe::tests::'],
  ['src/providers/postgres/commit/guard/tests.rs', 'providers::postgres::commit::guard::tests::'],
  // Each is `#[cfg] #[path = "…_tests.rs"] mod tests;` in the file that names it, so the cases
  // sit in an out-of-line file whose own `#[test]`s are ungated — the shape the evidence
  // recorder attributes (a file whose every case is gated under its own `mod tests { … }`
  // receives no receipt at all).
  ['src/providers/postgres/lease_tests.rs', 'providers::postgres::lease::tests::'],
  ['src/providers/postgres/wake_tests.rs', 'providers::postgres::wake::tests::'],
  ['src/providers/postgres/tool_state_tests.rs', 'providers::postgres::tool_state::tests::'],
  ['src/providers/mysql/archive/tests.rs', 'providers::mysql::archive::tests::'],
  ['src/providers/mysql/delivery_tests.rs', 'providers::mysql::delivery::tests::'],
  ['src/providers/mysql/database_return_tests.rs', 'providers::mysql::database::return_tests::'],
  ['src/providers/mysql/delivery_facts_tests.rs', 'providers::mysql::delivery_facts::tests::'],
  ['src/providers/mysql/tool_state_tests.rs', 'providers::mysql::tool_state::tests::'],
  ['src/providers/mysql/lease_tests.rs', 'providers::mysql::lease::tests::'],
]);
const integrationModules = new Map([
  ['tests/support/postgres_wake.rs', 'postgres_run'],
]);

/* Store cases that only the instrumented build compiles (`database-contract-tests`)
 * yet need no real database: they read batch-labelling and statement counters
 * and run on plain memory or SQLite. No standard lane builds the feature, so
 * each single-database lane runs them through the library harness as well.
 * They are named case by case, never as a module: the uninstrumented neighbours
 * in the same module are already covered by the standard lane. */
export const gatedStoreCases = [
  'store::start_queue::tests::grouped_starts_label_the_leader_and_each_peer_with_one_batch',
  'store::start_queue::tests::a_waiter_that_declares_its_own_sql_keeps_its_membership_and_is_not_a_peer',
  'store::start_queue::tests::a_driver_that_declared_its_own_sql_still_reports_the_group_it_led',
  'store::read_batch::queue_tests::a_read_batch_labels_its_leader_and_peers_with_one_identity',
  'store::commit::queue::tests::a_group_labels_its_leader_and_every_peer_with_the_same_batch',
  'store::commit::queue::tests::a_single_write_is_its_own_single_member_batch',
  'bench_sql::tests::concurrent_store_calls_keep_their_phase_counts_separate',
  'bench_sql::tests::a_batch_label_rides_out_with_its_own_tasks_totals_only',
  'bench_sql::tests::a_checkout_reports_its_fifo_and_slot_waits_inside_the_checkout_total',
  'providers::sqlite::health::statement_counts::counts_each_execution_once_including_transaction_control',
];

export function storeContractSelections(files) {
  if (!Array.isArray(files) || files.length === 0) throw new Error('No single-database Store targets declared.');
  // Standalone test targets, by the crate that owns them, in declaration order.
  const tests = new Map();
  const modules = [...gatedStoreCases];
  const declare = (crate, test) => {
    if (!tests.has(crate)) tests.set(crate, new Set());
    tests.get(crate).add(test);
  };
  const crateOf = (file) => {
    const match = /^packages\/engine\/crates\/([a-z0-9-]+)\//.exec(file);
    if (!match || !crates.has(match[1])) throw new Error(`No single-database target is declared for a source outside ${[...crates.keys()].join(', ')}: ${file}`);
    return { crate: crates.get(match[1]), source: file.slice(match[0].length) };
  };
  for (const file of files) {
    const { crate, source } = crateOf(file);
    const integration = /^tests\/([a-zA-Z0-9_-]+)\.rs$/.exec(source);
    if (integration) declare(crate, integration[1]);
    else if (crate === storeCrate && integrationModules.has(source)) declare(storeCrate, integrationModules.get(source));
    else if (crate === storeCrate && libraryModules.has(source)) modules.push(libraryModules.get(source));
    else throw new Error(`No ${crate} target is declared for ${file}.`);
  }
  // The package is part of the selection, not the runner's: each entry is one Cargo call.
  return [
    ...(modules.length ? [{ package: storeCrate, targets: ['-p', storeCrate, '--lib'], filters: modules }] : []),
    ...[...tests].map(([crate, names]) => ({
      package: crate, targets: ['-p', crate, ...[...names].flatMap(test => ['--test', test])], filters: [],
    })),
  ];
}
