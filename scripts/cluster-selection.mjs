const store = 'packages/engine/crates/engine-store/';

// Some Store contract sources are loaded by the library harness instead of
// standalone Cargo targets. MySQL delivery is mounted as `delivery::tests`.
const libraryModules = new Map([
  ['src/providers/postgres/database/tests.rs', 'providers::postgres::database::tests::'],
  ['src/providers/postgres/delivery_tests.rs', 'providers::postgres::delivery_tests::'],
  ['src/providers/postgres/observe/tests.rs', 'providers::postgres::observe::tests::'],
  ['src/providers/mysql/archive/tests.rs', 'providers::mysql::archive::tests::'],
  ['src/providers/mysql/delivery_tests.rs', 'providers::mysql::delivery::tests::'],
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
  const tests = new Set();
  const modules = [...gatedStoreCases];
  for (const file of files) {
    const source = file.startsWith(store) ? file.slice(store.length) : '';
    const integration = /^tests\/([a-zA-Z0-9_-]+)\.rs$/.exec(source);
    if (integration) tests.add(integration[1]);
    else if (integrationModules.has(source)) tests.add(integrationModules.get(source));
    else if (libraryModules.has(source)) modules.push(libraryModules.get(source));
    else throw new Error(`No Store contract target is declared for ${file}.`);
  }
  return [
    ...(modules.length ? [{ targets: ['--lib'], filters: modules }] : []),
    ...(tests.size ? [{ targets: [...tests].flatMap(test => ['--test', test]), filters: [] }] : []),
  ];
}
