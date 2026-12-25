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

export function storeContractSelections(files) {
  if (!Array.isArray(files) || files.length === 0) throw new Error('No single-database Store targets declared.');
  const tests = new Set();
  const modules = [];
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
