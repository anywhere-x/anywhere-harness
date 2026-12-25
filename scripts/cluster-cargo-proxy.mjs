#!/usr/bin/env node
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const argv = process.argv.slice(2);
const separator = argv.indexOf('--');
const inner = process.env.ANYWHERE_CLUSTER_INNER === '1';

// The cluster runner accepts one Cargo executable. On its second invocation
// this adapter preserves the real Cargo transcript used by the collector.
const runner = fileURLToPath(new URL('../packages/engine/crates/engine-server/tests/cluster_support/run.mjs', import.meta.url));
const self = fileURLToPath(import.meta.url);
const cargo = process.env.ANYWHERE_CLUSTER_REAL_CARGO;
const mode = process.env.ANYWHERE_CLUSTER_MODE;
const database = process.env.ANYWHERE_CLUSTER_DATABASE;
const fmt = '--message-format=json-render-diagnostics';
const libtestArgs = separator < 0 ? [] : argv.slice(separator + 1);
const storeTargets = mode === '--store-contracts'
  ? argv.slice(0, separator < 0 ? argv.length : separator)
      .flatMap((arg, index) => arg === '--test' ? ['--store-target=' + argv[index + 1]] : [])
  : [];
const child = inner
  ? spawn(cargo, separator < 0 ? [...argv, fmt] : [...argv.slice(0, separator), fmt, ...argv.slice(separator)], { stdio: 'inherit' })
  : spawn(process.execPath, [runner, ...(mode ? [mode] : []), ...(database ? ['--database=' + database] : []),
    ...storeTargets, ...libtestArgs], {
    stdio: 'inherit', detached: true,
    env: { ...process.env, ANYWHERE_TEST_CARGO: self, ANYWHERE_CLUSTER_INNER: '1' },
  });

// The outer process owns the runner's lifetime. The runner in turn stops the
// entire Cargo process group and its own fixtures when interrupted.
const forward = signal => child.kill(signal);
if (!inner) {
  process.on('SIGINT', forward);
  process.on('SIGTERM', forward);
}
child.once('error', error => {
  console.error(`[test:cluster] Child failed to start (${error.code ?? 'unknown error'}).`);
  process.exitCode = 1;
});
child.once('close', (status, signal) => {
  if (!inner) {
    process.off('SIGINT', forward);
    process.off('SIGTERM', forward);
  }
  process.exitCode = status ?? (signal === 'SIGINT' ? 130 : signal === 'SIGTERM' ? 143 : 1);
});
