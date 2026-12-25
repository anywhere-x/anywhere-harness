import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import checkRustKernel, { proves } from '../../../../semantic/checks/rust-kernel.mjs';

function checkWorkspace(t, dependencies, members = ['core', 'runtime', 'store', 'server', 'fixture']) {
  const root = mkdtempSync(join(tmpdir(), 'rust-layer-gate-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const engine = join(root, 'packages/engine');
  for (const member of members) {
    const directory = join(engine, member);
    mkdirSync(join(directory, 'src'), { recursive: true });
    writeFileSync(join(directory, 'src/lib.rs'), '');
    writeFileSync(join(directory, 'Cargo.toml'), [
      '[package]',
      `name = "anywhere-engine-${member}"`,
      'version = "0.1.0"',
      dependencies[member] ?? '',
    ].join('\n'));
  }
  writeFileSync(join(engine, 'Cargo.toml'), `[workspace]\nresolver = "3"\nmembers = ${JSON.stringify(members)}\n`);
  const failures = [];
  checkRustKernel({ root, fail: (id, message) => failures.push({ id, message }) });
  return failures;
}

test('the Cargo gate registers both constraints and accepts engine ports and layer interfaces', t => {
  assert.ok(proves.includes('K-01'));
  assert.ok(proves.includes('ARC-01'));
  assert.deepEqual(checkWorkspace(t, {
    runtime: '[dependencies]\nanywhere-engine-core = { path = "../core" }\nanywhere-engine-store = { path = "../store" }',
    server: '[dependencies]\nanywhere-engine-core = { path = "../core" }\nanywhere-engine-runtime = { path = "../runtime" }\nanywhere-engine-store = { path = "../store" }',
    store: '[dev-dependencies]\nanywhere-engine-server = { path = "../server" }',
  }), []);
});

test('the Cargo gate rejects aliased production dependencies that reverse the engine layers', t => {
  const failures = checkWorkspace(t, {
    runtime: '[target.\'cfg(windows)\'.build-dependencies]\nserver_adapter = { package = "anywhere-engine-server", path = "../server" }',
    store: '[dependencies]\nanywhere-engine-runtime = { path = "../runtime" }',
  });
  assert.deepEqual(failures.map(({ id }) => id), ['ARC-01', 'ARC-01']);
  assert.match(failures[0].message, /anywhere-engine-runtime.*anywhere-engine-server/);
  assert.match(failures[1].message, /anywhere-engine-store.*anywhere-engine-runtime/);
});

test('the Cargo gate reports missing architecture members', t => {
  const failures = checkWorkspace(t, {}, ['core', 'runtime', 'store']);
  assert.deepEqual(failures.map(({ id }) => id), ['ARC-01']);
  assert.match(failures[0].message, /anywhere-engine-server/);
});

test('the Cargo gate still rejects kernel development dependencies', t => {
  const failures = checkWorkspace(t, {
    core: '[dev-dependencies]\nanywhere-engine-fixture = { path = "../fixture" }',
  });
  assert.deepEqual(failures.map(({ id }) => id), ['K-01']);
  assert.match(failures[0].message, /anywhere-engine-fixture/);
});
