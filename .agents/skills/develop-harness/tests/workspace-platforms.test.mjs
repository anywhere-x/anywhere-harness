import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, readFileSync, realpathSync, writeFileSync, rmSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const repo = resolve(dirname(fileURLToPath(import.meta.url)), '../../../..');
const readJson = file => JSON.parse(readFileSync(file, 'utf8'));

test('ordinary install and ci link the SDK workspaces without native platform packages or network', t => {
  const root = mkdtempSync(join(tmpdir(), 'workspace-platforms-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const manifest = readJson(join(repo, 'package.json'));
  const workspaces = ['device-protocol', 'sdk-typescript', 'sdk-runtime'].map(directory => ({
    directory,
    manifest: readJson(join(repo, 'packages', directory, 'package.json')),
  }));
  const names = new Set(workspaces.map(({ manifest }) => manifest.name));
  const write = (directory, value) => {
    mkdirSync(directory, { recursive: true });
    writeFileSync(join(directory, 'package.json'), JSON.stringify(value));
  };
  write(root, { name: 'workspace-platform-fixture', private: true,
    workspaces: manifest.workspaces, optionalDependencies: manifest.optionalDependencies });
  for (const { directory, manifest: { name, version, dependencies, optionalDependencies, os, cpu } } of workspaces) {
    // Keep the local dependency graph and install constraints. Registry dependencies
    // are outside this offline fixture.
    const localDependencies = Object.fromEntries(
      Object.entries(dependencies ?? {}).filter(([dependency]) => names.has(dependency)),
    );
    write(join(root, 'packages', directory), {
      name, version, dependencies: localDependencies, optionalDependencies, os, cpu,
    });
  }
  for (const command of ['install', 'ci']) {
    const args = [command, '--offline', '--ignore-scripts', '--no-audit', '--no-fund'];
    const result = process.platform === 'win32'
      ? spawnSync(join(process.env.SystemRoot, 'System32/cmd.exe'), ['/d', '/s', '/c', 'npm ' + args.join(' ')], { cwd: root, encoding: 'utf8', windowsHide: true, timeout: 15000 })
      : spawnSync('npm', args, { cwd: root, encoding: 'utf8', timeout: 15000 });
    assert.equal(result.status, 0, command + ' could not install the SDK workspaces: ' + result.stderr);
    for (const { directory, manifest: { name } } of workspaces) {
      assert.equal(realpathSync(join(root, 'node_modules', name)), realpathSync(join(root, 'packages', directory)));
    }
    const lock = readJson(join(root, 'package-lock.json'));
    assert.deepEqual(Object.keys(lock.packages).filter(path => path.startsWith('node_modules/')).sort(),
      [...names].map(name => 'node_modules/' + name).sort());
  }
});
