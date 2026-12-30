import assert from 'node:assert/strict';
import test from 'node:test';
import { spawnSync } from 'node:child_process';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';
import { browserEnvironment, inspectBrowser, prepareBrowser } from '../scripts/browser-env.mjs';

function fixture(t, installed = '1.56.1') {
  const root = mkdtempSync(join(tmpdir(), 'harness-browser-env-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const old = process.env.PLAYWRIGHT_BROWSERS_PATH;
  t.after(() => { if (old === undefined) delete process.env.PLAYWRIGHT_BROWSERS_PATH; else process.env.PLAYWRIGHT_BROWSERS_PATH = old; });
  writeFileSync(join(root, 'package.json'), JSON.stringify({ devDependencies: { playwright: '1.56.1' } }));
  const module = join(root, 'node_modules/playwright');
  const executable = join(root, '.harness/playwright-browsers/chromium-expected/chrome');
  if (installed) {
    mkdirSync(module, { recursive: true });
    writeFileSync(join(module, 'package.json'), JSON.stringify({ version: installed, main: 'index.js' }));
    writeFileSync(join(module, 'index.js'), `module.exports={chromium:{executablePath:()=>${JSON.stringify(executable)}}};`);
    mkdirSync(join(root, 'node_modules/playwright-core'), { recursive: true });
    writeFileSync(join(root, 'node_modules/playwright-core/package.json'), JSON.stringify({ version: installed }));
  }
  const markPrepared = () => {
    mkdirSync(join(root, '.harness'), { recursive: true });
    // The receipt names the executable relative to the cache in the host's own spelling.
    writeFileSync(join(root, '.harness/playwright-prepared.json'), JSON.stringify({ version: '1.56.1', core: '1.56.1',
      browser: 'chromium', executable: relative(join(root, '.harness/playwright-browsers'), executable) }), { mode: 0o600 });
  };
  const writeExecutable = path => {
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, '#!/bin/sh\nexit 0\n', { mode: 0o700 });
    chmodSync(path, 0o700);
  };
  // The script as a path for node to run: `fileURLToPath`, not `.pathname`, which keeps a space as `%20`
  // and, on Windows, carries a leading `/C:`.
  const invoke = mode => spawnSync(process.execPath, [fileURLToPath(new URL('../scripts/browser-env.mjs', import.meta.url)), mode, '--root', root], {
    cwd: root, encoding: 'utf8', timeout: 10000,
  });
  return { root, module, executable, writeExecutable, markPrepared, invoke };
}

test('missing root Playwright fails the browser environment check', t => {
  const f = fixture(t, null);
  assert.throws(() => inspectBrowser(f.root), error => error.code === 'PLAYWRIGHT_PACKAGE_MISSING');
  const result = f.invoke('--check');
  assert.equal(result.status, 1);
  assert.equal(JSON.parse(result.stdout).code, 'PLAYWRIGHT_PACKAGE_MISSING');
  assert.equal(existsSync(join(f.root, '.harness')), false, 'readiness checks never install');
});

test('retired engine integration requests report the missing test entry', t => {
  const f = fixture(t);
  f.writeExecutable(f.executable);
  f.markPrepared();
  const result = f.invoke('--run-admin');
  assert.equal(result.status, 2);
  assert.match(result.stderr, /no test entry on this branch/);
});

test('historical 1.65 package/cache cannot satisfy declared 1.56.1 readiness', t => {
  const wrong = fixture(t, '1.65.0');
  wrong.writeExecutable(wrong.executable);
  assert.throws(() => inspectBrowser(wrong.root), error => error.code === 'PLAYWRIGHT_VERSION_MISMATCH');
  const oldCache = fixture(t);
  oldCache.writeExecutable(join(oldCache.root, '.harness/playwright-browsers/chromium-1.65/chrome'));
  assert.throws(() => inspectBrowser(oldCache.root), error => error.code === 'CHROMIUM_MISSING');
  const wrongCore = fixture(t);
  writeFileSync(join(wrongCore.root, 'node_modules/playwright-core/package.json'), JSON.stringify({ version: '1.65.0' }));
  assert.throws(() => inspectBrowser(wrongCore.root), error => error.code === 'PLAYWRIGHT_CORE_VERSION_MISMATCH');
});

test('check uses only the exact root module and dedicated cache, never ambient overrides', t => {
  const f = fixture(t);
  f.writeExecutable(f.executable);
  f.markPrepared();
  const ready = inspectBrowser(f.root);
  assert.equal(ready.version, '1.56.1');
  const env = browserEnvironment(f.root, { ANYWHERE_TEST_PLAYWRIGHT_MODULE: '/unrelated/module', PLAYWRIGHT_BROWSERS_PATH: '/unrelated/cache', PWDEBUG: '1' });
  assert.equal(env.ANYWHERE_TEST_PLAYWRIGHT_MODULE, f.module);
  assert.equal(env.PLAYWRIGHT_BROWSERS_PATH, join(f.root, '.harness/playwright-browsers'));
  assert.equal('PWDEBUG' in env, false);
  assert.equal(f.invoke('--check').status, 0);
});

test('cache links and external executables are rejected without touching the destination', t => {
  const f = fixture(t);
  const outside = join(f.root, 'outside-profile');
  mkdirSync(outside);
  writeFileSync(join(outside, 'preserve'), 'untouched');
  // A directory link without a privilege: a Windows host without Developer Mode
  // refuses a symlink with EPERM, which would fail this case for a reason of
  // its own; a junction needs none and is rejected the same way.
  symlinkSync(outside, join(f.root, '.harness'), process.platform === 'win32' ? 'junction' : 'dir');
  assert.throws(() => prepareBrowser(f.root), error => error.code === 'BROWSER_CACHE_LINK_REJECTED');
  assert.deepEqual(readdirSync(outside), ['preserve']);
  const other = fixture(t);
  mkdirSync(join(other.root, '.harness/playwright-browsers'), { recursive: true });
  const external = join(other.root, 'external/chrome'); other.writeExecutable(external);
  writeFileSync(join(other.module, 'index.js'), `module.exports={chromium:{executablePath:()=>${JSON.stringify(external)}}};`);
  assert.throws(() => inspectBrowser(other.root), error => error.code === 'CHROMIUM_OUTSIDE_DECLARED_CACHE');
});

test('explicit prepare installs once in private cache; subsequent checks/prepares do not download', t => {
  const f = fixture(t);
  const count = join(f.root, 'installer-count');
  writeFileSync(join(f.module, 'cli.js'), `const fs=require('node:fs');const path=require('node:path');
    if(process.argv.slice(2).join(' ')!=='install chromium')process.exit(7);
    fs.mkdirSync(path.dirname(${JSON.stringify(f.executable)}),{recursive:true});
    fs.writeFileSync(${JSON.stringify(f.executable)},'#!/bin/sh\\nexit 0\\n',{mode:0o700});
    fs.appendFileSync(${JSON.stringify(count)},'installed\\n');`);
  assert.equal(prepareBrowser(f.root).installed, true);
  assert.equal(prepareBrowser(f.root).installed, false);
  assert.equal(f.invoke('--check').status, 0);
  assert.deepEqual(readFileSync(count, 'utf8').split('\n').filter(Boolean), ['installed']);
});

test('partial files are not a completed environment and active locks cannot be bypassed', t => {
  const f = fixture(t);
  f.writeExecutable(f.executable);
  assert.throws(() => inspectBrowser(f.root), error => error.code === 'CHROMIUM_PREPARATION_REQUIRED');
  mkdirSync(join(f.root, '.harness/playwright-browsers/__dirlock'));
  assert.throws(() => inspectBrowser(f.root), error => error.code === 'BROWSER_PREPARATION_IN_PROGRESS');
  assert.throws(() => prepareBrowser(f.root), error => error.code === 'BROWSER_PREPARATION_IN_PROGRESS');
  rmSync(join(f.root, '.harness/playwright-browsers/__dirlock'), { recursive: true });
  f.markPrepared();
  mkdirSync(join(f.root, '.harness/playwright-prepare.lock'));
  assert.throws(() => prepareBrowser(f.root), error => error.code === 'BROWSER_PREPARATION_IN_PROGRESS');
});

test('failed preparation keeps no success receipt and only reports safe exit diagnostics', t => {
  const f = fixture(t);
  const secret = 'synthetic-installer-private-value';
  writeFileSync(join(f.module, 'cli.js'), `process.stderr.write(${JSON.stringify(secret)});process.exit(19);`);
  const result = f.invoke('--prepare');
  assert.equal(result.status, 1);
  const summary = JSON.parse(result.stdout);
  assert.equal(summary.code, 'CHROMIUM_PREPARATION_FAILED');
  assert.equal(summary.diagnostics.exitCode, 19);
  assert.equal(summary.diagnostics.errorCode, null);
  assert.equal((result.stdout + result.stderr).includes(secret), false);
  assert.equal(existsSync(join(f.root, '.harness/playwright-prepared.json')), false);
  assert.equal(existsSync(join(f.root, '.harness/playwright-prepare.lock')), false);
});

test('setup failures expose codes rather than raw dependency/fixture secret text', t => {
  const f = fixture(t);
  const secret = 'synthetic-private-control-value';
  writeFileSync(join(f.module, 'index.js'), `throw new Error(${JSON.stringify(secret)});`);
  const result = f.invoke('--check');
  assert.equal(result.status, 1);
  assert.equal(JSON.parse(result.stdout).code, 'PLAYWRIGHT_PACKAGE_INVALID');
  assert.equal((result.stdout + result.stderr).includes(secret), false);
});
