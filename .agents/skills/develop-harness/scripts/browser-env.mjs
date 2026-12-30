#!/usr/bin/env node
/* Explicit once-per-environment preparation. Cases only check/use the declared
 * root versions and private cache; they never download or use a user profile. */
import { createRequire } from 'node:module';
import { spawnSync } from 'node:child_process';
import { accessSync, chmodSync, constants, existsSync, lstatSync, mkdirSync, readFileSync, realpathSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

export class BrowserEnvironmentError extends Error {
  constructor(code, diagnostics = undefined) { super(code); this.code = code; this.diagnostics = diagnostics; }
}

export function browserEnvironment(root, ambient = process.env) {
  const env = { ...ambient,
    PLAYWRIGHT_BROWSERS_PATH: join(root, '.harness/playwright-browsers'),
    ANYWHERE_TEST_PLAYWRIGHT_MODULE: join(root, 'node_modules/playwright'),
  };
  for (const key of ['DEBUG', 'PWDEBUG', 'DEBUG_FILE', 'PLAYWRIGHT_DEBUG', 'PLAYWRIGHT_SKIP_BROWSER_GC']) delete env[key];
  return env;
}

const preparationLock = root => join(root, '.harness/playwright-prepare.lock');
const preparationReceipt = root => join(root, '.harness/playwright-prepared.json');
function cacheLayout(root) {
  const cache = join(root, '.harness/playwright-browsers');
  for (const path of [join(root, '.harness'), cache]) {
    if (existsSync(path) && lstatSync(path).isSymbolicLink()) throw new BrowserEnvironmentError('BROWSER_CACHE_LINK_REJECTED');
  }
  if (existsSync(join(cache, '__dirlock'))) throw new BrowserEnvironmentError('BROWSER_PREPARATION_IN_PROGRESS');
  return cache;
}

function cacheBoundary(root, executable) {
  const cache = cacheLayout(root);
  if (!existsSync(executable)) throw new BrowserEnvironmentError('CHROMIUM_MISSING');
  if (!statSync(executable).isFile()) throw new BrowserEnvironmentError('CHROMIUM_NOT_EXECUTABLE');
  try { accessSync(executable, constants.X_OK); }
  catch { throw new BrowserEnvironmentError('CHROMIUM_NOT_EXECUTABLE'); }
  if (!existsSync(cache)) throw new BrowserEnvironmentError('CHROMIUM_OUTSIDE_DECLARED_CACHE');
  const delta = relative(realpathSync(cache), realpathSync(executable));
  // `relative` spells the parent with the host's separator: `../` is not what it returns on Windows.
  if (!delta || delta === '..' || delta.startsWith(`..${sep}`) || isAbsolute(delta)) throw new BrowserEnvironmentError('CHROMIUM_OUTSIDE_DECLARED_CACHE');
}

function declaredPackage(root) {
  let declared;
  try { declared = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8')).devDependencies?.playwright; }
  catch { throw new BrowserEnvironmentError('PLAYWRIGHT_DECLARATION_MISSING'); }
  if (!/^\d+\.\d+\.\d+$/.test(declared || '')) throw new BrowserEnvironmentError('PLAYWRIGHT_VERSION_MUST_BE_PINNED');
  const moduleRoot = join(root, 'node_modules/playwright');
  let installed;
  try { installed = JSON.parse(readFileSync(join(moduleRoot, 'package.json'), 'utf8')).version; }
  catch { throw new BrowserEnvironmentError('PLAYWRIGHT_PACKAGE_MISSING'); }
  if (installed !== declared) throw new BrowserEnvironmentError('PLAYWRIGHT_VERSION_MISMATCH');
  let core;
  try {
    const corePath = createRequire(join(moduleRoot, 'package.json')).resolve('playwright-core/package.json');
    core = JSON.parse(readFileSync(corePath, 'utf8')).version;
  } catch { throw new BrowserEnvironmentError('PLAYWRIGHT_CORE_MISSING'); }
  if (core !== declared) throw new BrowserEnvironmentError('PLAYWRIGHT_CORE_VERSION_MISMATCH');
  return { moduleRoot, version: declared, core };
}

function installedBrowser(root) {
  const declared = declaredPackage(root);
  const env = browserEnvironment(root);
  process.env.PLAYWRIGHT_BROWSERS_PATH = env.PLAYWRIGHT_BROWSERS_PATH;
  let chromium;
  try { chromium = createRequire(join(root, 'package.json'))(declared.moduleRoot).chromium; }
  catch { throw new BrowserEnvironmentError('PLAYWRIGHT_PACKAGE_INVALID'); }
  if (!chromium || typeof chromium.executablePath !== 'function') throw new BrowserEnvironmentError('PLAYWRIGHT_PACKAGE_INVALID');
  const executable = chromium.executablePath();
  cacheBoundary(root, executable);
  return { version: declared.version, core: declared.core, cache: env.PLAYWRIGHT_BROWSERS_PATH, executable };
}

export function inspectBrowser(root) {
  root = resolve(root);
  cacheLayout(root);
  if (existsSync(preparationLock(root))) throw new BrowserEnvironmentError('BROWSER_PREPARATION_IN_PROGRESS');
  const ready = installedBrowser(root);
  let receipt;
  try { receipt = JSON.parse(readFileSync(preparationReceipt(root), 'utf8')); }
  catch { throw new BrowserEnvironmentError('CHROMIUM_PREPARATION_REQUIRED'); }
  if (receipt.version !== ready.version || receipt.core !== ready.core || receipt.browser !== 'chromium'
      || receipt.executable !== relative(ready.cache, ready.executable)) throw new BrowserEnvironmentError('CHROMIUM_PREPARATION_REQUIRED');
  return ready;
}

export function prepareBrowser(root) {
  root = resolve(root);
  const declared = declaredPackage(root);
  try { return { ...inspectBrowser(root), installed: false }; }
  catch (error) { if (!['CHROMIUM_MISSING', 'CHROMIUM_PREPARATION_REQUIRED'].includes(error.code)) throw error; }
  const env = browserEnvironment(root);
  const cache = cacheLayout(root);
  mkdirSync(cache, { recursive: true, mode: 0o700 }); chmodSync(cache, 0o700);
  const lock = preparationLock(root);
  try { mkdirSync(lock, { mode: 0o700 }); }
  catch (error) { if (error.code === 'EEXIST') throw new BrowserEnvironmentError('BROWSER_PREPARATION_IN_PROGRESS'); throw error; }
  try {
    cacheLayout(root); // recheck the installer lock after acquiring our own exclusive preparation slot
    const started = performance.now();
    const result = spawnSync(process.execPath, [join(declared.moduleRoot, 'cli.js'), 'install', 'chromium'], {
      cwd: root, env, encoding: 'utf8', timeout: 180000, maxBuffer: 2 * 1024 * 1024,
    });
    if (result.error || result.status !== 0) throw new BrowserEnvironmentError('CHROMIUM_PREPARATION_FAILED', {
      exitCode: result.status, signal: result.signal || null, errorCode: result.error?.code || null,
      elapsedMs: Math.round(performance.now() - started),
    });
    const ready = installedBrowser(root);
    const receipt = preparationReceipt(root), temporary = join(lock, 'receipt.json');
    writeFileSync(temporary, JSON.stringify({ version: ready.version, core: ready.core, browser: 'chromium',
      executable: relative(ready.cache, ready.executable) }), { mode: 0o600 });
    renameSync(temporary, receipt);
  } finally { rmSync(lock, { recursive: true }); } // only the slot created by this invocation
  return { ...inspectBrowser(root), installed: true };
}

export function main(args = process.argv.slice(2)) {
  if (args.includes('--run-admin') || args.includes('--run-admin-case')) {
    console.error('Admin browser integration requires a running engine and has no test entry on this branch.');
    return 2;
  }
  const at = args.indexOf('--root');
  const root = resolve(at < 0 ? process.cwd() : args[at + 1]);
  try {
    if (args.includes('--prepare')) {
      const ready = prepareBrowser(root);
      console.log(JSON.stringify({ ok: true, phase: 'prepared', version: ready.version, core: ready.core, installed: ready.installed }));
      return 0;
    }
    const ready = inspectBrowser(root);
    console.log(JSON.stringify({ ok: true, phase: 'prerequisites-present', version: ready.version, core: ready.core }));
    return 0;
  } catch (error) {
    const code = error instanceof BrowserEnvironmentError ? error.code : 'BROWSER_ENVIRONMENT_CHECK_FAILED';
    console.log(JSON.stringify({ ok: false, code,
      ...(error instanceof BrowserEnvironmentError && error.diagnostics ? { diagnostics: error.diagnostics } : {}),
      remedy: code === 'BROWSER_PREPARATION_IN_PROGRESS'
      ? 'A preparation lock exists; confirm completion with its owner. Do not remove an active lock or start another installer.'
      : 'Install locked root dependencies, then run npm run browser:prepare; cases never download browsers.' }));
    return 1;
  }
}

if (process.argv[1] && existsSync(process.argv[1]) && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) process.exitCode = main();
