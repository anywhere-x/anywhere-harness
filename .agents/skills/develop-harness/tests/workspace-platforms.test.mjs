import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { dirname, join, resolve, relative, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  PLATFORMS, UNPUBLISHED_PLATFORMS, auditPlatformEntries, checkLockfilePlatforms, describeFailures, entryPlatforms, entryProblem,
  materialize, tarballUrl, trackedPaths, unpublishedPlatforms, isReleaseBranch,
} from '../../../../scripts/lockfile-platforms.mjs';

const repo = resolve(dirname(fileURLToPath(import.meta.url)), '../../../..');
const readJson = file => JSON.parse(readFileSync(file, 'utf8'));
// Provided by the npm lifecycle (`npm test`). A missing npm is a failure, never a skip.
const npmCli = () => {
  assert.ok(process.env.npm_execpath, 'run through npm so npm_execpath points at the npm CLI');
  return process.env.npm_execpath;
};
const PLATFORM_PACKAGE = /^@anywhere-x\/(?:engine|device)-([a-z0-9]+)-([a-z0-9]+)$/;
const hostPlatform = `${process.platform}-${process.arch}`;

/* The tree the real-install tests install from. On main and develop it is this checkout. On a release
 * branch every platform entry resolves to nothing, because that release has not been published yet, and
 * then there is no package to install, to corrupt or to malformed: the sample is the last published tree
 * instead, read from git as one consistent whole (its manifests and its lockfile together, which `npm ci`
 * insists on). Which commit that is cannot be assumed: main is published state once a release is out, and
 * is not while a release has been merged but has not reached the registry, as happened to v0.3.0. So the
 * history of main is walked back from this checkout's own base to the first commit whose lockfile holds an
 * installable entry for a platform package. What those tests prove about npm and the registry does not
 * depend on which release's packages prove it, so nothing is skipped on a release branch; only the bytes
 * come from elsewhere. */
let sample;
function sampleTree() {
  if (sample) return sample;
  const own = readJson(join(repo, 'package-lock.json'));
  if (publishedPlatformPackages(own).length) return (sample = repo);
  const walk = spawnSync('git', ['rev-list', '--first-parent', 'HEAD'], { cwd: repo, encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 });
  assert.equal(walk.status, 0, `the history could not be read (git exited ${walk.status}): ${walk.stderr}`);
  let published;
  for (const commit of walk.stdout.trim().split('\n').slice(0, 200)) {
    const shown = spawnSync('git', ['show', `${commit}:package-lock.json`], { cwd: repo, maxBuffer: 64 * 1024 * 1024 });
    if (shown.status !== 0) continue;
    if (publishedPlatformPackages(JSON.parse(shown.stdout)).length) { published = commit; break; }
  }
  assert.ok(published, 'no commit in the last 200 first-parent commits holds an installable platform package, so there is no published tree to sample');
  sample = mkdtempSync(join(tmpdir(), 'anywhere-lockfile-sample-'));
  const exported = spawnSync('git', ['archive', published], { cwd: repo, maxBuffer: 256 * 1024 * 1024 });
  assert.equal(exported.status, 0, `${published} could not be exported (git exited ${exported.status}): ${exported.stderr?.toString()}`);
  const unpacked = spawnSync('tar', ['-x', '-C', sample], { input: exported.stdout, maxBuffer: 64 * 1024 * 1024 });
  assert.equal(unpacked.status, 0, `${published} could not be unpacked (tar exited ${unpacked.status}): ${unpacked.stderr?.toString()}`);
  return sample;
}

/* Every platform package the lock holds an installable entry for. */
function publishedPlatformPackages(lock) {
  return Object.keys(lock.packages).filter(path => path.startsWith('node_modules/') && PLATFORM_PACKAGE.test(path.slice('node_modules/'.length)))
    .filter(path => !entryProblem(lock.packages[path], path.slice('node_modules/'.length)))
    .map(path => path.slice('node_modules/'.length)).sort();
}
const platformOf = name => name.replace('@anywhere-x/', '').replace(/^(?:engine|device)-/, '');

/* Run the npm CLI in `cwd`, with the lifecycle's variable settings removed so that a test's own
 * `--offline` cannot limit what an install may fetch. The registry does time out (measured from
 * here: 5 of 12 requests), so an install retries a timed-out fetch before it is called a failure. */
const RETRIES = ['--fetch-retries=5', '--fetch-retry-mintimeout=2000', '--fetch-retry-maxtimeout=60000'];
function npmIn(cwd, args, { cache, timeout = 240_000 } = {}) {
  const env = { ...process.env, NODE_OPTIONS: '' };
  delete env.NODE_TEST_CONTEXT; delete env.npm_config_offline; delete env.npm_config_prefer_offline;
  if (cache) env.npm_config_cache = cache; else delete env.npm_config_cache;
  return spawnSync(process.execPath, [npmCli(), ...args, ...RETRIES], { cwd, env, encoding: 'utf8', timeout });
}
const planArgs = (os, cpu) => ['ci', '--dry-run', '--ignore-scripts', '--no-audit', '--no-fund', '--offline', '--loglevel=error', `--os=${os}`, `--cpu=${cpu}`];
const installArgs = (os, cpu) => ['ci', '--ignore-scripts', '--no-audit', '--no-fund', '--loglevel=warn', `--os=${os}`, `--cpu=${cpu}`];
const installedVersion = (root, name) => { try { return JSON.parse(readFileSync(join(root, 'node_modules', name, 'package.json'), 'utf8')).version; } catch { return undefined; } };

const workspaceDirectories = () => spawnSync('git', ['ls-files', 'packages/*/package.json'], { cwd: repo, encoding: 'utf8' })
  .stdout.trim().split('\n').map(file => dirname(file)).sort();

test('the committed lockfile installs the engine and device of every published platform, and plans on every declared one', { timeout: 120_000 }, async () => {
  const lock = readJson(join(repo, 'package-lock.json'));
  // Every workspace is recorded in the lock, and everything a workspace declares as an optional
  // dependency is an entry package or one platform package of it.
  const directories = workspaceDirectories();
  assert.deepEqual(Object.keys(lock.packages).filter(path => /^packages\/[^/]+$/.test(path)).sort(), directories);
  for (const directory of directories) {
    for (const name of Object.keys(readJson(join(repo, directory, 'package.json')).optionalDependencies ?? {})) {
      assert.match(name, /^@anywhere-x\/(?:engine|device)(?:-[a-z0-9]+-[a-z0-9]+)?$/, `${directory} declares ${name}, which is neither an entry package nor a platform package`);
    }
  }
  // Nothing that is published may be unresolvable. That is what makes the install of a670efa
  // leave the engine out on every platform that has one.
    // The same fact the gate reads (CONTRIBUTING.md, "Branches and releases"): a release branch is the
    // one place an entry the workspace declares at its own version may resolve to nothing, because that
    // release has not put it on the registry yet. Anywhere else it is a version bumped by mistake, and
    // it blocks here as it blocks the gate.
    const release = isReleaseBranch(repo);
    const audit = auditPlatformEntries(lock, { release });
    assert.deepEqual(audit.blocking, [], `platform packages the registry serves cannot be installed:\n${describeFailures({ audit, platforms: [] }).join('\n')}`);
    if (release) {
      // Pending is not a way to hide an entry: on a release branch exactly the declared platforms are pending,
      // each declared at the version the entry packages themselves carry, and nothing else is. The set is read
      // from the entry packages' manifests, the authority for the lockfile, and not written out here: this
      // list named four platforms while six were declared, because win32-arm64 reached the manifests and
      // not the hand count.
      const declaredPlatforms = [...entryPlatforms(readJson(join(repo, 'packages/engine/package.json')), readJson(join(repo, 'packages/device/package.json')))]
        .map(([os, cpu]) => `${os}-${cpu}`).sort();
      assert.ok(declaredPlatforms.length >= 2, 'the entry packages declare platform packages');
      assert.deepEqual([...new Set(audit.pending.map(({ package: name }) => platformOf(name)))].sort(), declaredPlatforms);
      const declared = readJson(join(repo, 'packages/engine/package.json')).version;
      assert.ok(audit.pending.every(({ version }) => version === declared), `every pending entry is declared at ${declared}`);
      assert.deepEqual(audit.pending.map(({ package: name }) => name).sort(), auditPlatformEntries(lock).blocking.map(({ package: name }) => name).sort(),
        'off the release branch every pending entry would block: the two readings differ in nothing but the branch');
    } else {
      assert.deepEqual(audit.pending, [], 'off a release branch nothing is pending');
    }
  assert.deepEqual(audit.blocking, [], `platform packages the registry serves cannot be installed:\n${describeFailures({ audit, platforms: [] }).join('\n')}`);
  // What is left is exactly the platforms with no package on the registry, named and not hidden.
  assert.deepEqual([...new Set(unpublishedPlatforms({ audit }))].sort(), [...UNPUBLISHED_PLATFORMS].sort());
  const result = await checkLockfilePlatforms(repo, { npm: npmCli() });
  assert.equal(result.ok, true, describeFailures(result).join('\n'));
  assert.deepEqual(result.platforms.map(({ os, cpu }) => `${os}-${cpu}`), PLATFORMS.map(([os, cpu]) => `${os}-${cpu}`));
  for (const platform of result.platforms) assert.equal(platform.status, 0, `${platform.os}-${platform.cpu}: ${platform.output}`);
});

test('reading the lockfile involves no npm, so a fresh clone and a machine that has installed before read it alike', () => {
  const lock = readJson(join(sampleTree(), 'package-lock.json'));
  assert.deepEqual(auditPlatformEntries(JSON.parse(JSON.stringify(lock))), auditPlatformEntries(lock));
  // Every registry entry of the lock says where it comes from and what its bytes must hash to.
  const unverifiable = Object.entries(lock.packages)
    .filter(([path, entry]) => path.startsWith('node_modules/') && !entry.link && (!entry.resolved || !entry.integrity))
    .map(([path]) => path);
  assert.deepEqual(unverifiable, [], 'registry entries without resolved or integrity');
});

test('the running platform: a real install puts its engine and device on disk at the locked version', { timeout: 120_000 }, () => {
  // A plan fetches nothing, so it has no bytes to hash; only an install can tell a wrong integrity
  // from a right one. The running platform is this checkout's own install, so it is checked here.
  const lock = readJson(join(sampleTree(), 'package-lock.json'));
  const [os, cpu] = hostPlatform.split('-');
  const tree = materialize(sampleTree(), { manifestsOnly: true });
  try {
    const install = npmIn(tree, installArgs(os, cpu));
    assert.equal(install.status, 0, `npm ci exited ${install.status}: ${install.stderr}`);
    assert.doesNotMatch(install.stdout + install.stderr, /seems to be corrupted/u, 'npm reported a corrupted tarball');
    const expected = publishedPlatformPackages(lock).filter(name => platformOf(name) === hostPlatform);
    assert.ok(expected.length >= 2, `no engine and device published for ${hostPlatform}`);
    for (const name of expected) {
      assert.equal(installedVersion(tree, name), lock.packages[`node_modules/${name}`].version, `${name} is not on disk at its locked version`);
      const directory = join(tree, 'node_modules', name);
      const manifest = readJson(join(directory, 'manifest.json'));
      const executable = manifest.engine ?? manifest.device;
      assert.ok(existsSync(join(directory, executable.path)), `${name} carries no ${executable.path}`);
    }
    for (const name of publishedPlatformPackages(lock).filter(name => platformOf(name) !== hostPlatform)) {
      assert.equal(installedVersion(tree, name), undefined, `${name} belongs to another platform`);
    }
  } finally {
    rmSync(tree, { recursive: true, force: true });
  }
});

test('a real install puts the engine and device of every published platform on disk at the locked version', { timeout: 300_000 }, () => {
  // The other published platforms, each installed with its own os and cpu. This is the tier that
  // pays for the downloads; the running platform is installed by the case above.
    const lock = readJson(join(sampleTree(), 'package-lock.json'));
  const platforms = [...new Set(publishedPlatformPackages(lock).map(platformOf))].filter(platform => platform !== hostPlatform);
  for (const platform of platforms) {
    const [os, cpu] = platform.split('-');
    const tree = materialize(sampleTree(), { manifestsOnly: true });
    try {
      const install = npmIn(tree, installArgs(os, cpu));
      assert.equal(install.status, 0, `${platform}: npm ci exited ${install.status}: ${install.stderr}`);
      assert.doesNotMatch(install.stdout + install.stderr, /seems to be corrupted/u, `${platform}: npm reported a corrupted tarball`);
      for (const name of publishedPlatformPackages(lock).filter(item => platformOf(item) === platform)) {
        assert.equal(installedVersion(tree, name), lock.packages[`node_modules/${name}`].version, `${platform}: ${name} is not on disk at its locked version`);
        const directory = join(tree, 'node_modules', name);
        const manifest = readJson(join(directory, 'manifest.json'));
        const executable = manifest.engine ?? manifest.device;
        assert.ok(existsSync(join(directory, executable.path)), `${platform}: ${name} carries no ${executable.path}`);
      }
      for (const name of publishedPlatformPackages(lock).filter(item => platformOf(item) !== platform)) {
        assert.equal(installedVersion(tree, name), undefined, `${platform}: ${name} belongs to another platform`);
      }
    } finally {
      rmSync(tree, { recursive: true, force: true });
    }
  }
});

test('a wrong integrity hash cannot pass: the package is absent after a real install that exited 0', { timeout: 120_000 }, () => {
    const lock = readJson(join(sampleTree(), 'package-lock.json'));
  const host = publishedPlatformPackages(lock).find(name => name.endsWith(`-${hostPlatform}`));
  assert.ok(host, `no platform package for ${hostPlatform} to corrupt`);
  const tree = materialize(sampleTree(), { manifestsOnly: true });
  try {
    const corrupted = JSON.parse(readFileSync(join(tree, 'package-lock.json'), 'utf8'));
    const entry = corrupted.packages[`node_modules/${host}`];
    const body = entry.integrity.slice('sha512-'.length).split('');
    [body[0], body[9]] = [body[9], body[0]];
    entry.integrity = `sha512-${body.join('')}`;
    assert.notEqual(entry.integrity, lock.packages[`node_modules/${host}`].integrity);
    writeFileSync(join(tree, 'package-lock.json'), `${JSON.stringify(corrupted, null, 2)}\n`);
    // Reading the lockfile cannot see it: the hash is still a 64-byte digest, only a different one.
    assert.equal(entryProblem(entry, host), null);
    // A plan cannot either: it fetches nothing to hash.
    const [os, cpu] = hostPlatform.split('-');
    assert.equal(npmIn(tree, planArgs(os, cpu), { timeout: 60_000 }).status, 0, 'a dry run accepts a lock whose hash is merely wrong');
    // The install sees it, and does not fail: it warns and leaves the package out.
    const install = npmIn(tree, ['ci', '--ignore-scripts', '--no-audit', '--no-fund', '--loglevel=warn']);
    assert.equal(install.status, 0, 'npm exits 0 for a corrupted tarball: the exit status is not the evidence');
    assert.match(install.stdout + install.stderr, /seems to be corrupted/u);
    assert.equal(installedVersion(tree, host), undefined, 'the package with the wrong hash must not be on disk');
  } finally {
    rmSync(tree, { recursive: true, force: true });
  }
});

/* Each way an entry can name something other than the package it claims. Reading the lockfile
 * refuses every one of them, and for a published platform that blocks. `npm ci` would install from
 * several of these without a word: the exit status is 0, nothing is logged, and what lands on disk
 * is whatever the URL names — or nothing. */
const MALFORMED = [
  // [what is wrong with the entry, how to write it, the rule it breaks]
  ['resolved names another package',
    lock => ({ resolved: tarballUrl('@anywhere-x/engine-linux-x64', lock.version) }), /^resolved names another package: /u],
  ['resolved is not on the public registry',
    lock => ({ resolved: tarballUrl('@anywhere-x/engine-darwin-arm64', lock.version).replace('https://registry.npmjs.org/', 'https://evil.example.invalid/') }), /^resolved is not on the public registry: /u],
  ['resolved is not https',
    lock => ({ resolved: tarballUrl('@anywhere-x/engine-darwin-arm64', lock.version).replace('https://', 'http://') }), /^resolved is not https: /u],
  ['resolved names another version',
    () => ({ resolved: tarballUrl('@anywhere-x/engine-darwin-arm64', '9.9.9') }), /^resolved names another version: /u],
  ['integrity is truncated',
    () => ({ integrity: 'sha512-AAAA' }), /^integrity is not a 64-byte sha512 digest \(/u],
  ['integrity is a 32-byte digest',
    () => ({ integrity: `sha512-${Buffer.alloc(32, 1).toString('base64')}` }), /^integrity is not a 64-byte sha512 digest \(/u],
  ['integrity is not base64',
    () => ({ integrity: 'sha512-not*base64!!' }), /^integrity is not a 64-byte sha512 digest \(/u],
  ['integrity is a 65-byte digest',
    () => ({ integrity: `sha512-${Buffer.alloc(65, 1).toString('base64')}` }), /^integrity is not a 64-byte sha512 digest \(/u],
  ['integrity is not sha512',
    lock => ({ integrity: lock.integrity.replace('sha512-', 'sha384-') }), /^integrity is not sha512 \(sha384\)/u],
  // The entry's name says which platform it is for; npm installs it only where `os` and `cpu`
  // both match. An entry that names darwin-arm64 and declares another platform — or declares
  // none — is skipped there without a word and with exit 0: the engine is simply not installed.
  ['cpu names another architecture',
    () => ({ cpu: ['x64'] }), /^cpu is \[x64\], expected \["arm64"\]$/u],
  ['os names another system',
    () => ({ os: ['linux'] }), /^os is \[linux\], expected \["darwin"\]$/u],
  ['cpu is missing',
    () => ({ cpu: undefined }), /^no cpu \(expected \["arm64"\]\)$/u],
  ['os is missing',
    () => ({ os: undefined }), /^no os \(expected \["darwin"\]\)$/u],
];

test('an entry whose resolved or integrity does not describe its own tarball blocks', () => {
    const lock = readJson(join(sampleTree(), 'package-lock.json'));
  const key = 'node_modules/@anywhere-x/engine-darwin-arm64';
  const good = lock.packages[key];
  assert.ok(good?.version, 'the lockfile holds no engine-darwin-arm64 to malformed');
  for (const [label, corrupt, rule] of MALFORMED) {
    // A field set to `undefined` is removed: a lockfile read from disk never holds a key whose
    // value is undefined, so "the field is missing" is the only shape that stands for it.
    const entry = Object.fromEntries(Object.entries({ ...good, ...corrupt(good) }).filter(([, value]) => value !== undefined));
    const problem = entryProblem(entry, '@anywhere-x/engine-darwin-arm64');
    assert.ok(problem, `${label}: passed`);
    assert.match(problem, rule, `${label}: the rule it breaks is not the one named`);
    // A wrong `resolved` says what the right one is, so the lockfile can be repaired from the message.
    if (/^resolved /u.test(problem)) assert.ok(problem.endsWith(`(expected ${tarballUrl('@anywhere-x/engine-darwin-arm64', entry.version)})`), `${label}: the expected URL is not named`);
    // In the lockfile as the repository holds it, with this one entry replaced.
    const audit = auditPlatformEntries({ packages: { ...lock.packages, [key]: entry } });
    assert.deepEqual(audit.blocking.map(({ where }) => where), [key], `${label}: not blocked`);
    // `host` says whether the broken entry is the platform this host installs on: darwin-arm64 only there.
    assert.equal(audit.blocking[0].host, hostPlatform === 'darwin-arm64', `${label}: the running platform is where this checkout installs`);
  }
  // The entry as committed is none of these.
  assert.equal(entryProblem(good, '@anywhere-x/engine-darwin-arm64'), null);
  assert.deepEqual(auditPlatformEntries(lock).blocking, []);
});

test('a platform that is published cannot be recorded as unresolvable, on the running platform or any other', () => {
  // The committed lockfile of a670efa recorded all twelve platform entries as `{"optional": true}`.
  // Every one of them is a published platform now (win32 joined the rest when 0.3.1 was published),
  // so each is a broken lockfile, not only the running one: twelve blocking, none left apart.
  const lock = readJson(join(repo, '.agents/skills/develop-harness/tests/fixtures/package-lock.a670efa.broken.json'));
  const audit = auditPlatformEntries(lock);
  assert.deepEqual(audit.blocking.map(({ package: name }) => name).sort(), [
    '@anywhere-x/device-darwin-arm64', '@anywhere-x/device-darwin-x64', '@anywhere-x/device-linux-arm64', '@anywhere-x/device-linux-x64',
    '@anywhere-x/device-win32-arm64', '@anywhere-x/device-win32-x64',
    '@anywhere-x/engine-darwin-arm64', '@anywhere-x/engine-darwin-x64', '@anywhere-x/engine-linux-arm64', '@anywhere-x/engine-linux-x64',
    '@anywhere-x/engine-win32-arm64', '@anywhere-x/engine-win32-x64',
  ]);
  assert.deepEqual([...new Set(audit.blocking.map(({ package: name }) => platformOf(name)))].sort(),
    ['darwin-arm64', 'darwin-x64', 'linux-arm64', 'linux-x64', 'win32-arm64', 'win32-x64']);
  assert.ok(audit.blocking.every(({ state }) => /no version/u.test(state)));
  // No platform is unpublished any more: the list is empty and nothing is set apart as "not published".
  assert.deepEqual([...UNPUBLISHED_PLATFORMS], []);
  assert.deepEqual(audit.unpublished, []);
  assert.match(describeFailures({ audit, platforms: [] }).slice(0, 8).join('\n'), /is published, so this entry must be installable/u);
});

test('the lockfile of a670efa is refused on a warm cache and on a cold one alike', { timeout: 120_000 }, async () => {
  const fixtures = '.agents/skills/develop-harness/tests/fixtures';
  const broken = `${fixtures}/package-lock.a670efa.broken.json`;
  const manifest = `${fixtures}/package.a670efa.json`;
  // Every manifest of the same commit, so that the tree is the one that lockfile belonged to. The
  // tree is built from the manifests git tracks today, and a dependency version raised since
  // a670efa makes today's subpackage manifest disagree with that lockfile: on a cold cache npm then
  // has to ask the registry, and `--offline` refuses with ENOTCACHED for a reason that has nothing
  // to do with the lockfile's shape. The subpackage manifests are restored from the commit too.
  // `trackedPaths` yields absolute paths, so each is made relative before it is matched, in the
  // `/` spelling git lists it with. The copies end in `.txt`: under their real name `materialize`
  // would copy them into the tree as well.
  const subpackageManifests = trackedPaths(repo)
    .map(path => relative(repo, path).split(sep).join('/'))
    .filter(path => /^packages\/[^/]+\/package\.json$/u.test(path));
  assert.notEqual(subpackageManifests.length, 0, 'the subpackage manifests were not found, so the tree would not be the one of a670efa');
  const commitManifests = join(fixtures, 'a670efa');
  const coldCache = mkdtempSync(join(tmpdir(), 'workspace-platforms-cache-'));
  try {
    for (const [label, cache] of [['warm', undefined], ['cold', coldCache]]) {
      const tree = materialize(repo, { manifestsOnly: true });
      try {
        writeFileSync(join(tree, 'package.json'), readFileSync(join(repo, manifest)));
        writeFileSync(join(tree, 'package-lock.json'), readFileSync(join(repo, broken)));
        for (const path of subpackageManifests) writeFileSync(join(tree, path), readFileSync(join(repo, commitManifests, `${path}.txt`)));
        // npm alone gives two answers for one lockfile, and which one depends on the machine: a warm
        // cache that already holds this release's platform packages plans it too, a cold one — a fresh
        // clone — does not. The answer is read here, never assumed.
        const [os, cpu] = hostPlatform.split('-');
        const plan = npmIn(tree, planArgs(os, cpu), { cache, timeout: 60_000 });
        const planned = plan.status === 0;
        // The check gives one answer either way: the lockfile is refused, and it reads npm's own for the plan.
        const env = { ...process.env };
        if (cache) env.npm_config_cache = cache; else delete env.npm_config_cache;
        const result = await checkLockfilePlatforms(tree, { npm: npmCli(), env });
        assert.equal(result.ok, false, `${label} cache: a broken lockfile passed`);
        assert.equal(result.planned, planned, `${label} cache: npm ${planned ? 'accepts' : 'refuses'} the plan, and the check reads that`);
        // All twelve: every platform has a package on the registry now, win32 included since 0.3.1.
        assert.equal(result.audit.blocking.length, 12, label);
      } finally {
        rmSync(tree, { recursive: true, force: true });
      }
    }
  } finally {
    rmSync(coldCache, { recursive: true, force: true });
  }
});

test('the checked tree holds only what git tracks, never node_modules or an untracked file', () => {
  const root = mkdtempSync(join(tmpdir(), 'workspace-platforms-tracked-'));
  try {
    const put = file => {
      mkdirSync(dirname(join(root, file)), { recursive: true });
      writeFileSync(join(root, file), 'x\n');
    };
    for (const file of ['package.json', 'package-lock.json', 'packages/engine/package.json', 'README.md', 'node_modules/ajv/index.js', 'scratch.txt']) put(file);
    const git = (...args) => spawnSync('git', args, { cwd: root, encoding: 'utf8' });
    git('init', '-q');
    writeFileSync(join(root, '.gitignore'), 'node_modules/\n');
    git('add', 'package.json', 'package-lock.json', 'packages/engine/package.json', 'README.md', '.gitignore');
    git('-c', 'user.email=fixture@example.invalid', '-c', 'user.name=fixture', 'commit', '-q', '-m', 'fixture');
    const names = (base, paths) => paths.map(path => path.slice(base.length + 1).replaceAll('\\', '/')).sort();
    // `scratch.txt` is untracked but not ignored, so git lists it: the check must see exactly what
    // a fresh `git clone` of this state would hold plus the edits already on disk.
    assert.deepEqual(names(join(root), trackedPaths(root)),
      ['.gitignore', 'README.md', 'package-lock.json', 'package.json', 'packages/engine/package.json', 'scratch.txt']);
    const copy = materialize(root);
    try {
      assert.deepEqual(names(copy, trackedPaths(copy)), names(join(root), trackedPaths(root)));
      assert.equal(existsSync(join(copy, 'node_modules')), false, 'the copy carries dependencies that are not in the repository');
    } finally {
      rmSync(copy, { recursive: true, force: true });
    }
    // An uncommitted edit to a tracked file is what gets checked, so a gate can refuse a bad
    // lockfile before it is committed.
    writeFileSync(join(root, 'package-lock.json'), '{"name":"edited"}\n');
    const edited = materialize(root);
    try {
      assert.equal(readFileSync(join(edited, 'package-lock.json'), 'utf8'), '{"name":"edited"}\n');
    } finally {
      rmSync(edited, { recursive: true, force: true });
    }
    // An install reads only the manifests, and a manifests-only copy holds exactly them.
    const minimal = materialize(root, { manifestsOnly: true });
    try {
      assert.deepEqual(names(minimal, trackedPaths(minimal)), ['package-lock.json', 'package.json', 'packages/engine/package.json']);
    } finally {
      rmSync(minimal, { recursive: true, force: true });
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('a tree with no lockfile, or one that cannot be read, is refused rather than reported as installable', async () => {
  const root = mkdtempSync(join(tmpdir(), 'workspace-platforms-nolock-'));
  try {
    writeFileSync(join(root, 'package.json'), '{"name":"fixture","private":true}\n');
    const missing = await checkLockfilePlatforms(root, { npm: npmCli() });
    assert.equal(missing.ok, false);
    assert.equal(missing.platforms.length, 0);
    assert.deepEqual(describeFailures(missing), ['package-lock.json is missing']);
    writeFileSync(join(root, 'package-lock.json'), '{"packages": {"a": ');
    const unreadable = await checkLockfilePlatforms(root, { npm: npmCli() });
    assert.equal(unreadable.ok, false);
    assert.match(describeFailures(unreadable)[0], /^package-lock\.json cannot be read: /u);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
