// deviceExecutable() and verifyDeviceExecutable(): the Device executor of the current platform,
// resolved from `@anywhere-x/device-<os>-<cpu>` alone. The executable bytes only have to be opaque
// content here: these functions read the platform package's manifest, and the proof reads the file;
// scripts/pack-device-platform.mjs proves the binary's own header before a package exists.
import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { chmodSync, cpSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const source = fileURLToPath(new URL('../src/', import.meta.url));
const repository = fileURLToPath(new URL('../../../', import.meta.url));
const digest = (bytes) => createHash('sha256').update(bytes).digest('hex');
const protocol = JSON.parse(readFileSync(new URL('../../device-protocol/contracts/manifest.json', import.meta.url), 'utf8'));
const deviceBytes = Buffer.alloc(2048, 0xa5);
deviceBytes.write('anywhere-device fixture');
const current = { platform: 'darwin', arch: 'arm64' };

/**
 * A project outside the repository whose node_modules holds this entry package and one Device
 * platform package, shaped exactly as scripts/pack-device-platform.mjs writes it. The entry
 * package's own dependencies are linked to the repository's, so `createRequire` resolves the
 * platform package against this project and never against the repository's node_modules.
 */
function project(t, { platform = 'darwin', arch = 'arm64', bytes = deviceBytes } = {}) {
  const root = mkdtempSync(join(realpathSync(tmpdir()), 'device entry '));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const scope = join(root, 'node_modules', '@anywhere-x');
  mkdirSync(join(scope, 'device'), { recursive: true });
  cpSync(source, join(scope, 'device', 'src'), { recursive: true });
  writeFileSync(join(scope, 'device', 'package.json'), readFileSync(join(source, '..', 'package.json')));
  for (const name of ['engine-sdk', 'device-protocol']) symlinkSync(join(repository, 'packages', name), join(scope, name), 'junction');
  const name = `device-${platform}-${arch}`;
  const entry = `anywhere-device${platform === 'win32' ? '.exe' : ''}`;
  const packageDirectory = join(scope, name);
  mkdirSync(join(packageDirectory, 'bin'), { recursive: true });
  writeFileSync(join(packageDirectory, 'bin', entry), bytes, { mode: 0o755 });
  chmodSync(join(packageDirectory, 'bin', entry), 0o755);
  const facts = {
    schema_version: 1,
    platform,
    arch,
    device: { path: `bin/${entry}`, version: '0.1.0', sha256: digest(bytes) },
    device_protocol: { protocol_version: protocol.protocol_version, local_ipc_version: protocol.local_ipc_version },
  };
  writeFileSync(join(packageDirectory, 'manifest.json'), `${JSON.stringify(facts, null, 2)}\n`);
  // The pristine facts, kept so that a test can state an edited manifest from a clean start every time.
  const pristine = structuredClone(facts);
  writeFileSync(join(packageDirectory, 'package.json'), JSON.stringify({ name: `@anywhere-x/${name}`, version: '0.1.0', os: [platform], cpu: [arch] }));
  return {
    root, name, entry, packageDirectory, pristine,
    manifestPath: join(packageDirectory, 'manifest.json'),
    executable: join(packageDirectory, 'bin', entry),
    load: () => import(pathToFileURL(join(scope, 'device', 'src', 'index.js')).href),
  };
}

/**
 * State an edited manifest: the facts the fixture wrote, with `edit` applied. Every call starts
 * from the pristine facts, so one case never inherits another case's edit.
 */
function state(world, edit) {
  const facts = structuredClone(world.pristine);
  edit(facts);
  writeFileSync(world.manifestPath, JSON.stringify(facts, null, 2));
  return facts;
}

test('deviceExecutable names the Device of the platform package asked for, from that package alone', async (t) => {
  const world = project(t);
  const api = await world.load();
  const executable = await api.deviceExecutable(current);
  assert.equal(executable, world.executable);
  assert.ok(executable.startsWith(world.root));
  assert.deepEqual(readFileSync(executable), deviceBytes);
  // Another platform's package is another package: not asked for, not used.
  await assert.rejects(api.deviceExecutable({ platform: 'linux', arch: 'x64' }), { code: 'ERR_DEVICE_PLATFORM_PACKAGE_MISSING', message: /device-linux-x64/u });
});

test('deviceExecutable names the Windows Device with its .exe suffix and refuses a platform this package does not declare', async (t) => {
  const world = project(t, { platform: 'win32', arch: 'x64' });
  const api = await world.load();
  assert.equal(await api.deviceExecutable({ platform: 'win32', arch: 'x64' }), join(world.packageDirectory, 'bin', 'anywhere-device.exe'));
  await assert.rejects(api.deviceExecutable({ platform: 'darwin', arch: 'ia32' }), RangeError);
  await assert.rejects(api.deviceExecutable({ platform: 'freebsd', arch: 'x64' }), /Unsupported device platform/u);
});

test('a platform package that is not installed is reported by name, before any file is read', async (t) => {
  const world = project(t);
  rmSync(world.packageDirectory, { recursive: true, force: true });
  const api = await world.load();
  for (const call of [() => api.deviceExecutable(current), () => api.verifyDeviceExecutable(world.executable, current)]) {
    await assert.rejects(call(), (error) => {
      assert.equal(error.code, 'ERR_DEVICE_PLATFORM_PACKAGE_MISSING');
      assert.match(error.message, /Missing @anywhere-x\/device-darwin-arm64/u);
      assert.match(error.message, /darwin\/arm64/u);
      return true;
    });
  }
  // Another platform's package is missing too, and the message names that one.
  await assert.rejects(api.deviceExecutable({ platform: 'linux', arch: 'x64' }), { code: 'ERR_DEVICE_PLATFORM_PACKAGE_MISSING', message: /device-linux-x64/u });
});

test('a manifest that cannot be read is an invalid package, and so is one that is not JSON', async (t) => {
  const world = project(t);
  const api = await world.load();
  writeFileSync(world.manifestPath, '{ not json');
  await assert.rejects(api.deviceExecutable(current), { code: 'ERR_DEVICE_PLATFORM_PACKAGE_INVALID', message: /manifest cannot be read/u });
  rmSync(world.manifestPath);
  await assert.rejects(api.deviceExecutable(current), { code: 'ERR_DEVICE_PLATFORM_PACKAGE_INVALID', message: /manifest cannot be read/u });
});

for (const [label, edit, expected] of [
  ['another platform', (m) => { m.platform = 'linux'; }, /does not describe darwin\/arm64/u],
  ['another architecture', (m) => { m.arch = 'x64'; }, /does not describe darwin\/arm64/u],
  ['another schema version', (m) => { m.schema_version = 2; }, /does not describe darwin\/arm64/u],
]) {
  test(`a manifest that describes ${label} is refused`, async (t) => {
    const world = project(t);
    const api = await world.load();
    state(world, edit);
    await assert.rejects(api.deviceExecutable(current), { code: 'ERR_DEVICE_PLATFORM_PACKAGE_INVALID', message: expected });
  });
}

test('a manifest with no Device entry is an invalid Device package, not a package that merely carries none', async (t) => {
  const world = project(t);
  const api = await world.load();
  state(world, (m) => { delete m.device; });
  await assert.rejects(api.deviceExecutable(current), { code: 'ERR_DEVICE_PLATFORM_PACKAGE_INVALID', message: /carries no device entry/u });
  // There is no third outcome for a Device platform package: the code the engine entry package
  // once used for "no Device here" is not defined here.
  const sourceText = readFileSync(join(source, 'platform-package.js'), 'utf8');
  assert.equal(sourceText.includes('NO_DEVICE'), false);
});

test('a manifest whose Device entry names another file is refused', async (t) => {
  const world = project(t);
  const api = await world.load();
  // The Windows name on a POSIX platform, the Engine's name, and a path outside bin/.
  for (const path of ['bin/anywhere-device.exe', 'bin/anywhere-engine', 'anywhere-device', '../bin/anywhere-device']) {
    state(world, (m) => { m.device.path = path; });
    await assert.rejects(api.deviceExecutable(current), { code: 'ERR_DEVICE_PLATFORM_PACKAGE_INVALID', message: /executable at bin\/anywhere-device/u }, path);
  }
});

test('a manifest whose Device digest is not 64 lowercase hexadecimal characters is refused', async (t) => {
  const world = project(t);
  const api = await world.load();
  // Each case starts from the pristine manifest, so it is the digest alone that decides.
  for (const [label, sha256] of [
    ['uppercase hexadecimal', 'A'.repeat(64)],
    ['too short', 'a'.repeat(63)],
    ['too long', 'a'.repeat(65)],
    ['one non-hexadecimal character', `${'a'.repeat(63)}g`],
    ['not a digest at all', 'ABC'],
    ['a non-string', 12345],
    ['a null', null],
    ['absent', undefined],
  ]) {
    state(world, (m) => { if (sha256 === undefined) delete m.device.sha256; else m.device.sha256 = sha256; });
    await assert.rejects(api.deviceExecutable(current),
      { code: 'ERR_DEVICE_PLATFORM_PACKAGE_INVALID', message: /executable at bin\/anywhere-device/u }, label);
  }
  // Control: with the pristine digest restored the same package resolves, so it was the digest that refused it.
  state(world, () => {});
  assert.equal(await api.deviceExecutable(current), world.executable);
});

test('a manifest that states another Device protocol is refused: the Device could not pair with the Engine that receives it', async (t) => {
  const world = project(t);
  const api = await world.load();
  for (const protocolVersion of [protocol.protocol_version + 1, 0, undefined, '1']) {
    state(world, (m) => { m.device_protocol = { ...m.device_protocol, protocol_version: protocolVersion }; });
    await assert.rejects(api.deviceExecutable(current),
      { code: 'ERR_DEVICE_PLATFORM_PACKAGE_INVALID', message: new RegExp(`does not state Device protocol ${protocol.protocol_version}`, 'u') });
  }
  // No protocol stated at all is the same refusal.
  state(world, (m) => { delete m.device_protocol; });
  await assert.rejects(api.deviceExecutable(current), { code: 'ERR_DEVICE_PLATFORM_PACKAGE_INVALID', message: /does not state Device protocol/u });
});

test('verifyDeviceExecutable returns the path once the Device matches the digest in its manifest', async (t) => {
  const world = project(t);
  const api = await world.load();
  const executable = await api.deviceExecutable(current);
  assert.equal(await api.verifyDeviceExecutable(executable, current), executable);
});

test('verifyDeviceExecutable refuses a path that is not the one the platform package names', async (t) => {
  const world = project(t);
  const api = await world.load();
  // A relative path, and an absolute path that is not the platform package's executable.
  await assert.rejects(api.verifyDeviceExecutable('bin/anywhere-device', current), TypeError);
  await assert.rejects(api.verifyDeviceExecutable(undefined, current), TypeError);
  const elsewhere = join(world.root, 'elsewhere', 'anywhere-device');
  mkdirSync(dirname(elsewhere), { recursive: true });
  writeFileSync(elsewhere, deviceBytes, { mode: 0o755 });
  await assert.rejects(api.verifyDeviceExecutable(elsewhere, current),
    { code: 'ERR_DEVICE_PLATFORM_PACKAGE_INVALID', message: /names .*bin[\\/]anywhere-device, not/u });
  // The same bytes at the right path still verify: it was the location, not the content, that was refused.
  assert.equal(await api.verifyDeviceExecutable(world.executable, current), world.executable);
});

test('verifyDeviceExecutable refuses a Device whose content differs from the manifest digest', async (t) => {
  const world = project(t);
  const api = await world.load();
  const altered = Buffer.from(deviceBytes);
  altered[altered.length - 1] ^= 0xff;
  writeFileSync(world.executable, altered, { mode: 0o755 });
  // Resolving still hands out the path: only the verification judges the content.
  assert.equal(await api.deviceExecutable(current), world.executable);
  await assert.rejects(api.verifyDeviceExecutable(world.executable, current),
    { code: 'ERR_DEVICE_PLATFORM_PACKAGE_INVALID', message: /does not match the digest/u });
});

test('verifyDeviceExecutable does not wrap a file the operating system cannot read', async (t) => {
  const world = project(t);
  const api = await world.load();
  assert.equal(await api.deviceExecutable(current), world.executable);
  // Gone: the host would get ENOENT from spawning it; the verifier reports the very same error.
  rmSync(world.executable);
  await assert.rejects(api.verifyDeviceExecutable(world.executable, current), (error) => {
    assert.equal(error.code, 'ENOENT');
    assert.equal(error.path, world.executable);
    return true;
  });
  // Present but unreadable to this account (POSIX only): EACCES, again unwrapped.
  if (process.platform !== 'win32' && typeof process.getuid === 'function' && process.getuid() !== 0) {
    writeFileSync(world.executable, deviceBytes, { mode: 0o000 });
    chmodSync(world.executable, 0o000);
    try {
      await assert.rejects(api.verifyDeviceExecutable(world.executable, current), (error) => {
        assert.equal(error.code, 'EACCES');
        return true;
      });
    } finally {
      chmodSync(world.executable, 0o755);
    }
  }
});

test('the entry package exports both functions and startDevice resolves the platform package through them', async (t) => {
  const world = project(t);
  const api = await world.load();
  assert.equal(typeof api.deviceExecutable, 'function');
  assert.equal(typeof api.verifyDeviceExecutable, 'function');
  // No other new name: the entry package's surface grew by exactly these two.
  assert.deepEqual(Object.keys(api).sort(),
    ['createHostedDevice', 'deviceConnectUrl', 'deviceExecutable', 'normalizeConfig', 'startDevice', 'verifyDeviceExecutable']);
  // startDevice goes through them, and a missing platform package is reported the same way.
  rmSync(world.packageDirectory, { recursive: true, force: true });
  await assert.rejects(api.startDevice({ type: 'http', port: 0, identityDir: join(world.root, 'profile') }), { code: 'ERR_DEVICE_PLATFORM_PACKAGE_MISSING' });
  assert.deepEqual(readdirSync(world.root).filter((entry) => entry !== 'node_modules'), []);
});
