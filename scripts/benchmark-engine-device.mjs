import { spawn } from 'node:child_process';
import { constants as cryptoConstants, createCipheriv, createHash, createPublicKey, publicEncrypt, randomBytes } from 'node:crypto';
import { constants as fsConstants, createReadStream, realpathSync, statSync } from 'node:fs';
import { chmod, copyFile, mkdir, mkdtemp, realpath, rm, writeFile } from 'node:fs/promises';
import { get } from 'node:http';
import { isAbsolute, join, relative, sep } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';

import { BenchmarkError } from './benchmark-engine-fixture.mjs';

import manifest from '../packages/device-protocol/contracts/manifest.json' with { type: 'json' };

const maxDeviceCount = 400;
const workspaceId = 'benchmark';
const transportMagic = Buffer.from('AH2\0');
const loopback = /^127\.0\.0\.1:([1-9]\d{0,4})$/;

function verifiedSettings(binary, sha256) {
  if (typeof binary !== 'string' || !isAbsolute(binary) || typeof sha256 !== 'string' || !/^[0-9a-f]{64}$/.test(sha256)) {
    throw new BenchmarkError('set ANYWHERE_BENCH_DEVICE_BIN to the absolute anywhere-device path and ANYWHERE_BENCH_DEVICE_SHA256 to its lowercase SHA-256');
  }
  return { binary, sha256 };
}

export function deviceBinarySettings(env = process.env) {
  return verifiedSettings(env.ANYWHERE_BENCH_DEVICE_BIN, env.ANYWHERE_BENCH_DEVICE_SHA256);
}

async function pinDevice({ binary, sha256 }, directory) {
  const pinned = join(directory, process.platform === 'win32' ? 'anywhere-device.exe' : 'anywhere-device');
  const digest = createHash('sha256');
  try {
    await copyFile(binary, pinned, fsConstants.COPYFILE_EXCL);
    for await (const chunk of createReadStream(pinned)) digest.update(chunk);
    await chmod(pinned, 0o500);
  } catch {
    throw new BenchmarkError('could not pin the verified anywhere-device binary');
  }
  if (digest.digest('hex') !== sha256) throw new BenchmarkError('anywhere-device binary SHA-256 mismatch');
  return pinned;
}

function loopbackAddress(address) {
  const port = typeof address === 'string' && loopback.exec(address)?.[1];
  return !!port && Number(port) <= 65535;
}

async function getJson(origin, path, errorMessage) {
  try {
    // Disable pooling and proxying for this one-shot request to our own loopback listener.
    const response = await new Promise((resolve, reject) => {
      get(new URL(path, origin), { agent: false, signal: AbortSignal.timeout(5_000) }, resolve).once('error', reject);
    });
    if (response.statusCode !== 200) {
      response.destroy();
      throw new Error();
    }
    const chunks = [];
    let bytes = 0;
    for await (const chunk of response) {
      bytes += chunk.length;
      if (bytes > 16_384) throw new Error();
      chunks.push(chunk);
    }
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    throw new BenchmarkError(errorMessage);
  }
}

async function discoverTransportKey(origin) {
  const discovery = await getJson(origin, '/v1/transport-key', 'benchmark engine transport discovery failed');
  try {
    if (discovery?.algorithm !== 'rsa-oaep-sha256+aes-256-gcm') throw new Error();
    const key = createPublicKey(discovery.public_key_pem);
    if (key.asymmetricKeyType !== 'rsa' || key.asymmetricKeyDetails.modulusLength < 2048) throw new Error();
    const fingerprint = createHash('sha256').update(key.export({ type: 'spki', format: 'der' })).digest('hex');
    if (discovery.transport_key_revision !== `sha256-spki-der:${fingerprint}`) throw new Error();
    return key;
  } catch {
    throw new BenchmarkError('benchmark engine returned an incompatible transport key');
  }
}

// CF-17 envelope used by the product SDK and the Rust device_approval fixture.
function sealCredential(token, transport) {
  const key = randomBytes(32);
  try {
    const nonce = randomBytes(12);
    const cipher = createCipheriv('aes-256-gcm', key, nonce);
    cipher.setAAD(transportMagic);
    const ciphertext = Buffer.concat([cipher.update(token, 'utf8'), cipher.final(), cipher.getAuthTag()]);
    const wrapped = publicEncrypt({ key: transport, padding: cryptoConstants.RSA_PKCS1_OAEP_PADDING, oaepHash: 'sha256' }, key);
    return Buffer.concat([transportMagic, wrapped, nonce, ciphertext]).toString('base64url');
  } finally {
    key.fill(0);
  }
}

async function beforeDeadline(promise, ms) {
  const timer = new AbortController();
  try { return await Promise.race([promise, delay(ms, null, { signal: timer.signal })]); }
  finally { timer.abort(); }
}

function descendant(root, path) {
  const suffix = relative(root, path);
  return suffix !== '' && suffix !== '..' && !suffix.startsWith(`..${sep}`) && !isAbsolute(suffix);
}

function running(child) {
  return child.pid !== undefined && child.exitCode === null && child.signalCode === null;
}

async function stopDevice({ child, exited }) {
  if (running(child)) child.kill('SIGTERM');
  if (await beforeDeadline(exited, 15_000)) return;
  if (running(child)) child.kill('SIGKILL');
  if (!await beforeDeadline(exited, 5_000)) throw new BenchmarkError('benchmark device did not exit');
}

async function launchDevice(binary, directory, index, transport, children) {
  const deviceId = `engine-benchmark-files-${index + 1}`;
  const cwd = join(directory, deviceId);
  await mkdir(cwd, { mode: 0o700 });
  const token = randomBytes(32).toString('base64url');
  const credential = join(cwd, 'credential.sha256');
  const digest = createHash('sha256').update(token).digest('hex');
  await writeFile(credential, `${digest}\n`, { mode: 0o600, flag: 'wx' });
  const sealed = sealCredential(token, transport);
  const child = spawn(binary, ['http', '--listen', '127.0.0.1:0', '--device-id', deviceId, '--credential-sha256-file', credential], {
    cwd, env: { LC_ALL: 'C' }, stdio: ['ignore', 'pipe', 'ignore'],
  });
  const exited = new Promise(resolve => {
    child.once('close', () => resolve(true));
    child.on('error', () => { if (child.pid === undefined) resolve(true); });
  });
  children.push({ child, exited });
  const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
  const firstLine = new Promise(resolve => lines.once('line', resolve));
  let announcement;
  try {
    const line = await beforeDeadline(Promise.race([firstLine, exited.then(() => null)]), 15_000);
    if (line !== null) announcement = JSON.parse(line);
  } catch { /* report startup failure without the process output */ }
  finally { lines.close(); child.stdout.resume(); }
  if (announcement?.type !== 'listening' || !loopbackAddress(announcement.address)) {
    throw new BenchmarkError('anywhere-device did not announce its loopback file listener');
  }
  const baseUrl = `http://${announcement.address}`;
  const identity = await getJson(baseUrl, '/v1/device/identity', 'benchmark device identity discovery failed');
  if (identity?.device_id !== deviceId || identity.protocol_version !== manifest.protocol_version) {
    throw new BenchmarkError('benchmark device did not declare the expected identity and protocol');
  }
  return { child, deviceId, baseUrl, sealed };
}

export async function startBenchmarkDevice({ binary, sha256 }, root, engineBaseUrl, deviceCount) {
  const settings = verifiedSettings(binary, sha256);
  if (!Number.isSafeInteger(deviceCount) || deviceCount < 1 || deviceCount > maxDeviceCount) {
    throw new BenchmarkError('invalid benchmark Device process count');
  }
  const engineAddress = typeof engineBaseUrl === 'string' && /^http:\/\/([^/]+)\/?$/.exec(engineBaseUrl)?.[1];
  if (!loopbackAddress(engineAddress)) throw new BenchmarkError('benchmark engine must announce an HTTP loopback listener');
  if (typeof root !== 'string' || !isAbsolute(root)) throw new BenchmarkError('benchmark device requires an absolute driver root');
  const canonicalRoot = await realpath(root);
  const directory = await mkdtemp(join(canonicalRoot, 'benchmark-device-'));
  const children = [];
  let closing;
  function close() {
    return closing ??= (async () => {
      const results = await Promise.allSettled(children.map(stopDevice));
      if (results.some(result => result.status === 'rejected')) throw new BenchmarkError('benchmark device cleanup could not reap every process');
      await rm(directory, { recursive: true, force: true });
    })();
  }

  try {
    const pinned = await pinDevice(settings, directory);
    const transport = await discoverTransportKey(`http://${engineAddress}`);
    // Wait for every launcher to register its child before reaping a partial startup.
    const results = await Promise.allSettled(Array.from({ length: deviceCount }, (_, index) =>
      launchDevice(pinned, directory, index, transport, children)));
    const failed = results.find(result => result.status === 'rejected');
    if (failed) throw failed.reason;
    const devices = results.map(result => result.value);
    if (devices.some(device => !running(device.child))) throw new BenchmarkError('a benchmark device exited during startup');
    const pids = devices.map(device => device.child.pid);
    return {
      close, count: devices.length, pid: pids[0], pids,
      configFor(workspace, ordinal) {
        if (!Number.isSafeInteger(ordinal) || ordinal < 0 || ordinal >= devices.length) {
          throw new BenchmarkError('benchmark session requires its own Device process');
        }
        const { child, deviceId, baseUrl, sealed } = devices[ordinal];
        if (closing || !running(child)) throw new BenchmarkError('benchmark device is no longer running');
        let path;
        try {
          if (typeof workspace === 'string' && isAbsolute(workspace)) {
            const candidate = realpathSync(workspace);
            if (descendant(canonicalRoot, candidate) && candidate !== directory && !descendant(directory, candidate) && statSync(candidate).isDirectory()) path = candidate;
          }
        } catch { /* report the invalid workspace without exposing the path */ }
        if (!path) throw new BenchmarkError('benchmark device workspace must be an existing directory under the driver root');
        return {
          devices: { list: [{ id: deviceId, device_id: deviceId, type: 'http', root: path, base_url: baseUrl, token: { $enc: sealed } }] },
          workspaces: { active: workspaceId, list: [{ id: workspaceId, device: deviceId, path }] },
          permission: {
            presence: 'unattended', attitude: 'cautious', description: 'Allow file reads and writes in the benchmark workspace.',
            paths: { write: { allow: ['{workspace}'] } },
          },
        };
      },
    };
  } catch (error) {
    await close();
    if (error instanceof BenchmarkError) throw error;
    throw new BenchmarkError('could not start the verified benchmark device');
  }
}
