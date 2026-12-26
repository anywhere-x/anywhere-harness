import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { readFile, unlink } from 'node:fs/promises';
import { dirname, isAbsolute, join, parse } from 'node:path';
import { homedir } from 'node:os';
import { isIP } from 'node:net';
import { createInterface } from 'node:readline';
import { createIndependentDevice, createRustReverseDevice } from '@anywhere-x/engine-sdk';
import {
  DEVICE_ENDPOINT_ROUTES,
  DEVICE_OPERATION_GRANTS,
  DEVICE_PROTOCOL_VERSION,
} from '@anywhere-x/device-protocol';
import { ConfigError, PlaintextConfirmationRequired } from './errors.js';
import { profile, identity, binding, publish, digest, random } from './storage.js';

const require = createRequire(import.meta.url);
const absolute = (value) => typeof value === 'string' && isAbsolute(value) && !value.includes('\0');

async function binary(explicit) {
  const path = explicit;
  if (path !== undefined) {
    if (!absolute(path)) throw new ConfigError('Expected an absolute Device executable path');
    return path;
  }
  const platform = `@anywhere-x/device-${process.platform}-${process.arch}`;
  let manifest;
  try {
    manifest = require.resolve(`${platform}/manifest.json`);
  } catch {
    throw new ConfigError(
      `Missing ${platform}. Install the optional native package, or pass executablePath.`,
    );
  }
  const facts = JSON.parse(await readFile(manifest, 'utf8'));
  const entry = process.platform === 'win32' ? 'bin/anywhere-device.exe' : 'bin/anywhere-device';
  const executable = join(dirname(manifest), entry);
  if (
    facts.platform !== process.platform ||
    facts.arch !== process.arch ||
    facts.device.path !== entry ||
    // Pairing is decided by the protocol version alone; the platform package states no digest.
    facts.device_protocol?.protocol_version !== DEVICE_PROTOCOL_VERSION ||
    digest(await readFile(executable)) !== facts.device.sha256
  ) {
    throw new ConfigError('Device platform package failed validation');
  }
  return executable;
}

export function deviceConnectUrl(engineUrl) {
  if (typeof engineUrl !== 'string' || !/^https?:\/\/[^/@?#\\]+(?:\/[^?#\\]*)?$/i.test(engineUrl))
    throw Error('Invalid Engine URL');
  const url = new URL(engineUrl);
  url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
  url.pathname = url.pathname.replace(/\/+$/, '') + DEVICE_ENDPOINT_ROUTES.connect.path;
  return url.href;
}

export function normalizeConfig(options) {
  const { type, allowInsecureWebSocket, executablePath } = options;
  if (executablePath !== undefined && (typeof executablePath !== 'string' || !absolute(executablePath)))
    throw new ConfigError('Expected an absolute Device executable path');
  if (allowInsecureWebSocket !== undefined && (type !== 'ws' || typeof allowInsecureWebSocket !== 'boolean'))
    throw new ConfigError('allowInsecureWebSocket must be a boolean for WS only');
  if (type === 'ws') {
    if (options.tls || options.host !== undefined || options.port !== undefined)
      throw new ConfigError('WS does not listen on a local address');
    if (
      typeof options.engineUrl !== 'string' ||
      !URL.canParse(options.engineUrl) ||
      !/^(?:https?|wss?):\/\/[^/@?#\\]+(?:\/[^?#\\]*)?$/i.test(options.engineUrl)
    )
      throw new ConfigError(
        'Invalid Engine URL. Use HTTP(S) or WS(S) without credentials, query or fragment.',
      );
    const url = new URL(options.engineUrl);
    url.protocol = ['https:', 'wss:'].includes(url.protocol) ? 'wss:' : 'ws:';
    const policy = DEVICE_ENDPOINT_ROUTES.connect.client_url_policy;
    const remotePlaintext = url.protocol === 'ws:' && !policy.loopback_ws_hostnames.includes(url.hostname);
    if (remotePlaintext && allowInsecureWebSocket !== true) throw new PlaintextConfirmationRequired(url.host);
    const prefix = url.pathname.replace(/\/+$/, '');
    const suffix = DEVICE_ENDPOINT_ROUTES.connect.path;
    url.pathname = prefix.endsWith(suffix) ? prefix : prefix + suffix;
    return { type, engineUrl: url.href, ...(remotePlaintext ? { allowInsecureWebSocket: true } : {}), ...(executablePath === undefined ? {} : { executablePath }) };
  }
  if (options.engineUrl !== undefined || (type === 'http' && options.tls))
    throw new ConfigError('Conflicting Device transports');
  if (!['https', 'http'].includes(type)) throw new ConfigError('Choose https, ws or loopback http');
  const host = options.host ?? '127.0.0.1',
    port = options.port ?? 8080;
  if (!isIP(host) || !Number.isInteger(port) || port < 0 || port > 65535)
    throw new ConfigError('Invalid listen address');
  if (type === 'http') {
    if (host !== '::1' && !host.startsWith('127.')) throw new ConfigError('HTTP is restricted to loopback');
    return { type, host, port, ...(executablePath === undefined ? {} : { executablePath }) };
  }
  if (!absolute(options.tls?.certFile) || !absolute(options.tls?.keyFile))
    throw new ConfigError('HTTPS requires absolute certificate and private key paths');
  return { type, host, port, tls: { certFile: options.tls.certFile, keyFile: options.tls.keyFile }, ...(executablePath === undefined ? {} : { executablePath }) };
}

async function bounded(promise, ms) {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(Error('Device deadline exceeded')), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

// Both transports receive the same host policy, independently of the bearer.
// This directory anchors the host scope only; mcp.open provides the actual cwd.
function executionPolicy() {
  return { stdio_cwd: homedir(), allow_http_mcp: true, allow_unsandboxed: true };
}

async function listen(config, executable, dir, credentials) {
  const file = join(dir, `operation-${random()}.sha256`);
  const policy = join(dir, `host-${random()}.json`);
  if (!(await publish(file, digest(credentials.operation))))
    throw Error('Could not create credential digest');
  try {
    if (!(await publish(policy, JSON.stringify(executionPolicy()))))
      throw Error('Could not create host policy');
    try {
      return await launchListener(config, executable, credentials.transport, file, policy);
    } finally {
      await unlink(policy);
    }
  } finally {
    await unlink(file);
  }
}

async function launchListener(config, executable, transport, file, policy) {
  const { type, host, port, tls } = config;
  const addr = `${isIP(host) === 6 ? `[${host}]` : host}:${port}`;
  const args = [
    'http',
    '--parent-control',
    '--listen',
    addr,
    '--device-id',
    transport,
    '--credential-sha256-file',
    file,
    '--run-profile-file',
    policy,
  ];
  if (tls) args.push('--tls-cert-file', tls.certFile, '--tls-key-file', tls.keyFile);
  const child = spawn(executable, args, { stdio: ['pipe', 'pipe', 'ignore'], windowsHide: true });
  child.stdin.on('error', () => child.stdin.destroy());
  const closed = once(child, 'close');
  const reader = createInterface({ input: child.stdout });
  const stop = async () => {
    if (child.exitCode === null && child.signalCode === null && child.pid) child.stdin.end();
    try {
      await bounded(closed, 15_000);
    } catch (error) {
      if (child.pid && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
      await closed;
      throw error;
    }
  };
  try {
    const [line] = await bounded(
      Promise.race([
        once(reader, 'line'),
        closed.then(() => {
          throw Error('Device listener failed to start');
        }),
      ]),
      15_000,
    );
    const ready = JSON.parse(line);
    if (ready.type !== 'listening' || typeof ready.address !== 'string')
      throw Error('Invalid Device listener receipt');
    return {
      stop,
      closed,
      status: () => ({
        type,
        state: child.exitCode === null && child.signalCode === null ? 'running' : 'stopped',
        baseUrl: `${type}://${ready.address}`,
      }),
    };
  } catch (error) {
    await stop();
    throw error;
  } finally {
    reader.close();
  }
}

async function reverse(config, executable, dir, credentials) {
  const saved = await binding(dir, config.engineUrl);
  const policy = executionPolicy();
  const root = parse(policy.stdio_cwd).root;
  const bridge = createIndependentDevice({
    registration: 'independent',
    executablePath: executable,
    deviceId: credentials.transport,
    credential: credentials.operation,
    connectUrl: config.engineUrl,
    allowInsecureWebSocket: config.allowInsecureWebSocket,
    endpoint: saved.endpoint,
    reconnectToken: saved.reconnectToken,
    onEndpoint: ({ endpoint }) => saved.confirm(endpoint),
    // Same host authority as the product. The caller selects the actual cwd
    // and sandbox policy per request; the operation token carries no grants.
    stdioMcp: { cwd: policy.stdio_cwd },
    allowHttpMcp: policy.allow_http_mcp,
    scope: {
      operations: [...DEVICE_OPERATION_GRANTS],
      read_roots: [root],
      write_roots: [root],
      deny_roots: [],
      allow_unsandboxed: policy.allow_unsandboxed,
    },
  });
  let first;
  try {
    first = await bounded(bridge.start(), 20_000);
  } catch (e) {
    await bridge.close();
    throw e;
  }
  return {
    stop: () => bridge.close(),
    status: () => {
      const current = bridge.connection();
      return {
        type: 'ws',
        state: current ? 'running' : bridge.failure() ? 'failed' : 'reconnecting',
        endpoint: first.endpoint,
        connectionId: current?.connectionId,
        runtimeInstanceId: first.runtimeInstanceId,
      };
    },
  };
}

/** Product hosts supply their trusted launch scope and manage their own activation policy. */
export function createHostedDevice({ commandDirectory, ...options }) {
  if (commandDirectory !== undefined && !absolute(commandDirectory))
    throw Error('Expected an absolute command directory');
  return createRustReverseDevice({
    ...options,
    scope: structuredClone(options.scope),
    ...(commandDirectory === undefined ? {} : { stdioMcp: { cwd: commandDirectory } }),
  });
}

export async function startDevice(options) {
  const config = normalizeConfig(options);
  const executable = await binary(options.executablePath);
  const dir = await profile(options.identityDir, true);
  const credentials = await identity(dir, true);
  const host = await (config.type === 'ws' ? reverse : listen)(config, executable, dir, credentials);
  let stopping,
    stopped = false;
  return {
    status: () => ({
      ...host.status(),
      ...(stopped ? { state: 'stopped' } : {}),
    }),
    operationToken: () => credentials.operation,
    stop: () =>
      (stopping ??= host.stop().then(() => {
        stopped = true;
      })),
    closed: host.closed,
  };
}
