#!/usr/bin/env node
import { fork } from 'node:child_process';
import { createServer, createConnection } from 'node:net';
import { createInterface } from 'node:readline/promises';
import { once } from 'node:events';
import { lstat, unlink } from 'node:fs/promises';
import { isAbsolute, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import {
  ConfigError,
  DeviceDiagnosticError,
  PlaintextConfirmationRequired,
  diagnostic,
  diagnosticError,
  formatDiagnostic,
} from './errors.js';
import { normalizeConfig, startDevice } from './index.js';
import { directory, profile, publish, read, identity, random, digest } from './storage.js';

const help = `anywhere-device <command> [--identity-dir /private/directory]
  config                        interactive setup
  config --show                 display saved configuration
  config --type ws --engine-url https://engine.example.com
  config --type ws --engine-url http://engine.example.com --allow-insecure-ws
                                explicitly accept unencrypted WS (credentials and data at risk)
  config --type https --host 0.0.0.0 --port 8443 --cert /path/cert.pem --key /path/key.pem
  config --type http --host 127.0.0.1 --port 8080
  start                         start in the background
  status                        show current listener or endpoint
  stop                          stop this profile only
  restart                       stop then start with the saved configuration
  token --out /private/new-file export the operation token (never overwrites)`;
const DEADLINE = 45_000;
const output = (value) => process.stdout.write(JSON.stringify(value) + '\n');
const stopped = { state: 'stopped' };
const configFile = (dir) => join(dir, 'config.json');
const controlFile = (dir) => join(dir, 'control.json');

async function configure(dir, values) {
  if (values.show) {
    const config = await read(configFile(dir));
    if (!config) throw new ConfigError('No configuration');
    return normalizeConfig(config);
  }
  let type = values.type,
    host = values.host,
    port = values.port;
  let url = values['engine-url'],
    cert = values.cert,
    key = values.key;
  const optIn = values['allow-insecure-ws'];
  if (optIn && (type !== 'ws' || !url))
    throw new ConfigError('--allow-insecure-ws requires --type ws and --engine-url');
  let reader;
  const ask = (prompt) => {
    reader ??= createInterface({ input: process.stdin, output: process.stderr });
    return reader.question(prompt);
  };
  let config;
  try {
    if (!type) {
      if (!process.stdin.isTTY) throw new ConfigError('Choose a transport with --type');
      type = (await ask('Transport (ws / https / http): ')).trim();
      if (type === 'ws') url = (await ask('Engine URL: ')).trim();
      else if (type === 'http' || type === 'https') {
        host = (await ask('Listen IP [127.0.0.1]: ')).trim() || undefined;
        port = (await ask('Port [8080]: ')).trim() || undefined;
        if (type === 'https') {
          cert = await ask('Certificate file: ');
          key = await ask('Private key file: ');
        }
      }
    }
    const options = {
      type,
      host,
      port: port === undefined ? undefined : Number(port),
      engineUrl: url,
      tls: cert || key ? { certFile: cert, keyFile: key } : undefined,
      allowInsecureWebSocket: optIn,
    };
    try {
      config = normalizeConfig(options);
    } catch (error) {
      if (!(error instanceof PlaintextConfirmationRequired) || !process.stdin.isTTY) throw error;
      const answer = await ask(
        `Warning: unencrypted WS to ${error.host} exposes credentials and data to interception or tampering.\n` +
          'Save this connection anyway? [y/N] ',
      );
      if (!/^(y|yes)$/i.test(answer.trim())) throw new ConfigError('Cancelled. Configuration unchanged.');
      config = normalizeConfig({ ...options, allowInsecureWebSocket: true });
    }
  } finally {
    reader?.close();
  }
  await publish(configFile(dir), JSON.stringify(config, null, 2) + '\n', true);
  return config;
}

// Use a private process control channel, not a PID file or a shell command.
// The profile control secret is separate from operation and reconnect credentials.
async function control(dir, create) {
  const file = controlFile(dir);
  let state = await read(file);
  if (!state && create) {
    await publish(file, JSON.stringify({ secret: random() }));
    state = await read(file);
  }
  if (!state) return undefined;
  if (!/^[a-zA-Z0-9_-]{43}$/.test(state.secret)) throw Error('Invalid control state');
  const path =
    process.platform === 'win32' ? `\\\\.\\pipe\\anywhere-${digest(dir)}` : join(dir, 'control.sock');
  if (process.platform !== 'win32' && Buffer.byteLength(path) > 103)
    throw new ConfigError('Use a shorter identity directory');
  return { path, secret: state.secret };
}

function message(socket) {
  return new Promise((resolve, reject) => {
    let buf = '';
    socket.setTimeout(DEADLINE, () => socket.destroy(Error('Control deadline exceeded')));
    socket.setEncoding('utf8');
    socket.on('error', reject);
    socket.once('close', () => reject(Error('Control channel closed')));
    socket.on('data', (chunk) => {
      buf += chunk;
      if (buf.length > 8192) return socket.destroy(Error('Oversized control message'));
      if (buf.includes('\n')) {
        try {
          resolve(JSON.parse(buf));
        } catch {
          reject(Error('Invalid control response'));
        }
      }
    });
  });
}
async function request(dir, command) {
  if (!dir) return stopped;
  let socket;
  try {
    const binding = await control(dir, false);
    if (!binding) return stopped;
    socket = createConnection(binding.path);
    await once(socket, 'connect');
    const response = message(socket);
    socket.write(JSON.stringify({ command, secret: binding.secret }) + '\n');
    const result = await response;
    if (result?.error) {
      const detail = diagnostic(result.error);
      const code = command === 'stop' && detail.code === 'DEVICE_UNAVAILABLE'
        ? 'DEVICE_SHUTDOWN_UNCONFIRMED'
        : detail.code;
      throw new DeviceDiagnosticError(code, detail.message);
    }
    if (!result?.state) throw Error('Control request failed');
    return result;
  } catch (e) {
    if (['ENOENT', 'ECONNREFUSED'].includes(e.code)) return stopped;
    if (e instanceof DeviceDiagnosticError) throw e;
    if (e?.message === 'Invalid control state') throw new DeviceDiagnosticError('PROFILE_INVALID', e.message);
    throw new DeviceDiagnosticError('CONTROL_CHANNEL_UNAVAILABLE', e?.message || 'Control channel unavailable');
  } finally {
    socket?.destroy();
  }
}

async function forceStop(dir, error, knownState) {
  if (!(error instanceof DeviceDiagnosticError)
    || !['CONTROL_CHANNEL_UNAVAILABLE', 'DEVICE_SHUTDOWN_UNCONFIRMED', 'DEVICE_UNAVAILABLE'].includes(error.code)) throw error;
  const state = knownState ?? await request(dir, 'status');
  if (!Number.isInteger(state.pid) || state.pid <= 1 || state.pid === process.pid) throw error;
  try {
    process.kill(state.pid, 'SIGKILL');
  } catch (killError) {
    if (killError?.code !== 'ESRCH') throw error;
  }
  const deadline = Date.now() + DEADLINE;
  while (Date.now() < deadline) {
    if ((await request(dir, 'status')).state === 'stopped') return stopped;
    await new Promise(resolve => setTimeout(resolve, 50));
  }
  throw error;
}

async function stopProfile(dir) {
  const current = await request(dir, 'status');
  if (current.state === 'stopped') return stopped;
  try {
    return await request(dir, 'stop');
  } catch (error) {
    return forceStop(dir, error, current);
  }
}

async function serve(dir, explicitBinary) {
  const { path, secret } = await control(dir, true);
  let host, stopping;
  const status = () =>
    host ? { ...host.status(), pid: process.pid } : { state: 'starting', pid: process.pid };
  const server = createServer((socket) => {
    message(socket)
      .then(async (req) => {
        if (req?.secret !== secret || !['status', 'stop'].includes(req.command))
          throw Error('Invalid control request');
        if (req.command === 'stop') await stop();
        socket.end(JSON.stringify(req.command === 'stop' ? stopped : status()) + '\n');
      })
      .catch((error) => {
        socket.end(JSON.stringify({ error: diagnostic(error) }) + '\n');
      });
  });
  server.maxConnections = 16;
  let start;
  function stop() {
    return (stopping ??= (async () => {
      await start?.catch(() => {});
      await host?.stop();
      if (server.listening) server.close();
    })());
  }
  if (process.platform !== 'win32') {
    // Never unlink a live listener or a non-socket at the reserved name.
    const old = await lstat(path).catch((e) => {
      if (e.code !== 'ENOENT') throw e;
    });
    if (old) {
      if (!old.isSocket() || (await request(dir, 'status')).state !== 'stopped')
        throw Error('Profile is occupied');
      const check = await lstat(path);
      if (check.dev !== old.dev || check.ino !== old.ino) throw Error('Controller changed');
      await unlink(path);
    }
  }
  server.listen(path);
  await once(server, 'listening');
  process.once('SIGTERM', stop);
  process.once('SIGINT', stop);
  try {
    const config = await read(configFile(dir));
    if (!config || stopping) throw new ConfigError('No configuration');
    const explicit = explicitBinary === undefined ? {} : { executablePath: resolve(explicitBinary) };
    start = startDevice({ ...normalizeConfig({ ...config, ...explicit }), identityDir: dir });
    host = await start;
    if (stopping) return;
    host.closed?.then(stop, stop);
    process.send(status());
    process.disconnect();
  } catch (error) {
    await stop();
    if (process.connected) process.send({ diagnostic: diagnostic(error) });
    throw error;
  }
}

async function start(dir, explicitBinary) {
  const state = await request(dir, 'status');
  if (state.state !== 'stopped') return state;
  if (!(await read(configFile(dir)))) throw new ConfigError('Run config before start');
  const child = fork(fileURLToPath(import.meta.url), explicitBinary === undefined
    ? ['serve', '--identity-dir', dir]
    : ['serve', '--identity-dir', dir, '--device-binary', explicitBinary], {
    detached: true,
    stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
    windowsHide: true,
    execArgv: [],
  });
  try {
    const [ready] = await Promise.race([
      once(child, 'message', { signal: AbortSignal.timeout(DEADLINE) }).then(([ready]) => {
        if (ready?.diagnostic) throw diagnosticError(ready.diagnostic);
        return [ready];
      }),
      once(child, 'exit').then(() => {
        throw Error('Device failed to start');
      }),
    ]);
    if (ready?.configError) throw new ConfigError(ready.configError);
    if (!ready?.state) throw Error('No ready response');
    return ready;
  } catch (error) {
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGTERM');
    throw error;
  } finally {
    child.unref();
  }
}

async function main() {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      show: { type: 'boolean' },
      type: { type: 'string' },
      host: { type: 'string' },
      port: { type: 'string' },
      'identity-dir': { type: 'string' },
      'device-binary': { type: 'string' },
      'engine-url': { type: 'string' },
      'allow-insecure-ws': { type: 'boolean' },
      cert: { type: 'string' },
      key: { type: 'string' },
      out: { type: 'string' },
    },
  });
  const [command] = positionals;
  if (values.help || !command || command === 'help') return console.log(help);
  if (values['allow-insecure-ws'] && (command !== 'config' || values.show))
    throw new ConfigError('--allow-insecure-ws is only available when configuring a WS connection');
  if (positionals.length !== 1) throw new ConfigError('Unexpected arguments');
  const dir = await profile(directory(values['identity-dir']), command === 'config' && !values.show);
  if (command === 'status') return output(await request(dir, command));
  if (command === 'stop') return output(await stopProfile(dir));
  if (!dir) throw new ConfigError('Run config before start');
  switch (command) {
    case 'config':
      return output(await configure(dir, values));
    case 'serve':
      if (!process.send) throw Error('Internal command');
      return serve(dir, values['device-binary']);
    case 'start':
      return output(await start(dir, values['device-binary']));
    case 'restart':
      await stopProfile(dir);
      return output(await start(dir, values['device-binary']));
    case 'token': {
      if (!values.out || !isAbsolute(values.out)) throw new ConfigError('Token export needs --out');
      const value = await identity(dir);
      if (!(await publish(values.out, value.operation + '\n')))
        throw new ConfigError('Token destination exists');
      return output({ exported: true });
    }
    default:
      throw new ConfigError('Unknown command');
  }
}
main().catch((error) => {
  process.stderr.write(formatDiagnostic(error));
  process.exitCode = 1;
});
