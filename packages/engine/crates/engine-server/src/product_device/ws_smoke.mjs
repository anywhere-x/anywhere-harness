// @proves DO-01 DO-02 DO-03 DO-04 DO-05 DO-06 DO-07 DO-08 DO-09 DO-10 DO-11 DO-15
// @scenario device-endpoint-shared-access@875d598a9e15547a
// @scenario device-entry-files@e52790b0e14b3d9b
// @scenario device-probe-shell-declaration@4d698e0ff7be5438
// @scenario device-entry-addressing@fedec4b15af31add
// @scenario device-entry-probe@7449afe03b9bd00c
// Run with node --test and absolute PRODUCT_DEVICE_SDK_ENTRY, PRODUCT_DEVICE_ENGINE_BIN,
// and PRODUCT_DEVICE_RUST_DEVICE_BIN paths for matching frozen SDK and Rust artifacts.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, realpath, rm, truncate, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { isAbsolute, join, parse } from 'node:path';
import { createInterface } from 'node:readline';
import { DatabaseSync } from 'node:sqlite';
import { pathToFileURL } from 'node:url';
import test from 'node:test';
const CTX = 'fixture-product-authorization-context';
const PNG = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jmZkAAAAASUVORK5CYII=', 'base64');
const READ_MAX = 16 * 1024 * 1024;

function artifact(variable) {
  const value = process.env[variable];
  assert.ok(value && isAbsolute(value), `${variable} must point to an absolute artifact path`);
  return value;
}

async function deadline(promise, label, ms = 15_000) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`Timed out waiting for ${label}`)), ms);
    })]);
  } finally { clearTimeout(timer); }
}

function startEngine(executable, config, root, master) {
  const child = spawn(executable, ['--config', config, '--parent-control'], {
    cwd: root, stdio: ['pipe', 'pipe', 'pipe'], env: { PRODUCT_DEVICE_FIXTURE_MASTER: master },
  });
  const output = createInterface({ input: child.stdout });
  const exited = once(child, 'exit');
  let audit = '';
  child.stderr.setEncoding('utf8').on('data', chunk => { audit = (audit + chunk).slice(-64 * 1024); });
  const ready = deadline(Promise.race([
    once(output, 'line').then(([line]) => {
      const match = /^Engine started: (http:\/\/127\.0\.0\.1:[0-9]+)$/.exec(line);
      assert.ok(match, 'engine startup must announce its isolated loopback listener');
      return match[1];
    }),
    exited.then(([code]) => { throw new Error(`Isolated engine exited before readiness (${code})`); }),
  ]), 'Rust listener');
  return {
    ready,
    audit: () => audit,
    async close() {
      child.stdin.end();
      try {
        const [code, signal] = await deadline(exited, 'Rust shutdown', 10_000);
        assert.equal(signal, null);
        assert.equal(code, 0);
      } finally {
        if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
        output.close();
      }
    },
  };
}

function isError(code, stage, certainty) {
  return error => {
    assert.equal(error.code, code);
    if (stage) assert.equal(error.dispatch_stage, stage);
    if (certainty) assert.equal(error.result_certainty, certainty);
    return true;
  };
}

async function smokeWsDevice() {
  const sdkEntry = pathToFileURL(artifact('PRODUCT_DEVICE_SDK_ENTRY'));
  const protocolEntry = pathToFileURL(createRequire(sdkEntry).resolve('@anywhere-x/device-protocol'));
  // The internal SDK modules allow the fixture to observe and alter receipts after Rust dispatch.
  const [sdk, { ReverseDeviceConnector, validateConnectionOptions }, { RustReverseRuntime },
    { DEVICE_PROTOCOL_VERSION, DEVICE_ENDPOINT_ROUTES, canonicalJson }] = await Promise.all([
    import(sdkEntry), import(new URL('reverse-device.js', sdkEntry)),
    import(new URL('rust-reverse-runtime.js', sdkEntry)), import(protocolEntry),
  ]);
  const executable = artifact('PRODUCT_DEVICE_ENGINE_BIN');
  const executablePath = artifact('PRODUCT_DEVICE_RUST_DEVICE_BIN');
  const root = await realpath(await mkdtemp(join(tmpdir(), 'engine-product-device-')));
  const workspaceRoot = join(root, 'workspace');
  const sibling = join(root, 'sibling.txt');
  const config = join(root, 'engine.json');
  const master = randomBytes(32).toString('base64');
  const credential = randomBytes(32).toString('base64url');
  const dispatched = [];
  let engine, bridge;
  try {
    await mkdir(workspaceRoot);
    await writeFile(sibling, 'synthetic sibling');
    const big = join(workspaceRoot, 'large.bin');
    const largeFileSize = 100 * 1024 * 1024;
    await writeFile(big, Buffer.from([99]));
    await truncate(big, largeFileSize);
    await writeFile(config, JSON.stringify({
      server: { deployment_mode: 'single', host: '127.0.0.1', port: 0, local_devices: 'deny',
        master_keys: { active: 'fixture', keys: [{ kid: 'fixture', key: '${PRODUCT_DEVICE_FIXTURE_MASTER}' }] } },
      auth: { allow_product_registration: true },
      components: { store: { type: 'sqlite', config: { path: join(root, 'engine.db') } }, message_bus: { type: 'in_process' } },
    }));
    engine = startEngine(executable, config, root, master);
    const baseUrl = await engine.ready;
    const anonymous = new sdk.AnywhereClient({ baseUrl, auth: sdk.noAuth() });
    const registration = await anonymous.registerProduct({ name: 'Synthetic Anywhere WS product' });
    const tokenFor = entry => sdk.signProductJwt({
      privateKeyPem: entry.private_key_pem, productId: entry.product_id,
      productAuthVersion: '1', productKeyVersion: '1',
    });
    const originalToken = tokenFor(registration);
    const client = new sdk.AnywhereClient({ baseUrl, auth: sdk.bearerAuth(originalToken), authorizationContextId: CTX });
    const encrypted = sdk.sealValue(credential, (await anonymous.transportKey()).public_key_pem);
    const nativeRoot = parse(workspaceRoot).root;
    const options = {
      deviceId: 'isolated-rust-device', credential, executablePath,
      enablePty: false,
      scope: { operations: ['capabilities', 'file.list', 'file.stat', 'file.read', 'file.write',
        'file.mkdir', 'file.delete', 'file.move', 'exec'], read_roots: [nativeRoot], write_roots: [nativeRoot],
        deny_roots: [], allow_unsandboxed: false },
      stdioMcp: { cwd: workspaceRoot, grants: [createHash('sha256')
        .update(canonicalJson(['unused-stdio-fixture', ['/usr/bin/true'], []])).digest('hex')] },
      connectUrl: baseUrl.replace(/^http:/, 'ws:') + DEVICE_ENDPOINT_ROUTES.connect.path,
      getProductToken: () => originalToken,
      onEndpoint: () => {},
    };
    const url = validateConnectionOptions(options, 'Invalid product Device smoke connection');
    const runtime = new RustReverseRuntime(options);
    const dispatch = runtime.dispatch.bind(runtime);
    let expectedCaller = registration.product_id;
    runtime.dispatch = async (request, transport) => {
      const auth = request.authorization.auth_context;
      assert.deepEqual(auth, { kind: 'direct_device', authorization_context_id: CTX,
        product_id: expectedCaller, product_auth_version: '1', product_key_version: '1' });
      dispatched.push({ operation: request.operation, mutation: request.params.file_mutation?.action,
        path: request.params.file_mutation?.path ?? request.params.path, request_id: request.request_id,
        probesSandbox: request.operation === 'capabilities' && request.params.probe_sandbox === true });
      const result = await dispatch(request, transport);
      if (request.operation === 'file.write' && request.params.path === 'photos/bad-receipt.png') {
        assert.equal(result.state, 'completed');
        return { ...result, result: { ...result.result, content_hash: '0'.repeat(64) } };
      }
      if (request.operation === 'file.write' && request.params.path === 'photos/wrong-fingerprint.png') {
        assert.equal(result.state, 'completed');
        return { ...result, request_fingerprint: '0'.repeat(64) };
      }
      if (request.operation === 'file.write' && request.params.path === 'photos/missing-receipt.png') {
        assert.equal(result.state, 'completed');
        throw new Error('Synthetic lost reply after publication');
      }
      if (request.operation === 'file.write' && request.params.path === 'photos/revoked.png') {
        assert.equal(result.state, 'completed');
        await anonymous.registerProduct({ name: 'Rotated fixture key', product_id: registration.product_id });
      }
      return result;
    };
    bridge = new ReverseDeviceConnector(options, url, runtime);
    const connected = await deadline(bridge.start(), 'authenticated reverse WS');
    // Pairing is by the protocol version (DV-26): the identity states it and names no digest.
    assert.equal((await bridge.identity()).protocol_version, DEVICE_PROTOCOL_VERSION);
    assert.equal((await bridge.identity()).contract_digest, undefined);
    const workspace = { id: 'ws-isolated-rust', path: workspaceRoot,
      device: { id: 'rust-device-ref', type: 'ws', root: workspaceRoot, endpoint: connected.endpoint, token: encrypted } };
    const selected = client.wsDevice(workspace);
    const facts = await selected.capabilities();
    assert.deepEqual(dispatched.map(event => event.operation), ['capabilities']);
    assert.equal(facts.device_id, connected.deviceId);
    assert.equal(facts.runtime_instance_id, connected.runtimeInstanceId);
    assert.equal(facts.protocol_version, DEVICE_PROTOCOL_VERSION);
    assert.equal(facts.contract_digest, undefined);
    assert.equal(facts.file_create_new, true);
    const full = await client.probeDevice(workspace);
    assert.equal(full.reachable, true);
    assert.equal(full.root, workspaceRoot);
    assert.equal(full.system_info.os, facts.os);
    assert.ok(full.system_info.shell, 'Run Device reports its selected shell');
    if (process.platform === 'win32') {
      assert.match(full.system_info.shell, /(?:powershell|pwsh)\.exe$/i);
    }

    assert.deepEqual(await selected.files.mkdir('photos'), { status: 'created' });
    assert.deepEqual(await selected.files.mkdir('photos'), { status: 'created' });
    const requestId = 'explicit-creation';
    const saved = await selected.files.write('photos/pixel.png', PNG, { createNew: true, requestId });
    assert.equal(saved.size, PNG.length);
    assert.equal(saved.content_hash, createHash('sha256').update(PNG).digest('hex'));
    await assert.rejects(selected.files.write('photos/pixel.png', Buffer.from([8]), { createNew: true, requestId }),
      isError('FILE_CONFLICT', 'sent', 'not_executed'));
    assert.deepEqual(await readFile(join(workspaceRoot, 'photos/pixel.png')), PNG);
    assert.equal(dispatched.filter(e => e.operation === 'file.write' && e.path === 'photos/pixel.png').length, 2);
    const regular = Buffer.concat([PNG, Buffer.from([0, 255])]);
    const overwritten = await selected.files.write('photos/pixel.png', regular);
    assert.equal(overwritten.size, regular.length);
    const list = await selected.files.list('photos');
    assert.deepEqual(list.entries.map(entry => entry.name), ['pixel.png']);
    assert.equal((await selected.files.stat('photos/pixel.png', { withHash: true })).content_hash, overwritten.content_hash);
    const stats = await client.filesStat(workspace, ['photos/pixel.png', 'photos/missing.png', '../sibling.txt'], true);
    assert.deepEqual(stats.results.map(item => [item.path, item.ok, item.stat?.exists]), [
      ['photos/pixel.png', true, true], ['photos/missing.png', true, false], ['../sibling.txt', true, true],
    ]);
    assert.equal(stats.results[2].stat.resolved_path, sibling);
    const mixed = await client.filesList(workspace, ['photos', 'missing-dir', '.']);
    assert.deepEqual(mixed.results.map(item => [item.path, item.ok, item.error]), [
      ['photos', true, undefined], ['missing-dir', false, 'PATH_NOT_FOUND'], ['.', true, undefined],
    ]);
    const range = await selected.files.read('photos/pixel.png', { offset: 7, length: 19 });
    assert.equal(range.size, regular.length);
    assert.deepEqual(Buffer.from(range.bytes), regular.subarray(7, 26));
    assert.equal((await selected.files.read('photos/pixel.png', { offset: regular.length + 2 })).bytes.length, 0);
    const large = await client.filesRead(workspace, 'large.bin');
    assert.equal(large.fileSize, largeFileSize);
    assert.equal(large.bytes.length, READ_MAX);
    assert.equal(large.bytes[0], 99);
    await assert.rejects(selected.files.read('photos'), isError('NOT_A_FILE'));
    await assert.rejects(selected.files.mkdir('photos/pixel.png'), isError('PATH_EXISTS', 'sent', 'not_executed'));
    await assert.rejects(selected.files.move('photos/absent.png', 'photos/moved.png'),
      isError('PATH_NOT_FOUND', 'sent', 'not_executed'));
    await assert.rejects(selected.files.move('photos/pixel.png', 'large.bin'),
      isError('PATH_EXISTS', 'sent', 'not_executed'));
    assert.deepEqual(await readFile(join(workspaceRoot, 'photos/pixel.png')), regular);
    assert.equal((await selected.files.move('photos/pixel.png', 'photos/moved.png')).status, 'moved');
    assert.deepEqual(await selected.files.delete('photos/moved.png'), { deleted: true });
    assert.deepEqual(await selected.files.delete('photos/moved.png'), { deleted: false });
    const disposableRoot = join(workspaceRoot, 'disposable');
    const disposable = client.wsDevice({ ...workspace, path: disposableRoot,
      device: { ...workspace.device, root: disposableRoot } });
    await disposable.files.write('generated/nested/pixel.png', PNG);
    assert.deepEqual(await readFile(join(disposableRoot, 'generated/nested/pixel.png')), PNG);
    assert.deepEqual(await disposable.files.delete(disposableRoot), { deleted: true });
    assert.equal((await disposable.files.stat(disposableRoot)).exists, false);
    assert.equal((await disposable.capabilities()).runtime_instance_id, facts.runtime_instance_id);
    const canaryCommand = process.platform === 'win32'
      ? ["Set-Content -LiteralPath 'canary.txt' -Value 'inside' -ErrorAction Stop",
          "try { Set-Content -LiteralPath '../blocked.txt' -Value 'outside' -ErrorAction Stop; exit 41 } catch {}",
          "Write-Host -NoNewline 'fixture-command-output'"].join('; ')
      : 'printf "fixture-command-output"';
    const writable = ['photos'];
    if (process.platform === 'win32') {
      assert.equal(facts.sandbox, 'none', 'ordinary discovery leaves sandbox verification cold');
      assert.ok(isAbsolute(facts.directories.tmp));
      writable.push(facts.directories.tmp);
      assert.equal(dispatched.filter(event => event.probesSandbox).length, 0);
    }
    const execOptions = { cwd: 'photos', timeoutMs: 5_000,
      apply_sandbox: true, outside_sandbox: false, sandbox_paths: { writable } };
    const expected = { exit_code: 0, output: 'fixture-command-output', truncated: false, timed_out: false };
    assert.deepEqual(await selected.exec(canaryCommand, execOptions), expected);
    if (process.platform === 'win32') {
      assert.equal((await readFile(join(workspaceRoot, 'photos', 'canary.txt'), 'utf8')).trim(), 'inside');
      await assert.rejects(readFile(join(workspaceRoot, 'blocked.txt')), { code: 'ENOENT' });
      assert.equal((await selected.capabilities()).sandbox, 'windows-acl-write');
      assert.equal(dispatched.filter(event => event.probesSandbox).length, 1);
      assert.deepEqual(await selected.exec(canaryCommand, execOptions), expected);
      assert.equal(dispatched.filter(event => event.probesSandbox).length, 1, 'verified Device sandbox is reused');

      // Use the same command from the Device root. Dot grants that root, and
      // the command's parent-relative write must still be denied.
      assert.deepEqual(await selected.exec(canaryCommand, { ...execOptions, cwd: workspaceRoot,
        sandbox_paths: { writable: ['.', facts.directories.tmp] } }), expected);
      assert.equal((await readFile(join(workspaceRoot, 'canary.txt'), 'utf8')).trim(), 'inside');
      await assert.rejects(readFile(join(root, 'blocked.txt')), { code: 'ENOENT' });
    }

    const post = (path, body, token = originalToken) => fetch(`${baseUrl}${path}`, {
      method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
      body: JSON.stringify({ authorization_context_id: CTX, ...body }),
    });
    const local = await post('/v1/devices/probe', { workspace: { ...workspace,
      device: { id: 'local-fixture', type: 'local', root: workspaceRoot } } });
    assert.equal(local.status, 400);
    assert.equal((await local.json()).error, 'DEVICE_UNSUPPORTED');
    const plaintext = await post('/v1/devices/probe', { workspace: { ...workspace, device: { ...workspace.device, token: credential } } });
    assert.equal(plaintext.status, 400);
    assert.equal((await plaintext.json()).error, 'INVALID_ARGUMENT');
    const foreignRegistration = await anonymous.registerProduct({ name: 'Unrelated synthetic product' });
    const otherToken = tokenFor(foreignRegistration);
    const otherClient = new sdk.AnywhereClient({ baseUrl, auth: sdk.bearerAuth(otherToken), authorizationContextId: CTX });
    const alias = { ...workspace, device: { ...workspace.device, id: 'second-reference' } };
    expectedCaller = foreignRegistration.product_id;
    const shared = await otherClient.wsDevice(alias).capabilities();
    assert.equal(shared.runtime_instance_id, facts.runtime_instance_id);
    const wrong = sdk.sealValue('different-operation-credential', (await anonymous.transportKey()).public_key_pem);
    const denied = await post('/v1/devices/probe', { workspace: { ...alias, device: { ...alias.device, token: wrong } },
      capabilities_only: true }, otherToken);
    assert.equal((await denied.json()).reachable, false);
    await anonymous.registerProduct({ name: 'Rotated second product', product_id: foreignRegistration.product_id });
    const beforeRevoked = dispatched.length;
    const revoked = await post('/v1/devices/probe', { workspace: alias, capabilities_only: true }, otherToken);
    assert.equal(revoked.status, 401);
    assert.equal(dispatched.length, beforeRevoked);
    expectedCaller = registration.product_id;
    assert.equal((await selected.capabilities()).runtime_instance_id, facts.runtime_instance_id);

    const rejectedMetadata = {
      caller: 'synthetic-unverified-caller', path: 'photos/invalid-audit-field',
      request_id: 'synthetic-unverified-request',
    };
    const beforeRejected = dispatched.length;
    const rejectedMkdir = await post('/v1/devices/files/mkdir', { workspace, ...rejectedMetadata });
    assert.equal(rejectedMkdir.status, 400);
    assert.equal((await rejectedMkdir.json()).error, 'INVALID_ARGUMENT');
    for (const old of [{ expected_hash: '0'.repeat(64) }, { overwrite: true }, { createNew: true }]) {
      const form = new FormData();
      form.append('meta', JSON.stringify({ workspace, authorization_context_id: CTX,
        path: 'photos/legacy.png', request_id: 'legacy-fixture', ...old }));
      form.append('content', new Blob([PNG]), 'legacy.png');
      const reply = await fetch(`${baseUrl}/v1/devices/files/write`, {
        method: 'POST', headers: { Authorization: `Bearer ${originalToken}` }, body: form,
      });
      assert.equal(reply.status, 400);
      const body = await reply.json();
      assert.equal(body.error, 'INVALID_ARGUMENT');
      assert.equal(body.dispatch_stage, 'not_sent');
      assert.equal(body.result_certainty, 'not_executed');
    }
    assert.equal(dispatched.length, beforeRejected);

    // Accepted by the public multipart limit. Base64 takes this over the actual 32 MiB WS frame limit.
    const overWire = 'photos/over-wire.png';
    await assert.rejects(selected.files.write(overWire, Buffer.alloc(25 * 1024 * 1024, 7)),
      isError('PAYLOAD_TOO_LARGE', 'not_sent', 'not_executed'));
    assert.equal(dispatched.filter(e => e.operation === 'file.write' && e.path === overWire).length, 0);
    await assert.rejects(readFile(join(workspaceRoot, overWire)), { code: 'ENOENT' });

    for (const target of ['photos/bad-receipt.png', 'photos/wrong-fingerprint.png', 'photos/missing-receipt.png', 'photos/revoked.png']) {
      await assert.rejects(selected.files.write(target, PNG), isError('RESULT_UNKNOWN', 'sent', 'unknown'));
      assert.deepEqual(await readFile(join(workspaceRoot, target)), PNG);
      assert.equal(dispatched.filter(e => e.operation === 'file.write' && e.path === target).length, 1);
    }
    await assert.rejects(selected.capabilities(), isError('UNAUTHORIZED'));
    const db = new DatabaseSync(join(root, 'engine.db'), { readOnly: true });
    try {
      for (const table of ['journal', 'inbox', 'view_agent']) {
        assert.equal(db.prepare(`SELECT count(*) AS count FROM ${table}`).get().count, 0);
      }
    } finally { db.close(); }
    const audit = engine.audit();
    const operations = audit.split('\n').filter(line => line.startsWith('{')).map(line => JSON.parse(line))
      .filter(entry => entry.caller === registration.product_id);
    const rejected = operations.filter(entry => entry.result === 'INVALID_ARGUMENT');
    const accepted = operations.filter(entry => entry.result !== 'INVALID_ARGUMENT');
    assert.ok(accepted.some(entry => entry.op === 'write' && entry.path === 'photos/bad-receipt.png' && entry.result === 'RESULT_UNKNOWN'));
    assert.ok(accepted.some(entry => entry.op === 'exec' && entry.path === 'photos' && entry.result === 'ok'));
    assert.ok(accepted.every(entry => Object.keys(entry).sort().join() === 'caller,device,op,path,request_id,result'));
    for (const op of ['mkdir', 'delete']) {
      const calls = dispatched.filter(entry => entry.operation === "exec" && entry.mutation === op);
      const logged = accepted.filter(entry => entry.op === op);
      assert.ok(calls.length > 1);
      assert.deepEqual(logged.map(({ path, request_id }) => [path, request_id]),
        calls.map(({ path, request_id }) => [path, request_id]));
      assert.equal(new Set(logged.map(entry => entry.request_id)).size, calls.length);
      assert.ok(logged.every(entry => /^product-[0-9a-f]{32}$/.test(entry.request_id)));
    }
    const invalidMkdir = rejected.filter(entry => entry.op === 'mkdir');
    assert.equal(invalidMkdir.length, 1);
    assert.deepEqual(Object.keys(invalidMkdir[0]).sort(), ['caller', 'op', 'request_id', 'result']);
    assert.match(invalidMkdir[0].request_id, /^product-[0-9a-f]{32}$/);
    assert.ok(!dispatched.some(entry => entry.request_id === invalidMkdir[0].request_id));
    const invalidWrites = rejected.filter(entry => entry.op === 'write');
    assert.equal(invalidWrites.length, 3);
    assert.ok(invalidWrites.every(entry => Object.keys(entry).sort().join() === 'caller,op,result'));
    for (const secret of [master, credential, originalToken, encrypted.$enc, canaryCommand, 'fixture-command-output',
      PNG.toString('base64'), ...Object.values(rejectedMetadata), 'photos/legacy.png', 'legacy-fixture']) {
      assert.equal(audit.includes(secret), false, 'audit must contain only the contracted operation metadata');
    }
  } finally {
    try { await bridge?.close(); }
    finally {
      try { await engine?.close(); }
      finally { await rm(root, { recursive: true, force: true }); }
    }
  }
}

test('SDK WS preserves explicit mutation evidence from the Rust Device', { timeout: 120_000 }, smokeWsDevice);

test('product routing respects the installed Local runtime and its read-only scope', { timeout: 60_000 }, async () => {
  const sdk = await import(pathToFileURL(artifact('PRODUCT_DEVICE_SDK_ENTRY')).href);
  const executable = artifact('PRODUCT_DEVICE_ENGINE_BIN');
  const root = await realpath(await mkdtemp(join(tmpdir(), 'engine-product-local-')));
  const workspaceRoot = join(root, 'workspace');
  const config = join(root, 'engine.json');
  const master = randomBytes(32).toString('base64');
  let engine;
  try {
    await mkdir(workspaceRoot);
    await writeFile(join(workspaceRoot, 'pixel.png'), PNG);
    await writeFile(join(root, 'outside.txt'), 'synthetic fixture outside the trusted scope');
    await writeFile(config, JSON.stringify({
      server: { deployment_mode: 'single', host: '127.0.0.1', port: 0, local_devices: 'allow',
        local_runtime: { device_executable: artifact('PRODUCT_DEVICE_RUST_DEVICE_BIN'), profile_dir: join(root, 'runtime-profile'), scope: {
          operations: ['file.stat', 'file.read'], read_roots: [workspaceRoot], write_roots: [],
          deny_roots: [], allow_unsandboxed: false,
        } },
        master_keys: { active: 'fixture', keys: [{ kid: 'fixture', key: '${PRODUCT_DEVICE_FIXTURE_MASTER}' }] } },
      auth: { allow_product_registration: true },
      components: { store: { type: 'sqlite', config: { path: join(root, 'engine.db') } }, message_bus: { type: 'in_process' } },
    }));
    engine = startEngine(executable, config, root, master);
    const baseUrl = await engine.ready;
    const anonymous = new sdk.AnywhereClient({ baseUrl, auth: sdk.noAuth() });
    const registration = await anonymous.registerProduct({ name: 'Synthetic read-only Local product' });
    const token = sdk.signProductJwt({ privateKeyPem: registration.private_key_pem,
      productId: registration.product_id, productAuthVersion: '1', productKeyVersion: '1' });
    const client = new sdk.AnywhereClient({ baseUrl, auth: sdk.bearerAuth(token), authorizationContextId: CTX });
    const identity = await client.productIdentity({ productId: registration.product_id });
    assert.deepEqual(identity.local_devices, { allowed: true, runtime_bound: true, available: true });
    const workspace = { id: 'fixture-read-only-local', path: workspaceRoot,
      device: { id: 'fixture-local-ref', type: 'local', root: workspaceRoot } };
    const probe = await client.probeDevice(workspace);
    assert.equal(probe.reachable, true);
    assert.equal(Object.hasOwn(probe.capabilities, 'kind'), false);
    assert.equal(probe.capabilities.file_create_new, false);
    assert.equal(probe.system_info.shell, probe.capabilities.shell);
    const local = await client.filesStat(workspace, ['pixel.png']);
    assert.equal(local.results[0].stat.size, PNG.length);
    const result = await client.filesRead(workspace, 'pixel.png');
    assert.deepEqual(Buffer.from(result.bytes), PNG);
    await assert.rejects(client.filesRead(workspace, '../outside.txt'), isError('PERMISSION_DENIED'));
    await assert.rejects(client.filesWrite(workspace, 'pixel.png', Buffer.from([1, 2, 3])),
      isError('DEVICE_UNSUPPORTED', 'not_sent', 'not_executed'));
    await assert.rejects(client.exec(workspace, { command: 'printf "fixture-local"' }),
      isError('DEVICE_UNSUPPORTED', 'not_sent', 'not_executed'));
    assert.deepEqual(await readFile(join(workspaceRoot, 'pixel.png')), PNG);
  } finally {
    try { await engine?.close(); }
    finally { await rm(root, { recursive: true, force: true }); }
  }
});
