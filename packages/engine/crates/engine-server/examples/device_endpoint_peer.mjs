// Real Rust DeviceExecutor producer for the isolated Rust broker example, connected over the
// Node-hosted reverse WS bridge. Control uses private pipes.
import assert from 'node:assert/strict';
import { createPublicKey } from 'node:crypto';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath, pathToFileURL } from 'node:url';

function artifact(directory, defaultPath, file) {
  return directory ? pathToFileURL(resolve(directory, file)) : new URL(defaultPath, import.meta.url);
}
// Use the SDK's internal connector and Rust adapter to inject faults after real Device dispatch.
// Both modules come from the same SDK dist and share one IpcError class.
const bridgeFile = artifact(process.env.ANYWHERE_REVERSE_FIXTURE_SDK_DIST, '../../../../sdk-typescript/dist/reverse-device.js', 'reverse-device.js');
const runtimeFile = artifact(process.env.ANYWHERE_REVERSE_FIXTURE_SDK_DIST, '../../../../sdk-typescript/dist/rust-reverse-runtime.js', 'rust-reverse-runtime.js');
const sdkFile = artifact(process.env.ANYWHERE_REVERSE_FIXTURE_SDK_DIST, '../../../../sdk-typescript/dist/product-auth.js', 'product-auth.js');
const protocolFile = pathToFileURL(createRequire(bridgeFile).resolve('@anywhere-x/device-protocol/v11'));
const [{ ReverseDeviceConnector, validateConnectionOptions }, { RustReverseRuntime },
  { DEVICE_ENDPOINT_ROUTES, makeAdmissionFields }, { generateKeyPair, sealValue, signJwt }] =
  await Promise.all([import(bridgeFile), import(runtimeFile), import(protocolFile), import(sdkFile)]);
// The trusted Rust DeviceExecutor artifact. fileURLToPath keeps drive letters and %-escapes correct.
const executablePath = process.env.ANYWHERE_TEST_DEVICE_BIN
  ?? fileURLToPath(new URL('../../../../engine/target/debug/anywhere-device', import.meta.url));

const [a, b, root] = process.argv.slice(2);
const keys = generateKeyPair();
const productId = 'device-endpoint-fixture';
const getProductToken = () => signJwt(keys.privatePem, productId, { productAuthVersion: '1', productKeyVersion: '1' });
const emit = value => process.stdout.write(JSON.stringify(value) + '\n');
emit({ public_key: createPublicKey(keys.publicPem).export({ type: 'pkcs1', format: 'der' }).toString('base64') });

let credential;
let endpoint;
const connectors = [];
let lostReceipts = 0;

async function attach(ownerAddress) {
  const options = { deviceId: 'isolated-device', productId, credential, executablePath,
    scope: { operations: ['capabilities', 'file.stat', 'file.read', 'file.write'], read_roots: [root], write_roots: [root], deny_roots: [], allow_unsandboxed: false },
    connectUrl: `ws://${ownerAddress}${DEVICE_ENDPOINT_ROUTES.connect.path}`, endpoint, getProductToken,
    onEndpoint: binding => { endpoint = binding.endpoint; },
  };
  const url = validateConnectionOptions(options, 'Invalid device endpoint fixture connection');
  const runtime = new RustReverseRuntime(options);
  const dispatch = runtime.dispatch.bind(runtime);
  runtime.dispatch = async (request, transport) => {
    const context = request.authorization.auth_context;
    if (context.kind === 'agent_session') {
      assert.equal(request.authorization.stage, 'device_dispatch');
      assert.equal(request.authorization.transport, 'ws');
      assert.equal(context.product_id, productId);
      assert.equal(context.product_auth_version, '1');
      assert.equal(context.product_key_version, '1');
      assert.equal(context.session_id, 'runtime-session');
      assert.equal(context.agent_id, 'runtime-agent');
      assert.ok(request.authorization.device_auth.credential === credential);
    }
    const result = await dispatch(request, transport);
    const name = request.params.path?.split(/[\\/]/).pop();
    if (request.operation === 'file.write' && name === 'wrong-receipt.txt') {
      assert.equal(result.state, 'completed');
      return { ...result, result: { ...result.result, content_hash: '0'.repeat(64) } };
    }
    if (request.request_id === 'lose-receipt' || (request.operation === 'file.write' && name === 'runtime-lost.txt')) {
      assert.equal(result.state, 'completed');
      lostReceipts++;
      await connector.disconnect();
    }
    return result;
  };
  const connector = new ReverseDeviceConnector(options, url, runtime);
  connectors.push(connector);
  const { signal, ...connected } = await connector.start();
  return connected;
}

try {
  for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
    const { command, value } = JSON.parse(line);
    if (command === 'begin') {
      credential = value;
      emit(await attach(a));
    } else if (command === 'replace') {
      emit(await attach(b));
    } else if (command === 'disconnect-old') {
      await connectors[0].disconnect();
      emit({ detached: true });
    } else if (command === 'admission') {
      emit(makeAdmissionFields(value));
    } else if (command === 'seal-tool-token') {
      emit(sealValue(credential, value));
    } else if (command === 'bad-rpc-bearers') {
      const url = `http://${value}${DEVICE_ENDPOINT_ROUTES.dispatch.path}`;
      const statuses = [];
      for (const token of [getProductToken(), endpoint, credential]) {
        const response = await fetch(url, { method: 'POST', redirect: 'error', headers: {
          authorization: `Bearer ${token}`, 'content-type': 'application/json',
        }, body: '{}' });
        statuses.push(response.status);
        await response.arrayBuffer();
      }
      emit({ statuses });
    } else if (command === 'counts') {
      emit({ lostReceipts });
    } else if (command === 'end') {
      break;
    } else {
      assert.fail('Unknown fixture control event');
    }
  }
} finally {
  await Promise.all(connectors.map(connector => connector.close()));
}
