import test from 'node:test';
import assert from 'node:assert/strict';
import { assertDeviceRequestV11, assertDeviceFactsV11, normalizeDevicePolicy, DEVICE_CONTRACT_DIGEST } from '../dist/v11.js';

// Policy wire shapes the Engine may put on an `exec` request, checked against the authoritative
// Device v11 contract. Which shape is sent is the Engine's decision (PM-23 / DV-09..12); this file only
// proves the contract admits exactly these shapes and refuses the malformed neighbours, so no producer
// has to guess whether omitting `sandbox_paths` is legal (it is) or whether flags may be contradictory.

const auth = { stage: 'device_dispatch', transport: 'http',
  auth_context: { kind: 'agent_session', product_id: 'product', product_auth_version: '7', product_key_version: '3', session_id: 's', agent_id: 'a' },
  device_auth: { scheme: 'bearer', credential: 'TEST_ONLY' } };
const exec = (policy) => ({ protocol_version: 11, device_id: 'test-device', runtime_instance_id: 'instance', request_id: 'r',
  operation: 'exec', authorization: auth, admission_clock_id: 'clock', admission_sample_id: 'sample',
  admission_deadline_at: '2030-01-01T00:00:30.000Z',
  params: { root: '/tmp/fixture', cwd: '/tmp/fixture', command: 'true', timeout_ms: 1000, max_output_bytes: 10,
    background_on_budget: true, policy } });
const sandbox = (extra = {}) => ({ seatbelt: 'seatbelt', bubblewrap: 'bubblewrap', 'windows-acl-write': 'windows-acl-write', none: 'none', ...extra });
const facts = (sandboxValue, shell) => ({ protocol_version: 11, contract_digest: DEVICE_CONTRACT_DIGEST, device_id: 'test-device',
  runtime_instance_id: 'instance', runtime_version: '11.0.0', os: 'posix', arch: 'fixture', shell, shell_syntax: 'posix',
  directories: {}, directory_status: { home: 'missing', tmp: 'missing', desktop: 'missing', downloads: 'missing', documents: 'missing', pictures: 'missing', music: 'missing', movies: 'missing' },
  sandbox: sandboxValue, sandbox_reason: 'fixture', scan_no_follow_symlinks: true,
  request_dedupe: false, admission_clock: { domain: 'device_runtime_monotonic', clock_id: 'clock', sample_id: 'sample', runtime_instance_id: 'instance',
    probe_request_id: 'p', device_sent_at: '2030-01-01T00:00:00.000Z', sample_expires_at: '2030-01-01T00:05:30.000Z', precision_ms: 1,
    max_rate_error_ppm: 1000, default_admission_horizon_ms: 30000, max_admission_horizon_ms: 300000 } });

// The two shapes a command's own boundary produces. Both are complete v11 policies on their own.
const UNSANDBOXED = { apply_sandbox: false, outside_sandbox: false };
const RESTRICTED = { apply_sandbox: true, outside_sandbox: false,
  sandbox_paths: { writable: ['/tmp/fixture'], write_denied: ['/tmp/fixture/hidden'], read_denied: ['/tmp/fixture/private'] } };

test('DV-09/PM-23: the no-policy wire is exactly two false flags with no sandbox_paths, and the contract accepts it as-is', () => {
  assert.deepEqual(normalizeDevicePolicy({ apply_sandbox: false, outside_sandbox: false }), UNSANDBOXED);
  assert.doesNotThrow(() => assertDeviceRequestV11(exec(UNSANDBOXED)));
  // `sandbox_paths` is optional on the contract; a producer must not be forced to send an empty object.
  assert.equal(Object.hasOwn(UNSANDBOXED, 'sandbox_paths'), false);
  assert.deepEqual(normalizeDevicePolicy({}), UNSANDBOXED, 'the contract default is the same no-policy shape');
});

test('DV-09/PM-23: the bounded wire carries apply_sandbox, outside_sandbox:false and the full path lists', () => {
  assert.deepEqual(normalizeDevicePolicy(RESTRICTED), RESTRICTED);
  assert.doesNotThrow(() => assertDeviceRequestV11(exec(RESTRICTED)));
  // A list may be empty but the two flags are still required (Device v11 made `policy` mandatory).
  assert.doesNotThrow(() => assertDeviceRequestV11(exec({ apply_sandbox: true, outside_sandbox: false })));
  assert.throws(() => assertDeviceRequestV11(exec({ apply_sandbox: true })), { code: 'INVALID_ARGUMENT' });
  const { policy: _omitted, ...withoutPolicy } = exec(UNSANDBOXED).params;
  assert.throws(() => assertDeviceRequestV11({ ...exec(UNSANDBOXED), params: withoutPolicy }), { code: 'INVALID_ARGUMENT' },
    'policy is mandatory: a producer cannot drop it and let the device default it');
});

test('DV-09/PM-23: the contract refuses the malformed neighbours so a device never has to interpret them', () => {
  for (const policy of [
    { apply_sandbox: 'false', outside_sandbox: false },
    { apply_sandbox: false, outside_sandbox: false, sandbox_paths: { writable: '/tmp' } },
    { apply_sandbox: false, outside_sandbox: false, sandbox_paths: { writable: ['/tmp'], unexpected: [] } },
    { apply_sandbox: true, outside_sandbox: false, sandbox_paths: { writable: ['/tmp'], read_allow: ['/'] } },
    { apply_sandbox: true, outside_sandbox: 'false' },
  ]) {
    assert.throws(() => assertDeviceRequestV11(exec(policy)), { code: 'INVALID_ARGUMENT' }, JSON.stringify(policy));
  }
});

test('DV-02/DV-09: sandbox capability and Shell are independent facts — `none` does not imply an unavailable shell', () => {
  // A device may execute commands and still report no sandbox: the two fields say different things.
  assert.doesNotThrow(() => assertDeviceFactsV11(facts('none', '/bin/sh')));
  assert.doesNotThrow(() => assertDeviceFactsV11(facts('seatbelt', '/bin/sh')));
  // No shell is how a device says it cannot run commands; `sandbox` is not consulted for that.
  assert.doesNotThrow(() => assertDeviceFactsV11(facts('none', '')));
  assert.throws(() => assertDeviceFactsV11(facts('unknown-sandbox', '/bin/sh')), { code: 'DEVICE_PROTOCOL_INCOMPATIBLE' });
  assert.throws(() => assertDeviceFactsV11(facts('seatbelt', 42)), { code: 'DEVICE_PROTOCOL_INCOMPATIBLE' });
});

test('DV-09: a windows-acl-write device must declare its partial enforcement; other mechanisms may omit sandbox_features', () => {
  const features = { read_deny: false, write_deny: false, multiple_write_roots: true, enforcement: 'partial' };
  assert.throws(() => assertDeviceFactsV11(facts('windows-acl-write', 'powershell')), { code: 'DEVICE_PROTOCOL_INCOMPATIBLE' },
    'windows-acl-write without sandbox_features must be refused, not assumed from the OS');
  assert.doesNotThrow(() => assertDeviceFactsV11({ ...facts('windows-acl-write', 'powershell'), sandbox_features: features }));
  assert.throws(() => assertDeviceFactsV11({ ...facts('windows-acl-write', 'powershell'), sandbox_features: { ...features, write_deny: true } }),
    { code: 'DEVICE_PROTOCOL_INCOMPATIBLE' });
  assert.doesNotThrow(() => assertDeviceFactsV11(facts('seatbelt', '/bin/sh')), 'other mechanisms need no sandbox_features');
});
