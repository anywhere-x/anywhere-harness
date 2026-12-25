import test from 'node:test';
import assert from 'node:assert/strict';
import { assertDeviceFactsV11, DEVICE_CONTRACT_DIGEST } from '../dist/v11.js';

function facts() {
  return {
    protocol_version: 11, contract_digest: DEVICE_CONTRACT_DIGEST,
    device_id: 'fixture', runtime_instance_id: 'instance', runtime_version: 'fixture',
    os: 'darwin', arch: 'arm64', shell: '',
    directories: { home: '/fixture' },
    directory_status: {
      home: 'available', tmp: 'unknown', desktop: 'unknown', downloads: 'unknown',
      documents: 'unknown', pictures: 'unknown', music: 'unknown', movies: 'unknown',
    },
    sandbox: 'none', sandbox_reason: 'not verified', scan_no_follow_symlinks: true,
    request_dedupe: false,
    admission_clock: {
      domain: 'device_runtime_monotonic', clock_id: 'clock', sample_id: 'sample',
      runtime_instance_id: 'instance', probe_request_id: 'probe',
      device_sent_at: '2030-01-01T00:00:00.000Z', sample_expires_at: '2030-01-01T00:05:30.000Z',
      precision_ms: 1, max_rate_error_ppm: 1000,
      default_admission_horizon_ms: 30000, max_admission_horizon_ms: 300000,
    },
  };
}

const INCOMPATIBLE = { code: 'DEVICE_PROTOCOL_INCOMPATIBLE' };

test('Device handshake accepts environment facts without a device kind', () => {
  const environment = facts();
  assert.doesNotThrow(() => assertDeviceFactsV11(environment));
  assert.throws(() => assertDeviceFactsV11({ ...environment, kind: 'file' }), INCOMPATIBLE);
});

test('Device handshake omits the operation extension list', () => {
  const environment = facts();
  assert.doesNotThrow(() => assertDeviceFactsV11(environment));
  assert.throws(() => assertDeviceFactsV11({ ...environment, extensions: ['exec.log'] }), INCOMPATIBLE);
});

test('DEV-005: bearer caps may declare a public credential record; Local does not invent one', () => {
  const local = facts();
  assert.doesNotThrow(() => assertDeviceFactsV11(local));
  const record = {
    device_id: 'fixture', credential_id: 'issued-by-device', credential_version: '1',
    authorization_subject_id: 'subject', policy_version: '1', status: 'active', expires_at: null,
  };
  assert.doesNotThrow(() => assertDeviceFactsV11({ ...local, credential_record: record }));
  assert.throws(() => assertDeviceFactsV11({ ...local, credential_record: { ...record, credential: 'SECRET_MUST_NOT_RETURN' } }), INCOMPATIBLE);
  assert.throws(() => assertDeviceFactsV11({ ...local, credential_record: { ...record, digest: 'INTERNAL_MUST_NOT_RETURN' } }), INCOMPATIBLE);
  assert.throws(() => assertDeviceFactsV11({ ...local, credential_record: { ...record, credential_version: 1 } }), INCOMPATIBLE);
});

test('directory facts pair each available status with a path and reject credential_directories', () => {
  const local = facts();
  assert.doesNotThrow(() => assertDeviceFactsV11(local));
  assert.throws(() => assertDeviceFactsV11({ ...local, directories: {} }), INCOMPATIBLE);
  assert.throws(() => assertDeviceFactsV11({
    ...local, directory_status: { ...local.directory_status, home: 'missing' },
  }), INCOMPATIBLE);
  for (const credential_directories of [{ status: 'available', paths: [] }, { status: 'error' }]) {
    assert.throws(() => assertDeviceFactsV11({ ...local, credential_directories }), INCOMPATIBLE);
  }
});

test('DV-09: Windows partial sandbox facts reject the retired credential deny flags', () => {
  const sandbox_features = {
    read_deny: false, write_deny: false, multiple_write_roots: true, enforcement: 'partial',
  };
  const windows = {
    ...facts(), os: 'windows', shell: 'powershell',
    directories: { home: 'C:\\fixture' }, sandbox: 'windows-acl-write', sandbox_features,
  };
  assert.doesNotThrow(() => assertDeviceFactsV11(windows));
  for (const key of ['credential_read_deny', 'credential_write_deny']) {
    assert.throws(() => assertDeviceFactsV11({
      ...windows, sandbox_features: { ...sandbox_features, [key]: false },
    }), INCOMPATIBLE, key);
  }
});
