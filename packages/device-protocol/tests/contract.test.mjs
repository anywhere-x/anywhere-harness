import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { Ajv2020 } from 'ajv/dist/2020.js';
import addFormats from 'ajv-formats';

test('product registration accepts only product-tenant identity and rejects user policy fields', () => {
  const schema = JSON.parse(readFileSync(new URL('../../../semantic/specs/04-device/contracts/device-authorization.schema.json', import.meta.url)));
  const identity = JSON.parse(readFileSync(new URL('../../../semantic/specs/05-sdk/contracts/deployment-identity.schema.json', import.meta.url)));
  const ajv = new Ajv2020({ strict: false });
  addFormats(ajv);
  ajv.addSchema(identity);
  ajv.addSchema(schema);
  const validate = ajv.compile({ $ref: schema.$id + '#/$defs/product_record' });
  const product = { product_id: 'product', name: 'Product', status: 'enabled',
    product_auth_version: '1', product_key_version: '1', public_key_fingerprint: 'a'.repeat(64) };
  assert.equal(validate(product), true, JSON.stringify(validate.errors));
  for (const policy of [{ subject_mode: 'trusted_service' }, { subject_mode: 'fixed_user', bound_user_id: 'user' }, { bound_user_id: 'user' }]) {
    assert.equal(validate({ ...product, ...policy }), false, 'user policy must not enter product registration');
  }
});

test('DEV-004: the formal device contract covers every operation request and result', () => {
  const schema = JSON.parse(readFileSync(new URL('../../../semantic/specs/04-device/contracts/device-operations.schema.json', import.meta.url)));
  assert.equal(schema.$id, 'https://anywhere.invalid/device/device-operations.schema.json');
  assert.equal(schema.$defs.request.properties.protocol_version.const, 1);
  const operations = schema.$defs.operation.enum;
  assert.equal(operations.length, 25);
  for (const [name, field] of [['request', 'params'], ['response', 'result']]) {
    const covered = schema.$defs[name].allOf.filter(c => c.then?.properties?.[field]).flatMap(c => c.if.properties.operation.enum ?? [c.if.properties.operation.const]);
    assert.deepEqual(covered.sort(), [...operations].sort());
  }
});

test('DV-32: foreground observation has bounded cursors and keeps its key out of receipts', () => {
  const schema = JSON.parse(readFileSync(new URL('../../../semantic/specs/04-device/contracts/device-operations.schema.json', import.meta.url)));
  const auth = JSON.parse(readFileSync(new URL('../../../semantic/specs/04-device/contracts/device-authorization.schema.json', import.meta.url)));
  const identity = JSON.parse(readFileSync(new URL('../../../semantic/specs/05-sdk/contracts/deployment-identity.schema.json', import.meta.url)));
  const ajv = new Ajv2020({ strict: false });
  addFormats(ajv);
  for (const entry of [identity, auth, schema]) ajv.addSchema(entry);
  const params = ajv.compile({ $ref: schema.$id + '#/$defs/exec_log_params' });
  const result = ajv.compile({ $ref: schema.$id + '#/$defs/exec_log_result' });
  const request = { original_request_id: 'fixture', output_observation_key: '1'.repeat(64), offset: 0, max_bytes: 8192, wait_ms: 5000 };
  assert.equal(params(request), true, JSON.stringify(params.errors));
  for (const invalid of [{ offset: -1 }, { max_bytes: 8193 }, { wait_ms: 5001 }, { output_observation_key: 'guess' }]) {
    assert.equal(params({ ...request, ...invalid }), false);
  }
  const receipt = { original_request_id: 'fixture', status: 'active', base_offset: 3, next_offset: 4, data_b64: 'Yg==' };
  assert.equal(result(receipt), true, JSON.stringify(result.errors));
  assert.equal(result({ ...receipt, status: 'unavailable' }), false);
  assert.equal(result({ ...receipt, output_observation_key: request.output_observation_key }), false);
});
