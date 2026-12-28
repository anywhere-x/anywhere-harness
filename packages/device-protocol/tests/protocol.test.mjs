import test from 'node:test';
import assert from 'node:assert/strict';
import { DEVICE_PROTOCOL_VERSION, canonicalJson, parseDeviceJson, fingerprintProjection, requestFingerprint, assertDeviceRequest, assertDeviceResponse, assertDeviceIdentity, validateDeviceDefinition, DEVICE_HTTP_BINDING, deviceNowInterval, checkAdmissionInterval, makeAdmissionFields } from '../dist/index.js';
const auth={stage:'device_dispatch',transport:'http',auth_context:{kind:'direct_device',authorization_context_id:'choice'},device_auth:{scheme:'bearer',credential:'TEST_ONLY'}};
const request={protocol_version: DEVICE_PROTOCOL_VERSION,device_id:'test-device',runtime_instance_id:'instance',request_id:'r',operation:'exec',authorization:auth,admission_clock_id:'clock',admission_sample_id:'sample',admission_deadline_at:'2030-01-01T00:00:30.000Z',params:{root:'/tmp/fixture',cwd:'/tmp/fixture',command:'true',timeout_ms:1000,max_output_bytes:10,background_on_budget:true,policy:{apply_sandbox:false,outside_sandbox:false}}};
test('DEV-003: explicit non-secret identity and canonical HTTP binding are exported from the machine contract',()=>{
 const identity={protocol_version: DEVICE_PROTOCOL_VERSION,device_id:'test-device',runtime_instance_id:'instance'};
 assert.doesNotThrow(()=>assertDeviceIdentity(identity));
 assert.throws(()=>assertDeviceIdentity({...identity,credential:'TEST_ONLY'}));
 // Pairing is by version alone: a digest of the contract has no place on the wire, and the contract refuses it.
 assert.throws(()=>assertDeviceIdentity({...identity,contract_digest:'0'.repeat(64)}),{code:'DEVICE_PROTOCOL_INCOMPATIBLE'});
 assert.equal(DEVICE_HTTP_BINDING.request_path,'/v1/device');
 assert.equal(DEVICE_HTTP_BINDING.identity_path,'/v1/device/identity');
});
test('DEV-004: exact request accepts the current protocol and rejects an older one/missing auth',()=>{
 assert.doesNotThrow(()=>assertDeviceRequest(request));
 // Older is refused as too old; newer, or anything else, as incompatible. Only the exact version pairs.
 assert.throws(()=>assertDeviceRequest({...request,protocol_version:0}),{code:'DEVICE_PROTOCOL_TOO_OLD'});
 assert.throws(()=>assertDeviceRequest({...request,protocol_version:DEVICE_PROTOCOL_VERSION+1}),{code:'DEVICE_PROTOCOL_INCOMPATIBLE'});
 assert.throws(()=>assertDeviceRequest({...request,protocol_version:DEVICE_PROTOCOL_VERSION+1}),{code:'DEVICE_PROTOCOL_INCOMPATIBLE'});
 assert.throws(()=>assertDeviceRequest({...request,authorization:undefined}),{code:'INVALID_ARGUMENT'});
 assert.equal(DEVICE_PROTOCOL_VERSION,2);
});
test('DV-18: exec owns background enrollment and the standalone start is rejected', () => {
  assert.doesNotThrow(() => assertDeviceRequest(request));
  const { root, cwd, command, policy } = request.params;
  assert.throws(() => assertDeviceRequest({ ...request, operation: 'process.start',
    params: { root, cwd, command, policy } }), { code: 'INVALID_ARGUMENT' });
});
test('DV-16: file metadata and byte size use the same operation', () => {
  const params = { root: '/tmp/fixture', path: 'a' };
  assert.doesNotThrow(() => assertDeviceRequest({ ...request, operation: 'file.stat', params }));
  assert.throws(() => assertDeviceRequest({ ...request, operation: 'file.size', params }), {
    code: 'INVALID_ARGUMENT',
  });
});
test('DV-34: file writes accept only the boolean create-new flag and reads accept byte ranges', () => {
  const write = { root: '/tmp/fixture', path: 'a', data_b64: 'YQ==' };
  const read = { root: write.root, path: write.path, offset: 0, length: 1 };
  for (const params of [write, { ...write, create_new: true }, { ...write, create_new: false }]) {
    assert.doesNotThrow(() => assertDeviceRequest({ ...request, operation: 'file.write', params }));
  }
  for (const params of [{ ...write, create_new: 'true' }, { ...write, expected_hash: '' }]) {
    assert.throws(() => assertDeviceRequest({ ...request, operation: 'file.write', params }), { code: 'INVALID_ARGUMENT' });
  }
  assert.doesNotThrow(() => assertDeviceRequest({ ...request, operation: 'file.read', params: read }));
  assert.throws(() => assertDeviceRequest({ ...request, operation: 'file.read', params: { ...read, snapshot: true } }),
    { code: 'INVALID_ARGUMENT' });
});
test('DV-34: file publication receipts exclude contradictory success or uncertainty', () => {
  const identity = { device_id: 'test-device', runtime_instance_id: 'instance', request_id: 'r',
    operation: 'file.write', request_fingerprint: '0'.repeat(64) };
  const result = { ok: true, size: 1, content_hash: '0'.repeat(64), modified_at: '2030-01-01T00:00:00.000Z' };
  const completed = { ...identity, state: 'completed', result_certainty: 'known', result };
  const error = { code: 'RESULT_UNKNOWN', detail: 'No trustworthy receipt' };
  const failed = { ...identity, state: 'failed', result_certainty: 'unknown', error };
  assert.doesNotThrow(() => assertDeviceResponse(completed));
  assert.doesNotThrow(() => assertDeviceResponse(failed));
  for (const response of [{ ...completed, error }, { ...failed, result },
    { ...failed, state: 'rejected', result_certainty: 'not_executed' }]) {
    assert.throws(() => assertDeviceResponse(response), { code: 'DEVICE_PROTOCOL_VIOLATION' });
  }
});
// @scenario command-receipt-certainty@d87656115e0ecd4d
test('EX-04: command receipts state whether execution reached a known result', () => {
  const results = {
    exec: { outcome: 'failed', output: '', exit_code: 1, truncated: false, timed_out: false, backgrounded: false },
    'terminal.open': { terminal_id: 'terminal', device_id: 'device', state: 'running', cols: 80, rows: 24 },
  };
  for (const [operation, result] of Object.entries(results)) {
    const identity = { device_id: 'device', runtime_instance_id: 'runtime', request_id: 'r',
      operation, request_fingerprint: '0'.repeat(64) };
    const error = { code: 'PERMISSION_DENIED', detail: 'Denied' };
    const rejected = { ...identity, state: 'rejected', error };
    const failed = { ...identity, state: 'failed', error };
    const completed = { ...identity, state: 'completed', result };
    for (const response of [rejected, failed, { ...rejected, result_certainty: 'not_executed' },
      { ...failed, result_certainty: 'unknown' }, { ...completed, result_certainty: 'known' }]) {
      assert.doesNotThrow(() => assertDeviceResponse(response), operation);
    }
    for (const response of [completed, { ...rejected, result_certainty: 'known' },
      { ...rejected, result_certainty: 'unknown' }, { ...failed, result_certainty: 'known' },
      { ...failed, result_certainty: 'not_executed', error: { ...error, code: 'RESULT_UNKNOWN' } },
      { ...completed, result_certainty: 'known', error }]) {
      assert.throws(() => assertDeviceResponse(response), { code: 'DEVICE_PROTOCOL_VIOLATION' }, operation);
    }
  }
});
test('DEV-015: RFC8785 canonical ordering and standard numeric serialization',()=>{
 assert.equal(canonicalJson({z:1,a:{y:1e-7,x:333333333.33333329}}),'{"a":{"x":333333333.3333333,"y":1e-7},"z":1}');
 assert.throws(()=>canonicalJson({x:NaN}));assert.throws(()=>canonicalJson({x:'\ud800'}));
 assert.throws(()=>parseDeviceJson('{"x":1,"x":2}'));
 assert.deepEqual(parseDeviceJson('{"x":{"x":1}}'),{x:{x:1}});
});
test('DEV-015: credential/product-version/route rotation does not rewrite original fingerprint',()=>{
 const bound={...request,authorization:{...auth,auth_context:{...auth.auth_context,product_id:'p',product_auth_version:'1',product_key_version:'1'}}};
 const rotated={...bound,authorization:{...bound.authorization,auth_context:{...bound.authorization.auth_context,product_auth_version:'2',product_key_version:'2'},device_auth:{scheme:'bearer',credential:'NEW_TEST_ONLY'}}};
 assert.equal(requestFingerprint(bound),requestFingerprint(rotated));
 assert.notEqual(requestFingerprint(bound),requestFingerprint({...bound,params:{...bound.params,command:'false'}}));
 assert.equal(fingerprintProjection(request).auth_identity.session_id,null);
});
test('DEV-008: exec.yield is an authenticated control; event ack is not original completion',()=>{
 const yieldRequest={...request,request_id:'yield-r',operation:'exec.yield',params:{original_request_id:'r',request_fingerprint:requestFingerprint(request),yield_grace_ms:10}};
 assert.doesNotThrow(()=>assertDeviceRequest(yieldRequest));
 const reply={device_id:'test-device',runtime_instance_id:'instance',request_id:'yield-r',operation:'exec.yield',request_fingerprint:requestFingerprint(yieldRequest),state:'completed',result:{original_request_id:'r',requested_reason:'inbox',status:'yield_requested'}};
 assert.doesNotThrow(()=>assertDeviceResponse(reply));
 assert.throws(()=>assertDeviceResponse({...reply,result:{...reply.result,process_id:'fake',status:'already_backgrounded'}}));
});
test('DEV-004: byte validation accepts the 16 MiB bound without stack overflow and rejects malformed base64',()=>{
 const encoded=Buffer.alloc(16*1024*1024,65).toString('base64');
 assert.equal(validateDeviceDefinition('bytes',encoded),true);
 for(const value of ['A','AAA','A===','====','AA=A','AAAA=','AA-_','AAA\n','AA==\n',encoded.slice(0,-1)+'!']){
  assert.equal(validateDeviceDefinition('bytes',value),false,'malformed base64 must be refused');
 }
 for(const value of ['', 'AAAA', 'AA==', 'AAA='])assert.equal(validateDeviceDefinition('bytes',value),true);
});
test('DEV-003: device-clock RTT interval is independent of host wallclock and rejects crossing deadline',()=>{
 const sample={domain:'device_runtime_monotonic',clock_id:'clock',sample_id:'sample',runtime_instance_id:'instance',probe_request_id:'probe',device_sent_at:'2030-01-01T00:00:00.000Z',sample_expires_at:'2030-01-01T00:05:30.000Z',precision_ms:1,max_rate_error_ppm:1000,default_admission_horizon_ms:30000,max_admission_horizon_ms:300000};
 assert.equal(makeAdmissionFields(sample).admission_deadline_at,'2030-01-01T00:00:30.000Z');
 assert.equal(makeAdmissionFields(sample,10).admission_deadline_at,'2030-01-01T00:00:00.010Z');
 const i=deviceNowInterval(sample,10,1000);assert(i.upper-i.lower<5000);assert.equal(checkAdmissionInterval(i,'2030-01-01T00:00:30Z'),'admissible');
 assert.equal(checkAdmissionInterval({lower:10,upper:12},new Date(11).toISOString()),'ADMISSION_TIME_UNCERTAIN');
 assert.throws(()=>makeAdmissionFields(sample,300001));
});
