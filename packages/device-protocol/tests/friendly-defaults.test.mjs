import test from 'node:test';
import assert from 'node:assert/strict';
import { DEVICE_CLIENT_DEFAULTS, normalizeDeviceExecOptions, normalizeDevicePolicy } from '../dist/index.js';
test('DEV-013: one declared friendly default set completes wire intent without granting execution',()=>{
 const value=normalizeDeviceExecOptions();
 assert.equal(value.timeout_ms,DEVICE_CLIENT_DEFAULTS.exec.timeout_ms);
 assert.equal(value.max_output_bytes,DEVICE_CLIENT_DEFAULTS.exec.max_output_bytes);
 assert.equal(value.background_on_budget,false);
 assert.deepEqual(value.policy,{apply_sandbox:false,outside_sandbox:false});
 assert.deepEqual(normalizeDevicePolicy({apply_sandbox:true}),{apply_sandbox:true,outside_sandbox:false});
 assert.equal(normalizeDeviceExecOptions({timeoutMs:10,maxOutputBytes:0}).max_output_bytes,0);
 assert.throws(()=>normalizeDeviceExecOptions({timeoutMs:0}),{code:'INVALID_ARGUMENT'});
 assert.throws(()=>normalizeDevicePolicy({apply_sandbox:null}),{code:'INVALID_ARGUMENT'});
});
test('DEV-013: normalized options capture their own env and policy snapshots',()=>{
 const options={env:{VALUE:'before'},sandbox_paths:{writable:['/tmp/before']}};
 const value=normalizeDeviceExecOptions(options);options.env.VALUE='after';options.sandbox_paths.writable[0]='/tmp/after';
 assert.equal(value.env.VALUE,'before');assert.deepEqual(value.policy.sandbox_paths.writable,['/tmp/before']);
});
