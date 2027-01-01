import { readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { Ajv2020 } from 'ajv/dist/2020.js';
import addFormats from 'ajv-formats';
import { canonicalize } from 'json-canonicalize';
import { visit } from 'jsonc-parser';
import type { DeviceRequest, DeviceResponse, DeviceRequestFingerprintProjection, DeviceAdmissionClockSample, DeviceFacts as ContractFacts, DeviceIdentityHandshake, DeviceSandboxPolicy, DeviceExecParams, EndpointFrame } from './generated.js';
import type { DeviceExecOptions, ExecPolicy } from './index.js';
import { DEVICE_CLIENT_DEFAULTS, DEVICE_REVERSE_IPC_VERSION } from './generated.js';
export type * from './generated.js';
export type { DeviceAuthorizationContext, DeviceContextOptions, TrustedHostContextOptions, TerminalResizeOptions } from './device.js';
export { DEVICE_HTTP_BINDING, DEVICE_CLIENT_DEFAULTS, DEVICE_ENDPOINT_LIMITS, DEVICE_ENDPOINT_ROUTES, DEVICE_ENDPOINT_CLOSE_CODES } from './generated.js';
export type DeviceIdentity = DeviceIdentityHandshake;

const asset=(name:string)=>JSON.parse(readFileSync(new URL('../contracts/'+name,import.meta.url),'utf8'));
const operations=asset('device-operations.schema.json');
const authorization=asset('device-authorization.schema.json');
const identity=asset('deployment-identity.schema.json');
const endpoints=asset('device-endpoints.schema.json');
const manifest=asset('manifest.json');
// The one place the protocol's version is stated. It is read from the manifest the contract
// build produces, so a schema and its runtime can never disagree about it.
export const DEVICE_PROTOCOL_VERSION:number=manifest.protocol_version;
// The private reverse host IPC (the trusted Node host and its Rust child) pairs on this version
// alone, by the rule the Local frame pairs on above. Its type is the literal the contract build
// generated from reverse-host-ipc.schema.json, so a host built for another version does not
// type-check; the manifest must state that same number, or the two authorities have drifted.
if (manifest.reverse_ipc_version !== DEVICE_REVERSE_IPC_VERSION) throw new Error('manifest.json reverse_ipc_version disagrees with the generated reverse host IPC version');
// Re-exported by name: the package's `export *` carries this module's own declarations, and an
// imported binding is not one. The host reads the version from here, as it reads the protocol's.
export { DEVICE_REVERSE_IPC_VERSION };
export const DEVICE_OPERATIONS:readonly string[]=Object.freeze([...operations.$defs.operation.enum]);
export const DEVICE_OPERATION_GRANTS: readonly string[] = Object.freeze([...DEVICE_OPERATIONS, ...operations.$defs.file_mutation_grant.enum]);
// The contract's grouped base64 regexp exhausts V8's stack on valid 16 MiB
// payloads. Match exactly the same language using a linear character scan and
// length check; all other contract patterns keep their normal regexp semantics.
const contractRegExp=Object.assign((pattern:string,flags:string)=>{
  if(pattern===operations.$defs.bytes.pattern)return {
    test:(value:string)=>{
      if(value.length%4!==0)return false;
      let end=value.length;
      if(value[end-1]==='=')end--;
      if(value[end-1]==='=')end--;
      for(let index=0;index<end;index++){
        const c=value.charCodeAt(index);
        if(!(c>=65&&c<=90||c>=97&&c<=122||c>=48&&c<=57||c===43||c===47))return false;
      }
      return true;
    },
  };
  return new RegExp(pattern,flags);
},{code:'contractRegExp'});
const ajv=new Ajv2020({allErrors:true,strict:false,code:{regExp:contractRegExp}});
(addFormats as unknown as (ajv:Ajv2020)=>void)(ajv);
ajv.addSchema(identity);ajv.addSchema(authorization);ajv.addSchema(operations);ajv.addSchema(endpoints);
const compiled=new Map<string,ReturnType<Ajv2020['compile']>>();
export class DeviceContractError extends Error {
  constructor(readonly code:string,message:string){super(message);this.name='DeviceContractError';}
}
export function validateDeviceDefinition(name:string,value:unknown):boolean {
  if(!Object.hasOwn(operations.$defs,name))throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION','Unknown Device contract definition');
  let check=compiled.get(name);
  if(!check){check=ajv.compile({$ref:operations.$id+'#/$defs/'+name});compiled.set(name,check);}
  return check(value) as boolean;
}
/** Reverse connection binding only; Device operation authority is independently validated. */
export function validateDeviceEndpointDefinition(name:string,value:unknown):boolean {
  if(!Object.hasOwn(endpoints.$defs,name))throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION','Unknown endpoint contract definition');
  const key='endpoint:'+name;
  let check=compiled.get(key);
  if(!check){check=ajv.compile({$ref:endpoints.$id+'#/$defs/'+name});compiled.set(key,check);}
  return check(value) as boolean;
}
export function assertDeviceEndpointFrame(value:unknown):asserts value is EndpointFrame {
  assertJsonValue(value);
  if(!validateDeviceEndpointDefinition('frame',value))throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION','Invalid endpoint frame');
}
// Pairing is decided by the version and nothing else. Two peers either speak the same protocol or
// they do not, and the number is the whole of that statement; no digest of the contract takes
// part, because the obligation it used to back now rests on the version itself: any change to the
// contract that a peer could notice raises DEVICE_PROTOCOL_VERSION (DV-26).
function assertVersion(value:unknown):void {
  const v=(value as {protocol_version?:unknown}|null)?.protocol_version;
  if(typeof v==='number'&&v<DEVICE_PROTOCOL_VERSION)throw new DeviceContractError('DEVICE_PROTOCOL_TOO_OLD',`Device protocol ${DEVICE_PROTOCOL_VERSION} is required; older protocols are not downgraded`);
  if(v!==DEVICE_PROTOCOL_VERSION)throw new DeviceContractError('DEVICE_PROTOCOL_INCOMPATIBLE','Device protocol is incompatible');
}
export function assertDeviceRequest(value:unknown):asserts value is DeviceRequest {
  assertVersion(value);assertJsonValue(value);
  if(!validateDeviceDefinition('request',value))throw new DeviceContractError('INVALID_ARGUMENT','Device request violates the device contract');
}
export function assertDeviceResponse(value:unknown):asserts value is DeviceResponse {
  if(!validateDeviceDefinition('response',value))throw new DeviceContractError('DEVICE_PROTOCOL_VIOLATION','Device response violates the device contract');
}
export function assertDeviceIdentity(value:unknown):asserts value is DeviceIdentity {
  assertVersion(value);
  if(!validateDeviceDefinition('identity_handshake',value))throw new DeviceContractError('DEVICE_PROTOCOL_INCOMPATIBLE','Device identity discovery or contract digest is incompatible');
}
export function assertDeviceFacts(value:unknown):asserts value is ContractFacts {
  assertVersion(value);
  if(!validateDeviceDefinition('facts',value))throw new DeviceContractError('DEVICE_PROTOCOL_INCOMPATIBLE','Device facts violate the device contract');
}
function assertUnicode(value:string):void {
  for(let i=0;i<value.length;i++){
    const c=value.charCodeAt(i);
    if(c>=0xd800&&c<=0xdbff){const next=value.charCodeAt(++i);if(!(next>=0xdc00&&next<=0xdfff))throw new DeviceContractError('INVALID_ARGUMENT','I-JSON forbids unpaired Unicode surrogates');}
    else if(c>=0xdc00&&c<=0xdfff)throw new DeviceContractError('INVALID_ARGUMENT','I-JSON forbids unpaired Unicode surrogates');
  }
}
export function assertJsonValue(value:unknown,seen=new Set<object>()):void {
  if(value===null||typeof value==='boolean')return;
  if(typeof value==='string'){assertUnicode(value);return;}
  if(typeof value==='number'){if(!Number.isFinite(value))throw new DeviceContractError('INVALID_ARGUMENT','I-JSON requires finite numbers');return;}
  if(typeof value!=='object'||seen.has(value))throw new DeviceContractError('INVALID_ARGUMENT','Value is not acyclic I-JSON');
  if(!Array.isArray(value)&&![Object.prototype,null].includes(Object.getPrototypeOf(value)))throw new DeviceContractError('INVALID_ARGUMENT','JSON objects must not provide custom serialization');
  seen.add(value);
  for(const [key,item] of Object.entries(value)){assertUnicode(key);assertJsonValue(item,seen);}
  seen.delete(value);
}
export function canonicalJson(value:unknown):string {assertJsonValue(value);return canonicalize(value);}
export function parseDeviceJson(text:string):unknown {
  const stack:Array<Set<string>>=[];
  let invalid=false;
  visit(text,{onObjectBegin(){stack.push(new Set());},onObjectProperty(name){const keys=stack.at(-1)!;if(keys.has(name))invalid=true;keys.add(name);},onObjectEnd(){stack.pop();},onError(){invalid=true;}},{allowTrailingComma:false,disallowComments:true});
  if(invalid)throw new DeviceContractError('INVALID_ARGUMENT','Device JSON has duplicate names or invalid syntax');
  let value:unknown;
  try{value=JSON.parse(text);}catch{throw new DeviceContractError('INVALID_ARGUMENT','Invalid Device JSON');}
  assertJsonValue(value);return value;
}
export function fingerprintProjection(value:unknown):DeviceRequestFingerprintProjection {
  assertDeviceRequest(value);
  const r=value;
  const c=r.authorization.auth_context;
  const agent=c.kind==='agent_session';
  return {protocol_version:r.protocol_version,device_id:r.device_id,runtime_instance_id:r.runtime_instance_id??null,request_id:r.request_id,operation:r.operation,params:r.params,
    admission_clock_id:r.admission_clock_id??null,admission_sample_id:r.admission_sample_id??null,admission_deadline_at:r.admission_deadline_at??null,
    auth_identity:{kind:c.kind,product_id:c.product_id??null,session_id:agent?c.session_id:null,agent_id:agent?c.agent_id:null,authorization_context_id:agent?null:c.authorization_context_id}} as DeviceRequestFingerprintProjection;
}
export function requestFingerprint(value:unknown):string {return createHash('sha256').update(canonicalJson(fingerprintProjection(value)),'utf8').digest('hex');}
function snapshotClientOptions<T extends object>(value:T):T {
  if(!value||typeof value!=='object'||Array.isArray(value)||![Object.prototype,null].includes(Object.getPrototypeOf(value)))throw new DeviceContractError('INVALID_ARGUMENT','Device options must be a plain object');
  try{return structuredClone(value);}catch{throw new DeviceContractError('INVALID_ARGUMENT','Device options cannot be captured as immutable data');}
}
/** Wire policy completion only. The device may still reject its scope or unsandboxed request. */
export function normalizeDevicePolicy(options:ExecPolicy={}):DeviceSandboxPolicy {
  const value=snapshotClientOptions(options);
  const result:Record<string,unknown>={apply_sandbox:value.apply_sandbox===undefined?DEVICE_CLIENT_DEFAULTS.policy.apply_sandbox:value.apply_sandbox,outside_sandbox:value.outside_sandbox===undefined?DEVICE_CLIENT_DEFAULTS.policy.outside_sandbox:value.outside_sandbox};
  if(value.sandbox_paths!==undefined)result.sandbox_paths=value.sandbox_paths;
  if(!validateDeviceDefinition('sandbox_policy',result))throw new DeviceContractError('INVALID_ARGUMENT','Device execution policy violates its declared contract');
  return result as DeviceSandboxPolicy;
}
function assertOptionProperty(schema:string,field:string,value:unknown):void {
  const key='property:'+schema+':'+field;let check=compiled.get(key);
  if(!check){check=ajv.compile({$ref:operations.$id+'#/$defs/'+schema+'/properties/'+field});compiled.set(key,check);}
  if(!check(value))throw new DeviceContractError('INVALID_ARGUMENT','Invalid Device option '+field);
}
/** Shared friendly exec defaults, captured before asynchronous discovery; no command/root/authority inference. */
export function normalizeDeviceExecOptions(options:DeviceExecOptions={}):Pick<DeviceExecParams,'timeout_ms'|'max_output_bytes'|'background_on_budget'|'env'|'policy'> {
  const value=snapshotClientOptions(options);
  const result:Pick<DeviceExecParams,'timeout_ms'|'max_output_bytes'|'background_on_budget'|'env'|'policy'>={timeout_ms:value.timeoutMs===undefined?DEVICE_CLIENT_DEFAULTS.exec.timeout_ms:value.timeoutMs,max_output_bytes:value.maxOutputBytes===undefined?DEVICE_CLIENT_DEFAULTS.exec.max_output_bytes:value.maxOutputBytes,background_on_budget:DEVICE_CLIENT_DEFAULTS.exec.background_on_budget,policy:normalizeDevicePolicy(value)};
  assertOptionProperty('exec_params','timeout_ms',result.timeout_ms);assertOptionProperty('exec_params','max_output_bytes',result.max_output_bytes);
  if(value.env!==undefined){assertJsonValue(value.env);if(!validateDeviceDefinition('env',value.env))throw new DeviceContractError('INVALID_ARGUMENT','Device execution environment is invalid');result.env=value.env;}
  return result;
}
export interface DeviceTimeInterval {lower:number;upper:number;}
export function deviceNowInterval(sample:DeviceAdmissionClockSample,roundTripMs:number,elapsedSinceReceiveMs:number):DeviceTimeInterval {
  if(!validateDeviceDefinition('admission_clock_sample',sample)||!Number.isFinite(roundTripMs)||roundTripMs<0||!Number.isFinite(elapsedSinceReceiveMs)||elapsedSinceReceiveMs<0)throw new DeviceContractError('ADMISSION_CLOCK_UNVERIFIABLE','Clock sampling evidence is invalid');
  const rho=sample.max_rate_error_ppm/1e6,alpha=(1+rho)/(1-rho),S=Date.parse(sample.device_sent_at),q=sample.precision_ms;
  const interval={lower:S+elapsedSinceReceiveMs/alpha-q,upper:S+alpha*(roundTripMs+elapsedSinceReceiveMs)+q};
  if(interval.upper-interval.lower>5000||interval.upper>=Date.parse(sample.sample_expires_at))throw new DeviceContractError('ADMISSION_CLOCK_UNVERIFIABLE','Clock sample is expired or its uncertainty is too wide');
  return interval;
}
export function checkAdmissionInterval(interval:DeviceTimeInterval,deadline:string):'admissible'|'REQUEST_EXPIRED'|'ADMISSION_TIME_UNCERTAIN'|'ADMISSION_CLOCK_UNVERIFIABLE' {
  const D=Date.parse(deadline);
  if(!Number.isFinite(D)||!Number.isFinite(interval.lower)||!Number.isFinite(interval.upper)||interval.upper<interval.lower||interval.upper-interval.lower>5000)return 'ADMISSION_CLOCK_UNVERIFIABLE';
  if(interval.lower>=D)return 'REQUEST_EXPIRED';
  return interval.upper<D?'admissible':'ADMISSION_TIME_UNCERTAIN';
}
export function makeAdmissionFields(sample:DeviceAdmissionClockSample,horizonMs:number=sample.default_admission_horizon_ms):{admission_clock_id:string;admission_sample_id:string;admission_deadline_at:string} {
  if(!validateDeviceDefinition('admission_clock_sample',sample)||!Number.isSafeInteger(horizonMs)||horizonMs<=0||horizonMs>sample.max_admission_horizon_ms)throw new DeviceContractError('INVALID_ARGUMENT','Invalid device admission horizon');
  return {admission_clock_id:sample.clock_id,admission_sample_id:sample.sample_id,admission_deadline_at:new Date(Date.parse(sample.device_sent_at)+horizonMs).toISOString()};
}
