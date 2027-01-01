import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
const here=path.dirname(fileURLToPath(import.meta.url));
const root=path.resolve(here,'../../..');
const authority=path.join(root,'semantic/specs/04-device/contracts');
const dest=path.resolve(here,'../contracts');
const ops=JSON.parse(readFileSync(path.join(authority,'device-operations.schema.json'),'utf8'));
const auth=JSON.parse(readFileSync(path.join(authority,'device-authorization.schema.json'),'utf8'));
const identity=JSON.parse(readFileSync(path.join(root,'semantic/specs/05-sdk/contracts/deployment-identity.schema.json'),'utf8'));
const endpoints=JSON.parse(readFileSync(path.join(root,'semantic/specs/05-sdk/contracts/device-endpoints.schema.json'),'utf8'));
const local=JSON.parse(readFileSync(path.join(authority,'device-local-frame.schema.json'),'utf8'));
const reverse=JSON.parse(readFileSync(path.join(authority,'reverse-host-ipc.schema.json'),'utf8'));
if(identity.$id!=='https://anywhere.invalid/engine/identity/v1/deployment-identity.schema.json')throw new Error('Deployment schema producer identity is not the declared formal URI');
// Rust embeds the generated contracts. Preserve Cargo's input timestamps
// when regeneration produces the exact same bytes.
function writeIfChanged(file, content) {
  const bytes = Buffer.from(content, 'utf8');
  let previous;
  try {
    previous = readFileSync(file);
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  if (!previous?.equals(bytes)) writeFileSync(file, bytes);
}
mkdirSync(dest,{recursive:true});
for(const [name,value] of [['device-operations',ops],['device-authorization',auth],['deployment-identity',identity],['device-endpoints',endpoints],['device-local-frame',local],['reverse-host-ipc',reverse]])writeIfChanged(path.join(dest,name+'.schema.json'),JSON.stringify(value,null,2)+'\n');
// Pairing is decided by version alone. The contract used to be digested and the digest compared
// at every handshake, so a wording change to a schema could pass for a new protocol or an
// unversioned change could hide behind an unchanged number. Neither holds now: the version is the
// whole statement, and any change a peer could notice raises it (DV-26).
const PROTOCOL_VERSION = ops.$defs.request.properties.protocol_version.const;
if (!Number.isInteger(PROTOCOL_VERSION) || PROTOCOL_VERSION < 1) throw new Error('device-operations.schema.json must declare a positive integer protocol_version');
for (const member of [ops.$defs.identity_handshake, ops.$defs.facts, ops.$defs.request, ops.$defs.request_fingerprint_projection]) {
  if (member?.properties?.protocol_version?.const !== PROTOCOL_VERSION) throw new Error('every device-operations definition must declare the same protocol_version');
}
if (JSON.stringify([ops, auth, identity]).includes('contract_digest')) throw new Error('contract_digest has no place in the contract: pairing is by version');
// The private stdio frame pairs on its own version, for the same reason and by the same rule.
function localVersion(){
  const binding=local['x-local-binding'];
  if(!binding)throw new Error('device-local-frame.schema.json declares no x-local-binding');
  const ready=local.$defs.local_ready.properties;
  const request=local.$defs.local_request.properties;
  // ipc_version is the pairing switch and lives on the ready frame only; protocol_version is on both.
  for(const [member,declared] of [['ipc_version',binding.ipc_version],['protocol_version',binding.protocol_version]]){
    if(ready[member]?.const!==declared)throw new Error('device-local-frame x-local-binding '+member+' disagrees with the ready frame');
    if(request[member]&&request[member].const!==declared)throw new Error('device-local-frame x-local-binding '+member+' disagrees with the request frame');
  }
  if(binding.protocol_version!==PROTOCOL_VERSION)throw new Error('the private frame must speak the same protocol_version as the HTTP contract');
  if(!Number.isInteger(binding.ipc_version)||binding.ipc_version<1)throw new Error('x-local-binding must declare a positive integer ipc_version');
  if('digest_field' in binding)throw new Error('x-local-binding declares a digest field: pairing is by version');
  if(JSON.stringify(local).includes('local_frame_digest')||JSON.stringify(local).includes('contract_digest'))throw new Error('no digest belongs in the local frame: pairing is by version');
  return {ipc_version:binding.ipc_version,protocol_version:binding.protocol_version};
}
const localPairing=localVersion();
// The private reverse host IPC (the trusted Node host and its Rust child) pairs on its own
// version too, by the same rule and from its own schema: the one place the number is stated.
// The manifest carries it so the Rust child, the TS host and the schema read one number.
function reverseVersion(){
  const version=reverse.$defs?.initialize?.properties?.ipc_version?.const;
  if(!Number.isInteger(version)||version<1)throw new Error('reverse-host-ipc.schema.json must declare a positive integer ipc_version on $defs.initialize');
  if(JSON.stringify(reverse).includes('contract_digest')||JSON.stringify(reverse).includes('local_frame_digest'))throw new Error('no digest belongs in the reverse host IPC: pairing is by version');
  return version;
}
const REVERSE_IPC_VERSION=reverseVersion();
writeIfChanged(path.join(dest,'manifest.json'),JSON.stringify({protocol_version:PROTOCOL_VERSION,operation_count:ops.$defs.operation.enum.length,local_ipc_version:localPairing.ipc_version,reverse_ipc_version:REVERSE_IPC_VERSION},null,2)+'\n');
const name=s=>s.split(/[^a-zA-Z0-9]+/).filter(Boolean).map(x=>x[0].toUpperCase()+x.slice(1)).join('');
function type(s,prefix){
 if(s.$ref){const [file,fragment]=s.$ref.split('#');const external=file?(file.includes('deployment-identity.schema.json')?'Identity':'Auth'):prefix;return external+name(fragment.split('/').at(-1));}
 if(Object.hasOwn(s,'const'))return JSON.stringify(s.const);
 if(s.enum)return s.enum.map(x=>JSON.stringify(x)).join(' | ');
 if(s.oneOf||s.anyOf)return (s.oneOf||s.anyOf).map(x=>'('+type(x,prefix)+')').join(' | ');
 if(Array.isArray(s.type))return s.type.map(t=>type({...s,type:t},prefix)).join(' | ');
 if(s.type==='null')return 'null';
 if(s.type==='string')return 'string';
 if(s.type==='number'||s.type==='integer')return 'number';
 if(s.type==='boolean')return 'boolean';
 if(s.type==='array')return 'Array<'+type(s.items||{},prefix)+'>';
 let result='unknown';
 if(s.type==='object'||s.properties){
  const fields=Object.entries(s.properties||{}).map(([k,v])=>JSON.stringify(k)+(s.required?.includes(k)?'':'?')+': '+type(v,prefix)+';');
  if(!fields.length)result=s.maxProperties===0?'Record<string, never>':'Record<string, '+(s.additionalProperties&&typeof s.additionalProperties==='object'?type(s.additionalProperties,prefix):'unknown')+'>';
  else result='{ '+fields.join(' ')+' }';
 }
 const parts=(s.allOf||[]).filter(v=>v.$ref||v.type||v.properties).map(v=>type(v,prefix));
 return parts.length?[...(result==='unknown'?[]:[result]),...parts].map(x=>'('+x+')').join(' & '):result;
}
let output='// GENERATED from semantic/specs/04-device/contracts. Do not edit.\n';
// The envelope definitions keep a suffix so that the name a caller reaches for - DeviceRequest,
// the discriminated request with its params bound to its operation - is the one built below.
const envelope={request:'RequestEnvelope',response:'ResponseEnvelope'};
for(const [prefix,schema] of [['Identity',identity],['Auth',auth],['Device',ops]])for(const [key,s] of Object.entries(schema.$defs))output+='export type '+prefix+(envelope[key]??name(key))+' = '+type(s,prefix)+';\n';
for(const [key,s] of Object.entries(endpoints.$defs)){
 const branches=s.oneOf||s.anyOf;
 const base={...s};delete base.oneOf;delete base.anyOf;
 const shape=branches&&s.properties?'('+type(base,'Endpoint')+') & ('+branches.map(item=>type(item,'Endpoint')).join(' | ')+')':type(s,'Endpoint');
 output+='export type Endpoint'+name(key)+' = '+shape+';\n';
}
output+='export const DEVICE_ENDPOINT_LIMITS = '+JSON.stringify(endpoints.limits)+' as const;\n';
output+='export const DEVICE_ENDPOINT_ROUTES = '+JSON.stringify(endpoints.routes)+' as const;\n';
output+='export const DEVICE_ENDPOINT_CLOSE_CODES = '+JSON.stringify(endpoints.close_codes)+' as const;\n';
function mapping(container,field){const map={};for(const c of ops.$defs[container].allOf){const s=c.then?.properties?.[field];if(!s)continue;const selector=c.if.properties.operation;for(const op of selector.enum||[selector.const])map[op]=type(s,'Device');}return map;}
for(const [label,container,field] of [['Params','request','params'],['Results','response','result']]){
 output+='export interface Device'+label+'ByOperation {\n';
 for(const [op,t] of Object.entries(mapping(container,field)))output+=JSON.stringify(op)+': '+t+';\n';
 output+='}\n';
}
output+='export type DeviceRequest = Omit<DeviceRequestEnvelope, "operation" | "params"> & { [K in DeviceOperation]: { operation: K; params: DeviceParamsByOperation[K] } }[DeviceOperation];\n';
output+='export type DeviceResponse = Omit<DeviceResponseEnvelope, "operation" | "result"> & { [K in DeviceOperation]: { operation: K; result?: DeviceResultsByOperation[K] } }[DeviceOperation];\n';
output+='export const DEVICE_HTTP_BINDING = '+JSON.stringify(ops['x-http-binding'])+' as const;\n';
output+='export const DEVICE_CLIENT_DEFAULTS = '+JSON.stringify(ops['x-client-defaults'])+' as const;\n';
// The private reverse host IPC's version, as a literal type: the Node host's `initialize` frame
// is typed with it, so a host built for another version does not type-check. The value is the
// schema's own const (read above), never restated here, and the manifest carries the same number.
output+='export const DEVICE_REVERSE_IPC_VERSION = '+REVERSE_IPC_VERSION+' as const;\n';
writeIfChanged(path.resolve(here,'../src/generated.ts'),output);
console.log(JSON.stringify({source:'semantic/specs/04-device/contracts',protocol_version:PROTOCOL_VERSION,operation_count:ops.$defs.operation.enum.length,local_ipc_version:localPairing.ipc_version,reverse_ipc_version:REVERSE_IPC_VERSION}));
