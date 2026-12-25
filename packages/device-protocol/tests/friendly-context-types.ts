import { type Device, type DeviceContextOptions, type TerminalResizeOptions, normalizeDeviceExecOptions } from '../dist/index.js';
declare const device:Device;
const options:DeviceContextOptions={authContext:{kind:'direct_device',authorization_context_id:'explicit-selection'}};
const view=device.withContext(options.authContext).withRoot('/tmp/producer-root');
const resize:TerminalResizeOptions={resizeSeq:'12'};
view.terminalResize('terminal',80,24,resize);
normalizeDeviceExecOptions({timeoutMs:10,maxOutputBytes:0});
// @ts-expect-error Public client context is required; it is never a user/session default.
const missingContext:DeviceContextOptions={};
void missingContext;
