import type { DeviceRequest } from '@anywhere-x/device-protocol';

export function isMcpToolCall(request: DeviceRequest): boolean {
  return request.operation === 'mcp.send' && request.params.message.method === 'tools/call';
}
