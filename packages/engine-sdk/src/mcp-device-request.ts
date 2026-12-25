import type { DeviceRequestV11 } from '@anywhere-x/device-protocol/v11';

export function isMcpToolCall(request: DeviceRequestV11): boolean {
  return request.operation === 'mcp.send' && request.params.message.method === 'tools/call';
}
