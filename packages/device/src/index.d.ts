import type { ReverseDeviceBridge, RustReverseDeviceOptions } from '@anywhere-x/engine-sdk';

interface Common {
  /** Absolute private directory; defaults to the current user's application state. */
  identityDir?: string;
  /** An installed Rust Device. Omit to use the current platform package. */
  executablePath?: string;
}
export type DeviceConfig = Common &
  (
    | { type: 'http'; host?: string; port?: number }
    | { type: 'https'; host?: string; port?: number; tls: { certFile: string; keyFile: string } }
    | { type: 'ws'; engineUrl: string; allowInsecureWebSocket?: boolean }
  );
export interface DeviceStatus {
  type: 'http' | 'https' | 'ws';
  state: 'running' | 'reconnecting' | 'failed' | 'stopped';
  baseUrl?: string;
  endpoint?: string;
  connectionId?: string;
  runtimeInstanceId?: string;
}
export interface DeviceHost {
  status(): DeviceStatus;
  /** Sensitive: only for an explicit transfer to a trusted client. */
  operationToken(): string;
  stop(): Promise<void>;
  readonly closed?: Promise<unknown>;
}
export function startDevice(config: DeviceConfig): Promise<DeviceHost>;
export function normalizeConfig(config: DeviceConfig): DeviceConfig;
export function deviceConnectUrl(engineUrl: string): string;
export type HostedDeviceOptions = Omit<RustReverseDeviceOptions, 'stdioMcp'> & { commandDirectory?: string };
export function createHostedDevice(options: HostedDeviceOptions): ReverseDeviceBridge;
