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
/**
 * Resolve the Device executor of the platform asked for from its npm platform package
 * `@anywhere-x/device-<os>-<cpu>`. Reads the platform package's manifest only. The executable is
 * not opened: a missing or unrunnable file is reported by the operating system when it is spawned,
 * as for any designated path.
 *
 * @param options defaults to the running platform.
 * @returns the absolute path of the Device executor.
 * @throws {NodeJS.ErrnoException & { code: "ERR_DEVICE_PLATFORM_PACKAGE_MISSING" }} the platform
 *   package of that platform is not installed.
 * @throws {NodeJS.ErrnoException & { code: "ERR_DEVICE_PLATFORM_PACKAGE_INVALID" }} the package's
 *   manifest cannot be read, does not describe that platform, carries no device entry, or states
 *   another Device protocol.
 */
export function deviceExecutable(options?: { platform?: string; arch?: string }): Promise<string>;
/**
 * Read the Device executor a platform package names and compare it with the SHA-256 its manifest
 * declares. `startDevice` calls this before it starts a Device from the platform package.
 *
 * @param executable the path {@link deviceExecutable} returned.
 * @param options the platform the path was resolved for; defaults to the running platform.
 * @returns the same path, once verified.
 * @throws {NodeJS.ErrnoException} the file system's own error (`ENOENT`, `EACCES`, …) when the
 *   executable cannot be read; it is not wrapped.
 * @throws {NodeJS.ErrnoException & { code: "ERR_DEVICE_PLATFORM_PACKAGE_INVALID" }} the content
 *   differs from the manifest's digest, or the path is not the one the platform package names.
 */
export function verifyDeviceExecutable(executable: string, options?: { platform?: string; arch?: string }): Promise<string>;
export type HostedDeviceOptions = Omit<RustReverseDeviceOptions, 'stdioMcp'> & { commandDirectory?: string };
export function createHostedDevice(options: HostedDeviceOptions): ReverseDeviceBridge;
