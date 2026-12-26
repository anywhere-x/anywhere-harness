/**
 * Resolve the engine executable of the current platform from its npm platform package.
 *
 * Reads the platform package's manifest only. The executable is not opened: a missing or
 * unrunnable file is reported by the operating system when it is spawned, as for any designated path.
 *
 * @param options defaults to the running platform.
 * @returns the absolute path of the executable.
 * @throws {NodeJS.ErrnoException & { code: "ERR_ENGINE_PLATFORM_PACKAGE_MISSING" }} the platform
 *   package of the current platform is not installed.
 * @throws {NodeJS.ErrnoException & { code: "ERR_ENGINE_PLATFORM_PACKAGE_INVALID" }} the package's
 *   manifest cannot be read or does not describe this platform.
 */
export function engineExecutable(options?: { platform?: string; arch?: string }): Promise<string>;

/**
 * Read the executable a platform package names and compare it with the SHA-256 its manifest
 * declares. Opt-in: the launcher does not call this.
 *
 * @param executable the path {@link engineExecutable} returned.
 * @param options the platform the path was resolved for; defaults to the running platform.
 * @returns the same path, once verified.
 * @throws {NodeJS.ErrnoException} the file system's own error (`ENOENT`, `EACCES`, …) when the
 *   executable cannot be read; it is not wrapped.
 * @throws {NodeJS.ErrnoException & { code: "ERR_ENGINE_PLATFORM_PACKAGE_INVALID" }} the content
 *   differs from the manifest's digest, or the path is not the one the platform package names.
 */
export function verifyEngineExecutable(executable: string, options?: { platform?: string; arch?: string }): Promise<string>;

/** The name of the platform package for an os/cpu pair this package declares. */
/**
 * Resolve the device executor the platform package carries beside the engine. The engine starts
 * its local device from its own directory; a host that starts a device itself takes it from the
 * same package. A package published before the two were shipped together carries no device.
 *
 * @param options defaults to the running platform.
 * @returns the absolute path of the device executor.
 * @throws {NodeJS.ErrnoException & { code: "ERR_ENGINE_PLATFORM_PACKAGE_MISSING" }} the platform
 *   package of the current platform is not installed.
 * @throws {NodeJS.ErrnoException & { code: "ERR_ENGINE_PLATFORM_PACKAGE_INVALID" }} the package's
 *   manifest cannot be read or does not describe this platform and its device.
 * @throws {NodeJS.ErrnoException & { code: "ERR_ENGINE_PLATFORM_PACKAGE_NO_DEVICE" }} the package
 *   carries no device.
 */
export function deviceExecutable(options?: { platform?: string; arch?: string }): Promise<string>;

/**
 * Read the device executor a platform package names and compare it with the SHA-256 its manifest
 * declares. The counterpart of `verifyEngineExecutable()`, with the same refusals.
 */
export function verifyDeviceExecutable(executable: string, options?: { platform?: string; arch?: string }): Promise<string>;

export function platformPackageName(platform?: string, arch?: string): string;

/** Every os/cpu pair this package declares a platform package for. */
export const PLATFORMS: Readonly<Record<"darwin" | "linux" | "win32", readonly ["arm64", "x64"]>>;
