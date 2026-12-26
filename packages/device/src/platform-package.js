// Resolves the current platform's anywhere-device executor from its npm platform package
// `@anywhere-x/device-<os>-<cpu>`. The platform package carries the Device executable alone and
// a manifest naming its platform, its architecture and the executable's digest. Nothing here
// searches PATH or any other location, and no engine platform package is consulted: an Engine
// platform package carries the Engine alone (RT-02).
//
// Two steps, kept apart on purpose, the same contract the engine entry package keeps for its own
// executable:
//   - `deviceExecutable()` reads the manifest and names the executable. It does not open the
//     executable, so a file that is missing or cannot be run is reported by the operating system
//     when it is started, exactly as for a host-designated path.
//   - `verifyDeviceExecutable()` reads the executable and compares it with the digest the
//     manifest declares. A host that starts a Device wants that proof, so `startDevice()` uses it.
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { dirname, isAbsolute, join } from 'node:path';
import { DEVICE_PROTOCOL_VERSION } from '@anywhere-x/device-protocol';

const require = createRequire(import.meta.url);

/** Every platform package this entry package declares, spelled the way npm and Node spell them. */
const PLATFORMS = Object.freeze({
  darwin: Object.freeze(['arm64', 'x64']),
  linux: Object.freeze(['arm64', 'x64']),
  win32: Object.freeze(['arm64', 'x64']),
});

const supported = Object.freeze(Object.entries(PLATFORMS).flatMap(([os, cpus]) => cpus.map((cpu) => `${os}/${cpu}`)));

/** The executable inside a platform package: win32 carries `.exe`. */
const program = Object.freeze({ file: 'anywhere-device', label: 'Device' });
const entryOf = (platform) => `bin/${program.file}${platform === 'win32' ? '.exe' : ''}`;

/** The platform package name for an os/cpu pair; the pair must be one this entry package declares. */
function platformPackageName(platform = process.platform, arch = process.arch) {
  if (!PLATFORMS[platform]?.includes(arch)) {
    throw new RangeError(`Unsupported device platform ${JSON.stringify(platform)}/${JSON.stringify(arch)}; this package declares ${supported.join(', ')}`);
  }
  return `@anywhere-x/device-${platform}-${arch}`;
}

/**
 * Resolve the Device executor of the platform asked for (RT-02).
 *
 * Resolution is deterministic: exactly the package named by `platform` and `arch`, never a
 * candidate list and never another platform. The platform package's manifest is read and must
 * describe that platform, name the executable the platform uses, and state the Device protocol
 * this package speaks: a Device of another protocol could not pair with the Engine that receives it.
 *
 * The executable itself is not read here. Use `verifyDeviceExecutable()` to also compare the file
 * with its digest.
 *
 * @param {{ platform?: string, arch?: string }} [options] defaults to the running platform.
 * @returns {Promise<string>} absolute path of the Device executor.
 * @throws {Error} with `code` `ERR_DEVICE_PLATFORM_PACKAGE_MISSING` when the platform package is
 *   not installed, `ERR_DEVICE_PLATFORM_PACKAGE_INVALID` when its manifest cannot be read, does
 *   not describe the platform, carries no Device entry, or states another Device protocol.
 */
export async function deviceExecutable({ platform = process.platform, arch = process.arch } = {}) {
  return (await resolve({ platform, arch })).executable;
}

/**
 * Read the Device executor a platform package names and compare it with the SHA-256 its manifest
 * declares. Call `deviceExecutable()` first for the path; this function repeats the manifest
 * lookup so that it can also be handed a path from elsewhere.
 *
 * A file that cannot be read is not this function's to describe: the original error
 * (`ENOENT`, `EACCES`, …) is thrown as it is, with its `path`, the same error the host would get
 * from spawning that file. Only a readable file whose content differs from the digest is reported
 * as an invalid platform package.
 *
 * @param {string} executable the path `deviceExecutable()` returned.
 * @param {{ platform?: string, arch?: string }} [options] the platform the path was resolved for.
 * @returns {Promise<string>} the same path, once verified.
 * @throws {NodeJS.ErrnoException} the file system's own error when the executable cannot be read.
 * @throws {Error} with `code` `ERR_DEVICE_PLATFORM_PACKAGE_INVALID` when the content differs from
 *   the manifest's digest, or when the path is not the one the platform package names.
 */
export async function verifyDeviceExecutable(executable, options) {
  if (typeof executable !== 'string' || !isAbsolute(executable)) {
    throw new TypeError(`verify${program.label}Executable expects the absolute path deviceExecutable() returned`);
  }
  const { platform = process.platform, arch = process.arch } = options ?? {};
  const { executable: named, sha256 } = await resolve({ platform, arch });
  if (named !== executable) {
    throw invalid(platformPackageName(platform, arch), `its manifest names ${named}, not ${executable}`);
  }
  const bytes = await readFile(executable);
  if (createHash('sha256').update(bytes).digest('hex') !== sha256) {
    throw invalid(platformPackageName(platform, arch), `the executable does not match the digest in its manifest`);
  }
  return executable;
}

/**
 * The platform package's manifest, checked against the platform it was asked for, its Device entry
 * and the Device protocol this package speaks. The manifest is the producer's word for where the
 * executable is and what its digest is; the package's directory name and the binary decide nothing here.
 */
async function resolve({ platform = process.platform, arch = process.arch } = {}) {
  const name = platformPackageName(platform, arch);
  let manifestPath;
  try {
    manifestPath = require.resolve(`${name}/manifest.json`);
  } catch (error) {
    const missing = new Error(`Missing ${name}. Install the device platform package for ${platform}/${arch}.`, { cause: error });
    missing.code = 'ERR_DEVICE_PLATFORM_PACKAGE_MISSING';
    throw missing;
  }
  let facts;
  try {
    facts = JSON.parse(await readFile(manifestPath, 'utf8'));
  } catch (error) {
    throw invalid(name, `its manifest cannot be read`, error);
  }
  if (facts?.schema_version !== 1 || facts.platform !== platform || facts.arch !== arch) {
    throw invalid(name, `its manifest does not describe ${platform}/${arch}`);
  }
  const entry = entryOf(platform);
  // A device platform package exists to carry the Device: one that does not is not a valid one.
  // (The engine entry package once reported this as a package that "carries no device"; here it is
  // simply an invalid package.)
  if (facts.device === undefined) {
    throw invalid(name, `its manifest carries no device entry`);
  }
  const part = facts.device;
  if (part?.path !== entry || !/^[0-9a-f]{64}$/u.test(part?.sha256 ?? '')) {
    throw invalid(name, `its manifest does not describe ${platform}/${arch} with the executable at ${entry}`);
  }
  // Pairing is decided by the protocol version alone (DV-26): the package must state this
  // package's own protocol. A digest in the manifest would be a second authority for one decision.
  if (facts.device_protocol?.protocol_version !== DEVICE_PROTOCOL_VERSION) {
    throw invalid(name, `its manifest does not state Device protocol ${DEVICE_PROTOCOL_VERSION}`);
  }
  return { executable: join(dirname(manifestPath), entry), sha256: part.sha256 };
}

function invalid(name, detail, cause) {
  const error = new Error(`Invalid ${name}: ${detail}.`, { cause });
  error.code = 'ERR_DEVICE_PLATFORM_PACKAGE_INVALID';
  return error;
}
