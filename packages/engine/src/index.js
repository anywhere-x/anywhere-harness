// Resolves the current platform's anywhere-engine executable from its npm platform package.
// The platform package carries only the executable and a manifest naming its platform and
// architecture; this entry package declares which platform package belongs to which os/cpu.
// Nothing here searches PATH or any other location.
//
// Two steps, kept apart on purpose (RT-03):
//   - `engineExecutable()` reads the manifest and names the executable. It does not open the
//     executable, so a file that is missing or cannot be run is reported by the operating system
//     when the launcher spawns it, exactly as for a host-designated path.
//   - `verifyEngineExecutable()` reads the executable and compares it with the digest the
//     manifest declares. It is opt-in: the launcher does not call it, a host that wants proof
//     that the package was not altered does.
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { dirname, isAbsolute, join } from 'node:path';

const require = createRequire(import.meta.url);

/** Every platform package this entry package declares, spelled the way npm and Node spell them. */
export const PLATFORMS = Object.freeze({
  darwin: Object.freeze(['arm64', 'x64']),
  linux: Object.freeze(['arm64', 'x64']),
  win32: Object.freeze(['arm64', 'x64']),
});

const supported = Object.freeze(Object.entries(PLATFORMS).flatMap(([os, cpus]) => cpus.map((cpu) => `${os}/${cpu}`)));

/** The executable name inside a platform package: win32 carries `.exe`. */
const entryOf = (platform) => `bin/anywhere-engine${platform === 'win32' ? '.exe' : ''}`;

/** The platform package name for an os/cpu pair; the pair must be one this entry package declares. */
export function platformPackageName(platform = process.platform, arch = process.arch) {
  if (!PLATFORMS[platform]?.includes(arch)) {
    throw new RangeError(`Unsupported engine platform ${JSON.stringify(platform)}/${JSON.stringify(arch)}; this package declares ${supported.join(', ')}`);
  }
  return `@anywhere-x/engine-${platform}-${arch}`;
}

/**
 * Resolve the engine executable of the current platform (RT-03).
 *
 * Resolution is deterministic: exactly the package named by `platform` and `arch`, never a
 * candidate list and never another platform. The platform package's manifest is read and must
 * describe the current platform and name the executable this platform uses.
 *
 * The executable itself is not read here: the launcher starts it and the operating system
 * reports a missing or unrunnable file as a structured spawn error, as for any designated path.
 * Use `verifyEngineExecutable()` to also compare the file with its digest.
 *
 * @param {{ platform?: string, arch?: string }} [options] defaults to the running platform.
 * @returns {Promise<string>} absolute path of the executable.
 * @throws {Error} with `code` `ERR_ENGINE_PLATFORM_PACKAGE_MISSING` when the platform package
 *   is not installed, `ERR_ENGINE_PLATFORM_PACKAGE_INVALID` when its manifest cannot be read or
 *   does not describe this platform.
 */
export async function engineExecutable({ platform = process.platform, arch = process.arch } = {}) {
  return (await resolve({ platform, arch })).executable;
}

/**
 * Read the executable a platform package names and compare it with the SHA-256 its manifest
 * declares. Call `engineExecutable()` first for the path; this function repeats the manifest
 * lookup so that it can also be handed a path from elsewhere.
 *
 * A file that cannot be read is not this function's to describe: the original error
 * (`ENOENT`, `EACCES`, …) is thrown as it is, with its `path`, the same error the launcher would
 * get from spawning that file. Only a readable file whose content differs from the digest is
 * reported as an invalid platform package.
 *
 * @param {string} executable the path `engineExecutable()` returned.
 * @param {{ platform?: string, arch?: string }} [options] the platform the path was resolved for.
 * @returns {Promise<string>} the same path, once verified.
 * @throws {NodeJS.ErrnoException} the file system's own error when the executable cannot be read.
 * @throws {Error} with `code` `ERR_ENGINE_PLATFORM_PACKAGE_INVALID` when the content differs from
 *   the manifest's digest, or when the path is not the one the platform package names.
 */
export async function verifyEngineExecutable(executable, { platform = process.platform, arch = process.arch } = {}) {
  if (typeof executable !== 'string' || !isAbsolute(executable)) {
    throw new TypeError('verifyEngineExecutable expects the absolute path engineExecutable() returned');
  }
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

/** The platform package's manifest, checked against the platform it was asked for. */
async function resolve({ platform, arch }) {
  const name = platformPackageName(platform, arch);
  let manifestPath;
  try {
    manifestPath = require.resolve(`${name}/manifest.json`);
  } catch (error) {
    const missing = new Error(`Missing ${name}. Install the engine platform package for ${platform}/${arch}.`, { cause: error });
    missing.code = 'ERR_ENGINE_PLATFORM_PACKAGE_MISSING';
    throw missing;
  }
  const entry = entryOf(platform);
  let facts;
  try {
    facts = JSON.parse(await readFile(manifestPath, 'utf8'));
  } catch (error) {
    throw invalid(name, `its manifest cannot be read`, error);
  }
  if (facts?.schema_version !== 1 || facts.platform !== platform || facts.arch !== arch || facts.engine?.path !== entry
    || !/^[0-9a-f]{64}$/u.test(facts.engine?.sha256 ?? '')) {
    throw invalid(name, `its manifest does not describe ${platform}/${arch} with the executable at ${entry}`);
  }
  return { executable: join(dirname(manifestPath), entry), sha256: facts.engine.sha256 };
}

function invalid(name, detail, cause) {
  const error = new Error(`Invalid ${name}: ${detail}.`, { cause });
  error.code = 'ERR_ENGINE_PLATFORM_PACKAGE_INVALID';
  return error;
}
