import { ConfigError } from './errors.js';
import { constants } from 'node:fs';
import { mkdir, lstat, open, link, unlink, rename, realpath, readdir } from 'node:fs/promises';
import { randomBytes, createHash } from 'node:crypto';
import { homedir } from 'node:os';
import { isAbsolute, join, resolve } from 'node:path';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

export const random = () => randomBytes(32).toString('base64url');
export const digest = (value) => createHash('sha256').update(value).digest('hex');
const windows = process.platform === 'win32';
const invalid = () =>
  new ConfigError('Invalid or inaccessible private Device state; the existing identity was not replaced');

export function directory(override) {
  if (override !== undefined) {
    if (typeof override !== 'string' || !isAbsolute(override) || override.includes('\0'))
      throw new ConfigError('identityDir must be an absolute path');
    return resolve(override);
  }
  // Never probe a login keychain that may display an authorization dialog.
  const home = homedir();
  if (!isAbsolute(home)) throw invalid();
  if (windows) return join(home, 'AppData', 'Local', 'AnywhereDevice');
  if (process.platform === 'darwin') return join(home, 'Library', 'Application Support', 'AnywhereDevice');
  return join(home, '.local', 'state', 'anywhere-device');
}

// Only operate on an owner-controlled, dedicated profile. Windows chmod alone
// cannot restrict access, so seal new directories and verify existing ACLs.
async function windowsPrivate(dir, create) {
  const root = process.env.SystemRoot;
  if (!root || !isAbsolute(root)) throw invalid();
  const script = `$ErrorActionPreference='Stop';$p=$env:AW_PRIVATE_DIR;$u=[Security.Principal.WindowsIdentity]::GetCurrent().User;
    $a=Get-Acl -LiteralPath $p;if($a.GetOwner([Security.Principal.SecurityIdentifier]) -ne $u){throw 'owner'};
    if($env:AW_INIT -eq 'yes'){
      $a=[Security.AccessControl.DirectorySecurity]::new();$a.SetAccessRuleProtection($true,$false);
      $a.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new($u,'FullControl','ContainerInherit,ObjectInherit','None','Allow'));
      Set-Acl -LiteralPath $p -AclObject $a;$a=Get-Acl -LiteralPath $p
    };
    foreach($r in $a.GetAccessRules($true,$true,[Security.Principal.SecurityIdentifier])){
      if($r.AccessControlType -eq 'Allow' -and $r.IdentityReference -ne $u -and $r.IdentityReference.Value -notin @('S-1-5-18','S-1-5-32-544')){throw 'acl'}
    }`;
  await promisify(execFile)(
    join(root, 'System32', 'WindowsPowerShell', 'v1.0', 'powershell.exe'),
    [
      '-NoLogo',
      '-NoProfile',
      '-NonInteractive',
      '-EncodedCommand',
      Buffer.from(script, 'utf16le').toString('base64'),
    ],
    {
      windowsHide: true,
      timeout: 10_000,
      env: { SystemRoot: root, AW_PRIVATE_DIR: dir, AW_INIT: create ? 'yes' : 'no' },
    },
  );
}

export async function profile(override, create = false) {
  const dir = directory(override);
  let made = false;
  try {
    if (create) made = (await mkdir(dir, { recursive: true, mode: 0o700 })) !== undefined;
    const info = await lstat(dir);
    if (!info.isDirectory() || info.isSymbolicLink()) throw invalid();
    if (windows) await windowsPrivate(dir, made);
    else if (info.uid !== process.getuid() || info.mode & 0o077) throw invalid();
    return await realpath(dir);
  } catch (e) {
    if (!create && e.code === 'ENOENT') return undefined;
    throw invalid();
  }
}

export async function read(path) {
  let file;
  try {
    const prior = await lstat(path);
    if (!prior.isFile() || prior.isSymbolicLink()) throw invalid();
    file = await open(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0));
    const st = await file.stat();
    if (!st.isFile() || st.ino !== prior.ino || st.dev !== prior.dev || st.size > 16384) throw invalid();
    if (windows) await windowsPrivate(path, false);
    else if (st.uid !== process.getuid() || st.mode & 0o077) throw invalid();
    const value = JSON.parse(await file.readFile('utf8'));
    if (!value || Array.isArray(value) || typeof value !== 'object') throw invalid();
    return value;
  } catch (error) {
    if (!file && error.code === 'ENOENT') return undefined;
    throw invalid();
  } finally {
    await file?.close();
  }
}

// Publish complete bytes. Concurrent initializers must read the same winner.
export async function publish(path, bytes, replace = false) {
  const temp = path + '.' + random() + '.tmp';
  const file = await open(temp, 'wx', 0o600);
  try {
    try {
      // Token exports may be outside the profile. Verify the actual inherited ACL before writing.
      if (windows) await windowsPrivate(temp, false);
      await file.writeFile(bytes);
      await file.sync();
    } finally {
      await file.close();
    }
    if (replace) await rename(temp, path);
    else {
      try {
        await link(temp, path);
      } catch (e) {
        if (e.code === 'EEXIST') return false;
        throw e;
      }
    }
    return true;
  } finally {
    await unlink(temp).catch((e) => {
      if (e.code !== 'ENOENT') throw e;
    });
  }
}

export async function identity(dir, create = false) {
  const path = join(dir, 'identity.json');
  let value = await read(path);
  if (!value && create) {
    // A missing profile identity alongside an existing WS binding is data loss, not first use.
    if ((await readdir(dir)).some((name) => /^ws-[a-f0-9]{64}(?:\.endpoint)?\.json$/.test(name))) {
      value = await read(path);
    } else {
      await publish(path, JSON.stringify({ operation: random(), transport: random() }));
      value = await read(path);
    }
  }
  if (!validSecret(value?.operation) || !validSecret(value.transport) || value.transport === value.operation)
    throw invalid();
  return value;
}
function validSecret(value) {
  return (
    typeof value === 'string' &&
    value.length === 43 &&
    Buffer.from(value, 'base64url').length === 32 &&
    Buffer.from(value, 'base64url').toString('base64url') === value
  );
}

export async function binding(dir, url) {
  const key = join(dir, `ws-${digest(url)}`);
  const path = key + '.json';
  const receipt = key + '.endpoint.json';
  let value = await read(path);
  const saved = await read(receipt);
  if (!value && saved) value = await read(path);
  if (!value && !saved) {
    await publish(path, JSON.stringify({ reconnect: random() }));
    value = await read(path);
  }
  if (!validSecret(value?.reconnect)) throw invalid();
  const verifier = digest(value.reconnect);
  const validEndpoint = (id) => typeof id === 'string' && /^dep_[A-Za-z0-9_-]{32,128}$/.test(id);
  if (saved && (saved.verifier !== verifier || !validEndpoint(saved.endpoint))) throw invalid();
  return {
    reconnectToken: value.reconnect,
    endpoint: saved?.endpoint,
    async confirm(endpoint) {
      if (!validEndpoint(endpoint)) throw invalid();
      // First confirmation wins, even when two hosts race. Never replace a different address.
      if (!saved) await publish(receipt, JSON.stringify({ verifier, endpoint }));
      const winner = saved ?? (await read(receipt));
      if (winner?.verifier !== verifier || winner.endpoint !== endpoint) throw invalid();
    },
  };
}
