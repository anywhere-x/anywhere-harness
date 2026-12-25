import { execFile } from 'node:child_process';
import path from 'node:path';
import { promisify } from 'node:util';

/** chmod does not enforce Windows privacy. Modify only the file DACL through
 * a FileStream opened with explicit WRITE_DAC, not SACL/owner privileges. */
export async function secureWindowsFile(file: string): Promise<void> {
  const root = process.env.SystemRoot ?? process.env.SYSTEMROOT;
  if (!root || !path.win32.isAbsolute(root) || path.win32.parse(root).root === '\\') throw new Error('Trusted Windows SystemRoot is required');
  const quote = (value: string) => "'" + value.replaceAll("'", "''") + "'";
  const script = [
    "$ErrorActionPreference='Stop'",
    "$user=[Security.Principal.WindowsIdentity]::GetCurrent().User",
    "$acl=[Security.AccessControl.FileSecurity]::new();$acl.SetAccessRuleProtection($true,$false)",
    "foreach($sid in @($user,[Security.Principal.SecurityIdentifier]::new('S-1-5-18'),[Security.Principal.SecurityIdentifier]::new('S-1-5-32-544'))){$acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new($sid,'FullControl','Allow'))}",
    "$f=[IO.FileStream]::new(" + quote(file) + ",[IO.FileMode]::Open,([Security.AccessControl.FileSystemRights]'Read,Write,ChangePermissions'),[IO.FileShare]::ReadWrite,4096,[IO.FileOptions]::None)",
    "try{if($f.GetAccessControl().GetOwner([Security.Principal.SecurityIdentifier]) -ne $user){throw 'Configuration owner is not the current OS user'};$f.SetAccessControl($acl)}finally{$f.Dispose()}",
  ].join('; ');
  const home = path.win32.join(root, 'System32/WindowsPowerShell/v1.0');
  const env: NodeJS.ProcessEnv = { SystemRoot: root, WINDIR: root, PATH: path.win32.join(root, 'System32') };
  for (const name of ['TEMP','TMP','USERPROFILE','APPDATA','LOCALAPPDATA']) if (process.env[name]) env[name]=process.env[name];
  await promisify(execFile)(path.win32.join(home, 'powershell.exe'), ['-NoLogo','-NoProfile','-NonInteractive','-EncodedCommand',Buffer.from(script,'utf16le').toString('base64')], { env, cwd:home, windowsHide:true, timeout:10000 });
}
