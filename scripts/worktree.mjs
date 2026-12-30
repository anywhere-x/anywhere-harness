import { spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import {
  chmodSync, cpSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, readlinkSync,
  realpathSync, renameSync, rmSync, writeFileSync,
} from "node:fs";
import { homedir, tmpdir } from "node:os";
import { basename, dirname, isAbsolute, join, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { systemTool } from "./host-tools.mjs";
import { driverTargetDir } from "./rust-target-cache.mjs";

const usage = `Usage:
  npm run worktree -- create <name> [<start-point>]
  npm run worktree -- remove <name>

Create a codex/<name> branch under ~/.codex/worktrees and run setup there.
Remove archives Git changes and non-ignored untracked files in ~/.codex/worktree-archives.
`;
const gitOptions = { maxBuffer: 64 * 1024 * 1024 };
const gitEnv = { ...process.env };
const diffArgs = [
  "diff", "--binary", "--full-index", "--no-ext-diff", "--no-textconv", "--no-relative",
  "--src-prefix=a/", "--dst-prefix=b/",
];

function completed(command, args, options) {
  const result = spawnSync(command, args, options);
  if (result.error) throw result.error;
  return result;
}

function git(cwd, ...args) {
  const result = completed("git", args, { ...gitOptions, cwd, env: gitEnv });
  if (result.status !== 0) throw new Error(result.stderr.toString().trim() || `git ${args[0]} failed`);
  return result.stdout;
}

function capture(tree) {
  if (git(tree, "ls-files", "--unmerged", "-z").length) {
    throw new Error("Resolve merge conflicts before archiving this worktree.");
  }
  if (git(tree, "ls-files", "--stage", "-z").toString().split("\0").some(entry => entry.startsWith("160000 "))) {
    throw new Error("Archive submodules separately before removing a worktree with submodules.");
  }
  const head = git(tree, "rev-parse", "HEAD").toString().trim();
  const branch = git(tree, "symbolic-ref", "--short", "HEAD").toString().trim();
  const staged = git(tree, ...diffArgs, "--cached", head, "--");
  const unstaged = git(tree, ...diffArgs, "--");
  const status = git(tree, "status", "--porcelain=v1", "-z", "--no-renames", "--untracked-files=no");
  const intentToAdd = status.toString("utf8").split("\0")
    .filter(entry => entry.startsWith(" A ")).map(entry => entry.slice(3));
  const untracked = git(tree, "ls-files", "--others", "--exclude-standard", "-z");
  const files = untracked.toString("utf8").split("\0").filter(Boolean);
  if (!Buffer.from(untracked.toString("utf8")).equals(untracked)) {
    throw new Error("The worktree contains a filename that cannot be represented as UTF-8.");
  }
  return { head, branch, staged, unstaged, intentToAdd, files };
}

function untrackedDigest(path) {
  const info = lstatSync(path);
  if (info.isSymbolicLink()) return `link:${readlinkSync(path)}`;
  if (!info.isFile()) throw new Error(`Cannot archive non-file Git entry ${path}.`);
  return `${info.mode}:${createHash("sha256").update(readFileSync(path)).digest("hex")}`;
}

function protectArchiveDirectory(directory) {
  if (process.platform !== "win32") return;
  const sidOutput = spawnSync(systemTool("whoami"), ["/user", "/fo", "csv", "/nh"], { encoding: "utf8", windowsHide: true });
  if (sidOutput.status !== 0) throw new Error("Could not identify the Windows account for archive permissions.");
  const userSid = sidOutput.stdout.match(/S-1-\d+(?:-\d+)+/u)?.[0];
  if (!userSid) throw new Error("Could not read the Windows account SID for archive permissions.");
  const powershell = join(process.env.SystemRoot ?? process.env.SYSTEMROOT ?? "C:\\Windows",
    "System32", "WindowsPowerShell", "v1.0", "powershell.exe");
  const script = String.raw`
$ErrorActionPreference = 'Stop'
$path = $env:ANYWHERE_ARCHIVE_DIRECTORY
$acl = New-Object System.Security.AccessControl.DirectorySecurity
$acl.SetAccessRuleProtection($true, $false)
foreach ($entry in @($acl.Access)) { [void]$acl.RemoveAccessRuleSpecific($entry) }
$inheritance = [System.Security.AccessControl.InheritanceFlags]::ContainerInherit -bor [System.Security.AccessControl.InheritanceFlags]::ObjectInherit
foreach ($sid in @($env:ANYWHERE_ARCHIVE_USER_SID, 'S-1-5-18', 'S-1-5-32-544')) {
  $rule = [System.Security.AccessControl.FileSystemAccessRule]::new(
    ([System.Security.Principal.SecurityIdentifier]::new($sid)),
    [System.Security.AccessControl.FileSystemRights]::FullControl,
    $inheritance, [System.Security.AccessControl.PropagationFlags]::None,
    [System.Security.AccessControl.AccessControlType]::Allow)
  [void]$acl.AddAccessRule($rule)
}
Set-Acl -LiteralPath $path -AclObject $acl
$check = Get-Acl -LiteralPath $path
$rows = @($check.Access | ForEach-Object {
  [pscustomobject]@{
    sid = $_.IdentityReference.Translate([System.Security.Principal.SecurityIdentifier]).Value
    rights = [int]$_.FileSystemRights
    inheritance = [int]$_.InheritanceFlags
    inherited = $_.IsInherited
    allow = $_.AccessControlType -eq [System.Security.AccessControl.AccessControlType]::Allow
  }
})
ConvertTo-Json -InputObject $rows -Compress
`;
  const result = spawnSync(powershell, ["-NoLogo", "-NoProfile", "-NonInteractive", "-Command", script], {
    encoding: "utf8", windowsHide: true,
    env: { ...process.env, ANYWHERE_ARCHIVE_DIRECTORY: directory, ANYWHERE_ARCHIVE_USER_SID: userSid },
  });
  if (result.status !== 0) throw new Error(`Could not protect the Windows worktree archive directory: ${result.stderr || result.stdout}`);
  let entries;
  try { entries = JSON.parse(result.stdout); }
  catch { throw new Error("Could not verify the Windows worktree archive permissions."); }
  if (!Array.isArray(entries)) entries = [entries];
  const expected = [userSid, "S-1-5-18", "S-1-5-32-544"].sort();
  if (entries.length !== expected.length
    || JSON.stringify(entries.map(entry => entry.sid).sort()) !== JSON.stringify(expected)
    || entries.some(entry => entry.rights !== 2032127 || entry.inheritance !== 3 || entry.inherited || !entry.allow)) {
    throw new Error(`Windows worktree archive permissions do not match the private user, System and Administrators ACL: ${JSON.stringify(entries)}`);
  }
}

export function archiveWorktree(tree, name, { createArchive, archiveDirectory } = {}) {
  const archiveDir = archiveDirectory ?? join(homedir(), ".codex", "worktree-archives");
  mkdirSync(archiveDir, { recursive: true, mode: 0o700 });
  protectArchiveDirectory(archiveDir);
  const temporary = mkdtempSync(join(archiveDir, ".archive-"));
  try {
    const snapshot = capture(tree);
    const payload = join(temporary, "payload");
    mkdirSync(join(payload, "untracked"), { recursive: true });
    const { head, branch, staged, unstaged, intentToAdd, files } = snapshot;
    writeFileSync(join(payload, "metadata.json"),
      JSON.stringify({ head, branch, worktree: tree, intentToAdd }, null, 2) + "\n");
    writeFileSync(join(payload, "staged.patch"), staged);
    writeFileSync(join(payload, "unstaged.patch"), unstaged);
    for (const file of files) {
      const source = join(tree, file);
      untrackedDigest(source);
      const destination = join(payload, "untracked", file);
      mkdirSync(dirname(destination), { recursive: true });
      cpSync(source, destination, { verbatimSymlinks: true });
    }

    const pending = join(temporary, "archive.tar.gz");
    const result = createArchive
      ? createArchive(payload, pending)
      : completed(systemTool("tar"), ["-czf", pending, "."], { cwd: payload, stdio: "inherit" });
    if (result.status !== 0) throw new Error("Could not complete the archive.");
    if (process.platform !== "win32") chmodSync(pending, 0o600);
    const current = capture(tree);
    if (current.head !== head || current.branch !== branch || !current.staged.equals(staged)
      || !current.unstaged.equals(unstaged) || JSON.stringify(current.files) !== JSON.stringify(files)
      || JSON.stringify(current.intentToAdd) !== JSON.stringify(intentToAdd)
      || files.some(file => untrackedDigest(join(tree, file)) !== untrackedDigest(join(payload, "untracked", file)))) {
      throw new Error("Worktree files changed during archiving. Stop editing and retry.");
    }
    const archive = join(archiveDir, `${name}-${randomUUID()}.tar.gz`);
    renameSync(pending, archive);
    return archive;
  } finally {
    rmSync(temporary, { recursive: true, force: true });
  }
}

function registeredLinkedWorktree(cwd, tree) {
  const entries = git(cwd, "worktree", "list", "--porcelain", "-z").toString().split("\0\0");
  return entries.slice(1).some(entry => {
    const first = entry.split("\0")[0];
    if (!first.startsWith("worktree ")) return false;
    try { return relative(realpathSync(first.slice("worktree ".length)), tree) === ""; }
    catch { return false; }
  });
}

function main(args) {
  if (args.length === 1 && args[0] === "--help") {
    console.log(usage);
    return 0;
  }
  const [action, name, start = "HEAD"] = args;
  if (((action !== "create" || args.length > 3) && (action !== "remove" || args.length !== 2))
    || !/^[a-zA-Z0-9][a-zA-Z0-9_-]*$/.test(name ?? "")) {
    console.error(usage);
    return 2;
  }
  const cwd = realpathSync(".");
  const variables = git(cwd, "rev-parse", "--local-env-vars").toString().trim().split("\n");
  for (const key of variables) delete gitEnv[key];
  const common = git(cwd, "rev-parse", "--path-format=absolute", "--git-common-dir").toString().trim();
  const base = join(homedir(), ".codex", "worktrees");
  const tree = join(base, name, basename(dirname(common)));
  if (action === "create") {
    const commit = git(cwd, "rev-parse", "--verify", "--end-of-options", `${start}^{commit}`).toString().trim();
    mkdirSync(base, { recursive: true });
    mkdirSync(dirname(tree), { recursive: true });
    if (realpathSync(dirname(tree)) !== join(realpathSync(base), name)) {
      throw new Error("The named worktree directory resolves outside its expected location.");
    }
    git(cwd, "worktree", "add", "-b", `codex/${name}`, "--", tree, commit);
    console.log(`Worktree created at ${tree}`);
    const npm = process.env.npm_execpath;
    const setup = completed(npm ? process.execPath : "npm", [...(npm ? [npm] : []), "run", "setup"], {
      cwd: tree, stdio: "inherit", env: { ...gitEnv, ANYWHERE_DRIVER_TARGET_DIR: driverTargetDir() },
    });
    return setup.status ?? 1;
  }
  const linked = realpathSync(tree);
  const fromTree = relative(linked, cwd);
  if (relative(linked, join(realpathSync(base), name, basename(dirname(common)))) !== ""
    || !registeredLinkedWorktree(cwd, linked) || fromTree === ""
    || (!isAbsolute(fromTree) && !fromTree.startsWith(".." + sep) && fromTree !== "..")) {
    throw new Error("Run remove from outside the named linked worktree.");
  }
  const archive = archiveWorktree(linked, name);
  console.log(`Worktree archived at ${archive}`);
  git(cwd, "worktree", "remove", "--force", "--", linked);
  console.log(`Worktree removed at ${linked}`);
  return 0;
}

if (process.argv[1] && realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url))) {
  try {
    process.exitCode = main(process.argv.slice(2));
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
