/* Windows' own copies of the tools the scripts run by name. Under Git Bash the PATH puts its GNU
 * namesakes first: its `whoami` has no `/user`, and its `tar` reads the `C:` of an archive path as
 * a remote host ("Cannot connect to C: resolve failed"). The same terminal started from PowerShell
 * or cmd.exe finds the system tools, so the result of a script used to depend on the shell that
 * ran it. The scripts name the system copies by their full path there, as `worktree.mjs` already
 * named PowerShell; on every other host the name is the program. */
import { join } from "node:path";

/** The command to run for a tool Windows ships in System32: `tar`, `whoami`. */
export function systemTool(name) {
  if (process.platform !== "win32") return name;
  const root = process.env.SystemRoot ?? process.env.SYSTEMROOT ?? "C:\\Windows";
  return join(root, "System32", `${name}.exe`);
}
