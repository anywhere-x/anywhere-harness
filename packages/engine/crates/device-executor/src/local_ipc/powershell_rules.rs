//! PowerShell selection and launch as pure logic (DV-21), carried by the
//! Device itself.
//!
//! This is the one copy of DV-21's rules. Until now they lived only under
//! `tests/` and were reached by `#[path]`; the Device had no source for them,
//! so nothing in the production module tree could select an interpreter
//! without reaching back into a test file. Moving them here means the rules
//! are compiled into the Device where the Windows command host will call them,
//! and the test that pinned them is now their caller: `tests/powershell.rs`
//! uses this module and adds nothing of its own.
//!
//! The body is byte-for-byte the rules the test already pinned. Only this
//! header changed, because it used to say the file was not part of the Device.
//!
//! Nothing here declares a capability. What is pinned down is the part of
//! DV-21 that is pure data: which PowerShell candidates are probed and in what
//! order, what counts as a passing probe, the exact launch arguments, and the
//! trusted helper environment a probe runs in. Those rules are strings and
//! lists, so they can be checked on any host against the Node implementation's
//! behaviour.
//!
//! Declaring `exec` on Windows still requires a Job Object owner (DV-11) that
//! has been accepted on a real Windows host, and that does not exist yet.
//! Until that gate passes the Device declares no command operation on Windows,
//! which is the correct state; this module changes none of that.
//!
//! The expectations in `tests/powershell/selection.rs` were produced by
//! running the real Node `platform.ts` with synthetic input, not transcribed
//! by hand.

use std::collections::BTreeMap;

/// The marker a probe prints. Nothing else on stdout is accepted.
pub const PROBE_MARKER: &str = "anywhere-powershell";

/// Sent before the caller's command when PowerShell runs in FullLanguage, so
/// its own output and the UTF-8 pipes to external processes carry no BOM.
/// In ConstrainedLanguage only PowerShell 7's verified BOM-free default may be
/// reused; every other case fails with a fixed ASCII diagnostic before the
/// caller's command runs (DV-21).
pub const POWERSHELL_UTF8: &str = "if ($ExecutionContext.SessionState.LanguageMode -eq 'FullLanguage') { $OutputEncoding = [Console]::InputEncoding = [Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false) } elseif ($PSVersionTable.PSVersion.Major -eq 7 -and [Console]::OutputEncoding.CodePage -eq 65001 -and $OutputEncoding.CodePage -eq 65001) { } else { Write-Output 'BOM-free UTF-8 PowerShell requires an explicitly writable private temporary directory on this host'; exit 127 }; ";

/// Enter the working directory the caller passed through the device `cwd`
/// parameter. The directory is never concatenated onto the command, so it
/// cannot become PowerShell source (DV-21, DV-13). A provider failure must
/// stop the command before its relative paths can be resolved elsewhere.
pub const POWERSHELL_CWD: &str =
    "try { Set-Location -LiteralPath ([Environment]::CurrentDirectory) -ErrorAction Stop } catch { Write-Output 'PowerShell could not enter the requested working directory'; exit 127 }; ";

/// The shell program a running device reports, with the syntax it declares.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selection {
    /// The absolute path that passed the probe. Fixed for the device's life.
    pub shell: String,
    pub syntax: &'static str,
}

pub const POWERSHELL_SYNTAX: &str = "PowerShell: $env:NAME for environment variables; use ; and if ($?) for command sequencing (&& is unavailable in Windows PowerShell 5.1). Windows PowerShell 5.1 needs explicitly authorized private temp for BOM-free UTF-8; unsupported strict no-write startup fails before the caller command.";

/// Environment names a Windows environment block treats as the same variable.
fn fold(name: &str) -> String {
    name.to_ascii_uppercase()
}

/// Read one variable from a case-insensitive environment. The value is
/// borrowed from `env`; `name` is only a lookup key.
fn get<'env>(env: &'env BTreeMap<String, String>, name: &str) -> Option<&'env str> {
    env.get(&fold(name)).map(String::as_str)
}

fn is_absolute_windows(path: &str) -> bool {
    let bytes = path.as_bytes();
    match bytes {
        [b'\\', b'\\', ..] => bytes.len() > 2,
        [drive, b':', rest, ..] if drive.is_ascii_alphabetic() => {
            matches!(*rest, b'\\' | b'/')
        }
        _ => false,
    }
}

/// Is this a location Node's rule refuses for `SystemRoot`? That rule is
/// `path.win32.parse(root).root === "\\"`: a UNC path with no share name
/// (`\\` or `\\root`). Such a path names no volume, so nothing can be built
/// on it. A bare drive root (`C:\`) is a real location and is accepted.
fn is_unnamed_root(path: &str) -> bool {
    match path.as_bytes() {
        [b'\\', b'\\'] => true,
        [b'\\', b'\\', ..] => !path[2..].contains('\\'),
        _ => false,
    }
}

/// A trusted location is absolute and is not an unnamed root.
fn is_location(path: &str) -> bool {
    is_absolute_windows(path) && !is_unnamed_root(path)
}

/// Every interpreter to probe, in order. PowerShell 7's standard install
/// location and PATH come first, then the system Windows PowerShell 5.1 and
/// PATH. Git Bash, WSL Bash and cmd.exe are never candidates (DV-21).
///
/// `path` entries that are not absolute are skipped: a relative entry depends
/// on the probing process's directory, which is not a fixed program path.
/// Surrounding double quotes are removed, as the shell would.
pub fn candidates(
    program_files: Option<&str>,
    system_root: Option<&str>,
    path: &str,
) -> Vec<String> {
    let directories: Vec<String> = path
        .split(';')
        .map(|entry| entry.trim_matches('"').to_owned())
        .filter(|entry| is_absolute_windows(entry))
        .collect();
    let mut list: Vec<String> = Vec::new();
    if let Some(root) = program_files.filter(|root| is_location(root)) {
        list.push(join(root, r"PowerShell\7\pwsh.exe"));
    }
    list.extend(directories.iter().map(|dir| join(dir, "pwsh.exe")));
    if let Some(root) = system_root.filter(|root| is_location(root)) {
        list.push(join(
            root,
            r"System32\WindowsPowerShell\v1.0\powershell.exe",
        ));
    }
    list.extend(directories.iter().map(|dir| join(dir, "powershell.exe")));
    let mut seen = std::collections::HashSet::new();
    list.retain(|item| seen.insert(fold(item)));
    list
}

/// Windows path join, matching `path.win32.join`. `std::path::Path::join`
/// would use the host's separator, and these rules must not depend on the
/// machine running the test. Exactly one separator separates the parts, so a
/// base with or without a trailing `\` yields the same result, and a bare
/// drive root (`C:\`) becomes `C:\System32`, never `C:System32`.
fn join(directory: &str, name: &str) -> String {
    let base = directory.trim_end_matches('\\');
    if base.ends_with(':') {
        // `C:` is drive-relative; keep the root separator it lost.
        format!("{base}\\{name}")
    } else if name.is_empty() {
        base.to_owned()
    } else {
        format!("{base}\\{name}")
    }
}

/// Select the interpreter. The first candidate whose probe exits 0 with the
/// marker on stdout wins. A probe that could not run, exited non-zero, or
/// printed anything else is not selected, and never runs a caller's command.
///
/// The probe reports through `observe`, which receives the candidate's exit
/// status and everything it wrote to stdout. Both live only for that call, so
/// a real prober can reuse one buffer, and a fixture can pass a constant. This
/// keeps the borrowed text inside the call that produced it, which a
/// return-value lifetime cannot express here.
pub fn select<F, O>(candidates: &[String], mut probe: F) -> Result<Selection, Unavailable>
where
    F: FnMut(&str, &mut dyn FnMut(Option<i32>, &str)) -> O,
{
    for candidate in candidates {
        let mut passed_probe = false;
        let mut observe = |status: Option<i32>, stdout: &str| {
            passed_probe = status == Some(0) && stdout.trim() == PROBE_MARKER;
        };
        probe(candidate, &mut observe);
        if passed_probe {
            return Ok(Selection {
                shell: candidate.clone(),
                syntax: POWERSHELL_SYNTAX,
            });
        }
    }
    Err(Unavailable)
}

/// No usable PowerShell. The device fails explicitly; it does not fall back to
/// Git Bash, WSL Bash or cmd.exe (DV-21).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unavailable;

/// Arguments for launching the selected interpreter.
///
/// A command launched on pipes has no interactive stdin; PowerShell must not prompt.
pub fn launch_arguments(command: Option<&str>) -> Result<Vec<String>, Invalid> {
    arguments(command, false)
}

/// An explicit terminal command may read from the pseudoconsole. It exits when
/// the command finishes; only a terminal without a command keeps its login shell.
/// Only the Windows exec host launches one, so elsewhere it is not built.
#[cfg(windows)]
pub(super) fn terminal_arguments(command: Option<&str>) -> Result<Vec<String>, Invalid> {
    arguments(command, true)
}

fn arguments(command: Option<&str>, terminal: bool) -> Result<Vec<String>, Invalid> {
    let mut arguments: Vec<String> = vec!["-NoLogo".into(), "-NoProfile".into()];
    match command {
        Some(command) => {
            if command.trim().is_empty() || command.contains('\0') {
                return Err(Invalid);
            }
            if !terminal {
                arguments.push("-NonInteractive".into());
            }
            arguments.push("-Command".into());
            arguments.push(format!("{POWERSHELL_UTF8}{POWERSHELL_CWD}{command}"));
        }
        None => {
            arguments.push("-NoExit".into());
            arguments.push("-Command".into());
            arguments.push(format!("{POWERSHELL_UTF8}{POWERSHELL_CWD}"));
        }
    }
    Ok(arguments)
}

/// The command is empty or carries a NUL.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Invalid;

/// The trusted environment a probe (and any launcher) starts in. It is a
/// whitelist, not the caller's environment: the caller's PATH, PSModulePath
/// and CLR startup variables cannot reach a program that has not yet dropped
/// privilege (DV-13). Only the system locations and account facts survive.
pub fn helper_environment(
    inherited: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, Untrusted> {
    let root = get(inherited, "SystemRoot")
        .filter(|root| is_location(root))
        .ok_or(Untrusted)?
        .to_owned();
    let ps_home = join(&root, r"System32\WindowsPowerShell\v1.0");
    let temporary = get(inherited, "TMP")
        .or_else(|| get(inherited, "TEMP"))
        .map(str::to_owned)
        .unwrap_or_else(|| join(&root, "Temp"));
    let mut result = BTreeMap::new();
    // `SystemRoot` and `WINDIR` carry the value as given, trailing separator
    // included; the locations built from it go through `join` so they stay
    // absolute whatever shape the root has.
    result.insert("SystemRoot".to_owned(), root.clone());
    result.insert("WINDIR".to_owned(), root.clone());
    result.insert("TMP".to_owned(), temporary.clone());
    result.insert("TEMP".to_owned(), temporary);
    let mut path = vec![join(&root, "System32"), root.clone(), ps_home.clone()];
    for (name, suffix) in [
        ("ProgramFiles", "nodejs"),
        ("ProgramFiles(x86)", "nodejs"),
        ("LOCALAPPDATA", r"Programs\nodejs"),
    ] {
        if let Some(base) = get(inherited, name) {
            path.push(join(base, suffix));
        }
    }
    result.insert("PATH".to_owned(), path.join(";"));
    result.insert("COMSPEC".to_owned(), join(&root, r"System32\cmd.exe"));
    result.insert("PSModulePath".to_owned(), join(&ps_home, "Modules"));
    for name in [
        "USERPROFILE",
        "HOMEDRIVE",
        "HOMEPATH",
        "APPDATA",
        "LOCALAPPDATA",
        "USERNAME",
        "USERDOMAIN",
        "OS",
        "PROCESSOR_ARCHITECTURE",
        "PROCESSOR_ARCHITEW6432",
        "NUMBER_OF_PROCESSORS",
    ] {
        if let Some(value) = get(inherited, name) {
            result.insert(name.to_owned(), value.to_owned());
        }
    }
    Ok(result)
}

/// `SystemRoot` is missing, relative, or a bare root.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Untrusted;

/// Whether `text` is made only of printable ASCII. The ConstrainedLanguage
/// diagnostic must be fixed ASCII so it survives any console code page
/// (DV-21). Space is printable; other control characters, newlines and
/// non-ASCII are not.
pub fn is_ascii(text: &str) -> bool {
    text.chars()
        .all(|character| character.is_ascii_graphic() || character == ' ')
}

/// The directory a probe runs in: the interpreter's own directory. Windows
/// PowerShell 5.1 otherwise may initialise its provider at PSHOME.
///
/// The directory is found by scanning for the last `\` rather than with
/// `Path::parent`: that uses the running host's separator, and on a host that
/// does not treat `\` as one it returns an empty parent for every program.
pub fn probe_directory(program: &str) -> Option<String> {
    if !is_location(program) {
        return None;
    }
    let separator = program.rfind('\\')?;
    let mut parent = program[..separator].to_owned();
    // Cutting at the separator drops it from a root: `C:\pwsh.exe` leaves
    // `C:`, `\\server\share\pwsh.exe` leaves `\\server\share`. Neither names
    // the directory on its own, so a root keeps its separator, as
    // `path.win32.dirname` does. Only a root does: an ordinary directory such
    // as `C:\Program Files\PowerShell\7` is left exactly as it is.
    if is_root_without_separator(&parent) {
        parent.push('\\');
    }
    is_location(&parent).then_some(parent)
}

/// `C:` (a drive with nothing after it) or `\\server\share` (a share with
/// nothing after it): a root whose separating `\` was cut away.
fn is_root_without_separator(path: &str) -> bool {
    let bytes = path.as_bytes();
    match bytes {
        // A drive: exactly one `:`, at index 1.
        [drive, b':'] => drive.is_ascii_alphabetic(),
        // A share: `\\server\share`, exactly three separators.
        [b'\\', b'\\', ..] => path.matches('\\').count() == 3,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_absolute_path_rules_do_not_depend_on_the_host() {
        // Each row is `path.win32` run on the same input.
        assert!(is_absolute_windows(r"C:\Windows"));
        assert!(is_absolute_windows("C:/Windows"));
        assert!(is_absolute_windows("D:/"));
        assert!(is_absolute_windows(r"C:\"));
        assert!(is_absolute_windows(r"\\server\share"));
        assert!(is_absolute_windows(r"\\server\share\dir"));
        assert!(
            !is_absolute_windows(r"C:Windows"),
            "drive-relative is not absolute"
        );
        assert!(!is_absolute_windows("relative"));
        assert!(!is_absolute_windows(""));
    }

    #[test]
    fn an_unnamed_root_is_not_a_location() {
        // Node refuses `SystemRoot` whose `parse(root).root === "\\"`.
        assert!(is_unnamed_root(r"\\"));
        assert!(is_unnamed_root(r"\\root"));
        assert!(
            !is_unnamed_root(r"\\server\share"),
            "a share is a real location"
        );
        assert!(!is_unnamed_root(r"\\server\share\dir"));
        assert!(
            !is_unnamed_root(r"C:\"),
            "a bare drive root is a real location"
        );
        assert!(is_location(r"C:\"));
        assert!(is_location(r"\\server\share"));
        assert!(!is_location(r"\\root"));
        assert!(!is_location("relative"));
    }

    #[test]
    fn join_uses_a_windows_separator_on_every_host() {
        assert_eq!(join(r"C:\dir", "x.exe"), r"C:\dir\x.exe");
        assert_eq!(join(r"C:\dir\", "x.exe"), r"C:\dir\x.exe");
        // A bare drive root must not become a drive-relative path.
        assert_eq!(join(r"C:\", r"System32\cmd.exe"), r"C:\System32\cmd.exe");
        assert_eq!(
            join(r"C:\Windows", r"System32\cmd.exe"),
            r"C:\Windows\System32\cmd.exe"
        );
    }

    #[test]
    fn probe_directory_does_not_depend_on_the_host_separator() {
        // On a host that does not treat '\' as a separator, `Path::parent`
        // returns "" here. The rules must hold wherever the test runs.
        assert_eq!(
            probe_directory(r"C:\Program Files\PowerShell\7\pwsh.exe").as_deref(),
            Some(r"C:\Program Files\PowerShell\7")
        );
        assert_eq!(
            probe_directory(r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe")
                .as_deref(),
            Some(r"C:\Windows\System32\WindowsPowerShell\v1.0")
        );
        // A program directly in a root is probed in that root, which keeps its
        // separator, as `path.win32.dirname` gives.
        assert_eq!(probe_directory(r"C:\pwsh.exe").as_deref(), Some(r"C:\"));
        assert_eq!(
            probe_directory(r"\\server\share\pwsh.exe").as_deref(),
            Some(r"\\server\share\")
        );
        assert_eq!(
            probe_directory(r"\\server\share\dir\pwsh.exe").as_deref(),
            Some(r"\\server\share\dir")
        );
        assert_eq!(probe_directory("pwsh.exe"), None, "not absolute");
        assert_eq!(
            probe_directory(r"\\root\pwsh.exe"),
            None,
            "an unnamed root is not a location"
        );
    }

    #[test]
    fn ascii_admits_printable_characters_only() {
        assert!(
            is_ascii(POWERSHELL_UTF8),
            "the UTF-8 prefix must be fixed ASCII"
        );
        assert!(is_ascii(POWERSHELL_CWD));
        assert!(is_ascii("a b"));
        assert!(!is_ascii("a\nb"));
        assert!(!is_ascii("a\tb"));
        assert!(!is_ascii("a\u{0}b"));
        assert!(!is_ascii("中文"));
        // A space must not let a control character through.
        assert!(!is_ascii("a \u{1}b"));
    }
}
