#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::os::unix::fs::MetadataExt;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};


#[cfg(any(target_os = "macos", target_os = "linux"))]
use super::super::account_home;
use super::super::{Fault, files};
use super::{OpenParams, launch_denied, location_error};

/// Managed STDIO MCP for a Run binding. It pins no directory: the launch
/// directory is the `cwd` the caller declares on each `mcp.open`, and the
/// device verifies that directory's own filesystem facts at launch (DV-48).
/// A caller holding this binding's scope can already run arbitrary commands,
/// so judging which launches were "approved" would add no safety.
pub(super) struct ManagedLaunch {
    home: String,
}

impl ManagedLaunch {
    /// Capture what a launch needs that does not belong to any request: the
    /// account's home, added to the environment a launch runs with.
    pub(super) fn capture() -> Result<Self, Fault> {
        let invalid = || files::invalid("Invalid managed STDIO MCP configuration");
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        let home = account_home().ok_or_else(invalid)?;
        // The account's profile directory, read the way the private Local
        // binding and the HTTP facts read it on this host (`USERPROFILE`),
        // never a path guessed from a literal.
        #[cfg(target_os = "windows")]
        let home = std::env::var_os("USERPROFILE")
            .map(PathBuf::from)
            .filter(|home| home.is_absolute())
            .ok_or_else(invalid)?;
        let home = home.into_os_string().into_string().map_err(|_| invalid())?;
        Ok(Self { home })
    }

    pub(super) fn authorize(
        &self,
        params: &OpenParams,
        env: &mut BTreeMap<String, String>,
    ) -> Result<PathBuf, Fault> {
        let executable = &params.command[0];
        if !(normalized_executable(executable)
            || (params.package.is_some() && package_executable(executable).is_some()))
            || env.keys().any(|key| reserved_env(key))
        {
            return Err(launch_denied());
        }
        // Two of the caller's own names that are one name to Windows would
        // collapse into a single entry in the environment block, and which
        // value the peer would see is not the caller's decision to leave to
        // chance. Refused here, before anything is approved or launched.
        #[cfg(target_os = "windows")]
        if !distinct_env_names(env) {
            return Err(launch_denied());
        }
        if let Some(package) = &params.package {
            if !valid_package_segment(&package.name) || !valid_package_segment(&package.version) {
                return Err(files::invalid("Invalid MCP program package declaration"));
            }
        }
        // The launch directory is the one the caller declares, checked for its
        // own safety facts now — never a directory this binding pinned earlier.
        let cwd = launch_directory(Path::new(&params.cwd))?;
        match &params.package {
            // A packaged launch runs below `assets/` of the request's data root.
            Some(_) => {
                package_directory(Path::new(&params.root), &cwd)?;
                #[cfg(target_os = "windows")]
                if let Some(relative) = package_executable(executable) {
                    let binary = cwd.join(relative);
                    let resolved = fs::canonicalize(&binary).map_err(|_| launch_denied())?;
                    if strip_verbatim(&resolved) != binary {
                        return Err(launch_denied());
                    }
                    windows_private(&binary, false).map_err(|_| launch_denied())?;
                    for directory in binary.ancestors().skip(1).take_while(|directory| *directory != cwd.as_path()) {
                        windows_private(directory, true).map_err(|_| launch_denied())?;
                    }
                }
                #[cfg(any(target_os = "macos", target_os = "linux"))]
                if let Some(relative) = package_executable(executable) {
                    let binary = cwd.join(relative);
                    let metadata = fs::symlink_metadata(&binary).map_err(|_| launch_denied())?;
                    if !metadata.is_file() || fs::canonicalize(&binary).ok().as_deref() != Some(binary.as_path()) {
                        return Err(launch_denied());
                    }
                }
            }
            // A bare launch runs in the directory the caller declared, which
            // `launch_directory` just verified. There is no second directory to
            // compare against: this binding pins none.
            None => {}
        }
        trusted_environment(env, &self.home)?;
        Ok(cwd)
    }

}

/// The caller's launch directory: an absolute path that is its own real,
/// existing, non-link spelling, and a directory of this account. What the
/// caller may launch there is the caller's decision (DV-48).
///
/// The stricter "no group or other permission" rule belongs to a **package
/// directory** (`assets/mcp/<name>/<version>`), where another account writing
/// the file would be another account choosing the code this process runs. An
/// ordinary launch directory is the caller's own working directory — a home
/// directory, a checkout — and normal permissions there are not a defect.
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(super) fn launch_directory(cwd: &Path) -> Result<PathBuf, Fault> {
    directory_identity(cwd).ok_or_else(location_error)?;
    let metadata = fs::symlink_metadata(cwd).map_err(|_| location_error())?;
    if metadata.uid() != rustix::process::geteuid().as_raw() {
        return Err(location_error());
    }
    Ok(cwd.to_owned())
}

#[cfg(target_os = "windows")]
pub(super) fn launch_directory(cwd: &Path) -> Result<PathBuf, Fault> {
    directory_identity(cwd).ok_or_else(location_error)
}

/// The DV-48 facts of a package launch directory, given in full by the caller
/// in `mcp.open`: it is below `assets/` of the request's data root, and its own
/// safety facts hold. The device spells no layout below `assets/`: how many
/// segments the path has and what they mean is the caller's declaration, never
/// something this check derives from `name` or `version`.
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(super) fn package_directory(root: &Path, cwd: &Path) -> Result<(), Fault> {
    launch_directory(cwd)?;
    // A package directory is shared by version with exactly one content, so
    // another account being able to write it would be that account choosing
    // the code (DV-48's minimum).
    let metadata = fs::symlink_metadata(cwd).map_err(|_| location_error())?;
    if metadata.mode() & 0o077 != 0 {
        return Err(location_error());
    }
    // A strict descendant of `<data root>/assets`: the real path of `assets`
    // itself, compared by whole path components, so `assets` as a prefix of
    // another name (`assets-old/x`) is not inside it.
    let assets = fs::canonicalize(root.join("assets")).map_err(|_| location_error())?;
    if !cwd.starts_with(&assets) || cwd == assets {
        return Err(location_error());
    }
    Ok(())
}

#[cfg(target_os = "windows")]
pub(super) fn package_directory(root: &Path, cwd: &Path) -> Result<(), Fault> {
    launch_directory(cwd)?;
    let assets = root.join("assets");
    let assets = directory_identity(&assets).ok_or_else(location_error)?;
    if cwd == assets || !cwd.starts_with(&assets) {
        return Err(location_error());
    }
    // A version directory may remain in use across calls. Check the private
    // directories up through the assets root before starting its executable.
    for directory in cwd.ancestors() {
        windows_private(directory, true)?;
        if directory == assets {
            break;
        }
    }
    Ok(())
}

#[cfg(target_os = "windows")]
fn windows_private(path: &Path, directory: bool) -> Result<(), Fault> {
    use anywhere_device_job_windows::{file_access::verify_private, filesystem::{self, OpenKind}};
    use std::os::windows::fs::MetadataExt;

    // Open the object itself so the ACL and the kind both belong to that handle.
    let kind = if directory { OpenKind::Directory } else { OpenKind::Read };
    let file = filesystem::open(None, path, kind).map_err(|_| location_error())?;
    let metadata = file.metadata().map_err(|_| location_error())?;
    const REPARSE_POINT: u32 = 0x400;
    let correct_kind = if directory { metadata.is_dir() } else { metadata.is_file() };
    if !correct_kind || metadata.file_attributes() & REPARSE_POINT != 0 {
        return Err(location_error());
    }
    verify_private(&file).and_then(|privacy| privacy.ensure_private()).map_err(|_| location_error())
}

fn package_executable(executable: &str) -> Option<&str> {
    let relative = executable.strip_prefix("./")?;
    (!relative.contains(['\\', ':'])
        && relative.split('/').all(|part| !matches!(part, "" | "." | "..")))
    .then_some(relative)
}

/// One path segment of a package declaration (`name` or `version`): what the
/// contract admits — nonempty, at most 255 bytes, not `.` or `..`, and no
/// separator, drive colon or NUL, so it can only ever name one directory.
fn valid_package_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment.len() <= 255
        && !segment.contains(['/', '\\', ':', '\0'])
        && !matches!(segment, "." | "..")
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn directory_identity(cwd: &Path) -> Option<(u64, u64)> {
    if !cwd.is_absolute() || cwd.parent().is_none() || cwd.to_str().is_none() {
        return None;
    }
    let resolved = fs::canonicalize(cwd).ok()?;
    if resolved.as_os_str() != cwd.as_os_str() {
        return None;
    }
    let metadata = fs::symlink_metadata(cwd).ok()?;
    metadata.is_dir().then(|| (metadata.dev(), metadata.ino()))
}

/// Add the trusted values a launched peer runs with on POSIX: the two
/// locations it cannot be left without. Everything else in `env` is the
/// caller's, already checked against the reserved names.
#[cfg(any(target_os = "macos", target_os = "linux"))]
fn trusted_environment(env: &mut BTreeMap<String, String>, home: &str) -> Result<(), Fault> {
    env.insert("PATH".to_owned(), "/usr/bin:/bin".to_owned());
    env.insert("HOME".to_owned(), home.to_owned());
    Ok(())
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn normalized_executable(exe: &str) -> bool {
    exe.strip_prefix('/').is_some_and(|rest| {
        rest.split_terminator('/')
            .all(|component| !matches!(component, "" | "." | ".."))
    })
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn reserved_env(key: &str) -> bool {
    const EXACT: &[&str] = &[
        "PATH", "PWD", "HOME", "BASH_ENV", "ENV", "NODE_OPTIONS", "NODE_PATH", "PYTHONPATH",
        "PYTHONHOME", "RUBYOPT", "RUBYLIB", "PERL5OPT", "PERL5LIB", "JAVA_TOOL_OPTIONS",
        "JDK_JAVA_OPTIONS", "CLASSPATH", "GLIBC_TUNABLES", "GCONV_PATH", "LOCPATH", "NLSPATH",
    ];
    EXACT.contains(&key) || ["LD_", "DYLD_", "MALLOC_"].iter().any(|prefix| key.starts_with(prefix))
}

// ---- Windows ---------------------------------------------------------------
//
// The same three questions, answered for a Windows host. The digest a launch
// is approved by does not change: it is still over the caller's original
// `name`, `command` and `env`. What changes is which launches are
// admissible at all, and what the peer is given on top of what it asked for.

/// The directory's identity on Windows is its canonical path: `std::fs`
/// exposes no device and inode here, and a canonical path is already the one
/// name the directory has. The captured `cwd` must be its own canonical form
/// — the plain `C:\…` spelling, with `fs::canonicalize`'s verbatim
/// (`\\?\`) prefix stripped — so a symlink, a `..` component or a short 8.3
/// name is refused at capture rather than silently normalised. The same
/// function runs on every re-check, so a directory replaced by a different
/// one at the same name, or reached through a new link, is caught by the
/// comparison.
#[cfg(target_os = "windows")]
fn directory_identity(cwd: &Path) -> Option<PathBuf> {
    if !cwd.is_absolute() || cwd.parent().is_none() || cwd.to_str().is_none() {
        return None;
    }
    let resolved = fs::canonicalize(cwd).ok()?;
    if !resolved.is_dir() {
        return None;
    }
    let plain = strip_verbatim(&resolved);
    // Only the plain spelling is a stable identity: a verbatim `cwd` would
    // compare equal to itself but would be launched as a different string.
    if plain != cwd {
        return None;
    }
    Some(plain)
}

/// `C:\…` for `\\?\C:\…`; anything else unchanged. The prefix
/// `fs::canonicalize` adds is the only difference between the canonical
/// path and the plain one a caller writes.
#[cfg(target_os = "windows")]
fn strip_verbatim(path: &Path) -> PathBuf {
    use std::os::windows::ffi::{OsStrExt, OsStringExt};
    const PREFIX: &[u16] = &[92, 92, 63, 92]; // \\?\
    let units: Vec<u16> = path.as_os_str().encode_wide().collect();
    if units.starts_with(PREFIX) {
        PathBuf::from(std::ffi::OsString::from_wide(&units[PREFIX.len()..]))
    } else {
        path.to_owned()
    }
}

/// Replace the caller's view with the trusted launch environment a peer runs
/// in on Windows: the DV-21 helper whitelist, built from this account's own
/// inherited environment, plus the account's profile directory as `HOME`.
///
/// Nothing the caller supplied survives except what it asked for that is not
/// reserved: the caller's entries stay in `env` (they were checked by
/// `reserved_env`), and every name the whitelist owns is written here with
/// its trusted value, so the peer never sees a caller-chosen `PATH`,
/// `PSModulePath` or profile location. There is no search path beyond
/// `System32` and no loader-injection name, because the whitelist has none.
#[cfg(target_os = "windows")]
fn trusted_environment(env: &mut BTreeMap<String, String>, home: &str) -> Result<(), Fault> {
    let inherited: BTreeMap<String, String> = std::env::vars_os()
        .filter_map(|(name, value)| {
            let name = name.into_string().ok()?;
            let value = value.into_string().ok()?;
            Some((name.to_ascii_uppercase(), value))
        })
        .collect();
    let trusted = super::super::powershell_rules::helper_environment(&inherited)
        .map_err(|_| launch_denied())?;
    for (name, value) in trusted {
        env.insert(name, value);
    }
    env.insert("HOME".to_owned(), home.to_owned());
    Ok(())
}

/// A Windows launch names its program by an absolute drive path: `C:\…`, with
/// no empty, `.` or `..` component, and the resolved path must still start
/// with the same drive root. A bare name, a `PATH` search, a UNC path, a
/// drive-relative `C:foo` and a verbatim `\\?\` path are all refused — the
/// Device launches exactly the file the approved digest names, found by no
/// other route.
#[cfg(target_os = "windows")]
fn normalized_executable(exe: &str) -> bool {
    let bytes = exe.as_bytes();
    let [drive, b':', separator, rest @ ..] = bytes else {
        return false;
    };
    if !drive.is_ascii_alphabetic() || *separator != b'\\' {
        return false;
    }
    let rest = match std::str::from_utf8(rest) {
        Ok(rest) => rest,
        Err(_) => return false,
    };
    if rest.is_empty() || rest.ends_with('\\') || rest.contains('/') {
        return false;
    }
    if rest.split_terminator('\\').any(|part| matches!(part, "" | "." | "..")) {
        return false;
    }
    // The file must exist and resolve to itself: a symlinked program is a
    // different file than the one the digest approved.
    let Ok(resolved) = fs::canonicalize(exe) else {
        return false;
    };
    let same = resolved == Path::new(exe) || strip_verbatim(&resolved) == Path::new(exe);
    same && resolved.is_file()
}

/// Whether no two of the caller's names are the same name to Windows.
///
/// The environment block compares names case-insensitively, so `foo` and
/// `FOO` are one variable there while they are two keys of the map. This is
/// about the caller's own names only: the names the trusted environment owns
/// are already refused by [`reserved_env`], which folds the same way.
#[cfg(target_os = "windows")]
fn distinct_env_names(env: &BTreeMap<String, String>) -> bool {
    let mut folded: Vec<String> = env.keys().map(|key| key.to_ascii_uppercase()).collect();
    folded.sort_unstable();
    folded.dedup();
    folded.len() == env.len()
}

/// A caller may not supply any name the trusted environment owns, nor any
/// name that injects into a program's loading. Names are compared the way
/// the Windows environment block compares them: ASCII case-insensitively,
/// so `path`, `Path` and `PATH` are one name.
#[cfg(target_os = "windows")]
fn reserved_env(key: &str) -> bool {
    let folded = key.to_ascii_uppercase();
    const OWNED: &[&str] = &[
        // The DV-21 helper whitelist: every name `helper_environment` sets.
        "SYSTEMROOT", "WINDIR", "TMP", "TEMP", "PATH", "COMSPEC", "PSMODULEPATH",
        "USERPROFILE", "HOMEDRIVE", "HOMEPATH", "APPDATA", "LOCALAPPDATA", "USERNAME",
        "USERDOMAIN", "OS", "PROCESSOR_ARCHITECTURE", "PROCESSOR_ARCHITEW6432",
        "NUMBER_OF_PROCESSORS",
        // The trusted values this module adds.
        "HOME", "PWD",
    ];
    if OWNED.contains(&folded.as_str()) {
        return true;
    }
    // Loader and runtime injection: what a program reads before its own code
    // runs, or instead of its own modules.
    const INJECTION: &[&str] = &[
        "NODE_OPTIONS", "NODE_PATH", "PYTHONPATH", "PYTHONHOME", "RUBYOPT", "RUBYLIB",
        "PERL5OPT", "PERL5LIB", "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "CLASSPATH",
        "PWSH_MODULE_PATH", "POWERSHELL_TELEMETRY_OPTOUT",
    ];
    if INJECTION.contains(&folded.as_str()) {
        return true;
    }
    // `COMSPEC` is listed above; a name starting with these is a loader or
    // shim hook.
    ["LD_", "DYLD_", "MALLOC_"].iter().any(|prefix| folded.starts_with(prefix))
}
