//! Operating-system inputs required by an otherwise isolated Engine fixture.

/// Windows needs SystemRoot to load the Winsock provider catalogue, and a Device started there
/// needs the account's profile location too before its HTTP entry listens (measured 2026-12-31:
/// with SystemRoot alone it answers `Device HTTP is unavailable`; with USERPROFILE added, any
/// directory, it listens). Preserve those OS locations without inheriting product settings,
/// credentials or PATH. `profile` is the directory to give as USERPROFILE.
pub fn system_environment() -> impl Iterator<Item = (std::ffi::OsString, std::ffi::OsString)> {
    std::env::vars_os().filter(|(name, _)| {
        cfg!(target_os = "windows") && name.to_string_lossy().eq_ignore_ascii_case("SystemRoot")
    })
}

/// The USERPROFILE a Windows fixture process is given, and `None` elsewhere, so a caller writes
/// `.envs(fixture_environment::profile(root))` and means nothing on a POSIX host.
#[allow(dead_code)]
pub fn profile(root: &std::path::Path) -> Option<(std::ffi::OsString, std::ffi::OsString)> {
    cfg!(windows).then(|| (std::ffi::OsString::from("USERPROFILE"), root.as_os_str().to_owned()))
}

/// TEMP and TMP under `root`, for a Windows fixture Device: it builds its private command temp
/// under its own TEMP, and a sandboxed PowerShell is ConstrainedLanguage without a writable one
/// (DV-21's fixed diagnosis: "requires an explicitly writable private temporary directory"). A
/// Device started with SystemRoot alone finds `C:\Windows\Temp`, where it cannot, and every
/// sandboxed command refuses before the caller's command runs. Empty elsewhere.
#[allow(dead_code)]
pub fn temp(root: &std::path::Path) -> impl Iterator<Item = (std::ffi::OsString, std::ffi::OsString)> {
    let directory = root.join("device-temp");
    let pairs = if cfg!(windows) && std::fs::create_dir_all(&directory).is_ok() {
        let value = directory.into_os_string();
        Some([(std::ffi::OsString::from("TEMP"), value.clone()), (std::ffi::OsString::from("TMP"), value)])
    } else {
        None
    };
    pairs.into_iter().flatten()
}

/// The PATH, for a fixture Device on Windows: DV-21 probes the standard install location of PowerShell 7,
/// the PATH entries, then the system's own 5.1, and a PowerShell 7 installed for the user alone (a
/// release ZIP, scoop, winget `--scope user`) is on the PATH and nowhere else. Without it the fixture
/// Device falls to 5.1, which the write-restricted sandbox puts in ConstrainedLanguage. Empty elsewhere.
#[allow(dead_code)]
pub fn path() -> impl Iterator<Item = (std::ffi::OsString, std::ffi::OsString)> {
    std::env::vars_os().filter(|(name, _)| cfg!(windows) && name.to_string_lossy().eq_ignore_ascii_case("PATH"))
}

/// Windows Device paths use ordinary drive/UNC spelling rather than the
/// verbatim prefix returned by `canonicalize`. TempDir already supplies an
/// absolute path. On Unix keep resolving temp-directory aliases.
#[allow(dead_code)]
pub fn fixture_root(path: &std::path::Path) -> std::path::PathBuf {
    if cfg!(windows) {
        std::path::absolute(path).unwrap()
    } else {
        path.canonicalize().unwrap()
    }
}
