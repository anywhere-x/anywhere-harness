//! Operating-system inputs required by an otherwise isolated Engine fixture.

/// Windows needs SystemRoot to load the Winsock provider catalogue. Preserve
/// that OS location without inheriting product settings, credentials or PATH.
pub fn system_environment() -> impl Iterator<Item = (std::ffi::OsString, std::ffi::OsString)> {
    std::env::vars_os().filter(|(name, _)| {
        cfg!(target_os = "windows") && name.to_string_lossy().eq_ignore_ascii_case("SystemRoot")
    })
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
