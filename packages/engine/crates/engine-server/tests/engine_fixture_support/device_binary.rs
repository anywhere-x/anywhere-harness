//! The Device binary this build produced, for fixtures that name it explicitly.

/// The path of the `anywhere-device` binary Cargo built for this workspace.
///
/// The Engine never infers where its Device is (it runs only the path the host
/// writes as `server.local_runtime.device_executable`), and a fixture that
/// starts the local runtime has to name one. This states what the fixture
/// itself knows: the test runs out of Cargo's build directory, and a
/// `--workspace` test build puts every workspace binary of the profile in that
/// one directory beside the Engine binary this test was handed.
///
/// Cargo binds `CARGO_BIN_EXE_<name>` only for the package's own binaries, so
/// the Device binary — it belongs to `anywhere-device-executor` — is not
/// bound here and is addressed relative to the Engine binary that is.
///
/// A fixture must never leave this implicit: it writes the returned path into
/// the configuration it hands the Engine.
pub fn device_binary() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_BIN_EXE_anywhere-engine"))
        .with_file_name(format!("anywhere-device{}", std::env::consts::EXE_SUFFIX))
}
