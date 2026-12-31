//! HTTP and reverse WS share runtime facts. Account locations
//! are observations for the caller, independent of raw filesystem authority.

use std::collections::BTreeMap;
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::sync::Mutex;

use serde_json::{Value, json};

use super::{
    StartupError, clock::Sample,
    command_paths::ProtectedRoots,
    credentials::Credential,
};
#[cfg(any(target_os = "macos", target_os = "linux"))]
use super::{command_paths::LAUNCH_OPERATIONS, ssh_storage_registry::StorageRegistry};
use crate::local_ipc::{Fault, LocalDevice, PROTOCOL_VERSION};
use crate::local_ipc::directories::Snapshot;

pub(super) struct Profile {
    directories: BTreeMap<&'static str, String>,
    status: BTreeMap<&'static str, &'static str>,
    /// The trees a command launch may not touch, declared by the host's Run
    /// profile. Empty for every listener whose profile declares none, and
    /// then no path is refused on its account.
    protected: ProtectedRoots,
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    storage_registry: Option<Mutex<StorageRegistry>>,
}

impl Profile {
    pub(super) fn discover() -> Result<Self, StartupError> {
        let snapshot = Snapshot::discover();
        let status = snapshot.statuses();
        let directories = snapshot
            .into_paths()
            .filter_map(|(name, path)| path.map(|path| (name, path)))
            .collect();
        Ok(Self {
            directories,
            status,
            protected: ProtectedRoots::default(),
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            storage_registry: None,
        })
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    pub(super) fn protect(&mut self, roots: ProtectedRoots, registry: Option<StorageRegistry>) {
        self.protected = roots;
        self.storage_registry = registry.map(Mutex::new);
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    /// Snapshot the protected trees for restricted launch admission and the sandbox.
    /// Bare launches use account permissions for cwd and logs, independently of the registry.
    pub(super) fn command_paths(
        &self,
        operation: &str,
        params: &serde_json::Map<String, Value>,
        restricted_launch: bool,
    ) -> Result<ProtectedRoots, Fault> {
        if !restricted_launch || !LAUNCH_OPERATIONS.contains(&operation) {
            return Ok(ProtectedRoots::default());
        }
        let mut roots = self.protected.clone();
        if let Some(registry) = &self.storage_registry {
            let mut registry = registry.lock().map_err(|_| {
                Fault::rejected("PERMISSION_DENIED", "Path is outside device scope")
            })?;
            roots = roots.with_storage(registry.denied_roots(true)?);
        }
        roots.authorize(operation, params, restricted_launch)?;
        Ok(roots)
    }
    /// Windows uses the native command host rather than the POSIX storage registry.
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    pub(super) fn command_paths(
        &self,
        operation: &str,
        params: &serde_json::Map<String, Value>,
        sandbox_enforced: bool,
    ) -> Result<ProtectedRoots, Fault> {
        let _ = (operation, params, sandbox_enforced);
        Ok(ProtectedRoots::default())
    }

    pub(super) fn describe(
        &self,
        device: &LocalDevice,
        device_id: &str,
        credential: &Credential,
        clock: Sample<'_>,
        file_create_new: bool,
        // Whether THIS binding serves the chunked-append mode (DV-52). The
        // device implements it for every primitive; the fact is true only
        // for a binding that puts ALL of file.write, asset.pack and
        // asset.unpack in scope, because one boolean is read as "a transfer
        // can run here" and a binding that granted only some of them would
        // stop a transfer halfway. Such a binding must not claim it.
        file_append: bool,
        run: Option<(&str, &str, (&str, &str), bool)>,
        #[cfg(target_os = "windows")] private_tmp: Option<&str>,
    ) -> Value {
        let mut facts = json!({
            "protocol_version": PROTOCOL_VERSION,
            "device_id": device_id,
            "runtime_instance_id": device.runtime_instance_id(),
            "runtime_version": env!("CARGO_PKG_VERSION"),
            "os": os(), "arch": std::env::consts::ARCH, "shell": "", "shell_syntax": "",
            "directories": self.directories, "directory_status": self.status,
            "sandbox": "none", "sandbox_reason": "Command execution is unavailable on this binding",
            "scan_no_follow_symlinks": true, "request_dedupe": false,
            "file_create_new": file_create_new,
            "file_append": file_append,
            "credential_record": credential.record(device_id),
            "admission_clock": clock,
        });
        // This binding must never advertise shared system TEMP as {tmp} (DV-41):
        // the engine expands a directory fact into path grants, and the system
        // TEMP is every account's scratch space. Only the command host's private
        // directory stands for the name. A lane with no command host, or a host
        // whose private temp could not be made, reports the name missing — the
        // rule the local Ready frame applies — instead of the `available` path
        // the start-up snapshot found. Placed before the host's replacement
        // below, so a private tmp still takes the name; the two maps then agree,
        // since a path is named exactly where the status says `available`.
        #[cfg(target_os = "windows")]
        {
            if let Some(directories) = facts["directories"].as_object_mut() {
                directories.remove("tmp");
            }
            facts["directory_status"]["tmp"] = json!("missing");
        }
        if let Some((shell, syntax, (sandbox, sandbox_reason), pty)) = run {
            #[cfg(target_os = "windows")]
            if let Some(tmp) = private_tmp {
                facts["directories"]["tmp"] = json!(tmp);
                facts["directory_status"]["tmp"] = json!("available");
            }
            facts["shell"] = json!(shell);
            facts["shell_syntax"] = json!(syntax);
            // Reported by the device as verified (DV-09): `none` with a reason
            // when the mechanism is missing, never an assumed `seatbelt`.
            facts["sandbox"] = json!(sandbox);
            facts["sandbox_reason"] = json!(sandbox_reason);
            #[cfg(target_os = "windows")]
            if let Some(features) = crate::local_ipc::sandbox::windows::features(sandbox) {
                facts["sandbox_features"] = features;
            }
            if pty {
                facts["terminal_input_dedupe_window"] = json!(4096);
            }
        }
        facts
    }
}

fn os() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        "linux" => "linux",
        "windows" => "windows",
        _ => "posix",
    }
}
