//! Transfer an authored STDIO program directory through the selected Devices.
//!
//! A package copy lives at one deterministic version path on the run Device's
//! data root (TL-34, DV-14). The path is probed before every launch: an
//! existing directory is the cwd without any transfer, and only a confirmed
//! absence syncs the source directory once.

use anywhere_engine_core::PortFuture;
use anywhere_engine_runtime::execution::DispatchFence;
use serde::Deserialize;
use serde_json::json;
use tokio::time::{Instant, timeout_at};

use super::{
    Fault,
    fixed::{Authority, before_send, device_fault, request_id},
};
use crate::device_tools::{
    EntryType, FileBinding,
    asset_source::{AssetSource, fetch_archive},
    config::{DEFAULT_ASSET_VERSION, DeviceConfig, valid_asset_segment},
    http::{Connected, DeviceError, McpAdmission},
    skill::AssetUnpackReceipt,
};

/// Every synchronized copy lives under the data root's `assets/` tree (DV-14).
const ASSETS_PREFIX: &str = "assets";

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Source {
    name: String,
    device: Option<String>,
    path: Option<String>,
    source_uri: Option<String>,
    /// Omitted or `null` means `v-default` (TL-34, the SW-01 rule).
    #[serde(default)]
    version: Option<String>,
}

impl Source {
    pub(super) fn version(&self) -> &str {
        self.version.as_deref().unwrap_or(DEFAULT_ASSET_VERSION)
    }

    /// The package identity the Device verifies the launch cwd against.
    pub(super) fn identity(&self) -> serde_json::Value {
        json!({"name": self.name, "version": self.version()})
    }

    /// The declaration as approval evidence: the authorized source with the
    /// version in its effective form.
    pub(super) fn declared(&self) -> serde_json::Value {
        if let Some(uri) = &self.source_uri {
            json!({"name": self.name, "source_uri": uri, "version": self.version()})
        } else {
            json!({"name": self.name, "device": self.device, "path": self.path, "version": self.version()})
        }
    }

    pub(super) fn validate(&self) -> Result<(), Fault> {
        let has_source = match (&self.source_uri, &self.device, &self.path) {
            (None, Some(_), Some(_)) => true,
            (Some(uri), None, None) => matches!(AssetSource::parse(uri), Some(AssetSource::Http(_))),
            _ => false,
        };
        if has_source && valid_asset_segment(&self.name) && self.version.as_deref().is_none_or(valid_asset_segment) {
            Ok(())
        } else {
            Err(Fault::InvalidConfig)
        }
    }

    /// The copy location relative to the run Device's data root, declared in
    /// full: `assets/mcp/<name>/<version>` (TL-34, DV-14). The Engine owns the
    /// layout; the Device validates path safety only.
    pub(super) fn relative(&self) -> String {
        format!("{ASSETS_PREFIX}/mcp/{}/{}", self.name, self.version())
    }

    /// Resolves the copy directory on the run Device, syncing it only when it
    /// is confirmed absent. Returns the Device-confirmed absolute path.
    pub(super) async fn prepare(
        &self,
        authority: Authority<'_>,
        target: &mut Connected,
        deadline: Instant,
        fence: &DispatchFence<'_>,
    ) -> Result<String, Fault> {
        let scope = authority.scope();
        let send_by = deadline.min(fence.deadline());
        let authorize =
            || -> PortFuture<'_, Result<(), DeviceError>> { Box::pin(authority.check(fence)) };
        let admission = McpAdmission {
            scope: &scope,
            send_by,
            current: &authorize,
        };
        let probe: Result<_, DeviceError> = timeout_at(deadline, async {
            target.refresh_mcp_clock(admission, &request_id()).await?;
            let requested = target
                .os()
                .resolve(target.asset_root(), &self.relative())
                .ok_or_else(|| DeviceError::before_send("INVALID_ARGUMENT"))?;
            target
                .stat_fenced(&scope, &request_id(), &requested, Some(send_by), authorize)
                .await
        })
        .await
        .unwrap_or(Err(DeviceError::unconfirmed("REQUEST_EXPIRED")));
        match probe {
            // TL-34: an existing directory is the copy. Nothing is packed or
            // transferred, and this launch has no archive hash to carry.
            Ok(stat) if stat.exists && stat.kind == Some(EntryType::Dir) => {
                return Ok(stat.resolved_path);
            }
            // A file or symlink occupies the version path: never launch there.
            Ok(stat) if stat.exists => {
                return Err(device_fault("asset.unpack", DeviceError::before_send("NOT_A_DIRECTORY")));
            }
            // Only a Device-confirmed absence syncs. Any other failure ends
            // this call with its own error.
            Ok(_) => (),
            Err(ref error) if confirmed_absent(error) => (),
            Err(error) => return Err(device_fault("asset.unpack", error)),
        }
        let (copy, location) = self.sync(authority, target, deadline, fence).await?;
        if target.os().absolute(&copy.path).as_deref() != Some(location.as_str()) {
            return Err(device_fault("asset.unpack", DeviceError::invalid_receipt()));
        }
        Ok(copy.path)
    }

    /// Packs the declared source directory and unpacks it onto the version
    /// path. Returns the receipt and the path the copy had to land on.
    async fn sync(
        &self,
        authority: Authority<'_>,
        target: &mut Connected,
        deadline: Instant,
        fence: &DispatchFence<'_>,
    ) -> Result<(AssetUnpackReceipt, String), Fault> {
        let scope = authority.scope();
        let send_by = deadline.min(fence.deadline());
        let authorize =
            || -> PortFuture<'_, Result<(), DeviceError>> { Box::pin(authority.check(fence)) };
        let pack = if let Some(AssetSource::Http(url)) = self.source_uri.as_deref().and_then(AssetSource::parse) {
            fetch_archive(&url, send_by, authorize).await.map_err(|error| device_fault("asset.download", error))?
        } else {
            let device = self.device.as_deref().ok_or(Fault::InvalidConfig)?;
            let path = self.path.as_deref().ok_or(Fault::InvalidConfig)?;
            let declaration = DeviceConfig::find(authority.config, device)
                .map_err(|_| before_send("asset.pack", "DEVICE_NOT_FOUND"))?;
            let source = timeout_at(send_by, async {
                authorize()
                    .await
                    .map_err(|error| device_fault("asset.pack", error))?;
                authority
                    .bound
                    .connect_device(&declaration, &scope, &request_id())
                    .await
                    .map_err(|failure| {
                        before_send("asset.pack", failure.code.unwrap_or("DEVICE_UNAVAILABLE"))
                    })
            })
            .await
            .map_err(|_| before_send("asset.pack", "REQUEST_EXPIRED"))??;
            let path = source
                .os()
                .absolute(path)
                .ok_or_else(|| before_send("asset.pack", "INVALID_ARGUMENT"))?;
            // One `directory-v1` archive (DV-14): no format is named, and a program
            // package carries no manifest (TL-34 does not ask for one). Both
            // bindings go through the one `asset_pack`, which verifies the receipt.
            timeout_at(deadline, async {
                match &source {
                    FileBinding::Http(remote) => {
                        remote
                            .asset_pack(&scope, &request_id(), &path, send_by, authorize)
                            .await
                    }
                    FileBinding::Local(local, _) => {
                        let slot = tokio::time::timeout_at(send_by, local.reserve())
                            .await
                            .map_err(|_| DeviceError::unconfirmed("REQUEST_EXPIRED"))??;
                        local
                            .asset_pack(slot, &request_id(), &path, send_by, authorize)
                            .await
                    }
                }
            })
            .await
            .map_err(|_| device_fault("asset.pack", DeviceError::unconfirmed("REQUEST_EXPIRED")))?
            .map_err(|error| device_fault("asset.pack", error))?
        };

        // The data root is resolved by the Device so the receipt is compared
        // against the real version path, not against a declared alias of it.
        let admission = McpAdmission {
            scope: &scope,
            send_by,
            current: &authorize,
        };
        let (copy, location): (AssetUnpackReceipt, String) = timeout_at(deadline, async {
            target
                .refresh_mcp_clock(admission, &request_id())
                .await
                .map_err(|error| device_fault("asset.unpack", error))?;
            let root = target
                .stat_fenced(&scope, &request_id(), target.asset_root(), Some(send_by), authorize)
                .await
                .map_err(|error| device_fault("asset.unpack", error))?;
            if root.exists && root.kind != Some(EntryType::Dir) {
                return Err(device_fault("asset.unpack", DeviceError::before_send("NOT_A_DIRECTORY")));
            }
            let location = target
                .os()
                .resolve(&root.resolved_path, &self.relative())
                .ok_or_else(|| device_fault("asset.unpack", DeviceError::invalid_receipt()))?;
            let copy: AssetUnpackReceipt = target
                .agent_operation(
                    &scope,
                    &request_id(),
                    "asset.unpack",
                    // `name` is the complete relative path the Engine declares
                    // under the data root (DV-14).
                    json!({
                        "root": target.asset_root(), "name": self.relative(),
                        "data_b64": pack.encode(),
                    }),
                    Some(send_by),
                    authorize,
                )
                .await
                .map_err(|error| device_fault("asset.unpack", error))?;
            Ok((copy, location))
        })
        .await
        .map_err(|_| device_fault("asset.unpack", DeviceError::unconfirmed("REQUEST_EXPIRED")))??;
        // The receipt's hash verifies this transfer: it is the SHA-256 of the
        // archive that was sent. It never enters a launch (TL-34).
        if copy.content_hash != pack.content_hash() {
            return Err(device_fault("asset.unpack", DeviceError::invalid_receipt()));
        }
        Ok((copy, location))
    }
}

/// A Device answer that positively establishes the target does not exist.
fn confirmed_absent(error: &DeviceError) -> bool {
    error.code == "PATH_NOT_FOUND" && error.receipt_verified && !error.uncertain()
}
