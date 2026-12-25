//! Immutable Device media and compaction publication (SK-11, CP-19, DV-30).

use std::future::Future;
use std::sync::Arc;

use anywhere_engine_core::PortFuture;
use anywhere_engine_runtime::{
    execution::{ToolTextPublicationError, ToolTextReference},
    run_state::EffectiveConfig,
};
use anywhere_engine_store::store::{CompactionArchive, MAX_USER_IMAGE_BYTES, ProductSource};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::secrets::SecretCodec;

use super::{
    BoundDeviceTools, DevicePrincipal, DeviceTools, EntryType, Failure, FileBinding,
    OpenCredential, PAGE_BYTES, ReadResult, Scope,
    config::{DeviceConfig, active_workspace_in},
    http::identifier,
    local::LocalIdentity,
    local_scope::PathAccess,
    valid_publication,
};

const HTTP_PAGE: u64 = 256 * 1024;

#[derive(Clone, Copy)]
pub(crate) struct MediaAdmission<'a> {
    pub(crate) product: ProductSource<'a>,
    pub(crate) session_id: &'a str,
    pub(crate) agent_id: &'a str,
    pub(crate) request_id: &'a str,
}

pub(crate) struct PublishedBlob {
    pub(crate) device_id: String,
    pub(crate) path: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MediaError {
    Denied,
    Unavailable,
    ResultUnknown,
}

impl MediaError {
    fn detail(self) -> &'static str {
        match self {
            Self::Denied => "Device archive authorization was denied",
            Self::Unavailable => "The compaction archive Device is unavailable",
            Self::ResultUnknown => {
                "RESULT_UNKNOWN: Device archive publication could not be confirmed"
            }
        }
    }
}

impl DeviceTools {
    pub(crate) async fn publish_user_image<F: Future<Output = bool> + Send>(
        &self,
        config: &Map<String, Value>,
        admission: MediaAdmission<'_>,
        media_type: &str,
        bytes: &[u8],
        secrets: &SecretCodec,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<PublishedBlob, MediaError> {
        let extension = match media_type {
            "image/png" => "png",
            "image/jpeg" => "jpg",
            "image/webp" => "webp",
            "image/gif" => "gif",
            _ => return Err(MediaError::Unavailable),
        };
        let product = admission.product;
        if product.product_auth_version <= 0
            || product.product_key_version <= 0
            || !identifier(product.product_id)
            || !identifier(admission.session_id)
            || !identifier(admission.agent_id)
            || !identifier(admission.request_id)
        {
            return Err(MediaError::Denied);
        }
        let principal = DevicePrincipal {
            product_id: product.product_id.into(),
            product_auth_version: product.product_auth_version,
            product_key_version: product.product_key_version,
        };
        let scope = Scope {
            principal: &principal,
            session_id: admission.session_id,
            agent_id: admission.agent_id,
        };
        let digest = format!("{:x}", Sha256::digest(bytes));
        let relative = format!("media/{digest}.{extension}");
        self.publish(
            config,
            &scope,
            admission.request_id,
            &relative,
            &digest,
            bytes,
            false,
            secrets,
            authorize,
        )
        .await
    }

    pub(super) async fn connect(
        &self,
        declaration: &DeviceConfig,
        scope: &Scope<'_>,
        probe: &str,
        secrets: &dyn OpenCredential,
    ) -> Result<FileBinding, Failure> {
        #[cfg(feature = "database-contract-tests")]
        if !matches!(declaration, DeviceConfig::Http(_)) {
            crate::bench_trace::device::incomplete();
        }
        match declaration {
            DeviceConfig::Http(device) => self
                .http
                .connect(device, scope, probe, None, || secrets.open(&device.token))
                .await
                .map(FileBinding::Http),
            DeviceConfig::Ws(device) => {
                let client = self.reverse_client(&device.endpoint)?;
                self.http
                    .connect_reverse(client, device, scope, probe, None, || {
                        secrets.open(&device.token)
                    })
                    .await
                    .map(FileBinding::Http)
            }
            DeviceConfig::Local { id, root } => self
                .bind_local(root, &LocalIdentity::for_run(scope))
                .map(|device| FileBinding::Local(device, Arc::from(id.as_str()))),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn publish<F: Future<Output = bool> + Send>(
        &self,
        config: &Map<String, Value>,
        scope: &Scope<'_>,
        origin: &str,
        relative: &str,
        digest: &str,
        bytes: &[u8],
        require_locator: bool,
        secrets: &dyn OpenCredential,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<PublishedBlob, MediaError> {
        if bytes.is_empty() || bytes.len() as u64 > MAX_USER_IMAGE_BYTES {
            return Err(MediaError::Unavailable);
        }
        if !authorize().await {
            return Err(MediaError::Denied);
        }
        let (id, _) = active_workspace_in(config).map_err(|_| MediaError::Unavailable)?;
        let entry = DeviceConfig::find_in(config, &id).map_err(|_| MediaError::Unavailable)?;
        let ids = PublishIds::new(scope, origin, &id, relative);
        let device = self
            .connect(&entry, scope, &ids.stage("facts"), secrets)
            .await
            .map_err(|_| MediaError::Unavailable)?;
        let os = device.os();
        let root = os.absolute(entry.root()).ok_or(MediaError::Unavailable)?;
        let declared_target = os.resolve(&root, relative).ok_or(MediaError::Unavailable)?;
        if require_locator && anywhere_engine_store::resource_locator::device_file_uri(&id, &declared_target).is_none() {
            return Err(MediaError::Unavailable);
        }
        let target = device
            .stat_for(
                scope,
                &ids.stage("path"),
                &declared_target,
                PathAccess::Write,
            )
            .await
            .map_err(|error| {
                if error.code == "PERMISSION_DENIED" {
                    MediaError::Denied
                } else {
                    MediaError::Unavailable
                }
            })?;
        if target.kind.is_some_and(|kind| kind != EntryType::File) {
            return Err(MediaError::Denied);
        }
        if !same_path(os, &target.path, &declared_target) {
            let base = device
                .stat_for(scope, &ids.stage("root"), &root, PathAccess::Write)
                .await
                .map_err(|_| MediaError::Unavailable)?;
            let expected = os
                .resolve(&base.path, relative)
                .ok_or(MediaError::Unavailable)?;
            if base.kind.is_some_and(|kind| kind != EntryType::Dir)
                || !same_path(os, &expected, &target.path)
            {
                return Err(MediaError::Denied);
            }
        }
        let request_id = ids.stage("write");
        let receipt = match &device {
            FileBinding::Http(remote) => {
                if !remote.file_create_new {
                    return Err(MediaError::Unavailable);
                }
                let params = json!({"data_b64":STANDARD.encode(bytes), "create_new":true});
                if !authorize().await {
                    return Err(MediaError::Denied);
                }
                remote
                    .call(scope, &request_id, "file.write", &target.path, params)
                    .await
            }
            FileBinding::Local(local, _) => {
                let slot = local.reserve().await.map_err(|_| MediaError::Unavailable)?;
                if !authorize().await {
                    return Err(MediaError::Denied);
                }
                local
                    .write(slot, &request_id, &target.path, bytes, true)
                    .await
            }
        };
        match receipt {
            Ok(reply) if valid_publication(&reply, bytes.len(), digest) => (),
            Ok(_) => return Err(MediaError::ResultUnknown),
            Err(error) if error.uncertain() => return Err(MediaError::ResultUnknown),
            Err(error) if matches!(error.code, "FILE_CONFLICT" | "PATH_EXISTS") => {
                verify_existing(&device, scope, &ids, &target.path, bytes, authorize).await?;
            }
            Err(error) if error.code == "PERMISSION_DENIED" => return Err(MediaError::Denied),
            Err(_) => return Err(MediaError::Unavailable),
        }
        Ok(PublishedBlob {
            device_id: id,
            path: declared_target,
        })
    }
}

impl BoundDeviceTools<'_> {
    pub(super) async fn publish_archive(
        &self,
        config: &EffectiveConfig,
        archive_key: &str,
        markdown: &[u8],
    ) -> Result<CompactionArchive, &'static str> {
        let session_id = self.session_id;
        if archive_key.len() != 64
            || !archive_key
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            || !identifier(session_id)
            || !session_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(MediaError::Unavailable.detail());
        }
        let principal = self
            .principal(config)
            .await
            .map_err(|_| MediaError::Denied.detail())?;
        let scope = self.scope(&principal);
        let relative = format!("sessions/{session_id}/compaction/{archive_key}.md");
        let digest = format!("{:x}", Sha256::digest(markdown));
        self.tools
            .publish(
                &config.value,
                &scope,
                archive_key,
                &relative,
                &digest,
                markdown,
                true,
                self.secrets,
                || async { self.principal(config).await.ok().as_ref() == Some(&principal) },
            )
            .await
            .map(|blob| CompactionArchive {
                device_id: blob.device_id,
                path: blob.path,
            })
            .map_err(MediaError::detail)
    }
}

impl BoundDeviceTools<'_> {
    /// TL-19: keep the full text of an oversized tool result on the current
    /// space's Device data root, under `tool-results/`. The file name binds
    /// the session, agent, run and call together with the text digest, so the
    /// same call presenting the same text always names the same file and a
    /// retry reuses it instead of adding a copy. Nothing is computed here
    /// about the text limit: the Runtime has already decided this text is
    /// over its allowance and only asks where it was kept.
    ///
    /// The write goes through the same trusted Device publication path as
    /// media and compaction archives, with its only-create receipt and its
    /// verification of an existing file. The write is authorized against the
    /// current execution right and the current product identity before it is
    /// sent. A write whose outcome is not confirmed never yields a reference.
    pub(super) async fn publish_tool_result_text<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        session_id: &'a str,
        agent_id: &'a str,
        run_id: &'a str,
        call_id: &'a str,
        text: &'a str,
        authorize: impl Fn() -> PortFuture<'a, bool> + Send + Sync + 'a,
    ) -> Result<ToolTextReference, ToolTextPublicationError> {
        // The identities name the file, so they must be real identities: an
        // empty one would hash to a name every such call shares.
        if ![session_id, agent_id, run_id, call_id].iter().all(|id| identifier(id)) {
            return Err(ToolTextPublicationError::Unavailable);
        }
        let principal = self
            .principal(config)
            .await
            .map_err(|_| ToolTextPublicationError::Unavailable)?;
        let scope = self.scope(&principal);
        let digest = format!("{:x}", Sha256::digest(text.as_bytes()));
        let relative = format!("tool-results/{}", tool_text_name(&[
            session_id, agent_id, run_id, call_id,
        ], &digest));
        self.tools
            .publish(
                &config.value,
                &scope,
                // The stable request identity of this publication.
                &format!("publish-tool-text-{relative}"),
                &relative,
                &digest,
                text.as_bytes(),
                false,
                self.secrets,
                // The current execution right and the same product identity
                // must both still hold each time the path asks.
                || async {
                    authorize().await
                        && self.principal(config).await.ok().as_ref() == Some(&principal)
                },
            )
            .await
            .map(|blob| ToolTextReference { device_id: blob.device_id, path: blob.path })
            .map_err(|error| match error {
                // The Device could not confirm whether its write landed.
                MediaError::ResultUnknown => ToolTextPublicationError::Unconfirmed,
                // No current space or Device, no data root, a refused write,
                // or an existing file that is not this text.
                MediaError::Denied | MediaError::Unavailable => ToolTextPublicationError::Unavailable,
            })
    }
}

/// The file name of one kept tool text: a length-prefixed hash of the call's
/// identities and the text digest, so no separator inside an identity can
/// make two different calls hash alike, and the same call presenting the same
/// text always names the same file. Hex only, so it is a safe file name on
/// every supported Device OS.
fn tool_text_name(identities: &[&str], text_digest: &str) -> String {
    let mut hash = Sha256::new();
    for field in identities.iter().copied().chain(std::iter::once(text_digest)) {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    format!("{:x}.txt", hash.finalize())
}

async fn verify_existing<F: Future<Output = bool> + Send>(
    device: &FileBinding,
    scope: &Scope<'_>,
    ids: &PublishIds,
    path: &str,
    bytes: &[u8],
    authorize: impl Fn() -> F,
) -> Result<(), MediaError> {
    if !authorize().await {
        return Err(MediaError::Denied);
    }
    let fact = device
        .stat(scope, &ids.stage("existing"), path)
        .await
        .map_err(|_| MediaError::Unavailable)?;
    let size = bytes.len() as u64;
    if fact.kind != Some(EntryType::File)
        || fact.size != Some(size)
        || !same_path(device.os(), &fact.path, path)
    {
        return Err(MediaError::Unavailable);
    }
    let mut offset = 0;
    while offset < size {
        let id = ids.stage(&format!("verify-{offset}"));
        let reply: ReadResult = match device {
            FileBinding::Http(remote) => {
                if !authorize().await {
                    return Err(MediaError::Denied);
                }
                remote
                    .call(
                        scope,
                        &id,
                        "file.read",
                        path,
                        json!({"offset":offset,"length":(size-offset).min(HTTP_PAGE)}),
                    )
                    .await
            }
            FileBinding::Local(local, _) => {
                let slot = local.reserve().await.map_err(|_| MediaError::Unavailable)?;
                if !authorize().await {
                    return Err(MediaError::Denied);
                }
                local
                    .read(slot, &id, path, offset, (size - offset).min(PAGE_BYTES))
                    .await
            }
        }
        .map_err(|_| MediaError::Unavailable)?;
        let page = match device {
            FileBinding::Http(_) => HTTP_PAGE,
            FileBinding::Local(..) => PAGE_BYTES,
        };
        let range = reply
            .into_inline(offset, (size - offset).min(page))
            .ok_or(MediaError::Unavailable)?;
        if range.size != size
            || range.bytes.is_empty()
            || bytes[offset as usize..range.next_offset as usize] != range.bytes
        {
            return Err(MediaError::Unavailable);
        }
        offset = range.next_offset;
    }
    let after = device
        .stat(scope, &ids.stage("confirm"), path)
        .await
        .map_err(|_| MediaError::Unavailable)?;
    if after != fact {
        return Err(MediaError::Unavailable);
    }
    if !authorize().await {
        return Err(MediaError::Denied);
    }
    Ok(())
}

fn same_path(os: super::DeviceOs, first: &str, second: &str) -> bool {
    if matches!(os, super::DeviceOs::Windows) {
        first.eq_ignore_ascii_case(second)
    } else {
        first == second
    }
}

struct PublishIds(Sha256);

impl PublishIds {
    fn new(scope: &Scope<'_>, origin: &str, device: &str, relative: &str) -> Self {
        let mut hash = Sha256::new();
        for field in [
            scope.principal.product_id.as_str(),
            scope.session_id,
            scope.agent_id,
            origin,
            device,
            relative,
        ] {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field.as_bytes());
        }
        Self(hash)
    }

    fn stage(&self, stage: &str) -> String {
        let mut hash = self.0.clone();
        hash.update(stage.as_bytes());
        format!("publish-{:x}", hash.finalize())
    }
}
