//! M-06 / SK-11: load complete media through the configured, authorized Device.

use std::time::Duration;

use anywhere_engine_core::{Attachment, PortFuture};
use anywhere_engine_runtime::{
    model_http::ModelAttachmentReader,
    run_state::{EffectiveConfig, RunIdentity},
};
use anywhere_engine_store::store::{MAX_USER_IMAGE_BYTES, USER_IMAGE_MIME_TYPES};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::time::{Instant, timeout};

use super::{
    BoundDeviceTools, DevicePrincipal, EntryType, FileBinding, PAGE_BYTES, Pattern, ReadResult,
    config::{DeviceConfig, Permission},
    paths::{self, DeviceOs},
};

pub(super) const HTTP_PAGE_BYTES: u64 = 256 * 1024;
/// The Local media page: a whole image on the private stdio channel costs one
/// frame per page, and every page is a thread hop and a JSON body. Media is
/// binary bulk, not model-visible text paging, so the page stays well under
/// the Device's single-read limit (an image past it must still page) while
/// keeping the page count small.
pub(super) const LOCAL_MEDIA_PAGE_BYTES: u64 = 4 * 1024 * 1024;
const READ_BUDGET: Duration = Duration::from_secs(30);
const AUTHORIZATION_WINDOW: Duration = Duration::from_secs(5);

impl ModelAttachmentReader for BoundDeviceTools<'_> {
    fn read_attachment<'a>(
        &'a self,
        run: &'a RunIdentity,
        config: &'a EffectiveConfig,
        attachment: &'a Attachment,
        max_bytes: usize,
    ) -> PortFuture<'a, Option<Vec<u8>>> {
        Box::pin(async move {
            timeout(
                READ_BUDGET,
                self.attachment(run, config, attachment, max_bytes),
            )
            .await
            .ok()
            .flatten()
        })
    }
}

impl BoundDeviceTools<'_> {
    async fn attachment(
        &self,
        run: &RunIdentity,
        config: &EffectiveConfig,
        attachment: &Attachment,
        max_bytes: usize,
    ) -> Option<Vec<u8>> {
        let limit = (max_bytes as u64).min(MAX_USER_IMAGE_BYTES);
        if run.session_id != self.session_id
            || run.agent_id != self.agent_id
            || run.run_id.is_empty()
            || !USER_IMAGE_MIME_TYPES.contains(&attachment.mime_type.as_str())
            || attachment.size > limit
            || limit == 0
        {
            return None;
        }
        let declaration = DeviceConfig::find(config, &attachment.device_id).ok()?;
        let permission = Permission::from_effective(config).ok()?;
        let denied_paths = &permission.paths_for(declaration.id()).read.deny;
        let principal = self.principal(config).await.ok()?;
        let scope = self.scope(&principal);
        let ids = RequestIds::new(run, config, attachment);
        let device = self
            .connect_device(&declaration, &scope, &ids.for_stage("capabilities"))
            .await
            .ok()?;
        let os = device.os();
        let root = os.absolute(declaration.root())?;
        let media_path = os.resolve(&root, "media")?;
        let requested = os.absolute(&attachment.path)?;
        if !strict_child(os, &media_path, &requested)? {
            return None;
        }
        let media = device
            .stat(&scope, &ids.for_stage("media"), &media_path)
            .await
            .ok()?;
        if media.kind != Some(EntryType::Dir) {
            return None;
        }
        if !same_path(os, &media_path, &media.path)? {
            let root = device
                .stat(&scope, &ids.for_stage("data-root"), &root)
                .await
                .ok()?;
            if root.kind != Some(EntryType::Dir)
                || !same_path(os, &os.resolve(&root.path, "media")?, &media.path)?
            {
                return None;
            }
        }
        let fact = device
            .stat(&scope, &ids.for_stage("attachment"), &requested)
            .await
            .ok()?;
        let size = fact.size?;
        if fact.kind != Some(EntryType::File)
            || !strict_child(os, &media.path, &fact.path)?
            || size == 0
            || size > limit
            || (attachment.size != 0 && size != attachment.size)
        {
            return None;
        }
        let places = match &device {
            FileBinding::Http(remote) => remote.directories.clone(),
            FileBinding::Local(..) => Default::default(),
        };
        let workspaces = if denied_paths.iter().any(|rule| paths::uses_workspace(rule)) {
            device.verified_workspace_roots(config, declaration.id(), &scope, |index| {
                ids.for_stage(&format!("workspace-{index}"))
            }).await.ok()?
        } else {
            Vec::new()
        };
        let forbidden = paths::compile_denials(denied_paths, os, &places, &workspaces)?;
        if forbidden.iter().any(|pattern| pattern.matches(&fact.path, os)) {
            return None;
        }

        let page = match device {
            FileBinding::Http(_) => HTTP_PAGE_BYTES,
            FileBinding::Local(..) => LOCAL_MEDIA_PAGE_BYTES,
        };
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(size.try_into().ok()?).ok()?;
        let mut checked_at = None;
        while (bytes.len() as u64) < size {
            let offset = bytes.len() as u64;
            let length = (size - offset).min(page);
            let id = ids.for_stage(&format!("read-{offset}"));
            let reply: ReadResult = match &device {
                FileBinding::Http(remote) => {
                    self.check_read_window(config, &principal, &mut checked_at)
                        .await?;
                    remote
                        .call(
                            &scope,
                            &id,
                            "file.read",
                            &fact.path,
                            json!({"offset":offset,"length":length}),
                        )
                        .await
                        .ok()?
                }
                FileBinding::Local(local, _) => {
                    let slot = local.reserve().await.ok()?;
                    self.check_read_window(config, &principal, &mut checked_at)
                        .await?;
                    local
                        .read(slot, &id, &fact.path, offset, length)
                        .await
                        .ok()?
                }
            };
            let part = reply.into_inline(offset, length)?;
            if part.size != size || part.bytes.is_empty() {
                return None;
            }
            bytes.extend_from_slice(&part.bytes);
        }
        // Reject a changed file rather than forwarding a mixture of page versions.
        let after = device
            .stat(&scope, &ids.for_stage("confirm-file"), &fact.path)
            .await
            .ok()?;
        if after != fact {
            return None;
        }
        self.check_read_window(config, &principal, &mut checked_at)
            .await?;
        Some(bytes)
    }

    async fn check_read_window(
        &self,
        config: &EffectiveConfig,
        expected: &DevicePrincipal,
        checked_at: &mut Option<Instant>,
    ) -> Option<()> {
        if checked_at.is_none_or(|time| time.elapsed() >= AUTHORIZATION_WINDOW) {
            let started = Instant::now();
            let current = self.principal(config).await.ok()?;
            if current != *expected || started.elapsed() >= AUTHORIZATION_WINDOW {
                return None;
            }
            *checked_at = Some(started);
        }
        Some(())
    }
}

fn same_path(os: DeviceOs, first: &str, second: &str) -> Option<bool> {
    Some(
        Pattern::literal(first, os)?.matches(second, os)
            && Pattern::literal(second, os)?.matches(first, os),
    )
}

fn strict_child(os: DeviceOs, root: &str, path: &str) -> Option<bool> {
    Some(Pattern::literal(root, os)?.matches(path, os) && !same_path(os, root, path)?)
}

struct RequestIds(Sha256);

impl RequestIds {
    fn new(run: &RunIdentity, config: &EffectiveConfig, attachment: &Attachment) -> Self {
        let mut hash = Sha256::new();
        hash.update(config.source_seq.get().to_be_bytes());
        for field in [
            &run.session_id,
            &run.agent_id,
            &run.run_id,
            &attachment.device_id,
            &attachment.path,
        ] {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field.as_bytes());
        }
        Self(hash)
    }

    fn for_stage(&self, stage: &str) -> String {
        let mut hash = self.0.clone();
        hash.update(stage.as_bytes());
        format!("attachment-{:x}", hash.finalize())
    }
}
