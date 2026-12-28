//! Skill resolves names using the committed inventory and uses only the selected
//! Devices for reading and publishing (SW-01..SW-08).

pub(super) mod approval;

use std::future::Future;

use anywhere_engine_core::{ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::{ApprovedTool, DispatchFence, ToolAuthorization, ToolCompletion},
    model_http::ResponsesTool,
    run_state::EffectiveConfig,
};
use anywhere_engine_store::store::ToolState;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use crate::device_endpoint::Certainty;

use super::{
    MAX_SAFE_INTEGER,
    asset_source::{AssetSource, fetch_archive},
    BoundDeviceTools, DeviceError, DeviceOs, DevicePrincipal, EntryType, Failure, FileBinding,
    PAGE_BYTES, PathFact, Scope,
    config::{Decision, DeviceConfig, Permission, DEFAULT_ASSET_VERSION, valid_asset_segment},
    local_scope::PathAccess,
};

pub(super) const NAME: &str = "Skill";
const TITLE: &str = "Read Skill";
const INVALID_ARGUMENTS: &str = "Skill requires a skill name and a configured target device_id.";
/// The data root's `assets/` tree every synchronized copy lives under (DV-14, DV-20).
const ASSETS_PREFIX: &str = "assets/";

const MAX_SKILL_BODY_BYTES: u64 = 1024 * 1024;
// The Device protocol's inline profile bounds one whole-package `asset.pack`
// reply at 20 MiB (DV-14). It is the bound of the one-shot path only: a
// chunked transfer (DV-52) is limited per chunk, never as a whole, so a
// package may be any size.
pub(super) const MAX_ASSET_BYTES: usize = 20 * 1024 * 1024;
/// The reply budget of one whole-package `asset.pack` on the HTTP binding: the
/// base64 envelope of `MAX_ASSET_BYTES` plus bounded identity fields. It
/// serves the one-shot path's reply only; a chunked `read` answers in the
/// `file.read` shape and uses that operation's own budget.
pub(super) const ASSET_PACK_REPLY_BYTES: usize = MAX_ASSET_BYTES.div_ceil(3) * 4 + 16 * 1024;
/// One chunk of a chunked Skill transfer (DV-52), the same size as a CopyFile
/// chunk: small enough that its Base64 form stays far inside the 32 MiB frame
/// cap of every Device transport, and fine enough that the reported
/// percentage moves visibly on a large package.
pub(super) const ASSET_CHUNK_BYTES: u64 = super::copy::COPY_CHUNK_BYTES;

/// The `asset.pack` reply. The archive is always `directory-v1` (DV-14): the
/// Device has no asset-type branches, so the receipt names no format.
#[derive(Deserialize)]
#[serde(tag = "delivery", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum AssetPackReceipt {
    Inline {
        byte_length: usize,
        content_hash: String,
        data_b64: String,
    },
}

pub(super) struct PackedAsset(Vec<u8>);

impl AssetPackReceipt {
    /// The transfer is checked end to end: the base64 envelope, the declared
    /// byte length and the SHA-256 of the archive bytes must all agree.
    pub(super) fn verify(self) -> Result<PackedAsset, DeviceError> {
        let Self::Inline {
            byte_length,
            content_hash,
            data_b64,
        } = self;
        if byte_length > MAX_ASSET_BYTES || data_b64.len() != byte_length.div_ceil(3) * 4 {
            return Err(DeviceError::invalid_receipt());
        }
        let bytes = STANDARD
            .decode(data_b64)
            .map_err(|_| DeviceError::invalid_receipt())?;
        if bytes.len() != byte_length || content_hash != format!("{:x}", Sha256::digest(&bytes)) {
            return Err(DeviceError::invalid_receipt());
        }
        Ok(PackedAsset(bytes))
    }
}

impl PackedAsset {
    /// Use verified Device archive bytes or a converted ZIP.
    pub(in crate::device_tools) fn from_archive(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    /// The package bytes. A URL source lands whole-held bytes by chunked
    /// append, cutting each chunk from here (DV-52).
    pub(in crate::device_tools) fn bytes(&self) -> &[u8] {
        &self.0
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn encode(&self) -> String {
        STANDARD.encode(&self.0)
    }

    /// The SHA-256 of the archive bytes as sent, which is what the Device's
    /// `asset.unpack` receipt hands back (DV-14).
    pub(super) fn content_hash(&self) -> String {
        format!("{:x}", Sha256::digest(&self.0))
    }

    /// Append `MANIFEST.json` as one ordinary archive member (SW-08). The
    /// manifest is the Engine's own packing declaration — name, version and
    /// the relative paths of every other member — so it is written into the
    /// archive with the same `directory-v1` entry shape and re-hashed; the
    /// Device neither generates nor reserves the name. A source directory that
    /// already carries a `MANIFEST.json` is refused: two members cannot share
    /// one path, and the Engine's declaration must not be overwritten.
    ///
    /// The one-shot form of the declaration, for the whole-package path
    /// (`asset_whole_params`, no `mode`), which no production Skill sync
    /// sends: a sync lands by chunked append (DV-52) and appends the manifest
    /// as its last chunk instead. Built for the tests only, with
    /// `LocalDevice::asset_unpack` / `Connected::asset_unpack`.
    #[cfg(test)]
    pub(super) fn with_manifest(
        mut self,
        name: &str,
        version: &str,
    ) -> Result<Self, DeviceError> {
        let entries = directory_entries(&self.0).ok_or_else(DeviceError::invalid_receipt)?;
        if entries.iter().any(|entry| *entry == MANIFEST) {
            return Err(DeviceError::before_send("INVALID_ARGUMENT"));
        }
        let manifest = serde_json::to_vec(&json!({
            "name": name, "version": version, "entries": entries,
        }))
        .map_err(|_| DeviceError::invalid_receipt())?;
        push_entry(&mut self.0, MANIFEST, &manifest);
        if self.0.len() > MAX_ASSET_BYTES {
            return Err(DeviceError::before_send("RESOURCE_EXHAUSTED"));
        }
        Ok(self)
    }
}

/// The file name of the Engine's packing declaration (SW-08).
const MANIFEST: &str = "MANIFEST.json";
/// `directory-v1`: ASCII `DIRV` then the version byte 1 (assets.json).
pub(super) const DIRECTORY_HEADER: &[u8] = b"DIRV\x01";

/// One decoded member of a `directory-v1` archive.
struct DirectoryEntry<'a> {
    kind: u8,
    #[cfg(test)]
    execute: u16,
    path: &'a str,
    content: &'a [u8],
}

/// Decode a `directory-v1` archive into its members in order. `None` when the
/// bytes are not one complete, well-formed archive: the header is missing or
/// is another version, an entry is truncated or a path is not UTF-8.
fn directory_members(bytes: &[u8]) -> Option<Vec<DirectoryEntry<'_>>> {
    let mut bytes = bytes.strip_prefix(DIRECTORY_HEADER)?;
    let mut members = Vec::new();
    while !bytes.is_empty() {
        let (kind, rest) = bytes.split_first()?;
        let (_execute, rest) = rest.split_at_checked(2)?;
        let (path_length, rest) = rest.split_at_checked(4)?;
        let path_length = u32::from_le_bytes(path_length.try_into().ok()?) as usize;
        let (path, rest) = rest.split_at_checked(path_length)?;
        let (length, rest) = rest.split_at_checked(8)?;
        let length = usize::try_from(u64::from_le_bytes(length.try_into().ok()?)).ok()?;
        let (content, rest) = rest.split_at_checked(length)?;
        let path = std::str::from_utf8(path).ok()?;
        members.push(DirectoryEntry {
            kind: *kind,
            #[cfg(test)]
            execute: u16::from_le_bytes(_execute.try_into().ok()?),
            path,
            content,
        });
        bytes = rest;
    }
    Some(members)
}

/// The relative paths of the regular files in a `directory-v1` archive.
/// The whole-package counterpart of `DirectoryScan`, read by
/// `PackedAsset::with_manifest`; tests only, for the same reason.
#[cfg(test)]
fn directory_entries(bytes: &[u8]) -> Option<Vec<&str>> {
    Some(
        directory_members(bytes)?
            .into_iter()
            .filter(|member| member.kind == 1)
            .map(|member| member.path)
            .collect(),
    )
}

/// Why a package is not one well-formed `directory-v1` archive.
#[derive(Debug, PartialEq, Eq)]
enum ScanError {
    /// The header is missing or is another version.
    Header,
    /// An entry ends before its declared path or content is complete.
    Truncated,
    /// An entry path is not UTF-8.
    Path,
}

/// An incremental `directory-v1` reader (DV-52). The Engine forwards a
/// package chunk by chunk and must still know every regular file in it — that
/// is the whole of `MANIFEST.json` — and the SHA-256 of the bytes as sent,
/// without ever holding the package. Each chunk is hashed as it passes and
/// fed to this reader, which keeps only the few bytes of an entry that a
/// chunk boundary split, plus the paths collected so far. Entry content is
/// counted through, never kept.
///
/// The format is a plain sequence: the header `DIRV\x01`, then for each entry
/// kind(1) + execute(2) + path_len(4) + path + content_len(8) + content.
struct DirectoryScan {
    /// Bytes of the entry not yet consumed: at most a header, a path and a
    /// content length, never content.
    pending: Vec<u8>,
    /// Where in the entry `pending` starts.
    stage: ScanStage,
    /// How many bytes of the archive header have arrived.
    seen: usize,
    kind: u8,
    path_length: usize,
    /// Content still to count through before the next entry begins.
    content_left: u64,
    /// The relative paths of every regular file, in archive order.
    entries: Vec<String>,
    /// The Engine's own declaration name is reserved (SW-08).
    saw_manifest: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum ScanStage {
    /// The five-byte archive header `DIRV\x01`, compared byte by byte.
    Header,
    /// An entry's fixed prefix: kind(1) + execute(2) + path_len(4).
    Prefix,
    /// An entry's path, `path_length` bytes.
    Path,
    /// An entry's content length, eight bytes little-endian.
    Length,
    /// An entry's content, counted through and never kept.
    Content,
}

impl DirectoryScan {
    fn new() -> Self {
        Self {
            pending: Vec::new(),
            stage: ScanStage::Header,
            seen: 0,
            kind: 0,
            path_length: 0,
            content_left: 0,
            entries: Vec::new(),
            saw_manifest: false,
        }
    }

    /// Take bytes of the current fixed-width field, `width` bytes in all,
    /// into `pending` until it is complete, and answer whether it is. A field
    /// split across chunks is completed by the chunk that brings its last
    /// byte, whichever one that is.
    fn take(&mut self, rest: &mut &[u8], width: usize) -> bool {
        let take = (width - self.pending.len()).min(rest.len());
        self.pending.extend_from_slice(&rest[..take]);
        *rest = &rest[take..];
        self.pending.len() == width
    }

    /// Feed one chunk. `Err` means the bytes so far are not a prefix of any
    /// well-formed archive; the transfer is abandoned (DV-14). Returns as soon
    /// as the chunk is consumed, with at most one partial field remembered.
    fn push(&mut self, chunk: &[u8]) -> Result<(), ScanError> {
        let mut rest = chunk;
        loop {
            match self.stage {
                ScanStage::Header => {
                    let need = DIRECTORY_HEADER.len() - self.seen;
                    let take = need.min(rest.len());
                    if rest[..take] != DIRECTORY_HEADER[self.seen..self.seen + take] {
                        return Err(ScanError::Header);
                    }
                    self.seen += take;
                    rest = &rest[take..];
                    if self.seen < DIRECTORY_HEADER.len() {
                        return Ok(());
                    }
                    self.stage = ScanStage::Prefix;
                }
                ScanStage::Prefix => {
                    if !self.take(&mut rest, 7) {
                        return Ok(());
                    }
                    self.kind = self.pending[0];
                    self.path_length = u32::from_le_bytes(
                        self.pending[3..7].try_into().expect("four bytes"),
                    ) as usize;
                    self.pending.clear();
                    self.stage = ScanStage::Path;
                }
                ScanStage::Path => {
                    if !self.take(&mut rest, self.path_length) {
                        return Ok(());
                    }
                    if self.kind == 1 {
                        let Ok(path) = std::str::from_utf8(&self.pending) else {
                            return Err(ScanError::Path);
                        };
                        self.saw_manifest |= path == MANIFEST;
                        self.entries.push(path.to_owned());
                    }
                    self.pending.clear();
                    self.stage = ScanStage::Length;
                }
                ScanStage::Length => {
                    if !self.take(&mut rest, 8) {
                        return Ok(());
                    }
                    self.content_left = u64::from_le_bytes(
                        self.pending[..8].try_into().expect("eight bytes"),
                    );
                    self.pending.clear();
                    self.stage = ScanStage::Content;
                }
                ScanStage::Content => {
                    let take = (self.content_left as usize).min(rest.len());
                    self.content_left -= take as u64;
                    rest = &rest[take..];
                    if self.content_left > 0 {
                        return Ok(());
                    }
                    self.stage = ScanStage::Prefix;
                }
            }
            if rest.is_empty() {
                return Ok(());
            }
        }
    }

    /// The source package ended here. It is one complete archive only when the
    /// header arrived and no entry is left half-read.
    fn finish(&self) -> Result<(), ScanError> {
        if self.seen < DIRECTORY_HEADER.len() || self.stage != ScanStage::Prefix {
            return Err(ScanError::Truncated);
        }
        Ok(())
    }
}

/// Append one regular-file entry in the `directory-v1` shape (assets.json):
/// kind, execute bits, path length, path, content length, content.
fn push_entry(bytes: &mut Vec<u8>, path: &str, content: &[u8]) {
    bytes.push(1);
    bytes.extend_from_slice(&0_u16.to_le_bytes());
    bytes.extend_from_slice(&(path.len() as u32).to_le_bytes());
    bytes.extend_from_slice(path.as_bytes());
    bytes.extend_from_slice(&(content.len() as u64).to_le_bytes());
    bytes.extend_from_slice(content);
}

/// The `asset.unpack` reply: the published (or reused) directory and the
/// SHA-256 of the archive bytes the Device received (DV-14).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AssetUnpackReceipt {
    pub(in crate::device_tools) path: String,
    pub(in crate::device_tools) content_hash: String,
}

// -------------------------------------------------------------------------
// Chunked landing (DV-52)
// -------------------------------------------------------------------------

/// One end of a chunked asset transfer: the source `asset.pack` snapshot or
/// the target's chunked `asset.unpack`, on a binding that is already bound.
pub(super) enum AssetEnd<'a> {
    Http(&'a super::http::Connected, &'a Scope<'a>),
    Local(&'a super::local::LocalDevice),
}

impl<'a> AssetEnd<'a> {
    /// One end of the transfer on a binding that is already bound and
    /// authorized for this Run.
    pub(super) fn of(binding: &'a FileBinding, scope: &'a Scope<'a>) -> Self {
        match binding {
            FileBinding::Http(remote) => Self::Http(remote, scope),
            FileBinding::Local(local, _) => Self::Local(local),
        }
    }
}

/// The data root a binding declares for asset operations: the `root` both
/// `asset.*` operations take in their params (DV-14).
pub(super) fn asset_root(binding: &FileBinding) -> &str {
    match binding {
        FileBinding::Http(remote) => remote.asset_root(),
        FileBinding::Local(local, _) => local.asset_root(),
    }
}

impl<'a> AssetEnd<'a> {
    fn os(&self) -> DeviceOs {
        match self {
            Self::Http(remote, _) => remote.os,
            Self::Local(local) => local.os(),
        }
    }

    /// Whether the Device declared the chunked-append mode (DV-52). Checked
    /// before anything is opened: a Device without it fails the sync without
    /// touching the source or the target. The target needs it to take the
    /// append; the source needs it for the ranged `asset.pack` reads.
    pub(super) fn supports_append(&self) -> bool {
        match self {
            Self::Http(remote, _) => remote.file_append,
            Self::Local(local) => local.file_append(),
        }
    }

    /// Whether this end is the very binding an `AssetTarget` was prepared
    /// on. The target's facts (its data root, the version directory's
    /// parent) were stated by one Device; a landing declared from them is
    /// only valid towards that same binding, never towards another
    /// connection to the same or a different Device.
    fn binds(&self, target: &AssetTarget<'_>) -> bool {
        match self {
            Self::Http(remote, _) => target.matches_remote(remote),
            Self::Local(local) => target.matches_local(local),
        }
    }

    /// One step of a chunked asset operation. The params carry `mode` and
    /// what that mode needs; each mode has its own receipt shape, so the
    /// caller names the type it expects. `root` is the data root the
    /// operation's contract declares (both `asset.*` take `root`); `about`
    /// names what the step is, which is how the Local binding picks the axis
    /// it adjudicates the step on.
    #[allow(clippy::too_many_arguments)]
    async fn step<T: serde::de::DeserializeOwned, F: Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        id: &str,
        operation: &'static str,
        root: &str,
        about: About<'_>,
        params: Value,
        deadline: Instant,
        authorize: &(impl Fn() -> F + Send + Sync),
    ) -> Result<T, DeviceError> {
        match self {
            Self::Http(remote, scope) => {
                remote
                    .asset_step(scope, id, operation, root, params, deadline, authorize)
                    .await
            }
            Self::Local(local) => {
                let step = match about {
                    About::Pack { path } => super::local::AssetStep::Pack { path },
                    About::Unpack { parent } => super::local::AssetStep::Unpack { parent },
                    About::Release { path } => super::local::AssetStep::Release { path },
                };
                let slot = local.reserve().await?;
                local
                    .asset_step(slot, id, operation, step, params, deadline, authorize)
                    .await
            }
        }
    }
}

/// What a chunked step is about, for the Local binding's authorisation.
pub(super) enum About<'a> {
    /// Reading the source directory (scan axis).
    Pack { path: &'a str },
    /// Landing below the version directory's parent (write-tree axis).
    Unpack { parent: &'a str },
    /// Releasing the source snapshot: the source's own `asset.pack` `abort`.
    Release { path: &'a str },
}

/// The source's `asset.pack` `begin` receipt (DV-52): the snapshot's id on
/// the source Runtime, and the encoded length and SHA-256 of the package.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PackBegin {
    append_id: String,
    byte_length: u64,
    content_hash: String,
}

/// The target's `asset.unpack` `begin` receipt.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UnpackBegin {
    append_id: String,
}

/// The receipt of one `append`: the accumulated byte count of the temporary
/// file after this chunk.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UnpackAppend {
    append_id: String,
    size: u64,
}

/// The receipt of one `abort`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UnpackAbort {
    aborted: bool,
}

/// The receipt of the snapshot's release: `asset.pack`'s own `abort`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PackAbort {
    aborted: bool,
}

/// Why a chunked transfer stopped.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum TransferFailure {
    /// A Device confirmed this step did not take effect, or the Engine
    /// refused it before sending: abort both ends and report the refusal with
    /// its own identity — code, dispatch stage and certainty alike.
    Explicit(DeviceError),
    /// A sent step without a trusted result: nothing is retried or aborted
    /// (EX-04, DV-30, DE-06).
    Unknown,
}

impl TransferFailure {
    fn of(error: &DeviceError) -> Self {
        if error.uncertain() {
            Self::Unknown
        } else {
            Self::Explicit(error.clone())
        }
    }

    /// The Engine's own refusal of a package it will not forward, in the
    /// one-shot path's words: refused here, before anything more is sent.
    fn refused(code: &'static str) -> Self {
        Self::Explicit(DeviceError::before_send(code))
    }
}

/// Where a running transfer reports its share to (SV-13): the live writer of
/// this Run binding, plus the call's place in it. The same shape as
/// `copy::CopyProgress`; a binding with no progress hook has nowhere to tell
/// and the transfer simply does not report.
pub(super) struct SkillProgress<'a> {
    pub(super) tools: &'a BoundDeviceTools<'a>,
    pub(super) run_id: &'a str,
    pub(super) step: u64,
}

/// What a completed chunked transfer hands back: the SHA-256 and length of
/// everything that was appended (source package plus the manifest), so the
/// `commit` can declare them.
struct Transferred {
    digest: String,
    size: u64,
}

/// The identities of one chunked transfer's Device requests. Every chunk's
/// request id is `<pack>-<offset>` / `<unpack>-<offset>` so a chunk keeps a
/// stable identity across a resumed dispatch (EX-01, EX-02).
pub(super) struct TransferIds<'a> {
    /// The id of the source's `asset.pack` `begin`; reads derive theirs.
    pub(super) pack: &'a str,
    /// The id of the target's `asset.unpack` `begin`; append/commit/abort
    /// derive theirs.
    pub(super) unpack: &'a str,
}

/// `(done / total)` as a whole number of percent, 0..=100. The total is the
/// source's declared length, which the last chunk (the manifest) may exceed
/// by a few hundred bytes; the share is capped so nothing over 100 is sent.
fn transfer_share(done: u64, total: u64) -> u8 {
    if total == 0 {
        100
    } else {
        u8::try_from(done.saturating_mul(100) / total).unwrap_or(100).min(100)
    }
}

/// Report the transfer's share when there is somewhere to report it to.
fn report_transfer(
    progress: Option<&SkillProgress<'_>>,
    call_id: &str,
    done: u64,
    total: u64,
) {
    if let Some(progress) = progress {
        progress.tools.report_progress(
            progress.run_id,
            progress.step,
            call_id,
            transfer_share(done, total),
            None,
        );
    }
}

/// Land one package on the target by chunked append (DV-52), reading the
/// source's snapshot chunk by chunk and forwarding each chunk at once. The
/// Engine holds one chunk at a time, so whether a transfer is possible does
/// not depend on the package size. `MANIFEST.json` is appended as the last
/// chunk (SW-08), so the commit declares the length and SHA-256 of the source
/// package plus that one entry.
///
/// The transfer is all-or-nothing. An explicit Device refusal aborts the
/// target append and releases the source snapshot, and keeps the refusing
/// code; a step without a trusted result is neither retried nor aborted. The
/// source snapshot is released through the source's own `asset.pack` `abort`
/// on every path that leaves nothing to feed: a refusal, and the landing
/// itself once its commit has been answered. A snapshot left behind would cost
/// the source a private file and one entry of a bounded table per sync.
#[allow(clippy::too_many_arguments)]
pub(super) async fn sync_chunked<F: Future<Output = Result<(), DeviceError>> + Send>(
    source: &AssetEnd<'_>,
    source_path: &str,
    source_root: &str,
    target: &AssetEnd<'_>,
    target_scope: &AssetTarget<'_>,
    name: &str,
    version: &str,
    progress: Option<&SkillProgress<'_>>,
    call_id: &str,
    ids: &TransferIds<'_>,
    deadline: Instant,
    authorize: &(impl Fn() -> F + Send + Sync),
) -> Result<String, TransferFailure> {
    // 0. Both ends must be able to take a chunked append at all (DV-52): the
    //    source reads its snapshot in ranged requests, the target takes the
    //    append. Neither is touched otherwise.
    if !source.supports_append() || !target.supports_append() {
        return Err(TransferFailure::refused("DEVICE_UNSUPPORTED"));
    }
    bound_target(target, target_scope)?;
    // 1. Open the source snapshot. Nothing has been written anywhere yet, so
    //    a failure here is an ordinary failure with no cleanup.
    let begun: PackBegin = source
        .step(
            ids.pack,
            "asset.pack",
            source_root,
            About::Pack { path: source_path },
            json!({"path": source_path, "mode": "begin"}),
            deadline,
            authorize,
        )
        .await
        .map_err(|error| TransferFailure::of(&error))?;
    let snapshot = begun.append_id;
    if snapshot.is_empty()
        || snapshot.len() > 256
        || begun.byte_length > MAX_SAFE_INTEGER
        || !valid_digest(&begun.content_hash)
    {
        return Err(TransferFailure::Unknown);
    }
    let PackBegin { byte_length: total, content_hash: source_hash, .. } = begun;
    // 2. Open the target's chunked append before the first chunk is read.
    let begun: std::result::Result<UnpackBegin, DeviceError> = target
        .step(
            ids.unpack,
            "asset.unpack",
            target_scope.root(),
            About::Unpack { parent: target_scope.parent() },
            // `name` is the complete relative path the Engine declares under
            // the data root; no format (DV-14).
            json!({"name": target_scope.namespace(), "mode": "begin"}),
            deadline,
            authorize,
        )
        .await;
    let append = match begun {
        Ok(begun) => begun.append_id,
        // The target refused to open its append, and said so: the source
        // snapshot has nothing left to feed and is released, so a target that
        // cannot take the transfer never costs the source an entry. An
        // unknown outcome releases nothing (EX-04, DV-30, DE-06).
        Err(error) => {
            let failure = TransferFailure::of(&error);
            if let TransferFailure::Explicit(_) = failure {
                release_snapshot(source, source_path, source_root, &snapshot, ids, deadline, authorize).await;
            }
            return Err(failure);
        }
    };
    if append.is_empty() || append.len() > 256 {
        // A malformed receipt leaves the step unknown: nothing is released.
        return Err(TransferFailure::Unknown);
    }
    // From here an explicit failure releases the target append and the source
    // snapshot both; an unknown step releases neither.
    let forwarded = forward_chunks(
        source,
        source_path,
        source_root,
        &snapshot,
        target,
        target_scope,
        &append,
        name,
        version,
        total,
        &source_hash,
        progress,
        call_id,
        ids,
        deadline,
        authorize,
    )
    .await;
    let transferred = match forwarded {
        Ok(transferred) => transferred,
        Err(failure @ TransferFailure::Explicit(_)) => {
            let _ = abort_target(target, target_scope, &append, ids, deadline, authorize).await;
            let _ = release_snapshot(source, source_path, source_root, &snapshot, ids, deadline, authorize).await;
            return Err(failure);
        }
        Err(failure) => return Err(failure),
    };
    // The commit is the last request that needs the snapshot, so the snapshot
    // is released once the commit has been answered, whatever the answer was:
    // a published landing, a refusal or an unknown outcome. The release is the
    // source's own cleanup and never changes the result the caller sees.
    let landed = commit(target, target_scope, &append, &transferred, ids, deadline, authorize).await;
    let _ = release_snapshot(source, source_path, source_root, &snapshot, ids, deadline, authorize).await;
    landed
}

/// Release the source snapshot by the source's own `asset.pack` `abort`,
/// naming the snapshot's `append_id` and the same `path` its `begin` took.
/// The release needs no grant of any other primitive, so a source device that
/// serves `asset.pack` alone can still have its snapshots released (DV-52).
/// A failure here is never reported in place of the result that caused it.
async fn release_snapshot<F: Future<Output = Result<(), DeviceError>> + Send>(
    source: &AssetEnd<'_>,
    source_path: &str,
    source_root: &str,
    snapshot: &str,
    ids: &TransferIds<'_>,
    deadline: Instant,
    authorize: &(impl Fn() -> F + Send + Sync),
) {
    let released: std::result::Result<PackAbort, DeviceError> = source
        .step(
            &format!("{}-release", ids.pack),
            "asset.pack",
            source_root,
            About::Release { path: source_path },
            json!({"path": source_path, "mode": "abort", "append_id": snapshot}),
            deadline,
            authorize,
        )
        .await;
    // The receipt is read so the release is checked like any other step: a
    // reply that does not say `aborted` is not a confirmed release. Either
    // way the outcome is dropped here, and never reported in place of the
    // result that caused the release; an unconfirmed release leaves the
    // snapshot to the Device's own idle expiry (DV-52).
    let _ = released.map(|receipt| receipt.aborted);
}

/// Forward the source snapshot to the target, one chunk at a time, then append
/// the manifest. Each chunk is hashed and parsed as it passes, appended to
/// the target before the next is asked for, and reported as progress.
#[allow(clippy::too_many_arguments)]
async fn forward_chunks<F: Future<Output = Result<(), DeviceError>> + Send>(
    source: &AssetEnd<'_>,
    source_path: &str,
    source_root: &str,
    snapshot: &str,
    target: &AssetEnd<'_>,
    target_scope: &AssetTarget<'_>,
    append: &str,
    name: &str,
    version: &str,
    total: u64,
    source_hash: &str,
    progress: Option<&SkillProgress<'_>>,
    call_id: &str,
    ids: &TransferIds<'_>,
    deadline: Instant,
    authorize: &(impl Fn() -> F + Send + Sync),
) -> Result<Transferred, TransferFailure> {
    let mut hasher = Sha256::new();
    let mut scan = DirectoryScan::new();
    let mut done = 0u64;
    while done < total {
        let length = ASSET_CHUNK_BYTES.min(total - done);
        let request = format!("{}-{}", ids.pack, done);
        let read: super::http::ReadResult = source
            .step(
                &request,
                "asset.pack",
                source_root,
                About::Pack { path: source_path },
                json!({"path": source_path, "mode": "read", "append_id": snapshot, "offset": done, "length": length}),
                deadline,
                authorize,
            )
            .await
            .map_err(|error| TransferFailure::of(&error))?;
        let page = read
            .into_inline(done, length)
            .ok_or(TransferFailure::refused("DEVICE_PROTOCOL_VIOLATION"))?;
        if page.bytes.len() as u64 != length || !page.joins(done, length, total) {
            return Err(TransferFailure::refused("DEVICE_PROTOCOL_VIOLATION"));
        }
        // A malformed package is refused the way the one-shot path refuses
        // it, as a bad argument (DV-14); nothing is published. So is a source
        // that carries the Engine's reserved `MANIFEST.json` (SW-08): the
        // transfer stops at the chunk that first shows it, before that chunk
        // reaches the target.
        scan.push(&page.bytes).map_err(|_| TransferFailure::refused("INVALID_ARGUMENT"))?;
        if scan.saw_manifest {
            return Err(TransferFailure::refused("INVALID_ARGUMENT"));
        }
        hasher.update(&page.bytes);
        done += length;
        append_chunk(target, target_scope, append, &request, &page.bytes, done, deadline, authorize).await?;
        report_transfer(progress, call_id, done, total);
    }
    scan.finish().map_err(|_| TransferFailure::refused("INVALID_ARGUMENT"))?;
    // The whole has passed: its digest must be the one the source declared.
    let digest_of_source = format!("{:x}", hasher.clone().finalize());
    if digest_of_source != source_hash {
        return Err(TransferFailure::refused("DEVICE_PROTOCOL_VIOLATION"));
    }
    // The manifest is the last chunk: one ordinary entry (SW-08).
    let manifest = serde_json::to_vec(&json!({
        "name": name, "version": version, "entries": scan.entries,
    }))
    .map_err(|_| TransferFailure::refused("INVALID_ARGUMENT"))?;
    let mut last = Vec::with_capacity(manifest.len() + 15 + MANIFEST.len());
    push_entry(&mut last, MANIFEST, &manifest);
    hasher.update(&last);
    let done = done + last.len() as u64;
    append_chunk(target, target_scope, append, &format!("{}-manifest", ids.unpack), &last, done, deadline, authorize).await?;
    report_transfer(progress, call_id, done, total);
    Ok(Transferred {
        digest: format!("{:x}", hasher.finalize()),
        size: done,
    })
}

// A digest-shaped string is the only `content_hash` a Device may report.
fn valid_digest(hash: &str) -> bool {
    hash.len() == 64
        && hash.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Where a running Skill sync reports its share (SV-13): only a dispatch that
/// carries the Run's identity and a logical step can reach `live`. Whether the
/// binding has a progress hook is the report's own business — without one it
/// is a no-op — so the transfer reports whenever it has a place to report to.
fn skill_progress<'a>(
    bound: &'a BoundDeviceTools<'a>,
    fence: &'a DispatchFence<'a>,
) -> Option<SkillProgress<'a>> {
    Some(SkillProgress { tools: bound, run_id: fence.run_id(), step: fence.step()? })
}

/// Land a package the Engine already holds whole — a URL source it fetched
/// and repacked itself — by the same chunked append (DV-52). There is no
/// source Device to read from, so the chunks are cut from the package in
/// memory; the landing still never puts the whole package into one request.
/// The package is parsed as it is appended, so a malformed one or one that
/// carries the reserved `MANIFEST.json` is refused exactly as a Device source
/// is, before the chunk that shows it reaches the target.
#[allow(clippy::too_many_arguments)]
pub(super) async fn land_whole<F: Future<Output = Result<(), DeviceError>> + Send>(
    target: &AssetEnd<'_>,
    target_scope: &AssetTarget<'_>,
    pack: &PackedAsset,
    name: &str,
    version: &str,
    progress: Option<&SkillProgress<'_>>,
    call_id: &str,
    ids: &TransferIds<'_>,
    deadline: Instant,
    authorize: &(impl Fn() -> F + Send + Sync),
) -> Result<String, TransferFailure> {
    // 0. The target must be able to take a chunked append at all (DV-52).
    if !target.supports_append() {
        return Err(TransferFailure::refused("DEVICE_UNSUPPORTED"));
    }
    bound_target(target, target_scope)?;
    let begun: UnpackBegin = target
        .step(
            ids.unpack,
            "asset.unpack",
            target_scope.root(),
            About::Unpack { parent: target_scope.parent() },
            // `name` is the complete relative path the Engine declares under
            // the data root; no format (DV-14).
            json!({"name": target_scope.namespace(), "mode": "begin"}),
            deadline,
            authorize,
        )
        .await
        .map_err(|error| TransferFailure::of(&error))?;
    let append = begun.append_id;
    if append.is_empty() || append.len() > 256 {
        return Err(TransferFailure::Unknown);
    }
    let total = pack.len() as u64;
    let mut hasher = Sha256::new();
    let mut scan = DirectoryScan::new();
    let mut done = 0u64;
    let outcome: Result<Transferred, TransferFailure> = async {
        while done < total {
            let start = done as usize;
            let end = (start + ASSET_CHUNK_BYTES as usize).min(pack.len());
            let chunk = &pack.bytes()[start..end];
            scan.push(chunk).map_err(|_| TransferFailure::refused("INVALID_ARGUMENT"))?;
            if scan.saw_manifest {
                return Err(TransferFailure::refused("INVALID_ARGUMENT"));
            }
            hasher.update(chunk);
            done = end as u64;
            append_chunk(target, target_scope, append.as_str(), &format!("{}-{}", ids.unpack, start), chunk, done, deadline, authorize).await?;
            report_transfer(progress, call_id, done, total);
        }
        scan.finish().map_err(|_| TransferFailure::refused("INVALID_ARGUMENT"))?;
        let manifest = serde_json::to_vec(&json!({
            "name": name, "version": version, "entries": scan.entries,
        }))
        .map_err(|_| TransferFailure::refused("INVALID_ARGUMENT"))?;
        let mut last = Vec::with_capacity(manifest.len() + 15 + MANIFEST.len());
        push_entry(&mut last, MANIFEST, &manifest);
        hasher.update(&last);
        done += last.len() as u64;
        append_chunk(target, target_scope, append.as_str(), &format!("{}-manifest", ids.unpack), &last, done, deadline, authorize).await?;
        report_transfer(progress, call_id, done, total);
        Ok(Transferred { digest: format!("{:x}", hasher.finalize()), size: done })
    }
    .await;
    let transferred = match outcome {
        Ok(transferred) => transferred,
        Err(failure @ TransferFailure::Explicit(_)) => {
            // No source snapshot to release on this path: only the target's
            // temporary file is discarded.
            let _ = abort_target(target, target_scope, &append, ids, deadline, authorize).await;
            return Err(failure);
        }
        Err(failure) => return Err(failure),
    };
    commit(target, target_scope, &append, &transferred, ids, deadline, authorize).await
}

/// The landing is only valid towards the binding the target was prepared on.
fn bound_target(target: &AssetEnd<'_>, target_scope: &AssetTarget<'_>) -> Result<(), TransferFailure> {
    if target.binds(target_scope) {
        Ok(())
    } else {
        Err(TransferFailure::refused("INVALID_ARGUMENT"))
    }
}

/// Append one chunk to the target's open append and check the receipt names
/// the same append and the accumulated length the Engine has kept.
#[allow(clippy::too_many_arguments)]
async fn append_chunk<F: Future<Output = Result<(), DeviceError>> + Send>(
    target: &AssetEnd<'_>,
    target_scope: &AssetTarget<'_>,
    append: &str,
    id: &str,
    chunk: &[u8],
    done: u64,
    deadline: Instant,
    authorize: &(impl Fn() -> F + Send + Sync),
) -> Result<(), TransferFailure> {
    bound_target(target, target_scope)?;
    let appended: UnpackAppend = target
        .step(
            id,
            "asset.unpack",
            target_scope.root(),
            About::Unpack { parent: target_scope.parent() },
            json!({
                "name": target_scope.namespace(), "mode": "append",
                "append_id": append, "data_b64": STANDARD.encode(chunk),
            }),
            deadline,
            authorize,
        )
        .await
        .map_err(|error| TransferFailure::of(&error))?;
    // Anything but the same id and the exact accumulated length leaves the
    // outcome unknown: the Device may hold a different temporary file.
    if appended.append_id != append || appended.size != done {
        return Err(TransferFailure::Unknown);
    }
    Ok(())
}

/// Abort the target's open append. A failure here is reported by the caller
/// only as "not confirmed", never in place of the refusal that caused it.
async fn abort_target<F: Future<Output = Result<(), DeviceError>> + Send>(
    target: &AssetEnd<'_>,
    target_scope: &AssetTarget<'_>,
    append: &str,
    ids: &TransferIds<'_>,
    deadline: Instant,
    authorize: &(impl Fn() -> F + Send + Sync),
) -> Result<(), DeviceError> {
    if !target.binds(target_scope) {
        return Err(DeviceError::before_send("INVALID_ARGUMENT"));
    }
    let aborted: UnpackAbort = target
        .step(
            &format!("{}-abort", ids.unpack),
            "asset.unpack",
            target_scope.root(),
            About::Unpack { parent: target_scope.parent() },
            json!({"name": target_scope.namespace(), "mode": "abort", "append_id": append}),
            deadline,
            authorize,
        )
        .await?;
    aborted.aborted.then_some(()).ok_or_else(DeviceError::invalid_receipt)
}

/// Check and publish the target's open append; the receipt must name this
/// version's directory and report the digest just declared (DV-14).
async fn commit<F: Future<Output = Result<(), DeviceError>> + Send>(
    target: &AssetEnd<'_>,
    target_scope: &AssetTarget<'_>,
    append: &str,
    transferred: &Transferred,
    ids: &TransferIds<'_>,
    deadline: Instant,
    authorize: &(impl Fn() -> F + Send + Sync),
) -> Result<String, TransferFailure> {
    bound_target(target, target_scope)?;
    let committed: std::result::Result<AssetUnpackReceipt, DeviceError> = target
        .step(
            &format!("{}-commit", ids.unpack),
            "asset.unpack",
            target_scope.root(),
            About::Unpack { parent: target_scope.parent() },
            json!({
                "name": target_scope.namespace(), "mode": "commit",
                "append_id": append, "size": transferred.size,
                "content_hash": transferred.digest,
            }),
            deadline,
            authorize,
        )
        .await;
    match committed {
        Ok(receipt) => target_scope
            .verify(target.os(), receipt, &transferred.digest)
            .map_err(|error| TransferFailure::of(&error)),
        Err(error) => Err(TransferFailure::of(&error)),
    }
}

// This plan is constructed with path facts from the selected target Device.
// Requests use the canonical data root and the complete relative path the
// caller declares. `namespace` is that path under the data root
// (`assets/skills/<name>/<version>`); `parent` is the one directory a copy of
// that version occupies (SW-04, SW-05). The Device never derives a layout.
pub(super) struct AssetTarget<'a> {
    device: &'a FileBinding,
    root: String,
    namespace: String,
    parent: String,
}

#[derive(Clone, Copy)]
pub(super) enum AssetUse {
    Read,
    Publish,
}

impl<'a> AssetTarget<'a> {
    pub(super) async fn prepare(
        device: &'a FileBinding,
        scope: &Scope<'_>,
        ids: &impl Fn(&str) -> String,
        name: &str,
        purpose: AssetUse,
    ) -> Result<Self, DeviceError> {
        let os = device.os();
        // `name` is the complete relative path under the data root
        // (`assets/skills/<name>/<version>`). The Engine owns the shape
        // (DV-14): the `assets` prefix is its own, every segment is one
        // declared path segment, and nothing may escape or alias the root.
        let Some(relative) = name.strip_prefix(ASSETS_PREFIX) else {
            return Err(invalid_argument());
        };
        if relative.len() > 4096 || !relative.split('/').all(valid_asset_segment) {
            return Err(invalid_argument());
        }
        let namespace = name.to_owned();
        let declared_root = match device {
            FileBinding::Http(remote) => remote.asset_root(),
            FileBinding::Local(local, _) => local.asset_root(),
        };
        let (root_access, namespace_access) = match purpose {
            AssetUse::Read => (PathAccess::Read, PathAccess::Read),
            AssetUse::Publish => (PathAccess::Write, PathAccess::WriteTree),
        };
        let root = device
            .stat_for(scope, &ids("asset-data-root"), declared_root, root_access)
            .await
            .map_err(unsent)?;
        if root.kind.is_some_and(|kind| kind != EntryType::Dir) {
            return Err(DeviceError::before_send("NOT_A_DIRECTORY"));
        }
        let root = absolute(os, &root.path)?;
        // `namespace` already carries the `assets` prefix (DV-14).
        let parent = os
            .resolve(&root, &namespace)
            .ok_or_else(invalid_argument)?;
        let location = device
            .stat_for(scope, &ids("asset-namespace"), &parent, namespace_access)
            .await
            .map_err(unsent)?;
        if location.kind.is_some_and(|kind| kind != EntryType::Dir)
            || !same_path(os, &location.path, &parent)
        {
            return Err(DeviceError::before_send("PERMISSION_DENIED"));
        }
        Ok(Self {
            device,
            root,
            namespace,
            parent,
        })
    }

    pub(super) fn matches_remote(&self, remote: &super::http::Connected) -> bool {
        matches!(self.device, FileBinding::Http(device) if std::ptr::eq(device, remote))
    }

    pub(super) fn matches_local(&self, local: &super::local::LocalDevice) -> bool {
        matches!(self.device, FileBinding::Local(device, _) if std::ptr::eq(device, local))
    }

    pub(super) fn root(&self) -> &str {
        &self.root
    }

    pub(super) fn namespace(&self) -> &str {
        &self.namespace
    }

    pub(super) fn parent(&self) -> &str {
        &self.parent
    }

    /// Accept the publication only when the receipt names exactly this
    /// version's directory and reports the SHA-256 of the archive that was
    /// sent (DV-14). A wrong hash means the Device landed other bytes than the
    /// ones this transfer carried, so the copy is not confirmed.
    pub(super) fn verify(
        &self,
        os: DeviceOs,
        receipt: AssetUnpackReceipt,
        sent: &str,
    ) -> Result<String, DeviceError> {
        if !Self::is_version_directory(os, &self.parent, &receipt.path)
            || receipt.content_hash != sent
        {
            return Err(DeviceError::unconfirmed("RESULT_UNKNOWN"));
        }
        Ok(receipt.path)
    }

    // The Device hands back the one directory this version occupies. It must be
    // that exact directory (DV-14): a deeper or shallower path, or the same one
    // reached through `.`/`..`, is not accepted as a copy of this version and is
    // refused as an unconfirmed publication.
    fn is_version_directory(os: DeviceOs, parent: &str, path: &str) -> bool {
        let Some(normalized) = os.absolute(path) else {
            return false;
        };
        !path
            .split(|ch| ch == '/' || matches!(os, DeviceOs::Windows) && ch == '\\')
            .any(|part| matches!(part, "." | ".."))
            && same_path(os, parent, &normalized)
    }
}

fn same_path(os: DeviceOs, left: &str, right: &str) -> bool {
    let (Some(left), Some(right)) = (os.absolute(left), os.absolute(right)) else {
        return false;
    };
    match os {
        DeviceOs::Windows => left.to_lowercase() == right.to_lowercase(),
        _ => left == right,
    }
}

// For a metadata probe, the requested asset publication has not been sent.
fn unsent(error: DeviceError) -> DeviceError {
    DeviceError::before_send(error.code)
}

struct Selection<'a> {
    name: &'a str,
    source: SkillSource<'a>,
    target: DeviceConfig,
    /// `skills/<name>/<version>`: the relative asset path of this version's copy
    /// (SW-04). The version is the declared one, already defaulted to
    /// `v-default` (SW-01).
    version_path: String,
    /// The declared version in its effective form, written into the Engine's
    /// `MANIFEST.json` (SW-08).
    version: String,
    permission: Permission,
}

enum SkillSource<'a> {
    Device { device: DeviceConfig, directory: &'a str },
    Http(reqwest::Url),
}

impl<'a> Selection<'a> {
    /// The complete relative path the copy is published to under the target's
    /// data root: `assets/skills/<name>/<version>` (DV-14, SW-04). The Engine
    /// declares it in full; the Device validates path safety only.
    fn asset_path(&self) -> String {
        format!("{ASSETS_PREFIX}{}", self.version_path)
    }

    fn read(config: &'a EffectiveConfig, args: Arguments<'a>) -> Result<Self, Failure> {
        if !device_ids(config).any(|id| id == args.device_id) {
            return Err(Failure::device_binding(
                "DEVICE_NOT_FOUND",
                "The Skill target device_id is not in the effective devices.list.",
            ));
        }
        let target = DeviceConfig::find(config, args.device_id)?;
        let (source_id, location, version) = skill_source(config, args.name)?;
        let source = if let Some(id) = source_id {
            SkillSource::Device { device: DeviceConfig::find(config, id)?, directory: location }
        } else if let Some(AssetSource::Http(url)) = AssetSource::parse(location) {
            SkillSource::Http(url)
        } else {
            return Err(Failure::config());
        };
        Ok(Self {
            name: args.name,
            source,
            target,
            version_path: format!("skills/{}/{version}", args.name),
            version: version.to_owned(),
            permission: Permission::from_effective(config)?,
        })
    }

    fn in_place(&self, secrets: &dyn super::OpenCredential) -> bool {
        matches!(&self.source, SkillSource::Device { device, .. } if device.same_connection(&self.target, secrets))
    }
}

#[derive(Clone)]
enum SkillError {
    Config(Failure),
    Device(DeviceError),
    NameMismatch,
    UnconfirmedPublication,
}

impl From<Failure> for SkillError {
    fn from(error: Failure) -> Self {
        Self::Config(error)
    }
}

impl From<DeviceError> for SkillError {
    fn from(error: DeviceError) -> Self {
        Self::Device(error)
    }
}

fn enabled(config: &EffectiveConfig) -> bool {
    super::config::tool_selected(config, NAME).unwrap_or(false)
}

fn device_ids(config: &EffectiveConfig) -> impl Iterator<Item = &str> {
    config.value.get("devices").and_then(|devices| devices["list"].as_array())
        .into_iter().flatten()
        .filter_map(|device| device["id"].as_str())
        .filter(|id| !id.trim().is_empty())
}

pub(super) fn declaration(config: &EffectiveConfig) -> Option<ResponsesTool> {
    enabled(config).then(|| {
        ResponsesTool {
            custom_grammar: None,
            name: NAME.into(),
            description: "Read the full SKILL.md for a skill declared in this agent's inventory and return its directory on the selected Device.".into(),
            side_effect: false,
            inbox_wait_only: false,
            title: Some(TITLE.into()),
            parameters: json!({"type":"object", "properties":{
                "skill":{"type":"string", "description":"The skill name from the configured inventory."},
                "device_id":{"type":"string", "description":"Target device ID for loading the skill."}
            }, "required":["skill","device_id"], "additionalProperties":false}),
        }
    })
}

struct Arguments<'a> {
    raw_name: &'a str,
    name: &'a str,
    device_id: &'a str,
}

impl<'a> Arguments<'a> {
    fn read(call: &'a ToolCall) -> Option<Self> {
        if call.name != NAME || call.id.is_empty() || !call.argument_error.is_empty()
            || call.arguments.len() != 2
        {
            return None;
        }
        let Arg::String(raw_name) = call.arguments.get("skill")? else { return None };
        let Arg::String(device_id) = call.arguments.get("device_id")? else { return None };
        let name = raw_name.trim();
        if name.is_empty() || device_id.trim().is_empty()
            || [name, device_id].iter().any(|text| text.bytes().any(|b| b.is_ascii_control()))
        {
            return None;
        }
        Some(Self { raw_name, name, device_id })
    }

    fn snapshot(&self) -> Map<String, Value> {
        Map::from_iter([
            ("skill".into(), json!(self.raw_name)),
            ("device_id".into(), json!(self.device_id)),
        ])
    }
}

fn permission_rule(selection: &Selection<'_>, main: bool) -> Option<(usize, Decision)> {
    let role = if main { "main" } else { "subagent" };
    selection
        .permission
        .rules
        .iter()
        .enumerate()
        .filter_map(|(index, rule)| {
            let agents = rule.agents.as_deref().unwrap_or("*");
            // Skill does not declare a path matcher for permission rules.
            (matches!(rule.tools.as_str(), "*" | NAME)
                && (agents == "*" || agents == role)
                && rule
                    .matches
                    .as_ref()
                    .is_none_or(|matches| matches.is_empty()))
            .then_some((index, rule.decision))
        })
        .max_by_key(|(_, decision)| *decision)
}

pub(super) async fn prepare(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
) -> ToolAuthorization {
    if !enabled(config) {
        return Failure::unregistered().denied();
    }
    let Some(args) = Arguments::read(call) else {
        return ToolAuthorization::InvalidParams { reason: INVALID_ARGUMENTS.into() };
    };
    let selection = match Selection::read(config, args) {
        Ok(selection) => selection,
        Err(error) => return error.denied(),
    };
    let rule = permission_rule(&selection, bound.is_main());
    match rule {
        Some((index, Decision::Deny)) => Failure {
            rule_index: Some(index),
            ..Failure::new("rule", "A permission rule denies this skill.")
        }
        .denied(),
        Some((index, Decision::Ask)) => {
            // PM-24: the rule asks. HK-05: the `approval` timing is asked first —
            // `allow` loads the skill without an approval, `deny` refuses it,
            // `pass` opens the approval the rule asked for.
            let judged = approval::start(bound, config, call, &selection, index).await;
            bound.settle_approval(config, call, judged, |hook| {
                Ok(allowed(&rule, Some(hook)))
            })
            .await
            .unwrap_or_else(Failure::denied)
        }
        _ => allowed(&rule, None),
    }
}

/// The allow path of Skill: no path scope applies, so the read-only declaration
/// (or an explicit `allow` rule) vouches for the call. A hook's `allow` is
/// recorded on top of it (HK-05).
fn allowed(rule: &Option<(usize, Decision)>, hook: Option<Map<String, Value>>) -> ToolAuthorization {
    let mut basis = Map::from_iter([
        ("source".into(), json!("readonly")),
        ("decision".into(), json!("allowed")),
    ]);
    if let Some((index, Decision::Allow)) = rule {
        basis.insert("rule_index".into(), json!(index));
    }
    if let Some(hook) = hook {
        for (key, value) in hook {
            basis.entry(key).or_insert(value);
        }
    }
    ToolAuthorization::Allow { basis }
}

fn skill_source<'a>(
    config: &'a EffectiveConfig,
    name: &str,
) -> Result<(Option<&'a str>, &'a str, &'a str), Failure> {
    let missing = || {
        Failure::new(
            "tool_config",
            "The skill name is absent or ambiguous in the active inventory.",
        )
    };
    let catalog = config
        .value
        .get("skills")
        .and_then(Value::as_array)
        .ok_or_else(missing)?;
    let mut selected = catalog
        .iter()
        .filter(|entry| entry.get("name").and_then(Value::as_str) == Some(name));
    let entry = selected
        .next()
        .filter(|_| selected.next().is_none())
        .ok_or_else(missing)?;
    let (device, location) = if let Some(uri) = entry.get("source_uri").and_then(Value::as_str) {
        (None, uri)
    } else {
        (
            Some(entry["device"].as_str().ok_or_else(Failure::config)?),
            entry["path"].as_str().ok_or_else(Failure::config)?,
        )
    };
    // SW-01: an omitted or null version is `v-default`; anything else must be
    // one declared path segment. The same rule governs the skill name, which
    // also becomes a directory name under `assets/skills/`.
    let version = match entry.get("version") {
        None | Some(Value::Null) => DEFAULT_ASSET_VERSION,
        Some(value) => value.as_str().ok_or_else(Failure::config)?,
    };
    if !valid_asset_segment(version) {
        return Err(Failure::new(
            "tool_config",
            "The skill version must be a single path segment of 1-255 bytes without '/', '\\', ':' or control characters.",
        ));
    }
    if !valid_asset_segment(name) {
        return Err(Failure::new(
            "tool_config",
            "The skill name must be a single path segment of 1-255 bytes without '/', '\\', ':' or control characters.",
        ));
    }
    Ok((device, location, version))
}

async fn principal(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
) -> Result<DevicePrincipal, Failure> {
    bound
        .authority
        .authorize_run(config, bound.is_main())
        .await
        .filter(|principal| {
            principal.product_id == bound.product_id
                && principal.product_auth_version > 0
                && principal.product_key_version > 0
                && [bound.product_id, bound.session_id, bound.agent_id]
                    .into_iter()
                    .all(super::http::identifier)
        })
        .ok_or_else(Failure::authority)
}

// A copy is located by its version path alone (SW-04): no sync record is kept,
// so the completion carries only the result and never a tool state update.
fn completed(call: &ToolCall, device: &str, path: &str, text: String) -> ToolCompletion {
    let body = format!(
        "skill directory (relative paths resolve against it): {}\n\n{text}",
        anywhere_engine_store::resource_locator::device_file_uri(device, path).unwrap_or_else(|| path.to_owned()),
    );
    ToolCompletion::Result(ToolMessage::new(call, body, ToolStatus::Completed))
}

fn verify_name(text: String, expected: &str) -> Result<String, SkillError> {
    if declared_skill_name(&text).is_some_and(|name| name != expected) {
        return Err(SkillError::NameMismatch);
    }
    Ok(text)
}

fn finish_error(call: &ToolCall, error: SkillError) -> ToolCompletion {
    match error {
        SkillError::UnconfirmedPublication => ToolCompletion::Unknown,
        SkillError::Device(error) => super::failed(call, error.code),
        SkillError::Config(error) => match error.code {
            Some(code) => super::failed(call, code),
            None => super::result(call, error.reason, ToolStatus::Failed),
        },
        SkillError::NameMismatch => super::failed(call, "skill_name_mismatch"),
    }
}

// `_state` is the run's tool state. Skill keeps no sync record (SW-04), so it is
// accepted for signature parity with the other Device tools and left unused.
pub(super) async fn execute(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    fence: &DispatchFence<'_>,
    _state: &ToolState,
    approved: Option<&ApprovedTool<'_>>,
) -> ToolCompletion {
    match load(bound, config, call, fence, approved).await {
        Ok(result) => result,
        Err(error) => finish_error(call, error),
    }
}

async fn load(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    fence: &DispatchFence<'_>,
    approved: Option<&ApprovedTool<'_>>,
) -> Result<ToolCompletion, SkillError> {
    let args = Arguments::read(call)
        .filter(|_| enabled(config))
        .ok_or_else(|| Failure::new("argument_validation", INVALID_ARGUMENTS))?;
    let selection = Selection::read(config, args)?;
    let name = selection.name;
    let verdict = permission_rule(&selection, bound.is_main());
    if matches!(verdict, Some((_, Decision::Deny)))
        || (matches!(verdict, Some((_, Decision::Ask))) != approved.is_some())
    {
        return Err(Failure::authority().into());
    }
    let principal = match approved {
        Some(approved) => {
            super::approval::principal(bound, approved).ok_or_else(Failure::authority)?
        }
        None => principal(bound, config).await?,
    };
    let scope = bound.scope(&principal);
    let deadline = fence.deadline();
    let authorize = || async {
        authorize_before_send(deadline, || async {
            match approved {
                Some(approval) => {
                    bound
                        .authority
                        .authorize_approved_skill_dispatch(approval.provenance, fence)
                        .await
                }
                None => {
                    bound
                        .authority
                        .authorize_run_dispatch(config, fence, bound.is_main())
                        .await
                        .as_ref()
                        == Some(&principal)
                }
            }
        })
        .await
    };
    let ids = |stage: &str| bound.request_id(config, call, &format!("skill-{stage}"));
    authorize().await?;
    let in_place = selection.in_place(bound.secrets);
    let frozen = approved
        .map(|value| approval::frozen(&selection, call, value, in_place))
        .transpose()?;
    let target = approval::bind(
        bound,
        &selection.target,
        &scope,
        &ids("target-capabilities"),
        frozen.as_ref().map(|evidence| &evidence.target),
    )
    .await?;
    if in_place
        && let SkillSource::Device { directory, .. } = &selection.source
    {
        let directory = absolute(target.os(), directory)?;
        let expected = if let Some(evidence) = frozen.as_ref() {
            if !evidence.paths.source.as_deref().is_some_and(|path| same_path(target.os(), path, &directory)) {
                return Err(approval::INVALID_EVIDENCE.into());
            }
            evidence.paths.body.as_deref()
        } else {
            None
        };
        let text = read_body_at(
            &target,
            &scope,
            &ids,
            &directory,
            expected,
            deadline,
            &authorize,
        )
        .await?;
        return Ok(completed(
            call,
            selection.target.id(),
            &directory,
            verify_name(text, name)?,
        ));
    }

    // The version path is the only fact about a copy (SW-04): read it directly
    // first, and sync the whole directory once only when the Device states
    // explicitly that nothing is there.
    let asset_path = selection.asset_path();
    let read_ids = |stage: &str| ids(&format!("read-{stage}"));
    authorize().await?;
    let existing = AssetTarget::prepare(&target, &scope, &read_ids, &asset_path, AssetUse::Read).await?;
    authorize().await?;
    verify_approved_directory(frozen.as_ref(), &existing)?;
    match read_version_body(&target, &scope, &read_ids, &existing, deadline, &authorize).await {
        Ok(text) => {
            return Ok(completed(
                call,
                selection.target.id(),
                existing.parent(),
                verify_name(text, name)?,
            ));
        }
        Err(error) if confirmed_missing(&error) => (),
        // Any other Device error keeps its own identity: a read of an existing
        // copy that fails for another reason is not a reason to transfer again.
        Err(error) => return Err(error.into()),
    }

    let move_ids = |stage: &str| ids(&format!("resync-{stage}"));
    authorize().await?;
    let target_scope =
        AssetTarget::prepare(&target, &scope, &move_ids, &asset_path, AssetUse::Publish).await?;
    authorize().await?;
    verify_approved_directory(frozen.as_ref(), &target_scope)?;
    authorize().await?;
    // The landing is a chunked append (DV-52): the target opens one private
    // temporary file and every chunk is appended to it, so no single Device
    // request carries the whole package and a package may be any size. The
    // progress share goes to `live` only when this dispatch carries the Run's
    // identity (SV-13).
    let progress = skill_progress(bound, fence);
    let unpack_id = move_ids("unpack");
    let ids = TransferIds { pack: &move_ids("pack"), unpack: &unpack_id };
    let target_end = AssetEnd::of(&target, &scope);
    let landed = match &selection.source {
        SkillSource::Http(url) => {
            // A URL source has no source Device: the Engine fetched the ZIP and
            // repacked it itself, so the package is already here whole. Only
            // the landing is chunked.
            let pack = fetch_archive(url, deadline, &authorize).await?;
            let body = directory_members(&pack.0)
                .and_then(|members| members.into_iter().find(|member| member.kind == 1 && member.path == "SKILL.md"))
                .filter(|member| member.content.len() as u64 <= MAX_SKILL_BODY_BYTES)
                .and_then(|member| std::str::from_utf8(member.content).ok())
                .ok_or_else(invalid_argument)?;
            verify_name(body.to_owned(), name)?;
            land_whole(
                &target_end,
                &target_scope,
                &pack,
                name,
                &selection.version,
                progress.as_ref(),
                &call.id,
                &ids,
                deadline,
                &authorize,
            )
            .await
        }
        SkillSource::Device { device, directory } => {
            let source = approval::bind(
                bound, device, &scope, &move_ids("source-capabilities"),
                frozen.as_ref().and_then(|evidence| evidence.source.as_ref()),
            ).await?;
            let source_path = source_directory(directory, &source, &scope, &move_ids).await?;
            if frozen.as_ref().is_some_and(|evidence| evidence.paths.source.as_deref() != Some(source_path.as_str())) {
                return Err(approval::INVALID_EVIDENCE.into());
            }
            let source_end = AssetEnd::of(&source, &scope);
            sync_chunked(
                &source_end,
                &source_path,
                asset_root(&source),
                &target_end,
                &target_scope,
                name,
                &selection.version,
                progress.as_ref(),
                &call.id,
                &ids,
                deadline,
                &authorize,
            )
            .await
        }
    };
    // The landing refused any receipt that is not exactly this version's
    // directory as unconfirmed, so `landed` is the version path.
    let landed = match landed {
        Ok(landed) => landed,
        Err(TransferFailure::Unknown) => return Err(SkillError::UnconfirmedPublication),
        // The Device's own refusal keeps its identity: its code and, with it,
        // the fact that the step was sent and confirmed not executed.
        Err(TransferFailure::Explicit(error)) => return Err(error.into()),
    };
    // A Device that landed the directory but still cannot return the body
    // reports that as a Device error; it is not synced a second time (SW-04).
    let text = read_version_body(&target, &scope, &move_ids, &target_scope, deadline, &authorize)
        .await?;
    Ok(completed(
        call,
        selection.target.id(),
        &landed,
        verify_name(text, name)?,
    ))
}

// Read `SKILL.md` from the version directory of `target`. The body's resolved
// path is pinned to that directory, so a copy that resolves elsewhere is
// refused rather than read.
async fn read_version_body<F: Future<Output = Result<(), DeviceError>> + Send>(
    target: &FileBinding,
    scope: &Scope<'_>,
    ids: &impl Fn(&str) -> String,
    target_scope: &AssetTarget<'_>,
    deadline: Instant,
    authorize: impl Fn() -> F + Send + Sync,
) -> Result<String, DeviceError> {
    let directory = target_scope.parent();
    let body = target
        .os()
        .resolve(directory, "SKILL.md")
        .ok_or_else(invalid_argument)?;
    read_body_at(
        target,
        scope,
        ids,
        directory,
        Some(&body),
        deadline,
        authorize,
    )
    .await
}

async fn authorize_before_send<F: Future<Output = bool>>(
    deadline: Instant,
    lookup: impl FnOnce() -> F,
) -> Result<(), DeviceError> {
    let expired = || DeviceError::before_send("REQUEST_EXPIRED");
    if Instant::now() >= deadline {
        return Err(expired());
    }
    let current = tokio::time::timeout_at(deadline, lookup())
        .await
        .map_err(|_| expired())?;
    if Instant::now() >= deadline {
        return Err(expired());
    }
    if !current {
        return Err(DeviceError::before_send("AUTHORIZATION_REVOKED"));
    }
    Ok(())
}

fn invalid_argument() -> DeviceError {
    DeviceError::before_send("INVALID_ARGUMENT")
}

fn absolute(os: DeviceOs, path: &str) -> Result<String, DeviceError> {
    os.absolute(path).ok_or_else(invalid_argument)
}

fn confirmed_missing(error: &DeviceError) -> bool {
    error.code == "PATH_NOT_FOUND" && error.receipt_verified && !error.uncertain()
}

// SW-05, DV-20: only the approved version directory binds the landing.
fn verify_approved_directory(
    evidence: Option<&approval::Frozen>,
    target: &AssetTarget<'_>,
) -> Result<(), SkillError> {
    if evidence.is_some_and(|e| e.paths.asset_parent.as_deref() != Some(target.parent())) {
        return Err(approval::INVALID_EVIDENCE.into());
    }
    Ok(())
}

async fn source_directory(
    directory: &str,
    device: &FileBinding,
    scope: &Scope<'_>,
    ids: &impl Fn(&str) -> String,
) -> Result<String, DeviceError> {
    let os = device.os();
    let requested = absolute(os, directory)?;
    let fact = device
        .stat_for(
            scope,
            &ids("source-directory-stat"),
            &requested,
            PathAccess::Scan,
        )
        .await?;
    match fact.kind {
        Some(EntryType::Dir) => (),
        None => return Err(DeviceError::before_send("PATH_NOT_FOUND")),
        _ => return Err(DeviceError::before_send("NOT_A_DIRECTORY")),
    }
    Ok(fact.path)
}

async fn body_fact(
    device: &FileBinding,
    scope: &Scope<'_>,
    ids: &impl Fn(&str) -> String,
    directory: &str,
    expected: Option<&str>,
) -> Result<PathFact, DeviceError> {
    let os = device.os();
    let body = os
        .resolve(directory, "SKILL.md")
        .ok_or_else(invalid_argument)?;
    let fact = device.stat(scope, &ids("skill-body-stat"), &body).await?;
    if expected.is_some_and(|path| !same_path(os, path, &fact.path)) {
        return Err(DeviceError::before_send("PERMISSION_DENIED"));
    }
    match fact.kind {
        Some(EntryType::File) => Ok(fact),
        None => Err(DeviceError::verified_failure(
            "PATH_NOT_FOUND",
            Certainty::NotExecuted,
        )),
        _ => Err(DeviceError::before_send("NOT_A_FILE")),
    }
}

async fn read_body_at<F: Future<Output = Result<(), DeviceError>> + Send>(
    device: &FileBinding,
    scope: &Scope<'_>,
    ids: &impl Fn(&str) -> String,
    directory: &str,
    expected: Option<&str>,
    deadline: Instant,
    authorize: impl Fn() -> F + Send + Sync,
) -> Result<String, DeviceError> {
    authorize().await?;
    let fact = body_fact(device, scope, ids, directory, expected).await?;
    let size = fact.size.ok_or_else(DeviceError::invalid_receipt)?;
    if size > MAX_SKILL_BODY_BYTES {
        return Err(DeviceError::before_send("RESOURCE_EXHAUSTED"));
    }
    let mut bytes = Vec::with_capacity(size as usize);
    // Also read an empty file once. A zero-length stat alone cannot establish
    // that the process can actually read its contents.
    loop {
        let offset = bytes.len() as u64;
        let length = (size - offset).clamp(1, PAGE_BYTES);
        let id = ids(&format!("skill-body-{offset}"));
        let reply = match device {
            FileBinding::Http(remote) => {
                remote
                    .call_fenced(
                        scope,
                        &id,
                        "file.read",
                        &fact.path,
                        json!({"offset":offset,"length":length}),
                        Some(deadline),
                        &authorize,
                    )
                    .await?
            }
            FileBinding::Local(local, _) => {
                let slot = local.reserve().await?;
                local
                    .read_fenced(
                        slot,
                        &id,
                        &fact.path,
                        (offset, length),
                        deadline,
                        &authorize,
                    )
                    .await?
            }
        };
        let part = reply
            .into_inline(offset, length)
            .ok_or_else(DeviceError::invalid_receipt)?;
        if part.size != size {
            return Err(DeviceError::before_send("FILE_CONFLICT"));
        }
        bytes.extend_from_slice(&part.bytes);
        if part.eof {
            break;
        }
    }
    authorize().await?;
    let after = device
        .stat(scope, &ids("skill-body-confirm"), &fact.path)
        .await
        .map_err(unsent)?;
    if after != fact {
        return Err(DeviceError::before_send("FILE_CONFLICT"));
    }
    authorize().await?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

fn declared_skill_name(text: &str) -> Option<&str> {
    let mut lines = text.lines();
    if lines.next()?.trim_end() != "---" {
        return None;
    }
    let mut name = None;
    for line in lines {
        if line.trim_end() == "---" {
            return name;
        }
        if let Some((key, value)) = line.split_once(':') {
            let value = value.trim();
            if key.trim_end() == "name" && !value.is_empty() {
                name = Some(value);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests;
