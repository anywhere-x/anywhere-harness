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
// The Device protocol's inline profile bounds archives at 20 MiB. The reply also
// carries a base64 envelope and bounded identity fields on the two byte streams.
pub(super) const MAX_ASSET_BYTES: usize = 20 * 1024 * 1024;
pub(super) const ASSET_PACK_REPLY_BYTES: usize = MAX_ASSET_BYTES.div_ceil(3) * 4 + 16 * 1024;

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

    #[cfg(test)]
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
fn directory_entries(bytes: &[u8]) -> Option<Vec<&str>> {
    Some(
        directory_members(bytes)?
            .into_iter()
            .filter(|member| member.kind == 1)
            .map(|member| member.path)
            .collect(),
    )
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
    let pack = match &selection.source {
        SkillSource::Http(url) => {
            let pack = fetch_archive(url, deadline, &authorize).await?;
            let body = directory_members(&pack.0)
                .and_then(|members| members.into_iter().find(|member| member.kind == 1 && member.path == "SKILL.md"))
                .filter(|member| member.content.len() as u64 <= MAX_SKILL_BODY_BYTES)
                .and_then(|member| std::str::from_utf8(member.content).ok())
                .ok_or_else(invalid_argument)?;
            verify_name(body.to_owned(), name)?;
            pack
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
            let pack_id = move_ids("pack");
            match &source {
                FileBinding::Http(remote) => remote.asset_pack(&scope, &pack_id, &source_path, deadline, &authorize).await?,
                FileBinding::Local(local, _) => {
                    let slot = local.reserve().await?;
                    local.asset_pack(slot, &pack_id, &source_path, deadline, &authorize).await?
                }
            }
        }
    };
    // SW-08: the Engine is the packing party. The manifest — name, version
    // and the member list — is its declaration, appended to the archive as one
    // ordinary file before anything is sent to the target (DV-14). It records
    // what was packed, not where or when it landed.
    let pack = pack.with_manifest(name, &selection.version)?;
    let unpack_id = move_ids("unpack");
    let receipt = match &target {
        FileBinding::Http(remote) => {
            remote
                .asset_unpack(
                    &scope,
                    &unpack_id,
                    &target_scope,
                    &pack,
                    deadline,
                    &authorize,
                )
                .await
        }
        FileBinding::Local(local, _) => {
            let slot = local.reserve().await?;
            local
                .asset_unpack(slot, &unpack_id, &target_scope, &pack, deadline, &authorize)
                .await
        }
    };
    // `asset_unpack` already refused any receipt that is not exactly this
    // version's directory as unconfirmed, so `landed` is the version path.
    let landed = receipt.map_err(|error| {
        if error.uncertain() {
            SkillError::UnconfirmedPublication
        } else {
            error.into()
        }
    })?;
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
