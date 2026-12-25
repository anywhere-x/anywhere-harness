//! PM-24 / D-06. The installed file tools approve the original call and device
//! facts. A resumed approval only renews transport admission to that Runtime.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use anywhere_engine_core::{ToolCall, Value as Arg};
use anywhere_engine_runtime::{
    execution::{ApprovedTool, ApprovedToolAuthorization, ToolAuthorization},
    run_state::EffectiveConfig,
};
use anywhere_engine_store::store::{ApprovalReviewer, ApprovedAction};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::{
    Args, BoundDeviceTools, DevicePrincipal, Failure, FileBinding, Operation, Prepared,
    config::{Attitude, DeviceConfig, Permission, Presence, active_workspace},
    http::{self, Connected, DIRECTORY_NAMES, DirectoryStatus, Identity, Sandbox, Scope},
    local::{LocalDevice, LocalIdentity},
    paths::DeviceOs,
};

// Human approvals in the pinned engine wait up to ten minutes.
const HUMAN_TIMEOUT: Duration = Duration::from_secs(600);
const MISSING_FACTS: Failure = Failure::new(
    "approval_device_facts",
    "The approved file operation requires complete, verified Device facts.",
);

pub(super) fn prepare(
    config: &EffectiveConfig,
    call: &ToolCall,
    op: Operation,
    permission: &Permission,
    device: &FileBinding,
    resolved_file: Map<String, Value>,
    rule_index: Option<usize>,
    redline: bool,
) -> Result<ToolAuthorization, Failure> {
    let source = if redline { "redline" } else if rule_index.is_some() { "rule" } else { "path" };
    let rejected = |source, reason| Failure { rule_index, ..Failure::new(source, reason) };
    let (reviewer, timeout, disposition) = match (permission.presence, permission.attitude) {
        (_, Attitude::AiReview) if !redline => {
            let timeout = config.value.get("permission")
                .and_then(|permission| permission.get("reviewer"))
                .and_then(|reviewer| reviewer.get("timeout_s"))
                .and_then(Value::as_f64)
                .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
                .filter(|timeout| !timeout.is_zero())
                .ok_or_else(|| rejected("permission", "The AI reviewer has no valid deadline."))?;
            (ApprovalReviewer::Ai, timeout, "ai_review")
        }
        (Presence::Attended, Attitude::Cautious | Attitude::Proceed) => {
            (ApprovalReviewer::User, HUMAN_TIMEOUT, "ask")
        }
        _ => return Err(rejected(source, permission.disposition(redline))),
    };
    let workspace = match resolved_file.get("workspace_path") {
        Some(Value::Null) => "",
        Some(Value::String(path)) => path,
        _ => return Err(MISSING_FACTS),
    };
    let evidence = Snapshot::capture_binding(device, workspace).ok_or(MISSING_FACTS)?;
    let id = resolved_file.get("device_id").and_then(Value::as_str).ok_or(MISSING_FACTS)?;
    let device_directories = Map::from_iter([(
        id.into(), serde_json::to_value(evidence).map_err(|_| MISSING_FACTS)?,
    )]);
    let action = ApprovedAction {
        name: call.name.clone(),
        title: op.title().into(),
        arguments: arguments(call).ok_or_else(Failure::arguments)?,
        resolved_file: Some(resolved_file),
        bash_execution: None,
        device_directories: Some(device_directories),
        resolved_paths: None,
        mcp_execution: None,
    };
    let verdict = if redline || rule_index.is_some() { "ask" } else { "undecided" };
    let authored = rule_index.and_then(|index| {
        config.value.get("permission")?.get("rules")?.get(index)?.get("reason")?.as_str()
    }).filter(|reason| !reason.is_empty());
    let reason = if redline { "Writing this sensitive path requires your approval." }
        else { authored.unwrap_or(default_reason(reviewer, rule_index.is_some())) };
    let mut basis = Map::from_iter([
        ("source".into(), json!(source)),
        ("decision".into(), json!(verdict)),
        ("disposition".into(), json!(disposition)),
        ("reason".into(), json!(reason)),
    ]);
    if let Some(index) = rule_index {
        basis.insert("rule_index".into(), json!(index));
    }
    if redline { basis.insert("redline".into(), json!(true)); }
    if reviewer == ApprovalReviewer::Ai {
        basis.insert("verdict".into(), json!(verdict));
        // File operations use the declared Device primitives directly.
        basis.insert("in_sandbox".into(), json!(false));
    }
    Ok(ToolAuthorization::Ask { action, basis, reviewer, timeout })
}

/// Why a human (or the reviewer) has to decide, when the matched rule did not write its own sentence.
/// The two causes read differently on purpose: a rule that matched asks for a human, while a call that
/// matched no rule is outside every trusted scope — telling a user "a permission rule requires your
/// approval" for a write that hit no rule would send them looking for a rule that does not exist.
fn default_reason(reviewer: ApprovalReviewer, rule_hit: bool) -> &'static str {
    match (reviewer, rule_hit) {
        (ApprovalReviewer::User, false) => "This write is outside the workspace write scope and needs your approval.",
        (ApprovalReviewer::User, true) => "A permission rule requires human approval.",
        (ApprovalReviewer::Ai, true) => "A permission rule requires review.",
        (ApprovalReviewer::Ai, false) => "The write does not match a trusted scope.",
    }
}

pub(super) enum CopyApproval {
    Path,
    Rule(usize),
    Redline,
}

/// The CopyFile approval action carries both ends (`resolved_paths`), so a
/// resumed approval restores the exact source and target that were judged.
pub(super) fn prepare_copy(
    config: &EffectiveConfig,
    call: &ToolCall,
    permission: &Permission,
    source: (&str, &FileBinding),
    target: (&str, &FileBinding),
    resolved_paths: Map<String, Value>,
    cause: CopyApproval,
) -> Result<ToolAuthorization, Failure> {
    let (source_of_rule, verdict, rule_index) = match cause {
        CopyApproval::Path => ("path", "undecided", None),
        CopyApproval::Rule(index) => ("rule", "ask", Some(index)),
        CopyApproval::Redline => ("redline", "ask", None),
    };
    let redline = matches!(cause, CopyApproval::Redline);
    let rejected = |source, reason| Failure {
        rule_index,
        ..Failure::new(source, reason)
    };
    let (reviewer, timeout, disposition) = match (permission.presence, permission.attitude) {
        (_, Attitude::AiReview) if !redline => {
            let timeout = config
                .value
                .get("permission")
                .and_then(|permission| permission.get("reviewer"))
                .and_then(|reviewer| reviewer.get("timeout_s"))
                .and_then(Value::as_f64)
                .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
                .filter(|timeout| !timeout.is_zero())
                .ok_or_else(|| rejected("permission", "The AI reviewer has no valid deadline."))?;
            (ApprovalReviewer::Ai, timeout, "ai_review")
        }
        (Presence::Attended, Attitude::Cautious | Attitude::Proceed) => {
            (ApprovalReviewer::User, HUMAN_TIMEOUT, "ask")
        }
        _ => return Err(rejected(source_of_rule, permission.disposition(redline))),
    };
    let mut device_directories = Map::new();
    for (id, binding) in [source, target] {
        let evidence = Snapshot::capture_binding(binding, "").ok_or(MISSING_FACTS)?;
        device_directories.insert(
            id.to_owned(),
            serde_json::to_value(evidence).map_err(|_| MISSING_FACTS)?,
        );
    }
    let action = ApprovedAction {
        name: call.name.clone(),
        title: Operation::CopyFile.title().into(),
        arguments: arguments(call).ok_or_else(Failure::arguments)?,
        resolved_file: None,
        bash_execution: None,
        device_directories: Some(device_directories),
        resolved_paths: Some(resolved_paths),
        mcp_execution: None,
    };
    let authored = rule_index
        .and_then(|index| {
            config
                .value
                .get("permission")?
                .get("rules")?
                .get(index)?
                .get("reason")?
                .as_str()
        })
        .filter(|reason| !reason.is_empty());
    let reason = if redline {
        "Writing this sensitive path requires your approval."
    } else {
        authored.unwrap_or(default_reason(reviewer, rule_index.is_some()))
    };
    let mut basis = Map::from_iter([
        ("source".into(), json!(source_of_rule)),
        ("decision".into(), json!(verdict)),
        ("disposition".into(), json!(disposition)),
        ("reason".into(), json!(reason)),
    ]);
    if let Some(index) = rule_index {
        basis.insert("rule_index".into(), json!(index));
    }
    if redline {
        basis.insert("redline".into(), json!(true));
    }
    if reviewer == ApprovalReviewer::Ai {
        basis.insert("verdict".into(), json!(verdict));
        basis.insert("in_sandbox".into(), json!(false));
    }
    Ok(ToolAuthorization::Ask {
        action,
        basis,
        reviewer,
        timeout,
    })
}

pub(super) async fn revalidate(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    approval: &ApprovedTool<'_>,
) -> ApprovedToolAuthorization {
    match restore(bound, config, call, approval).await {
        Ok(()) => ApprovedToolAuthorization::Allow,
        Err(error) => ApprovedToolAuthorization::Deny {
            basis: error.denial_basis(),
            reason: error.reason_message(),
        },
    }
}

async fn restore(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    approval: &ApprovedTool<'_>,
) -> Result<(), Failure> {
    let op = Operation::from_name(&call.name).ok_or_else(Failure::unregistered)?;
    let args = Args::parse(op, call)?;
    if approval.action.resolved_paths.is_some() {
        if op != Operation::CopyFile {
            return Err(MISSING_FACTS);
        }
        return restore_copy(bound, config, call, approval, args).await;
    }
    if approval.action.name != call.name
        || arguments(call).as_ref() != Some(&approval.action.arguments)
        || approval.action.mcp_execution.is_some()
    {
        return Err(MISSING_FACTS);
    }
    // The approved locator selects its own Device even without an active workspace.
    // Renew transport admission only. Never re-resolve the frozen target path.
    let (id, historical_workspace) = match args.requested_path().map(super::paths::split_locator) {
        Some(super::paths::Location::Locator(locator)) => {
            if !super::config::workspace_references_device(&config.value, &locator.device) {
                return Err(MISSING_FACTS);
            }
            (locator.device, None)
        }
        Some(super::paths::Location::Invalid) => return Err(MISSING_FACTS),
        _ => {
            let (id, path) = active_workspace(config)?;
            (id, Some(path))
        }
    };
    let file = approval.action.resolved_file.as_ref().ok_or(MISSING_FACTS)?;
    let directories = approval
        .action
        .device_directories
        .as_ref()
        .ok_or(MISSING_FACTS)?;
    let snapshot: Snapshot = directories
        .get(&id)
        .filter(|_| directories.len() == 1)
        .and_then(|value| Snapshot::deserialize(value).ok())
        .ok_or(MISSING_FACTS)?;
    let patch_paths = super::patch::frozen(&args, file, snapshot.os).ok_or(MISSING_FACTS)?;
    let path = snapshot
        .path(file, op, &id, historical_workspace.as_deref())
        .ok_or(MISSING_FACTS)?;
    let principal = principal(bound, approval).ok_or_else(Failure::authority)?;
    let scope = bound.scope(&principal);
    let probe = bound.request_id(config, call, "approved-admission-clock");
    let declaration = DeviceConfig::find(config, &id)?;
    if snapshot.os.absolute(declaration.root()).is_none() {
        return Err(MISSING_FACTS);
    }
    let expected = Some(&snapshot.identity);
    let device = match &declaration {
        DeviceConfig::Http(device) => FileBinding::Http(
            bound
                .tools
                .http
                .connect(device, &scope, &probe, expected, || {
                    bound.secrets.open(&device.token)
                })
                .await?,
        ),
        DeviceConfig::Ws(device) => {
            let client = bound.tools.reverse.clone().ok_or(Failure::device_binding(
                "DEVICE_UNREACHABLE",
                super::operation::device_error_reason("DEVICE_UNREACHABLE"),
            ))?;
            FileBinding::Http(
                bound
                    .tools
                    .http
                    .connect_reverse(client, device, &scope, &probe, expected, || {
                        bound.secrets.open(&device.token)
                    })
                    .await?,
            )
        }
        // A rebuilt Local runtime is the same Device by its stable identity.
        DeviceConfig::Local { .. } => {
            bind_approved_local(bound, &declaration, &scope, &snapshot)?
        }
    };
    // Only Runtime admission comes from the new connection. The file target,
    // paths and permission facts came from the verified Journal prefix.
    if device.os() != snapshot.os {
        return Err(MISSING_FACTS);
    }
    bound.remember(
        call,
        Prepared {
            config: config.clone(),
            args,
            principal,
            device,
            device_reference: id,
            patch_paths,
            path: path.to_owned(),
            approval_id: Some(approval.block_id.to_owned()),
            copy: None,
            base: None,
        },
    )
}

/// Restore an approved CopyFile from its two-end declaration: only Runtime
/// admission is renewed, both fixed Devices and real paths come from the
/// verified Journal prefix (D-06).
async fn restore_copy(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    approval: &ApprovedTool<'_>,
    args: Args,
) -> Result<(), Failure> {
    if approval.action.name != call.name
        || arguments(call).as_ref() != Some(&approval.action.arguments)
        || approval.action.resolved_file.is_some()
        || approval.action.mcp_execution.is_some()
    {
        return Err(MISSING_FACTS);
    }
    let paths = approval
        .action
        .resolved_paths
        .as_ref()
        .ok_or(MISSING_FACTS)?;
    if paths.len() != 2 {
        return Err(MISSING_FACTS);
    }
    let end = |role: &str| -> Result<(&str, &str), Failure> {
        let end = paths.get(role).ok_or(MISSING_FACTS)?;
        let fields = end.as_object().ok_or(MISSING_FACTS)?;
        let id = end
            .get("device_id")
            .and_then(Value::as_str)
            .ok_or(MISSING_FACTS)?;
        let path = end
            .get("resolved_path")
            .and_then(Value::as_str)
            .ok_or(MISSING_FACTS)?;
        if fields.len() != 2 || id.is_empty() || path.is_empty() {
            return Err(MISSING_FACTS);
        }
        Ok((id, path))
    };
    let (source_id, source_path) = end("source")?;
    let (target_id, target_path) = end("target")?;
    let directories = approval
        .action
        .device_directories
        .as_ref()
        .ok_or(MISSING_FACTS)?;
    let mut ids = vec![source_id, target_id];
    ids.sort_unstable();
    ids.dedup();
    if directories.len() != ids.len() || !ids.iter().all(|id| directories.contains_key(*id)) {
        return Err(MISSING_FACTS);
    }
    let mut snapshots = Vec::new();
    for id in ids {
        let snapshot: Snapshot = directories
            .get(id)
            .and_then(|value| Snapshot::deserialize(value).ok())
            .ok_or(MISSING_FACTS)?;
        snapshots.push((id, snapshot));
    }
    let principal = principal(bound, approval).ok_or_else(Failure::authority)?;
    let scope = bound.scope(&principal);
    let probe = bound.request_id(config, call, "approved-admission-clock");
    let snapshot_of = |id: &str| {
        snapshots
            .iter()
            .find(|(snapshot_id, _)| snapshot_id == &id)
            .map(|(_, snapshot)| snapshot)
    };
    let source_snapshot = snapshot_of(source_id).ok_or(MISSING_FACTS)?;
    let target_snapshot = snapshot_of(target_id).ok_or(MISSING_FACTS)?;
    if !source_snapshot.absolute(source_path) || !target_snapshot.absolute(target_path) {
        return Err(MISSING_FACTS);
    }
    let source_device =
        connect_approved_end(bound, config, &scope, &probe, source_id, source_snapshot).await?;
    let target_device =
        connect_approved_end(bound, config, &scope, &probe, target_id, target_snapshot).await?;
    bound.remember(
        call,
        Prepared {
            config: config.clone(),
            args,
            principal,
            device: target_device,
            device_reference: target_id.to_owned(),
            path: target_path.to_owned(),
            approval_id: Some(approval.block_id.to_owned()),
            patch_paths: Vec::new(),
            copy: Some(Box::new(super::CopyPlan {
                target_id: target_id.to_owned(),
                source: source_device,
                path: source_path.to_owned(),
            })),
            base: None,
        },
    )
}

/// Renew only transport admission for one approved end; its Device identity and
/// real path came from the verified Journal prefix (D-06). Two ends on the same
/// Device still run over independent connections.
async fn connect_approved_end(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    scope: &super::http::Scope<'_>,
    probe: &str,
    id: &str,
    snapshot: &Snapshot,
) -> Result<FileBinding, Failure> {
    let declaration = DeviceConfig::find(config, id)?;
    if snapshot.os.absolute(declaration.root()).is_none() {
        return Err(MISSING_FACTS);
    }
    let expected = Some(&snapshot.identity);
    let device = match &declaration {
        DeviceConfig::Http(device) => {
            bound
                .tools
                .http
                .connect(device, scope, probe, expected, || {
                    bound.secrets.open(&device.token)
                })
                .await?
        }
        DeviceConfig::Ws(device) => {
            let client = bound.tools.reverse.clone().ok_or(Failure::device_binding(
                "DEVICE_UNREACHABLE",
                super::operation::device_error_reason("DEVICE_UNREACHABLE"),
            ))?;
            bound
                .tools
                .http
                .connect_reverse(client, device, scope, probe, expected, || {
                    bound.secrets.open(&device.token)
                })
                .await?
        }
        DeviceConfig::Local { .. } => {
            // A rebuilt Local runtime is the same Device by its stable identity.
            return bind_approved_local(bound, &declaration, scope, snapshot);
        }
    };
    if device.os() != snapshot.os {
        return Err(MISSING_FACTS);
    }
    Ok(FileBinding::Http(device))
}

/// Bind the approved Local Device again after a restart. Only Runtime
/// admission is renewed: the approved path and the directory facts still come
/// from the verified Journal prefix, which `Snapshot::path` has already checked
/// against this snapshot (D-06). The rebuilt runtime is accepted when it is the
/// same Device by its stable identity; see `Identity::same_local_device`.
fn bind_approved_local(
    bound: &BoundDeviceTools<'_>,
    declaration: &DeviceConfig,
    scope: &Scope<'_>,
    snapshot: &Snapshot,
) -> Result<FileBinding, Failure> {
    let DeviceConfig::Local { id, root } = declaration else {
        return Err(MISSING_FACTS);
    };
    let runtime = bound.tools.local.as_ref().ok_or(MISSING_FACTS)?;
    // The approval is renewed for this Run; the rebuilt binding carries this
    // Run's own identity, projected from the same scope the remote path
    // authenticates with, not the identity recorded at approval time.
    let device = runtime
        .current()
        .bind(root, LocalIdentity::for_run(scope))
        .ok_or(MISSING_FACTS)?;
    let same = snapshot.identity.same_local_device(
        super::local::PROTOCOL_VERSION as u64,
        device.device_id(),
        device.contract_digest(),
    );
    if !same || device.os() != snapshot.os {
        return Err(MISSING_FACTS);
    }
    Ok(FileBinding::Local(device, Arc::from(id.as_str())))
}

pub(super) fn principal(
    bound: &BoundDeviceTools<'_>,
    approval: &ApprovedTool<'_>,
) -> Option<DevicePrincipal> {
    let source = approval.provenance;
    (source.product_id == bound.product_id
        && source.product_auth_version > 0
        && source.product_key_version > 0
        && [bound.product_id, bound.session_id, bound.agent_id]
            .into_iter()
            .all(http::identifier))
    .then(|| DevicePrincipal {
        product_id: source.product_id.clone(),
        product_auth_version: source.product_auth_version,
        product_key_version: source.product_key_version,
    })
}

// Args::parse has accepted the file tool's string and integer declarations.
// Copy the entire supplied map, including optional fields only when supplied.
fn arguments(call: &ToolCall) -> Option<Map<String, Value>> {
    call.arguments
        .iter()
        .map(|(key, value)| {
            let value = match value {
                Arg::String(value) => Value::from(value.as_str()),
                Arg::Integer(value) => Value::from(*value),
                Arg::Unsigned(value) => Value::from(*value),
                _ => return None,
            };
            Some((key.clone(), value))
        })
        .collect()
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    identity: Identity,
    directories: BTreeMap<String, Directory>,
    os: DeviceOs,
    sandbox: Sandbox,
    workspace: String,
    scan_no_follow_symlinks: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Directory {
    status: DirectoryStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<String>,
}

impl Snapshot {
    /// Capture approval facts from whichever binding produced the call.
    fn capture_binding(device: &FileBinding, workspace: &str) -> Option<Self> {
        match device {
            FileBinding::Http(remote) => Self::capture(remote, workspace),
            FileBinding::Local(local, _) => Self::capture_local(local, workspace),
        }
    }

    /// The private Local runtime reports its own named directories from the
    /// Ready receipt. Like the HTTP capture, every registered name is stated: a
    /// name that did not resolve to a real directory is `Missing`, never
    /// dropped, so a snapshot taken from a Device with fewer directories stays
    /// complete and restorable (D-06).
    fn capture_local(device: &LocalDevice, workspace: &str) -> Option<Self> {
        let directories = device
            .directory_facts()
            .into_iter()
            .map(|(name, path)| {
                let status = if path.is_some() {
                    DirectoryStatus::Available
                } else {
                    DirectoryStatus::Missing
                };
                (name, Directory { status, path })
            })
            .collect::<BTreeMap<_, _>>();
        Some(Self {
            identity: Identity::local(
                crate::device_tools::local::PROTOCOL_VERSION as u64,
                device.device_id().to_owned(),
                device.runtime_instance_id().to_owned(),
                device.contract_digest().to_owned(),
            ),
            directories,
            os: device.os(),
            sandbox: device.sandbox()?,
            workspace: workspace.to_owned(),
            scan_no_follow_symlinks: true,
        })
    }

    fn capture(device: &Connected, workspace: &str) -> Option<Self> {
        let (identity, status, sandbox) = device.approval_facts()?;
        let directories = status
            .iter()
            .map(|(key, status)| {
                (
                    key.clone(),
                    Directory {
                        status: *status,
                        path: device.directories.get(key).cloned(),
                    },
                )
            })
            .collect();
        Some(Self {
            identity: identity.clone(),
            directories,
            os: device.os(),
            sandbox,
            workspace: workspace.to_owned(),
            scan_no_follow_symlinks: device.scan_no_follow_symlinks,
        })
    }

    fn path<'a>(
        &self,
        file: &'a Map<String, Value>,
        op: Operation,
        device_id: &str,
        historical_workspace: Option<&str>,
    ) -> Option<&'a str> {
        let mode = if op.writes() { "write" } else { "read" };
        let path = file.get("resolved_path")?.as_str()?;
        let workspace = match file.get("workspace_path")? {
            Value::Null => "",
            Value::String(path) if self.absolute(path) => path,
            _ => return None,
        };
        let field = |key| file.get(key).and_then(Value::as_str);
        if file.len() != 6 + usize::from(op == Operation::ApplyPatch && file.contains_key("patch_paths"))
            || field("producer") != Some("file_tool")
            || field("mode") != Some(mode)
            || field("parameter") != Some("path")
            || field("device_id") != Some(device_id)
            || !self.absolute(path)
            || historical_workspace.is_some_and(|path| self.os.absolute(path).is_none())
            || workspace != self.workspace
            || self.directories.len() != DIRECTORY_NAMES.len()
            || !DIRECTORY_NAMES.iter().all(|key| {
                self.directories.get(*key).is_some_and(|fact| {
                    match (&fact.status, fact.path.as_deref()) {
                        (DirectoryStatus::Available, Some(path)) => self.absolute(path),
                        (DirectoryStatus::Available, None) | (_, Some(_)) => false,
                        (_, None) => true,
                    }
                })
            })
        {
            return None;
        }
        Some(path)
    }

    fn absolute(&self, path: &str) -> bool {
        self.os.absolute(path).as_deref() == Some(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEVICE: &str = "fixture-device";
    const WORKSPACE: &str = "/fixture/workspace";

    /// The snapshot `capture_local` writes: every registered name is stated.
    /// `available` names carry a real path, the rest are `Missing`.
    fn local_snapshot(available: &[&str]) -> Snapshot {
        let directories = DIRECTORY_NAMES
            .iter()
            .map(|name| {
                (
                    (*name).to_owned(),
                    if available.contains(name) {
                        Directory {
                            status: DirectoryStatus::Available,
                            path: Some(format!("/fixture/{name}")),
                        }
                    } else {
                        Directory {
                            status: DirectoryStatus::Missing,
                            path: None,
                        }
                    },
                )
            })
            .collect();
        Snapshot {
            identity: Identity::local(
                crate::device_tools::local::PROTOCOL_VERSION as u64,
                "engine-local-fixture".into(),
                "nonce".into(),
                "b".repeat(64),
            ),
            directories,
            os: DeviceOs::Darwin,
            sandbox: Sandbox::Seatbelt,
            workspace: WORKSPACE.into(),
            scan_no_follow_symlinks: true,
        }
    }

    fn resolved_write() -> Map<String, Value> {
        Map::from_iter([
            ("producer".into(), json!("file_tool")),
            ("mode".into(), json!("write")),
            ("parameter".into(), json!("path")),
            ("device_id".into(), json!(DEVICE)),
            ("resolved_path".into(), json!("/fixture/workspace/note.txt")),
            ("workspace_path".into(), json!(WORKSPACE)),
        ])
    }

    // A Local Device reports fewer named directories on an account without the
    // usual profile folders. The approval must still be restorable from the
    // Journal prefix: the snapshot states every name, so it is complete (D-06).
    #[test]
    fn a_local_snapshot_with_missing_directories_stays_restorable() {
        let snapshot = local_snapshot(&["home", "tmp"]);
        assert_eq!(snapshot.directories.len(), DIRECTORY_NAMES.len());
        let file = resolved_write();
        let path = snapshot
            .path(&file, Operation::Write, DEVICE, Some(WORKSPACE))
            .expect("a snapshot that states every name is complete");
        assert_eq!(path, "/fixture/workspace/note.txt");
    }

    // A write that matched no rule is outside every trusted scope: it must not be explained as a rule.
    #[test]
    fn an_out_of_scope_write_is_not_explained_as_a_rule() {
        let outside = default_reason(ApprovalReviewer::User, false);
        assert!(outside.contains("outside the workspace"), "{outside}");
        assert!(!outside.contains("rule"), "{outside}");
        assert!(default_reason(ApprovalReviewer::User, true).contains("rule"));
        assert!(default_reason(ApprovalReviewer::Ai, true).contains("rule"));
        assert!(!default_reason(ApprovalReviewer::Ai, false).contains("rule"));
    }

    #[test]
    fn a_local_snapshot_with_every_directory_is_restorable() {
        let snapshot = local_snapshot(DIRECTORY_NAMES);
        assert!(snapshot
            .path(&resolved_write(), Operation::Write, DEVICE, Some(WORKSPACE))
            .is_some());
    }

    // The completeness check itself is not relaxed: a snapshot that dropped the
    // names without a path (the shape the Local capture used to write) is
    // still rejected.
    #[test]
    fn a_snapshot_that_dropped_unresolved_directories_is_rejected() {
        let mut snapshot = local_snapshot(&[]);
        snapshot.directories.retain(|_, fact| fact.path.is_some());
        assert_eq!(snapshot.directories.len(), 0);
        assert!(snapshot
            .path(&resolved_write(), Operation::Write, DEVICE, Some(WORKSPACE))
            .is_none());
    }

    // The missing names must survive the Journal round trip: `Missing` is an
    // approval-fact status, not an absent key.
    #[test]
    fn missing_directories_survive_the_journal_round_trip() {
        let snapshot = local_snapshot(&["tmp"]);
        let restored: Snapshot =
            serde_json::from_value(serde_json::to_value(&snapshot).unwrap()).unwrap();
        assert_eq!(restored.directories.len(), DIRECTORY_NAMES.len());
        assert!(matches!(
            restored.directories["movies"],
            Directory { status: DirectoryStatus::Missing, path: None }
        ));
        assert!(restored
            .path(&resolved_write(), Operation::Write, DEVICE, Some(WORKSPACE))
            .is_some());
    }
}
