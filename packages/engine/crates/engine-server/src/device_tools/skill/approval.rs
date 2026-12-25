//! Freeze the two Device bindings and their authorized locations for an explicit approval.

use std::collections::BTreeMap;
use std::time::Duration;

use anywhere_engine_runtime::execution::ApprovedToolAuthorization;
use anywhere_engine_store::store::{ApprovalReviewer, ApprovedAction};
use serde::Serialize;

use super::super::{
    config::{Attitude, Presence},
    http::Identity,
};
use super::*;

const HUMAN_TIMEOUT: Duration = Duration::from_secs(600);
pub(super) const INVALID_EVIDENCE: Failure = Failure::new(
    "approval_device_facts",
    "The approved Skill action requires its original verified Device bindings and paths.",
);

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub(super) device_id: String,
    runtime_instance_id: String,
    root: String,
    os: DeviceOs,
    identity: Option<Identity>,
    directories: BTreeMap<String, String>,
}

impl Binding {
    fn capture(device: &FileBinding) -> Self {
        match device {
            FileBinding::Http(remote) => {
                let (device_id, runtime_instance_id) = remote.process_identity();
                Self {
                    device_id: device_id.into(),
                    runtime_instance_id: runtime_instance_id.into(),
                    root: remote.asset_root().into(),
                    os: remote.os(),
                    identity: Some(remote.identity().clone()),
                    directories: remote.directories.clone(),
                }
            }
            FileBinding::Local(local, _) => Self {
                device_id: local.device_id().into(),
                runtime_instance_id: local.runtime_instance_id().into(),
                root: local.asset_root().into(),
                os: local.os(),
                identity: None,
                directories: BTreeMap::new(),
            },
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct EndpointEvidence {
    binding: Binding,
    source: Option<String>,
    body: Option<String>,
    // Pending approvals may contain a workspace snapshot. It does not bind the asset path.
    #[serde(skip_serializing_if = "Option::is_none")]
    workspaces: Option<Vec<String>>,
    asset_root: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_fingerprint: Option<String>,
}

pub(super) struct Paths {
    pub(super) source: Option<String>,
    pub(super) body: Option<String>,
    pub(super) asset_parent: Option<String>,
}

pub(super) struct Frozen {
    pub(super) source: Option<Binding>,
    pub(super) target: Binding,
    pub(super) paths: Paths,
}

pub(super) async fn bind(
    bound: &BoundDeviceTools<'_>,
    declaration: &DeviceConfig,
    scope: &Scope<'_>,
    id: &str,
    expected: Option<&Binding>,
) -> Result<FileBinding, Failure> {
    let Some(expected) = expected else {
        return bound.connect_device(declaration, scope, id).await;
    };
    let verified = match (declaration, expected.identity.as_ref()) {
        (DeviceConfig::Http(config), Some(identity)) => bound
            .tools
            .http
            .connect(config, scope, id, Some(identity), || {
                bound.secrets.open(&config.token)
            })
            .await
            .map(FileBinding::Http)?,
        (DeviceConfig::Ws(config), Some(identity)) => {
            let client = bound.tools.reverse.clone().ok_or(INVALID_EVIDENCE)?;
            bound
                .tools
                .http
                .connect_reverse(client, config, scope, id, Some(identity), || {
                    bound.secrets.open(&config.token)
                })
                .await
                .map(FileBinding::Http)?
        }
        (DeviceConfig::Local { .. }, None) => bound.connect_device(declaration, scope, id).await?,
        _ => return Err(INVALID_EVIDENCE),
    };
    (Binding::capture(&verified) == *expected)
        .then_some(verified)
        .ok_or(INVALID_EVIDENCE)
}

pub(super) async fn start(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    selection: &Selection<'_>,
    rule_index: usize,
) -> Result<ToolAuthorization, Failure> {
    let fail_rule = |reason| Failure {
        rule_index: Some(rule_index),
        ..Failure::new("rule", reason)
    };
    let (reviewer, timeout, disposition) =
        match (selection.permission.presence, selection.permission.attitude) {
            (_, Attitude::AiReview) => {
                let timeout = config
                    .value
                    .get("permission")
                    .and_then(|permission| permission.get("reviewer"))
                    .and_then(|reviewer| reviewer.get("timeout_s"))
                    .and_then(Value::as_f64)
                    .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
                    .filter(|duration| !duration.is_zero())
                    .ok_or_else(|| fail_rule("The AI reviewer has no valid deadline."))?;
                (ApprovalReviewer::Ai, timeout, "ai_review")
            }
            (Presence::Attended, _) => (ApprovalReviewer::User, HUMAN_TIMEOUT, "ask"),
            _ => return Err(fail_rule(selection.permission.disposition(false))),
        };
    let principal = super::principal(bound, config).await?;
    let scope = bound.scope(&principal);
    let ids = |stage: &str| bound.request_id(config, call, &format!("skill-approval-{stage}"));
    let target = bind(
        bound,
        &selection.target,
        &scope,
        &ids("target-capabilities"),
        None,
    )
    .await?;
    let mut target_evidence = EndpointEvidence {
        binding: Binding::capture(&target),
        source: None,
        body: None,
        workspaces: None,
        asset_root: None,
        source_fingerprint: None,
    };
    let mut evidence = Map::new();
    if selection.in_place(bound.secrets)
        && let SkillSource::Device { directory, .. } = &selection.source
    {
        let directory = absolute(target.os(), directory).map_err(Failure::discovery)?;
        let fact = body_fact(&target, &scope, &ids, &directory, None)
            .await
            .map_err(Failure::discovery)?;
        target_evidence.source = Some(directory);
        target_evidence.body = Some(fact.path);
    } else {
        // Freeze the version path, including when the eventual operation only
        // reads an existing copy. Write authorization belongs to the actual
        // publication. The complete `assets/…` path comes from the one place
        // that declares it (DV-14).
        let asset = AssetTarget::prepare(
            &target,
            &scope,
            &ids,
            &selection.asset_path(),
            AssetUse::Read,
        )
        .await
        .map_err(Failure::discovery)?;
        target_evidence.asset_root = Some(asset.root().into());
        match &selection.source {
            SkillSource::Http(url) => target_evidence.source_fingerprint = Some(format!("{:x}", Sha256::digest(url.as_str()))),
            SkillSource::Device { device, directory } => {
                let source = bind(bound, device, &scope, &ids("source-capabilities"), None).await?;
                let path = source_directory(directory, &source, &scope, &ids)
                    .await.map_err(Failure::discovery)?;
                evidence.insert(device.id().into(), json!(EndpointEvidence {
                    binding: Binding::capture(&source),
                    source: Some(path),
                    body: None,
                    workspaces: None,
                    asset_root: None,
                    source_fingerprint: None,
                }));
            }
        }
    }
    if super::principal(bound, config).await.as_ref().ok() != Some(&principal) {
        return Err(Failure::authority());
    }
    evidence.insert(selection.target.id().into(), json!(target_evidence));
    let arguments = Arguments::read(call).ok_or_else(Failure::arguments)?.snapshot();
    let action = ApprovedAction {
        name: NAME.into(),
        title: TITLE.into(),
        arguments,
        resolved_paths: None,
        resolved_file: None,
        bash_execution: None,
        device_directories: Some(evidence),
        mcp_execution: None,
    };
    let reason = config
        .value
        .get("permission")
        .and_then(|permission| permission.get("rules"))
        .and_then(|rules| rules.get(rule_index))
        .and_then(|rule| rule.get("reason"))
        .and_then(Value::as_str)
        .filter(|reason| !reason.is_empty())
        .unwrap_or("A permission rule requires approval to read this skill.");
    let basis = Map::from_iter([
        ("source".into(), json!("rule")),
        ("decision".into(), json!("ask")),
        ("verdict".into(), json!("ask")),
        ("disposition".into(), json!(disposition)),
        ("reason".into(), json!(reason)),
        ("rule_index".into(), json!(rule_index)),
        ("in_sandbox".into(), json!(false)),
    ]);
    Ok(ToolAuthorization::Ask {
        action,
        basis,
        reviewer,
        timeout,
    })
}

pub(super) fn frozen(
    selection: &Selection<'_>,
    call: &ToolCall,
    approved: &ApprovedTool<'_>,
    in_place: bool,
) -> Result<Frozen, Failure> {
    let action = approved.action;
    let arguments = Arguments::read(call).ok_or(INVALID_EVIDENCE)?.snapshot();
    if action.name != NAME
        || action.title != TITLE
        || action.arguments != arguments
        || action.resolved_paths.is_some()
        || action.resolved_file.is_some()
        || action.bash_execution.is_some()
        || action.mcp_execution.is_some()
    {
        return Err(INVALID_EVIDENCE);
    }
    let entries = action
        .device_directories
        .as_ref()
        .filter(|items| {
            let expected = match &selection.source {
                SkillSource::Device { .. } if !in_place => 2,
                _ => 1,
            };
            items.len() == expected
        })
        .ok_or(INVALID_EVIDENCE)?;
    let evidence = |id| {
        EndpointEvidence::deserialize(entries.get(id).ok_or(INVALID_EVIDENCE)?)
            .map_err(|_| INVALID_EVIDENCE)
    };
    let target = evidence(selection.target.id())?;
    let valid_path = |os: DeviceOs, path: &str| os.absolute(path).as_deref() == Some(path);
    let (source, source_path, body, asset_parent) = if in_place {
        let source = target
            .source
            .filter(|path| valid_path(target.binding.os, path))
            .ok_or(INVALID_EVIDENCE)?;
        let body = target
            .body
            .filter(|path| valid_path(target.binding.os, path))
            .ok_or(INVALID_EVIDENCE)?;
        if target.asset_root.is_some() || target.source_fingerprint.is_some() {
            return Err(INVALID_EVIDENCE);
        }
        // In-place only uses the one target binding and has no publication namespace.
        (Some(target.binding.clone()), Some(source), Some(body), None)
    } else {
        if target.source.is_some() || target.body.is_some() {
            return Err(INVALID_EVIDENCE);
        }
        let (binding, path) = match &selection.source {
            SkillSource::Http(url) if target.source_fingerprint.as_deref() == Some(&format!("{:x}", Sha256::digest(url.as_str()))) => (None, None),
            SkillSource::Device { device, .. } if target.source_fingerprint.is_none() => {
                let source = evidence(device.id())?;
                if source.body.is_some()
                    || source.asset_root.is_some() || source.source_fingerprint.is_some()
                {
                    return Err(INVALID_EVIDENCE);
                }
                let path = source.source
                    .filter(|path| valid_path(source.binding.os, path))
                    .ok_or(INVALID_EVIDENCE)?;
                (Some(source.binding), Some(path))
            }
            _ => return Err(INVALID_EVIDENCE),
        };
        let root = target
            .asset_root
            .filter(|root| valid_path(target.binding.os, root))
            .ok_or(INVALID_EVIDENCE)?;
        // The frozen parent is this version's one directory (SW-04, SW-05),
        // resolved from the same complete path the publication is sent to.
        let parent = target
            .binding
            .os
            .resolve(&root, &selection.asset_path())
            .ok_or(INVALID_EVIDENCE)?;
        (binding, path, None, Some(parent))
    };
    Ok(Frozen {
        source,
        target: target.binding,
        paths: Paths {
            source: source_path,
            body,
            asset_parent,
        },
    })
}

pub(in crate::device_tools) async fn revalidate(
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    approval: &ApprovedTool<'_>,
) -> ApprovedToolAuthorization {
    let check = async {
        let args = Arguments::read(call)
            .filter(|_| enabled(config))
            .ok_or(INVALID_EVIDENCE)?;
        let selection = Selection::read(config, args)?;
        let _ = frozen(&selection, call, approval, selection.in_place(bound.secrets))?;
        if !matches!(permission_rule(&selection, bound.is_main()), Some((_, Decision::Ask)))
            || super::super::approval::principal(bound, approval).is_none()
            || !bound
                .authority
                .authorize_approved(approval.provenance)
                .await
        {
            return Err(Failure::authority());
        }
        Ok(())
    };
    match check.await {
        Ok(()) => ApprovedToolAuthorization::Allow,
        Err(error) => ApprovedToolAuthorization::Deny {
            basis: error.denial_basis(),
            reason: error.reason.into(),
        },
    }
}
