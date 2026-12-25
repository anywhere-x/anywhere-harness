//! DV-08: experimental tools that change only the calling agent's location.

use std::time::Duration;

use anywhere_engine_core::{ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::{
        ApprovedTool, ApprovedToolAuthorization, DispatchFence, ToolAuthorization, ToolCompletion,
    },
    model_http::ResponsesTool,
    run_state::EffectiveConfig,
};
use anywhere_engine_store::store::{ApprovalReviewer, ApprovedAction, workspace::WorkspaceState};
use serde_json::{Map, Value, json};

use super::{
    BoundDeviceTools, Failure, FileBinding, approval,
    config::{self, Attitude, Decision, DeviceConfig, Permission, Presence},
    failed,
    http::{DeviceError, EntryType},
};

const MOVE_BOUNDARY: &str =
    "Changing the working directory moves the write boundary for subsequent calls.";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum WorkspaceTool {
    Switch,
    ChangeDirectory,
}

impl WorkspaceTool {
    // An experimental tool has an identity but is absent from the Agent catalogue
    // and dispatch table. Config validation can still recognize its name.
    const EXPERIMENTAL: [Self; 2] = [Self::Switch, Self::ChangeDirectory];
    const INSTALLED: &[Self] = &[];

    pub(super) fn is_experimental_name(name: &str) -> bool {
        Self::EXPERIMENTAL.into_iter().any(|tool| tool.name() == name)
    }

    pub(super) fn from_name(name: &str) -> Option<Self> {
        Self::INSTALLED.iter().copied().find(|tool| tool.name() == name)
    }

    fn name(self) -> &'static str {
        self.identity().0
    }

    fn title(self) -> &'static str {
        self.identity().1
    }

    fn identity(self) -> (&'static str, &'static str) {
        match self {
            Self::Switch => ("SwitchWorkspace", "Switch Workspace"),
            Self::ChangeDirectory => ("ChangeDirectory", "Change Directory"),
        }
    }

    fn parameter(self) -> &'static str {
        match self {
            Self::Switch => "workspace_id",
            Self::ChangeDirectory => "path",
        }
    }

    fn enabled(self, config: &EffectiveConfig) -> bool {
        super::config::tool_selected(config, self.name()).unwrap_or(false)
    }

    pub(super) fn declarations(
        config: &EffectiveConfig,
    ) -> impl Iterator<Item = ResponsesTool> + '_ {
        Self::INSTALLED.iter().copied().filter(move |tool| tool.enabled(config)).map(|tool| {
            let description = match tool {
                Self::Switch => "Select a declared workspace for this agent. Later calls use its device and remembered directory.",
                Self::ChangeDirectory => "Set the current workspace directory on its existing device. Relative paths use the current directory.",
            };
            let parameter = tool.parameter();
            ResponsesTool {
                custom_grammar: None,
                name: tool.name().into(),
                description: description.into(),
                // Both tools order the batch. Only ChangeDirectory needs a permission
                // disposition for moving the write boundary (DC-04).
                side_effect: true,
                inbox_wait_only: false,
                title: Some(tool.title().into()),
                parameters: json!({
                    "type":"object", "properties":{(parameter):{"type":"string","minLength":1}},
                    "required":[parameter], "additionalProperties":false,
                }),
            }
        })
    }

    fn argument(self, call: &ToolCall) -> Option<&str> {
        let Arg::String(value) = call.arguments.get(self.parameter())? else {
            return None;
        };
        (call.arguments.len() == 1 && !value.trim().is_empty() && !value.contains('\0'))
            .then_some(value.as_str())
    }

    fn target(
        self,
        config: &EffectiveConfig,
        argument: &str,
    ) -> Result<(DeviceConfig, String), Failure> {
        let (id, cwd) = match self {
            Self::Switch => {
                config::workspace_in(&config.value, argument.trim()).map_err(|_| Failure {
                    code: Some("unknown_workspace"),
                    ..Failure::new(
                        "device_binding",
                        "The requested workspace is absent from the effective configuration.",
                    )
                })?
            }
            Self::ChangeDirectory => config::active_workspace(config)?,
        };
        let device = DeviceConfig::find(config, &id).map_err(|_| Failure {
            code: Some("DEVICE_NOT_FOUND"),
            ..Failure::new(
                "device_binding",
                "The workspace's device is absent from the effective configuration.",
            )
        })?;
        Ok((device, cwd))
    }

    pub(super) async fn prepare(
        self,
        bound: &BoundDeviceTools<'_>,
        config: &EffectiveConfig,
        call: &ToolCall,
        is_main: bool,
    ) -> ToolAuthorization {
        if !self.enabled(config) {
            return Failure::unregistered().denied();
        }
        let Some(argument) = self.argument(call) else {
            return ToolAuthorization::InvalidParams {
                reason: format!("Provide exactly one nonblank {} string.", self.parameter()),
            };
        };
        let judged = self.judge(config, argument, is_main);
        // PM-24: the disposition would ask. HK-05: the `approval` timing is asked
        // first — `allow` runs the workspace change without an approval, `deny`
        // refuses it, `pass` opens the approval the judgement asked for.
        let allowed = |source: &'static str, rule_index: Option<usize>, hook: Map<String, Value>| {
            let mut basis = Map::from_iter([
                ("source".into(), json!(source)),
                ("decision".into(), json!("allowed")),
            ]);
            if let Some(index) = rule_index {
                basis.insert("rule_index".into(), json!(index));
            }
            for (key, value) in hook {
                basis.entry(key).or_insert(value);
            }
            Ok(ToolAuthorization::Allow { basis })
        };
        match &judged {
            Ok(ToolAuthorization::Ask { basis, .. }) => {
                let rule_index = basis.get("rule_index").and_then(Value::as_u64).map(|i| i as usize);
                bound.settle_approval(config, call, judged, |hook| {
                    allowed("hook", rule_index, hook)
                })
                .await
            }
            _ => judged,
        }
        .unwrap_or_else(Failure::denied)
    }

    fn judge(
        self,
        config: &EffectiveConfig,
        argument: &str,
        is_main: bool,
    ) -> Result<ToolAuthorization, Failure> {
        self.target(config, argument)?;
        let permission = Permission::from_effective(config)?;
        let path = (self == Self::ChangeDirectory).then_some(argument);
        let rule = permission
            .rules_for_name(self.name(), path, is_main)
            .max_by_key(|(_, decision)| *decision);
        let basis = |source, decision| {
            let mut fields = Map::from_iter([
                ("source".into(), json!(source)),
                ("decision".into(), json!(decision)),
            ]);
            if let Some((index, _)) = rule {
                fields.insert("rule_index".into(), json!(index));
            }
            fields
        };
        match rule {
            Some((index, Decision::Deny)) => {
                return Err(Failure {
                    rule_index: Some(index),
                    ..Failure::new("rule", "A permission rule denies this operation.")
                });
            }
            Some((_, Decision::Allow)) => {
                return Ok(ToolAuthorization::Allow {
                    basis: basis("rule", "allowed"),
                });
            }
            None if self == Self::Switch => {
                return Ok(ToolAuthorization::Allow {
                    basis: basis("readonly", "allowed"),
                });
            }
            None if matches!(permission.attitude, Attitude::Proceed) => {
                return Ok(ToolAuthorization::Allow {
                    basis: basis("attitude", "allowed"),
                });
            }
            _ => {}
        }
        let (reviewer, timeout, disposition) = match (permission.presence, permission.attitude) {
            (_, Attitude::AiReview) => {
                let timeout = config.value["permission"]["reviewer"]["timeout_s"]
                    .as_f64()
                    .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
                    .filter(|duration| !duration.is_zero())
                    .ok_or_else(|| {
                        Failure::new("permission", "The AI reviewer has no valid deadline.")
                    })?;
                (ApprovalReviewer::Ai, timeout, "ai_review")
            }
            (Presence::Attended, _) => (ApprovalReviewer::User, Duration::from_secs(600), "ask"),
            _ => return Err(Failure::new("permission", permission.disposition(false))),
        };
        let authored = rule
            .and_then(|(index, _)| config.value["permission"]["rules"][index]["reason"].as_str())
            .filter(|reason| !reason.is_empty());
        let reason = authored.unwrap_or(if self == Self::ChangeDirectory {
            MOVE_BOUNDARY
        } else {
            "A permission rule requires approval to switch workspaces."
        });
        let mut basis = basis(if rule.is_some() { "rule" } else { "tool" }, "ask");
        basis.extend([
            ("reason".into(), json!(reason)),
            (
                "verdict".into(),
                json!(if rule.is_some() { "ask" } else { "undecided" }),
            ),
            ("disposition".into(), json!(disposition)),
            ("in_sandbox".into(), json!(false)),
        ]);
        Ok(ToolAuthorization::Ask {
            action: self.action(argument),
            basis,
            reviewer,
            timeout,
        })
    }

    fn action(self, argument: &str) -> ApprovedAction {
        ApprovedAction {
            name: self.name().into(),
            title: self.title().into(),
            arguments: Map::from_iter([(self.parameter().into(), json!(argument))]),
            resolved_paths: None,
            resolved_file: None,
            bash_execution: None,
            device_directories: None,
            mcp_execution: None,
        }
    }

    pub(super) async fn revalidate(
        self,
        bound: &BoundDeviceTools<'_>,
        config: &EffectiveConfig,
        call: &ToolCall,
        approved: &ApprovedTool<'_>,
    ) -> ApprovedToolAuthorization {
        if self.enabled(config)
            && self.argument(call).is_some_and(|arg| {
                &self.action(arg) == approved.action && self.target(config, arg).is_ok()
            })
            && approval::principal(bound, approved).is_some()
            && bound
                .authority
                .authorize_approved(approved.provenance)
                .await
        {
            return ApprovedToolAuthorization::Allow;
        }
        let failure = Failure::new(
            "approval_action",
            "The approved workspace action could not be verified.",
        );
        ApprovedToolAuthorization::Deny {
            reason: failure.reason.into(),
            basis: failure.denial_basis(),
        }
    }

    pub(super) async fn execute(
        self,
        bound: &BoundDeviceTools<'_>,
        config: &EffectiveConfig,
        call: &ToolCall,
        fence: &DispatchFence<'_>,
        approved: Option<&ApprovedTool<'_>>,
    ) -> ToolCompletion {
        match self.change(bound, config, call, fence, approved).await {
            Ok(workspaces) => ToolCompletion::WithWorkspaces {
                result: ToolMessage::new(
                    call,
                    if self == Self::Switch {
                        "switched"
                    } else {
                        "set"
                    },
                    ToolStatus::Completed,
                ),
                workspaces,
            },
            Err(code) => failed(call, code),
        }
    }

    async fn change(
        self,
        bound: &BoundDeviceTools<'_>,
        config: &EffectiveConfig,
        call: &ToolCall,
        fence: &DispatchFence<'_>,
        approved: Option<&ApprovedTool<'_>>,
    ) -> Result<WorkspaceState, &'static str> {
        let argument = self.argument(call).ok_or("INVALID_PARAMS")?;
        let (device, cwd) = self
            .target(config, argument)
            .map_err(|failure| failure.code.unwrap_or("NO_ACTIVE_WORKSPACE"))?;
        let mut state = WorkspaceState::from_config(&config.value).map_err(|_| "INVALID_CONFIG")?;
        let principal = match approved {
            Some(approved) => approval::principal(bound, approved),
            None => bound.principal(config).await.ok(),
        }
        .ok_or("AUTHORIZATION_REVOKED")?;
        let check = || async {
            let allowed = match approved {
                Some(approved) => {
                    bound
                        .authority
                        .authorize_approved_skill_dispatch(approved.provenance, fence)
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
            };
            if !allowed {
                return Err(DeviceError::before_send("AUTHORIZATION_REVOKED"));
            }
            if tokio::time::Instant::now() >= fence.deadline() {
                return Err(DeviceError::before_send("REQUEST_EXPIRED"));
            }
            Ok(())
        };
        check().await.map_err(|error| error.code)?;
        if self == Self::Switch {
            state.current_workspace_id = argument.trim().to_owned();
            return Ok(state);
        }
        let entry = state
            .list
            .iter_mut()
            .find(|entry| entry.id == state.current_workspace_id)
            .ok_or("NO_ACTIVE_WORKSPACE")?;
        let scope = bound.scope(&principal);
        let probe = bound.request_id(config, call, "workspace-capabilities");
        let binding = bound
            .connect_device(&device, &scope, &probe)
            .await
            .map_err(|failure| failure.code.unwrap_or("DEVICE_UNAVAILABLE"))?;
        let os = binding.os();
        let cwd = os.absolute(&cwd).ok_or("INVALID_CONFIG")?;
        let path = os.resolve(&cwd, argument).ok_or("INVALID_PARAMS")?;
        let id = bound.request_id(config, call, "workspace-stat");
        let stat = match &binding {
            FileBinding::Http(device) => {
                device
                    .stat_fenced(&scope, &id, &path, Some(fence.deadline()), check)
                    .await
            }
            FileBinding::Local(device, _) => {
                device
                    .stat_fenced(&id, &path, super::PathAccess::Read, check)
                    .await
            }
        }
        .map_err(|error| error.code)?;
        match (stat.exists, stat.kind) {
            (false, _) => return Err("NOT_FOUND"),
            (true, Some(EntryType::Dir)) => (),
            (true, Some(EntryType::File | EntryType::Symlink)) => return Err("NOT_A_DIRECTORY"),
            (true, None) => return Err("DEVICE_PROTOCOL_VIOLATION"),
        }
        check().await.map_err(|error| error.code)?;
        entry.cwd = stat.resolved_path;
        Ok(state)
    }
}
