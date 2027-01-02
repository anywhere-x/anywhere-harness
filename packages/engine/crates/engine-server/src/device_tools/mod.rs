//! Runtime file tools bound to the selected Device. There is no Engine-host file fallback.

mod approval;
mod asset_source;
mod attachment;
mod bash;
mod clock;
mod config;
mod copy;
mod decision_hooks;
mod file_change;
mod http;
mod http_mcp;
mod local;
mod local_scope;
mod normalize;
mod operation;
mod patch;
mod paths;
mod principal;
mod processes;
mod product;
mod publication;
mod read;
mod reverse;
pub(crate) mod resource_config;
mod session_process;
mod skill;
#[cfg(test)]
mod tests;
mod wait_mailbox;
mod workspace;
mod workspace_device;

pub(crate) use config::tool_selected;
pub(crate) use config::validate_skill_inventories;
pub(crate) use local::{LocalDevices, LocalIdentity, LocalRuntime, LocalRuntimeSlot, LocalRuntimeSupervisor};
pub(crate) use normalize::normalize_main_permission;
pub(crate) use principal::DevicePrincipal;
pub(crate) use processes::ProcessDevices;
pub(crate) use product::{
    ProductConnection, ProductDeviceAuthority, ProductDeviceContext, ProductDeviceFailure,
};
pub(crate) use publication::{MediaAdmission, MediaError};
pub(crate) use reverse::ReverseDeviceClient;
pub(crate) use session_process::{LOG_BYTES, LOG_SAFE_OFFSET, ProcessChunk, ProcessError, ProcessStatus};

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex, OnceLock},
};

use anywhere_engine_core::{
    Message, ModelFailed, PortError, PortFuture, ToolCall, ToolMessage, ToolStatus, Value as Arg,
};
use anywhere_engine_runtime::{
    execution::{
        ApprovedTool, ApprovedToolAuthorization, Diagnostic, DiagnosticKind, DispatchFence, PreCompactOutcome,
        PreCompactRequest, RunTools, StopGatePort, StopGateReply, StopGateRequest,
        StepBoundaryOutcome, StepBoundaryRequest, ToolAuthorization, ToolCompletion, ToolPreparation,
        ToolTextPublicationError, ToolTextReference, WorkspaceDeviceInfo,
    },
    message_codec::encode_fields,
    model_http::ResponsesTool,
    run_state::EffectiveConfig,
};
use anywhere_engine_store::store::{
    CompactionArchive, ConfigProvenance, LeaseToken, StoreError,
    subagent_status::{StatusAccess, StatusError, StatusRead},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::{
    ai_review::AiReviewSubmitter,
    pre_compact::{PreCompactHook, PreCompactHttp},
    secrets::{SecretCodec, redaction::OutputRedactor},
    subagent_tools::{send_parent, status},
};

/// The schema validator's own reason for a rejected argument set, so every
/// caller reports which property failed and why. `Ok` when the arguments
/// satisfy the schema.
pub(crate) fn tool_arguments_violation(schema: &Value, call: &ToolCall) -> Result<(), String> {
    let arguments = encode_fields(&call.arguments)
        .map_err(|_| "arguments: expected an object".to_owned())?;
    http_mcp::schema::validate(schema, &Value::Object(arguments))
}

/// The two decision-chain timings bound to one Run (HK-03 / HK-05).
struct DecisionHooks<'a> {
    http: &'a PreCompactHttp,
    secrets: &'a SecretCodec,
    bound_run: &'a (dyn Fn() -> Option<String> + Sync),
}

use config::{Decision, DeviceConfig, FileConfig};
use copy::{
    CopyClock, CopyEnd, CopyIds, copy_between, finish_write_changed, plan_edit,
    prior_text_http, prior_text_local, read_whole_http, valid_publication,
};
use file_change::Prior;
use http::{DeviceError, DeviceGate, EntryType, HttpClient, ReadResult, Scope};
use local::LocalDevice;
use local_scope::PathAccess;
use operation::{
    Args, CopyLocation, Failure, FileBinding, Operation, PathFact, ReadRange, ResolvedCopyEnd,
    copy_allow_basis, file_allow_basis,
};
use paths::{DeviceOs, Pattern};
use read::{
    finish_empty_read, finish_glob, finish_list, finish_read, finish_search, image_type, list, read,
    read_image,
};
#[cfg(test)]
use read::{empty_page, read_budget, text_page};

const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
const PAGE_BYTES: u64 = 64 * 1024;
/// The Device read primitive caps one request at 16 MiB. An Edit original and
/// a CopyFile source must each arrive whole, to be rewritten in one atomic write.
pub(super) const MAX_FILE_READ_BYTES: u64 = 16 * 1024 * 1024;
/// The largest JSON reply that one bounded read can produce: the bytes in
/// standard Base64 plus the receipt envelope. Every transport a Device uses
/// must accept a reply of this size (DV-36).
pub(super) const FILE_READ_REPLY_BYTES: usize =
    (MAX_FILE_READ_BYTES as usize).div_ceil(3) * 4 + 16 * 1024;

pub(crate) trait DeviceAuthority: Sync {
    fn child_resume_snapshot<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
        _token: &'a LeaseToken,
        _child: &'a str,
    ) -> PortFuture<'a, Result<anywhere_engine_store::store::subagent_directory::ChildResumeSnapshot, anywhere_engine_store::store::StoreError>> {
        Box::pin(std::future::ready(Err(anywhere_engine_store::store::StoreError::Forbidden)))
    }

    fn subagent_status<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
        _child: &'a str,
        _access: StatusAccess,
    ) -> PortFuture<'a, Result<StatusRead, StatusError>> {
        Box::pin(std::future::ready(Err(StatusError::Store(
            anywhere_engine_store::store::StoreError::Forbidden,
        ))))
    }

    fn subagent_directory<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
        _token: &'a LeaseToken,
        _window: anywhere_engine_store::store::subagent_directory::DirectoryWindow,
    ) -> PortFuture<'a, Result<anywhere_engine_store::store::subagent_directory::DirectoryPage, anywhere_engine_store::store::StoreError>> {
        Box::pin(std::future::ready(Err(anywhere_engine_store::store::StoreError::Forbidden)))
    }

    /// Return the accepted principal only when the current product is enabled and
    /// both current generations match the accepted generations. Missing provenance is a denial.
    fn authorize<'a>(
        &'a self,
        config: &'a EffectiveConfig,
    ) -> PortFuture<'a, Option<DevicePrincipal>>;

    /// Verify the original Run credential and the current Device principal in one read.
    fn authorize_dispatch<'a>(
        &'a self,
        _config: &'a EffectiveConfig,
        _token: &'a LeaseToken,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(std::future::ready(None))
    }

    /// Recheck the persisted principal of an already approved action. The live
    /// configuration may now point at a different binding from the frozen action.
    fn authorize_approved<'a>(&'a self, _source: &'a ConfigProvenance) -> PortFuture<'a, bool> {
        Box::pin(std::future::ready(false))
    }

    fn authorize_run<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        is_main: bool,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        if is_main {
            self.authorize(config)
        } else {
            Box::pin(std::future::ready(None))
        }
    }

    fn authorize_run_dispatch<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        fence: &'a DispatchFence<'a>,
        is_main: bool,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        if is_main {
            self.authorize_dispatch(config, fence.lease())
        } else {
            Box::pin(std::future::ready(None))
        }
    }

    fn authorize_approved_skill_dispatch<'a>(
        &'a self,
        _source: &'a ConfigProvenance,
        _fence: &'a DispatchFence<'a>,
    ) -> PortFuture<'a, bool> {
        Box::pin(std::future::ready(false))
    }

    /// Read the active agent's inbox under the current Run claim (DV-18).
    /// This does not consume a message. A failed read remains a Store error.
    fn inbox_yield_probe<'a>(
        &'a self,
        _fence: &'a DispatchFence<'a>,
    ) -> PortFuture<'a, Result<bool, StoreError>> {
        Box::pin(std::future::ready(Err(StoreError::UnsupportedDatabase)))
    }
}

#[derive(Clone)]
pub(crate) struct DeviceTools {
    http: Arc<HttpClient>,
    http_mcp: Arc<http_mcp::Pool>,
    local: Option<Arc<LocalRuntimeSlot>>,
    reverse: Option<Arc<dyn ReverseDeviceClient>>,
}

impl DeviceTools {
    pub(crate) fn new() -> Result<Self, &'static str> {
        Ok(Self {
            http: Arc::new(HttpClient::new()?),
            http_mcp: Arc::new(http_mcp::Pool::new()?),
            local: None,
            reverse: None,
        })
    }

    pub(crate) async fn reap_http_mcp(&self, shutdown: bool) {
        self.http_mcp.reap(shutdown).await;
    }

    #[cfg(test)]
    pub(crate) fn with_local(self, runtime: Arc<LocalRuntime>) -> Self {
        self.with_local_slot(Arc::new(LocalRuntimeSlot::new(runtime)))
    }

    pub(crate) fn with_local_slot(mut self, runtime: Arc<LocalRuntimeSlot>) -> Self {
        // The MCP pool reaches the same Runtime, so a source naming a `local`
        // device launches where the file and command operations already run.
        self.http = Arc::new(
            HttpClient::new()
                .expect("the embedded Device contract was already accepted")
                .with_local(Arc::clone(&runtime)),
        );
        self.local = Some(runtime);
        self
    }

    pub(crate) fn with_reverse(mut self, reverse: Arc<dyn ReverseDeviceClient>) -> Self {
        self.reverse = Some(reverse);
        self
    }

    pub(crate) fn bind<'a>(
        &'a self,
        product_id: &'a str,
        session_id: &'a str,
        agent_id: &'a str,
        secrets: &'a SecretCodec,
        authority: &'a dyn DeviceAuthority,
    ) -> BoundDeviceTools<'a> {
        self.bind_device_run(product_id, session_id, agent_id, secrets, authority)
    }

    fn bind_device_run<'a>(
        &'a self,
        product_id: &'a str,
        session_id: &'a str,
        agent_id: &'a str,
        secrets: &'a dyn OpenCredential,
        authority: &'a dyn DeviceAuthority,
    ) -> BoundDeviceTools<'a> {
        BoundDeviceTools {
            tools: self,
            product_id,
            session_id,
            agent_id,
            secrets,
            authority,
            pre_compact: None,
            decision_hooks: None,
            ai_reviewer: None,
            run_diagnostics: None,
            tool_output: None,
            tool_progress: None,
            mcp_progress: None,
            agent_role: OnceLock::new(),
            mcp_sources: Mutex::default(),
            mcp_prepared: Mutex::default(),
            prepared: Mutex::new(HashMap::new()),
            bash_prepared: Mutex::new(HashMap::new()),
            output_redactor: Mutex::new(None),
            model_output_redactor: Mutex::new(None),
            model_redactor: OnceLock::new(),
            workspace_device_info: Mutex::new(None),
        }
    }
}

pub(super) trait OpenCredential: Sync {
    fn open(&self, sealed: &Value) -> Option<Zeroizing<String>>;

    /// Whether this deployment can open declared sealed values at all. A deployment
    /// without a master keyring never holds openable `$secret` envelopes (the write
    /// boundary refuses them, CF-17); a stored envelope there is foreign or corrupt,
    /// not a declared secret whose plaintext must be masked. Defaults to true so
    /// fixtures that open synthetic values keep the fail-closed behavior.
    fn can_open_secrets(&self) -> bool {
        true
    }
}

impl OpenCredential for SecretCodec {
    fn open(&self, sealed: &Value) -> Option<Zeroizing<String>> {
        self.open_string(sealed).ok().map(Zeroizing::new)
    }

    fn can_open_secrets(&self) -> bool {
        self.has_endpoint_keyring()
    }
}

/// One exclusively claimed execution. This is a one-use handoff across the durable
/// dispatch boundary. The Run journal, not this map, owns recovery/dispatch state.
pub(crate) struct BoundDeviceTools<'a> {
    tools: &'a DeviceTools,
    product_id: &'a str,
    session_id: &'a str,
    agent_id: &'a str,
    secrets: &'a dyn OpenCredential,
    authority: &'a dyn DeviceAuthority,
    pre_compact: Option<&'a dyn PreCompactHook>,
    /// HK-03 / HK-05: the shared synchronous-hook client and the codec that
    /// opens encrypted handler headers, when the deployment assembled them.
    /// `None` means no decision chain exists and the tools judge exactly as
    /// they did before.
    decision_hooks: Option<DecisionHooks<'a>>,
    ai_reviewer: Option<&'a AiReviewSubmitter>,
    /// R-04: the node's record of engine diagnostics the Runtime hands over, when the
    /// deployment assembled the synchronous-hook client that owns it.
    run_diagnostics: Option<&'a crate::pre_compact::RunDiagnostics>,
    tool_output: Option<ToolOutput<'a>>,
    /// SV-13: a foreground tool that can measure its own progress reports it
    /// here as a plain 0..100 share; the tool decides how it is computed.
    tool_progress: Option<&'a ToolProgress<'a>>,
    mcp_progress: Option<&'a McpProgress<'a>>,
    agent_role: OnceLock<bool>,
    mcp_sources: Mutex<Arc<anywhere_engine_store::store::ToolCatalogue>>,
    mcp_prepared: Mutex<HashMap<String, http_mcp::FixedPreparation>>,
    prepared: Mutex<HashMap<String, Prepared>>,
    bash_prepared: Mutex<HashMap<String, bash::Prepared>>,
    /// CF-29: the versioned output redactor of this Run, keyed by the effective
    /// configuration it was built from (source_seq + value identity).
    output_redactor: Mutex<Option<(std::num::NonZeroU64, Arc<OutputRedactor>)>>,
    /// CF-30: the model-output replacer of this Run (CF-29 sealed values plus the
    /// declared literal terms), cached separately so the tool path stays CF-29.
    model_output_redactor: Mutex<Option<(std::num::NonZeroU64, Arc<OutputRedactor>)>>,
    /// CF-30: the first published model-output replacer of this Run, handed to
    /// the live writer at Run open (see `set_model_redactor_from_config`).
    model_redactor: OnceLock<Arc<OutputRedactor>>,
    workspace_device_info: Mutex<Option<WorkspaceDeviceCache>>,
}

/// Public Device facts one Run binding learned for one effective configuration.
/// It holds facts only, never authority: the principal is read from the current
/// authority on every use, so a revoked or rotated product cannot keep
/// publishing what an earlier generation learned. A Local Device's facts are
/// tied to the Runtime instance that reported them; when the supervisor
/// replaces that instance the entry no longer matches and is read again.
struct WorkspaceDeviceCache {
    source: u64,
    /// `runtime_instance_id` of the Local Runtime the Local facts came from.
    local_instance: Option<String>,
    facts: BTreeMap<String, WorkspaceDeviceInfo>,
}

struct ToolOutput<'a> {
    bus: crate::message_bus::SharedMessageBus,
    emit: &'a (dyn Fn(&str, u64, &str, &str) + Sync),
}

type McpProgress<'a> = dyn Fn(&str, u64, &str) -> Option<crate::run_live::McpPreparation> + Sync + 'a;

/// `(run_id, step, call_id, percent, label)`; see `RunLive::tool_progress`.
pub(crate) type ToolProgress<'a> = dyn Fn(&str, u64, &str, u8, Option<&str>) + Sync + 'a;

impl<'a> BoundDeviceTools<'a> {
    pub(crate) fn with_mcp_progress(mut self, progress: &'a McpProgress<'a>) -> Self {
        self.mcp_progress = Some(progress);
        self
    }

    pub(crate) fn with_tool_progress(mut self, progress: &'a ToolProgress<'a>) -> Self {
        self.tool_progress = Some(progress);
        self
    }

    /// Report this call's progress to `live` (SV-13). A tool that cannot
    /// measure anything simply never calls this.
    pub(crate) fn report_progress(&self, run_id: &str, step: u64, call_id: &str, percent: u8, label: Option<&str>) {
        if let Some(report) = self.tool_progress {
            report(run_id, step, call_id, percent, label);
        }
    }

    pub(crate) fn with_tool_output(
        mut self,
        bus: crate::message_bus::SharedMessageBus,
        emit: &'a (dyn Fn(&str, u64, &str, &str) + Sync),
    ) -> Self {
        self.tool_output = Some(ToolOutput { bus, emit });
        self
    }

    pub(crate) fn with_pre_compact(mut self, hook: &'a dyn PreCompactHook) -> Self {
        self.pre_compact = Some(hook);
        self
    }

    /// HK-03 / HK-05: arm the `pre_tool` and `approval` timings. Without it a
    /// configuration that declares either is refused at the tool, as before.
    pub(crate) fn with_decision_hooks(
        mut self,
        http: &'a PreCompactHttp,
        secrets: &'a SecretCodec,
        bound_run: &'a (dyn Fn() -> Option<String> + Sync),
    ) -> Self {
        self.decision_hooks = Some(DecisionHooks { http, secrets, bound_run });
        self.run_diagnostics = Some(http.run_diagnostics());
        self
    }

    pub(crate) fn with_ai_reviewer(mut self, reviewer: &'a AiReviewSubmitter) -> Self {
        self.ai_reviewer = Some(reviewer);
        self
    }

    pub(crate) fn agent_role(&self) -> &OnceLock<bool> {
        &self.agent_role
    }

    /// CF-30: the Run's model-output replacer, published once when the first
    /// effective configuration is at hand (the Run-open snapshot or the first
    /// tool execution). The live writer installs it before the first model
    /// attempt, and the same builder backs the Store's per-step masks, so a
    /// live delta and a committed card replace the same forms.
    pub(crate) fn model_redactor(&self) -> &OnceLock<Arc<OutputRedactor>> {
        &self.model_redactor
    }

    /// Publish the model-output replacer built from a raw committed config map
    /// (the Run-open snapshot). First writer wins; a later call is a no-op.
    pub(crate) fn set_model_redactor_from_config(&self, config: &Map<String, Value>) {
        if self.model_redactor.get().is_some() {
            return;
        }
        // One builder for the live writer and the Store projection (CF-30).
        let redactor = crate::secrets::model_mask::redactor(
            config,
            &|value| self.secrets.open(value),
            self.secrets.can_open_secrets(),
        );
        let _ = self.model_redactor.set(Arc::new(redactor));
    }

    fn is_main(&self) -> bool {
        self.agent_role.get() == Some(&true)
    }

    /// CF-29: the declared-secret replacer for one effective configuration version,
    /// cached for the lifetime of this Run binding. Opened values live only inside the
    /// cached redactor and are zeroized when it is replaced or the Run ends. A new
    /// effective configuration (source_seq or value identity) rebuilds it; with no
    /// declared secret the cached redactor is empty and every redaction is a no-op.
    pub(crate) fn output_redactor(&self, config: &EffectiveConfig) -> Arc<OutputRedactor> {
        let mut cached = self.output_redactor.lock().expect("output redactor cache");
        // The effective config version (source_seq) identifies the declared secrets; the
        // runtime hands each call its own Arc clone of the same version, so key on source_seq
        // alone to reuse one redactor across the Run's calls instead of reopening per call.
        if let Some((version, redactor)) = cached.as_ref()
            && *version == config.source_seq
        {
            return Arc::clone(redactor);
        }
        let redactor = Arc::new(OutputRedactor::from_config(&config.value, &|value| self.secrets.open(value)));
        *cached = Some((config.source_seq, Arc::clone(&redactor)));
        redactor
    }

    /// CF-30: the model-output replacer for one effective configuration version: every
    /// CF-29 declared secret plus the non-empty literal terms of `model_output_redaction`.
    /// Cached for this Run binding exactly like `output_redactor` (keyed on the
    /// authoritative `source_seq`, never on a hash of the value) but in its own slot, so
    /// the tool-output path keeps the CF-29 replacer untouched. Used only for model output
    /// surfaces (answer text, visible thinking, tool-call argument display); never for
    /// tool results or executed tool arguments.
    pub(crate) fn model_output_redactor(&self, config: &EffectiveConfig) -> Arc<OutputRedactor> {
        let mut cached = self.model_output_redactor.lock().expect("model output redactor cache");
        if let Some((version, redactor)) = cached.as_ref()
            && *version == config.source_seq
        {
            return Arc::clone(redactor);
        }
        // Same builder as the live writer and the Store projection (CF-30): a
        // deployment without a master keyring keeps the declared terms and treats
        // a stored envelope as foreign (CF-17); one that can open secrets fails
        // closed when a declared envelope cannot be opened.
        let redactor = Arc::new(crate::secrets::model_mask::redactor(
            &config.value,
            &|value| self.secrets.open(value),
            self.secrets.can_open_secrets(),
        ));
        *cached = Some((config.source_seq, Arc::clone(&redactor)));
        redactor
    }

    /// CF-29: remove declared-secret plaintext from a tool completion's text before it is
    /// committed, projected to the model, or shown to the user. Covers the result body and
    /// the file-change patch (which can carry written content). Identity fields, attachments
    /// (path references, not bytes) and engine-authored reminders are left untouched.
    fn redact_completion(&self, config: &EffectiveConfig, completion: ToolCompletion) -> ToolCompletion {
        let redactor = self.output_redactor(config);
        if redactor.is_empty() {
            return completion;
        }
        let redact_message = |mut message: ToolMessage| {
            message.content = redactor.text(&message.content);
            message
        };
        match completion {
            ToolCompletion::Result(message) => ToolCompletion::Result(redact_message(message)),
            ToolCompletion::SourceBounded(message) => ToolCompletion::SourceBounded(redact_message(message)),
            ToolCompletion::Background { result, background_process } => ToolCompletion::Background {
                result: redact_message(result),
                background_process,
            },
            ToolCompletion::WithWorkspaces { result, workspaces } => ToolCompletion::WithWorkspaces {
                result: redact_message(result),
                workspaces,
            },
            ToolCompletion::WithToolState { result, tool_state_update } => ToolCompletion::WithToolState {
                result: redact_message(result),
                tool_state_update,
            },
            ToolCompletion::WithAnywhereMcpState { result, state } => ToolCompletion::WithAnywhereMcpState {
                result: redact_message(result),
                state,
            },
            ToolCompletion::WithFileChanges { result, mut file_changes } => {
                let mut remaining = file_change::PATCH_LIMIT;
                for change in &mut file_changes {
                    if let Some(Value::String(diff)) = change.get_mut("patch") {
                        *diff = redactor.text(diff);
                        let truncated = diff.len() > remaining;
                        diff.truncate(diff.floor_char_boundary(remaining));
                        remaining -= diff.len();
                        if truncated { change.insert("patch_truncated".into(), json!(true)); }
                    }
                }
                ToolCompletion::WithFileChanges { result: redact_message(result), file_changes }
            }
            ToolCompletion::WithFileChange { result, mut file_change } => {
                if let Some(patch) = file_change.get("patch").and_then(Value::as_str) {
                    let masked = redactor.text(patch);
                    if masked != patch {
                        file_change.insert("patch".into(), json!(masked));
                    }
                }
                ToolCompletion::WithFileChange { result: redact_message(result), file_change }
            }
            other @ (ToolCompletion::Suspended(_) | ToolCompletion::DispatchFailure { .. } | ToolCompletion::Unknown) => other,
        }
    }

}

struct Prepared {
    config: EffectiveConfig,
    args: Args,
    principal: DevicePrincipal,
    device: FileBinding,
    device_reference: String,
    patch_paths: Vec<String>,
    path: String,
    approval_id: Option<String>,
    /// CopyFile only. The target binding and path are stored above.
    copy: Option<Box<CopyPlan>>,
    /// Glob/Grep only: the workspace's real path when the search start is not
    /// the workspace itself, so hits can be shown workspace-relative.
    base: Option<String>,
}

struct CopyPlan {
    target_id: String,
    source: FileBinding,
    path: String,
}

impl DeviceTools {
    /// The one static built-in catalogue, shared by the model request and the
    /// public context projection. Built from the committed configuration and the
    /// agent role only, without Device I/O: the explicit `tools` whitelist and
    /// the role decide (TL-01, TL-03, TL-05). The active workspace, its transport
    /// and what the Device reports never prune this list — they are checked when
    /// a call is prepared (DV-01, DV-02), so switching workspace or Device, having
    /// no workspace, or an unreachable or exec-less Device leaves the inventory
    /// byte-identical and fails only the call.
    pub(crate) fn declarations(&self, config: &EffectiveConfig, is_main: bool) -> Vec<ResponsesTool> {
        Self::builtin_declarations(config, is_main)
    }

    pub(crate) fn observe_mcp_declarations(
        config: &EffectiveConfig,
        sources: &anywhere_engine_store::store::ToolSources,
        declarations: &mut Vec<ResponsesTool>,
    ) -> Option<()> {
        http_mcp::observed_declarations(config, sources, declarations)
    }

    /// Recognize names accepted in persisted `tools` allowlists. Experimental
    /// names stay in the allowlist so an explicit selection remains explicit.
    pub(crate) fn accepts_builtin_tool_config_name(name: &str) -> bool {
        Self::is_registered_builtin_name(name) || workspace::WorkspaceTool::is_experimental_name(name)
    }

    pub(crate) fn is_registered_builtin_name(name: &str) -> bool {
        Operation::from_name(name).is_some()
            || workspace::WorkspaceTool::from_name(name).is_some()
            || [
                bash::NAME,
                skill::NAME,
                wait_mailbox::NAME,
                crate::subagent_tools::NAME,
                crate::subagent_tools::resume::NAME,
                crate::subagent_tools::list::NAME,
                status::NAME,
                "ShellTaskList",
                "ShellTaskKill",
                "StopSubagent",
                send_parent::NAME,
            ]
            .contains(&name)
    }

    pub(crate) fn builtin_declarations(config: &EffectiveConfig, is_main: bool) -> Vec<ResponsesTool> {
        let custom_tools = config.value.get("model").and_then(Value::as_object)
            .is_some_and(anywhere_engine_runtime::model_http::supports_custom_tools);
        let mut tools = Vec::new();
        tools.extend(
            Operation::INSTALLED
                .into_iter()
                .filter(|op| match op {
                    Operation::ApplyPatch => custom_tools,
                    Operation::Write | Operation::Edit => !custom_tools,
                    _ => true,
                })
                .filter(|op| FileConfig::check_enabled(config, *op).is_ok())
                .map(Operation::declaration),
        );
        tools.extend(wait_mailbox::declaration(config));
        tools.extend(workspace::WorkspaceTool::declarations(config));
        tools.extend(crate::subagent_tools::declaration(config, is_main));
        tools.extend(crate::subagent_tools::resume::declaration(config, is_main));
        tools.extend(crate::subagent_tools::stop::declaration(config, is_main));
        tools.extend(send_parent::declaration(config, is_main));
        tools.extend(crate::subagent_tools::list::declaration(config, is_main));
        tools.extend(status::declaration(config, is_main));
        tools.extend(bash::declaration(config));
        tools.extend(skill::declaration(config));
        tools
    }

    fn reverse_client(&self, endpoint: &str) -> Result<Arc<dyn ReverseDeviceClient>, Failure> {
        if endpoint.is_empty() {
            return Err(Failure::device_binding("INVALID_ARGUMENT", "Select a device with a configured connection."));
        }
        self.reverse.clone().ok_or(Failure::device_binding(
            "DEVICE_UNREACHABLE",
            operation::device_error_reason("DEVICE_UNREACHABLE"),
        ))
    }

    fn local_runtime(&self) -> Result<Arc<LocalRuntime>, Failure> {
        let runtime = self.local.as_ref().ok_or(Failure::device_binding(
            "DEVICE_UNSUPPORTED",
            "Local tools are not configured. Select an available device.",
        ))?.current();
        if !runtime.available() {
            return Err(Failure::device_binding("DEVICE_UNAVAILABLE", "The local device is unavailable. Check its connection."));
        }
        Ok(runtime)
    }

    fn bind_local(&self, root: &str, identity: &LocalIdentity) -> Result<LocalDevice, Failure> {
        self.local_runtime()?.bind(root, identity.clone()).ok_or_else(|| {
            Failure::device_binding("DEVICE_UNAVAILABLE", "The local device cannot use its configured data directory.")
        })
    }


    /// Local file operations need both a primitive and an authorized host scope.
    /// Remote bindings check their connection when connecting to the selected device.
    fn check_local_file_operation(
        &self,
        declaration: &DeviceConfig,
        primitive: &str,
        access: PathAccess,
    ) -> Result<(), Failure> {
        if let DeviceConfig::Local { .. } = declaration {
            if !self.local_runtime()?.supports(primitive, access) {
                return Err(Failure::device_binding(
                    "DEVICE_UNSUPPORTED",
                    "The Local Device has no verified capability and scope for this operation.",
                ));
            }
        }
        Ok(())
    }
}

impl BoundDeviceTools<'_> {
    async fn execute_status(
        &self, config: &EffectiveConfig, call: &ToolCall, fence: &DispatchFence<'_>,
    ) -> ToolCompletion {
        let request = match status::request(config, call, self.session_id, self.agent_id, self.is_main()) {
            Ok(request) => request,
            Err(_) => return status::unavailable(call),
        };
        let read = self.authority.subagent_status(config, &request.child, StatusAccess::Dispatch {
            lease: fence.lease().clone(), query: request.query(),
        }).await;
        status::finish(config, call, &request, read, fence.tool_batch_position(), |value| {
            self.secrets.open(value)
        })
    }

    /// The model request's catalogue: the one static built-in chain above plus
    /// the MCP sources this Run has resolved. Bash is in the chain at its fixed
    /// position, so there is no second insertion point that could reorder it.
    pub(crate) fn declarations(
        &self,
        config: &EffectiveConfig,
    ) -> Result<Vec<ResponsesTool>, ModelFailed> {
        let mut declarations = self.tools.declarations(config, self.is_main());
        http_mcp::declarations(self, config, &mut declarations);
        Ok(declarations)
    }

    fn local_workspace_facts(
        &self,
        config: &EffectiveConfig,
        principal: &DevicePrincipal,
        local: &[(&str, String)],
    ) -> BTreeMap<String, WorkspaceDeviceInfo> {
        let scope = self.scope(principal);
        let source = config.source_seq.get();
        // Bind the Local Runtime now: the binding names the instance that
        // actually answers, and a replaced or offline instance is a
        // different answer from the one recorded before.
            let local_binding = local.first().and_then(|(_, root)| {
                self.tools.bind_local(root, &LocalIdentity::for_run(&scope)).ok()
            });
            let local_instance = local_binding.as_ref().map(|device| device.runtime_instance_id().to_owned());
            // Facts this binding learned for this configuration from the Local
            // instance still current. Anything else is read again.
            let cached = {
                let cache = self.workspace_device_info.lock().expect("workspace Device cache");
                cache.as_ref()
                    .filter(|entry| entry.source == source && entry.local_instance == local_instance)
                    .map(|entry| entry.facts.clone())
            };
            let mut facts = cached.unwrap_or_default();
            // Local facts come from the Runtime's own memory (its inherited
            // channel and verified handshake), never from a Device request.
            // A Device that is missing or whose instance changed is re-read.
            let mut local_incomplete = false;
            if let Some(device) = &local_binding {
                for (id, root) in local {
                    if facts.contains_key(*id) {
                        continue;
                    }
                    let Ok(bound) = self.tools.bind_local(root, &LocalIdentity::for_run(&scope)) else {
                        local_incomplete = true;
                        continue;
                    };
                    if bound.runtime_instance_id() != device.runtime_instance_id() {
                        local_incomplete = true;
                        continue;
                    }
                    let Ok((_, value)) = bound.product_facts() else {
                        local_incomplete = true;
                        continue;
                    };
                    facts.insert((*id).to_owned(), workspace_device::info(&value));
                }
            } else {
                local_incomplete = !local.is_empty();
            }
            // Persist only a complete success for this instance. An instance
            // that could not report leaves no entry, so the next boundary tries
            // again instead of inheriting an empty or stale answer.
            {
                let mut cache = self.workspace_device_info.lock().expect("workspace Device cache");
                if local_incomplete {
                    // Nothing learned is kept for an instance that no longer
                    // answers; what it reported before must not be served either.
                    *cache = None;
                    facts.retain(|id, _| !local.iter().any(|(local_id, _)| local_id == id));
                } else {
                    *cache = Some(WorkspaceDeviceCache { source, local_instance: local_instance.clone(), facts: facts.clone() });
                }
            }
        facts
    }
    async fn principal(&self, config: &EffectiveConfig) -> Result<DevicePrincipal, Failure> {
        let is_main = self.agent_role.get().copied().ok_or_else(Failure::authority)?;
        self.authority
            .authorize_run(config, is_main)
            .await
            .filter(|principal| {
                principal.product_id == self.product_id
                    && principal.product_auth_version > 0
                    && principal.product_key_version > 0
                    && http::identifier(&principal.product_id)
                    && http::identifier(self.session_id)
                    && http::identifier(self.agent_id)
            })
            .ok_or_else(Failure::authority)
    }

    fn scope<'a>(&'a self, principal: &'a DevicePrincipal) -> Scope<'a> {
        Scope {
            principal,
            session_id: self.session_id,
            agent_id: self.agent_id,
        }
    }

    async fn connect_device(
        &self,
        declaration: &DeviceConfig,
        scope: &Scope<'_>,
        probe: &str,
    ) -> Result<FileBinding, Failure> {
        self.tools
            .connect(declaration, scope, probe, self.secrets)
            .await
    }

    fn request_id(&self, config: &EffectiveConfig, call: &ToolCall, stage: &str) -> String {
        let mut hash = Sha256::new();
        hash.update(config.source_seq.get().to_be_bytes());
        for field in [
            self.product_id,
            self.session_id,
            self.agent_id,
            &call.id,
            stage,
        ] {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field.as_bytes());
        }
        format!("tool-{:x}", hash.finalize())
    }

    async fn prepare_file(
        &self,
        config: &EffectiveConfig,
        call: &ToolCall,
    ) -> Result<ToolAuthorization, Failure> {
        let op = Operation::from_name(&call.name).ok_or_else(Failure::unregistered)?;
        FileConfig::check_enabled(config, op)?;
        let arguments = encode_fields(&call.arguments).map_err(|_| Failure::arguments())?;
        if let Err(reason) = http_mcp::schema::validate(&op.declaration().parameters, &Value::Object(arguments)) {
            let reason = if op == Operation::Read {
                let help = match call.arguments.get("range") {
                    Some(Arg::String(spec)) if ReadRange::parse(spec).is_some() => "",
                    None => "",
                    _ => operation::READ_RANGE_HELP,
                };
                format!("{reason}\nNo file was read. {help}").trim_end().to_owned()
            } else {
                format!("{reason}\nThe tool was not dispatched.")
            };
            return Ok(ToolAuthorization::InvalidParams { reason });
        }
        if op == Operation::CopyFile {
            return self.prepare_copy(config, call).await;
        }
        let args = match Args::parse(op, call) {
            Err(error) if op == Operation::ApplyPatch => return Ok(ToolAuthorization::InvalidParams { reason: error.reason_message() }),
            Err(error) if op == Operation::Read => return Ok(ToolAuthorization::InvalidParams {
                reason: format!("{} No file was read.", error.reason),
            }),
            parsed => parsed?,
        };
        // Rule 4, first half. A locator is split into its Device id and the
        // path as written; the path is read only once the Device's OS is known.
        // A `file:` value that is not a well-formed locator never falls back to
        // the active workspace as an ordinary path.
        let locator = match args.requested_path().map(paths::split_locator) {
            None | Some(paths::Location::Plain(_)) => None,
            Some(paths::Location::Invalid) => return Err(Failure::arguments()),
            Some(paths::Location::Locator(found)) => Some(found),
        };
        // Rule 2: the Device a locator names must be declared and referenced by
        // a workspace. Both are configuration facts, checked before any contact.
        let file = match &locator {
            Some(found) => FileConfig::for_locator(config, &found.device)?,
            None => FileConfig::read(config)?,
        };
        self.tools.check_local_file_operation(&file.device, op.primitive(), op.path_access())?;
        let is_main = self
            .agent_role
            .get()
            .copied()
            .ok_or_else(Failure::authority)?;
        let rule = file
            .permission
            .rules_for(op, args.requested_path(), is_main)
            .max_by_key(|(_, decision)| *decision);
        if let Some((index, Decision::Deny)) = rule {
            return Err(Failure {
                rule_index: Some(index),
                ..Failure::new("rule", "A permission rule denies this operation.")
            });
        }
        let principal = self.principal(config).await?;
        let scope = self.scope(&principal);
        let probe = self.request_id(config, call, "capabilities");
        let device = self.connect_device(&file.device, &scope, &probe).await?;
        let os = device.os();
        // Rule 3: a locator's path is read by the OS the target Device reports.
        // An ordinary path is resolved against the active workspace as before.
        let requested = match &locator {
            Some(found) => {
                paths::resolve_locator(&found.raw_path, os).ok_or_else(Failure::arguments)?
            }
            None => {
                let workspace = os.absolute(&file.workspace).ok_or_else(Failure::config)?;
                os.resolve(&workspace, args.requested_path().unwrap_or("."))
                    .ok_or_else(Failure::arguments)?
            }
        };
        let stat = device
            .stat_for(
                &scope,
                &self.request_id(config, call, "resolve-path"),
                &requested,
                op.path_access(),
            )
            .await
            .map_err(Failure::discovery)?;
        let paths = file.paths();
        let (denies, allows, mode) = if op.writes() {
            (&paths.write.deny[..], &paths.write.allow[..], "write")
        } else {
            (&paths.read.deny[..], &[][..], "read")
        };
        let places = device.directory_places();
        let workspaces = if denies.iter().chain(allows).any(|rule| paths::uses_workspace(rule)) {
            device.verified_workspace_roots(config, file.device.id(), &scope, |index| {
                self.request_id(config, call, &format!("resolve-workspace-{index}"))
            }).await?
        } else {
            Vec::new()
        };
        // Keep the frozen scalar/null evidence format. Only fresh authorization
        // consumes the complete set. The first verified declaration gives the
        // legacy evidence a deterministic directory on the selected Device.
        let workspace_path = workspaces.first();
        // Search hits come back relative to the search start; the model reads
        // them against the active workspace (TL-02). The workspace's real path
        // is only needed when the start is not the workspace itself.
        let base = if let Some(workspace) = (!file.workspace.is_empty()).then_some(file.workspace.as_str())
            .filter(|_| matches!(op, Operation::Glob | Operation::Grep) && stat.path != file.workspace)
        {
            let fact = device
                .stat(
                    &scope,
                    &self.request_id(config, call, "resolve-workspace"),
                    workspace,
                )
                .await
                .map_err(Failure::discovery)?;
            if fact.kind != Some(EntryType::Dir) {
                return Err(Failure::config());
            }
            Some(fact.path)
        } else {
            None
        };
        let forbidden = paths::compile_denials(denies, os, &places, &workspaces)
            .ok_or_else(Failure::config)?;
        if forbidden
            .iter()
            .any(|pattern| pattern.matches(&stat.path, os))
        {
            return Err(Failure::new(
                "path",
                "A path rule denies the resolved Device path.",
            ));
        }
        // The v1 private listing primitive enumerates immediate entries without
        // dereferencing them. Remote scanning requires its explicit declaration.
        let no_follow = match &device {
            FileBinding::Http(remote) => remote.scan_no_follow_symlinks,
            FileBinding::Local(..) => true,
        };
        if op.scans()
            && paths::denies_scan(&stat.path, os, &forbidden, no_follow,
                matches!(op, Operation::Glob | Operation::Grep))
        {
            return Err(Failure::new(
                "path",
                "This directory scan could enter a denied path. Narrow its starting directory.",
            ));
        }
        // The Local `file.read` primitive serves regular files only, and the
        // primitive carries no error detail of its own on that path. The
        // resolution above already learned what the path is, so the model is
        // told that fact by the Device's own error identity, exactly as a
        // remote Device reports it: a missing path is `PATH_NOT_FOUND`, an
        // existing entry that is not a regular file is `NOT_A_FILE`.
        if let (FileBinding::Local(..), Operation::Read) = (&device, op)
            && stat.kind != Some(EntryType::File)
        {
            return Err(Failure::discovery(DeviceError::before_send(match stat.kind {
                None => "PATH_NOT_FOUND",
                Some(EntryType::Dir) => "NOT_A_FILE",
                Some(EntryType::Symlink) => "NOT_A_FILE",
                Some(EntryType::File) => unreachable!("a regular file is readable"),
            })));
        }
        let mut resolved_file = Map::from_iter([
            ("producer".into(), json!("file_tool")),
            ("mode".into(), json!(mode)),
            ("parameter".into(), json!("path")),
            ("device_id".into(), json!(file.device.id())),
            ("resolved_path".into(), json!(stat.path)),
            ("workspace_path".into(), json!(workspace_path)),
        ]);
        // PM-24: the disposition would ask. HK-05: the `approval` timing is asked
        // first — `allow` sends the call down the allow path without an approval,
        // `deny` refuses it, `pass` keeps the judgement as it stands. The judged
        // answer is built first so the release below can take the plan's parts.
        let mut rule = rule;
        let mut in_scope = paths::matches_allowance(allows, os, &places, &workspaces, &stat.path);
        if let Args::Patch(actions) = &args {
            let mut frozen = Vec::new();
            let mut require_scope = !in_scope && !matches!(rule, Some((_, Decision::Allow)));
            for (index, (raw, kind)) in patch::targets(actions).enumerate() {
                let parent_id = || self.request_id(config, call, &format!("patch-parent-{index}"));
                let path = if index == 0 {
                    patch::authorize_target(kind, &requested, &stat, &device, &scope, parent_id).await?;
                    stat.path.clone()
                } else {
                    let target = operation::CopyLocation::select(config, raw)?;
                    if target.file.device.id() != file.device.id() {
                        return Err(Failure::new("path", "Use separate patches for different Devices."));
                    }
                    let decision = file.permission.rules_for(op, Some(raw), is_main).max_by_key(|(_, d)| *d);
                    match decision {
                        Some((idx, Decision::Deny)) => return Err(Failure { rule_index: Some(idx),
                            ..Failure::new("rule", "A permission rule denies a patch target. No files changed.") }),
                        Some((_, Decision::Ask)) => rule = decision,
                        _ => (),
                    }
                    let requested = target.requested_path(os)?;
                    let fact = device.stat_for(&scope, &self.request_id(config, call, &format!("patch-resolve-{index}")),
                        &requested, PathAccess::Write).await.map_err(Failure::discovery)?;
                    if forbidden.iter().any(|pattern| pattern.matches(&fact.path, os)) {
                        return Err(Failure::new("path", "A path rule denies a patch target. No files changed."));
                    }
                    patch::authorize_target(kind, &requested, &fact, &device, &scope, parent_id).await?;
                    require_scope |= !matches!(decision, Some((_, Decision::Allow)))
                        && !paths::matches_allowance(allows, os, &places, &workspaces, &fact.path);
                    fact.path
                };
                if kind == patch::Target::Destination && frozen.last().is_some_and(|from: &String| patch::same_path(from, &path, os)) {
                    return Err(Failure::new("path", "Move source and destination must differ."));
                }
                frozen.push(path);
            }
            if require_scope && !matches!(rule, Some((_, Decision::Ask))) {
                in_scope = false;
                rule = None;
            }
            if frozen.len() > 1 {
                resolved_file.insert("patch_paths".into(), json!(frozen));
            }
        }
        let judged = if let Some((index, Decision::Ask)) = rule {
            Some(("rule", Some(index), approval::prepare(
                config, call, op, &file.permission, &device, resolved_file.clone(), Some(index))))
        } else if op.writes() && !matches!(rule, Some((_, Decision::Allow))) && !in_scope {
            // PM-22: a write outside the declared scopes is "unsure"; PM-24
            // disposes it (attended asks, ai_review reviews, unattended rejects
            // with the disposition reason).
            Some(("hook", None, approval::prepare(
                config, call, op, &file.permission, &device, resolved_file.clone(), None)))
        } else {
            None
        };
        if let Some((source, rule_index, judged)) = judged {
            let plan = (args, principal, device, stat.path, resolved_file, base);
            return self.settle_approval(config, call, judged, |hook| {
                let (args, principal, device, path, resolved_file, base) = plan;
                self.allow_file(config, call, args, principal, device, path, resolved_file,
                    source, rule_index, Some(hook), base)
            }).await;
        }
        let source = if op.writes() {
            if matches!(rule, Some((_, Decision::Allow))) {
                "rule"
            } else {
                "path"
            }
        } else {
            "readonly"
        };
        self.allow_file(
            config, call, args, principal, device, stat.path, resolved_file, source,
            rule.filter(|(_, d)| *d == Decision::Allow).map(|(i, _)| i), None, base,
        )
    }

    /// The allow path of a file tool: record the dispatch plan and state why the
    /// call is allowed. One function serves the judged allow and a hook's `allow`
    /// so both leave the same prepared plan behind (HK-05: a released call runs
    /// exactly like an allowed one and never opens an approval).
    #[allow(clippy::too_many_arguments)]
    fn allow_file(
        &self,
        config: &EffectiveConfig,
        call: &ToolCall,
        args: Args,
        principal: DevicePrincipal,
        device: FileBinding,
        path: String,
        resolved_file: Map<String, Value>,
        source: &'static str,
        rule_index: Option<usize>,
        hook: Option<Map<String, Value>>,
        base: Option<String>,
    ) -> Result<ToolAuthorization, Failure> {
        // The basis names the binding, so it is built before the binding moves
        // into the plan.
        let reference = resolved_file["device_id"].as_str().ok_or_else(Failure::config)?.to_owned();
        let patch_paths = patch::frozen(&args, &resolved_file, device.os()).ok_or_else(Failure::config)?;
        let basis = file_allow_basis(source, rule_index, &device, resolved_file, hook);
        self.remember(
            call,
            Prepared {
                config: config.clone(),
                args,
                principal,
                device,
                device_reference: reference,
                patch_paths,
                path,
                approval_id: None,
                copy: None,
                base,
            },
        )?;
        Ok(ToolAuthorization::Allow { basis })
    }

    /// Select both Devices from the same configuration before contacting either
    /// end. Permissions use the source read and target write locations, while
    /// the rule path matcher uses the effective target argument (PM-02).
    async fn prepare_copy(
        &self,
        config: &EffectiveConfig,
        call: &ToolCall,
    ) -> Result<ToolAuthorization, Failure> {
        let args = Args::parse(Operation::CopyFile, call)?;
        let Args::CopyFile { source_path, target_path } = &args else {
            return Err(Failure::arguments());
        };
        let source_location = CopyLocation::select(config, source_path)?;
        let target_location = CopyLocation::select(config, target_path)?;
        let permission = &target_location.file.permission;
        let is_main = self
            .agent_role
            .get()
            .copied()
            .ok_or_else(Failure::authority)?;
        let rule = permission
            .rules_for(Operation::CopyFile, Some(target_path), is_main)
            .max_by_key(|(_, decision)| *decision);
        if let Some((index, Decision::Deny)) = rule {
            return Err(Failure {
                rule_index: Some(index),
                ..Failure::new("rule", "A permission rule denies this operation.")
            });
        }
        let principal = self.principal(config).await?;
        let scope = self.scope(&principal);
        let source = self.copy_end(config, call, &scope, &source_location, true).await?;
        let target = self.copy_end(config, call, &scope, &target_location, false).await?;
        let source_id = source_location.file.device.id();
        let target_id = target_location.file.device.id();
        let os = target.device.os();
        let target_paths = permission.paths_for(target_id);
        let source_denies = paths::compile_denials(
            &permission.paths_for(source_id).read.deny,
            source.device.os(),
            &source.places,
            &source.workspaces,
        ).ok_or_else(Failure::config)?;
        if source_denies
            .iter()
            .any(|pattern| pattern.matches(&source.path, source.device.os()))
        {
            return Err(Failure::new(
                "path",
                "A path rule denies reading the resolved source path.",
            ));
        }
        let forbidden = paths::compile_denials(&target_paths.write.deny, os, &target.places, &target.workspaces)
            .ok_or_else(Failure::config)?;
        if forbidden
            .iter()
            .any(|pattern| pattern.matches(&target.path, os))
        {
            return Err(Failure::new(
                "path",
                "A path rule denies the resolved Device path.",
            ));
        }
        let resolved_paths = Map::from_iter([
            (
                "source".into(),
                json!({"device_id": source_id, "resolved_path": source.path}),
            ),
            (
                "target".into(),
                json!({"device_id": target_id, "resolved_path": target.path}),
            ),
        ]);
        // PM-24 / HK-05, as for a single-file tool: build the judged answer first,
        // then let the `approval` timing settle it. The release closure owns the plan.
        let in_scope = paths::matches_allowance(
            &target_paths.write.allow, os, &target.places, &target.workspaces, &target.path,
        );
        let judged = if let Some((index, Decision::Ask)) = rule {
            Some(("rule", Some(index), approval::prepare_copy(
                config, call, permission, (source_id, &source.device),
                (target_id, &target.device), resolved_paths.clone(), approval::CopyApproval::Rule(index))))
        } else if !matches!(rule, Some((_, Decision::Allow))) && !in_scope {
            // PM-22/PM-24: the target write is outside the declared scopes —
            // hand it to the disposition table instead of a flat denial.
            Some(("hook", None, approval::prepare_copy(
                config, call, permission, (source_id, &source.device),
                (target_id, &target.device), resolved_paths.clone(), approval::CopyApproval::Path)))
        } else {
            None
        };
        if let Some((basis_source, rule_index, judged)) = judged {
            return self.settle_approval(config, call, judged, |hook| {
                self.allow_copy(config, call, principal, target_id, target, source, args,
                    copy_allow_basis(basis_source, rule_index, resolved_paths, Some(hook)))
            }).await;
        }
        let basis_source = if matches!(rule, Some((_, Decision::Allow))) { "rule" } else { "path" };
        self.allow_copy(config, call, principal, target_id, target, source, args,
            copy_allow_basis(basis_source, rule.filter(|(_, d)| *d == Decision::Allow).map(|(i, _)| i), resolved_paths, None))
    }

    /// Where a running copy reports its share (SV-13): only a dispatch that
    /// carries the Run's identity can reach `live`; an approved dispatch that
    /// resumed without a fence, or a binding with no progress hook, simply
    /// reports nothing.
    fn copy_progress<'a>(&'a self, fence: Option<&'a DispatchFence<'_>>) -> Option<copy::CopyProgress<'a>> {
        if self.tool_progress.is_none() {
            return None;
        }
        let fence = fence?;
        Some(copy::CopyProgress { tools: self, run_id: fence.run_id(), step: fence.step()? })
    }

    /// The allow path of CopyFile: record both fixed ends and state why the copy
    /// is allowed. Shared by the judged allow and a hook's `allow` (HK-05).
    #[allow(clippy::too_many_arguments)]
    fn allow_copy(
        &self,
        config: &EffectiveConfig,
        call: &ToolCall,
        principal: DevicePrincipal,
        target_id: &str,
        target: ResolvedCopyEnd,
        source: ResolvedCopyEnd,
        args: Args,
        basis: Map<String, Value>,
    ) -> Result<ToolAuthorization, Failure> {
        self.remember(
            call,
            Prepared {
                config: config.clone(),
                args,
                principal,
                device: target.device,
                device_reference: target_id.to_owned(),
                patch_paths: Vec::new(),
                path: target.path,
                approval_id: None,
                copy: Some(Box::new(CopyPlan {
                    target_id: target_id.to_owned(),
                    source: source.device,
                    path: source.path,
                })),
                base: None,
            },
        )?;
        Ok(ToolAuthorization::Allow { basis })
    }

    /// Ask the selected Device to resolve the path and supply permission
    /// directories for its side of the copy (DV-16, PM-22).
    async fn copy_end(
        &self,
        config: &EffectiveConfig,
        call: &ToolCall,
        scope: &Scope<'_>,
        location: &CopyLocation,
        source: bool,
    ) -> Result<ResolvedCopyEnd, Failure> {
        let declaration = &location.file.device;
        let (primitive, access) = if source {
            ("file.read", PathAccess::Read)
        } else {
            ("file.write", PathAccess::Write)
        };
        self.tools.check_local_file_operation(declaration, primitive, access)?;
        let stage = if source {
            "copy-source-capabilities"
        } else {
            "copy-target-capabilities"
        };
        let probe = self.request_id(config, call, stage);
        let device = self.connect_device(declaration, scope, &probe).await?;
        let os = device.os();
        let requested = location.requested_path(os)?;
        let stage = if source {
            "copy-source-resolve"
        } else {
            "copy-target-resolve"
        };
        let stat = device
            .stat_for(
                scope,
                &self.request_id(config, call, stage),
                &requested,
                access,
            )
            .await
            .map_err(Failure::discovery)?;
        let paths = location.file.paths();
        let places = device.directory_places();
        let uses_workspace = if source {
            paths.read.deny.iter().any(|rule| paths::uses_workspace(rule))
        } else {
            paths.write.deny.iter().chain(&paths.write.allow)
                .any(|rule| paths::uses_workspace(rule))
        };
        let workspaces = if uses_workspace {
            let stage = if source { "copy-source-workspace" } else { "copy-target-workspace" };
            device.verified_workspace_roots(config, declaration.id(), scope, |index| {
                self.request_id(config, call, &format!("{stage}-{index}"))
            }).await?
        } else {
            Vec::new()
        };
        Ok(ResolvedCopyEnd { device, path: stat.path, places, workspaces })
    }

    fn remember(&self, call: &ToolCall, plan: Prepared) -> Result<(), Failure> {
        let mut prepared = self.prepared.lock().map_err(|_| Failure::config())?;
        match prepared.entry(call.id.clone()) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(plan);
                Ok(())
            }
            std::collections::hash_map::Entry::Occupied(_) => Err(Failure::arguments()),
        }
    }

    async fn execute_file(
        &self,
        config: &EffectiveConfig,
        call: &ToolCall,
        approval: Option<&ApprovedTool<'_>>,
        fence: Option<&DispatchFence<'_>>,
    ) -> ToolCompletion {
        let prepared = self
            .prepared
            .lock()
            .ok()
            .and_then(|mut prepared| prepared.remove(&call.id));
        let Some(Prepared {
            config: committed,
            args,
            principal,
            device,
            device_reference,
            patch_paths,
            path,
            approval_id,
            copy,
            base,
        }) = prepared
        else {
            return result(
                call,
                "The tool has no authorized dispatch plan.",
                ToolStatus::Denied,
            );
        };
        if committed.source_seq != config.source_seq
            || !Arc::ptr_eq(&committed.value, &config.value)
            || approval_id.as_deref() != approval.map(|approval| approval.block_id)
            || Operation::from_name(&call.name)
                .and_then(|op| Args::parse(op, call).ok())
                .as_ref()
                != Some(&args)
        {
            return result(
                call,
                "The authorized Device call does not match this dispatch.",
                ToolStatus::Denied,
            );
        }
        // TL-19/TL-20: a dispatched call's text allowance for this call, from
        // the step's configuration and the call's place in the committed
        // model declaration. A direct call has no Runtime budget and keeps
        // the page-bounded shape it always had.
        let chars = fence
            .and_then(|fence| fence.tool_batch_position())
            .map(|position| anywhere_engine_runtime::run_state::tool_result_char_limit(config, Some(position)));
        // A Local call waits for the private channel before the last product
        // check. Writing tools reserve per primitive: their prior reads take
        // the channel first, so the write slot is only held for the mutation.
        // A spent share reads no bytes: its size probe reserves on its own,
        // so the read slot must not be held across it (the channel is serial).
        let local_slot = match (&device, &args) {
            (
                FileBinding::Local(device, _),
                Args::Read { .. } | Args::List { .. } | Args::Glob { .. } | Args::Grep { .. },
            ) if chars != Some(0) => match device.reserve().await {
                Ok(slot) => Some(slot),
                Err(error) => return failed(call, error.code),
            },
            _ => None,
        };
        let scope = self.scope(&principal);
        let id = self.request_id(config, call, "execute");
        let Some(&is_main) = self.agent_role.get() else {
            return failed(call, "AUTHORIZATION_REVOKED");
        };
        let authority_current = || async {
            match (approval, fence) {
                (Some(approval), _) => {
                    approval::principal(self, approval).as_ref() == Some(&principal)
                        && self.authority.authorize_approved(approval.provenance).await
                }
                (None, Some(fence)) => {
                    self.authority
                        .authorize_run_dispatch(config, fence, is_main)
                        .await
                        .as_ref()
                        == Some(&principal)
                }
                (None, None) => self.principal(config).await.ok().as_ref() == Some(&principal),
            }
        };
        // One direct text Read has no earlier Device request to authorize.
        // The transport checks the actual Run's authority at send time;
        // for a child this still verifies its Run, parent and own lease.
        if let (None, Some(fence), FileBinding::Http(device), Args::Read { range, .. }) =
            (approval, fence, &device, &args)
            && chars != Some(0) && image_type(&path).is_none() && device.is_direct_http()
        {
            return read(call, *range, chars, |params| {
                device.read_direct(&scope, &id, &path, params, fence.deadline(), authority_current)
            }).await;
        }
        if !authority_current().await {
            // The dispatch intent is already durable in a claimed Run.
            if approval.is_some() || fence.is_some() {
                return failed(call, "AUTHORIZATION_REVOKED");
            }
            return result(call, Failure::authority().reason, ToolStatus::Denied);
        }
        if fence.is_some_and(|fence| tokio::time::Instant::now() >= fence.deadline()) {
            return failed(call, "REQUEST_EXPIRED");
        }
        // Reverse frames wait for the Device after this check; the sender
        // must re-verify the Run at the head of its queue.
        let run_gate = (approval.is_some() || fence.is_some()).then(|| {
            let bound = self;
            let config = config;
            let approved = approval;
            let fenced = fence;
            let held = &principal;
            let main = is_main;
            move || -> PortFuture<'_, Result<(), DeviceError>> {
                Box::pin(async move {
                    let current = match (approved, fenced) {
                        (Some(approval), _) => {
                            approval::principal(bound, approval).as_ref() == Some(held)
                                && bound
                                    .authority
                                    .authorize_approved(approval.provenance)
                                    .await
                        }
                        (None, Some(fence)) => {
                            bound
                                .authority
                                .authorize_run_dispatch(config, fence, main)
                                .await
                                .as_ref()
                                == Some(held)
                        }
                        _ => false,
                    };
                    if current {
                        Ok(())
                    } else {
                        Err(DeviceError::before_send("AUTHORIZATION_REVOKED"))
                    }
                })
            }
        });
        let run_gate = run_gate.as_ref().map(|gate| gate as DeviceGate<'_>);
        let mut completion = match (device, args, local_slot) {
            (device, Args::Patch(actions), _) => patch::apply(
                &device, &scope, call, &device_reference, actions, patch_paths,
                |stage| self.request_id(config, call, stage), run_gate,
            ).await,
            (device, Args::Read { .. }, slot) if image_type(&path).is_some() => {
                // TL-13 / TL-19: an image is read whole, whatever byte paging
                // arguments were given. The text read slot (if one was held)
                // is released here: the media write reserves its own.
                drop(slot);
                read_image(self, config, call, &device, &path, &principal, run_gate).await
            }
            (FileBinding::Http(device), Args::Read { range, .. }, _) if chars == Some(0) => {
                // The spent share: no byte is due, so the Device is asked for
                // the file's size over the same authorization instead, and the
                // end is declared from that fresh figure (TL-19).
                let sized = match run_gate {
                    Some(gate) => device
                        .stat_fenced(&scope, &self.request_id(config, call, "read-size"), &path, None, gate)
                        .await,
                    None => device.stat(&scope, &self.request_id(config, call, "read-size"), &path).await,
                };
                match sized {
                    Ok(stat) => finish_empty_read(call, range, stat),
                    Err(error) => failed(call, error.code),
                }
            }
            (FileBinding::Http(device), Args::Read { range, .. }, _) => {
                read(call, range, chars, |params| {
                    device.call_gated(&scope, &id, "file.read", &path, params, run_gate)
                }).await
            }
            (FileBinding::Http(device), Args::List { .. }, _) => {
                list(&device, &scope, &id, call, &path, run_gate).await
            }
            (FileBinding::Http(device), Args::Glob { pattern, .. }, _) => {
                let reply = device
                    .call_gated(
                        &scope,
                        &id,
                        "glob",
                        &path,
                        json!({"pattern":pattern}),
                        run_gate,
                    )
                    .await;
                finish_glob(call, device.os, &path, base.as_deref(), reply)
            }
            (
                FileBinding::Http(device),
                Args::Grep {
                    pattern,
                    include,
                    max_matches,
                    output_mode,
                    ..
                },
                _,
            ) => {
                let reply = device
                    .call_gated(
                        &scope,
                        &id,
                        "search",
                        &path,
                        json!({"pattern":pattern, "include":include, "max_matches":max_matches}),
                        run_gate,
                    )
                    .await;
                finish_search(
                    call,
                    device.os,
                    &path,
                    base.as_deref(),
                    max_matches,
                    output_mode,
                    reply,
                )
            }
            (FileBinding::Http(device), Args::Write { content, .. }, _) => {
                let prior = prior_text_http(
                    &device,
                    &scope,
                    &self.request_id(config, call, "prior-stat"),
                    &self.request_id(config, call, "prior-read"),
                    &path,
                )
                .await;
                let reply = device
                    .call_gated(
                        &scope,
                        &id,
                        "file.write",
                        &path,
                        json!({"data_b64": STANDARD.encode(&content)}),
                        run_gate,
                    )
                    .await;
                finish_write_changed(
                    call,
                    &path,
                    device.device_id(),
                    prior,
                    content,
                    "written",
                    reply,
                ).await
            }
            (
                FileBinding::Http(device),
                Args::Edit {
                    old_text, new_text, ..
                },
                _,
            ) => {
                let original = match read_whole_http(
                    &device,
                    &scope,
                    &self.request_id(config, call, "edit-read"),
                    &path,
                )
                .await
                {
                    Ok(bytes) => bytes,
                    Err(error) => return failed(call, error.code),
                };
                let plan = match plan_edit(call, &original, &old_text, &new_text) {
                    Ok(plan) => plan,
                    Err(completion) => return completion,
                };
                let reply = device
                    .call_gated(
                        &scope,
                        &id,
                        "file.write",
                        &path,
                        json!({"data_b64": STANDARD.encode(&plan.updated)}),
                        run_gate,
                    )
                    .await;
                let prior = Prior::Text(plan.original);
                finish_write_changed(
                    call,
                    &path,
                    device.device_id(),
                    prior,
                    plan.updated,
                    "edited",
                    reply,
                ).await
            }
            (FileBinding::Http(device), Args::CopyFile { .. }, _) => {
                let Some(copy) = copy.as_deref() else {
                    return failed(call, "DEVICE_UNSUPPORTED");
                };
                // Both remote ends of the copy share one rolling admission
                // sample: a copy may outlive the one the binding was opened
                // with (DV-36, DV-31).
                let copy_clock = CopyClock::default();
                let source = match &copy.source {
                    FileBinding::Http(source) => CopyEnd::Http {
                        device: source,
                        scope: &scope,
                        gate: None,
                        clock: &copy_clock,
                    },
                    FileBinding::Local(source, _) => CopyEnd::Local { device: source },
                };
                let target = CopyEnd::Http {
                    device: &device,
                    scope: &scope,
                    gate: run_gate,
                    clock: &copy_clock,
                };
                copy_between(
                    call,
                    &path,
                    &copy.target_id,
                    &source,
                    &copy.path,
                    &target,
                    self.copy_progress(fence),
                    &CopyIds {
                        source_stat: &self.request_id(config, call, "copy-source-stat"),
                        source_read: &self.request_id(config, call, "copy-source-read"),
                        source_verify: &self.request_id(config, call, "copy-source-verify"),
                        prior_stat: &self.request_id(config, call, "prior-stat"),
                        prior_read: &self.request_id(config, call, "prior-read"),
                        write: &id,
                    },
                )
                .await
            }
            (FileBinding::Local(device, _), Args::Read { range, .. }, Some(slot)) => {
                let (target, request_bytes, params) = range.request(chars);
                let reply = device.read_page(slot, &id, &path, params).await;
                finish_read(call, range, target, request_bytes, reply, chars)
            }
            (FileBinding::Local(binding, _), Args::Read { range, .. }, None) if chars == Some(0) => {
                // The spent share on the Local binding: the size probe reserves
                // the channel itself, so this branch holds no slot (TL-19).
                match binding
                    .stat_fenced(
                        &self.request_id(config, call, "read-size"),
                        &path,
                        PathAccess::Read,
                        || async {
                            if fence.is_some_and(|fence| tokio::time::Instant::now() >= fence.deadline()) {
                                return Err(DeviceError::before_send("REQUEST_EXPIRED"));
                            }
                            match run_gate {
                                Some(gate) => gate().await,
                                None => Ok(()),
                            }
                        },
                    )
                    .await
                {
                    Ok(stat) => finish_empty_read(call, range, stat),
                    Err(error) => failed(call, error.code),
                }
            }
            (FileBinding::Local(device, _), Args::List { .. }, Some(slot)) => {
                match device.list(slot, &id, &path).await {
                    Ok((reply, more)) => finish_list(call, device.os(), reply, more),
                    Err(error) => failed(call, error.code),
                }
            }
            (FileBinding::Local(device, _), Args::Glob { pattern, .. }, Some(slot)) => {
                match device.glob(slot, &id, &path, &pattern).await {
                    Ok(reply) => finish_glob(call, device.os(), &path, base.as_deref(), Ok(reply)),
                    Err(error) => failed(call, error.code),
                }
            }
            (
                FileBinding::Local(device, _),
                Args::Grep {
                    pattern,
                    include,
                    max_matches,
                    output_mode,
                    ..
                },
                Some(slot),
            ) => match device
                .search(slot, &id, &path, &pattern, &include, max_matches)
                .await
            {
                Ok(reply) => finish_search(
                    call,
                    device.os(),
                    &path,
                    base.as_deref(),
                    max_matches,
                    output_mode,
                    Ok(reply),
                ),
                Err(error) => failed(call, error.code),
            },
            (FileBinding::Local(device, declared_id), Args::Write { content, .. }, _) => {
                let prior = prior_text_local(
                    &device,
                    &self.request_id(config, call, "prior-stat"),
                    &self.request_id(config, call, "prior-read"),
                    &path,
                )
                .await;
                let slot = match device.reserve().await {
                    Ok(slot) => slot,
                    Err(error) => return failed(call, error.code),
                };
                let reply = device
                    .write(slot, &id, &path, content.as_bytes(), false)
                    .await;
                finish_write_changed(
                    call,
                    &path,
                    &declared_id.as_ref(),
                    prior,
                    content,
                    "written",
                    reply,
                ).await
            }
            (
                FileBinding::Local(device, declared_id),
                Args::Edit {
                    old_text, new_text, ..
                },
                _,
            ) => {
                let original = match device
                    .read_by_axis(
                        &self.request_id(config, call, "edit-read"),
                        &path,
                        0,
                        MAX_FILE_READ_BYTES,
                        PathAccess::Write,
                    )
                    .await
                {
                    Ok(page) => page,
                    Err(error) => return failed(call, error.code),
                };
                let original = match original.into_inline(0, MAX_FILE_READ_BYTES) {
                    Some(page) if page.eof => page.bytes,
                    Some(_) => {
                        return result(
                            call,
                            "The file exceeds the Device read budget and cannot be edited in one write.",
                            ToolStatus::Failed,
                        );
                    }
                    None => return failed(call, "DEVICE_PROTOCOL_VIOLATION"),
                };
                let plan = match plan_edit(call, &original, &old_text, &new_text) {
                    Ok(plan) => plan,
                    Err(completion) => return completion,
                };
                let slot = match device.reserve().await {
                    Ok(slot) => slot,
                    Err(error) => return failed(call, error.code),
                };
                let reply = device
                    .write(slot, &id, &path, plan.updated.as_bytes(), false)
                    .await;
                let prior = Prior::Text(plan.original);
                finish_write_changed(
                    call,
                    &path,
                    &declared_id.as_ref(),
                    prior,
                    plan.updated,
                    "edited",
                    reply,
                ).await
            }
            (FileBinding::Local(device, _), Args::CopyFile { .. }, _) => {
                let Some(copy) = copy.as_deref() else {
                    return failed(call, "DEVICE_UNSUPPORTED");
                };
                let copy_clock = CopyClock::default();
                let source = match &copy.source {
                    FileBinding::Http(source) => CopyEnd::Http {
                        device: source,
                        scope: &scope,
                        gate: None,
                        clock: &copy_clock,
                    },
                    FileBinding::Local(source, _) => CopyEnd::Local { device: source },
                };
                let target = CopyEnd::Local { device: &device };
                copy_between(
                    call,
                    &path,
                    &copy.target_id,
                    &source,
                    &copy.path,
                    &target,
                    self.copy_progress(fence),
                    &CopyIds {
                        source_stat: &self.request_id(config, call, "copy-source-stat"),
                        source_read: &self.request_id(config, call, "copy-source-read"),
                        source_verify: &self.request_id(config, call, "copy-source-verify"),
                        prior_stat: &self.request_id(config, call, "prior-stat"),
                        prior_read: &self.request_id(config, call, "prior-read"),
                        write: &id,
                    },
                )
                .await
            }
            (FileBinding::Local(..), _, _) => failed(call, "DEVICE_UNSUPPORTED"),
        };
        if let ToolCompletion::WithFileChange { file_change, .. } = &mut completion
            && let Some(uri) = file_change.get("path").and_then(Value::as_str)
                .and_then(|path| anywhere_engine_store::resource_locator::device_file_uri(&device_reference, path))
        {
            file_change.insert("uri".into(), json!(uri));
        }
        completion
    }
}

impl RunTools for BoundDeviceTools<'_> {
    fn workspace_device_info<'a>(
        &'a self,
        config: &'a EffectiveConfig,
    ) -> PortFuture<'a, BTreeMap<String, WorkspaceDeviceInfo>> {
        Box::pin(async move {
            let declared: BTreeSet<&str> = config.value.get("workspaces")
                .and_then(|workspaces| workspaces["list"].as_array())
                .into_iter().flatten()
                .filter_map(|workspace| workspace["device"].as_str())
                .collect();
            if declared.is_empty() {
                return BTreeMap::new();
            }
            // Split the declared Devices once: a Local one reports from this
            // Engine's own Runtime, a remote one only from an authenticated
            // observation. An undeclared Device contributes nothing.
            let mut local: Vec<(&str, String)> = Vec::new();
            let mut remote: Vec<(&str, DeviceConfig)> = Vec::new();
            for id in &declared {
                match DeviceConfig::find(config, id) {
                    Ok(DeviceConfig::Local { root, .. }) => local.push((id, root)),
                    Ok(declaration) => remote.push((id, declaration)),
                    Err(_) => {}
                }
            }
            // Refusal test, cache only, no credential: a remote Device without
            // any observation of this product on its route can teach the
            // reminder nothing. With no Local Device either there is nothing
            // to read the authority for. A hit is not evidence of authority.
            let remote_known = remote.iter().any(|(_, declaration)| {
                self.tools.http.has_workspace_observation(self.product_id, declaration)
            });
            if local.is_empty() && !remote_known {
                return BTreeMap::new();
            }
            // The authority is read on every call. It is never cached across
            // calls: the observation cache cannot learn of a revocation, so a
            // principal borrowed from an earlier call could publish the
            // previous generation's facts for as long as the entry lives.
            let Ok(principal) = self.principal(config).await else { return BTreeMap::new(); };
            // Remote facts are read under the exact authority key (product,
            // auth version, key version, credential), so only the generation
            // the authority just verified can be returned.
            let mut facts = self.local_workspace_facts(config, &principal, &local);
            for (id, declaration) in &remote {
                if let Some(info) = self.tools.http.workspace_observation(
                    declaration, &principal, self.secrets, self.tools.reverse.as_deref(),
                ).await {
                    facts.insert((*id).to_owned(), info);
                }
            }
            facts
        })
    }
    /// The same facts with nothing to await, under the source the Runtime's
    /// merged boundary read just answered for this exact configuration.
    /// A Local Device reports from the Runtime's own memory and an HTTP Device
    /// from the observation cache. A routed (WS) Device needs a live route
    /// check and any Device that is not this product's own source answers
    /// `None`: the Runtime then takes the asynchronous read above, which
    /// reads the authority itself and is never offered the merged source.
    fn workspace_device_info_sync(
        &self,
        config: &EffectiveConfig,
        source: &anywhere_engine_store::store::ConfigProvenance,
    ) -> Option<BTreeMap<String, WorkspaceDeviceInfo>> {
        let principal = DevicePrincipal::from(source.clone());
        if principal.product_id != self.product_id || !http::identifier(&principal.product_id) {
            return None;
        }
        let declared: BTreeSet<&str> = config.value.get("workspaces")
            .and_then(|workspaces| workspaces["list"].as_array())
            .into_iter().flatten()
            .filter_map(|workspace| workspace["device"].as_str())
            .collect();
        let mut local: Vec<(&str, String)> = Vec::new();
        let mut remote: Vec<(&str, DeviceConfig)> = Vec::new();
        for id in &declared {
            match DeviceConfig::find(config, id) {
                Ok(DeviceConfig::Local { root, .. }) => local.push((id, root)),
                Ok(declaration @ DeviceConfig::Http(_)) => remote.push((id, declaration)),
                // Any other Device, or one this configuration cannot resolve,
                // is not answered here.
                _ => return None,
            }
        }
        let mut facts = self.local_workspace_facts(config, &principal, &local);
        for (id, declaration) in &remote {
            match self.tools.http.workspace_observation_sync(declaration, &principal, self.secrets) {
                Some(Some(info)) => {
                    facts.insert((*id).to_owned(), info);
                }
                // A definite "no fact" from the cache contributes nothing.
                Some(None) => {}
                None => return None,
            }
        }
        Some(facts)
    }
    fn orders_tool_batch(&self, call: &ToolCall) -> bool {
        workspace::WorkspaceTool::from_name(&call.name).is_some()
    }

    fn tool_calls_conflict(&self, earlier: &ToolCall, later: &ToolCall) -> bool {
        let catalogue = self.mcp_sources.lock().expect("MCP Run catalogue");
        http_mcp::state_conflict(&catalogue, &earlier.name, &later.name)
    }

    fn discover_sources<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        prior: &'a anywhere_engine_store::store::ToolCatalogue,
        preparation: &'a ToolPreparation<'a>,
        step: u64,
    ) -> PortFuture<'a, Vec<anywhere_engine_store::store::ToolSourceResolution>> {
        Box::pin(http_mcp::discover(self, config, prior, preparation, step))
    }

    fn tool_sources_settled(&self, config: &EffectiveConfig, prior: &anywhere_engine_store::store::ToolCatalogue) -> bool {
        http_mcp::sources_settled(self, config, prior)
    }

    fn install_sources(&self, sources: Arc<anywhere_engine_store::store::ToolCatalogue>) {
        *self.mcp_sources.lock().expect("MCP Run catalogue") = sources;
    }

    fn mcp_execution(&self, call: &ToolCall) -> Option<Map<String, Value>> {
        self.mcp_prepared.lock().expect("fixed MCP preparations")
            .get(&call.id).map(|prepared| prepared.execution.clone())
    }

    fn bash_execution(&self, call: &ToolCall) -> Option<anywhere_engine_store::store::BashExecution> {
        if call.name != bash::NAME {
            return None;
        }
        self.bash_prepared.lock().expect("Bash preparations")
            .get(&call.id).map(bash::Prepared::execution)
    }

    fn uses_dispatch_context(&self, call: &ToolCall) -> bool {
        self.is_main() && crate::subagent_tools::uses_dispatch_context(call)
    }

    fn prepare_for_run<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        context: Option<&'a [Message]>,
        preparation: &'a ToolPreparation<'a>,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        if call.name == crate::subagent_tools::resume::NAME {
            return Box::pin(async move {
                use crate::subagent_tools::resume;
                let args = match resume::Arguments::parse(config, call, self.is_main()) {
                    Ok(args) => args,
                    Err(rejected) => return Ok(rejected),
                };
                if let Some(denied) = crate::subagent_tools::permission::explicit_main_denial(config, resume::NAME) {
                    return Ok(denied);
                }
                let Some(fence) = preparation.begin() else {
                    return Ok(resume::snapshot_error(anywhere_engine_store::store::StoreError::Forbidden));
                };
                let child = match self.authority.child_resume_snapshot(config, fence.lease(), args.child).await {
                    Ok(child) => child,
                    Err(error) => return Ok(resume::snapshot_error(error)),
                };
                let (judged, delivery) = resume::judged(config, call, &args, child);
                // With no rule tightening it, the read-only basis allows the send
                // outright and the delivery is attached here.
                let settled = match (judged, delivery) {
                    (ToolAuthorization::Allow { basis }, Some((action, result))) => {
                        ToolAuthorization::Delivery { action, result, basis }
                    }
                    (judged, delivery) => {
                        // PM-24: the disposition would ask. HK-05: the `approval`
                        // timing is asked first — `allow` sends the follow-up
                        // without an approval, `deny` refuses it, `pass` asks.
                        return Ok(self.settle_tool_approval(config, call, judged, |hook| {
                            match delivery {
                                Some(delivery) => resume::released(
                                    Map::from_iter([("decision".into(), json!("allowed")), ("source".into(), json!("readonly"))]),
                                    delivery, hook),
                                None => ToolAuthorization::Deny {
                                    basis: hook, reason: "The follow-up could not be prepared.".into(),
                                },
                            }
                        }).await);
                    }
                };
                Ok(settled)
            });
        }
        if call.name.contains('.') {
            return Box::pin(async move {
                if let Some(authorization) = http_mcp::prepare(self, config, call, Some(preparation)).await {
                    return Ok(authorization);
                }
                Ok(self.prepare_file(config, call).await.unwrap_or_else(Failure::denied))
            });
        }
        match context {
            Some(context) => self.prepare_with_context(config, call, context),
            None => self.prepare(config, call),
        }
    }

    fn prepare_with_context<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        context: &'a [Message],
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        if call.name == crate::subagent_tools::NAME {
            return Box::pin(async move {
                crate::subagent_tools::prepare(config, call, context, self.session_id, self.is_main(), None)
            });
        }
        self.prepare(config, call)
    }

    fn prepare<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        if let Some(tool) = workspace::WorkspaceTool::from_name(&call.name) {
            return Box::pin(async move { Ok(tool.prepare(self, config, call, self.is_main()).await) });
        }
        if call.name == crate::subagent_tools::NAME {
            return self.prepare_with_context(config, call, &[]);
        }
        if call.name == send_parent::NAME {
            return Box::pin(async move {
                let report = match send_parent::Arguments::parse(config, call, self.agent_role.get() == Some(&false)) {
                    Ok(report) => report,
                    Err(rejection) => return Ok(rejection),
                };
                let judged = send_parent::judge(config, &report);
                Ok(match judged {
                    ToolAuthorization::Allow { basis } => report.authorize(call, basis),
                    judged => self.settle_tool_approval(config, call, judged, |hook| {
                        let mut basis = Map::from_iter([
                            ("decision".into(), json!("allowed")),
                            ("source".into(), json!("readonly")),
                        ]);
                        for (key, value) in hook {
                            basis.entry(key).or_insert(value);
                        }
                        report.authorize(call, basis)
                    }).await,
                })
            });
        }
        if call.name == bash::NAME {
            return Box::pin(bash::prepare(self, config, call));
        }
        if call.name == skill::NAME {
            return Box::pin(async move { Ok(skill::prepare(self, config, call).await) });
        }
        if call.name == status::NAME {
            return Box::pin(async move {
                let request = match status::request(config, call, self.session_id, self.agent_id, self.is_main()) {
                    Ok(request) => request,
                    Err(rejected) => return Ok(rejected),
                };
                if let Some(denied) = crate::subagent_tools::permission::explicit_main_denial(config, status::NAME) {
                    return Ok(denied);
                }
                let read = self.authority.subagent_status(config, &request.child, StatusAccess::Check).await;
                let judged = status::preflight(read, config, call);
                // PM-24: the disposition would ask. HK-05: the `approval` timing
                // is asked first — `allow` answers the read without an approval.
                Ok(self.settle_tool_approval(config, call, judged, |hook| status::released(hook)).await)
            });
        }
        if call.name == crate::subagent_tools::stop::NAME {
            return Box::pin(async move {
                use crate::subagent_tools::stop;
                let args = match stop::Arguments::parse(config, call, self.is_main()) {
                    Ok(args) => args,
                    Err(rejected) => return Ok(rejected),
                };
                if let Some(denied) = crate::subagent_tools::permission::explicit_main_denial(config, stop::NAME) {
                    return Ok(denied);
                }
                let target = self.authority.subagent_status(config, args.child(), StatusAccess::Check).await;
                let (judged, delivery) = stop::judged(config, call, &args, target);
                // With no rule tightening it, the read-only basis allows the
                // stop outright and the delivery is attached here.
                let settled = match (judged, delivery) {
                    (ToolAuthorization::Allow { basis }, Some((action, result))) => {
                        ToolAuthorization::Delivery { action, result, basis }
                    }
                    (judged, delivery) => {
                        // PM-24: the disposition would ask. HK-05: the `approval`
                        // timing is asked first — `allow` stops the child
                        // without an approval, `deny` refuses it, `pass` asks.
                        return Ok(self.settle_tool_approval(config, call, judged, |hook| {
                            match delivery {
                                Some(delivery) => stop::released(
                                    Map::from_iter([("decision".into(), json!("allowed")), ("source".into(), json!("readonly"))]),
                                    delivery, hook),
                                None => ToolAuthorization::Deny {
                                    basis: hook, reason: "The stop could not be prepared.".into(),
                                },
                            }
                        }).await);
                    }
                };
                Ok(settled)
            });
        }
        if call.name == crate::subagent_tools::list::NAME {
            return Box::pin(async move {
                use crate::subagent_tools::list;
                if let Err(rejected) = list::prepare(config, call, self.session_id, self.agent_id, self.is_main()) {
                    return Ok(rejected);
                }
                if self.authority.authorize(config).await.is_none() {
                    return Ok(list::denied_authority());
                }
                Ok(list::permission(config))
            });
        }
        Box::pin(async move {
            if call.name == wait_mailbox::NAME {
                return Ok(wait_mailbox::prepare(config, call));
            }
            if let Some(authorization) = http_mcp::prepare(self, config, call, None).await {
                return Ok(authorization);
            }
            Ok(self.prepare_file(config, call).await.unwrap_or_else(Failure::denied))
        })
    }

    fn execute<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        if call.name == bash::NAME {
            return Box::pin(bash::execute(self, config, call, None));
        }
        if call.name == wait_mailbox::NAME {
            return Box::pin(async move { wait_mailbox::execute(config, call) });
        }
        if call.name == crate::subagent_tools::list::NAME {
            return Box::pin(async move {
                crate::subagent_tools::list::failed(call, anywhere_engine_store::store::StoreError::Forbidden)
            });
        }
        Box::pin(self.execute_file(config, call, None, None))
    }

    fn execute_fenced<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        fence: &'a anywhere_engine_runtime::execution::DispatchFence<'a>,
    ) -> PortFuture<'a, ToolCompletion> {
        if let Some(tool) = workspace::WorkspaceTool::from_name(&call.name) {
            return Box::pin(tool.execute(self, config, call, fence, None));
        }
        if call.name == bash::NAME {
            return Box::pin(bash::execute(self, config, call, Some(fence)));
        }
        if call.name == status::NAME {
            return Box::pin(self.execute_status(config, call, fence));
        }
        if call.name == crate::subagent_tools::list::NAME {
            return Box::pin(async move {
                use crate::subagent_tools::list;
                use anywhere_engine_store::store::StoreError;
                if !self.is_main() {
                    return list::failed(call, StoreError::Forbidden);
                }
                let Ok(window) = list::window(call, self.session_id, self.agent_id) else {
                    return list::failed(call, StoreError::InvalidIdentity);
                };
                match self.authority.subagent_directory(config, fence.lease(), window).await {
                    Ok(page) => list::finish(
                        config, call, self.session_id, self.agent_id, page, fence.tool_batch_position(),
                        |value| self.secrets.open(value),
                    ),
                    Err(error) => list::failed(call, error),
                }
            });
        }
        if Operation::from_name(&call.name).is_some() {
            return Box::pin(self.execute_file(config, call, None, Some(fence)));
        }
        self.execute(config, call)
    }

    fn execute_fenced_with_tool_state<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        fence: &'a anywhere_engine_runtime::execution::DispatchFence<'a>,
        tool_state: &'a anywhere_engine_store::store::ToolState,
    ) -> PortFuture<'a, ToolCompletion> {
        // CF-29: every tool's returned text passes the declared-secret redactor on its way
        // out, so a secret echoed by a command or read back from a file never reaches the
        // model, the user, or a durable projection. The redactor is the Run-cached one for
        // this dispatch's effective configuration (no re-opening per call).
        let inner: PortFuture<'a, ToolCompletion> = if call.name == skill::NAME {
            Box::pin(skill::execute(self, config, call, fence, tool_state, None))
        } else if http_mcp::enabled(self, config, call) {
            Box::pin(http_mcp::execute(self, config, call, fence, tool_state, None))
        } else {
            self.execute_fenced(config, call, fence)
        };
        Box::pin(async move { self.redact_completion(config, inner.await) })
    }

    fn revalidate_approved_for_run<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        approval: &'a ApprovedTool<'a>,
        preparation: &'a ToolPreparation<'a>,
    ) -> PortFuture<'a, Result<ApprovedToolAuthorization, PortError>> {
        if call.name == send_parent::NAME {
            return Box::pin(async move {
                let confirmed_child = self.agent_role.get() == Some(&false);
                let report = match send_parent::Arguments::parse(config, call, confirmed_child) {
                    Ok(report) => report,
                    Err(rejection) => {
                        return Ok(crate::subagent_tools::resume::approved_rejection(rejection));
                    }
                };
                if report.approved_action() != *approval.action
                    || preparation.begin().is_none()
                    || !self.authority.authorize_approved(approval.provenance).await
                {
                    return Ok(send_parent::deny_approved());
                }
                let (action, result) = report.delivery(call);
                Ok(ApprovedToolAuthorization::Delivery { action, result })
            });
        }
        if call.name == crate::subagent_tools::resume::NAME {
            return Box::pin(async move {
                use crate::subagent_tools::resume;
                use anywhere_engine_store::store::StoreError;
                let args = match resume::Arguments::parse(config, call, self.is_main()) {
                    Ok(args) => args,
                    Err(rejected) => return Ok(resume::approved_rejection(rejected)),
                };
                let forbidden = || resume::approved_rejection(resume::snapshot_error(StoreError::Forbidden));
                if !args.matches_approval(approval.action) {
                    return Ok(forbidden());
                }
                let Some(fence) = preparation.begin() else {
                    return Ok(forbidden());
                };
                let child = match self.authority.child_resume_snapshot(config, fence.lease(), args.child).await {
                    Ok(child) => child,
                    Err(error) => return Ok(resume::approved_rejection(resume::snapshot_error(error))),
                };
                Ok(match resume::approved_delivery(config, call, &args, child) {
                    Ok((action, result)) => ApprovedToolAuthorization::Delivery { action, result },
                    Err(rejected) => resume::approved_rejection(rejected),
                })
            });
        }
        if call.name == crate::subagent_tools::stop::NAME {
            return Box::pin(async move {
                use crate::subagent_tools::stop;
                let args = match stop::Arguments::parse(config, call, self.is_main()) {
                    Ok(args) => args,
                    Err(rejected) => return Ok(stop::approved_rejection(rejected)),
                };
                if !args.matches_approval(approval.action)
                    || preparation.begin().is_none()
                    || !self.authority.authorize_approved(approval.provenance).await
                    || !matches!(
                        self.authority.subagent_status(config, args.child(), StatusAccess::Check).await,
                        Ok(StatusRead::Checked),
                    )
                {
                    return Ok(stop::deny_approved());
                }
                let (action, result) = stop::approved_delivery(call, &args);
                Ok(ApprovedToolAuthorization::Delivery { action, result })
            });
        }
        if call.name.contains('.') {
            return Box::pin(async move {
                if let Some(authorized) = http_mcp::revalidate(self, config, call, approval, Some(preparation)).await {
                    return Ok(authorized);
                }
                Ok(approval::revalidate(self, config, call, approval).await)
            });
        }
        self.revalidate_approved(config, call, approval)
    }

    fn revalidate_approved<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        approval: &'a ApprovedTool<'a>,
    ) -> PortFuture<'a, Result<ApprovedToolAuthorization, PortError>> {
        if let Some(tool) = workspace::WorkspaceTool::from_name(&call.name) {
            return Box::pin(async move { Ok(tool.revalidate(self, config, call, approval).await) });
        }
        if call.name == bash::NAME {
            return Box::pin(async move { Ok(bash::revalidate(self, config, call, approval).await) });
        }
        if call.name == skill::NAME {
            return Box::pin(async move { Ok(skill::approval::revalidate(self, config, call, approval).await) });
        }
        if call.name == status::NAME {
            return Box::pin(async move {
                if let Ok(request) = status::request(config, call, self.session_id, self.agent_id, self.is_main())
                    && status::approved(call, approval.action)
                    && matches!(self.authority.subagent_status(config, &request.child, StatusAccess::Check).await, Ok(StatusRead::Checked))
                {
                    return Ok(ApprovedToolAuthorization::Allow);
                }
                Ok(status::deny_approved())
            });
        }
        Box::pin(async move {
            if let Some(authorized) = http_mcp::revalidate(self, config, call, approval, None).await {
                return Ok(authorized);
            }
            Ok(approval::revalidate(self, config, call, approval).await)
        })
    }

    fn execute_approved_fenced_with_tool_state<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        approval: &'a ApprovedTool<'a>,
        fence: &'a anywhere_engine_runtime::execution::DispatchFence<'a>,
        tool_state: &'a anywhere_engine_store::store::ToolState,
    ) -> PortFuture<'a, ToolCompletion> {
        // CF-29: the approved path returns text through the same declared-secret redactor.
        let inner: PortFuture<'a, ToolCompletion> = if let Some(tool) = workspace::WorkspaceTool::from_name(&call.name) {
            Box::pin(tool.execute(self, config, call, fence, Some(approval)))
        } else if call.name == bash::NAME {
            Box::pin(bash::execute_approved(self, config, call, fence, approval))
        } else if call.name == skill::NAME {
            Box::pin(skill::execute(self, config, call, fence, tool_state, Some(approval)))
        } else if call.name == status::NAME {
            Box::pin(self.execute_status(config, call, fence))
        } else if http_mcp::enabled(self, config, call) {
            Box::pin(http_mcp::execute(self, config, call, fence, tool_state, Some(approval)))
        } else {
            self.execute_approved_with_tool_state(config, call, approval, tool_state)
        };
        Box::pin(async move { self.redact_completion(config, inner.await) })
    }

    fn execute_approved<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        approval: &'a ApprovedTool<'a>,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(self.execute_file(config, call, Some(approval), None))
    }

    fn submit_ai_review(&self, target: anywhere_engine_store::store::ai_review::AiReviewTarget) {
        if let Some(reviewer) = self.ai_reviewer {
            reviewer.submit(target);
        }
    }

    /// R-04: the Runtime hands over a contained fault instead of dropping it or writing to
    /// stderr — a failed stop check (K-13) or a veto whose notice could not be written under
    /// `on_failure: pass` (HK-14). The production assembly records it on the node's
    /// in-process diagnostic counters, the same channel the synchronous-hook failures use
    /// (HK-06); a fixture that assembled no hook client keeps the engine's silence. One lock
    /// and no I/O, so it is safe on the Run's own path.
    fn report_diagnostic(&self, diagnostic: Diagnostic) {
        if let Some(diagnostics) = self.run_diagnostics {
            // DC-01: the reason is the typed class the engine filled where it raised the
            // fault; `detail` is the engine's own text and is not read here.
            diagnostics.report(
                match diagnostic.kind {
                    DiagnosticKind::StopGateFault => crate::pre_compact::RunDiagnosticKind::StopGateFault,
                    DiagnosticKind::StopNoticeWriteFailed => {
                        crate::pre_compact::RunDiagnosticKind::StopNoticeWriteFailed
                    }
                },
                diagnostic.reason,
            );
        }
    }

    fn step_boundary_enabled(&self) -> bool {
        self.pre_compact.is_some()
    }

    /// HK-03 / HK-05: only a binding with a decision chain can consult the
    /// committed hook state, so the Runtime builds it only for one.
    fn decision_hooks_enabled(&self) -> bool {
        self.decision_hooks.is_some()
    }

    /// HK-03: ask the `pre_tool` timing before this call is judged. A binding
    /// without a decision chain answers `None`, so the call is judged unchanged.
    fn pre_tool<'a>(
        &'a self,
        request: anywhere_engine_runtime::execution::PreToolRequest<'a>,
    ) -> anywhere_engine_runtime::execution::PreToolFuture<'a> {
        decision_hooks::pre_tool_port(self, request)
    }

    fn step_boundary<'a>(
        &'a self, request: StepBoundaryRequest<'a>,
    ) -> PortFuture<'a, Result<StepBoundaryOutcome, PortError>> {
        match self.pre_compact {
            Some(hook) => hook.step_boundary(request),
            None => Box::pin(async { Ok(Ok(Vec::new())) }),
        }
    }

    fn prepare_for_run_with_hooks<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        context: Option<&'a [Message]>,
        preparation: &'a ToolPreparation<'a>,
        hook_states: &'a anywhere_engine_runtime::execution::HookStates,
    ) -> PortFuture<'a, Result<(ToolAuthorization, Vec<anywhere_engine_runtime::execution::HookApplied>), PortError>> {
        Box::pin(decision_hooks::prepare_for_run_with_hooks(self, config, call, context, preparation, hook_states))
    }

    fn step_boundary_with_state<'a>(
        &'a self, request: StepBoundaryRequest<'a>,
    ) -> PortFuture<'a, Result<anywhere_engine_runtime::execution::BoundaryOutcome, PortError>> {
        match self.pre_compact {
            Some(hook) => hook.step_boundary_with_state(request),
            None => Box::pin(async { Ok(Ok(Default::default())) }),
        }
    }

    fn stop_gate<'a>(
        &'a self, request: StopGateRequest<'a>,
    ) -> StopGatePort<'a> {
        match self.pre_compact {
            Some(hook) => hook.stop_gate(request)
                .unwrap_or_else(|| Box::pin(async { Ok(Ok(StopGateReply::Pass)) })),
            None => Box::pin(async { Ok(Ok(StopGateReply::Pass)) }),
        }
    }

    fn pre_compact<'a>(
        &'a self,
        request: PreCompactRequest<'a>,
    ) -> Option<PortFuture<'a, Result<PreCompactOutcome, PortError>>> {
        let consultation = self.pre_compact?.consult(request);
        #[cfg(feature = "database-contract-tests")]
        if consultation.is_some() {
            crate::bench_trace::device::incomplete();
        }
        consultation
    }

    fn archive_compaction<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        archive_key: &'a str,
        markdown: &'a [u8],
    ) -> PortFuture<'a, Result<CompactionArchive, &'static str>> {
        Box::pin(self.publish_archive(config, archive_key, markdown))
    }

    /// TL-19: keep the full text of an oversized tool result. The Runtime has
    /// already decided the text is over its allowance; this only publishes it
    /// through the current space's Device and says where it was kept. The
    /// original dispatch deadline and the Run credential bound every check
    /// the publication path makes, so a write that outlives the execution
    /// right is refused rather than confirmed.
    fn publish_tool_text<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        call: &'a ToolCall,
        text: &'a str,
        fence: &'a DispatchFence<'a>,
    ) -> PortFuture<'a, Result<ToolTextReference, ToolTextPublicationError>> {
        // CF-29: the offloaded full text is persisted to the Device and can be read back,
        // so it passes the same declared-secret redactor as the preview. The Runtime's
        // preview and the size it reports are computed from this same redacted text.
        let redactor = self.output_redactor(config);
        let text = if redactor.is_empty() { text.to_owned() } else { redactor.text(text) };
        Box::pin(async move {
            self.publish_tool_result_text(
                config,
                self.session_id,
                self.agent_id,
                fence.run_id(),
                call.id.as_str(),
                &text,
                // The execution right: the original dispatch deadline has not
                // passed and the Run credential still identifies this principal.
                // The publication path separately rechecks that the current
                // product identity is still the one it resolved on entry.
                || Box::pin(async {
                    tokio::time::Instant::now() < fence.deadline()
                        && self.authority
                            .authorize_run_dispatch(config, fence, self.is_main())
                            .await
                            .is_some()
                }),
            ).await
        })
    }
}

fn result(call: &ToolCall, content: impl Into<String>, status: ToolStatus) -> ToolCompletion {
    ToolCompletion::Result(ToolMessage::new(call, content, status))
}

fn failed(call: &ToolCall, code: &'static str) -> ToolCompletion {
    failed_with_detail(call, code, None)
}

fn failed_with_detail(call: &ToolCall, code: &'static str, detail: Option<&str>) -> ToolCompletion {
    let content = match detail {
        Some(reason) => format!("The Device did not start the command ({code}). {reason}"),
        None => format!("The Device operation failed ({code})."),
    };
    let mut message = ToolMessage::new(call, content, ToolStatus::Failed);
    message
        .metadata
        .insert("code".into(), Arg::String(code.into()));
    ToolCompletion::Result(message)
}
