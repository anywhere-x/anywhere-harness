//! Trusted producers of inbox input (D-02, IB-02..04, SA-08, BP-03/08).

pub(crate) mod group;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use super::{MessageAdmission, ReceiptVersions, StoreError, WakeTarget, valid_identifier};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InternalInboxKind {
    UserMessage,
    SubagentMessage,
    SubagentResult,
    BackgroundProcess,
    SystemNotice,
}

impl InternalInboxKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UserMessage => "user_message",
            Self::SubagentMessage => "subagent_message",
            Self::SubagentResult => "subagent_result",
            Self::BackgroundProcess => "background_process",
            Self::SystemNotice => "system_notice",
        }
    }

    pub fn from_stored(kind: &str) -> Result<Self, StoreError> {
        match kind {
            "user_message" => Ok(Self::UserMessage),
            "subagent_message" => Ok(Self::SubagentMessage),
            "subagent_result" => Ok(Self::SubagentResult),
            "background_process" => Ok(Self::BackgroundProcess),
            "system_notice" => Ok(Self::SystemNotice),
            _ => Err(StoreError::InconsistentState),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BackgroundProcessOutcome {
    Completed,
    Failed,
    Stopped,
    Lost,
}

impl BackgroundProcessOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Stopped => "stopped",
            Self::Lost => "lost",
        }
    }
}

/// Optional measurements made by the device. Never use settlement or inbox time here.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct BackgroundProcessTiming {
    pub started_at: Option<f64>,
    pub finished_at: Option<f64>,
    pub duration_ms: Option<f64>,
}

#[derive(Clone, Copy, Debug)]
pub struct RuntimeEndedNotice<'a> {
    pub stable_device_id: &'a str,
    pub runtime_instance_id: &'a str,
}

/// A notice from the verified registration row (BP-03). The producer owns the
/// same transaction as the registration lookup, inbox effect and deletion.
#[derive(Clone, Copy, Debug)]
pub struct BackgroundProcessNotice<'a> {
    pub process_id: &'a str,
    pub device_id: &'a str,
    pub call_id: &'a str,
    pub outcome: BackgroundProcessOutcome,
    pub title: &'a str,
    pub body: &'a str,
    pub wake: bool,
    pub timing: BackgroundProcessTiming,
    pub runtime_ended: Option<RuntimeEndedNotice<'a>>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(untagged)]
pub enum InboxOrigin {
    Agent(AgentInboxOrigin),
    BackgroundProcess(BackgroundProcessOrigin),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AgentInboxOrigin {
    pub agent_id: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum BackgroundReason {
    RuntimeEnded,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BackgroundProcessOrigin {
    pub process_id: String,
    pub device_id: String,
    pub call_id: String,
    pub outcome: BackgroundProcessOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<BackgroundReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stable_device_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    runtime_instance_id: Option<String>,
}

impl InboxOrigin {
    pub fn agent_id(&self) -> Option<&str> {
        match self {
            Self::Agent(agent) => Some(&agent.agent_id),
            Self::BackgroundProcess(_) => None,
        }
    }

    pub fn is_runtime_ended(&self) -> bool {
        matches!(self, Self::BackgroundProcess(origin) if origin.reason.is_some())
    }

    /// An absent origin is allowed for old or manual rows. Declared fields are
    /// checked against the producer's message category, independently of its ids.
    pub(crate) fn decode(
        kind: InternalInboxKind,
        wake: bool,
        raw: &str,
    ) -> Result<Self, StoreError> {
        let value: Value = serde_json::from_str(raw).map_err(|_| StoreError::InconsistentState)?;
        let fields = value.as_object().ok_or(StoreError::InconsistentState)?;
        // An explicit null timing means unknown. Lifecycle fields, if present,
        // must be complete declarations (including an actual reason, not null).
        if ["reason", "stable_device_id", "runtime_instance_id"]
            .iter()
            .any(|key| fields.get(*key).is_some_and(Value::is_null))
        {
            return Err(StoreError::InconsistentState);
        }
        let origin: Self =
            serde_json::from_value(value).map_err(|_| StoreError::InconsistentState)?;
        origin
            .validate(kind, wake)
            .map_err(|_| StoreError::InconsistentState)?;
        Ok(origin)
    }

    fn validate(&self, kind: InternalInboxKind, wake: bool) -> Result<(), StoreError> {
        use InternalInboxKind as Kind;
        match (kind, self) {
            (
                Kind::UserMessage | Kind::SubagentMessage | Kind::SubagentResult,
                Self::Agent(origin),
            ) if valid_identifier(&origin.agent_id) => Ok(()),
            (Kind::BackgroundProcess, Self::BackgroundProcess(origin)) => origin.validate(wake),
            _ => Err(StoreError::RequestConflict),
        }
    }
}

impl BackgroundProcessOrigin {
    fn validate(&self, wake: bool) -> Result<(), StoreError> {
        if !valid_identifier(&self.process_id)
            || !valid_identifier(&self.call_id)
            || self.device_id.bytes().any(|byte| byte.is_ascii_control())
            || [self.started_at, self.finished_at, self.duration_ms]
                .into_iter()
                .flatten()
                .any(|number| !number.is_finite() || number < 0.0)
            || (self.finished_at.is_some() || self.duration_ms.is_some())
                && (self.started_at.is_none()
                    || self.finished_at.is_none()
                    || self.duration_ms.is_none())
        {
            return Err(StoreError::RequestConflict);
        }
        match (
            self.reason,
            &self.stable_device_id,
            &self.runtime_instance_id,
        ) {
            (None, None, None) => Ok(()),
            (Some(BackgroundReason::RuntimeEnded), Some(device), Some(runtime))
                if !wake
                    && self.outcome == BackgroundProcessOutcome::Lost
                    && valid_identifier(device)
                    && valid_identifier(runtime) =>
            {
                Ok(())
            }
            _ => Err(StoreError::RequestConflict),
        }
    }
}

#[derive(Clone, PartialEq)]
pub struct InternalInboxMessage {
    pub(crate) source_key: String,
    pub(crate) request_id: String,
    pub(crate) kind: InternalInboxKind,
    pub(crate) title: String,
    pub(crate) body: String,
    pub(crate) wake: bool,
    pub(crate) origin: InboxOrigin,
    pub(crate) config: Option<Map<String, Value>>,
    pub(crate) source_principal: Option<Map<String, Value>>,
    pub(crate) metadata: Option<Map<String, Value>>,
}

impl InternalInboxMessage {
    pub(crate) fn check_recipient(&self, parent: Option<&str>) -> Result<(), StoreError> {
        if self.kind == InternalInboxKind::UserMessage
            && (parent.is_none() || parent != self.origin.agent_id())
        {
            return Err(StoreError::Forbidden);
        }
        Ok(())
    }

    /// Only an already-consumed source needs a declaration digest. Intake
    /// represents an empty principal as absent on all three backends.
    pub(crate) fn replay_consumed(
        &self,
        product_id: &str,
        origin: &Value,
        kind: &str,
        original: Option<&str>,
        consumed_at: Option<f64>,
    ) -> Result<InternalInboxReceipt, StoreError> {
        let declaration = InboxDeclaration {
            kind: self.kind,
            request_id: &self.request_id,
            title: &self.title,
            body: &self.body,
            wake: self.wake,
            config: self.config.clone().map(Value::Object),
            principal: self.source_principal.as_ref().filter(|p| !p.is_empty()).cloned().map(Value::Object),
            metadata: self.metadata.clone().map(Value::Object),
            origin,
        };
        if kind != "input.received" || original != Some(declaration.digest().as_str()) {
            return Err(StoreError::RequestConflict);
        }
        let received_at = consumed_at.filter(|time| time.is_finite() && *time >= 0.0)
            .ok_or(StoreError::InconsistentState)?;
        Ok(InternalInboxReceipt::replay(
            product_id.to_owned(),
            MessageAdmission::AlreadyConsumed { received_at },
        ))
    }

    pub fn background_process(notice: BackgroundProcessNotice<'_>) -> Result<Self, StoreError> {
        let origin = InboxOrigin::BackgroundProcess(BackgroundProcessOrigin {
            process_id: notice.process_id.to_owned(),
            device_id: notice.device_id.to_owned(),
            call_id: notice.call_id.to_owned(),
            outcome: notice.outcome,
            started_at: notice.timing.started_at,
            finished_at: notice.timing.finished_at,
            duration_ms: notice.timing.duration_ms,
            reason: notice.runtime_ended.map(|_| BackgroundReason::RuntimeEnded),
            stable_device_id: notice
                .runtime_ended
                .map(|runtime| runtime.stable_device_id.to_owned()),
            runtime_instance_id: notice
                .runtime_ended
                .map(|runtime| runtime.runtime_instance_id.to_owned()),
        });
        let kind = InternalInboxKind::BackgroundProcess;
        origin.validate(kind, notice.wake)?;
        // Canonical tuple, as in BP-03. Neither the complete key nor any of its
        // facts is shortened for a particular provider's index limitations.
        let identity = format!(
            "process:{}",
            json!([notice.call_id, notice.process_id, notice.outcome])
        );
        Ok(Self {
            source_key: identity.clone(),
            request_id: identity,
            kind,
            title: notice.title.to_owned(),
            body: notice.body.to_owned(),
            wake: notice.wake,
            origin,
            config: None,
            source_principal: None,
            metadata: None,
        })
    }

    pub fn source_key(&self) -> &str {
        &self.source_key
    }
    pub fn request_id(&self) -> &str {
        &self.request_id
    }
    pub fn origin(&self) -> &InboxOrigin {
        &self.origin
    }
    pub fn wake(&self) -> bool {
        self.wake
    }
}

/// The original input can differ from the effective configuration in the Journal.
/// Compute the same fingerprint at acceptance and intake, including the producer's wake flag.
pub(crate) struct InboxDeclaration<'a> {
    pub(crate) kind: InternalInboxKind,
    pub(crate) request_id: &'a str,
    pub(crate) title: &'a str,
    pub(crate) body: &'a str,
    pub(crate) wake: bool,
    pub(crate) config: Option<Value>,
    pub(crate) principal: Option<Value>,
    pub(crate) metadata: Option<Value>,
    pub(crate) origin: &'a Value,
}

impl InboxDeclaration<'_> {
    pub(crate) fn digest(&self) -> String {
        super::delivery::declaration_digest(json!({
            "kind": self.kind.as_str(), "request_id": self.request_id, "title": self.title,
            "body": self.body, "wake": self.wake, "config": self.config,
            "source_principal": self.principal, "metadata": self.metadata, "origin": self.origin,
        }))
    }
}

/// The first DB receipt remains authoritative across retries. An already-read
/// input has no inbox position and never grants another wake or revision.
#[derive(Debug, PartialEq)]
pub struct InternalInboxReceipt {
    pub product_id: String,
    pub admission: MessageAdmission,
    pub wake: Option<WakeTarget>,
    pub projection: Option<ReceiptVersions>,
}

impl InternalInboxReceipt {
    pub(crate) fn replay(product_id: String, admission: MessageAdmission) -> Self {
        Self {
            product_id,
            admission,
            wake: None,
            projection: None,
        }
    }
}

pub(crate) fn machine_message(
    kind: InternalInboxKind,
    title: &str,
    body: &str,
    origin: Option<&Value>,
    received_at: f64,
) -> Value {
    let payload = origin.map_or_else(|| json!({}), |origin| json!({"origin": origin}));
    json!({
        "role": "system-reminder", "content": body, "title": title,
        "kind": kind.as_str(), "timestamp": received_at, "metadata": {}, "payload": payload,
    })
}
