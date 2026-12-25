use std::future::Future;

use serde_json::{Map, Value, json};

use super::{StoreError, WakeTarget, journal, valid_identifier};

mod background;
pub(crate) mod images;
pub(crate) mod replay;

pub use background::CreationBackground;
pub use images::{
    MAX_USER_IMAGE_BYTES, MAX_USER_IMAGE_COUNT, MAX_USER_IMAGE_TOTAL_BYTES, NormalizedImage,
    USER_IMAGE_MIME_TYPES,
};

/// Verified admission claims supplied by the trusted entry layer.
#[derive(Clone, Copy)]
pub struct ProductSource<'a> {
    pub product_id: &'a str,
    pub product_auth_version: i64,
    pub product_key_version: i64,
    /// JWT expiry in epoch seconds. Rechecked by the provider without persisting it.
    pub expires_at: f64,
}

/// An idle main agent without input or creation background.
#[derive(Clone, Copy)]
pub struct NewSession<'a> {
    pub product: ProductSource<'a>,
    pub request_id: &'a str,
    pub main_agent_id: &'a str,
    pub metadata: Option<&'a Map<String, Value>>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SessionAdmission {
    Created(String),
    AlreadyExists(String),
}

/// Protocol generation of an internal, engine-owned inbox row (hook notices,
/// internal deliveries). Never produced by any public write entry.
pub(crate) const INTERNAL_INPUT_FORMAT: i64 = 1;
/// Protocol generation of a next-generation (`input_format = 2`) inbox row.
pub(crate) const PENDING_INPUT_FORMAT: i64 = 2;
/// Protocol generation of a next-generation `config_patch` (`input_format = 3`)
/// inbox row: `config` holds the sealed patch body, composed onto the
/// committed configuration when the row is read.
pub(crate) const PATCH_INPUT_FORMAT: i64 = 3;
/// A next-generation input that leaves the committed configuration in force.
pub(crate) const INHERITED_CONFIG_INPUT_FORMAT: i64 = 4;
pub(crate) const CONFIG_UPDATE_INPUT_FORMAT: i64 = 5;
pub(crate) const CONFIG_UPDATE_PATCH_INPUT_FORMAT: i64 = 6;

pub(crate) fn is_config_update(format: i64) -> bool {
    matches!(
        format,
        CONFIG_UPDATE_INPUT_FORMAT | CONFIG_UPDATE_PATCH_INPUT_FORMAT
    )
}

pub(crate) fn is_pending_compaction(format: i64, intent: bool) -> bool {
    intent
        && matches!(
            format,
            PENDING_INPUT_FORMAT | PATCH_INPUT_FORMAT | INHERITED_CONFIG_INPUT_FORMAT
        )
}

/// Keep later maintenance requests in the inbox until the current intent has
/// a durable outcome. A batch of non-explicit intents still coalesces.
pub(crate) fn pending_before_next_compaction<T>(
    inputs: &mut Vec<T>,
    classify: impl Fn(&T) -> (i64, bool),
) {
    let mut pending = None;
    for (index, input) in inputs.iter().enumerate() {
        let (format, intent) = classify(input);
        if !intent {
            continue;
        }
        let explicit = is_pending_compaction(format, intent);
        if pending.is_some_and(|first_explicit| first_explicit || explicit) {
            inputs.truncate(index);
            break;
        }
        pending = Some(explicit);
    }
}
/// Engine-owned marker that travels with the committed configuration through replay.
pub(crate) const CONFIG_INPUT_FORMAT: &str = "__input_format";

/// Plain user input with a complete, normalized and sealed configuration.
#[derive(Clone, Copy)]
pub struct PreparedUserMessage<'a> {
    pub product: ProductSource<'a>,
    pub session_id: &'a str,
    pub agent_id: &'a str,
    pub request_id: &'a str,
    pub body: &'a str,
    pub title: Option<&'a str>,
    pub config: &'a Map<String, Value>,
    pub metadata: Option<&'a Map<String, Value>>,
}

/// Configuration to apply when a next-generation compaction request is read.
#[derive(Clone, Copy)]
pub enum PendingCompactionConfig<'a> {
    Config,
    Patch(&'a Map<String, Value>),
    Inherited,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct InboxReceipt {
    pub arrival: i64,
    pub received_at: f64,
}

#[derive(Debug, PartialEq)]
pub enum MessageAdmission {
    Delivered(InboxReceipt),
    AlreadyDelivered(InboxReceipt),
    /// Maps to the same `already_delivered` response after the pending row is consumed.
    /// The input fact retains its first-received time. Its inbox position was removed.
    AlreadyConsumed {
        received_at: f64,
    },
}

/// The product input's status and current committed configuration, observed
/// before the caller materializes any images.
#[derive(Debug, PartialEq)]
pub enum PendingMessagePreflight {
    Pending,
    Ready {
        agent_id: String,
        config: Option<Map<String, Value>>,
    },
}

/// Agent document revisions on either side of one committed write (V-20).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReceiptVersions {
    pub previous: i64,
    pub committed: i64,
}

impl ReceiptVersions {
    pub(crate) fn new(previous: i64, committed: i64) -> Result<Self, StoreError> {
        if previous < 0 || committed <= previous {
            return Err(StoreError::InconsistentState);
        }
        Ok(Self {
            previous,
            committed,
        })
    }
}

/// The result and effects of a committed message admission.
#[derive(Debug, PartialEq)]
pub struct ScheduledAdmission {
    pub admission: MessageAdmission,
    /// Present only for a new delivery that could advance at the time of the write.
    /// Runtime still has to claim an execution lease.
    pub wake: Option<WakeTarget>,
    /// A new delivery advances the agent and inbox documents. Replays have no write.
    pub projection: Option<ReceiptVersions>,
}

pub(crate) enum MessageCheck {
    Replay(MessageAdmission),
    New { previous: i64 },
}

/// The original shape of `context`, recorded only when the product entry point
/// inserted preview defaults. Used to compare a retry against its own old fact.
#[derive(Clone, Copy)]
pub enum PreDefaultContext {
    Missing,
    Null,
    AddedSingleLimit,
    AddedBatchLimit,
    AddedBothLimits,
}

/// Admission with the W-02 scheduling decision made inside the write transaction.
pub trait ScheduledAdmissionStore: Send + Sync {
    /// Read the authorized main agent, pending request and effective configuration
    /// in one snapshot. Final admission still checks the request in its write transaction.
    fn pending_message_preflight(
        &self,
        product: ProductSource<'_>,
        session_id: &str,
        request_id: &str,
    ) -> impl Future<Output = Result<PendingMessagePreflight, StoreError>> + Send;

    fn send_message_with_wake(
        &self,
        request: PreparedUserMessage<'_>,
    ) -> impl Future<Output = Result<ScheduledAdmission, StoreError>> + Send {
        self.send_message_with_wake_and_images(request, &[])
    }

    /// Admit the message and its already-materialized SK-11 references together.
    fn send_message_with_wake_and_images(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[NormalizedImage],
    ) -> impl Future<Output = Result<ScheduledAdmission, StoreError>> + Send {
        self.admit_scheduled_user_message(request, images, None, None)
    }

    /// Admit a complete, sealed product request, with an optional replay-only
    /// context shape and the optional manual compaction intent.
    fn admit_scheduled_user_message(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[NormalizedImage],
        pre_default_context: Option<PreDefaultContext>,
        compaction: Option<bool>,
    ) -> impl Future<Output = Result<ScheduledAdmission, StoreError>> + Send;

    /// Persist a product input for the session's main agent (next-generation
    /// `POST /sessions/inputs/submit`). `request.agent_id` is ignored: the main
    /// agent is located and authorized inside the write transaction, and its ID
    /// is returned as the first element so the caller can publish the
    /// committed observation for the right agent even without a wake.
    ///
    /// Only a *pending* external product input with the same `request_id`
    /// deduplicates: the reply is `AlreadyDelivered` and the first input is
    /// kept. Once an input is read or withdrawn, the same `request_id` is
    /// admitted as a new input under its own stable source key.
    ///
    /// Providers without this entry point report `UnsupportedDatabase`.
    fn submit_pending_message(
        &self,
        request: PreparedUserMessage<'_>,
    ) -> impl Future<Output = Result<(String, ScheduledAdmission), StoreError>> + Send {
        self.submit_pending_message_with_images(request, &[])
    }

    /// Admit a message and its already-materialized image references together.
    fn submit_pending_message_with_images(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[NormalizedImage],
    ) -> impl Future<Output = Result<(String, ScheduledAdmission), StoreError>> + Send {
        let _ = (request, images);
        async { Err(StoreError::UnsupportedDatabase) }
    }

    /// A next-generation `config_patch` input. The row records its own
    /// format (`PATCH_INPUT_FORMAT`); `patch` is the sealed patch body, kept
    /// apart from the configuration tree. Same identity contract as
    /// [`Self::submit_pending_message`].
    fn submit_pending_config_patch(
        &self,
        request: PreparedUserMessage<'_>,
        patch: &Map<String, Value>,
    ) -> impl Future<Output = Result<(String, ScheduledAdmission), StoreError>> + Send {
        self.submit_pending_config_patch_with_images(request, patch, &[])
    }

    fn submit_pending_config_patch_with_images(
        &self,
        request: PreparedUserMessage<'_>,
        patch: &Map<String, Value>,
        images: &[NormalizedImage],
    ) -> impl Future<Output = Result<(String, ScheduledAdmission), StoreError>> + Send {
        let _ = (request, patch, images);
        async { Err(StoreError::UnsupportedDatabase) }
    }

    /// Submit a message with the configuration in force when it is read.
    fn submit_pending_inherited_config(
        &self,
        request: PreparedUserMessage<'_>,
    ) -> impl Future<Output = Result<(String, ScheduledAdmission), StoreError>> + Send {
        self.submit_pending_inherited_config_with_images(request, &[])
    }

    fn submit_pending_inherited_config_with_images(
        &self,
        request: PreparedUserMessage<'_>,
        images: &[NormalizedImage],
    ) -> impl Future<Output = Result<(String, ScheduledAdmission), StoreError>> + Send {
        let _ = (request, images);
        async { Err(StoreError::UnsupportedDatabase) }
    }

    fn submit_pending_config_update(
        &self,
        request: PreparedUserMessage<'_>,
        patch: bool,
    ) -> impl Future<Output = Result<(String, ScheduledAdmission), StoreError>> + Send {
        let _ = (request, patch);
        async { Err(StoreError::UnsupportedDatabase) }
    }

    /// Schedule one explicit compaction request under the pending-input identity contract.
    fn submit_pending_compaction(
        &self,
        request: PreparedUserMessage<'_>,
        config: PendingCompactionConfig<'_>,
        instruction: Option<&str>,
    ) -> impl Future<Output = Result<(String, ScheduledAdmission), StoreError>> + Send {
        let _ = (request, config, instruction);
        async { Err(StoreError::UnsupportedDatabase) }
    }
}

/// Session creation and pending message admission. Success means the transaction committed.
/// Atomically create an idle main agent and populate its declared creation context.
pub trait CreateSessionWithBackground: Send + Sync {
    /// Next-generation creation (`POST /sessions/create`).
    ///
    /// The session ID is a fresh engine identity for every real creation; the
    /// request number is matched only against a session's own creation fact.
    /// A session that still exists (hot, or archived with its payload) answers
    /// the request again with the same ID; one that is permanently deleted
    /// no longer matches, so the same request creates a new session with a new
    /// ID while the old ID stays fenced by its purge marker.
    fn create_session_current(
        &self,
        request: NewSession<'_>,
        background: CreationBackground,
    ) -> impl Future<Output = Result<SessionAdmission, StoreError>> + Send;
}

#[derive(Clone)]
pub(crate) struct VerifiedProduct {
    pub(crate) id: String,
    pub(crate) auth_version: i64,
    pub(crate) key_version: i64,
    pub(crate) expires_at: f64,
}

impl ProductSource<'_> {
    pub(crate) fn verify_shape(self) -> Result<VerifiedProduct, StoreError> {
        if !valid_identifier(self.product_id)
            || self.product_auth_version <= 0
            || self.product_key_version <= 0
            || !self.expires_at.is_finite()
        {
            return Err(StoreError::InvalidIdentity);
        }
        Ok(VerifiedProduct {
            id: self.product_id.to_owned(),
            auth_version: self.product_auth_version,
            key_version: self.product_key_version,
            expires_at: self.expires_at,
        })
    }
}

impl VerifiedProduct {
    pub(crate) fn provenance(&self) -> Value {
        json!({
            "product_id": self.id,
            "product_auth_version": self.auth_version.to_string(),
            "product_key_version": self.key_version.to_string(),
        })
    }
}

pub(crate) struct CreateSession {
    pub(crate) product: VerifiedProduct,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    /// The caller's creation request number, verbatim. The next-generation
    /// locator; the legacy path only uses it to build `source_key`.
    pub(crate) request_id: String,
    pub(crate) source_key: String,
    pub(crate) metadata: Option<String>,
    pub(crate) fact: journal::CreationFact,
}

impl CreateSession {
    /// Validated and canonicalized, but the session ID is not derived here.
    /// The provider allocates a fresh one inside its write transaction, after
    /// it has established that no existing session answers to this request
    /// number.
    pub(crate) fn current(
        request: NewSession<'_>,
        background: CreationBackground,
    ) -> Result<Self, StoreError> {
        Self::prepare(request, background)
    }

    fn prepare(
        request: NewSession<'_>,
        background: CreationBackground,
    ) -> Result<Self, StoreError> {
        if !valid_identifier(request.main_agent_id) || !valid_request_id(request.request_id) {
            return Err(StoreError::InvalidIdentity);
        }
        let product = request.product.verify_shape()?;
        if let Some(metadata) = request.metadata {
            background::validate_session_metadata(metadata)?;
        }
        let fact = journal::CreationFact::new(&product, request.metadata, background);
        Ok(Self {
            product,
            session_id: String::new(),
            agent_id: request.main_agent_id.to_owned(),
            request_id: request.request_id.to_owned(),
            source_key: format!("create-{}", request.request_id),
            metadata: request.metadata.map(journal::canonical_object),
            fact,
        })
    }

    /// Bind the prepared request to the session the provider settled on.
    pub(crate) fn with_id(mut self, session_id: String) -> Self {
        self.session_id = session_id;
        self
    }
}

pub(crate) struct AdmitMessage {
    pub(crate) product: VerifiedProduct,
    pub(crate) session_id: String,
    pub(crate) agent_id: String,
    pub(crate) source_key: String,
    pub(crate) request_id: String,
    pub(crate) body: String,
    pub(crate) title: String,
    pub(crate) config: String,
    pre_default_context: Option<PreDefaultContext>,
    pub(crate) metadata: Option<String>,
    pub(crate) provenance: String,
    pub(crate) attachments: Option<String>,
    pub(crate) compaction_intent: bool,
    pub(crate) into_model_input: bool,
    /// Declared protocol generation of the inbox row. 1 is the legacy
    /// `/v1` contract; 2 is the next-generation pending input contract.
    pub(crate) input_format: i64,
}

impl TryFrom<PreparedUserMessage<'_>> for AdmitMessage {
    type Error = StoreError;

    fn try_from(request: PreparedUserMessage<'_>) -> Result<Self, Self::Error> {
        Self::new(request, &[])
    }
}

impl AdmitMessage {
    pub(crate) fn new(
        request: PreparedUserMessage<'_>,
        images: &[NormalizedImage],
    ) -> Result<Self, StoreError> {
        if !valid_identifier(request.session_id)
            || !valid_identifier(request.agent_id)
            || !valid_request_id(request.request_id)
        {
            return Err(StoreError::InvalidIdentity);
        }
        if request.config.contains_key(super::workspace::STATE)
            || request.config.contains_key(CONFIG_INPUT_FORMAT)
        {
            return Err(StoreError::RequestConflict);
        }
        let product = request.product.verify_shape()?;
        let provenance = product.provenance().to_string();
        let title = request.title.filter(|title| !title.is_empty()).map_or_else(
            || request.body.chars().take(50).collect::<String>(),
            str::to_owned,
        );
        Ok(Self {
            product,
            session_id: request.session_id.to_owned(),
            agent_id: request.agent_id.to_owned(),
            source_key: format!("rq-{}", request.request_id),
            request_id: request.request_id.to_owned(),
            body: request.body.to_owned(),
            title,
            config: journal::canonical_object(request.config),
            pre_default_context: None,
            metadata: request.metadata.map(journal::canonical_object),
            provenance,
            attachments: images::encode_images(images)?,
            compaction_intent: false,
            into_model_input: true,
            input_format: INTERNAL_INPUT_FORMAT,
        })
    }

    pub(crate) fn scheduled(
        request: PreparedUserMessage<'_>,
        images: &[NormalizedImage],
        pre_default_context: Option<PreDefaultContext>,
        compaction: Option<bool>,
    ) -> Result<Self, StoreError> {
        let mut message = Self::new(request, images)?;
        message.pre_default_context = pre_default_context;
        if let Some(into_model_input) = compaction {
            message.compaction_intent = true;
            message.into_model_input = into_model_input;
        }
        Ok(message)
    }

    /// Bind a next-generation product input to the main agent located in the
    /// write transaction and to its own stable source key.
    pub(crate) fn pending(agent_id: String, source_key: String, request: PendingMessage) -> Self {
        Self {
            product: request.product,
            session_id: request.session_id,
            agent_id,
            source_key,
            request_id: request.request_id,
            body: request.body,
            title: request.title,
            config: request.config,
            pre_default_context: None,
            metadata: request.metadata,
            provenance: request.provenance,
            attachments: request.attachments,
            compaction_intent: request.compaction,
            into_model_input: !request.compaction
                && !matches!(
                    request.kind,
                    PendingInputKind::Update | PendingInputKind::UpdatePatch
                ),
            input_format: match request.kind {
                PendingInputKind::Config => PENDING_INPUT_FORMAT,
                PendingInputKind::Patch => PATCH_INPUT_FORMAT,
                PendingInputKind::Inherited => INHERITED_CONFIG_INPUT_FORMAT,
                PendingInputKind::Update => CONFIG_UPDATE_INPUT_FORMAT,
                PendingInputKind::UpdatePatch => CONFIG_UPDATE_PATCH_INPUT_FORMAT,
            },
        }
    }

    pub(crate) fn matches_pending_config(
        &self,
        recorded: Option<&str>,
    ) -> Result<bool, StoreError> {
        let Some(recorded) = recorded else {
            return Ok(false);
        };
        if recorded == self.config {
            return Ok(true);
        }
        let Some(previous) = self.pre_default_context else {
            return Ok(false);
        };
        let mut candidate = self.decode_config()?;
        previous.restore(&mut candidate)?;
        Ok(journal::canonical_object(&candidate) == recorded)
    }

    fn matches_consumed_config(
        &self,
        recorded: Option<&Map<String, Value>>,
    ) -> Result<bool, StoreError> {
        let Some(recorded) = recorded else {
            return Ok(false);
        };
        let mut candidate = self.decode_config()?;
        if &candidate == recorded {
            return Ok(true);
        }
        let Some(previous) = self.pre_default_context else {
            return Ok(false);
        };
        previous.restore(&mut candidate)?;
        Ok(&candidate == recorded)
    }

    fn decode_config(&self) -> Result<Map<String, Value>, StoreError> {
        serde_json::from_str(&self.config).map_err(|_| StoreError::InconsistentState)
    }
}

impl PreDefaultContext {
    pub const SINGLE_LIMIT: &str = "tool_result_limit";
    pub const BATCH_LIMIT: &str = "tool_result_batch_limit";

    pub fn added_fields(self) -> &'static [&'static str] {
        match self {
            Self::AddedSingleLimit => &[Self::SINGLE_LIMIT],
            Self::AddedBatchLimit => &[Self::BATCH_LIMIT],
            Self::Missing | Self::Null | Self::AddedBothLimits => {
                &[Self::SINGLE_LIMIT, Self::BATCH_LIMIT]
            }
        }
    }

    fn restore(self, config: &mut Map<String, Value>) -> Result<(), StoreError> {
        // The sealed leaves have already been compared and possibly reused by
        // the product entry point. Undo only the defaults it actually inserted.
        let context = config
            .get_mut("context")
            .and_then(Value::as_object_mut)
            .ok_or(StoreError::InconsistentState)?;
        for &field in self.added_fields() {
            context.remove(field).ok_or(StoreError::InconsistentState)?;
        }
        if matches!(self, Self::Missing | Self::Null) && !context.is_empty() {
            return Err(StoreError::InconsistentState);
        }
        match self {
            Self::Missing => {
                config.remove("context");
            }
            Self::Null => {
                config.insert("context".into(), Value::Null);
            }
            _ => {}
        }
        Ok(())
    }
}

/// What a next-generation inbox row carries in `config`. Typed at admission
/// and recorded as the row's own `input_format`, never as a key inside the
/// configuration tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingInputKind {
    /// A complete configuration declaration (`input_format = 2`).
    Config,
    /// A `config_patch` composed onto the committed view (`input_format = 3`).
    Patch,
    /// Use the configuration in force when the input is read.
    Inherited,
    Update,
    UpdatePatch,
}

/// A next-generation product input before its main agent is known. The agent
/// and the stable source key are bound inside the provider's write transaction.
#[derive(Clone)]
pub(crate) struct PendingMessage {
    pub(crate) product: VerifiedProduct,
    pub(crate) session_id: String,
    pub(crate) request_id: String,
    pub(crate) body: String,
    pub(crate) title: String,
    pub(crate) config: String,
    pub(crate) metadata: Option<String>,
    pub(crate) provenance: String,
    attachments: Option<String>,
    pub(crate) kind: PendingInputKind,
    pub(crate) compaction: bool,
}

impl TryFrom<PreparedUserMessage<'_>> for PendingMessage {
    type Error = StoreError;

    fn try_from(request: PreparedUserMessage<'_>) -> Result<Self, Self::Error> {
        // `request.agent_id` is deliberately not validated: the main agent is
        // located by the provider, and the caller may pass any placeholder.
        let product =
            verify_pending_identity(request.product, request.session_id, request.request_id)?;
        if request.config.contains_key(super::workspace::STATE)
            || request.config.contains_key(CONFIG_INPUT_FORMAT)
        {
            return Err(StoreError::RequestConflict);
        }
        let provenance = product.provenance().to_string();
        let title = request.title.filter(|title| !title.is_empty()).map_or_else(
            || request.body.chars().take(50).collect::<String>(),
            str::to_owned,
        );
        Ok(Self {
            product,
            session_id: request.session_id.to_owned(),
            request_id: request.request_id.to_owned(),
            body: request.body.to_owned(),
            title,
            config: journal::canonical_object(request.config),
            metadata: request.metadata.map(journal::canonical_object),
            provenance,
            attachments: None,
            kind: PendingInputKind::Config,
            compaction: false,
        })
    }
}

impl PendingMessage {
    pub(crate) fn payload_bytes(&self) -> usize {
        self.product.id.len()
            + self.session_id.len()
            + self.request_id.len()
            + self.body.len()
            + self.title.len()
            + self.config.len()
            + self.provenance.len()
            + self.metadata.as_ref().map_or(0, String::len)
            + self.attachments.as_ref().map_or(0, String::len)
    }

    pub(crate) fn with_images(mut self, images: &[NormalizedImage]) -> Result<Self, StoreError> {
        self.attachments = images::encode_images(images)?;
        Ok(self)
    }

    pub(crate) fn compaction(
        request: PreparedUserMessage<'_>,
        config: PendingCompactionConfig<'_>,
        instruction: Option<&str>,
    ) -> Result<Self, StoreError> {
        let request = PreparedUserMessage {
            body: "",
            title: None,
            metadata: None,
            ..request
        };
        let mut pending = match config {
            PendingCompactionConfig::Config => Self::try_from(request)?,
            PendingCompactionConfig::Patch(patch) => Self::patch(request, patch)?,
            PendingCompactionConfig::Inherited => Self::inherited(request)?,
        };
        let mut input = json!({ "kind": "compact" });
        if let Some(instruction) = instruction {
            input["instruction"] = Value::from(instruction);
        }
        pending.body = input.to_string();
        pending.compaction = true;
        Ok(pending)
    }

    pub(crate) fn update(
        request: PreparedUserMessage<'_>,
        patch: bool,
    ) -> Result<Self, StoreError> {
        let mut message = Self::try_from(request)?;
        message.kind = if patch {
            PendingInputKind::UpdatePatch
        } else {
            PendingInputKind::Update
        };
        Ok(message)
    }

    pub(crate) fn inherited(request: PreparedUserMessage<'_>) -> Result<Self, StoreError> {
        let mut message = Self::try_from(request)?;
        message.config = "{}".into();
        message.kind = PendingInputKind::Inherited;
        Ok(message)
    }

    /// A `config_patch` input: `config` holds the sealed patch body. The
    /// patch keeps its own request-local validation at the entry; nothing
    /// here looks inside it.
    pub(crate) fn patch(
        request: PreparedUserMessage<'_>,
        patch: &Map<String, Value>,
    ) -> Result<Self, StoreError> {
        let mut message = Self::try_from(request)?;
        message.config = journal::canonical_object(patch);
        message.kind = PendingInputKind::Patch;
        Ok(message)
    }
}

fn valid_request_id(request_id: &str) -> bool {
    !request_id.is_empty() && !request_id.contains('\0')
}

pub(crate) fn verify_pending_identity(
    product: ProductSource<'_>,
    session_id: &str,
    request_id: &str,
) -> Result<VerifiedProduct, StoreError> {
    if !valid_identifier(session_id) || !valid_request_id(request_id) {
        return Err(StoreError::InvalidIdentity);
    }
    product.verify_shape()
}
