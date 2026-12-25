//! Runtime policy for one logical model call (R-02, CF-23, CF-25).
//!
//! A call owns its attempt loop and volatile headers. The caller selects against
//! cancellation and submits the final result under the current execution lease.

mod config;
mod forwarding;
pub(crate) mod native;

use crate::{compaction_diag as diag, execution::compaction};
use serde_json::json;
use crate::model_http::{
    media::{AttachmentAccess, Media},
    native::NativeExchange,
};
use native::{NativeInput, PendingNative};

pub use crate::model_http::{FailureCategory, ModelProtocol};
pub(crate) use config::observation_request;
pub use config::{ConfigError, EffectiveModel, ModelIdentity, ModelSecretOpener, SecretOpenError};
use forwarding::{ActiveForwarding, Binding, ForwardingMode};
pub use forwarding::{
    ForwardingEnvelope, ForwardingEnvelopeError, ForwardingRecord, ForwardingRecordError,
    ForwardingState,
};

use crate::model_http::{
    AttemptEvent, AttemptFailure, FailureKind, HttpWait, HttpWaitHook, ResponsesClient,
    ResponsesConfig, ResponsesTool,
};
use anywhere_engine_core::{AssistantMessage, Message, ModelFailed, PortError, PortFuture};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// The caller declares these coordinates from the active execution and purpose.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelScope {
    pub product_id: String,
    pub session_id: String,
    pub agent_id: String,
    pub run_id: String,
    pub purpose: String,
}

impl ModelScope {
    fn complete(&self) -> bool {
        [
            &self.product_id,
            &self.session_id,
            &self.agent_id,
            &self.run_id,
            &self.purpose,
        ]
        .into_iter()
        .all(|value| !value.trim().is_empty())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureReason {
    SecretUnavailable(&'static str),
    SecretOpen(&'static str),
    ToolPreparation,
    ForwardingNeedsSealing,
    ForwardingOpen,
    ForwardingSeal,
    InvalidForwardingScope,
    MockForwardingRequiresLoopback,
    ReviewStopped,
    InvalidSummary,
    Transport(FailureKind),
}

impl FailureReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SecretUnavailable(_) => "secret_unavailable",
            Self::SecretOpen(_) => "secret_open_failed",
            Self::ToolPreparation => "tool_preparation_failed",
            Self::ForwardingNeedsSealing => "forwarding_needs_sealing",
            Self::ForwardingOpen => "forwarding_open_failed",
            Self::ForwardingSeal => "forwarding_seal_failed",
            Self::InvalidForwardingScope => "invalid_forwarding_scope",
            Self::MockForwardingRequiresLoopback => "mock_forwarding_requires_loopback",
            Self::ReviewStopped => "review_stopped",
            Self::InvalidSummary => "invalid_compaction_summary",
            Self::Transport(kind) => match kind {
                FailureKind::InvalidConfig(_) => "invalid_config",
                FailureKind::ClientSetup => "client_setup",
                FailureKind::Network => "network",
                FailureKind::NetworkTimeout => "network_timeout",
                FailureKind::OutputIdleTimeout => "output_idle_timeout",
                FailureKind::Redirect => "redirect",
                FailureKind::HttpStatus => "http_status",
                FailureKind::InvalidStream => "invalid_stream",
                FailureKind::MissingTerminal => "missing_terminal",
                FailureKind::ProviderError => "provider_error",
            },
        }
    }

    pub const fn field(self) -> Option<&'static str> {
        match self {
            Self::SecretUnavailable(field)
            | Self::SecretOpen(field)
            | Self::Transport(FailureKind::InvalidConfig(field)) => Some(field),
            _ => None,
        }
    }

    /// A storage/cryptographic fault prevents continuing this logical model call.
    pub const fn forwarding_storage_fault(self) -> bool {
        matches!(self, Self::ForwardingOpen | Self::ForwardingSeal)
    }
}

/// Closed diagnostics for a failed attempt, including an optional adapter wait suggestion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ModelFailure {
    pub category: FailureCategory,
    pub reason: FailureReason,
    pub status: Option<u16>,
    pub suggested_delay: Option<Duration>,
}

impl ModelFailure {
    fn preparation(reason: FailureReason) -> Self {
        Self {
            category: FailureCategory::Fatal,
            reason,
            status: None,
            suggested_delay: None,
        }
    }

    fn tool_preparation(failure: ModelFailed) -> Self {
        let category = match failure.category.as_str() {
            "retryable" => FailureCategory::Retryable,
            "context_overflow" => FailureCategory::ContextOverflow,
            _ => FailureCategory::Fatal,
        };
        Self {
            category,
            ..Self::preparation(FailureReason::ToolPreparation)
        }
    }
}

impl From<AttemptFailure> for ModelFailure {
    fn from(failure: AttemptFailure) -> Self {
        Self {
            category: failure.category,
            reason: FailureReason::Transport(failure.kind),
            status: failure.status,
            suggested_delay: failure.retry_after,
        }
    }
}

impl fmt::Display for ModelFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.reason.as_str())?;
        if let Some(field) = self.reason.field() {
            write!(f, " at {field}")?;
        }
        if let Some(status) = self.status {
            write!(f, " (HTTP {status})")?;
        }
        Ok(())
    }
}

impl std::error::Error for ModelFailure {}

impl From<ModelFailure> for ModelFailed {
    fn from(failure: ModelFailure) -> Self {
        Self {
            category: failure.category.as_str().into(),
            detail: failure.to_string(),
        }
    }
}

#[derive(Debug)]
pub struct RetryRecord {
    /// 1-based number of the failed attempt that caused this retry.
    pub attempt: u64,
    pub failure: ModelFailure,
    /// Selected waiting time before the next attempt, capped at 30 seconds.
    pub retry_after: Duration,
    /// Sealed header receipt and latest values for the failed attempt.
    pub transport: Option<ForwardingRecord>,
}

impl RetryRecord {
    pub fn retry_after_ms(&self) -> u64 {
        self.retry_after.as_millis() as u64
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetryNotice {
    pub attempt: u64,
    pub failure: ModelFailure,
    pub retry_after: Duration,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttemptOutcome {
    Completed,
    Failed,
}

#[derive(Debug)]
pub enum ModelEvent<'a> {
    AttemptStarted {
        attempt: u64,
    },
    /// Model output only. The adapter's response header event is consumed internally.
    Delta {
        attempt: u64,
        event: AttemptEvent<'a>,
    },
    AttemptEnded {
        attempt: u64,
        outcome: AttemptOutcome,
    },
    RetryScheduled(RetryNotice),
}

pub(crate) type AttemptWaitHook<'a> = dyn Fn(u64, HttpWait) + Send + Sync + 'a;

pub(crate) type AttemptDispatchCheck<'a> =
    dyn Fn() -> PortFuture<'a, Result<(), PortError>> + Sync + 'a;

/// RV-04. Every reviewer attempt needs a fresh independent admission check.
pub trait ReviewAttemptGate: Sync {
    fn check(&self) -> PortFuture<'_, bool>;
}

/// Result of one logical call. Record the complete reply or failure and its retries
/// together. Only adopt the returned forwarding state when that commit succeeds.
#[must_use]
pub struct ModelCallResult {
    pub(crate) summary_fallback: bool,
    pub model: ModelIdentity,
    pub outcome: Result<AssistantMessage, ModelFailure>,
    /// Number of attempts including the first and any that failed during preparation.
    pub attempts: u64,
    pub retries: Vec<RetryRecord>,
    /// Sealed header receipt and latest values for the final attempt.
    pub transport: Option<ForwardingRecord>,
    /// Most recent usable values for the exact scope, held in Runtime memory only.
    pub forwarding: Option<ForwardingState>,
    /// Last attempt's elapsed time, including its preparation. Prior attempts and backoff are excluded.
    pub duration: Duration,
    /// Last attempt's time from HTTP dispatch to the first effective delta.
    pub first_token: Option<Duration>,
    /// Last attempt's time from HTTP dispatch to the first effective text delta.
    pub text_first: Option<Duration>,
    pub(crate) continuation: Option<PendingNative>,
}

impl fmt::Debug for ModelCallResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ModelCallResult")
            .field("provider", &self.model.provider)
            .field("failure", &self.outcome.as_ref().err())
            .field("attempts", &self.attempts)
            .field("retries", &self.retries)
            .field("forwarding", &self.forwarding)
            .field("duration", &self.duration)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct ModelPolicy {
    responses: ResponsesClient,
    forwarding: ForwardingMode,
}

// The summary owns its already projected messages. Corrections edit only the
// final reminder without cloning the full folded history on every attempt.
enum CallInput<'a> {
    Ordinary(&'a [Message]),
    Summary(Vec<Message>),
}

impl ModelPolicy {
    /// Without a configured envelope, durable forwarding fails before dispatch.
    pub fn new(responses: ResponsesClient) -> Self {
        Self {
            responses,
            forwarding: ForwardingMode::Disabled,
        }
    }

    pub fn with_forwarding(mut self, envelope: Arc<dyn ForwardingEnvelope>) -> Self {
        self.forwarding = ForwardingMode::Durable {
            permit: Arc::new(()),
            envelope,
        };
        self
    }

    /// Assembly opt-in for an isolated Mock. Forwarding is confined to literal
    /// loopback destinations and this policy instance and its clones.
    pub fn with_mock_forwarding(mut self) -> Self {
        if matches!(self.forwarding, ForwardingMode::Disabled) {
            self.forwarding = ForwardingMode::Mock(Arc::new(()));
        }
        self
    }

    /// Prepare and run one logical call. Dropping this future cancels HTTP and backoff.
    /// No work is spawned and the caller performs the sole final commit.
    #[allow(clippy::too_many_arguments)]
    pub async fn call(
        &self,
        model: &EffectiveModel,
        scope: &ModelScope,
        context: &[Message],
        tools: &[ResponsesTool],
        previous: Option<&ForwardingState>,
        secrets: Option<&dyn ModelSecretOpener>,
        on_event: impl FnMut(ModelEvent<'_>) + Send,
    ) -> ModelCallResult {
        self.run(
            model, scope, CallInput::Ordinary(context), || Ok(tools), previous, secrets, on_event, None, None, None, None, None,
        )
        .await
        .expect("this call has no Runtime dispatch check")
    }

    /// One logical review, using the same retry policy and a bounded text reply.
    pub async fn call_review(
        &self,
        model: &EffectiveModel,
        scope: &ModelScope,
        context: &[Message],
        secrets: &dyn ModelSecretOpener,
        gate: &dyn ReviewAttemptGate,
    ) -> ModelCallResult {
        self.run(
            model, scope, CallInput::Ordinary(context), || Ok([] as [ResponsesTool; 0]), None, Some(secrets),
            |_| {}, None, None, None, Some(gate), None,
        )
        .await
        .expect("the reviewer has its own admission result")
    }

    /// Summary attempts keep the ordinary request projection with tool execution disabled.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn call_summary(
        &self,
        model: &EffectiveModel,
        scope: &ModelScope,
        context: Vec<Message>,
        mut prepare_tools: impl FnMut() -> Result<Vec<ResponsesTool>, ModelFailed> + Send,
        secrets: Option<&dyn ModelSecretOpener>,
        native: Option<NativeInput<'_>>,
        attachments: Option<AttachmentAccess<'_>>,
        authorize_dispatch: Option<&AttemptDispatchCheck<'_>>,
    ) -> Result<ModelCallResult, PortError> {
        self.run(
            model,
            scope,
            CallInput::Summary(context),
            || prepare_tools().map_err(ModelFailure::tool_preparation),
            None,
            secrets,
            |_| {},
            None,
            native,
            attachments,
            None,
            authorize_dispatch,
        )
        .await
    }

    /// Rebuild wire tool declarations from the same effective configuration on
    /// every attempt. The resolver's preparation failures share the R-02 budget.
    #[allow(clippy::too_many_arguments)]
    pub async fn call_preparing_tools(
        &self,
        model: &EffectiveModel,
        scope: &ModelScope,
        context: &[Message],
        prepare_tools: impl FnMut() -> Result<Vec<ResponsesTool>, ModelFailed> + Send,
        previous: Option<&ForwardingState>,
        secrets: Option<&dyn ModelSecretOpener>,
        on_event: impl FnMut(ModelEvent<'_>) + Send,
    ) -> ModelCallResult {
        self.call_preparing_tools_with_wait(
            model,
            scope,
            context,
            prepare_tools,
            previous,
            secrets,
            on_event,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("this call has no Runtime dispatch check")
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn call_preparing_tools_with_wait(
        &self,
        model: &EffectiveModel,
        scope: &ModelScope,
        context: &[Message],
        mut prepare_tools: impl FnMut() -> Result<Vec<ResponsesTool>, ModelFailed> + Send,
        previous: Option<&ForwardingState>,
        secrets: Option<&dyn ModelSecretOpener>,
        on_event: impl FnMut(ModelEvent<'_>) + Send,
        on_wait: Option<&AttemptWaitHook<'_>>,
        native: Option<NativeInput<'_>>,
        attachments: Option<AttachmentAccess<'_>>,
        authorize_dispatch: Option<&AttemptDispatchCheck<'_>>,
    ) -> Result<ModelCallResult, PortError> {
        self.run(
            model,
            scope,
            CallInput::Ordinary(context),
            || prepare_tools().map_err(ModelFailure::tool_preparation),
            previous,
            secrets,
            on_event,
            on_wait,
            native,
            attachments,
            None,
            authorize_dispatch,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn run<T: AsRef<[ResponsesTool]> + Send>(
        &self,
        model: &EffectiveModel,
        scope: &ModelScope,
        mut input: CallInput<'_>,
        mut prepare_tools: impl FnMut() -> Result<T, ModelFailure> + Send,
        previous: Option<&ForwardingState>,
        secrets: Option<&dyn ModelSecretOpener>,
        mut on_event: impl FnMut(ModelEvent<'_>) + Send,
        on_wait: Option<&AttemptWaitHook<'_>>,
        native: Option<NativeInput<'_>>,
        attachments: Option<AttachmentAccess<'_>>,
        review_gate: Option<&dyn ReviewAttemptGate>,
        authorize_dispatch: Option<&AttemptDispatchCheck<'_>>,
    ) -> Result<ModelCallResult, PortError> {
        let disable_tool_calls = matches!(input, CallInput::Summary(_));
        let mut format_retries = 0u64;
        let mut original_len = None;
        const MAX_REVIEW_RESPONSE: usize = 512 * 1024;
        let native = native
            .filter(|_| scope.complete() && model.identity().provider != ModelProtocol::OpenAiChat);
        // The persisted assistant messages came from main calls in this claim.
        // Response-header forwarding still uses the summary's own purpose.
        let history_scope = disable_tool_calls.then(|| ModelScope {
            purpose: "main".into(),
            ..scope.clone()
        });
        let mut retries = Vec::new();
        let mut forwarding: Option<ActiveForwarding> = None;
        loop {
            if let Some(gate) = review_gate && !gate.check().await {
                return Ok(ModelCallResult {
                    model: model.identity().clone(),
                    outcome: Err(ModelFailure::preparation(FailureReason::ReviewStopped)),
                    summary_fallback: false,
                    attempts: retries.len() as u64,
                    retries,
                    duration: Duration::ZERO,
                    first_token: None,
                    text_first: None,
                    transport: None,
                    forwarding: None,
                    continuation: None,
                });
            }
            let context: &[Message] = match &input {
                CallInput::Ordinary(context) => context,
                CallInput::Summary(messages) => messages,
            };
            let attempt = retries.len() as u64 + 1;
            let model_attempt = attempt - format_retries;
            if disable_tool_calls {
                diag::attempt(attempt);
                diag::event("attempt", json!({"max_retries": model.max_retries(),
                    "network_ms": model.timeout().as_millis(), "idle_ms": model.output_idle_timeout().as_millis()}));
            }
            on_event(ModelEvent::AttemptStarted { attempt });
            let started = Instant::now();
            let mut first_token = None;
            let mut text_first = None;
            let mut received = None;
            let prepared = self.prepare(model, scope, secrets).and_then(|mut config| {
                if review_gate.is_some() {
                    config.response_budget = Some(MAX_REVIEW_RESPONSE);
                }
                if !model.rules.is_empty() {
                    let binding = Binding::new(scope, model, &config)?;
                    if let Some(active) = &mut forwarding {
                        active.rebind(binding);
                    } else {
                        forwarding = Some(ActiveForwarding::start(
                            &self.forwarding,
                            scope,
                            binding,
                            &model.rules,
                            previous,
                        )?);
                    }
                }
                let binding = native
                    .as_ref()
                    .map(|_| Binding::new(history_scope.as_ref().unwrap_or(scope), model, &config))
                    .transpose()?;
                let tools = prepare_tools()?;
                if disable_tool_calls {
                    config.extra_body.remove("tool_choice");
                    if !tools.as_ref().is_empty() {
                        let choice = match model.identity().provider {
                            ModelProtocol::AnthropicMessages => serde_json::json!({ "type": "none" }),
                            ModelProtocol::OpenAiChat | ModelProtocol::OpenAiResponses => {
                                serde_json::json!("none")
                            }
                        };
                        config.extra_body.insert("tool_choice".into(), choice);
                    }
                }
                Ok((config, tools, binding))
            });
            let mut continuation = None;
            let mut outcome = match prepared {
                Ok((config, tools, binding)) => {
                    let mut exchange = native
                        .as_ref()
                        .zip(binding.as_ref())
                        .map_or_else(NativeExchange::default, |(native, binding)| {
                            native.exchange(context, binding)
                        });
                    exchange.collect &= !disable_tool_calls;
                    let sent = forwarding
                        .as_ref()
                        .map_or(&[][..], ActiveForwarding::outbound);
                    let media = if disable_tool_calls {
                        Media::load_with_dispatch(&config, context, attachments, authorize_dispatch)
                            .await?
                    } else {
                        Media::load(&config, context, attachments).await
                    };
                    let request = self.responses.prepare_protocol(
                        model.identity().provider,
                        &config,
                        context,
                        tools.as_ref(),
                        sent,
                        &exchange,
                        media,
                    );
                    match request {
                        Ok(request) => {
                            let report_wait = on_wait.map(|hook| move |wait| hook(attempt, wait));
                            let report_wait = report_wait.as_ref().map(|hook| hook as &HttpWaitHook<'_>);
                            // Headers and JSON are ready. The lease sample and the first
                            // poll of the external request are separate operations.
                            if let Some(authorize) = authorize_dispatch {
                                authorize().await?;
                            }
                            if disable_tool_calls { diag::event("send", json!({})); }
                            let dispatched = Instant::now();
                            let mut last_report = dispatched;
                            let (mut text_bytes, mut reasoning_bytes) = (0usize, 0usize);
                            request.send(
                                &config,
                                |event| {
                                    if let AttemptEvent::ResponseHeaders(values) = event {
                                        received = Some(values.to_vec());
                                    } else {
                                        let elapsed = dispatched.elapsed();
                                        if disable_tool_calls {
                                            match &event {
                                                AttemptEvent::TextDelta(text) => text_bytes += text.len(),
                                                AttemptEvent::ReasoningDelta(text) => reasoning_bytes += text.len(),
                                                _ => {}
                                            }
                                            if first_token.is_none() || last_report.elapsed() >= Duration::from_secs(15) {
                                                diag::event("output", json!({"text_bytes": text_bytes, "reasoning_bytes": reasoning_bytes}));
                                                last_report = Instant::now();
                                            }
                                        }
                                        first_token.get_or_insert(elapsed);
                                        if matches!(event, AttemptEvent::TextDelta(_)) {
                                            text_first.get_or_insert(elapsed);
                                        }
                                        on_event(ModelEvent::Delta { attempt, event });
                                    }
                                },
                                report_wait,
                            )
                            .await
                            .map(|reply| {
                                continuation = reply
                                    .continuation
                                    .zip(binding)
                                    .map(|(reply, binding)| PendingNative { binding, reply });
                                reply.message
                            })
                            .map_err(ModelFailure::from)
                        }
                        Err(error) => Err(error.into()),
                    }
                }
                Err(failure) => Err(failure),
            };
            if disable_tool_calls && let Ok(reply) = &outcome {
                diag::event("validate", json!({"text_bytes": reply.content.len(),
                    "reasoning_bytes": reply.reasoning.len(),
                    "input_tokens": reply.usage.and_then(|u| u.prompt_tokens),
                    "output_tokens": reply.usage.and_then(|u| u.completion_tokens)}));
            }
            let duration = started.elapsed();
            let mut transport = None;
            if let Some(active) = &mut forwarding {
                let received = received.map(|headers| active.receive(&model.rules, headers));
                match active.seal(&self.forwarding, &scope.run_id, received.as_deref()) {
                    Ok(record) => transport = record,
                    Err(failure) => {
                        forwarding = None;
                        outcome = Err(failure);
                    }
                }
            }
            let mut summary_fallback = false;
            if let CallInput::Summary(messages) = &mut input
                && let Ok(reply) = &outcome
                && !reply.content.trim().is_empty()
                && let Err(rule) = compaction::checked_summary(&reply.content)
            {
                diag::event("invalid_summary", json!({"rule": rule}));
                if format_retries < compaction::FORMAT_RETRIES {
                    format_retries += 1;
                    compaction::correct_reminder(messages, &mut original_len, format_retries, rule);
                    outcome = Err(ModelFailure::preparation(FailureReason::InvalidSummary));
                } else {
                    // Only a complete nonblank reply qualifies. Never reuse a
                    // previous response after an empty reply or transport error.
                    summary_fallback = true;
                }
            }
            if disable_tool_calls {
                let reason = match &outcome {
                    Err(failure) => failure.reason.as_str(),
                    Ok(reply) if reply.content.trim().is_empty() => "empty_summary",
                    Ok(_) if summary_fallback => "format_fallback",
                    Ok(_) => "valid_summary",
                };
                diag::event("attempt_end", json!({"reason": reason, "attempt_ms": duration.as_millis()}));
            }
            on_event(ModelEvent::AttemptEnded {
                attempt,
                outcome: if outcome.is_ok() {
                    AttemptOutcome::Completed
                } else {
                    AttemptOutcome::Failed
                },
            });
            match outcome {
                Err(failure)
                    if !failure.reason.forwarding_storage_fault()
                        && failure.category != FailureCategory::ContextOverflow
                        && (failure.reason == FailureReason::InvalidSummary || model_attempt <= model.max_retries()) =>
                {
                    let budget_attempt = if failure.reason == FailureReason::InvalidSummary {
                        format_retries
                    } else {
                        model_attempt
                    };
                    let delay = retry_delay(budget_attempt, failure.suggested_delay);
                    if disable_tool_calls {
                        diag::event("retry", json!({"reason": failure.reason.as_str(), "delay_ms": delay.as_millis()}));
                    }
                    on_event(ModelEvent::RetryScheduled(RetryNotice {
                        attempt,
                        failure,
                        retry_after: delay,
                    }));
                    retries.push(RetryRecord {
                        attempt,
                        failure,
                        retry_after: delay,
                        transport,
                    });
                    if delay.is_zero() {
                        tokio::task::yield_now().await;
                    } else {
                        tokio::time::sleep(delay).await;
                    }
                }
                outcome => {
                    let continuation = continuation.filter(|_| outcome.is_ok());
                    return Ok(ModelCallResult {
                        model: model.identity().clone(),
                        outcome,
                        summary_fallback,
                        continuation,
                        attempts: attempt,
                        retries,
                        transport,
                        forwarding: forwarding.map(ActiveForwarding::into_state),
                        duration,
                        first_token,
                        text_first,
                    });
                }
            }
        }
    }

    fn prepare(
        &self,
        model: &EffectiveModel,
        scope: &ModelScope,
        secrets: Option<&dyn ModelSecretOpener>,
    ) -> Result<ResponsesConfig, ModelFailure> {
        if !model.rules.is_empty() {
            self.forwarding.check(scope, &model.source.base_url)?;
        }
        model.prepare(&scope.session_id, secrets)
    }
}

fn retry_delay(attempt: u64, suggested: Option<Duration>) -> Duration {
    const CAP: Duration = Duration::from_secs(30);
    let delay =
        suggested.unwrap_or_else(|| Duration::from_secs(1 << attempt.saturating_sub(1).min(5)));
    delay.min(CAP)
}

#[cfg(test)]
mod tests {
    use super::retry_delay;
    use std::time::Duration;

    // @proves R-02
    // @scenario model-all-failures-bounded-retry@43581975ea845828
    #[test]
    fn backoff_uses_the_r02_schedule_and_caps_adapter_suggestions() {
        let expected = [1, 2, 4, 8, 16, 30, 30, 30, 30, 30];
        for (index, seconds) in expected.into_iter().enumerate() {
            assert_eq!(
                retry_delay(index as u64 + 1, None),
                Duration::from_secs(seconds)
            );
        }
        for (suggested, chosen) in [(0, 0), (125, 125), (45_000, 30_000)] {
            assert_eq!(
                retry_delay(5, Some(Duration::from_millis(suggested))),
                Duration::from_millis(chosen)
            );
        }
    }
}
