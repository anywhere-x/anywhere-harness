use std::fmt;
use std::num::NonZeroU64;
use std::sync::OnceLock;
use std::time::Duration;

use anywhere_engine_core::{Message, ModelFailed, PortError, PortFuture};
use anywhere_engine_store::store::CompactionHookNote;
use serde_json::Value;

use crate::context_projection::estimate_request_tokens;
use crate::model_http::{
    AttemptEvent, HttpWait, ModelAttachmentReader, ResponsesTool, media::AttachmentAccess,
};
use crate::model_port::{
    AttemptDispatchCheck, AttemptOutcome, AttemptWaitHook, EffectiveModel, ForwardingState,
    ModelEvent, ModelPolicy, ModelScope, ModelSecretOpener,
    native::{ModelContinuations, ModelSlots, NativeInput, RunNativeContinuations},
};
use crate::prompts::{PromptIdentity, system_messages};
use crate::run_state::{EffectiveConfig, RunIdentity};

use super::{
    ModelExchange, ModelRetry, ModelTiming, RunModel, SummaryDraft, SummaryFailure, compaction,
};

/// The hook runs synchronously on the active Run. It must do bounded work and
/// may drop events; any background publication must enforce the Run's writer binding.
pub type RunProgress<'a> = dyn for<'event> Fn(RunProgressEvent<'event>) + Send + Sync + 'a;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RunProgressEvent<'a> {
    pub run: &'a RunIdentity,
    pub step: NonZeroU64,
    pub attempt: u64,
    pub kind: RunProgressKind<'a>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum RunProgressKind<'a> {
    AttemptStarted,
    TextDelta(&'a str),
    ReasoningDelta(&'a str),
    /// A model tool-call fragment. A missing identity field has not changed.
    /// `title` is the display title declared by the active tool declaration.
    ToolCallDelta {
        index: u64,
        call_id: Option<&'a str>,
        name: Option<&'a str>,
        arguments: &'a str,
        title: Option<&'a str>,
    },
    /// Ends a settled attempt before any retry wait. An abandoned future emits no
    /// end event. The authoritative model result is the caller's Store commit.
    AttemptEnded {
        outcome: AttemptOutcome,
    },
    RetryScheduled {
        delay: Duration,
    },
}

impl fmt::Debug for RunProgressKind<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AttemptStarted => f.write_str("AttemptStarted"),
            Self::TextDelta(_) => f.write_str("TextDelta(..)"),
            Self::ReasoningDelta(_) => f.write_str("ReasoningDelta(..)"),
            Self::ToolCallDelta { index, .. } => f
                .debug_struct("ToolCallDelta")
                .field("index", index)
                .finish_non_exhaustive(),
            Self::AttemptEnded { outcome } => f
                .debug_struct("AttemptEnded")
                .field("outcome", outcome)
                .finish(),
            Self::RetryScheduled { delay } => f
                .debug_struct("RetryScheduled")
                .field("delay", delay)
                .finish(),
        }
    }
}

pub type RunHttpWaitHook<'a> = dyn for<'event> Fn(RunHttpWait<'event>) + Send + Sync + 'a;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RunHttpWait<'a> {
    pub run: &'a RunIdentity,
    pub step: NonZeroU64,
    pub attempt: u64,
    pub wait: HttpWait,
}

/// Bind the HTTP policy and signed-in product to an execution. The resolver
/// provides the active tool catalogue from the committed configuration.
pub struct ResponsesRunModel<'a, D> {
    policy: &'a ModelPolicy,
    product_id: &'a str,
    secrets: Option<&'a dyn ModelSecretOpener>,
    declare_tools: D,
    agent_role: Option<&'a OnceLock<bool>>,
    attachment_reader: Option<&'a dyn ModelAttachmentReader>,
    attempt_started: Option<
        &'a (dyn for<'event> Fn(&'event RunIdentity, NonZeroU64, u64, &'event EffectiveConfig)
            + Send
            + Sync
            + 'a),
    >,
    progress: Option<&'a RunProgress<'a>>,
    http_wait: Option<&'a RunHttpWaitHook<'a>>,
}

impl<'a, D> ResponsesRunModel<'a, D> {
    pub fn new(
        policy: &'a ModelPolicy,
        product_id: &'a str,
        secrets: Option<&'a dyn ModelSecretOpener>,
        declare_tools: D,
    ) -> Self {
        Self {
            policy,
            product_id,
            secrets,
            declare_tools,
            agent_role: None,
            attachment_reader: None,
            attempt_started: None,
            progress: None,
            http_wait: None,
        }
    }

    /// Consume the role bound by the committed Run snapshot in the scheduler.
    pub fn with_agent_role(mut self, role: &'a OnceLock<bool>) -> Self {
        self.agent_role = Some(role);
        self
    }

    fn is_main(&self) -> Option<bool> {
        self.agent_role
            .map_or(Some(true), |role| role.get().copied())
    }

    /// Resolve media references through this Run's authorized Device reader.
    pub fn with_attachment_reader(mut self, reader: &'a dyn ModelAttachmentReader) -> Self {
        self.attachment_reader = Some(reader);
        self
    }

    /// Observe attempts made through the step-aware Runtime entry point.
    pub fn with_progress(mut self, progress: &'a RunProgress<'a>) -> Self {
        self.progress = Some(progress);
        self
    }

    /// Synchronously observe each normal model attempt with the effective
    /// configuration used for that step, right before `RunProgressKind::AttemptStarted`
    /// is delivered to the progress hook. Compaction summaries never invoke this hook.
    pub fn with_attempt_started(
        mut self,
        attempt_started: &'a (dyn for<'event> Fn(
            &'event RunIdentity,
            NonZeroU64,
            u64,
            &'event EffectiveConfig,
        ) + Send
            + Sync
            + 'a),
    ) -> Self {
        self.attempt_started = Some(attempt_started);
        self
    }

    /// Observe monotonic HTTP wait intervals for the current step and attempt.
    pub fn with_http_wait(mut self, http_wait: &'a RunHttpWaitHook<'a>) -> Self {
        self.http_wait = Some(http_wait);
        self
    }
}

impl<D> RunModel for ResponsesRunModel<'_, D>
where
    D: Fn(&EffectiveConfig) -> Result<Vec<ResponsesTool>, ModelFailed> + Sync,
{
    type Forwarding = ForwardingState;

    fn estimate_context_tokens(
        &self,
        run: &RunIdentity,
        config: &EffectiveConfig,
        context: &[Message],
    ) -> Option<u64> {
        let tools = (self.declare_tools)(config).ok()?;
        estimate_request_tokens(
            config.value.get("model")?,
            &config.value,
            self.is_main()?,
            PromptIdentity { session_id: &run.session_id, agent_id: &run.agent_id },
            context,
            &tools,
        )
    }

    fn summarize<'a>(
        &'a self,
        run: &'a RunIdentity,
        config: &'a EffectiveConfig,
        folded: &'a [Message],
        instruction: Option<&'a str>,
        notes: &'a [CompactionHookNote],
    ) -> PortFuture<'a, Result<SummaryDraft, SummaryFailure>> {
        Box::pin(async move {
            self.invoke_summary(run, config, folded, instruction, notes, None, None)
                .await
                .expect("this call has no Runtime dispatch check")
        })
    }

    fn summarize_with_dispatch<'a>(
        &'a self,
        run: &'a RunIdentity,
        config: &'a EffectiveConfig,
        folded: &'a [Message],
        instruction: Option<&'a str>,
        notes: &'a [CompactionHookNote],
        authorize_dispatch: &'a AttemptDispatchCheck<'a>,
    ) -> PortFuture<'a, Result<Result<SummaryDraft, SummaryFailure>, PortError>> {
        Box::pin(self.invoke_summary(
            run,
            config,
            folded,
            instruction,
            notes,
            None,
            Some(authorize_dispatch),
        ))
    }

    fn summarize_with_continuations<'a>(
        &'a self,
        run: &'a RunIdentity,
        config: &'a EffectiveConfig,
        folded: &'a [Message],
        instruction: Option<&'a str>,
        notes: &'a [CompactionHookNote],
        continuation: ModelContinuations<'a>,
    ) -> PortFuture<'a, Result<Result<SummaryDraft, SummaryFailure>, PortError>> {
        Box::pin(self.invoke_summary(
            run,
            config,
            folded,
            instruction,
            notes,
            Some((continuation.history, continuation.slots)),
            Some(continuation.authorize_dispatch),
        ))
    }

    fn recover_forwarding(
        &self,
        record: Value,
    ) -> Result<Self::Forwarding, crate::run_state::IntakeError> {
        ForwardingState::from_committed(record)
            .map_err(|_| crate::run_state::IntakeError::InvalidProjection)
    }

    fn call<'a>(
        &'a self,
        run: &'a RunIdentity,
        config: &'a EffectiveConfig,
        context: &'a [Message],
        previous: Option<Self::Forwarding>,
    ) -> PortFuture<'a, ModelExchange<Self::Forwarding>> {
        Box::pin(async move {
            self.invoke(run, None, config, context, previous, None)
                .await
                .expect("this call has no Runtime dispatch check")
        })
    }

    fn call_with_continuations<'a>(
        &'a self,
        run: &'a RunIdentity,
        step: NonZeroU64,
        config: &'a EffectiveConfig,
        context: &'a [Message],
        previous: Option<Self::Forwarding>,
        continuation: ModelContinuations<'a>,
    ) -> PortFuture<'a, Result<ModelExchange<Self::Forwarding>, PortError>> {
        self.invoke(
            run,
            Some(step),
            config,
            context,
            previous,
            Some(continuation),
        )
    }
}

impl<D> ResponsesRunModel<'_, D>
where
    D: Fn(&EffectiveConfig) -> Result<Vec<ResponsesTool>, ModelFailed> + Sync,
{
    fn request_context(
        &self,
        run: &RunIdentity,
        config: &EffectiveConfig,
        context: &[Message],
    ) -> Option<(Vec<Message>, usize)> {
        let identity = PromptIdentity { session_id: &run.session_id, agent_id: &run.agent_id };
        let mut messages = system_messages(&config.value, self.is_main()?, identity);
        let system_prefix = messages.len();
        messages.extend_from_slice(context);
        Some((messages, system_prefix))
    }

    fn attachment_access<'a>(
        &'a self,
        run: &'a RunIdentity,
        config: &'a EffectiveConfig,
    ) -> Option<AttachmentAccess<'a>> {
        self.attachment_reader.map(|reader| AttachmentAccess {
            reader,
            run,
            config,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn invoke_summary<'a>(
        &'a self,
        run: &'a RunIdentity,
        config: &'a EffectiveConfig,
        folded: &'a [Message],
        instruction: Option<&'a str>,
        notes: &'a [CompactionHookNote],
        continuation: Option<(&'a RunNativeContinuations, &'a ModelSlots)>,
        authorize_dispatch: Option<&'a AttemptDispatchCheck<'a>>,
    ) -> Result<Result<SummaryDraft, SummaryFailure>, PortError> {
        let model = match EffectiveModel::parse(config.value.get("model").unwrap_or(&Value::Null)) {
            Ok(model) => model,
            Err(error) => return Ok(Err(SummaryFailure::InvalidConfig(error))),
        };
        let Some((mut messages, system_prefix)) = self.request_context(run, config, folded) else {
            return Ok(Err(SummaryFailure::Unavailable));
        };
        let prompt = config
            .value
            .get("context")
            .and_then(|context| context["compaction_prompt"].as_str());
        messages.push(compaction::summary_reminder(prompt, instruction, notes));
        let scope = ModelScope {
            product_id: self.product_id.into(),
            session_id: run.session_id.clone(),
            agent_id: run.agent_id.clone(),
            run_id: run.run_id.clone(),
            purpose: "compaction".into(),
        };
        let result = self
            .policy
            .call_summary(
                &model,
                &scope,
                &messages,
                || (self.declare_tools)(config),
                self.secrets,
                continuation.map(|(history, slots)| NativeInput {
                    history,
                    slots,
                    system_prefix,
                }),
                self.attachment_access(run, config),
                authorize_dispatch,
            )
            .await?;
        Ok(compaction::summary_result(result))
    }

    fn invoke<'a>(
        &'a self,
        run: &'a RunIdentity,
        step: Option<NonZeroU64>,
        config: &'a EffectiveConfig,
        context: &'a [Message],
        previous: Option<ForwardingState>,
        continuation: Option<ModelContinuations<'a>>,
    ) -> PortFuture<'a, Result<ModelExchange<ForwardingState>, PortError>> {
        Box::pin(async move {
            let model =
                match EffectiveModel::parse(config.value.get("model").unwrap_or(&Value::Null)) {
                    Ok(model) => model,
                    Err(error) => {
                        return Ok(failed(ModelFailed {
                            category: "fatal".into(),
                            detail: error.to_string(),
                        }));
                    }
                };
            let scope = ModelScope {
                product_id: self.product_id.into(),
                session_id: run.session_id.clone(),
                agent_id: run.agent_id.clone(),
                run_id: run.run_id.clone(),
                purpose: "main".into(),
            };
            let Some((messages, system_prefix)) = self.request_context(run, config, context) else {
                return Ok(failed(ModelFailed {
                    category: "fatal".into(),
                    detail: "Agent role was not bound from the Run snapshot".into(),
                }));
            };
            let progress = self.progress.zip(step);
            let attempt_started = self.attempt_started.zip(step);
            let report_progress = |event: ModelEvent<'_>| {
                if let ModelEvent::AttemptStarted { attempt } = event
                    && let Some((hook, step)) = attempt_started
                {
                    hook(run, step, attempt, config);
                }
                if let Some((hook, step)) = progress {
                    let (attempt, kind) = match event {
                        ModelEvent::AttemptStarted { attempt } => (attempt, RunProgressKind::AttemptStarted),
                        ModelEvent::Delta {
                            attempt,
                            event: AttemptEvent::TextDelta(text),
                        } => (attempt, RunProgressKind::TextDelta(text)),
                        ModelEvent::Delta {
                            attempt,
                            event: AttemptEvent::ReasoningDelta(text),
                        } => (attempt, RunProgressKind::ReasoningDelta(text)),
                        ModelEvent::Delta {
                            attempt,
                            event:
                                AttemptEvent::ToolCallDelta {
                                    output_index,
                                    call_id,
                                    name,
                                    arguments_delta,
                                    title,
                                },
                        } => (
                            attempt,
                            RunProgressKind::ToolCallDelta {
                                index: output_index,
                                call_id,
                                name,
                                arguments: arguments_delta,
                                title,
                            },
                        ),
                        ModelEvent::Delta { .. } => return,
                        ModelEvent::AttemptEnded { attempt, outcome } => {
                            (attempt, RunProgressKind::AttemptEnded { outcome })
                        }
                        ModelEvent::RetryScheduled(retry) => (
                            retry.attempt,
                            RunProgressKind::RetryScheduled {
                                delay: retry.retry_after,
                            },
                        ),
                    };
                    hook(RunProgressEvent {
                        run,
                        step,
                        attempt,
                        kind,
                    });
                }
            };
            let report_wait = self.http_wait.zip(step).map(|(hook, step)| {
                move |attempt, wait| {
                    hook(RunHttpWait {
                        run,
                        step,
                        attempt,
                        wait,
                    })
                }
            });
            let report_wait = report_wait
                .as_ref()
                .map(|hook| hook as &AttemptWaitHook<'_>);
            let input = continuation.as_ref().map(|continuation| NativeInput {
                history: continuation.history,
                slots: continuation.slots,
                system_prefix,
            });
            let result = self
                .policy
                .call_preparing_tools_with_wait(
                    &model,
                    &scope,
                    &messages,
                    || (self.declare_tools)(config),
                    previous.as_ref(),
                    self.secrets,
                    report_progress,
                    report_wait,
                    input,
                    self.attachment_access(run, config),
                    continuation.as_ref().map(|claim| claim.authorize_dispatch),
                )
                .await?;
            if let Some(continuation) = continuation {
                continuation.history.pending = result.continuation;
            }
            Ok(ModelExchange {
                outcome: result.outcome.map_err(Into::into),
                retries: result
                    .retries
                    .into_iter()
                    .map(|retry| ModelRetry {
                        failure: ModelFailed {
                            category: retry.failure.category.as_str().into(),
                            detail: retry.failure.reason.as_str().into(),
                        },
                        delayed_by: retry.retry_after,
                        transport: retry.transport.map(|record| record.into_value()),
                    })
                    .collect(),
                forwarding: result.forwarding,
                transport: result.transport.map(|record| record.into_value()),
                timing: Some(ModelTiming {
                    duration: result.duration,
                    first_token: result.first_token,
                    text_first: result.text_first,
                }),
            })
        })
    }
}

fn failed(failure: ModelFailed) -> ModelExchange<ForwardingState> {
    ModelExchange {
        outcome: Err(failure),
        retries: Vec::new(),
        forwarding: None,
        transport: None,
        timing: Some(ModelTiming {
            duration: Duration::ZERO,
            first_token: None,
            text_first: None,
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;
    use std::sync::Mutex;

    use anywhere_engine_core::UserMessage;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    use crate::model_http::ResponsesClient;

    use super::*;

    fn sse(kind: &str, mut body: Value) -> String {
        body["type"] = json!(kind);
        format!("event: {kind}\ndata: {body}\n\n")
    }

    fn effective(base_url: &str, seq: u64, retries: u64, term: &str) -> EffectiveConfig {
        EffectiveConfig {
            source_seq: NonZeroU64::new(seq).unwrap(),
            value: json!({
                "model": {
                    "provider": "openai-responses",
                    "id": "fixture-model",
                    "name": "fixture-model",
                    "base_url": base_url,
                    "max_retries": retries,
                },
                "model_output_redaction": [term],
            })
            .as_object()
            .unwrap()
            .clone()
            .into(),
        }
    }

    // @proves CF-30 CF-03
    #[tokio::test]
    async fn attempt_started_binds_each_step_config_before_progress_and_skips_compaction() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let ok_body = sse(
            "response.output_text.delta",
            json!({"output_index":0,"delta":"ok"}),
        ) + &sse(
            "response.completed",
            json!({"response":{"status":"completed"}}),
        );
        let summary_body = sse(
            "response.output_text.delta",
            json!({"output_index":0,"delta":"---\nname: 合成摘要\n---\n\n## Current Goal and Progress\nprogress\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone"}),
        ) + &sse(
            "response.completed",
            json!({"response":{"status":"completed","usage":{"input_tokens":10,"output_tokens":5}}}),
        );
        let server = tokio::spawn({
            let ok_body = ok_body.clone();
            let summary_body = summary_body.clone();
            async move {
                for (status, extra_headers, body) in [
                    // Step 1 attempt 1
                    ("200 OK", "Content-Type: text/event-stream\r\n", ok_body.as_str()),
                    // Step 2 attempt 1 (retryable failure with zero Retry-After)
                    (
                        "500 Internal Server Error",
                        "Content-Type: application/json\r\nRetry-After: 0\r\n",
                        r#"{"error":{"code":"server_error","message":"synthetic"}}"#,
                    ),
                    // Step 2 attempt 2
                    ("200 OK", "Content-Type: text/event-stream\r\n", ok_body.as_str()),
                    // Compaction summary call
                    ("200 OK", "Content-Type: text/event-stream\r\n", summary_body.as_str()),
                ] {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut reader = BufReader::new(&mut stream);
                    let mut line = String::new();
                    let mut content_len = 0usize;
                    loop {
                        line.clear();
                        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
                        if line == "\r\n" {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':')
                            && k.eq_ignore_ascii_case("content-length")
                        {
                            content_len = v.trim().parse().unwrap();
                        }
                    }
                    let mut req_body = vec![0u8; content_len];
                    reader.read_exact(&mut req_body).await.unwrap();
                    let response = format!(
                        "HTTP/1.1 {status}\r\n{extra_headers}Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    stream.write_all(response.as_bytes()).await.unwrap();
                }
            }
        });

        let policy = ModelPolicy::new(ResponsesClient::new().unwrap());
        let trace = Mutex::new(Vec::<String>::new());
        let on_attempt = |_run: &RunIdentity, step: NonZeroU64, attempt: u64, cfg: &EffectiveConfig| {
            let term = cfg.value["model_output_redaction"][0].as_str().unwrap();
            trace.lock().unwrap().push(format!(
                "attempt_started:step={}:attempt={}:seq={}:term={term}",
                step.get(),
                attempt,
                cfg.source_seq.get(),
            ));
        };
        let on_progress = |event: RunProgressEvent<'_>| {
            if matches!(event.kind, RunProgressKind::AttemptStarted) {
                trace.lock().unwrap().push(format!(
                    "progress_started:step={}:attempt={}",
                    event.step.get(),
                    event.attempt,
                ));
            }
        };
        let model = ResponsesRunModel::new(&policy, "fixture-product", None, |_: &EffectiveConfig| {
            Ok(Vec::new())
        })
        .with_attempt_started(&on_attempt)
        .with_progress(&on_progress);

        let run = RunIdentity {
            product_id: "fixture-product".into(),
            session_id: "s".into(),
            agent_id: "m".into(),
            run_id: "r".into(),
        };
        let messages = [Message::User(UserMessage {
            content: "hello".into(),
            ..Default::default()
        })];
        let mut history = RunNativeContinuations::default();
        let slots = ModelSlots::new();
        let cfg1 = effective(&base_url, 1, 0, "合成一步词");
        let allow1 = || -> PortFuture<'_, Result<(), PortError>> { Box::pin(async { Ok(()) }) };
        let exchange1 = model
            .call_with_continuations(
                &run,
                NonZeroU64::new(1).unwrap(),
                &cfg1,
                &messages,
                None,
                ModelContinuations {
                    history: &mut history,
                    slots: &slots,
                    authorize_dispatch: &allow1,
                },
            )
            .await
            .unwrap();
        assert!(exchange1.outcome.is_ok());

        let cfg2 = effective(&base_url, 2, 1, "合成二步词");
        let allow2 = || -> PortFuture<'_, Result<(), PortError>> { Box::pin(async { Ok(()) }) };
        let exchange2 = model
            .call_with_continuations(
                &run,
                NonZeroU64::new(2).unwrap(),
                &cfg2,
                &messages,
                None,
                ModelContinuations {
                    history: &mut history,
                    slots: &slots,
                    authorize_dispatch: &allow2,
                },
            )
            .await
            .unwrap();
        assert!(exchange2.outcome.is_ok());
        assert_eq!(exchange2.retries.len(), 1);

        let cfg3 = effective(&base_url, 3, 0, "合成压缩词");
        let summary = model.summarize(&run, &cfg3, &messages, None, &[]).await;
        assert!(summary.is_ok());

        server.await.unwrap();
        assert_eq!(
            *trace.lock().unwrap(),
            vec![
                "attempt_started:step=1:attempt=1:seq=1:term=合成一步词",
                "progress_started:step=1:attempt=1",
                "attempt_started:step=2:attempt=1:seq=2:term=合成二步词",
                "progress_started:step=2:attempt=1",
                "attempt_started:step=2:attempt=2:seq=2:term=合成二步词",
                "progress_started:step=2:attempt=2",
            ]
        );
    }
}
