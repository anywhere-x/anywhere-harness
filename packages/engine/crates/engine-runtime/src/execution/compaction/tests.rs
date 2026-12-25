use anywhere_engine_core::{
    AssistantMessage, Attachment, ModelFailed, PortFuture, ToolCall, ToolMessage, ToolStatus,
    UserMessage,
};
use serde_json::json;
use tokio::{
    io::AsyncReadExt,
    sync::oneshot,
    time::{Instant, timeout},
};

use crate::{
    self as runtime,
    execution::{ResponsesRunModel, RunModel},
    model_http::{FailureCategory, ModelAttachmentReader, ResponsesTool},
    run_state::{EffectiveConfig, RunIdentity, RunStateError},
};

use super::super::lease::StopReason;
use super::*;

#[path = "../../../tests/support/compaction_http.rs"]
mod http;
use http::{LIMIT, fixture, receive, receive_at, reply};

fn no_tools(_: &EffectiveConfig) -> Result<Vec<ResponsesTool>, ModelFailed> {
    Ok(Vec::new())
}

fn user(content: &str) -> Message {
    Message::User(UserMessage {
        content: content.into(),
        ..Default::default()
    })
}

// @scenario folded-context-body-release@10aeae6eca2cd4fe
// @proves CP-03 CP-04 CP-07
#[test]
fn tail_cut_keeps_the_actual_row_index_and_does_not_split_a_call_group() {
    let call = ToolCall {
        id: "call-a".into(),
        name: "fixture".into(),
        ..Default::default()
    };
    let messages = [
        Message::SummaryInfo(anywhere_engine_core::SummaryInfo {
            content: "Old summary".into(),
            ..Default::default()
        }),
        user("Old message"),
        Message::Assistant(AssistantMessage {
            tool_calls: vec![call.clone()],
            ..Default::default()
        }),
        user("An input that precedes the settled result"),
        Message::Tool(ToolMessage::new(
            &call,
            "Tool result",
            ToolStatus::Completed,
        )),
        user("Newest"),
    ];
    let coordinates = [(77, 0), (31, 1), (38, 0), (51, 0), (59, 2), (84, 0)]
        .map(|(seq, idx)| anywhere_engine_store::store::ContextCoordinate { seq, idx });
    let run = RunIdentity {
        product_id: "fixture".to_owned(),
        session_id: "s".into(),
        agent_id: "a".into(),
        run_id: "r".into(),
    };
    let draft = |messages, coordinates, reserve| {
        super::runner::Draft::from_context(messages, coordinates, reserve, &run, None)
    };
    for (reserve, expected) in [
        (0, coordinates[5]),
        (3, coordinates[2]),
        (1000, coordinates[1]),
    ] {
        assert_eq!(
            draft(&messages[..], &coordinates[..], reserve)
                .unwrap()
                .unwrap()
                .cut,
            expected
        );
    }
    assert!(draft(&messages[..], &coordinates[1..], 20).is_err());
    assert!(
        draft(&messages[..1], &coordinates[..1], 20)
            .unwrap()
            .is_none()
    );
    assert!(
        draft(&messages[2..5], &coordinates[2..5], 0)
            .unwrap()
            .is_none()
    );
}

// @proves CP-05 CP-17 R-02
// @scenario compaction-environment-baseline@17c4e0a5e800aeba
// @scenario compaction-summary-handoff@1181979e82fbeae9
#[tokio::test]
async fn summary_retries_through_http_with_folded_history_and_keeps_usage() {
    timeout(LIMIT, async {
        let (listener, policy, config, run) = fixture(2).await;
        let server = tokio::spawn(async move {
            let (stream, first) = receive(&listener).await;
            reply(stream, "429 Too Many Requests", "Retry-After: 0\r\n", "").await;
            let (stream, truncated) = receive(&listener).await;
            assert_eq!(first, truncated);
            reply(stream, "200 OK", "Content-Type: text/event-stream\r\n", "data: {\"type\":\"response.output_text.delta\",\"delta\":\"incomplete\"}\n\n").await;
            let (stream, last) = receive(&listener).await;
            assert_eq!(first, last);
            assert_eq!(last["model"], "summary-fixture");
            assert!(last.get("tools").is_none());
            let input = last["input"].as_array().unwrap();
            // CF-22: engine, persona and the identity chapter, then the folded user
            // turn and the summary reminder. The summary call runs as the same agent.
            assert_eq!(input.len(), 5);
            assert!(input[..3].iter().all(|item| item["role"] == "system"));
            assert!(input[2]["content"].as_str().unwrap().starts_with("# Current identity\n"));
            assert_eq!(input[3]["role"], "user");
            assert!(input[3]["content"].as_str().unwrap().starts_with("<user received_at="));
            assert!(input[3]["content"].as_str().unwrap().ends_with(">TEXT KEPT IN THE SUMMARY ONLY</user>"));
            assert_eq!(input[4]["role"], "user");
            let prompt = input[4]["content"].as_str().unwrap();
            assert!(prompt.starts_with("<system-reminder"));
            let sections: Vec<_> = prompt.lines().filter_map(|line| line.strip_prefix("## ")).collect();
            assert_eq!(sections, ["Current Goal and Progress", "Key Decisions and Constraints", "Open Items and Next Steps", "Key References", "Current Environment"]);
            assert!(prompt.is_ascii(), "the built-in prompt and the supplied fixture text are English");
            assert!(prompt.contains("- preserve-fixture: preserve this detail"));
            assert!(prompt.contains("manual-once: preserve the exact failing assertion"));
            let (_, environment) = prompt.split_once("## Current Environment\n").unwrap();
            assert!(environment.contains("Omit any environment item that was not explicitly declared in the folded segment"));
            assert!(environment.contains("If the folded segment declares no environment facts, write only None in this section"));
            assert!(!environment.contains("Mark unknown facts as unknown"));
            reply(stream, "200 OK", "Content-Type: text/event-stream\r\n", concat!(
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"---\\nname: Earlier work\\n---\\n\\n## Current Goal and Progress\\na durable handoff\\n\\n## Key Decisions and Constraints\\nNone\\n\\n## Open Items and Next Steps\\nNone\\n\\n## Key References\\nNone\\n\\n## Current Environment\\nNone\"}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":91,\"output_tokens\":12}}}\n\n"
            )).await;
        });
        let folded = [user("TEXT KEPT IN THE SUMMARY ONLY")];
        let model = ResponsesRunModel::new(&policy, "product", None, no_tools);
        let notes = [CompactionHookNote {
            id: "preserve-fixture".into(),
            text: "preserve this detail".into(),
        }];
        let summary = model
            .summarize(
                &run,
                &config,
                &folded,
                Some("manual-once: preserve the exact failing assertion"),
                &notes,
            )
            .await
            .unwrap();
        assert!(summary.text.contains("a durable handoff"));
        assert_eq!(summary.model, "summary-fixture");
        let usage = summary.usage.unwrap();
        assert_eq!((usage.prompt_tokens, usage.completion_tokens), (Some(91), Some(12)));
        server.await.unwrap();
    }).await.unwrap();
}

const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aJ1sAAAAASUVORK5CYII=";

#[derive(Default)]
struct FixtureMedia(std::sync::Mutex<Vec<&'static str>>);

impl ModelAttachmentReader for FixtureMedia {
    fn read_attachment<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        attachment: &'a Attachment,
        max_bytes: usize,
    ) -> PortFuture<'a, Option<Vec<u8>>> {
        Box::pin(async move {
            use base64::{Engine, engine::general_purpose::STANDARD};
            let bytes = STANDARD.decode(PNG).unwrap();
            assert_eq!(attachment.device_id, "fixture-device");
            assert_eq!(max_bytes, bytes.len());
            self.0.lock().unwrap().push("read");
            Some(bytes)
        })
    }
}

fn image(path: &str) -> Attachment {
    Attachment {
        uri: None,
        device_id: "fixture-device".into(),
        path: path.into(),
        mime_type: "image/png".into(),
        filename: "fixture.png".into(),
        size: 68,
        tokens_estimated: Some(1),
    }
}

// @proves CP-05 M-06
#[tokio::test]
async fn summary_projects_the_same_media_reminders_and_tool_pairs_for_all_protocols() {
    use std::sync::{Arc, OnceLock, atomic::{AtomicUsize, Ordering}};

    for (protocol, path, sequence, normal_choice, summary_choice) in [
        ("openai-responses", "/v1/responses", "input", json!("required"), json!("none")),
        ("openai-chat", "/v1/chat/completions", "messages", json!("required"), json!("none")),
        ("anthropic-messages", "/v1/messages", "messages", json!({"type":"any"}), json!({"type":"none"})),
    ] {
        timeout(LIMIT, async {
            let (listener, policy, mut config, run) = fixture(0).await;
            let active = Arc::make_mut(&mut config.value);
            let model_config = active.get_mut("model").unwrap();
            model_config["provider"] = json!(protocol);
            model_config["input_types"] = json!(["image/png"]);
            model_config["extra_body"] = json!({"tool_choice":normal_choice});
            active.insert(
                "context".into(),
                json!({"compaction_prompt": "请为发布工程师写一份交接摘要。"}),
            );
            let role = OnceLock::from(false);
            let media = FixtureMedia::default();
            let model = ResponsesRunModel::new(&policy, "product", None, |_: &EffectiveConfig| {
                Ok(vec![ResponsesTool {
                    custom_grammar: None,
                    name: "Fixture".into(),
                    description: "Returns a fixture".into(),
                    parameters: json!({"type":"object","properties":{"label":{"type":"string"}}}),
                    side_effect: false,
                    inbox_wait_only: false,
                    title: None,
                }])
            }).with_agent_role(&role).with_attachment_reader(&media);
            let mut older = UserMessage { content: "older-message".into(), ..Default::default() };
            older.attachments.push(image("/fixture/user.png"));
            let call = ToolCall {
                id: "folded-call".into(), name: "Fixture".into(),
                arguments: [("label".into(), anywhere_engine_core::Value::String("folded-argument".into()))].into_iter().collect(),
                ..Default::default()
            };
            let mut tool = ToolMessage::new(&call, "folded-result", ToolStatus::Completed);
            tool.attachments.push(image("/fixture/tool.png"));
            let context = [
                Message::User(older),
                Message::SystemReminder(SystemReminder { kind: "model_init".into(), content: "older-environment".into(), ..Default::default() }),
                Message::Assistant(AssistantMessage { tool_calls: vec![call], ..Default::default() }),
                Message::Tool(tool),
                Message::SystemReminder(SystemReminder { kind: "model_changed".into(), content: "retained-environment".into(), ..Default::default() }),
            ];
            let folded = &context[..context.len() - 1];
            let requests = async {
                let (stream, normal) = receive_at(&listener, path).await;
                reply(stream, "400 Bad Request", "Content-Type: application/json\r\n", "{}").await;
                let (stream, summary) = receive_at(&listener, path).await;
                let before = normal[sequence].as_array().unwrap();
                let after = summary[sequence].as_array().unwrap();
                assert_eq!(&after[..after.len() - 1], &before[..before.len() - 1], "{protocol}");
                if protocol == "anthropic-messages" {
                    assert!(normal["system"].is_string());
                    assert_eq!(summary["system"], normal["system"]);
                } else {
                    assert_eq!(before[0]["role"], "system");
                }
                assert_eq!(normal["tool_choice"], normal_choice);
                assert_eq!(summary["tool_choice"], summary_choice);
                assert_eq!(normal["tools"].as_array().unwrap().len(), 1);
                assert_eq!(summary["tools"], normal["tools"]);
                let last = after.last().unwrap();
                assert_eq!(last["role"], "user");
                let prompt = last["content"].as_str().unwrap();
                assert!(prompt.starts_with("<system-reminder kind=\"context_compaction_request\""));
                assert!(prompt.contains("请为发布工程师写一份交接摘要。"));
                assert!(prompt.contains("preserve the release command"));
                let template = prompt.split_once("```markdown\n").unwrap().1.split_once("\n```").unwrap().0;
                assert!(parse_summary(template).is_some(), "the example itself must pass validation");
                assert!(!prompt.contains("- ## Current Goal and Progress"));
                assert!(prompt.contains("without the outer code fence"));
                assert!(!normal.to_string().contains("preserve the release command"));
                let wire = summary.to_string();
                assert_eq!(wire.matches(PNG).count(), 2);
                for expected in ["folded-call", "folded-argument", "folded-result", "older-environment"] {
                    assert!(wire.contains(expected), "{protocol} omitted {expected}");
                }
                assert!(!wire.contains("retained-environment"));
                reply(stream, "400 Bad Request", "Content-Type: application/json\r\n", "{}").await;
            };
            let denial = AtomicUsize::new(0);
            let gate = || -> PortFuture<'_, Result<(), PortError>> {
                Box::pin(async {
                    let mut events = media.0.lock().unwrap();
                    events.push("authorize");
                    if events.len() == denial.load(Ordering::Relaxed) {
                        return Err(RunStateError::LeaseLost.into());
                    }
                    Ok(())
                })
            };
            let invoke = async {
                assert!(model.call(&run, &config, &context, None).await.outcome.is_err());
                media.0.lock().unwrap().clear();
                assert!(matches!(model.summarize_with_dispatch(&run, &config, folded, Some("preserve the release command"), &[], &gate).await.unwrap(), Err(SummaryFailure::Model { .. })));
            };
            tokio::join!(invoke, requests);
            let expected = ["authorize", "read", "authorize", "read", "authorize"];
            assert_eq!(*media.0.lock().unwrap(), expected);
            for denied in [1, 3, 5] {
                media.0.lock().unwrap().clear();
                denial.store(denied, Ordering::Relaxed);
                let error = model.summarize_with_dispatch(&run, &config, folded, None, &[], &gate).await.unwrap_err();
                assert_eq!(error.downcast_ref::<RunStateError>(), Some(&RunStateError::LeaseLost));
                assert_eq!(media.0.lock().unwrap().as_slice(), &expected[..denied]);
            }
        }).await.unwrap();
    }
}

// @proves CP-05 CP-06 CP-17
#[tokio::test]
async fn a_format_correction_never_reuses_an_earlier_reply_after_a_failed_call() {
    timeout(LIMIT, async {
        let (listener, policy, config, run) = fixture(0).await;
        let server = async {
            let (stream, _) = receive(&listener).await;
            reply(stream, "200 OK", "Content-Type: text/event-stream\r\n", concat!(
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Invalid format\"}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
            )).await;
            let (stream, request) = receive(&listener).await;
            assert!(request.to_string().contains("Correction 1/3"));
            reply(stream, "503 Service Unavailable", "Retry-After: 0\r\n", "").await;
        };
        let model = ResponsesRunModel::new(&policy, "product", None, no_tools);
        let folded = [user("fold this")];
        let (result, ()) = tokio::join!(model.summarize(&run, &config, &folded, None, &[]), server);
        assert!(matches!(result, Err(SummaryFailure::Model { failure, .. }) if failure.status == Some(503)));
    }).await.unwrap();
}

// @proves CP-05 CP-06
#[tokio::test]
async fn summary_http_overflow_is_terminal_even_with_retries_available() {
    timeout(LIMIT, async {
        let (listener, policy, config, run) = fixture(10).await;
        let server = tokio::spawn(async move {
            let (stream, _) = receive(&listener).await;
            reply(stream, "400 Bad Request", "Content-Type: application/json\r\n", r#"{"error":{"code":"context_length_exceeded","message":"private request data"}}"#).await;
            listener
        });
        let model = ResponsesRunModel::new(&policy, "product", None, no_tools);
        let error = model.summarize(&run, &config, &[user("fold this")], None, &[]).await.unwrap_err();
        let listener = server.await.unwrap();
        assert!(matches!(&error, SummaryFailure::Model { failure, .. } if failure.category == FailureCategory::ContextOverflow));
        assert!(!error.to_string().contains("private request data"));
        drop(listener);
    }).await.unwrap();
}

// @proves CP-01 CP-09 L-09
#[tokio::test]
async fn lost_lease_drops_a_delayed_summary_without_publishing_a_result() {
    timeout(LIMIT, async {
        let (listener, policy, config, run) = fixture(0).await;
        let (started_tx, started_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = receive(&listener).await;
            started_tx.send(()).unwrap();
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
        });
        let control = RunControl::new(Instant::now(), 60.0, None);
        let folded = [user("only durable entries reach the summary")];
        let model = ResponsesRunModel::new(&policy, "product", None, no_tools);
        let (result, ()) = tokio::join!(
            guarded_attempt::<()>(
                &control,
                async { Ok(model.summarize(&run, &config, &folded, None, &[]).await) },
                async { panic!("lost execution right must prevent archiving") },
            ),
            async {
                started_rx.await.unwrap();
                control.request_stop(StopReason::LeaseLost);
            },
        );
        let error = result.expect_err("lost execution right must prevent publishing a conclusion");
        assert_eq!(
            error.downcast_ref::<RunStateError>(),
            Some(&RunStateError::LeaseLost)
        );
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[test]
fn summary_requires_every_section_including_environment() {
    let early_sections = "---\nname: Fixture\n---\n\n## Current Goal and Progress\nDone\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone";
    assert!(parse_summary(early_sections).is_none());
    for heading in ["##", "##\tUnexpected heading"] {
        assert!(parse_summary(&format!("{early_sections}\n\n## Current Environment\n{heading}")).is_none());
    }
    assert!(parse_summary(&format!("{early_sections}\n\n## Current Environment\nNone")).is_some());
}
