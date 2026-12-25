use std::{future::pending, num::NonZeroU16, sync::Mutex};

use anywhere_engine_core::{PortError, PortFuture, ToolCall, ToolMessage, ToolStatus};
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, CompactionArchive, NewSession,
        PendingCompactionConfig, PreparedUserMessage, ProductSource, ScheduledAdmissionStore,
        RewindForkStore, SessionAdmission, SessionRewind,
    },
};
use rusqlite::Connection;

use anywhere_engine_runtime as runtime;
use runtime::{
    execution::{
        AdvanceOutcome, AdvanceTarget, ResponsesRunModel, RunTools, Terminal, ToolAuthorization,
        ToolCompletion, advance,
    },
    run_state::EffectiveConfig,
};
use serde_json::{Value, json};
use tokio::time::timeout;

#[path = "support/compaction_http.rs"]
mod http;
use http::{LIMIT, fixture, receive, reply};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "compaction-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

struct SqlFixture {
    _dir: tempfile::TempDir,
    db: Connection,
    store: SqliteProvider,
    session: String,
}

impl SqlFixture {
    async fn open() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("runtime.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
            .await
            .unwrap();
        let db = Connection::open(path).unwrap();
        db.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, ?1, 'fixture', 'fixture')",
            [PRODUCT.product_id],
        ).unwrap();
        let SessionAdmission::Created(session) = store
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: "m",
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("expected a new session")
        };
        Self {
            _dir: dir,
            db,
            store,
            session,
        }
    }

    fn request<'a>(
        &'a self,
        request_id: &'a str,
        body: &'a str,
        config: &'a EffectiveConfig,
    ) -> PreparedUserMessage<'a> {
        PreparedUserMessage {
            product: PRODUCT,
            session_id: &self.session,
            agent_id: "m",
            request_id,
            body,
            title: None,
            config: &config.value,
            metadata: None,
        }
    }

    async fn send(&self, request_id: &str, body: &str, config: &EffectiveConfig) {
        self.store
            .submit_pending_message(PreparedUserMessage {
                config: &pending_config(&config.value),
                ..self.request(request_id, body, config)
            })
            .await
            .unwrap();
    }

    async fn submit_compaction(&self, request_id: &str, body: &str, config: &EffectiveConfig) {
        self.store
            .submit_pending_compaction(
                PreparedUserMessage {
                    config: &pending_config(&config.value),
                    ..self.request(request_id, body, config)
                },
                PendingCompactionConfig::Config,
                None,
            )
            .await
            .unwrap();
    }

    fn target<'a>(&'a self, name: &'a str) -> AdvanceTarget<'a> {
        AdvanceTarget {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id: "m",
            proposed_run_id: name,
            holder: "runtime-fixture",
        }
    }

    fn journal(&self, run: &str) -> Vec<(u64, String, Option<u64>, Value)> {
        self.db
            .prepare("SELECT seq, type, step, content FROM journal WHERE run_id = ?1 ORDER BY seq")
            .unwrap()
            .query_map([run], |row| {
                let content: String = row.get(3)?;
                let seq = row.get::<_, i64>(0)?;
                let step = row.get::<_, Option<i64>>(2)?;
                Ok((
                    u64::try_from(seq).unwrap(),
                    row.get(1)?,
                    step.map(|value| u64::try_from(value).unwrap()),
                    serde_json::from_str(&content).unwrap(),
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }
}

#[derive(Default)]
struct TestDevice(Mutex<Vec<(String, Vec<u8>)>>);

impl RunTools for TestDevice {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async move {
            assert_eq!(call.name, "Fixture");
            Ok(ToolAuthorization::Allow {
                basis: serde_json::Map::from_iter([("source".into(), json!("fixture"))]),
            })
        })
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            ToolCompletion::Result(ToolMessage::new(
                call,
                "tool fixture result",
                ToolStatus::Completed,
            ))
        })
    }

    fn archive_compaction<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        archive_key: &'a str,
        markdown: &'a [u8],
    ) -> PortFuture<'a, Result<CompactionArchive, &'static str>> {
        Box::pin(async move {
            assert_eq!(archive_key.len(), 64);
            assert!(archive_key.bytes().all(|byte| byte.is_ascii_hexdigit()));
            self.0
                .lock()
                .unwrap()
                .push((archive_key.into(), markdown.to_vec()));
            Ok(CompactionArchive {
                device_id: "test-device".into(),
                path: format!("/fixture/.anywhere/compaction/{archive_key}.md"),
            })
        })
    }
}

async fn completed_summary(stream: tokio::net::TcpStream, body: &str) {
    completed(stream, &format!("---\nname: Fixture compaction\n---\n\n## Current Goal and Progress\n{body}\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone")).await;
}

async fn completed(stream: tokio::net::TcpStream, text: &str) {
    let text_event = json!({"type":"response.output_text.delta", "delta": text});
    let end_event = json!({"type":"response.completed", "response":{"status":"completed", "usage":{"input_tokens":41,"output_tokens":8}}});
    reply(
        stream,
        "200 OK",
        "Content-Type: text/event-stream\r\n",
        &format!("data: {text_event}\n\ndata: {end_event}\n\n"),
    )
    .await;
}

// @scenario manual-compaction-small-context@ad49e30ce259366e
// @proves CP-03 CP-12 CP-16
#[tokio::test]
async fn manual_compaction_keeps_all_entries_that_fit_the_reserve() {
    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, config, _) = fixture(0).await;
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
            Ok(Vec::new())
        });
        let device = TestDevice::default();
        db.send("initial", "original question", &config).await;
        let (result, ()) = tokio::join!(
            advance(&db.store, db.target("seed"), &model, &device, pending()),
            async {
                let (stream, _) = receive(&listener).await;
                completed(stream, "original answer").await;
            }
        );
        result.unwrap();

        let context_rows = || {
            db.db.prepare("SELECT message FROM view_context WHERE state = 'active' ORDER BY seq, idx")
                .unwrap()
                .query_map([], |row| row.get::<_, String>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        let original = context_rows();
        let total_tokens = original
            .iter()
            .map(|message| serde_json::from_str::<Value>(message).unwrap()["content"]
                .as_str()
                .unwrap()
                .chars()
                .count() / 4)
            .sum::<usize>();
        assert!(total_tokens > 1);
        let with_reserve = |tokens| {
            let mut config = config.clone();
            let config_value = std::sync::Arc::make_mut(&mut config.value);
            let mut model = config_value["model"].clone();
            model["context_window_tokens"] = json!(tokens * 4);
            model["max_tokens"] = json!(16);
            model["input_types"] = json!(["text/plain"]);
            config_value.insert("models".into(), json!([model]));
            config_value.insert("agent".into(), json!({
                "name": "assistant", "label": "Fixture", "system_prompt": "",
                "model_policy": {"model_id":"product-model-id"}, "tools": [],
                "context": {"window": tokens * 4, "reserve_ratio": 0.25}
            }));
            config_value.insert("permission".into(), json!({"preset":"readonly"}));
            config
        };
        let exact = with_reserve(total_tokens);
        db.store
            .submit_pending_compaction(
                db.request("original-id", "", &exact),
                PendingCompactionConfig::Config,
                None,
            )
            .await
            .unwrap();
        let run = tokio::select! {
            biased;
            wire = listener.accept() => panic!("unexpected summary call: {:?}", wire.unwrap().1),
            run = advance(&db.store, db.target("skip"), &model, &device, pending()) => run.unwrap(),
        };
        assert!(matches!(run, AdvanceOutcome::Finished { terminal: Terminal::CompactionDone, .. }), "{run:?}");
        assert_eq!(context_rows(), original);
        assert!(device.0.lock().unwrap().is_empty());
        let rows = db.journal("skip");
        let compaction = rows.iter().find(|(_, kind, _, _)| kind == "context.compaction").unwrap();
        let skipped_reason = "Context fits within the reserve budget. Compaction was skipped.";
        assert_eq!(compaction.3["outcome"], "skipped");
        assert_eq!(compaction.3["request_id"], "original-id");
        assert_eq!(compaction.3["reason"], skipped_reason);
        assert!(compaction.3.get("summary").is_none());
        assert!(rows.iter().all(|(_, kind, _, _)| kind != "step.started"));
        let payload: String = db.db.query_row(
            "SELECT payload FROM view_timeline WHERE kind='context.compaction' AND run_id='skip'",
            [],
            |row| row.get(0),
        ).unwrap();
        let payload: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(payload["outcome"], "skipped");
        assert_eq!(payload["request_id"], "original-id");
        assert_eq!(payload["reason"], skipped_reason);

        let short = with_reserve(total_tokens - 1);
        db.store
            .submit_pending_compaction(
                db.request("above-reserve", "", &short),
                PendingCompactionConfig::Config,
                None,
            )
            .await
            .unwrap();
        let (result, ()) = tokio::join!(
            advance(&db.store, db.target("fold"), &model, &device, pending()),
            async {
                let (stream, summary) = receive(&listener).await;
                assert!(summary.to_string().contains("original question"));
                completed_summary(stream, "folded summary").await;
            }
        );
        assert!(matches!(result.unwrap(), AdvanceOutcome::Finished { terminal: Terminal::CompactionDone, .. }));
        assert!(db.journal("fold").iter().any(|(_, kind, _, payload)|
            kind == "context.compaction" && payload["outcome"] == "completed"));
        assert_eq!(device.0.lock().unwrap().len(), 1);
    })
    .await
    .unwrap();
}

// @scenario manual-compaction@f5fd1e878b4c78e6
// @scenario compaction-stop-ownership@3b5f5bc759d53119
// @proves CP-08 CP-09 CP-12
#[tokio::test]
async fn cross_node_stop_closes_the_declared_summary_without_folding_or_dispatching_archive() {
    use anywhere_engine_store::store::{StopAgent, StopOutcome, StopStore};
    use runtime::execution::{StopHint, advance_with_stop_hints};
    use runtime::run_state::{RunIdentity, RunStateError};
    use tokio::io::AsyncReadExt;

    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, mut config, _) = fixture(0).await;
        std::sync::Arc::make_mut(&mut config.value).insert(
            "context".into(),
            json!({"window": 1000, "reserve_ratio": 0.001}),
        );
        let model =
            ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
                Ok(Vec::new())
            });
        let device = TestDevice::default();
        db.send("initial", "original question", &config).await;
        let (result, ()) = tokio::join!(
            advance(&db.store, db.target("seed"), &model, &device, pending()),
            async {
                let (stream, _) = receive(&listener).await;
                completed(stream, "original answer").await;
            }
        );
        result.unwrap();
        db.submit_compaction("maintain", "excluded text", &config).await;
        let (send, hints) = tokio::sync::watch::channel(None);
        let stop = async {
            let (mut stream, summary) = receive(&listener).await;
            assert!(summary.to_string().contains("original question"));
            assert!(
                !db.journal("maintenance")
                    .iter()
                    .any(|(_, kind, _, _)| kind == "context.compaction")
            );
            let outcome = db
                .store
                .stop_agent(StopAgent {
                    product: PRODUCT,
                    session_id: &db.session,
                    agent_id: "m",
                    holder: "another-node",
                })
                .await
                .unwrap();
            let StopOutcome::Accepted { run_id, .. } = outcome else {
                panic!("active maintenance must stop")
            };
            send.send(Some(StopHint {
                run: RunIdentity {
                    product_id: PRODUCT.product_id.to_owned(),
                    session_id: db.session.clone(),
                    agent_id: "m".into(),
                    run_id,
                },
                delivery_id: None,
            }))
            .unwrap();
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
        };
        let (result, ()) = tokio::join!(
            advance_with_stop_hints(
                &db.store,
                db.target("maintenance"),
                &model,
                &device,
                pending(),
                hints
            ),
            stop
        );
        assert_eq!(
            result.unwrap_err().downcast_ref::<RunStateError>(),
            Some(&RunStateError::LeaseLost)
        );
        assert!(device.0.lock().unwrap().is_empty());
        let rows = db.journal("maintenance");
        let compacted: Vec<_> = rows
            .iter()
            .filter(|(_, kind, _, _)| kind == "context.compaction")
            .collect();
        let [compaction] = compacted.as_slice() else {
            panic!("expected exactly one interrupted conclusion")
        };
        assert_eq!(compaction.3["outcome"], "interrupted");
        assert!(compaction.3.get("cut").is_none());
        assert!(compaction.3.get("summary").is_none());
        assert!(compaction.3["intent_through"].is_u64());
        assert!(
            !rows
                .iter()
                .any(|(_, kind, _, _)| matches!(kind.as_str(), "step.started" | "model.call"))
        );
    })
    .await
    .unwrap();
}

// @scenario compaction-only-boundary@e5dbcc76d393f508
// @scenario manual-compaction@f5fd1e878b4c78e6
// @proves CP-09 CP-10 CP-12
#[tokio::test]
// @scenario core-recovery-config@03a7a0c54a0a2c11
async fn handoff_resumes_the_declared_manual_operation_on_the_same_run() {
    use tokio::{io::AsyncReadExt, sync::oneshot};

    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, mut config, _) = fixture(0).await;
        std::sync::Arc::make_mut(&mut config.value).insert(
            "context".into(),
            json!({"window": 1000, "reserve_ratio": 0.001}),
        );
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| Ok(Vec::new()));
        let device = TestDevice::default();
        db.send("seed", "initial history", &config).await;
        let (first, ()) = tokio::join!(advance(&db.store, db.target("seed"), &model, &device, pending()), async {
            let (stream, _) = receive(&listener).await;
            completed(stream, "previous reply").await;
        });
        first.unwrap();
        db.submit_compaction("manual", "maintenance only", &config).await;

        let (send, stop) = oneshot::channel();
        let (paused, wire) = tokio::join!(
            advance(&db.store, db.target("maintenance"), &model, &device, async { stop.await.unwrap(); }),
            async {
                let (mut stream, request) = receive(&listener).await;
                send.send(()).unwrap();
                let mut byte = [0];
                assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
                request
            },
        );
        assert_eq!(paused.unwrap(), AdvanceOutcome::HandedOff);
        let rows = db.journal("maintenance");
        assert!(!rows.iter().any(|(_, kind, _, _)| kind == "context.compaction"));
        let declared: String = db.db.query_row("SELECT compaction FROM lease", [], |row| row.get(0)).unwrap();
        let declared: Value = serde_json::from_str(&declared).unwrap();

        let mut takeover = db.target("proposal-is-not-used");
        takeover.holder = "second-node";
        let (resumed, ()) = tokio::join!(advance(&db.store, takeover, &model, &device, pending()), async {
            let (stream, request) = receive(&listener).await;
            assert_eq!(request, wire);
            completed_summary(stream, "handoff after takeover").await;
        });
        assert!(matches!(resumed.unwrap(), AdvanceOutcome::Finished { run, terminal: Terminal::CompactionDone } if run.run_id == "maintenance"));
        let rows = db.journal("maintenance");
        let compacted: Vec<_> = rows.iter().filter(|(_, kind, _, _)| kind == "context.compaction").collect();
        let [compaction] = compacted.as_slice() else { panic!("expected one compaction outcome") };
        assert_eq!(compaction.3["outcome"], "completed");
        assert_eq!(compaction.3["operation_id"], declared["operation"]["operation_id"]);
        assert_eq!(rows.last().unwrap().3["stop_reason"]["kind"], "compaction_done");
        assert!(!rows.iter().any(|(_, kind, _, _)| matches!(kind.as_str(), "step.started" | "model.call")));
        assert_eq!(device.0.lock().unwrap().len(), 1);
    }).await.unwrap();
}

async fn summary_with_unexpected_tool(stream: tokio::net::TcpStream, text: Option<&str>) {
    let mut output = Vec::new();
    if let Some(text) = text {
        output.push(json!({"type":"message","id":"fixture-message","role":"assistant","status":"completed","content":[{"type":"output_text","text":text,"annotations":[]}]}));
    }
    output.push(json!({"type":"function_call","id":"fixture-call","call_id":"unexpected-summary-tool","name":"Fixture","arguments":"{}","status":"completed"}));
    let end = json!({"type":"response.completed","response":{"status":"completed","output":output,"usage":{"input_tokens":41,"output_tokens":8}}});
    reply(stream, "200 OK", "Content-Type: text/event-stream\r\n", &format!("data: {end}\n\n")).await;
}

async fn overflow(stream: tokio::net::TcpStream) {
    reply(
        stream,
        "400 Bad Request",
        "Content-Type: application/json\r\n",
        r#"{"error":{"code":"context_length_exceeded"}}"#,
    )
    .await;
}

// @scenario compaction-archive-directory@af0f69fe3649e393
#[tokio::test]
async fn model_archive_directory_is_bounded_and_rebuilt_after_rewind() {
    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, mut config, _) = fixture(0).await;
        std::sync::Arc::make_mut(&mut config.value).insert(
            "context".into(),
            json!({"window":128_000,"reserve_ratio":0.00001,"compaction_archive_limit":5}),
        );
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| Ok(Vec::new()));
        let device = TestDevice::default();
        let mut checkpoint = None;
        for number in 1..=7 {
            let run = format!("ordinary-{number}");
            db.send(&run, &format!("Question {number} with history worth preserving"), &config).await;
            let serve = async {
                let (stream, _) = receive(&listener).await;
                completed(stream, "Detailed answer available for the next compaction.").await;
            };
            let (result, ()) = tokio::join!(advance(&db.store, db.target(&run), &model, &device, pending()), serve);
            assert!(matches!(result.unwrap(), AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
            let run = format!("compact-{number}");
            db.submit_compaction(&run, "", &config).await;
            let serve = async {
                let (stream, _) = receive(&listener).await;
                completed(stream, &format!("---\nname: Topic {number}\n---\n\n## Current Goal and Progress\nHandoff {number}\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone")).await;
            };
            let (result, ()) = tokio::join!(advance(&db.store, db.target(&run), &model, &device, pending()), serve);
            assert!(matches!(result.unwrap(), AdvanceOutcome::Finished { terminal: Terminal::CompactionDone, .. }));
            if number == 3 {
                checkpoint = Some(format!("cp-{}", db.journal(&run).last().unwrap().0));
            }
        }
        let inspect = |request: Value, expected: Vec<u64>, omitted: Option<u64>| {
            let input = request["input"].as_array().unwrap();
            assert!(input[..3].iter().all(|item| item["role"] == "system"));
            assert!(input[3]["content"].as_str().unwrap().starts_with("<summary-info"));
            let directory = input[4]["content"].as_str().unwrap();
            assert!(directory.starts_with("<summary-contexts>"));
            let names: Vec<_> = directory.lines().filter_map(|line| {
                line.trim().strip_prefix("<name>Topic ")?.strip_suffix("</name>")?.parse::<u64>().ok()
            }).collect();
            assert_eq!(names, expected);
            assert_eq!(directory.matches("<time>").count(), expected.len());
            assert_eq!(directory.matches(".md</path>").count(), expected.len());
            if let Some(omitted) = omitted {
                assert!(directory.contains(&format!("<omitted count=\"{omitted}\">")));
                assert_eq!(directory.matches("<directory>file://test-device/fixture/.anywhere/compaction/</directory>").count(), 1);
            } else {
                assert!(!directory.contains("<omitted"));
            }
        };
        for (id, names, omitted) in [
            ("observe-before-rewind", vec![1, 4, 5, 6, 7], Some(2)),
            ("observe-after-rewind", vec![1, 2, 3], None),
        ] {
            if omitted.is_none() {
                db.store.rewind_session(SessionRewind {
                    product: PRODUCT,
                    session_id: &db.session,
                    request_id: "rewind-archive-directory",
                    checkpoint_id: checkpoint.as_deref().unwrap(),
                }).await.unwrap();
            }
            db.send(id, "Continue the conversation", &config).await;
            let serve = async {
                let (stream, request) = receive(&listener).await;
                inspect(request, names, omitted);
                completed(stream, "Continued").await;
            };
            let (result, ()) = tokio::join!(advance(&db.store, db.target(id), &model, &device, pending()), serve);
            assert!(matches!(result.unwrap(), AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
        }
        assert_eq!(device.0.lock().unwrap().len(), 7);
    }).await.unwrap();
}

// @scenario compaction-format-fallback@7aec89468ebb0c1a
#[tokio::test]
async fn invalid_summary_format_corrects_three_times_then_archives_the_last_raw_reply() {
    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, mut config, _) = fixture(1).await;
        std::sync::Arc::make_mut(&mut config.value).insert(
            "context".into(), json!({"window": 128_000, "reserve_ratio": 0.00001}),
        );
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| Ok(Vec::new()));
        let device = TestDevice::default();
        db.send("seed", "Keep this original history", &config).await;
        let server = async {
            let (stream, _) = receive(&listener).await;
            completed(stream, "Original answer").await;
        };
        let (seed, ()) = tokio::join!(advance(&db.store, db.target("seed"), &model, &device, pending()), server);
        seed.unwrap();
        db.submit_compaction("compact", "", &config).await;
        let last = "  Final unstructured handoff.\nKeep this detail.\n";
        let server = async {
            let mut prefix = None;
            for (index, (answer, correction)) in [
                ("```markdown\nprivate first answer\n```", None),
                ("Intro\nname: incorrect\n---\nbody", Some("outer code fence")),
                ("---\nname: Valid name\n---\n\nOnly a paragraph", Some("lines 1 and 3")),
                (last, Some("before the first heading")),
            ].into_iter().enumerate() {
                let (mut stream, request) = receive(&listener).await;
                let (reminder, history) = request["input"].as_array().unwrap().split_last().unwrap();
                assert_eq!(prefix.get_or_insert_with(|| history.to_vec()), history);
                let prompt = reminder["content"].as_str().unwrap();
                assert!(prompt.contains("Required output format"));
                let template = prompt.split_once("```markdown\n").unwrap().1.split_once("\n```").unwrap().0;
                assert!(template.starts_with("---\nname: "));
                assert_eq!(template.lines().filter(|line| line.starts_with("## ")).count(), 5);
                assert!(prompt.contains("NEVER wrap"));
                assert!(!prompt.contains("private first answer"));
                if let Some(correction) = correction {
                    assert!(prompt.contains(&format!("Correction {index}/3")));
                    assert!(prompt.contains(correction));
                }
                if index == 1 {
                    // An independent HTTP retry must not spend or reset the format budget.
                    reply(stream, "429 Too Many Requests", "Retry-After: 0\r\n", "").await;
                    let (retry, repeated) = receive(&listener).await;
                    assert_eq!(repeated, request);
                    stream = retry;
                }
                completed(stream, answer).await;
            }
        };
        let (compact, ()) = tokio::join!(advance(&db.store, db.target("compact"), &model, &device, pending()), server);
        assert!(matches!(compact.unwrap(), AdvanceOutcome::Finished { terminal: Terminal::CompactionDone, .. }));
        let rows = db.journal("compact");
        assert_eq!(rows.iter().filter(|row| row.1 == "context.compaction").count(), 1);
        let outcome = &rows.iter().find(|row| row.1 == "context.compaction").unwrap().3;
        assert_eq!(outcome["outcome"], "completed");
        assert_eq!(outcome["summary"], last);
        assert_eq!(outcome["usage"]["prompt_tokens"], 41);
        assert_eq!(outcome["archive"]["name"], "Context archive");
        assert_eq!(outcome["archive"]["description"], "Earlier conversation retained with an unformatted summary.");
        assert_eq!(device.0.lock().unwrap().len(), 1);
        db.send("continue", "Continue", &config).await;
        let serve = async {
            let (stream, request) = receive(&listener).await;
            assert!(request["input"][3]["content"].as_str().unwrap().contains(last));
            completed(stream, "Continued").await;
        };
        let (continued, ()) = tokio::join!(advance(&db.store, db.target("continue"), &model, &device, pending()), serve);
        continued.unwrap();
    }).await.unwrap();
}

// @scenario http-device-loop-progress@627aef6a18f9ca9f
// @scenario model-overflow-retry@68bd636237ef5db0
// @scenario compaction-request-prefix@bf59103273680201
// @proves R-05 CP-01 CP-02 CP-03 CP-04 CP-05 CP-06 CP-08 CP-19
// @scenario compaction-device-archive@35dfacd05effc0cd
// @scenario model-all-failures-bounded-retry@43581975ea845828
#[tokio::test]
// @scenario fork-long-background@7b72abb0d46b7433
async fn reactive_compaction_closes_the_failed_step_before_summary_and_reasks_only_once() {
    #[derive(Clone, Copy)]
    enum Case {
        ReaskCompletes,
        ReaskOverflows,
        SummaryOverflows,
        SummaryOnlyTool,
    }
    impl Case {
        fn summary_failed(self) -> bool {
            matches!(self, Self::SummaryOverflows | Self::SummaryOnlyTool)
        }
    }
    for case in [
        Case::ReaskCompletes,
        Case::ReaskOverflows,
        Case::SummaryOverflows,
        Case::SummaryOnlyTool,
    ] {
        timeout(LIMIT, async {
            let db = SqlFixture::open().await;
            let (listener, policy, config, _) = fixture(1).await;
            let mut config = config;
            std::sync::Arc::make_mut(&mut config.value).insert(
                "context".into(),
                json!({"window":1024,"reserve_ratio":0.01}),
            );
            let server = tokio::spawn(async move {
                let (seed, _) = receive(&listener).await;
                completed(seed, &"old answer fixture ".repeat(20)).await;
                let (primary, before) = receive(&listener).await;
                assert!(before.to_string().contains("older-question"));
                assert!(before.to_string().contains("current-question"));
                overflow(primary).await;
                let (summary, request) = receive(&listener).await;
                let normal = before["input"].as_array().unwrap();
                let retained = normal.last().unwrap();
                assert!(retained["content"].as_str().unwrap().contains("current-question"));
                let summarized = request["input"].as_array().unwrap();
                assert_eq!(summarized.len(), normal.len(), "replace only the retained item with the summary reminder");
                // CF-22: engine, persona and identity chapters precede the context.
                assert_eq!(&summarized[..3], &normal[..3], "same effective system messages");
                assert_eq!(&summarized[3..summarized.len() - 1], &normal[3..normal.len() - 1], "same projected folded history");
                assert_eq!(request["tools"], before["tools"], "same tool declarations");
                assert_eq!(request["tool_choice"], "none");
                let reminder = summarized.last().unwrap();
                assert_eq!(reminder["role"], "user");
                let instructions = reminder["content"].as_str().unwrap();
                assert!(instructions.starts_with("<system-reminder"));
                assert!(instructions.contains("## Current Environment"));
                assert!(!request.to_string().contains("current-question"));
                if case.summary_failed() {
                    if matches!(case, Case::SummaryOverflows) {
                        overflow(summary).await;
                    } else {
                        summary_with_unexpected_tool(summary, None).await;
                    }
                    return listener;
                }
                if matches!(case, Case::ReaskCompletes) {
                    completed(summary, "Summary missing its YAML title").await;
                } else {
                    reply(summary, "429 Too Many Requests", "Retry-After: 0\r\n", "").await;
                }
                let (retried_summary, mut retry) = receive(&listener).await;
                if matches!(case, Case::ReaskCompletes) {
                    let content = &mut retry["input"][summarized.len() - 1]["content"];
                    let corrected = content.as_str().unwrap();
                    let (prefix, correction) = corrected.split_once("\n\nCorrection 1/3:").unwrap();
                    assert!(correction.contains("lines 1 and 3"));
                    assert!(!corrected.contains("Summary missing its YAML title"));
                    *content = json!(format!("{prefix}</system-reminder>"));
                }
                // A format correction changes only the reminder; a 429 changes nothing.
                assert_eq!(retry, request);
                summary_with_unexpected_tool(retried_summary, Some("---\nname: Earlier fixture\n---\n\n## Current Goal and Progress\nhandoff fixture\n\n## Key Decisions and Constraints\nNone\n\n## Open Items and Next Steps\nNone\n\n## Key References\nNone\n\n## Current Environment\nNone")).await;
                let (reask, after) = receive(&listener).await;
                let items = after["input"].as_array().unwrap();
                assert_eq!(&items[..3], &normal[..3]);
                assert_eq!(items[5], *retained);
                assert_eq!(after["tools"], before["tools"]);
                let texts: Vec<_> = items[3..]
                    .iter()
                    .map(|item| item["content"].as_str().unwrap())
                    .collect();
                assert!(texts[0].contains("handoff fixture"));
                assert!(texts[1].contains("<summary-contexts>"));
                assert!(texts[1].contains("<name>Earlier fixture</name>"));
                assert!(texts[2].contains("current-question"));
                assert!(texts[3].contains("Context Compacted"));
                assert!(texts[3].contains("The summary at the beginning covers only the earlier part of the conversation."));
                assert!(texts[3].contains("test-device"));
                let wire = after.to_string();
                assert!(!wire.contains("older-question"));
                assert!(!wire.contains("context_compaction_request"));
                assert!(!wire.contains("unexpected-summary-tool"));
                if matches!(case, Case::ReaskOverflows) {
                    overflow(reask).await;
                } else {
                    completed(reask, "new answer").await;
                }
                listener
            });
            let model =
                ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
                    Ok(vec![runtime::model_http::ResponsesTool {
                        custom_grammar: None,
                        name: "Fixture".into(),
                        description: "Compute a fixture result".into(),
                        parameters: json!({"type":"object","properties":{"query":{"type":"string"}}}),
                        side_effect: false,
                        inbox_wait_only: false,
                        title: None,
                    }])
                });
            let device = TestDevice::default();
            db.send("seed", "older-question", &config).await;
            assert!(matches!(
                advance(&db.store, db.target("history"), &model, &device, pending())
                    .await
                    .unwrap(),
                AdvanceOutcome::Finished {
                    terminal: Terminal::ModelCompleted,
                    ..
                }
            ));
            db.send("current", "current-question", &config).await;
            let result = advance(&db.store, db.target("reactive"), &model, &device, pending())
                .await
                .unwrap();
            let listener = server.await.unwrap();
            let expected = match case {
                Case::ReaskCompletes => Terminal::ModelCompleted,
                Case::ReaskOverflows | Case::SummaryOverflows | Case::SummaryOnlyTool => Terminal::Failed,
            };
            assert!(
                matches!(result, AdvanceOutcome::Finished { terminal, .. } if terminal == expected)
            );
            let archives = device.0.lock().unwrap();
            if case.summary_failed() {
                assert!(archives.is_empty());
            } else {
                let [(_, archive)] = archives.as_slice() else {
                    panic!("expected one archive")
                };
                let markdown = std::str::from_utf8(archive).unwrap();
                assert!(markdown.starts_with("# Compaction archive"));
                assert!(markdown.contains("## User"));
                assert!(markdown.contains("older-question"));
                assert!(!markdown.contains("current-question"));
            }
            let rows = db.journal("reactive");
            let maintained: Vec<_> = rows
                .iter()
                .filter(|(_, kind, _, _)| kind == "context.compaction")
                .collect();
            let [compaction] = maintained.as_slice() else {
                panic!("expected exactly one compaction conclusion")
            };
            assert_eq!(compaction.3["trigger"], "reactive");
            let first_failed = rows
                .iter()
                .find(|(_, kind, step, _)| kind == "step.ended" && *step == Some(1))
                .unwrap();
            assert_eq!(first_failed.3["outcome"], "failed");
            assert!(first_failed.0 < compaction.0);
            let model_calls = rows
                .iter()
                .filter(|(_, kind, _, _)| kind == "model.call")
                .count();
            let second_start = rows
                .iter()
                .find(|(_, kind, step, _)| kind == "step.started" && *step == Some(2));
            assert!(rows.iter().all(|(_, kind, _, _)| !kind.starts_with("tool.")));
            if case.summary_failed() {
                assert_eq!(compaction.3["outcome"], "failed");
                if matches!(case, Case::SummaryOnlyTool) {
                    assert_eq!(compaction.3["reason"], "summary is empty");
                    assert_eq!(compaction.3["usage"]["prompt_tokens"], 41);
                }
                assert!(compaction.3.get("cut").is_none());
                assert!(second_start.is_none());
                assert_eq!(model_calls, 1);
                let end = rows.last().unwrap();
                assert_eq!(end.1, "run.ended");
                let reason = first_failed.3["reason"].as_str().unwrap();
                assert!(
                    end.3["stop_reason"]["text"]
                        .as_str()
                        .unwrap()
                        .contains(reason)
                );
            } else {
                assert_eq!(compaction.3["outcome"], "completed");
                assert_eq!(compaction.3["usage"]["prompt_tokens"], 41);
                assert!(compaction.0 < second_start.unwrap().0);
                assert_eq!(model_calls, 2);
            }
            assert_eq!(
                db.journal("history")
                    .iter()
                    .filter(|(_, kind, _, _)| kind == "model.call")
                    .count(),
                1
            );
            drop(listener);
        })
        .await
        .unwrap();
    }
}

// @scenario responses-continuation@62e077b875bac4d2
// @scenario context-request-meter@62a06b23ac9224f8
// @proves CP-02 CP-03 CP-04 PV-08
// @scenario compaction-reserve-budget@7d71bf357d74879f
#[tokio::test]
async fn predictive_compaction_uses_committed_usage_and_replays_the_retained_native_tool_pair() {
    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, mut config, _) = fixture(0).await;
        std::sync::Arc::make_mut(&mut config.value).insert(
            "context".into(), json!({"window":1000,"trigger_ratio":0.8,"reserve_ratio":0.001}),
        );
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
            Ok(vec![runtime::model_http::ResponsesTool {
                custom_grammar: None,
                name: "Fixture".into(), description: "Compute a fixture result".into(),
                parameters: json!({"type":"object","properties":{}}), side_effect: false, inbox_wait_only: false, title: None,
            }])
        });
        let device = TestDevice::default();
        db.send("initial", "Short original question", &config).await;
        let serve = async {
            let (stream, first) = receive(&listener).await;
            assert_eq!(first["tools"][0]["name"], "Fixture");
            let marker = "opaque-fixture-that-stays-in-the-current-claim";
            let body = json!({"type":"response.completed","response":{"status":"completed","output":[
                {"type":"reasoning","id":"reason-item","summary":[],"encrypted_content":marker},
                {"type":"message","id":"assistant-item","role":"assistant","status":"completed","content":[{"type":"output_text","text":"small answer","annotations":[]}]},
                {"type":"function_call","id":"call-item","call_id":"retained-call","name":"Fixture","arguments":"{}","status":"completed"}
            ],"usage":{"input_tokens":860,"output_tokens":60}}});
            reply(stream, "200 OK", "Content-Type: text/event-stream\r\n", &format!("data: {body}\n\n")).await;
            let (stream, summary) = receive(&listener).await;
            assert_eq!(summary["tools"], first["tools"]);
            assert_eq!(summary["tool_choice"], "none");
            assert!(summary.to_string().contains("Short original question"));
            assert!(!summary.to_string().contains(marker));
            assert!(!summary.to_string().contains("tool fixture result"));
            completed_summary(stream, "summary of original").await;
            let (stream, next) = receive(&listener).await;
            let inputs = next["input"].as_array().unwrap();
            assert!(inputs[..3].iter().all(|item| item["role"] == "system"));
            assert!(inputs[3]["content"].as_str().unwrap().contains("summary of original"));
            assert!(inputs[4]["content"].as_str().unwrap().starts_with("<summary-contexts>"));
            assert_eq!(inputs[5]["encrypted_content"], marker);
            let call = inputs.iter().position(|item| item["type"] == "function_call").unwrap();
            assert_eq!(inputs[call]["call_id"], "retained-call");
            assert_eq!(inputs[call + 1]["type"], "function_call_output");
            assert_eq!(inputs[call + 1]["call_id"], "retained-call");
            assert!(inputs[call + 1]["output"].as_str().unwrap().contains("tool fixture result"));
            completed(stream, "done").await;
        };
        let (result, ()) = tokio::join!(advance(&db.store, db.target("predictive"), &model, &device, pending()), serve);
        assert!(matches!(result.unwrap(), AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
        let rows = db.journal("predictive");
        let model_row = rows.iter().find(|(_, kind, step, _)| kind == "model.call" && *step == Some(1)).unwrap();
        let (_, _, _, compacted) = rows.iter().find(|(_, kind, _, _)| kind == "context.compaction").unwrap();
        assert_eq!(compacted["trigger"], "predictive");
        assert_eq!(compacted["cut"], json!({"seq":model_row.0,"idx":0}));
        assert!(!rows.iter().any(|(_, _, _, payload)| payload.to_string().contains("opaque-fixture")));
    }).await.unwrap();
}

// @scenario responses-continuation@62e077b875bac4d2
// @proves CP-04 CP-05 PV-08
#[tokio::test]
async fn summary_replays_the_complete_folded_native_request_prefix() {
    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, mut config, _) = fixture(0).await;
        let active = std::sync::Arc::make_mut(&mut config.value);
        active.insert(
            "context".into(),
            json!({"window":1000,"trigger_ratio":0.8,"reserve_ratio":0.001}),
        );
        active.insert("system_prompt".into(), json!("Original system prompt"));
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
            Ok(vec![runtime::model_http::ResponsesTool {
                custom_grammar: None,
                name: "Fixture".into(),
                description: "Compute a fixture result".into(),
                parameters: json!({"type":"object","properties":{}}),
                side_effect: false,
                inbox_wait_only: false,
                title: None,
            }])
        });
        let device = TestDevice::default();
        db.send("initial", "Original question", &config).await;
        let serve = async {
            let (stream, _) = receive(&listener).await;
            let marker = "opaque-folded-native-fixture";
            let folded = json!({"type":"response.completed","response":{"status":"completed","output":[
                {"type":"reasoning","id":"folded-reason","summary":[{"type":"summary_text","text":"earlier reasoning"}],"encrypted_content":marker},
                {"type":"message","id":"folded-answer","role":"assistant","status":"completed","content":[{"type":"output_text","text":"earlier answer","annotations":[]}]},
                {"type":"function_call","id":"folded-item","call_id":"folded-call","name":"Fixture","arguments":"{}","status":"completed"}
            ],"usage":{"input_tokens":100,"output_tokens":15}}});
            reply(stream, "200 OK", "Content-Type: text/event-stream\r\n", &format!("data: {folded}\n\n")).await;
            let (stream, normal) = receive(&listener).await;
            let ordinary_input = normal["input"].as_array().unwrap();
            assert!(ordinary_input[1]["content"]
                .as_str()
                .unwrap()
                .contains("Original system prompt"));
            assert!(ordinary_input.iter().any(|item| item["encrypted_content"] == marker));
            assert!(ordinary_input.iter().any(|item| item["type"] == "function_call_output" && item["call_id"] == "folded-call"));
            let retained = json!({"type":"response.completed","response":{"status":"completed","output":[
                {"type":"function_call","id":"retained-item","call_id":"retained-call","name":"Fixture","arguments":"{}","status":"completed"}
            ],"usage":{"input_tokens":860,"output_tokens":60}}});
            reply(stream, "200 OK", "Content-Type: text/event-stream\r\n", &format!("data: {retained}\n\n")).await;
            let (stream, summary) = receive(&listener).await;
            let input = summary["input"].as_array().unwrap();
            let (instruction, prefix) = input.split_last().unwrap();
            assert_eq!(prefix.len(), ordinary_input.len(), "summary prefix length");
            for (index, (folded, ordinary)) in prefix.iter().zip(ordinary_input).enumerate() {
                assert!(folded == ordinary, "summary prefix item {index} differs");
            }
            assert!(instruction["content"].as_str().unwrap().contains("context_compaction_request"));
            assert_eq!(summary["tools"], normal["tools"]);
            assert_eq!(summary["tool_choice"], "none");
            completed_summary(stream, "handoff").await;
            let (stream, resumed) = receive(&listener).await;
            assert!(resumed.to_string().contains("retained-call"));
            assert!(!resumed.to_string().contains(marker));
            completed(stream, "done").await;
        };
        let (result, ()) = tokio::join!(
            advance(&db.store, db.target("predictive"), &model, &device, pending()),
            serve,
        );
        assert!(matches!(result.unwrap(), AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }));
        assert!(db.journal("predictive").iter().all(|(_, _, _, payload)| !payload.to_string().contains("opaque-folded-native-fixture")));
        assert!(device.0.lock().unwrap().iter().all(|(_, bytes)| !String::from_utf8_lossy(bytes).contains("opaque-folded-native-fixture")));
    })
    .await
    .unwrap();
}

// @scenario manual-compaction@f5fd1e878b4c78e6
// @proves CP-01 CP-10 CP-11 CP-13 CP-15
#[tokio::test]
async fn manual_intent_arriving_during_the_final_reply_uses_its_new_config_and_keeps_ordinary_input_queued()
 {
    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, config, _) = fixture(0).await;
        let mut manual = config.clone();
        let manual_config = std::sync::Arc::make_mut(&mut manual.value);
        manual_config.get_mut("model").unwrap()["name"] = json!("manual-summary-model");
        manual_config.insert(
            "context".into(),
            json!({"window": 1000, "reserve_ratio": 0.001}),
        );
        let model =
            ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
                Ok(Vec::new())
            });
        let device = TestDevice::default();
        db.send("initial", "initial question", &config).await;
        let serve = async {
            let (stream, request) = receive(&listener).await;
            assert_eq!(request["model"], "summary-fixture");
            db.submit_compaction("compact", "invisible body", &manual).await;
            db.send("later", "ordinary new question", &config).await;
            completed(stream, "final original answer").await;
            let (stream, summary) = receive(&listener).await;
            assert_eq!(summary["model"], "manual-summary-model");
            let wire = summary.to_string();
            assert!(wire.contains("initial question"));
            assert!(!wire.contains("invisible body"));
            assert!(!wire.contains("ordinary new question"));
            completed_summary(stream, "manual handoff").await;
        };
        let (result, ()) = tokio::join!(
            advance(&db.store, db.target("same-run"), &model, &device, pending()),
            serve
        );
        assert!(matches!(
            result.unwrap(),
            AdvanceOutcome::Finished {
                terminal: Terminal::ModelCompleted,
                ..
            }
        ));
        let rows = db.journal("same-run");
        let pos = |wanted: &str| {
            rows.iter()
                .position(|(_, kind, _, _)| kind == wanted)
                .unwrap()
        };
        assert!(
            pos("model.call") < pos("context.compaction")
                && pos("context.compaction") < pos("step.ended")
        );
        let intake = rows
            .iter()
            .find(|(_, kind, _, content)| {
                kind == "input.received" && content["request_id"] == "compact"
            })
            .unwrap();
        assert_eq!(intake.3["compaction_intent"], true);
        assert_eq!(intake.3["input"], json!({"kind": "compact"}));
        assert!(intake.3.get("into_model_input").is_none());
        assert_eq!(
            rows[pos("context.compaction")].3["intent_through"],
            intake.0
        );
        assert!(
            !rows
                .iter()
                .any(|(_, kind, _, payload)| kind == "input.received"
                    && payload["request_id"] == "later")
        );
        assert_eq!(
            rows.iter()
                .filter(|(_, kind, _, _)| kind == "step.started")
                .count(),
            1
        );
    })
    .await
    .unwrap();
}

// @scenario manual-compaction@f5fd1e878b4c78e6
// @proves CP-14
#[tokio::test]
async fn manual_intent_wins_one_barrier_and_a_later_safe_point_stays_predictive() {
    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, mut config, _) = fixture(0).await;
        std::sync::Arc::make_mut(&mut config.value).insert(
            "context".into(),
            json!({"window":1000,"trigger_ratio":0.001,"reserve_ratio":0.001}),
        );
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
            Ok(Vec::new())
        });
        let device = TestDevice::default();
        db.send("seed", "seeded question", &config).await;
        let (first, ()) = tokio::join!(
            advance(&db.store, db.target("history"), &model, &device, pending()),
            async {
                let (stream, _) = receive(&listener).await;
                completed(stream, "seeded answer").await;
            }
        );
        assert!(matches!(
            first.unwrap(),
            AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }
        ));
        let history = db.journal("history");
        assert!(
            history.iter().all(|(_, kind, _, _)| kind != "context.compaction"),
            "a single-entry context does not predict a compaction"
        );

        // The barrier: the manual intent wins over the prediction and compacts exactly once.
        db.submit_compaction("intent", "maintenance only", &config).await;
        let (second, ()) = tokio::join!(
            advance(&db.store, db.target("barrier"), &model, &device, pending()),
            async {
                let (stream, summary) = receive(&listener).await;
                assert!(summary.get("tools").is_none());
                completed_summary(stream, "manual summary").await;
            }
        );
        assert!(matches!(
            second.unwrap(),
            AdvanceOutcome::Finished { run, terminal: Terminal::CompactionDone } if run.run_id == "barrier"
        ));
        let barrier = db.journal("barrier");
        let manual: Vec<_> = barrier
            .iter()
            .filter(|(_, kind, _, _)| kind == "context.compaction")
            .collect();
        let [compaction] = manual.as_slice() else {
            panic!("expected one compaction at the barrier")
        };
        assert_eq!(compaction.3["trigger"], "manual");
        assert_eq!(compaction.3["outcome"], "completed");
        assert!(
            !barrier.iter().any(|(_, kind, _, _)| *kind == "step.started"),
            "the maintenance run enters no model step"
        );

        // A later safe point still evaluates the prediction (CP-14) and compacts once.
        db.send("carry-on", "carry on", &config).await;
        let (third, ()) = tokio::join!(
            advance(&db.store, db.target("later-point"), &model, &device, pending()),
            async {
                // The predicted compaction runs first; the ordinary step answers afterwards.
                let (stream, summary) = receive(&listener).await;
                assert!(summary.get("tools").is_none());
                completed_summary(stream, "predicted summary").await;
                let (stream, request) = receive(&listener).await;
                assert!(request.to_string().contains("carry on"));
                completed(stream, "carry on answer").await;
            }
        );
        assert!(matches!(
            third.unwrap(),
            AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }
        ));
        let later = db.journal("later-point");
        let predictive: Vec<_> = later
            .iter()
            .filter(|(_, kind, _, _)| kind == "context.compaction")
            .collect();
        let [compaction] = predictive.as_slice() else {
            panic!("expected one predictive compaction at the later safe point")
        };
        assert_eq!(compaction.3["trigger"], "predictive");
        assert_eq!(compaction.3["outcome"], "completed");
        assert_eq!(
            later.iter().filter(|(_, kind, _, _)| kind == "step.started").count(),
            1,
            "the ordinary run continues after the predicted compaction"
        );
    })
    .await
    .unwrap();
}

// @scenario manual-compaction@f5fd1e878b4c78e6
// @scenario compaction-stop-ownership@3b5f5bc759d53119
// @proves CP-16
#[tokio::test]
async fn failed_manual_compaction_voids_the_intent_and_the_idle_run_still_ends_completed() {
    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, mut config, _) = fixture(0).await;
        std::sync::Arc::make_mut(&mut config.value).insert(
            "context".into(),
            json!({"window": 1000, "reserve_ratio": 0.001}),
        );
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
            Ok(Vec::new())
        });
        let device = TestDevice::default();
        db.send("seed", "seeded question", &config).await;
        let (first, ()) = tokio::join!(
            advance(&db.store, db.target("history"), &model, &device, pending()),
            async {
                let (stream, _) = receive(&listener).await;
                completed(stream, "seeded answer").await;
            }
        );
        assert!(matches!(
            first.unwrap(),
            AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }
        ));

        db.submit_compaction("intent", "maintenance only", &config).await;
        let (second, ()) = tokio::join!(
            advance(&db.store, db.target("idle"), &model, &device, pending()),
            async {
                let (stream, summary) = receive(&listener).await;
                assert!(summary.get("tools").is_none());
                reply(
                    stream,
                    "500 Internal Server Error",
                    "Content-Type: text/plain\r\n",
                    "private-summary-failure",
                )
                .await;
            }
        );
        // The idle maintenance run still wraps up as usual: completed, no model step (CP-16).
        assert!(matches!(
            second.unwrap(),
            AdvanceOutcome::Finished { run, terminal: Terminal::CompactionDone } if run.run_id == "idle"
        ));
        let rows = db.journal("idle");
        let maintained: Vec<_> = rows
            .iter()
            .filter(|(_, kind, _, _)| kind == "context.compaction")
            .collect();
        let [compaction] = maintained.as_slice() else {
            panic!("expected one compaction conclusion")
        };
        assert_eq!(compaction.3["outcome"], "failed");
        assert!(compaction.3["intent_through"].is_u64(), "the failure consumes the intent");
        assert!(
            !rows
                .iter()
                .any(|(_, kind, _, _)| matches!(kind.as_str(), "step.started" | "model.call"))
        );
        let end = rows.last().unwrap();
        assert_eq!(end.1, "run.ended");
        assert_eq!(end.3["outcome"], "completed");
        assert_eq!(end.3["stop_reason"]["kind"], "compaction_done");
        // The projection records the message type in `role` (`kind` is reserved
        // for system reminders), the same field the success case asserts on.
        // No state filter: a failed compaction must leave no summary entry at
        // all, active or not.
        let summaries: i64 = db
            .db
            .query_row(
                "SELECT count(*) FROM view_context WHERE session_id = ?1 AND json_extract(message, '$.role') = 'summary-info'",
                [&db.session],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(summaries, 0, "a failed compaction leaves the context unchanged");

        // The voided intent does not retry: the next ordinary run answers without compacting.
        db.send("carry-on", "carry on", &config).await;
        let (third, ()) = tokio::join!(
            advance(&db.store, db.target("carry-on"), &model, &device, pending()),
            async {
                let (stream, request) = receive(&listener).await;
                assert!(request.to_string().contains("carry on"));
                completed(stream, "carry on answer").await;
            }
        );
        assert!(matches!(
            third.unwrap(),
            AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }
        ));
        let carry_on = db.journal("carry-on");
        assert!(
            carry_on
                .iter()
                .all(|(_, kind, _, _)| kind != "context.compaction"),
            "the consumed intent is not retried automatically"
        );
    })
    .await
    .unwrap();
}

/// A tool that files a manual-compaction intent while it runs, then settles.
/// Filing it mid-step is what makes it "pending but unknown": the Store sees
/// the intent in the inbox at once, while the Runtime's `intent_through` only
/// advances at the next intake read, so the step end hits the CP-13 guard.
struct IntentFilingTool {
    store: SqliteProvider,
    session: String,
    config: EffectiveConfig,
    filed: std::sync::atomic::AtomicUsize,
}

impl RunTools for IntentFilingTool {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async move {
            Ok(ToolAuthorization::Allow {
                basis: serde_json::Map::from_iter([("source".into(), json!("fixture"))]),
            })
        })
    }

    fn execute<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        call: &'a ToolCall,
    ) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move {
            self.filed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.store
                .submit_pending_compaction(
                    PreparedUserMessage {
                        product: PRODUCT,
                        session_id: &self.session,
                        agent_id: "m",
                        request_id: "mid-step",
                        body: "maintenance only",
                        title: None,
                        config: &pending_config(&self.config.value),
                        metadata: None,
                    },
                    PendingCompactionConfig::Config,
                    None,
                )
                .await
                .unwrap();
            ToolCompletion::Result(ToolMessage::new(
                call,
                "tool fixture result",
                ToolStatus::Completed,
            ))
        })
    }

    fn archive_compaction<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        archive_key: &'a str,
        _markdown: &'a [u8],
    ) -> PortFuture<'a, Result<CompactionArchive, &'static str>> {
        Box::pin(async move {
            Ok(CompactionArchive {
                device_id: "test-device".into(),
                path: format!("/fixture/.anywhere/compaction/{archive_key}.md"),
            })
        })
    }
}

/// Reply with one tool call, so the step stays open across a tool.
fn tool_call_reply(stream: tokio::net::TcpStream, text: &str) {
    let text = text.to_owned();
    tokio::spawn(async move {
        let output = json!([
            {"type":"output_text", "text": text, "annotations":[]},
            {"type":"function_call", "id":"fixture-call", "call_id":"fixture-tool", "name":"Fixture", "arguments":"{\"query\":\"x\"}", "status":"completed"}
        ]);
        let end = json!({"type":"response.completed", "response":{"status":"completed", "output":output, "usage":{"input_tokens":41,"output_tokens":8}}});
        reply(
            stream,
            "200 OK",
            "Content-Type: text/event-stream\r\n",
            &format!("data: {end}\n\n"),
        )
        .await;
    });
}

// @scenario manual-compaction@f5fd1e878b4c78e6
// @proves R-2 CP-13
// An intent filed while a step runs is unknown to the Runtime: `intent_through`
// is still None at `record(Ended)`, and a step end is a single `step.ended`
// row that the Store's CP-13 guard does not cover (it guards only a
// `completed` terminal and the fast text close). So the step end is not
// refused, and nothing consumes the intent there. The intent is read by the
// next `before_model`, which compacts and carries the replacement to the
// kernel, so the next model call is built from the replaced context. This
// locks that real path; there is no step-end guard retry to lose the
// replacement, which is why the Runtime keeps none.
#[tokio::test]
async fn an_intent_filed_mid_step_reaches_the_next_model_call_through_before_model() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, mut config, _) = fixture(0).await;
        std::sync::Arc::make_mut(&mut config.value).insert(
            "context".into(),
            json!({"window": 1000, "reserve_ratio": 0.001}),
        );
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
            Ok(vec![runtime::model_http::ResponsesTool {
                custom_grammar: None,
                name: "Fixture".into(),
                description: "Compute a fixture result".into(),
                parameters: json!({"type":"object","properties":{"query":{"type":"string"}}}),
                side_effect: false,
                inbox_wait_only: false,
                title: None,
            }])
        });
        let device = TestDevice::default();
        db.send("seed", "older-question", &config).await;
        let (first, ()) = tokio::join!(
            advance(&db.store, db.target("history"), &model, &device, pending()),
            async {
                let (stream, _) = receive(&listener).await;
                completed(stream, "older answer").await;
            }
        );
        assert!(matches!(
            first.unwrap(),
            AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }
        ));
        // The seeded history is long enough that a manual compaction folds it.
        db.send("current", "current-question", &config).await;

        let tool = IntentFilingTool {
            store: db.store.clone(),
            session: db.session.clone(),
            config: config.clone(),
            filed: AtomicUsize::new(0),
        };
        let serve = async {
            // Step 1: the model answers with a tool call; the tool files the intent.
            let (stream, _) = receive(&listener).await;
            tool_call_reply(stream, "calling a tool");
            // Step 1 closes unhindered (a step end is not guarded). The next
            // `before_model` reads the intent and compacts before step 2's
            // model call. This model declares tools, so the summary request
            // carries them with tool use disabled.
            let (stream, summary) = receive(&listener).await;
            assert_eq!(
                summary["tool_choice"], "none",
                "the step boundary issues a summary request, not a model call"
            );
            let folded = summary.to_string();
            assert!(folded.contains("older-question"));
            assert!(folded.contains("current-question"));
            completed_summary(stream, "manual summary of the earlier turns").await;
            // Step 2: the next model call must be built from the replaced context.
            let (stream, request) = receive(&listener).await;
            let wire = request.to_string();
            assert!(
                !wire.contains("older-question"),
                "the pre-compaction history must not reach the next model call"
            );
            assert!(
                wire.contains("manual summary of the earlier turns"),
                "the summary the replacement produced must reach the next model call"
            );
            // The tool result of the still-open step is retained, not folded.
            assert!(
                wire.contains("tool fixture result"),
                "the retained tool result of the closing step reaches the next model call"
            );
            completed(stream, "final answer").await;
        };
        let (result, ()) = tokio::join!(
            advance(&db.store, db.target("guarded"), &model, &tool, pending()),
            serve
        );
        assert!(matches!(
            result.unwrap(),
            AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }
        ), "the intent is consumed and the Run ends normally");
        assert_eq!(tool.filed.load(Ordering::SeqCst), 1);
        let rows = db.journal("guarded");
        let maintained: Vec<_> = rows
            .iter()
            .filter(|(_, kind, _, _)| kind == "context.compaction")
            .collect();
        let [compaction] = maintained.as_slice() else {
            panic!("the step boundary must consume the intent with exactly one compaction")
        };
        assert_eq!(compaction.3["trigger"], "manual");
        assert_eq!(compaction.3["outcome"], "completed");
        // The compaction sits between the step 1 close and the step 2 model call.
        let pos = |wanted: &str, step: Option<u64>| {
            rows.iter()
                .position(|(_, kind, at, _)| *kind == wanted && *at == step)
                .unwrap()
        };
        assert!(pos("step.ended", Some(1)) < pos("context.compaction", None));
        assert!(pos("context.compaction", None) < pos("model.call", Some(2)));
        // Exactly one step end was written for step 1: it was not refused and
        // retried behind the intent, because a step end is not guarded.
        assert_eq!(
            rows.iter()
                .filter(|(_, kind, step, _)| *kind == "step.ended" && *step == Some(1))
                .count(),
            1
        );
        // Exactly one summary was written, for exactly one consumed intent. The
        // projection records the message type in `role` (`kind` is reserved for
        // system reminders), and only the active entry holds its body.
        let summaries: i64 = db
            .db
            .query_row(
                "SELECT count(*) FROM view_context WHERE session_id = ?1 AND state = 'active' AND json_extract(message, '$.role') = 'summary-info'",
                [&db.session],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(summaries, 1);
    })
    .await
    .unwrap();
}

// @scenario manual-compaction@f5fd1e878b4c78e6
// @proves R-2 CP-13
// A budget terminal is a `completed` terminal, which is the one close the
// Store's CP-13 guard refuses. An intent filed while the last step runs is
// unknown to the Runtime, so the step limit ends the Run with the intent still
// pending. The terminal commit is refused and retried after the intent is
// consumed: the Run still records its `max_steps_reached` terminal instead of
// failing with a storage error, and the intent is used exactly once.
#[tokio::test]
async fn a_budget_terminal_consumes_a_pending_intent_and_still_lands() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, mut config, _) = fixture(0).await;
        let config_value = std::sync::Arc::make_mut(&mut config.value);
        config_value.insert(
            "context".into(),
            json!({"window": 1000, "reserve_ratio": 0.001}),
        );
        config_value.insert("budget".into(), json!({"max_steps": 1}));
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
            Ok(vec![runtime::model_http::ResponsesTool {
                custom_grammar: None,
                name: "Fixture".into(),
                description: "Compute a fixture result".into(),
                parameters: json!({"type":"object","properties":{"query":{"type":"string"}}}),
                side_effect: false,
                inbox_wait_only: false,
                title: None,
            }])
        });
        let device = TestDevice::default();
        // Seed with no budget cap so the history Run is not itself truncated.
        let mut seed_config = config.clone();
        std::sync::Arc::make_mut(&mut seed_config.value).remove("budget");
        db.send("seed", "older-question", &seed_config).await;
        let (first, ()) = tokio::join!(
            advance(&db.store, db.target("history"), &model, &device, pending()),
            async {
                let (stream, _) = receive(&listener).await;
                completed(stream, "older answer").await;
            }
        );
        assert!(matches!(
            first.unwrap(),
            AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }
        ));
        db.send("current", "current-question", &config).await;

        let tool = IntentFilingTool {
            store: db.store.clone(),
            session: db.session.clone(),
            config: config.clone(),
            filed: AtomicUsize::new(0),
        };
        let serve = async {
            // The only permitted step: a tool call, and the tool files the intent.
            let (stream, _) = receive(&listener).await;
            tool_call_reply(stream, "calling a tool");
            // The step limit ends the Run; the refused terminal consumes the intent.
            let (stream, summary) = receive(&listener).await;
            assert_eq!(
                summary["tool_choice"], "none",
                "the refused terminal issues a summary request"
            );
            completed_summary(stream, "manual summary of the earlier turns").await;
        };
        let (result, ()) = tokio::join!(
            advance(&db.store, db.target("budgeted"), &model, &tool, pending()),
            serve
        );
        assert!(
            matches!(
                result.unwrap(),
                AdvanceOutcome::Finished { run, terminal: Terminal::MaxStepsReached } if run.run_id == "budgeted"
            ),
            "the step limit still ends the Run as a budget terminal"
        );
        assert_eq!(tool.filed.load(Ordering::SeqCst), 1);
        let rows = db.journal("budgeted");
        let end = rows.last().unwrap();
        assert_eq!(end.1, "run.ended");
        assert_eq!(end.3["outcome"], "completed");
        assert_eq!(end.3["stop_reason"]["kind"], "max_steps_reached");
        let maintained: Vec<_> = rows
            .iter()
            .filter(|(_, kind, _, _)| kind == "context.compaction")
            .collect();
        let [compaction] = maintained.as_slice() else {
            panic!("the refused terminal must consume the intent with exactly one compaction")
        };
        assert_eq!(compaction.3["trigger"], "manual");
        assert_eq!(compaction.3["outcome"], "completed");
        assert!(
            compaction.0 < end.0,
            "the intent is consumed before the terminal lands"
        );
    })
    .await
    .unwrap();
}

// @scenario manual-compaction@f5fd1e878b4c78e6
// @proves R-2 CP-13
// A *failed* terminal is not behind the CP-13 guard. The Store gates only a
// `completed` terminal (`completes_run`) and the fast text close, because a
// Run that already failed must always be able to record its reason: refusing
// it behind an unread compaction would strand the failure. So an intent filed
// while the step overflows does not refuse the overflow terminal. It lands on
// the first attempt with the overflow reason, and the intent stays unconsumed
// for the next Run that reaches a safe point. This locks why the overflow
// terminal needs no consumption retry, and would fail if the guard ever grew
// to cover `failed` terminals without one.
#[tokio::test]
async fn an_overflow_failure_lands_at_once_and_leaves_a_pending_intent_for_later() {
    timeout(LIMIT, async {
        let db = SqlFixture::open().await;
        let (listener, policy, mut config, _) = fixture(1).await;
        std::sync::Arc::make_mut(&mut config.value).insert(
            "context".into(),
            json!({"window":1024,"reserve_ratio":0.01}),
        );
        let model = ResponsesRunModel::new(&policy, PRODUCT.product_id, None, |_: &EffectiveConfig| {
            Ok(Vec::new())
        });
        let device = TestDevice::default();
        db.send("seed", "older-question", &config).await;
        let (first, ()) = tokio::join!(
            advance(&db.store, db.target("history"), &model, &device, pending()),
            async {
                let (stream, _) = receive(&listener).await;
                completed(stream, &"old answer fixture ".repeat(20)).await;
            }
        );
        assert!(matches!(
            first.unwrap(),
            AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }
        ));
        db.send("current", "current-question", &config).await;
        let serve = async {
            // The model call overflows; the step fails with a reactive compaction pending.
            let (primary, _) = receive(&listener).await;
            overflow(primary).await;
            // The intent arrives while the reactive compaction is running.
            let (summary, _) = receive(&listener).await;
            db.submit_compaction("late", "maintenance only", &config).await;
            // The reactive summary fails too, so the Run ends on the overflow.
            overflow(summary).await;
            // No further request: the intent is left for a later Run, and a
            // failed terminal is not refused, so no manual summary is issued.
        };
        let (result, ()) = tokio::join!(
            advance(&db.store, db.target("overflow"), &model, &device, pending()),
            serve
        );
        assert!(
            matches!(
                result.unwrap(),
                AdvanceOutcome::Finished { run, terminal: Terminal::Failed } if run.run_id == "overflow"
            ),
            "the Run ends on its recorded overflow reason"
        );
        let rows = db.journal("overflow");
        let end = rows.last().unwrap();
        assert_eq!(end.1, "run.ended");
        assert_eq!(end.3["outcome"], "failed");
        assert!(
            end.3["stop_reason"]["text"].as_str().unwrap().contains("Failure reason:"),
            "the overflow terminal carries its failure reason: {}",
            end.3["stop_reason"]["text"]
        );
        // Only the reactive conclusion exists: the intent was not consumed here.
        let compacted: Vec<_> = rows
            .iter()
            .filter(|(_, kind, _, _)| kind == "context.compaction")
            .collect();
        let [reactive] = compacted.as_slice() else {
            panic!("exactly the reactive conclusion, no manual consumption")
        };
        assert_eq!(reactive.3["trigger"], "reactive");
        assert_eq!(reactive.3["outcome"], "failed");
        assert!(reactive.0 < end.0, "the reactive attempt precedes the terminal");
        // The intent is still pending for the next Run, which consumes it there.
        let still_pending: i64 = db
            .db
            .query_row(
                "SELECT count(*) FROM inbox WHERE request_id = 'late' AND compaction_intent = 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(still_pending, 1, "the intent survives the failed terminal");
        // With no ordinary message waiting, the next Run is a maintenance Run:
        // it consumes the intent, writes its summary and ends without a model step.
        let (later, ()) = tokio::join!(
            advance(&db.store, db.target("carry-on"), &model, &device, pending()),
            async {
                let (stream, summary) = receive(&listener).await;
                // This model declares no tools, so the summary request carries
                // neither `tools` nor `tool_choice`; the summary reminder is the
                // tool-count-independent mark of a summary request.
                assert!(
                    summary.to_string().contains("context_compaction_request"),
                    "the intent is consumed by the next Run with a summary request"
                );
                completed_summary(stream, "manual summary of the earlier turns").await;
            }
        );
        assert!(matches!(
            later.unwrap(),
            AdvanceOutcome::Finished { run, terminal: Terminal::CompactionDone } if run.run_id == "carry-on"
        ));
        let carried = db.journal("carry-on");
        let manual: Vec<_> = carried
            .iter()
            .filter(|(_, kind, _, _)| kind == "context.compaction")
            .collect();
        let [manual] = manual.as_slice() else { panic!("one manual compaction in the later Run") };
        assert_eq!(manual.3["trigger"], "manual");
        assert_eq!(manual.3["outcome"], "completed");
    })
    .await
    .unwrap();
}

use pending_fixture_config::pending_config;

#[path = "support/pending_fixture_config.rs"]
mod pending_fixture_config;
