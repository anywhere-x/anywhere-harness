use std::num::{NonZeroU16, NonZeroU64};

use anywhere_engine_core::{AssistantMessage, Message, ToolCall, ToolMessage, ToolStatus};
use anywhere_engine_runtime::message_codec::encode_message;
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        LeaseStatus, LeaseStore, ProductSource, ReplayReceipt, RunCommit, RunCommitOutcome,
        RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunWriteGuard,
        background_process::{
            BackgroundProcessIdentity, BackgroundProcessKey, BackgroundProcessObservation,
            BackgroundProcessSettlement, BackgroundProcessStore, BackgroundProcessTerminal,
            BackgroundSettlementOutcome,
        },
        observe::ObserveAuthorization,
        process_reads::ProcessReadStore,
    },
};

use super::*;

const DIRECTORY: &str = "/v1/sessions/processes/directory";
const TIMELINE: &str = "/sessions/timeline/read";
const RESTART_RUN: &str = "combined-restart-run";
const RESTART_CALL: &str = "combined-restart-call";

pub(super) struct ProcessReplay {
    store: SqliteProvider,
    original: BackgroundProcessIdentity,
}

impl ProcessReplay {
    pub(super) async fn reject_settlement(
        engine: &Engine,
        session: &str,
        registered: &Value,
        cursor: &Value,
    ) -> Self {
        let path = engine._dir.path().join("dispatch.db");
        let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let key = BackgroundProcessKey {
            product_id: PRODUCT.into(),
            session_id: session.into(),
            agent_id: MAIN.into(),
            process_id: registered["process_id"].as_str().unwrap().into(),
        };
        let original = store
            .background_process(&key)
            .await
            .unwrap()
            .unwrap()
            .identity;
        assert_eq!(registered["call_id"], original.call_id);
        let replay = Self { store, original };
        let timeline = engine
            .post(TIMELINE, json!({"session_id":session,"limit":1}))
            .await;
        let directory = engine.post(DIRECTORY, json!({"session_id":session})).await;
        assert_eq!(directory["observation_cursor"], *cursor);

        let writer = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
        writer.busy_timeout(Duration::from_secs(2)).unwrap();
        writer
            .execute_batch(
                "CREATE TRIGGER fixture_reject_process_settlement
             BEFORE UPDATE OF registered ON view_process_directory
             WHEN OLD.registered = 1 AND NEW.registered = 0
             BEGIN SELECT RAISE(ABORT, 'fixture process settlement failure'); END;",
            )
            .unwrap();
        let failure = replay
            .store
            .settle_background_process(replay.old_receipt(), RunWriteGuard::unrestricted())
            .await
            .expect_err("the directory update must fail inside the settlement transaction");
        writer
            .execute_batch("DROP TRIGGER fixture_reject_process_settlement;")
            .unwrap();
        let cause = std::error::Error::source(&failure).expect("the SQLite cause");
        assert_eq!(cause.to_string(), "fixture process settlement failure");
        assert_eq!(
            engine
                .post(TIMELINE, json!({"session_id":session,"limit":1}))
                .await,
            timeline
        );
        assert_eq!(
            engine.post(DIRECTORY, json!({"session_id":session})).await,
            directory
        );
        assert_no_process_changes(engine, session, cursor).await;
        assert_eq!(
            replay
                .store
                .background_process(&key)
                .await
                .unwrap()
                .unwrap()
                .identity,
            replay.original
        );
        let notices: i64 = engine.db.query_row(
            "SELECT count(*) FROM inbox WHERE session_id=?1 AND agent_id=?2 AND kind='background_process'",
            [session, MAIN], |row| row.get(0),
        ).unwrap();
        assert_eq!(notices, 0);
        replay
    }

    pub(super) async fn restart_and_replay(
        self,
        engine: &Engine,
        session: &str,
        device: &std::path::Path,
        config: &Value,
        settled: &Value,
    ) {
        let lease = self
            .store
            .acquire_lease(session, MAIN, "fixture-process-replay")
            .await
            .unwrap()
            .unwrap()
            .token;
        resume::submit(
            engine,
            session,
            RESTART_RUN,
            "Restart the background process",
            config,
        )
        .await;
        let opened = self
            .store
            .open_run(session, MAIN, RESTART_RUN, &lease)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(opened.run_id, RESTART_RUN);
        let new_log = device.join("combined-restart.log");
        let rows = self.restart_rows(&new_log);
        let batch = RunCommit {
            product_id: PRODUCT,
            session_id: session,
            agent_id: MAIN,
            run_id: RESTART_RUN,
            lease: &lease,
            expected: opened.snapshot.version,
            rows: &rows,
        };
        let RunCommitOutcome::Committed {
            previous,
            version,
            delta,
            ..
        } = self.store.commit_run(batch).await.unwrap()
        else {
            panic!("the replacement process registration must commit")
        };
        let terminal = self
            .store
            .commit_run(RunCommit {
                expected: version,
                rows: &terminal_rows(),
                ..batch
            })
            .await
            .unwrap();
        assert!(matches!(terminal, RunCommitOutcome::Committed { .. }));
        assert_eq!(
            self.store
                .lease_status(session, MAIN, &lease)
                .await
                .unwrap(),
            LeaseStatus::Lost
        );

        let update = engine
            .post(
                DIRECTORY,
                json!({"session_id":session,"observation_cursor":settled}),
            )
            .await;
        let [entry] = update["entries"].as_array().unwrap().as_slice() else {
            panic!("there must be one new registration: {update}")
        };
        assert_eq!(entry["process_id"], self.original.key.process_id);
        assert_eq!(entry["call_id"], RESTART_CALL);
        assert_eq!(entry["registered"], true);
        assert_eq!(entry["revision"].as_i64(), delta.process_directory_revision);
        assert_ne!(update["observation_cursor"], *settled);

        let expected = ReplayReceipt {
            version,
            first_seq: delta.first_seq,
            preceding: NonZeroU64::new(previous.journal_seq),
        };
        assert_eq!(
            self.store.commit_run(batch).await.unwrap(),
            RunCommitOutcome::AlreadyCommitted { receipt: expected }
        );
        assert_eq!(
            self.store
                .settle_background_process(self.old_receipt(), RunWriteGuard::unrestricted())
                .await
                .unwrap(),
            BackgroundSettlementOutcome::Ignored
        );
        assert_no_process_changes(engine, session, &update["observation_cursor"]).await;
        let directory = engine.post(DIRECTORY, json!({"session_id":session})).await;
        assert_eq!(directory["registered"]["entries"], json!([entry]));

        let auth = ObserveAuthorization::Request(ProductSource {
            product_id: PRODUCT,
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        });
        let replacement = self
            .store
            .process_log_source(auth, &self.original.key, Some(RESTART_CALL))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replacement.identity.call_id, RESTART_CALL);
        assert_eq!(replacement.log_path.as_deref(), new_log.to_str());
        assert!(!replacement.handle_replaced);
        let original = self
            .store
            .process_log_source(auth, &self.original.key, Some(&self.original.call_id))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(original.identity, self.original);
        assert!(original.handle_replaced);
        let mut log = session_events::SessionEvents::subscribe_path(
            &engine.client,
            &engine.url,
            "/v1/sessions/processes/log",
            &engine.token,
            json!({
                "session_id":session,"agent_id":MAIN,"process_id":original.identity.key.process_id,
                "call_id":original.identity.call_id,"offset":0,
            }),
            BUDGET,
        )
        .await;
        let (_, output) = log
            .until(|event, _| event == "log" || event == "error")
            .await;
        assert_eq!(output["data"], "combined-process-output", "{output}");
        assert_eq!(output["base_offset"], 0);
        assert_eq!(output["next_offset"], "combined-process-output".len());
        assert_eq!(
            log.until(|event, _| event == "end").await.1,
            json!({"reason":"exited"})
        );
        assert_no_process_changes(engine, session, &update["observation_cursor"]).await;
    }

    fn old_receipt(&self) -> BackgroundProcessSettlement {
        BackgroundProcessSettlement {
            expected: self.original.clone(),
            terminal: BackgroundProcessTerminal::RuntimeEnded(BackgroundProcessObservation {
                process_id: self.original.key.process_id.clone(),
                stable_device_id: self.original.stable_device_id.clone().unwrap(),
                runtime_instance_id: self.original.runtime_instance_id.clone().unwrap(),
            }),
            body: "The delayed receipt belongs to the original process".into(),
        }
    }

    fn restart_rows(&self, new_log: &std::path::Path) -> [RunCommitRow; 5] {
        let call = ToolCall {
            id: RESTART_CALL.into(),
            name: "Bash".into(),
            ..ToolCall::default()
        };
        let proposed = Message::Assistant(AssistantMessage {
            tool_calls: vec![call.clone()],
            ..AssistantMessage::default()
        });
        let output = Message::Tool(ToolMessage::new(
            &call,
            "The process restarted",
            ToolStatus::Completed,
        ));
        // The test supplies a Device declaration directly to the Store. Its workspace
        // has no live route, so patrol cannot settle it using the original OS process.
        let declaration = json!({
            "process_id":self.original.key.process_id,"execution_call_id":RESTART_CALL,
            "stable_device_id":self.original.stable_device_id,"runtime_instance_id":self.original.runtime_instance_id,
            "device_id":self.original.device_id,"workspace":"fixture-process-replay",
            "note":"Replacement process","reason":"budget","log_path":new_log,
        });
        [
            row(RunRowKind::StepStarted, "restart-step", json!({})),
            row(RunRowKind::ModelCall, "restart-model", model_call(proposed)),
            row(
                RunRowKind::ToolDispatched,
                "restart-dispatch",
                json!({
                    "call_id":RESTART_CALL,"arguments":{},"allow_basis":{"kind":"fixture"},
                }),
            ),
            row(
                RunRowKind::ToolEnded,
                "restart-result",
                json!({
                    "call_id":RESTART_CALL,"outcome":"completed","message":encode_message(&output).unwrap(),
                    "background_process":declaration,
                }),
            ),
            row(
                RunRowKind::StepEnded,
                "restart-step-end",
                json!({"outcome":"completed"}),
            ),
        ]
    }
}

async fn assert_no_process_changes(engine: &Engine, session: &str, cursor: &Value) {
    assert_eq!(
        engine
            .post(
                DIRECTORY,
                json!({"session_id":session,"observation_cursor":cursor})
            )
            .await,
        json!({"entries":[],"observation_cursor":cursor})
    );
}

fn terminal_rows() -> [RunCommitRow; 4] {
    let answer = Message::Assistant(AssistantMessage {
        content: "The fixture finished".into(),
        ..AssistantMessage::default()
    });
    [
        row(RunRowKind::StepStarted, "close-step", json!({})),
        row(RunRowKind::ModelCall, "close-model", model_call(answer)),
        row(
            RunRowKind::StepEnded,
            "close-step-end",
            json!({"outcome":"completed"}),
        ),
        row(
            RunRowKind::RunEnded,
            "close-run",
            json!({
                "outcome":"completed","stop_reason":{"kind":"model_completed","text":"The fixture finished"},
            }),
        ),
    ]
}

fn model_call(message: Message) -> Value {
    json!({"outcome":"completed","attempts":1,"retries":[],"message":encode_message(&message).unwrap()})
}

fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: format!("{RESTART_RUN}-{source_key}"),
        content: content.as_object().unwrap().clone(),
    }
}
