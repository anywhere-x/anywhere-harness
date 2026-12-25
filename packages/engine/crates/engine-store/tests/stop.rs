use std::{future::Future, num::NonZeroU16, path::PathBuf};

use anywhere_engine_store::{
    providers::sqlite::{SqliteProvider, SqliteStore},
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground, CreationBackground,
        LeaseStatus, LeaseToken, MessageAdmission, NewSession, PreparedUserMessage, ProductSource,
        ReplayReceipt, RunCommit, RunCommitOutcome, RunCommitRow, RunRowKind, RunVersion,
        ScheduledAdmissionStore, SessionAdmission, StopAgent, StopOutcome, StopPartialOutput,
        StopStore, StoreError,
    },
};
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};

const AGENT: &str = "m";
const RUN: &str = "original-run";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "fixture-product",
    product_auth_version: 3,
    product_key_version: 2,
    expires_at: f64::MAX,
};

/// Run a synchronous test body on one runtime: session creation and product
/// input only exist behind the asynchronous provider entry, and a test opens
/// its runtime once instead of starting one per call.
fn current<F: Future>(call: impl FnOnce() -> F) -> F::Output {
    tokio::runtime::Runtime::new().unwrap().block_on(call())
}

/// The complete next-generation declaration every product input in this file
/// carries: the policy names the one catalogue entry.
fn declaration() -> Map<String, Value> {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

struct Fixture {
    _directory: tempfile::TempDir,
    path: PathBuf,
    session: String,
    store: SqliteStore,
}

impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        let store = SqliteStore::open(&path).unwrap();
        let seed = Connection::open(&path).unwrap();
        for id in [PRODUCT.product_id, "other-product"] {
            seed.execute(
                "INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version, product_key_version)
                 VALUES (?1, ?1, 'fixture', '2026-01-01T00:00:00Z', ?2, ?3)",
                params![id, PRODUCT.product_auth_version, PRODUCT.product_key_version],
            ).unwrap();
        }
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
        let provider = SqliteProvider::open(&path, NonZeroU16::MIN)
            .await
            .unwrap();
        let SessionAdmission::Created(session) = provider
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: AGENT,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fixture should create a session")
        };
        Self {
            _directory: directory,
            path,
            session,
            store,
        }
    }

    fn observer(&self) -> Connection {
        Connection::open(&self.path).unwrap()
    }

    /// One product input through the current entry (`POST /sessions/inputs/submit`).
    /// Every call in this file uses a request number no earlier input took.
    async fn send(&self, id: &str) {
        let (_, scheduled) = SqliteProvider::open(&self.path, NonZeroU16::MIN)
            .await
            .unwrap()
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id: id,
                body: "fixture input",
                title: None,
                config: &declaration(),
                metadata: None,
            })
            .await
            .unwrap();
        assert!(
            matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "the input {id:?} is a new delivery, got {:?}",
            scheduled.admission
        );
    }

    fn claim(&mut self) -> LeaseToken {
        self.store
            .acquire_lease(&self.session, AGENT, "worker-node")
            .unwrap()
            .unwrap()
            .token
    }

    async fn start(&mut self) -> (LeaseToken, RunVersion) {
        self.send("initial-input").await;
        let lease = self.claim();
        let run = self
            .store
            .open_run(&self.session, AGENT, RUN, &lease)
            .unwrap()
            .unwrap();
        (lease, run.snapshot.version)
    }

    fn stop(&self) -> StopAgent<'_> {
        StopAgent {
            product: PRODUCT,
            session_id: &self.session,
            agent_id: AGENT,
            holder: "stopping-node",
        }
    }

    fn commit(
        &mut self,
        lease: &LeaseToken,
        expected: RunVersion,
        rows: &[RunCommitRow],
    ) -> Result<RunCommitOutcome, StoreError> {
        self.store.commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id: AGENT,
            run_id: RUN,
            lease,
            expected,
            rows,
        })
    }
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.into(),
        content: content.as_object().unwrap().clone(),
    }
}

fn model(calls: &[(&str, &str)]) -> [RunCommitRow; 2] {
    let calls: Vec<_> = calls
        .iter()
        .map(|(id, name)| json!({"id": id, "name": name}))
        .collect();
    [
        row(RunRowKind::StepStarted, "first-step", json!({})),
        row(
            RunRowKind::ModelCall,
            "first-model",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "fixture output", "tool_calls": calls},
            }),
        ),
    ]
}

fn dispatch(call: &str) -> RunCommitRow {
    row(
        RunRowKind::ToolDispatched,
        &format!("dispatch-{call}"),
        json!({
            "call_id": call, "arguments": {"fixture": true}, "allow_basis": {"kind": "fixture"},
        }),
    )
}

fn result(call: &str) -> RunCommitRow {
    row(
        RunRowKind::ToolEnded,
        &format!("result-{call}"),
        json!({
            "call_id": call, "outcome": "completed",
            "message": {"role": "tool", "tool_call_id": call, "content": "original result"},
        }),
    )
}

fn version(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("expected a new batch")
    };
    version
}

fn read_closure(observer: &Connection, cutoff: u64) -> Vec<(String, Value)> {
    observer
        .prepare("SELECT type, content FROM journal WHERE seq > ?1 ORDER BY seq")
        .unwrap()
        .query_map([i64::try_from(cutoff).unwrap()], |row| {
            Ok((row.get(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
        .map(|row| {
            let (kind, content) = row.unwrap();
            (kind, serde_json::from_str(&content).unwrap())
        })
        .collect()
}

// @scenario stop-idempotent@36facd15f7babdb4
#[tokio::test]
async fn stop_settles_only_unfinished_tools_and_reports_the_original_run_version_and_wake() {
    // S-02, S-03, S-05 and C-01. Use a separate Store provider for product stops.
    let mut fixture = Fixture::new().await;
    let (lease, start) = fixture.start().await;
    let step = model(&[
        ("pending", "queued-tool"),
        ("in-flight", "sent-tool"),
        ("settled", "done-tool"),
    ]);
    let model_version = version(fixture.commit(&lease, start, &step).unwrap());
    let last = version(
        fixture
            .commit(
                &lease,
                model_version,
                &[
                    dispatch("in-flight"),
                    dispatch("settled"),
                    result("settled"),
                ],
            )
            .unwrap(),
    );
    fixture.send("next-input").await;
    let stopper = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    let peer = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    let (left, right) = tokio::join!(
        stopper.stop_agent(fixture.stop()),
        peer.stop_agent(fixture.stop())
    );
    let (run_id, stopped, wake) = match (left.unwrap(), right.unwrap()) {
        (
            StopOutcome::Accepted {
                run_id,
                version,
                wake,
                result_delivery_queued: false,
                session_became_idle: true,
            },
            StopOutcome::Idle,
        )
        | (
            StopOutcome::Idle,
            StopOutcome::Accepted {
                run_id,
                version,
                wake,
                result_delivery_queued: false,
                session_became_idle: true,
            },
        ) => (run_id, version, wake),
        outcomes => panic!("one stop must finish the active Run, got {outcomes:?}"),
    };
    assert_eq!(run_id, RUN);
    assert_eq!(stopped.journal_seq, last.journal_seq + 4);
    assert_eq!(stopped.revision, last.revision + 2);
    assert!(wake);
    assert_eq!(
        stopper.stop_agent(fixture.stop()).await.unwrap(),
        StopOutcome::Idle
    );
    assert_eq!(
        fixture
            .store
            .lease_status(&fixture.session, AGENT, &lease)
            .unwrap(),
        LeaseStatus::Lost
    );
    assert!(
        !fixture
            .store
            .release_lease(&fixture.session, AGENT, &lease)
            .unwrap()
    );
    assert!(matches!(
        fixture.commit(&lease, last, &[result("in-flight")]),
        Err(StoreError::LeaseDenied)
    ));

    let observer = fixture.observer();
    let rows = read_closure(&observer, last.journal_seq);
    assert_eq!(
        rows.iter().map(|row| row.0.as_str()).collect::<Vec<_>>(),
        ["tool.ended", "tool.ended", "step.ended", "run.ended"]
    );
    for (row, id, name, interruption) in [
        (&rows[0].1, "pending", "queued-tool", "not_started"),
        (&rows[1].1, "in-flight", "sent-tool", "unknown"),
    ] {
        assert_eq!(row["call_id"], id);
        assert_eq!(row["outcome"], "interrupted");
        assert_eq!(row["interruption"], interruption);
        assert_eq!(row["stopped_by"], "user");
        assert_eq!(row["message"]["tool_name"], name);
        assert_eq!(row["message"]["system_reminders"][0]["by"], "user");
        assert_eq!(row["message"]["content"], "");
    }
    assert_eq!(rows[2].1["outcome"], "interrupted");
    let terminal = &rows[3].1;
    assert_eq!(terminal["outcome"], "interrupted");
    assert_eq!(terminal["stop_reason"]["kind"], "user_stopped");
    assert_eq!(terminal["message"]["kind"], "run_interrupted");
    assert_eq!(terminal["message"]["by"], "user");
    assert_eq!(rows[1].1["error"]["result_certainty"], "unknown");
    assert!(rows[1].1["message"]["duration_ms"].is_number());
    assert!(rows[0].1["message"].get("duration_ms").is_none());
    let competing_terminal = row(RunRowKind::RunEnded, "worker-terminal", terminal.clone());
    assert!(matches!(
        fixture.commit(&lease, last, &[competing_terminal]),
        Err(StoreError::LeaseDenied)
    ));
    let RunCommitOutcome::AlreadyCommitted {
        receipt: ReplayReceipt { version, .. },
    } = fixture.commit(&lease, start, &step).unwrap()
    else {
        panic!("the worker's model batch replays exactly")
    };
    assert_eq!(version, model_version);

    let timeline: (String, i64, i64) = observer
        .query_row(
            "SELECT json_extract(payload, '$.stop_reason.kind'), rev, last_seq FROM view_timeline
         WHERE session_id = ?1 AND agent_id = ?2 AND run_id = ?3 AND kind = 'run'",
            params![fixture.session, AGENT, RUN],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        timeline,
        (
            "user_stopped".into(),
            i64::try_from(stopped.revision).unwrap(),
            i64::try_from(stopped.journal_seq).unwrap()
        )
    );
    // SV-10: `last_reason` is the human-readable stop_reason.text, not the
    // whole reason object — the product's finished-row summary reads it as
    // plain text.
    let (outcome, reason): (String, String) = observer
        .query_row(
            "SELECT last_outcome, last_reason FROM view_agent
             WHERE session_id = ?1 AND agent_id = ?2",
            params![fixture.session, AGENT],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(outcome, "interrupted");
    assert_eq!(reason, terminal["stop_reason"]["text"].as_str().unwrap());

    let next = fixture.claim();
    let next = fixture
        .store
        .open_run(&fixture.session, AGENT, "new-run", &next)
        .unwrap()
        .unwrap();
    assert_eq!(next.run_id, "new-run");
    assert!(next.snapshot.open_step.is_none());
    assert_eq!(
        next.snapshot
            .context
            .iter()
            .filter(|msg| msg["kind"] == "run_interrupted")
            .count(),
        1
    );
}

// @proves S-05 M-03 V-01 V-03
#[test]
fn interrupted_model_batch_retains_verbatim_journal_and_timeline_with_context_only_reminder() {
    current(|| async {
        let mut fixture = Fixture::new().await;
        let (lease, start) = fixture.start().await;
        let raw = "Half & <literal>";
        let reason = "partial reasoning";
        let by = "parent";
        let assistant = json!({
            "role": "assistant", "content": raw, "reasoning": reason, "metadata": {}, "tool_calls": [],
            "usage": null, "model": "", "finished_reason": "interrupted", "timestamp": 1_700_000_000.0,
            "latency_ms": 0, "ttft_ms": 0, "throughput_tps": 0, "reasoning_ms": 0,
            "content_ms": 0, "tool_ms": 0,
        });
        let rows = [
            row(RunRowKind::StepStarted, "interrupted-step", json!({})),
            row(
                RunRowKind::ModelCall,
                "interrupted-model",
                json!({
                    "outcome": "interrupted", "stopped_by": by, "attempts": 2, "retries": [],
                    "message": assistant,
                }),
            ),
            row(
                RunRowKind::StepEnded,
                "interrupted-step-end",
                json!({"outcome": "interrupted"}),
            ),
            row(
                RunRowKind::RunEnded,
                "interrupted-run",
                json!({
                    "outcome": "interrupted", "stop_reason": {"kind": "parent_stopped", "text": "Stopped"},
                    "message": {"role": "system-reminder", "kind": "run_interrupted", "title": "Previous Run Interrupted",
                        "content": "Stopped", "metadata": {}, "payload": {}, "by": by},
                }),
            ),
        ];
        assert!(matches!(
            fixture.commit(&lease, start, &rows[..2]),
            Err(StoreError::RequestConflict)
        ));
        let RunCommitOutcome::Committed { delta, .. } = fixture.commit(&lease, start, &rows).unwrap()
        else {
            panic!("expected an atomic interrupted model batch");
        };
        let context = &delta.messages[0];
        assert_eq!(context["content"], raw);
        assert_eq!(context["reasoning"], reason);
        assert_eq!(context["tool_calls"], json!([]));
        assert_eq!(context["system_reminders"][0]["kind"], "model_interrupted");
        assert_eq!(context["system_reminders"][0]["by"], by);
        assert_eq!(context["system_reminders"][0]["timestamp"], delta.occurred_at);
        assert_eq!(delta.messages[1]["timestamp"], delta.occurred_at);
        assert_eq!(
            context["system_reminders"][0]["content"],
            "Stopped by the main agent; output interrupted here"
        );

        let observer = fixture.observer();
        let durable = read_closure(&observer, start.journal_seq);
        assert_eq!(
            durable.iter().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(),
            ["step.started", "model.call", "step.ended", "run.ended"]
        );
        assert_eq!(durable[1].1["message"], assistant);
        assert_eq!(durable[1].1["attempts"], 2);
        assert_eq!(durable[1].1["retries"], json!([]));
        let mut query = observer.prepare(
            "SELECT payload FROM view_timeline WHERE session_id = ?1 AND agent_id = ?2 AND run_id = ?3
             AND seq = ?4 ORDER BY json_extract(payload, '$.content')",
        ).unwrap();
        let cards: Vec<Value> = query
            .query_map(
                params![fixture.session, AGENT, RUN, i64::try_from(start.journal_seq + 2).unwrap()],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
            .map(|row| serde_json::from_str(&row.unwrap()).unwrap())
            .collect();
        assert_eq!(cards.len(), 2);
        assert_eq!(cards[0]["reasoning"], reason);
        assert_eq!(cards[1]["content"], raw);
        assert!(cards.iter().all(|card| {
            card["stopped_by"] == by && card.get("system_reminders").is_none()
        }));

        fixture.send("followup-input").await;
        let next = fixture.claim();
        let next = fixture
            .store
            .open_run(&fixture.session, AGENT, "next-run", &next)
            .unwrap()
            .unwrap();
        assert!(next.snapshot.context.contains(context));
    });
}


fn partial_output(lease: &LeaseToken) -> StopPartialOutput {
    StopPartialOutput {
        run_id: RUN.into(),
        step: 1,
        attempt: 2,
        lease_witness: lease.observation_owner(),
        text: "partial output".into(),
        reasoning: "partial reasoning".into(),
        has_tool_delta: false,
        source: anywhere_engine_store::store::PartialSource::BufferedModel,
    }
}

// @proves S-05 M-03 V-01 AR-08
#[tokio::test]
async fn stop_closes_the_predicted_step_with_tool_only_output_and_rebuilds_its_context() {
    let mut fixture = Fixture::new().await;
    let (lease, start) = fixture.start().await;
    let mut first = model(&[]).to_vec();
    first.push(row(RunRowKind::StepEnded, "first-end", json!({"outcome":"completed"})));
    let prior = version(fixture.commit(&lease, start, &first).unwrap());
    let output = StopPartialOutput {
        step: 2,
        text: String::new(),
        reasoning: String::new(),
        has_tool_delta: true,
        ..partial_output(&lease)
    };
    let stopper = SqliteProvider::open(&fixture.path, NonZeroU16::MIN).await.unwrap();
    let outcome = stopper.stop_agent_with_partial(fixture.stop(), Some(&output)).await.unwrap();
    assert_eq!(outcome, StopOutcome::Accepted {
        run_id: RUN.into(),
        version: RunVersion { journal_seq: prior.journal_seq + 4, revision: prior.revision + 1 },
        wake: false,
        result_delivery_queued: false,
        session_became_idle: true,
    });
    assert_eq!(stopper.stop_agent_with_partial(fixture.stop(), Some(&output)).await.unwrap(), StopOutcome::Idle);
    assert_eq!(fixture.store.lease_status(&fixture.session, AGENT, &lease).unwrap(), LeaseStatus::Lost);
    let database = fixture.observer();
    let steps: Vec<Option<i64>> = database.prepare("SELECT step FROM journal WHERE seq > ?1 ORDER BY seq")
        .unwrap().query_map([prior.journal_seq as i64], |row| row.get(0)).unwrap()
        .collect::<rusqlite::Result<_>>().unwrap();
    assert_eq!(steps, [Some(2), Some(2), Some(2), None]);
    let rows = read_closure(&database, prior.journal_seq);
    assert_eq!(rows.iter().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(),
        ["step.started", "model.call", "step.ended", "run.ended"]);
    let fact = &rows[1].1;
    assert_eq!(fact["attempts"], 2);
    assert_eq!(fact["retries"], json!([]));
    assert_eq!(fact["stopped_by"], "user");
    let assistant = &fact["message"];
    assert_eq!(assistant["content"], "");
    assert_eq!(assistant["reasoning"], "");
    assert_eq!(assistant["finished_reason"], "interrupted");
    assert_eq!(assistant["tool_calls"], json!([]));
    assert!(assistant.get("system_reminders").is_none());
    let context = || -> Value {
        let raw: String = database.query_row(
            "SELECT message FROM view_context WHERE seq = ?1 AND idx = 0",
            [(prior.journal_seq + 2) as i64], |row| row.get(0),
        ).unwrap();
        serde_json::from_str(&raw).unwrap()
    };
    let before = context();
    assert_eq!(before["system_reminders"][0]["kind"], "model_interrupted");
    assert_eq!(before["system_reminders"][0]["by"], "user");
    let occurred_at: f64 = database.query_row(
        "SELECT occurred_at FROM journal WHERE seq = ?1 AND type = 'model.call'",
        [(prior.journal_seq + 2) as i64],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(before["system_reminders"][0]["timestamp"], occurred_at);
    assert!(assistant["timestamp"].as_f64().unwrap() > 0.0);
    let target = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
    stopper.archive_current(ArchiveSession {
        target, retention_seconds: 300.0, close_active: false, holder: "archive-fixture",
    }, "archive-stop").await.unwrap();
    stopper.restore_current(target, "restore-stop").await.unwrap();
    assert_eq!(context(), before);
}

// @proves S-05 CF-30 V-01
// @scenario model-output-redaction@b5e95f5f9e985727
// A stop stores a single body. A local original is redacted for the public
// card; an already-public fallback must not mask the replacement itself again.
#[tokio::test]
async fn stop_projects_the_declared_partial_source_once_and_rebuilds_the_same_cards() {
    use anywhere_engine_store::store::{PartialSource, observe::{OutputMask, OutputMaskFactory}};
    for (source, input) in [
        (PartialSource::BufferedModel, "private fixture"),
        (PartialSource::LiveDisplay, "[redacted] fixture"),
    ] {
        let mut fixture = Fixture::new().await;
        let (lease, start) = fixture.start().await;
        let mut first = model(&[]).to_vec();
        first.push(row(RunRowKind::StepEnded, "first-end", json!({"outcome":"completed"})));
        let prior = version(fixture.commit(&lease, start, &first).unwrap());
        let stopper = SqliteProvider::open(&fixture.path, NonZeroU16::MIN).await.unwrap()
            .with_output_mask_factory(OutputMaskFactory::new(|_| Some(OutputMask::new(|s| {
                s.replace("redacted", "[redacted]").replace("private", "[redacted]")
            }))));
        let output = StopPartialOutput { step: 2, text: input.into(), reasoning: input.into(), source, ..partial_output(&lease) };
        assert!(matches!(stopper.stop_agent_with_partial(fixture.stop(), Some(&output)).await.unwrap(),
            StopOutcome::Accepted { run_id, .. } if run_id == RUN));
        let database = fixture.observer();
        let rows = read_closure(&database, prior.journal_seq);
        assert_eq!(rows.iter().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(),
            ["step.started", "model.call", "step.ended", "run.ended"]);
        let fact = &rows[1].1;
        assert_eq!(fact["partial_source"], source.as_str());
        assert!(fact.get("public_output").is_none());
        assert_eq!(fact["message"]["content"], input);
        assert_eq!(fact["message"]["reasoning"], input);
        assert_eq!(fact["message"]["tool_calls"], json!([]));
        let coordinate = i64::try_from(prior.journal_seq + 2).unwrap();
        let assert_views = || {
            let mut query = database.prepare("SELECT payload FROM view_timeline WHERE session_id = ?1 AND agent_id = ?2 AND run_id = ?3 AND seq = ?4 ORDER BY idx").unwrap();
            let cards: Vec<Value> = query.query_map(params![fixture.session, AGENT, RUN, coordinate],
                |row| row.get::<_, String>(0)).unwrap().map(|row| serde_json::from_str(&row.unwrap()).unwrap()).collect();
            assert_eq!(cards.len(), 2);
            assert_eq!(cards[0]["reasoning"], "[redacted] fixture");
            assert_eq!(cards[1]["content"], "[redacted] fixture");
            let context: String = database.query_row("SELECT message FROM view_context WHERE seq = ?1 AND idx = 0", [coordinate], |row| row.get(0)).unwrap();
            let context: Value = serde_json::from_str(&context).unwrap();
            assert_eq!(context["content"], input);
            assert_eq!(context["reasoning"], input);
        };
        assert_views();
        let target = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
        stopper.archive_current(ArchiveSession { target, retention_seconds: 300.0, close_active: false, holder: "archive-fixture" }, "archive-masked-stop").await.unwrap();
        stopper.restore_current(target, "restore-masked-stop").await.unwrap();
        assert_views();
    }
}

// @proves S-05 L-06 T-10
// @scenario lease-renew-stop@d7ce3d7347b714ed
// @scenario compaction-stop-ownership@ac53106a84219115
#[tokio::test]
async fn stop_still_closes_the_run_when_live_evidence_cannot_be_used() {
    for case in [
        "absent",
        "lost",
        "new-owner",
        "expired",
        #[cfg(feature = "database-contract-tests")]
        "comparison-clock",
        "other-run",
        "step-ahead",
        "empty",
        "over-limit",
        "already-committed",
    ] {
        let mut fixture = Fixture::new().await;
        let (lease, start) = fixture.start().await;
        let mut output = partial_output(&lease);
        let mut prior = start;
        match case {
            "absent" => {}
            "lost" | "new-owner" => {
                assert!(
                    fixture
                        .store
                        .release_lease(&fixture.session, AGENT, &lease)
                        .unwrap()
                );
                if case == "new-owner" {
                    assert_ne!(fixture.claim().observation_owner(), output.lease_witness);
                }
            }
            "expired" => {
                let database = fixture.observer();
                assert_eq!(
                    database
                        .execute(
                            "UPDATE lease SET expires_at = unixepoch('subsec') - 1
                             WHERE session_id = ?1 AND agent_id = ?2",
                            params![fixture.session, AGENT],
                        )
                        .unwrap(),
                    1,
                );
                assert_eq!(
                    fixture
                        .store
                        .lease_status(&fixture.session, AGENT, &lease)
                        .unwrap(),
                    LeaseStatus::Lost
                );
            }
            #[cfg(feature = "database-contract-tests")]
            "comparison-clock" => {
                // Keep the original lease live on the unshifted clock while
                // leaving enough time for the stop to close with its new lease.
                assert_eq!(
                    fixture.observer().execute(
                        "UPDATE lease SET expires_at = unixepoch('subsec') + 12
                         WHERE session_id = ?1 AND agent_id = ?2",
                        params![fixture.session, AGENT],
                    ).unwrap(),
                    1,
                );
            }
            "other-run" => output.run_id = "previous-run".into(),
            "step-ahead" => output.step = 2,
            "empty" => {
                output.text.clear();
                output.reasoning.clear();
            }
            "over-limit" => output.text = "字".repeat(1024 * 1024),
            "already-committed" => {
                prior = version(fixture.commit(&lease, start, &model(&[])).unwrap());
            }
            _ => unreachable!(),
        }
        let stopper = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
            .await
            .unwrap();
        #[cfg(feature = "database-contract-tests")]
        if case == "comparison-clock" {
            stopper.set_test_clock_offset(20.0).await.unwrap();
        }
        let evidence = (case != "absent").then_some(&output);
        assert!(
            matches!(stopper.stop_agent_with_partial(fixture.stop(), evidence).await.unwrap(),
            StopOutcome::Accepted { ref run_id, wake: false, .. } if run_id == RUN),
            "{case}"
        );
        let database = fixture.observer();
        let rows = read_closure(&database, prior.journal_seq);
        let kinds: Vec<_> = rows.iter().map(|(kind, _)| kind.as_str()).collect();
        if case == "already-committed" {
            assert_eq!(kinds, ["step.ended", "run.ended"], "{case}");
        } else {
            assert_eq!(kinds, ["run.ended"], "{case}");
        }
        assert_eq!(rows.last().unwrap().1["outcome"], "interrupted", "{case}");
        assert_eq!(
            stopper.stop_agent(fixture.stop()).await.unwrap(),
            StopOutcome::Idle
        );
    }
}

#[test]
fn invalid_product_claims_leave_the_claim_and_the_run_intact() {
    current(|| async {
        let mut fixture = Fixture::new().await;
        let (lease, start) = fixture.start().await;
        let mut stopper = SqliteStore::open(&fixture.path).unwrap();
        for product in [
            ProductSource {
                product_auth_version: 2,
                ..PRODUCT
            },
            ProductSource {
                product_key_version: 1,
                ..PRODUCT
            },
            ProductSource {
                expires_at: 0.0,
                ..PRODUCT
            },
        ] {
            assert!(matches!(
                stopper.stop_agent(StopAgent {
                    product,
                    ..fixture.stop()
                }),
                Err(StoreError::UnverifiedProduct)
            ));
        }
        let product = ProductSource {
            product_id: "other-product",
            ..PRODUCT
        };
        assert!(matches!(
            stopper.stop_agent(StopAgent {
                product,
                ..fixture.stop()
            }),
            Err(StoreError::Forbidden)
        ));
        assert!(matches!(
            stopper.stop_agent(StopAgent {
                agent_id: "absent",
                ..fixture.stop()
            }),
            Err(StoreError::AgentNotFound)
        ));
        assert!(matches!(
            fixture
                .store
                .lease_status(&fixture.session, AGENT, &lease)
                .unwrap(),
            LeaseStatus::Held { .. }
        ));
        assert!(read_closure(&fixture.observer(), start.journal_seq).is_empty());

        let StopOutcome::Accepted {
            version,
            wake: false,
            ..
        } = stopper.stop_agent(fixture.stop()).unwrap()
        else {
            panic!("stop between steps should close the Run without waking")
        };
        assert_eq!(version.journal_seq, start.journal_seq + 1);
        assert_eq!(
            read_closure(&fixture.observer(), start.journal_seq)[0].0,
            "run.ended"
        );
    });
}


#[test]
fn idle_stop_preserves_the_claim_for_pending_work() {
    current(|| async {
        let mut fixture = Fixture::new().await;
        fixture.send("pending-input").await;
        let lease = fixture.claim();
        let mut stopper = SqliteStore::open(&fixture.path).unwrap();
        assert_eq!(
            stopper.stop_agent(fixture.stop()).unwrap(),
            StopOutcome::Idle
        );
        let opened = fixture
            .store
            .open_run(&fixture.session, AGENT, RUN, &lease)
            .unwrap()
            .unwrap();
        assert_eq!(opened.run_id, RUN);
    });
}


#[test]
fn a_projection_failure_rolls_back_the_new_credential_and_all_stop_facts() {
    current(|| async {
        let mut fixture = Fixture::new().await;
        let (lease, start) = fixture.start().await;
        let model = model(&[("in-flight", "sent-tool")]);
        let model_version = version(fixture.commit(&lease, start, &model).unwrap());
        let last = version(
            fixture
                .commit(&lease, model_version, &[dispatch("in-flight")])
                .unwrap(),
        );
        let observer = fixture.observer();
        observer
            .execute_batch(
                "CREATE TRIGGER fail_stop_projection BEFORE UPDATE OF payload ON view_timeline
              WHEN NEW.kind = 'run' AND json_extract(NEW.payload, '$.outcome') = 'interrupted'
              BEGIN SELECT RAISE(ABORT, 'fixture stop projection failure'); END;",
            )
            .unwrap();
        let mut stopper = SqliteStore::open(&fixture.path).unwrap();
        assert!(matches!(
            stopper.stop_agent(fixture.stop()),
            Err(StoreError::Backend(_))
        ));
        assert!(read_closure(&observer, last.journal_seq).is_empty());
        let partial_context: i64 = observer
            .query_row(
                "SELECT count(*) FROM view_context WHERE seq > ?1",
                [i64::try_from(last.journal_seq).unwrap()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(partial_context, 0);
        version(
            fixture
                .commit(&lease, last, &[result("in-flight")])
                .unwrap(),
        );
        observer
            .execute_batch("DROP TRIGGER fail_stop_projection;")
            .unwrap();
        assert!(matches!(
            stopper.stop_agent(fixture.stop()).unwrap(),
            StopOutcome::Accepted { wake: false, .. }
        ));
    });
}
