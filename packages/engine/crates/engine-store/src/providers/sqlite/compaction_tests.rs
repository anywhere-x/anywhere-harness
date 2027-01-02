use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use serde_json::{Map, json};
use tempfile::TempDir;

use super::*;
use super::super::run::read_agent_state;
use crate::store::{
    ArchiveSession, ArchiveStore, ArchiveTarget, CompactionArchive, CompactionHookNote,
    CompactionOutcome, CompactionTrigger, ContextCoordinate,
    CreationBackground, MessageAdmission, NewSession, PendingCompactionConfig, PreparedUserMessage,
    ProductSource, RunCommit, RunCommitOutcome, RunCommitRow, RunRowKind, SessionAdmission, StopAgent,
    admission::{CreateSession, PendingMessage},
    observe::{ObserveStore, ObserveTarget, Timeline, TimelineSelection},
};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "product",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "agent";
const RUN: &str = "run";

struct Fixture {
    _directory: TempDir,
    store: SqliteStore,
    session: String,
    token: LeaseToken,
    version: RunVersion,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let mut store = SqliteStore::open(&directory.path().join("isolated.sqlite")).unwrap();
        store
            .connection_mut()
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('product', 'test product', 'fixture-key', '2026-11-01')",
                [],
            )
            .unwrap();
        let background = CreationBackground::new(vec![
            json!({"role":"user","content":"earlier"}),
            json!({"role":"user","content":"same journal row but later"}),
        ])
        .unwrap();
        let created = store
            .create_session_current_prepared(
                CreateSession::current(
                    NewSession {
                        product: PRODUCT,
                        request_id: "create",
                        main_agent_id: AGENT,
                        metadata: None,
                    },
                    background,
                )
                .unwrap(),
            )
            .unwrap();
        let SessionAdmission::Created(session) = created else {
            panic!("expected isolated session")
        };
        submit(&mut store, &session, "initial", "initial question");
        let token = store
            .acquire_lease(&session, AGENT, "node-1")
            .unwrap()
            .unwrap()
            .token;
        let opened = store
            .open_run(&session, AGENT, RUN, &token)
            .unwrap()
            .unwrap();
        Self {
            _directory: directory,
            store,
            session,
            token,
            version: opened.snapshot.version,
        }
    }

    fn scope(&self, step: u64) -> OwnedScope {
        OwnedScope::try_from(CompactionScope {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &self.token,
            expected: self.version,
            step,
        })
        .unwrap()
    }

    fn state(&self) -> CompactionState {
        let tx = self
            .store
            .connection()
            .unwrap()
            .unchecked_transaction()
            .unwrap();
        let target = Target {
            session_id: &self.session,
            agent_id: AGENT,
        };
        let agent = read_agent_state(&tx, target, PRODUCT.product_id).unwrap();
        read_compaction_state(&tx, target, &agent).unwrap()
    }

    fn durable_context(&self) -> Vec<(ContextCoordinate, String, Option<Value>, u64)> {
        let db = self.store.connection().unwrap();
        let mut query = db
            .prepare(
                "SELECT seq, idx, state, message, last_seq FROM view_context
                                    WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq, idx",
            )
            .unwrap();
        query
            .query_map(params![self.session, AGENT], |row| {
                Ok((
                    ContextCoordinate {
                        seq: unsigned(row, 0)?,
                        idx: unsigned(row, 1)?,
                    },
                    row.get(2)?,
                    row.get::<_, Option<String>>(3)?
                        .map(|body| serde_json::from_str(&body).unwrap()),
                    unsigned(row, 4)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    }

    fn journal(&self) -> Vec<(u64, String, Value)> {
        let db = self.store.connection().unwrap();
        let mut query = db
            .prepare(
                "SELECT seq, type, content FROM journal WHERE session_id = ?1 AND agent_id = ?2
                                    ORDER BY seq",
            )
            .unwrap();
        query
            .query_map(params![self.session, AGENT], |row| {
                Ok((
                    unsigned(row, 0)?,
                    row.get(1)?,
                    serde_json::from_str(&row.get::<_, String>(2)?).unwrap(),
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    }

    fn compaction(
        &self,
        step: u64,
        trigger: CompactionTrigger,
        intent_through: Option<u64>,
    ) -> (OwnedScope, Registration) {
        let scope = self.scope(step);
        let operation = CompactionOperation {
            operation_id: self.state().operation_id(RUN, step).unwrap(),
            trigger,
            intent_through,
            hook_notes: vec![CompactionHookNote {
                id: "keep".into(),
                text: "Keep progress".into(),
            }],
            hook_applied: Vec::new(),
        };
        let registration = Registration::prepare(&scope, &operation).unwrap();
        (scope, registration)
    }

    fn commit_step(&mut self, rows: &[RunCommitRow]) -> Result<RunCommitOutcome, StoreError> {
        let receipt = self.store.commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &self.token,
            expected: self.version,
            rows,
        })?;
        if let RunCommitOutcome::Committed { version, .. } = receipt {
            self.version = version;
        }
        Ok(receipt)
    }
}

fn input<'a>(
    session: &'a str,
    request_id: &'a str,
    body: &'a str,
    config: &'a Map<String, Value>,
) -> PreparedUserMessage<'a> {
    PreparedUserMessage {
        product: PRODUCT,
        session_id: session,
        agent_id: AGENT,
        request_id,
        body,
        title: None,
        config,
        metadata: None,
    }
}

/// A complete next-generation declaration: the policy names the one catalogue
/// entry, so the Store can resolve the Runtime view when the input is read.
fn declaration() -> Map<String, Value> {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
            "context_window_tokens": 64000,
        }],
        "agent": {
            "name": "assistant", "label": "Fixture", "system_prompt": "Answer briefly.",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

/// One product input through the body of the current entry
/// (`POST /sessions/inputs/submit`): the transaction the provider runs on its
/// blocking connection, carrying a complete declaration. Every call in this
/// file uses a request number no earlier input took.
fn submit(store: &mut SqliteStore, session: &str, request_id: &str, body: &str) {
    let (agent_id, scheduled) = store
        .submit_pending(
            PendingMessage::try_from(PreparedUserMessage {
                // The public entry addresses the session: the main agent is
                // located inside the write transaction.
                agent_id: "",
                config: &declaration(),
                ..input(session, request_id, body, &Map::new())
            })
            .unwrap(),
        )
        .unwrap();
    assert_eq!(agent_id, AGENT, "the main agent is located inside the write");
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the input {request_id:?} is a new delivery, got {:?}",
        scheduled.admission
    );
}

fn completed(cut: ContextCoordinate, summary: &str) -> CompactionResult {
    CompactionResult::Completed {
        name: "Fixture compaction".into(),
        description: None,
        cut,
        summary: summary.into(),
        archive: CompactionArchive {
            device_id: "fixture-device".into(),
            path: "/isolated/.anywhere/compaction/content.md".into(),
        },
        message: json!({"role":"system-reminder","kind":"context_compacted","title":"上下文已压缩",
            "content":"Retained facts remain current. /isolated/.anywhere/compaction/content.md", "timestamp":0.0,"metadata":{}}),
        model: Some("summary-model".into()),
        usage: Some(json!({"prompt_tokens":12,"completion_tokens":3})),
    }
}

fn guard() -> RunWriteGuard {
    RunWriteGuard::unrestricted()
}

#[test]
fn reads_only_the_committed_manual_input_of_the_current_run_and_lease() {
    let mut test = Fixture::new();
    let rows = [
        step_fact(RunRowKind::StepStarted, "open", json!({})),
        step_fact(
            RunRowKind::ModelCall,
            "call",
            json!({"outcome":"completed","attempts":1,"retries":[],
            "message":{"role":"assistant","tool_calls":[],"content":"answer"}}),
        ),
    ];
    test.commit_step(&rows).unwrap();
    let config = Map::new();
    let pending = crate::store::admission::PendingMessage::compaction(
        input(&test.session, "manual", "", &config),
        PendingCompactionConfig::Inherited,
        None,
    )
    .unwrap();
    test.store.submit_pending(pending).unwrap();
    let intake = test
        .store
        .intake_compaction_prepared(&test.scope(1), &guard())
        .unwrap();
    test.version = intake.version;
    let intent = intake.intent_through.unwrap();

    let db = test.store.connection_mut();
    db.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
        _ => Authorization::Allow,
    })).unwrap();
    let expected = CompactionInput::Explicit { request_id: "manual".into(), instruction: None };
    assert_eq!(
        test.store
            .read_compaction_input_prepared(&test.scope(1), intent)
            .unwrap(),
        expected,
    );
    assert!(matches!(
        test.store.read_compaction_input_prepared(&test.scope(1), intent - 1),
        Err(StoreError::RequestConflict)
    ));

    let mut wrong_product = test.scope(1);
    wrong_product.product_id = "another-product".into();
    assert!(matches!(
        test.store.read_compaction_input_prepared(&wrong_product, intent),
        Err(StoreError::Forbidden)
    ));
    let mut wrong_run = test.scope(1);
    wrong_run.run_id = "another-run".into();
    assert!(matches!(
        test.store.read_compaction_input_prepared(&wrong_run, intent),
        Err(StoreError::RequestConflict)
    ));
    let mut wrong_session = test.scope(1);
    wrong_session.session_id = "another-session".into();
    let mut wrong_agent = test.scope(1);
    wrong_agent.agent_id = "another-agent".into();
    for denied in [&wrong_session, &wrong_agent] {
        assert!(matches!(
            test.store.read_compaction_input_prepared(denied, intent),
            Err(StoreError::LeaseDenied)
        ));
    }
    test.store.connection_mut()
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>).unwrap();
    let old_scope = test.scope(1);
    assert!(
        test.store
            .release_lease(&test.session, AGENT, &test.token)
            .unwrap()
    );
    test.token = test
        .store
        .acquire_lease(&test.session, AGENT, "node-2")
        .unwrap()
        .unwrap()
        .token;
    assert!(matches!(
        test.store.read_compaction_input_prepared(&old_scope, intent),
        Err(StoreError::LeaseDenied)
    ));
    assert_eq!(
        test.store
            .read_compaction_input_prepared(&test.scope(1), intent)
            .unwrap(),
        expected,
    );
}

#[tokio::test]
async fn explicit_compaction_results_keep_the_committed_request_on_completion_failure_and_stop() {
    for outcome in ["completed", "failed", "interrupted"] {
        let mut test = Fixture::new();
        let rows = [
            step_fact(RunRowKind::StepStarted, "open", json!({})),
            step_fact(
                RunRowKind::ModelCall,
                "call",
                json!({"outcome":"completed","attempts":1,"retries":[],
                    "message":{"role":"assistant","tool_calls":[],"content":"answer"}}),
            ),
        ];
        test.commit_step(&rows).unwrap();
        let config = Map::new();
        let request_id = "manual/原编号";
        let instruction = "Keep the exact\nprivate instruction.";
        let pending = crate::store::admission::PendingMessage::compaction(
            input(&test.session, request_id, "", &config),
            PendingCompactionConfig::Inherited,
            Some(instruction),
        ).unwrap();
        test.store.submit_pending(pending).unwrap();
        let intake = test.store.intake_compaction_prepared(&test.scope(1), &guard()).unwrap();
        test.version = intake.version;
        let intent = intake.intent_through.unwrap();
        let input_seq = sql_sequence(intent).unwrap();
        let original_input: String = test.store.connection().unwrap().query_row(
            "SELECT content FROM journal WHERE product_id = ?1
             AND session_id = ?2 AND agent_id = ?3 AND seq = ?4",
            params![PRODUCT.product_id, test.session, AGENT, input_seq],
            |row| row.get(0),
        ).unwrap();
        test.store.connection_mut().execute(
            "UPDATE journal SET content = '{}' WHERE product_id = ?1
             AND session_id = ?2 AND agent_id = ?3 AND seq = ?4",
            params![PRODUCT.product_id, test.session, AGENT, input_seq],
        ).unwrap();
        assert_eq!(
            test.store.read_compaction_input_prepared(&test.scope(1), intent).unwrap(),
            CompactionInput::Explicit {
                request_id: request_id.into(),
                instruction: Some(instruction.into()),
            },
        );
        let (scope, reg) = test.compaction(1, CompactionTrigger::Manual, Some(intent));
        test.store.begin_compaction_prepared(&scope, &reg, &guard()).unwrap();
        if outcome == "interrupted" {
            test.store.stop_agent(StopAgent {
                product: PRODUCT,
                session_id: &test.session,
                agent_id: AGENT,
                holder: "stopping-node",
            }).unwrap();
        } else {
            let result = if outcome == "completed" {
                completed(ContextCoordinate { seq: 1, idx: 1 }, "old history")
            } else {
                CompactionResult::Failed { reason: "device unavailable".into(), model: None, usage: None }
            };
            let fact = CompactionFact::prepare(&reg.operation, Some(&result)).unwrap();
            assert_eq!(test.store.confirm_compaction_prepared(&scope, &fact).unwrap(), None);
            let receipt = test.store.commit_compaction_prepared(&scope, &reg, &fact, &guard()).unwrap();
            assert_eq!(test.store.confirm_compaction_prepared(&scope, &fact).unwrap(), Some(receipt.version));
            if outcome == "completed" {
                // Restore the deliberately damaged fixture fact before validating the archive.
                test.store.connection_mut().execute(
                    "UPDATE journal SET content = ?5 WHERE product_id = ?1
                     AND session_id = ?2 AND agent_id = ?3 AND seq = ?4",
                    params![PRODUCT.product_id, test.session, AGENT, input_seq, original_input],
                ).unwrap();
                let provider = SqliteProvider::open(
                    &test._directory.path().join("isolated.sqlite"),
                    std::num::NonZeroU16::MIN,
                ).await.unwrap();
                let target = ArchiveTarget { product: PRODUCT, session_id: &test.session };
                test.store.stop_agent(StopAgent {
                    product: PRODUCT, session_id: &test.session, agent_id: AGENT, holder: "stopping-node",
                }).unwrap();
                provider.archive_current(ArchiveSession {
                    target, retention_seconds: 120.0, close_active: false, holder: "archiving-node",
                }, "pack-compaction").await.unwrap();
                assert!(matches!(
                    test.store.confirm_compaction_prepared(&scope, &fact),
                    Err(StoreError::SessionArchived)
                ));
                provider.restore_current(target, "restore-compaction").await.unwrap();
                test.store.connection_mut().authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                    AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
                    _ => Authorization::Allow,
                })).unwrap();
                assert_eq!(
                    test.store.confirm_compaction_prepared(&scope, &fact).unwrap(),
                    Some(receipt.version),
                );
                test.store.connection_mut()
                    .authorizer(None::<fn(AuthContext<'_>) -> Authorization>).unwrap();
            }
        }
        let journal = test.journal();
        let (_, _, compacted) = journal.iter().find(|(_, kind, _)| kind == COMPACTION_KIND).unwrap();
        assert_eq!(compacted["outcome"], outcome);
        assert_eq!(compacted["request_id"], request_id);
        assert!(compacted.get("instruction").is_none());
    }
}

#[tokio::test]
async fn hook_boundary_reads_the_latest_committed_compaction_and_input_positions() {
    use crate::store::{BoundaryIntake, RunIntakeStore};
    use std::num::NonZeroU16;

    let mut fixture = Fixture::new();
    let (scope, registration) = fixture.compaction(0, CompactionTrigger::Predictive, None);
    let provider = SqliteProvider::open(
        &fixture._directory.path().join("isolated.sqlite"), NonZeroU16::MIN,
    ).await.unwrap();
    let mut observation = provider.observations.store.lock().await;
    observation.connection_mut().authorizer(Some(|context: AuthContext<'_>| match context.action {
        AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
        _ => Authorization::Allow,
    })).unwrap();
    drop(observation);

    let session = &fixture.session;
    let token = &fixture.token;
    let peek = || provider.peek_step_boundary(session, AGENT, RUN, token, 0);
    assert!(!peek().await.unwrap().compacted);

    fixture.store.begin_compaction_prepared(&scope, &registration, &guard()).unwrap();
    let result = completed(ContextCoordinate { seq: 1, idx: 1 }, "old history");
    let fact = CompactionFact::prepare(&registration.operation, Some(&result)).unwrap();
    fixture.store.commit_compaction_prepared(&scope, &registration, &fact, &guard()).unwrap();
    assert!(peek().await.unwrap().compacted);

    fixture.store.submit_pending(
        PendingMessage::try_from(PreparedUserMessage {
            agent_id: "", config: &declaration(),
            ..input(session, "after", "next input", &Map::new())
        })
        .unwrap(),
    ).unwrap();
    let pending = peek().await.unwrap();
    assert!(pending.compacted);
    let intake = BoundaryIntake {
        arrivals: pending.pending.iter().map(|message| message.arrival).collect(),
        injections: Vec::new(),
        applied: Vec::new(),
        terminal: None,
    };
    provider.intake_frozen_step(session, AGENT, RUN, token, 0, intake, guard()).await.unwrap();
    assert!(!peek().await.unwrap().compacted);
}

#[test]
fn successful_compaction_replaces_an_exact_coordinate_range_and_repeated_compaction_folds_the_summary()
 {
    let mut test = Fixture::new();
    let before = test.journal();
    let original = test.durable_context();
    let (scope, reg) = test.compaction(0, CompactionTrigger::Predictive, None);
    test.store
        .begin_compaction_prepared(&scope, &reg, &guard())
        .unwrap();
    assert!(
        test.store
            .confirm_compaction_started_prepared(&scope, &reg)
            .unwrap()
    );
    assert_eq!(test.journal(), before);
    let result = completed(ContextCoordinate { seq: 1, idx: 1 }, "old history");
    let fact = CompactionFact::prepare(&reg.operation, Some(&result)).unwrap();
    let receipt = test
        .store
        .commit_compaction_prepared(&scope, &reg, &fact, &guard())
        .unwrap();
    test.version = receipt.version;
    let first = receipt.version.journal_seq;
    assert_eq!(receipt.previous, scope.expected);
    assert_eq!(receipt.state.count, 1);
    let projection = receipt.projection.unwrap();
    assert_eq!(
        projection.summary.coordinate,
        ContextCoordinate { seq: first, idx: 0 }
    );
    assert_eq!(
        projection.reminder.coordinate,
        ContextCoordinate { seq: first, idx: 1 }
    );
    assert_eq!(projection.retained, [original[1].0, original[2].0]);
    let after = test.durable_context();
    assert_eq!(after[0], (original[0].0, "folded".into(), None, first));
    assert_eq!(after[1], original[1]);
    assert_eq!(after[2], original[2]);
    assert_eq!(&test.journal()[..before.len()], &before);
    assert_eq!(
        test.journal().last().unwrap().2["cut"],
        json!({"seq":1,"idx":1})
    );

    let (second_scope, second_reg) = test.compaction(0, CompactionTrigger::Predictive, None);
    test.store
        .begin_compaction_prepared(&second_scope, &second_reg, &guard())
        .unwrap();
    let next_result = completed(original[2].0, "new history");
    let next_fact = CompactionFact::prepare(&second_reg.operation, Some(&next_result)).unwrap();
    let next = test
        .store
        .commit_compaction_prepared(&second_scope, &second_reg, &next_fact, &guard())
        .unwrap();
    let second = next.version.journal_seq;
    let durable = test.durable_context();
    assert_eq!(durable[0], after[0]);
    assert_eq!(
        durable[3],
        (
            ContextCoordinate { seq: first, idx: 0 },
            "folded".into(),
            None,
            second
        )
    );
    let tx = test
        .store
        .connection()
        .unwrap()
        .unchecked_transaction()
        .unwrap();
    let active = read_active_context(&tx, target_of(&scope), PRODUCT.product_id).unwrap();
    assert_eq!(
        active
            .iter()
            .map(|entry| entry.coordinate)
            .collect::<Vec<_>>(),
        [
            ContextCoordinate {
                seq: second,
                idx: 0
            },
            original[2].0,
            ContextCoordinate { seq: first, idx: 1 },
            ContextCoordinate {
                seq: second,
                idx: 1
            },
        ]
    );
    tx.commit().unwrap();

    // Confirmation remains read-only and identifies the original batch after
    // a later compaction has already changed the durable projection.
    test.store
        .connection()
        .unwrap()
        .pragma_update(None, "query_only", true)
        .unwrap();
    test.store.connection_mut().authorizer(Some(|ctx: AuthContext<'_>| {
        match ctx.action {
            AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        }
    })).unwrap();
    assert_eq!(
        test.store
            .confirm_compaction_prepared(&scope, &fact)
            .unwrap(),
        Some(receipt.version)
    );
    let different =
        CompactionFact::prepare(&reg.operation, Some(&completed(original[1].0, "different")))
            .unwrap();
    assert!(matches!(
        test.store.confirm_compaction_prepared(&scope, &different),
        Err(StoreError::RequestConflict)
    ));
}

#[test]
fn compaction_confirmation_uses_the_subjects_durable_predecessor() {
    let mut test = Fixture::new();
    let (mut scope, registration) = test.compaction(0, CompactionTrigger::Predictive, None);
    test.store.begin_compaction_prepared(&scope, &registration, &guard()).unwrap();
    let other_seq = i64::try_from(scope.expected.journal_seq + 1).unwrap();
    let connection = test.store.connection().unwrap();
    // Another subject uses the next session slot before this subject commits.
    assert_eq!(
        connection.execute(
            "INSERT INTO journal (session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest, product_id)
             SELECT session_id, 'another-agent', ?1, type, occurred_at, format_version, content, content_digest, product_id
             FROM journal WHERE session_id=?2 AND agent_id=?3 AND seq=1",
            params![other_seq, test.session, AGENT],
        ).unwrap(),
        1,
    );
    assert_eq!(
        connection.execute(
            "UPDATE view_agent SET journal_head=?1 WHERE product_id=?2 AND session_id=?3 AND agent_id=?4",
            params![other_seq, PRODUCT.product_id, test.session, AGENT],
        ).unwrap(),
        1,
    );
    let result = completed(ContextCoordinate { seq: 1, idx: 1 }, "summary");
    let fact = CompactionFact::prepare(&registration.operation, Some(&result)).unwrap();
    let receipt = test.store.commit_compaction_prepared(&scope, &registration, &fact, &guard()).unwrap();
    assert_eq!(receipt.version.journal_seq, scope.expected.journal_seq + 2);
    assert_eq!(test.store.confirm_compaction_prepared(&scope, &fact).unwrap(), Some(receipt.version));
    scope.expected.journal_seq = receipt.version.journal_seq - 1;
    assert!(matches!(test.store.confirm_compaction_prepared(&scope, &fact), Err(StoreError::RequestConflict)));
}

// @proves V-14
#[tokio::test]
async fn ordered_views_use_sequence_then_intra_row_index() {
    let mut test = Fixture::new();
    let mut reply_seqs = [0; 2];
    for (sequence, answer) in reply_seqs.iter_mut().zip(["first", "second"]) {
        test.commit_step(&[
            step_fact(RunRowKind::StepStarted, &format!("{answer}-start"), json!({})),
            step_fact(
                RunRowKind::ModelCall,
                &format!("{answer}-call"),
                json!({"outcome":"completed", "attempts":1, "retries":[], "message":{
                    "role":"assistant", "tool_calls":[], "content":answer, "reasoning":format!("{answer} thought"),
                }}),
            ),
            step_fact(RunRowKind::StepEnded, &format!("{answer}-end"), json!({"outcome":"completed"})),
        ]).unwrap();
        *sequence = test.version.journal_seq - 1;
    }
    let input_seq = test
        .journal()
        .into_iter()
        .find(|row| row.1 == "input.received")
        .unwrap()
        .0;
    // Give SQLite an access path that returns reversed ties when idx is omitted.
    test.store
        .connection_mut()
        .execute_batch(
            "DROP INDEX view_context_active;
             CREATE INDEX view_context_active ON view_context (session_id, agent_id, seq, idx DESC)
               WHERE state = 'active';
             DROP INDEX view_timeline_run_items;
             CREATE INDEX view_timeline_run_items ON view_timeline (session_id, agent_id, seq, idx DESC,
               run_id, entry_key, last_seq, rev, step, kind, payload) WHERE kind <> 'run';",
        )
        .unwrap();
    let expected_context = [
        (1, 0, "earlier"),
        (1, 1, "same journal row but later"),
        (input_seq, 0, "initial question"),
        (reply_seqs[0], 0, "first"),
        (reply_seqs[1], 0, "second"),
    ];
    let tx = test
        .store
        .connection()
        .unwrap()
        .unchecked_transaction()
        .unwrap();
    let active = read_active_context(&tx, target_of(&test.scope(2)), PRODUCT.product_id).unwrap();
    assert_eq!(
        active
            .iter()
            .map(|entry| (
                entry.coordinate.seq,
                entry.coordinate.idx,
                entry.message["content"].as_str().unwrap(),
            ))
            .collect::<Vec<_>>(),
        expected_context
    );
    tx.commit().unwrap();

    let provider = SqliteProvider::open(
        &test._directory.path().join("isolated.sqlite"),
        std::num::NonZeroU16::MIN,
    )
    .await
    .unwrap();
    let target = ObserveTarget {
        session_id: &test.session,
        agent_id: AGENT,
    };
    let context = provider.context(PRODUCT, target).await.unwrap();
    assert_eq!(
        context.entries.iter().map(|entry| entry.message["content"].as_str().unwrap()).collect::<Vec<_>>(),
        expected_context.map(|(_, _, text)| text)
    );
    let Timeline::Run { items, .. } = provider
        .timeline(PRODUCT, target, TimelineSelection::Run { run_id: RUN })
        .await
        .unwrap()
    else {
        panic!("expected the expanded run")
    };
    let input = i64::try_from(input_seq).unwrap();
    let [first, second] = reply_seqs.map(|seq| i64::try_from(seq).unwrap());
    assert_eq!(
        items.iter().map(|entry| (entry.coordinate.seq, entry.coordinate.idx, entry.kind.name())).collect::<Vec<_>>(),
        [
            (input, 0, "input.received"),
            (first, 0, "model.call.reasoning"),
            (first, 1, "model.call.content"),
            (second, 0, "model.call.reasoning"),
            (second, 1, "model.call.content"),
        ]
    );
}

#[test]
fn failed_transaction_rolls_back_journal_projection_meter_and_lease_registration() {
    let mut test = Fixture::new();
    let (scope, reg) = test.compaction(0, CompactionTrigger::Predictive, None);
    let fact = CompactionFact::prepare(
        &reg.operation,
        Some(&completed(ContextCoordinate { seq: 1, idx: 1 }, "summary")),
    )
    .unwrap();
    let cancelled = RunWriteGuard::new(|| Err(StoreError::WriteCancelled));
    assert!(matches!(
        test.store
            .begin_compaction_prepared(&scope, &reg, &cancelled),
        Err(StoreError::WriteCancelled)
    ));
    assert!(
        !test
            .store
            .confirm_compaction_started_prepared(&scope, &reg)
            .unwrap()
    );
    test.store
        .begin_compaction_prepared(&scope, &reg, &guard())
        .unwrap();
    test.store
        .connection_mut()
        .execute("UPDATE view_agent SET context_used = 900", [])
        .unwrap();
    let before = test.journal();
    let context = test.durable_context();
    test.store
        .connection_mut()
        .execute_batch(
            "CREATE TEMP TRIGGER fail_last_compaction_write BEFORE UPDATE OF compaction ON lease
         WHEN NEW.compaction IS NULL AND OLD.compaction IS NOT NULL BEGIN
           SELECT RAISE(ABORT, 'isolated fixture rejects final write');
         END;",
        )
        .unwrap();
    assert!(
        test.store
            .commit_compaction_prepared(&scope, &reg, &fact, &guard())
            .is_err()
    );
    assert_eq!(test.journal(), before);
    assert_eq!(test.durable_context(), context);
    assert_eq!(test.state().context_used, Some(900));
    assert!(
        test.store
            .confirm_compaction_started_prepared(&scope, &reg)
            .unwrap()
    );
    assert_eq!(
        test.store
            .confirm_compaction_prepared(&scope, &fact)
            .unwrap(),
        None
    );
}

fn step_fact(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.into(),
        content: content.as_object().unwrap().clone(),
    }
}

#[test]
fn first_overflow_and_takeover_preserve_the_same_run_until_the_reactive_outcome() {
    let mut test = Fixture::new();
    let rows = [
        step_fact(RunRowKind::StepStarted, "open", json!({})),
        step_fact(
            RunRowKind::ModelCall,
            "call",
            json!({"outcome":"failed","failure_kind":"context_overflow","attempts":1,"retries":[]}),
        ),
        step_fact(
            RunRowKind::StepEnded,
            "step-failed",
            json!({"outcome":"failed","reason":"too much input"}),
        ),
    ];
    assert!(matches!(
        test.commit_step(&rows[..1]),
        Err(StoreError::RequestConflict)
    ));
    assert!(matches!(
        test.commit_step(&rows[1..]),
        Err(StoreError::RequestConflict)
    ));
    test.commit_step(&rows).unwrap();
    assert_eq!(
        test.state().reactive,
        ReactiveCompaction::Pending { step: 1 }
    );
    let (scope, reg) = test.compaction(1, CompactionTrigger::Reactive, None);
    test.store
        .begin_compaction_prepared(&scope, &reg, &guard())
        .unwrap();
    assert!(
        test.store
            .release_lease(&test.session, AGENT, &test.token)
            .unwrap()
    );
    assert!(
        !test
            .store
            .release_lease(&test.session, AGENT, &test.token)
            .unwrap()
    );
    {
        let tx = test
            .store
            .connection()
            .unwrap()
            .unchecked_transaction()
            .unwrap();
        let persisted = read_registration(&tx, target_of(&scope), PRODUCT.product_id, scope.expected.journal_seq)
            .unwrap()
            .unwrap();
        assert!(persisted.matches(&reg));
        tx.commit().unwrap();
    }
    test.token = test
        .store
        .acquire_lease(&test.session, AGENT, "node-2")
        .unwrap()
        .unwrap()
        .token;
    let (other, mut takeover) = test.compaction(1, CompactionTrigger::Reactive, None);
    assert_eq!(takeover.operation.operation_id, reg.operation.operation_id);
    takeover.operation.hook_notes[0].text = "rebuilt by successor".into();
    test.store
        .begin_compaction_prepared(&other, &takeover, &guard())
        .unwrap();
    let failure = CompactionResult::Failed {
        reason: "device unavailable".into(),
        model: None,
        usage: None,
    };
    let stale = CompactionFact::prepare(&reg.operation, Some(&failure)).unwrap();
    assert!(matches!(
        test.store
            .commit_compaction_prepared(&scope, &reg, &stale, &guard()),
        Err(StoreError::LeaseDenied)
    ));
    let fact = CompactionFact::prepare(&takeover.operation, Some(&failure)).unwrap();
    let context = test.durable_context();
    let outcome = test
        .store
        .commit_compaction_prepared(&other, &takeover, &fact, &guard())
        .unwrap();
    assert_eq!(
        outcome.state.reactive,
        ReactiveCompaction::Finished {
            step: 1,
            outcome: CompactionOutcome::Failed
        }
    );
    assert!(outcome.projection.is_none());
    assert_eq!(test.durable_context(), context);
    let recorded = test.journal();
    assert_eq!(
        &recorded[recorded.len() - 4..]
            .iter()
            .map(|row| row.1.as_str())
            .collect::<Vec<_>>(),
        &[
            "step.started",
            "model.call",
            "step.ended",
            "context.compaction"
        ]
    );
}


#[test]
fn archive_directory_bounds_distinct_devices_and_matches_incremental_projection() {
    let test = Fixture::new();
    let conn = test.store.connection().unwrap();
    let mut incremental = CompactionArchiveDirectory::default();
    let limit = 7;
    let mut stored = CompactionArchiveDirectory::default();
    for seq in 100..130u64 {
        let device = if seq % 5 == 0 { seq - 1 } else { seq };
        let entry = crate::store::compaction::CompactionArchiveEntry {
            archive_name: format!("Topic {seq}"),
            archive_uri: format!("file://Device{device}/data/.anywhere/compaction/{seq}.md"),
            occurred_at: seq as f64,
        };
        stored.record(seq, entry.clone()).unwrap();
        incremental.append(seq, entry, limit);
    }
    // A v7 directory read is independent of the timeline. The agent view
    // carries the maximum window even though this request asks for only seven.
    conn.execute("UPDATE view_agent SET compaction_archives = ? WHERE product_id = ? AND session_id = ? AND agent_id = ?",
        params![stored.encode().unwrap(), PRODUCT.product_id, test.session, AGENT]).unwrap();
    let directory = compaction_archives(conn, PRODUCT.product_id, &test.session, AGENT, limit).unwrap();
    assert_eq!(directory, incremental);
    assert_eq!(directory.omitted, 23);
    assert_eq!(directory.directories.len(), 16);
    assert!(directory.more_directories);
    assert!(!directory.baseline_matches());
    conn.execute("UPDATE view_agent SET context_archive_seq = 129 WHERE session_id = ?1 AND agent_id = ?2",
        params![test.session, AGENT]).unwrap();
    assert!(compaction_archives(conn, PRODUCT.product_id, &test.session, AGENT, limit).unwrap().baseline_matches());
    assert_eq!(compaction_archives(conn, PRODUCT.product_id, &test.session, AGENT, 50).unwrap().entries, stored.entries);
}

// @proves CP-09 R-01 L-05 S-05
#[test]
fn a_stopped_takeover_commits_the_handed_over_operation_as_interrupted() {
    // CP-09, shared three-provider contract. A Run that ends while it holds a
    // registered compaction hands the operation to its successor: the release
    // expires the claim and leaves the registration on the lease row. The
    // successor consumes it on the Stop path, which commits the interrupted
    // outcome of the registered operation and clears the registration.
    let mut test = Fixture::new();
    let (scope, reg) = test.compaction(0, CompactionTrigger::Predictive, None);
    test.store
        .begin_compaction_prepared(&scope, &reg, &guard())
        .unwrap();
    assert!(
        test.store
            .release_lease(&test.session, AGENT, &test.token)
            .unwrap()
    );
    let registration = |db: &rusqlite::Connection| -> Option<String> {
        db.query_row(
            "SELECT compaction FROM lease WHERE session_id = ?1 AND agent_id = ?2",
            params![test.session, AGENT],
            |row| row.get(0),
        )
        .unwrap()
    };
    let persisted = registration(test.store.connection().unwrap()).unwrap();
    assert!(reg.encode().unwrap().starts_with('{') && persisted.contains(&reg.operation.operation_id));

    test.store
        .stop_agent(StopAgent {
            product: PRODUCT,
            session_id: &test.session,
            agent_id: AGENT,
            holder: "takeover-stopper",
        })
        .unwrap();
    // The Stop consumed the handover itself: the interrupted outcome of the
    // handed-over operation is committed, and no lease row carries the
    // registration any more.
    let recorded = test.journal();
    let outcomes: Vec<&Value> = recorded
        .iter()
        .filter(|(_, kind, _)| kind == "context.compaction")
        .map(|(_, _, content)| content)
        .collect();
    assert_eq!(outcomes.len(), 1, "exactly one compaction outcome: {outcomes:?}");
    assert_eq!(outcomes[0]["outcome"], "interrupted");
    assert_eq!(outcomes[0]["operation_id"], reg.operation.operation_id);
    let db = test.store.connection().unwrap();
    let registered: i64 = db
        .query_row(
            "SELECT count(*) FROM lease WHERE session_id = ?1 AND agent_id = ?2 AND compaction IS NOT NULL",
            params![test.session, AGENT],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(registered, 0, "no lease row still carries the registration");
}
