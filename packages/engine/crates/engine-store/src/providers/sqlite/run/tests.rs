use std::{
    num::NonZeroU16,
    sync::{Arc, Mutex},
    time::Duration,
};

use rusqlite::{
    Connection, TransactionBehavior,
    trace::{TraceEvent, TraceEventCodes},
};
use serde_json::{Map, Value, json};

use crate::store::{
    BlockRun, BlockingStore, ClaimedRun, LeaseToken, MessageAdmission, NewSession, OpenedRun, PendingCompactionConfig,
    PreparedUserMessage, ProductSource,
    RunClaimStore, RunCommit, RunCommitRow, RunIntakeStore, RunRowKind, RunVersion, RunWriteGuard,
    CreateSessionWithBackground, ScheduledAdmissionStore, SessionAdmission, StepIntake, StopAgent,
    StopOutcome, StoreError,
    WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore,
    admission::{CreateSession, CreationBackground, PendingMessage},
};

use super::{SqliteProvider, SqliteStore, Target};

const AGENT: &str = "m";
const RUN: &str = "current-run";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "intake-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

struct Fixture {
    directory: tempfile::TempDir,
    worker: SqliteStore,
    session: String,
    lease: LeaseToken,
    run: OpenedRun,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        let mut worker = SqliteStore::open(&path).unwrap();
        worker
            .connection()
            .unwrap()
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES (?1, ?1, 'fixture', '2026-01-01T00:00:00Z')",
                [PRODUCT.product_id],
            )
            .unwrap();
        // The session is created the way `POST /sessions/create` does: the body
        // of the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = worker
            .create_session_current_prepared(CreateSession::current(
                NewSession {
                    product: PRODUCT,
                    request_id: "make-session",
                    main_agent_id: AGENT,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .unwrap())
            .unwrap()
        else {
            panic!("fixture session must be new")
        };
        Self::send(&mut worker, &session, "first");
        let lease = worker
            .acquire_lease(&session, AGENT, "worker")
            .unwrap()
            .unwrap()
            .token;
        let run = worker
            .open_run(&session, AGENT, RUN, &lease)
            .unwrap()
            .unwrap();
        Self {
            directory,
            worker,
            session,
            lease,
            run,
        }
    }

    fn inspector(&self) -> Connection {
        Connection::open(self.directory.path().join("engine.db")).unwrap()
    }

    fn peer(&self) -> SqliteStore {
        SqliteStore::open(&self.directory.path().join("engine.db")).unwrap()
    }

    /// The source key of the one queued product input carrying `request_id`.
    /// A product input's key is the engine's own random identity in the
    /// product-input namespace; the request number is how the product names
    /// it, so that is what the fixture locates a row by.
    fn queued_key(inspector: &Connection, request_id: &str) -> String {
        let key: String = inspector
            .query_row(
                "SELECT source_key FROM inbox WHERE request_id = ?1",
                [request_id],
                |row| row.get(0),
            )
            .unwrap_or_else(|error| panic!("exactly one queued input carries {request_id:?}: {error}"));
        assert_eq!(key.strip_prefix("product-input:").map(str::len), Some(32), "{key}");
        key
    }

    fn intake_after_probe(
        &mut self,
        after_probe: impl FnOnce(bool),
    ) -> Result<StepIntake, StoreError> {
        self.worker.intake_step_with_probe(
            Target {
                session_id: &self.session,
                agent_id: AGENT,
            },
            RUN,
            &self.lease,
            &RunWriteGuard::unrestricted(),
            after_probe,
        )
    }

    /// One product input through the body of the current entry
    /// (`POST /sessions/inputs/submit`): the transaction the provider runs on
    /// its blocking connection. It is a complete declaration, so the Store can
    /// resolve the Runtime view when the input is read.
    fn send(store: &mut SqliteStore, session_id: &str, request_id: &str) {
        let (agent_id, scheduled) = store
            .submit_pending(
                PendingMessage::try_from(PreparedUserMessage {
                    product: PRODUCT,
                    session_id,
                    // The public entry addresses the session: the main agent is
                    // located inside the write transaction.
                    agent_id: "",
                    request_id,
                    body: request_id,
                    title: None,
                    config: &resolvable_config(),
                    metadata: None,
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
}

#[test]
fn empty_step_intake_reads_once_without_obtaining_write_lock() {
    let mut f = Fixture::new();
    let statements = Arc::new(Mutex::new(Vec::new()));
    let traced = statements.clone();
    let connection = f.worker.connection_mut();
    connection.busy_timeout(Duration::ZERO).unwrap();
    connection
        .trace_v2(
            TraceEventCodes::SQLITE_TRACE_STMT,
            Some(move |event: TraceEvent<'_>| {
                if let TraceEvent::Stmt(_, sql) = event {
                    traced
                        .lock()
                        .unwrap()
                        .push(sql.split_whitespace().next().unwrap().to_owned());
                }
            }),
        )
        .unwrap();
    let mut other = f.inspector();
    let unrelated_write = other
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let receipt = f
        .worker
        .intake_step(&f.session, AGENT, RUN, &f.lease)
        .unwrap();
    assert!(receipt.messages.is_empty() && receipt.config.is_none());
    assert_eq!(receipt.previous, f.run.snapshot.version);
    assert_eq!(receipt.version, receipt.previous);
    assert_eq!(receipt.config_seq, f.run.snapshot.config_seq);
    assert_eq!(*statements.lock().unwrap(), ["SELECT"]);
    unrelated_write.rollback().unwrap();
}

#[test]
fn empty_snapshot_leaves_a_later_non_waking_input_for_the_next_boundary() {
    let mut f = Fixture::new();
    let mut peer = f.peer();
    let inspection = f.inspector();
    let session = f.session.clone();
    Fixture::send(&mut peer, &session, "notice");
    let notice = Fixture::queued_key(&inspection, "notice");
    assert_eq!(
        inspection
            .execute("UPDATE inbox SET kind = 'system_notice' WHERE source_key = ?1", [&notice])
            .unwrap(),
        1,
        "the queued notice is the row turned into another input kind"
    );
    let empty = f
        .intake_after_probe(|empty| {
            assert!(empty, "a different input kind does not qualify");
            Fixture::send(&mut peer, &session, "late");
            let late = Fixture::queued_key(&inspection, "late");
            assert_eq!(
                inspection
                    .execute("UPDATE inbox SET wake = 0 WHERE source_key = ?1", [&late])
                    .unwrap(),
                1,
                "the later input is the row made non-waking"
            );
        })
        .unwrap();
    assert_eq!(
        empty.version,
        RunVersion {
            revision: f.run.snapshot.version.revision + 1,
            journal_seq: f.run.snapshot.version.journal_seq,
        }
    );
    assert_eq!(empty.previous, empty.version);
    assert_eq!(empty.config_seq, f.run.snapshot.config_seq);
    assert!(empty.messages.is_empty() && empty.config.is_none());

    let next = f.intake_after_probe(|empty| assert!(!empty)).unwrap();
    assert_eq!(next.previous.revision, empty.version.revision + 1);
    assert_eq!(next.previous.journal_seq, empty.version.journal_seq);
    assert_eq!(next.messages.len(), 1);
    assert_eq!(next.messages[0]["content"], "late");
    // The row left in the inbox is the one the product named "notice", by its
    // own product-input key: the non-waking input was read, the other kind was not.
    let remaining: String = inspection
        .query_row("SELECT source_key FROM inbox", [], |row| row.get(0))
        .unwrap();
    assert_eq!(remaining, notice, "the other input kind is left for a later reader");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_fallback_reselects_inputs_under_the_lock() {
    let mut f = Fixture::new();
    let mut peer = f.peer();
    let withdrawer = SqliteProvider::open(&f.directory.path().join("engine.db"), NonZeroU16::MIN)
        .await
        .unwrap();
    let session = f.session.clone();
    let config = resolvable_config();
    let pending = |request_id| {
        PendingMessage::try_from(PreparedUserMessage {
            product: PRODUCT,
            session_id: &session,
            agent_id: AGENT,
            request_id,
            body: request_id,
            title: None,
            config: &config,
            metadata: None,
        })
        .unwrap()
    };
    peer.submit_pending(pending("withdrawn")).unwrap();
    let receipt = f
        .intake_after_probe(|empty| {
            assert!(!empty);
            let withdrawn = tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(
                    withdrawer.withdraw_pending_input(WithdrawPendingInput {
                        product: PRODUCT,
                        session_id: &session,
                        input_request_id: "withdrawn",
                        expected_arrival: None,
                    }),
                )
            });
            assert!(matches!(
                withdrawn,
                Ok(WithdrawPendingOutcome::Withdrawn { agent_id, .. }) if agent_id == AGENT
            ));
            peer.submit_pending(pending("replacement")).unwrap();
        })
        .unwrap();
    assert_eq!(
        receipt.previous.revision,
        f.run.snapshot.version.revision + 3
    );
    assert_eq!(
        receipt.version.journal_seq,
        f.run.snapshot.version.journal_seq + 1
    );
    assert_eq!(receipt.messages.len(), 1);
    assert_eq!(receipt.messages[0]["content"], "replacement");
}

#[test]
fn stop_and_expiry_after_probe_are_rechecked_on_the_write_path() {
    for has_input in [false, true] {
        for stop in [false, true] {
            let mut f = Fixture::new();
            let mut peer = f.peer();
            let session = f.session.clone();
            if has_input {
                Fixture::send(&mut peer, &session, "unread");
            }
            let receipt = f.intake_after_probe(|empty| {
                assert_eq!(empty, !has_input);
                if stop {
                    assert!(matches!(peer.stop_agent(StopAgent {
                        product: PRODUCT, session_id: &session, agent_id: AGENT, holder: "stopper",
                    }).unwrap(), StopOutcome::Accepted { run_id, wake, .. } if run_id == RUN && wake == has_input));
                } else {
                    peer.connection().unwrap().execute(
                        "UPDATE lease SET expires_at = 0 WHERE session_id = ?1 AND agent_id = ?2",
                        rusqlite::params![session, AGENT],
                    ).unwrap();
                }
            });
            let previous = f.run.snapshot.version;
            if has_input {
                assert!(matches!(receipt, Err(StoreError::LeaseDenied)));
                // The queued input is the unread one, by the request number the
                // product gave it; its key is that input's product-input identity.
                let unread: String = f
                    .inspector()
                    .query_row("SELECT source_key FROM inbox", [], |row| row.get(0))
                    .unwrap();
                assert_eq!(unread, Fixture::queued_key(&f.inspector(), "unread"));
            } else {
                // This read linearized before the committed stop or expiry.
                assert_eq!(receipt.unwrap().version, previous);
            }
            assert!(matches!(
                f.worker.intake_step(&session, AGENT, RUN, &f.lease),
                Err(StoreError::LeaseDenied)
            ));
            let result = f.worker.commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &session,
                agent_id: AGENT,
                run_id: RUN,
                lease: &f.lease,
                expected: previous,
                rows: &model_facts(),
            });
            assert!(matches!(result, Err(StoreError::LeaseDenied)));
        }
    }
}

#[test]
fn empty_probe_respects_producer_cancellation_run_identity_and_open_step() {
    let mut f = Fixture::new();
    let rejected = f.worker.intake_step_guarded(
        &f.session,
        AGENT,
        RUN,
        &f.lease,
        &RunWriteGuard::new(|| Err(StoreError::WriteCancelled)),
    );
    assert!(matches!(rejected, Err(StoreError::WriteCancelled)));
    assert!(matches!(
        f.worker
            .intake_step(&f.session, AGENT, "stale-run", &f.lease),
        Err(StoreError::RequestConflict)
    ));
    f.worker
        .commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &f.session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &f.lease,
            expected: f.run.snapshot.version,
            rows: &model_facts(),
        })
        .unwrap();
    let result = f.intake_after_probe(|empty| assert!(!empty));
    assert!(matches!(result, Err(StoreError::RequestConflict)));
}

fn model_facts() -> [RunCommitRow; 2] {
    [
        RunCommitRow {
            kind: RunRowKind::StepStarted,
            source_key: "model-step".into(),
            content: Map::new(),
        },
        RunCommitRow {
            kind: RunRowKind::ModelCall,
            source_key: "model-completed".into(),
            content: json!({"outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "fixture", "tool_calls": []}})
            .as_object()
            .unwrap()
            .clone(),
        },
    ]
}

/// CP-13's manual-compaction intake happens only "at the end of a settled open
/// step" (the SQLite twin of `exercise_compaction_probe` in
/// `tests/step_intake_network.rs`). A Run that has only started is at step 0
/// with no open step: the intake is a `RequestConflict`, reads nothing and
/// leaves the intent queued for the step that does settle. The answer comes
/// from the open-step pointers, not from a step inequality of the provider's own.
// @proves CP-13
#[tokio::test]
async fn manual_compaction_intake_refuses_step_zero() {
    use crate::store::{CompactionScope, CompactionStore, PendingCompactionConfig, ScheduledAdmissionStore};
    let fixture = Fixture::new();
    let provider = SqliteProvider::open(&fixture.directory.path().join("engine.db"), NonZeroU16::MIN)
        .await.unwrap();
    assert_eq!(fixture.run.snapshot.step, 0);
    let (_, scheduled) = provider
        .submit_pending_compaction(
            PreparedUserMessage {
                product: PRODUCT, session_id: &fixture.session, agent_id: "",
                request_id: "compact-later", body: "", title: None,
                config: &resolvable_config(), metadata: None,
            },
            PendingCompactionConfig::Inherited,
            Some("Later"),
        )
        .await
        .unwrap();
    assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
    let queued = |inspector: &Connection| -> i64 {
        inspector.query_row(
            "SELECT count(*) FROM inbox WHERE session_id = ?1 AND agent_id = ?2 AND compaction_intent = 1",
            [&fixture.session, AGENT], |row| row.get(0),
        ).unwrap()
    };
    assert_eq!(queued(&fixture.inspector()), 1);
    // Queuing the intent raises the directory revision; the baseline is taken
    // after it, so the refusal below is shown to move nothing.
    let before = provider.read_run_snapshot(&fixture.session, AGENT, RUN, &fixture.lease).await.unwrap();
    assert_eq!(before.version.journal_seq, fixture.run.snapshot.version.journal_seq);

    let scope = CompactionScope {
        product_id: PRODUCT.product_id, session_id: &fixture.session, agent_id: AGENT, run_id: RUN,
        lease: &fixture.lease, expected: before.version, step: 0,
    };
    assert!(matches!(
        provider.intake_compaction(scope, RunWriteGuard::unrestricted()).await,
        Err(StoreError::RequestConflict)
    ));
    // Nothing was read: the intent is still queued and the Run's position is the same.
    assert_eq!(queued(&fixture.inspector()), 1);
    let after = provider.read_run_snapshot(&fixture.session, AGENT, RUN, &fixture.lease).await.unwrap();
    assert_eq!(after.version, before.version);
    assert_eq!(after.step, 0);
}

/// The Run path's identity guard, at every entry that names a session, an
/// agent and a Run, mirrors `exercise_identity` in
/// `tests/step_intake_network.rs`: one identifier with a control character in
/// each position is refused by every entry with `InvalidIdentity`, before the
/// database is consulted. The refusal is the common guard's, so the answer is
/// the same on every provider.
#[tokio::test]
async fn run_path_entries_refuse_control_characters_in_identifiers() {
    use crate::store::{BoundaryIntake, HookNotice};
    let fixture = Fixture::new();
    let provider = SqliteProvider::open(&fixture.directory.path().join("engine.db"), NonZeroU16::MIN)
        .await.unwrap();
    let session = fixture.session.clone();
    let lease = fixture.lease.clone();
    const CONTROL: &str = "bad\u{0007}id";
    let control_notice = HookNotice { run_id: CONTROL, source_key: "veto", title: "Veto", body: "Check again" };
    let empty = || BoundaryIntake { arrivals: Default::default(), injections: Vec::new(), applied: Vec::new(), terminal: None };
    for (session_id, agent_id, run_id) in [
        (CONTROL, AGENT, RUN),
        (session.as_str(), CONTROL, RUN),
        (session.as_str(), AGENT, CONTROL),
    ] {
        let entry = format!("{session_id:?}/{agent_id:?}/{run_id:?}");
        assert!(matches!(
            provider.peek_step_boundary_with_states(session_id, agent_id, run_id, &lease, 0, None).await,
            Err(StoreError::InvalidIdentity)), "peek_step_boundary_with_states at {entry}");
        assert!(matches!(
            provider.peek_step_boundary(session_id, agent_id, run_id, &lease, 0).await,
            Err(StoreError::InvalidIdentity)), "peek_step_boundary at {entry}");
        assert!(matches!(
            provider.intake_frozen_step(session_id, agent_id, run_id, &lease, 0, empty(), RunWriteGuard::unrestricted()).await,
            Err(StoreError::InvalidIdentity)), "intake_frozen_step at {entry}");
        assert!(matches!(
            provider.hook_notice_state(session_id, agent_id, run_id, &lease).await,
            Err(StoreError::InvalidIdentity)), "hook_notice_state at {entry}");
        let notice = HookNotice { run_id, ..control_notice };
        assert!(matches!(
            provider.write_hook_notice_with_state(session_id, agent_id, &notice, &lease, &[]).await,
            Err(StoreError::InvalidIdentity)), "write_hook_notice_with_state at {entry}");
        assert!(matches!(
            provider.write_hook_notice(session_id, agent_id, &notice, &lease).await,
            Err(StoreError::InvalidIdentity)), "write_hook_notice at {entry}");
        assert!(matches!(
            provider.intake_step_for_notice(session_id, agent_id, run_id, &lease, PRODUCT.product_id, 1).await,
            Err(StoreError::InvalidIdentity)), "intake_step_for_notice at {entry}");
        assert!(matches!(
            provider.intake_step(session_id, agent_id, run_id, &lease).await,
            Err(StoreError::InvalidIdentity)), "intake_step at {entry}");
        assert!(matches!(
            provider.read_run_snapshot(session_id, agent_id, run_id, &lease).await,
            Err(StoreError::InvalidIdentity)), "read_run_snapshot at {entry}");
        assert!(matches!(
            provider.inbox_wait_status(BlockRun { session_id, agent_id, run_id, lease: &lease }).await,
            Err(StoreError::InvalidIdentity)), "inbox_wait_status at {entry}");
    }
    assert!(matches!(
        provider.write_hook_notice(&session, AGENT, &control_notice, &lease).await,
        Err(StoreError::InvalidIdentity)), "write_hook_notice with a control character in notice.run_id");
    assert!(matches!(
        provider.write_hook_notice_with_state(&session, AGENT, &control_notice, &lease, &[]).await,
        Err(StoreError::InvalidIdentity)), "write_hook_notice_with_state with a control character in notice.run_id");

    // A valid Run is untouched by the refusals above.
    let state = provider.hook_notice_state(&session, AGENT, RUN, &lease).await.unwrap();
    // The fixture's own start input is the only committed source; no refusal wrote a notice.
    assert!(state.pending.is_empty());
    assert!(!state.committed.contains("veto"));
    let boundary = provider.peek_step_boundary_with_states(&session, AGENT, RUN, &lease, 0, None).await.unwrap();
    assert!(!boundary.compacted);
    assert!(matches!(provider.inbox_wait_status(BlockRun { session_id: &session, agent_id: AGENT, run_id: RUN, lease: &lease }).await,
        Ok(crate::store::InboxWaitStatus::NoSource) | Ok(crate::store::InboxWaitStatus::Ready)));
}

// @proves V-26
#[tokio::test]
async fn hook_boundary_and_notice_reads_use_committed_views() {
    use crate::store::{BoundaryInjection, BoundaryIntake, HookNotice};
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let fixture = Fixture::new();
    let provider = SqliteProvider::open(&fixture.directory.path().join("engine.db"), NonZeroU16::MIN)
        .await.unwrap();
    for port in [&provider.observations, &provider.admissions] {
        let mut store = port.store.lock().await;
        store.connection_mut().flush_prepared_statement_cache();
        store.connection_mut().authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Read { table_name: "journal", .. }
                if context.accessor != Some("journal_record_run_source_identity") => Authorization::Deny,
            _ => Authorization::Allow,
        })).unwrap();
    }
    let session = &fixture.session;
    let lease = &fixture.lease;
    let notice = HookNotice { run_id: RUN, source_key: "veto", title: "Veto", body: "Check again" };
    assert!(provider.write_hook_notice(session, AGENT, &notice, lease).await.unwrap());
    assert!(!provider.write_hook_notice(session, AGENT, &notice, lease).await.unwrap());
    assert!(provider.hook_notice_state(session, AGENT, RUN, lease).await.unwrap().pending.contains("veto"));
    let boundary = provider.peek_step_boundary(session, AGENT, RUN, lease, 0).await.unwrap();
    assert!(!boundary.compacted);
    let [veto] = boundary.pending.as_slice() else { panic!("expected the pending veto") };
    let inspector = fixture.inspector();
    assert_eq!(inspector.execute(
        "UPDATE inbox SET received_at = 123.5 WHERE arrival = ?1",
        [veto.arrival],
    ).unwrap(), 1);
    let frozen = |arrivals| BoundaryIntake {
        arrivals,
        injections: vec![BoundaryInjection {
            source_key: "inject".into(), title: "Context".into(), body: "Review the fixture".into(),
        }],
        applied: Vec::new(),
        terminal: None,
    };
    let crate::store::BoundaryIntakeOutcome::Read(receipt) = provider.intake_frozen_step(
        session, AGENT, RUN, lease, 0,
        frozen(boundary.pending.iter().map(|input| input.arrival).collect()),
        RunWriteGuard::unrestricted(),
    ).await.unwrap() else { panic!("the boundary reads input") };
    assert_eq!(receipt.messages.len(), 2);
    for (message, coordinate) in receipt.messages.iter().zip(&receipt.message_coordinates) {
        let (occurred_at, content, projected): (f64, String, String) = inspector.query_row(
            "SELECT j.occurred_at, j.content, c.message FROM journal j
             JOIN view_context c USING (product_id, session_id, agent_id, seq)
             WHERE j.session_id = ?1 AND j.agent_id = ?2 AND j.seq = ?3 AND c.idx = ?4",
            rusqlite::params![session, AGENT, i64::try_from(coordinate.seq).unwrap(), i64::try_from(coordinate.idx).unwrap()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).unwrap();
        let content: Value = serde_json::from_str(&content).unwrap();
        if content["request_id"] == "veto" {
            assert_eq!(content["messages"][0]["timestamp"], 123.5);
            assert_ne!(occurred_at, 123.5);
        }
        assert_eq!(message["timestamp"], json!(occurred_at));
        assert_eq!(&serde_json::from_str::<Value>(&projected).unwrap(), message);
    }
    let state = provider.hook_notice_state(session, AGENT, RUN, lease).await.unwrap();
    assert!(state.pending.is_empty());
    assert!(state.committed.contains("veto") && state.committed.contains("inject"));
    assert!(provider.peek_step_boundary(session, AGENT, RUN, lease, 0)
        .await.unwrap().seen_sources.contains("inject"));
    assert!(!provider.write_hook_notice(session, AGENT, &notice, lease).await.unwrap());
    let crate::store::BoundaryIntakeOutcome::Read(replay) = provider.intake_frozen_step(
        session, AGENT, RUN, lease, 0, frozen(Default::default()), RunWriteGuard::unrestricted(),
    ).await.unwrap() else { panic!("the boundary reads input") };
    assert_eq!(replay.version, receipt.version);
    assert!(replay.messages.is_empty());
}

// @scenario model-live-retirement-recovery@63e86a1e010d4146
#[tokio::test]
async fn active_model_retirement_reads_the_committed_view_without_journal_access() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use crate::store::{RunCommitOutcome, RunObservationClosure, RunObservationStore, RunObservationTarget};

    let mut fixture = Fixture::new();
    let reader = SqliteProvider::open(&fixture.directory.path().join("engine.db"), NonZeroU16::MIN)
        .await.unwrap();
    reader.observations.store.lock().await.connection_mut().authorizer(Some(|context: AuthContext<'_>| {
        match context.action {
            AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
            _ => Authorization::Allow,
        }
    })).unwrap();
    let target = RunObservationTarget {
        product_id: PRODUCT.product_id, session_id: &fixture.session, agent_id: AGENT, run_id: RUN,
    };
    let mut version = fixture.run.snapshot.version;
    let mut commit = |rows: &[RunCommitRow]| {
        let RunCommitOutcome::Committed { version: next, .. } = fixture.worker.commit_run(RunCommit {
            product_id: target.product_id, session_id: target.session_id, agent_id: target.agent_id,
            run_id: target.run_id, lease: &fixture.lease, expected: version, rows,
        }).unwrap() else { panic!("expected a new commit") };
        version = next;
        next.revision as i64
    };
    assert_eq!(reader.run_observation_closure(target).await.unwrap(), None);

    let revision = commit(&model_facts());
    assert_eq!(reader.run_observation_closure(target).await.unwrap(),
        Some(RunObservationClosure::ModelCommitted { revision, through_step: 1 }));
    let revision = commit(&[RunCommitRow {
        kind: RunRowKind::StepEnded, source_key: "close-first".into(),
        content: json!({"outcome":"completed"}).as_object().unwrap().clone(),
    }]);
    assert_eq!(reader.run_observation_closure(target).await.unwrap(),
        Some(RunObservationClosure::ModelCommitted { revision, through_step: 1 }));

    let mut failed = model_facts();
    failed[0].source_key = "start-second".into();
    failed[1].source_key = "fail-second".into();
    failed[1].content = json!({"outcome":"failed","attempts":1,"retries":[],
        "failure_kind":"retryable","reason":"fixture failure"}).as_object().unwrap().clone();
    let revision = commit(&failed);
    assert_eq!(reader.run_observation_closure(target).await.unwrap(),
        Some(RunObservationClosure::ModelCommitted { revision, through_step: 1 }));
    assert_eq!(reader.run_observation_closure(RunObservationTarget { run_id: "other-run", ..target }).await.unwrap(), None);
    let revision = commit(&[RunCommitRow {
        kind: RunRowKind::StepEnded, source_key: "close-second".into(),
        content: json!({"outcome":"failed","reason":"fixture failure"}).as_object().unwrap().clone(),
    }]);
    assert_eq!(reader.run_observation_closure(target).await.unwrap(),
        Some(RunObservationClosure::ModelCommitted { revision, through_step: 2 }));
}

// @proves C-03 R-06 V-26
#[test]
fn text_close_projects_public_documents_without_reading_the_journal() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    use crate::store::{RunCommitOutcome, observe::docs::DocsCoverage};

    let mut f = Fixture::new();
    let close = text_close_facts();
    let connection = f.worker.connection_mut();
    connection.flush_prepared_statement_cache();
    connection.authorizer(Some(|context: AuthContext<'_>| match context.action {
        // These references authorize the INSERT's partial unique index.
        AuthAction::Read {
            table_name: "journal",
            column_name: "product_id" | "session_id" | "agent_id" | "source_key" | "imported",
        } => Authorization::Allow,
        AuthAction::Read { table_name: "journal", .. }
            if context.accessor == Some("journal_record_run_source_identity") => Authorization::Allow,
        AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
        _ => Authorization::Allow,
    })).unwrap();
    let outcome = f.worker.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &f.session,
        agent_id: AGENT,
        run_id: RUN,
        lease: &f.lease,
        expected: f.run.snapshot.version,
        rows: &close,
    }).unwrap();
    let RunCommitOutcome::Committed { previous, version, delta, .. } = outcome else {
        panic!("the text-only final batch commits");
    };
    let documents = delta.observation.expect("the closing commit carries its public documents");
    assert_eq!(documents.coverage(), DocsCoverage {
        from_rev: i64::try_from(previous.revision).unwrap(),
        to_rev: i64::try_from(version.revision).unwrap(),
    });
}

fn text_close_facts() -> Vec<RunCommitRow> {
    [
        (RunRowKind::StepStarted, "close-started", json!({})),
        (
            RunRowKind::ModelCall,
            "close-model",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "usage": {"prompt_tokens": 100, "completion_tokens": 10},
                "message": {"role": "assistant", "content": "the final answer", "tool_calls": []},
            }),
        ),
        (RunRowKind::StepEnded, "close-step-end", json!({"outcome": "completed"})),
        (
            RunRowKind::RunEnded,
            "close-run-end",
            json!({"outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"}}),
        ),
    ]
    .map(|(kind, key, content)| RunCommitRow {
        kind,
        source_key: key.into(),
        content: content.as_object().unwrap().clone(),
    })
    .to_vec()
}

// ---------------------------------------------------------------------------
// P0 intake reject: a next-generation input whose configuration cannot be
// resolved is refused at intake, in the transaction that removes it.
// ---------------------------------------------------------------------------

/// A synchronous store over a provider's database, for the paths the provider
/// does not expose (intake probes, direct SQL reads).
struct PendingFixture {
    directory: tempfile::TempDir,
    provider: SqliteProvider,
    session: String,
}

const PENDING_PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "intake-reject-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

/// One catalogue entry that satisfies `catalog_config::resolve`.
fn catalogue_model(id: &str) -> Value {
    json!({
        "id": id, "name": "fixture-model", "provider": "openai-responses",
        "base_url": "https://model.example.com/v1",
        "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": "opaque"}},
        "context_window_tokens": 64000, "max_tokens": 4096, "input_types": ["text/plain"],
    })
}

fn agent_declaration(policy: Value) -> Value {
    json!({
        "name": "assistant", "label": "Fixture", "system_prompt": "Answer briefly.",
        "model_policy": policy, "tools": ["Read"],
    })
}

/// Resolvable: the policy names the one catalogue entry.
pub(super) fn resolvable_config() -> Map<String, Value> {
    json!({
        "models": [catalogue_model("deep")],
        "agent": agent_declaration(json!({"model_id": "deep"})),
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

/// Unresolvable: two catalogue entries and no policy selects between them.
fn unresolvable_config() -> Map<String, Value> {
    json!({
        "models": [catalogue_model("deep"), catalogue_model("fast")],
        "agent": agent_declaration(Value::Null),
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

impl PendingFixture {
    async fn open() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        let provider = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        Connection::open(&path)
            .unwrap()
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES (?1, 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
                [PENDING_PRODUCT.product_id],
            )
            .unwrap();
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = provider
            .create_session_current(
                NewSession {
                    product: PENDING_PRODUCT,
                    request_id: "make-session",
                    main_agent_id: AGENT,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fixture session must be new")
        };
        Self {
            directory,
            provider,
            session,
        }
    }

    fn inspector(&self) -> Connection {
        Connection::open(self.directory.path().join("engine.db")).unwrap()
    }

    /// Submit a next-generation (`input_format = 2`) product input.
    async fn submit(&self, request_id: &str, body: &str, config: &Map<String, Value>) {
        self.provider
            .submit_pending_message(PreparedUserMessage {
                product: PENDING_PRODUCT,
                session_id: &self.session,
                agent_id: AGENT,
                request_id,
                body,
                title: None,
                config,
                metadata: None,
            })
            .await
            .unwrap();
    }

    async fn claim(&self, run_id: &str) -> Result<ClaimedRun, StoreError> {
        self.provider
            .claim_and_open_run_guarded(PENDING_PRODUCT.product_id, &self.session, AGENT, run_id, "worker", RunWriteGuard::unrestricted())
            .await
    }

    /// The journal facts of one type, oldest first, with their identity columns.
    fn facts(&self, kind: &str) -> Vec<(i64, Option<String>, Option<i64>, Option<String>, Value)> {
        self.inspector()
            .prepare_cached(
                "SELECT seq, run_id, step, source_key, content FROM journal
                 WHERE session_id = ?1 AND agent_id = ?2 AND type = ?3 ORDER BY seq",
            )
            .unwrap()
            .query_map([&self.session, AGENT, kind], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    serde_json::from_str(&row.get::<_, String>(4)?).unwrap(),
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// `(status, run_id, config, rev, inbox_rev, folded_through)`.
    fn agent(&self) -> (String, Option<String>, Option<String>, i64, i64, i64) {
        self.inspector()
            .query_row(
                "SELECT status, run_id, config, rev, inbox_rev, folded_through FROM view_agent
                 WHERE session_id = ?1 AND agent_id = ?2",
                [&self.session, AGENT],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
            )
            .unwrap()
    }

    fn lease_held(&self) -> bool {
        self.inspector()
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM lease WHERE session_id = ?1 AND agent_id = ?2)",
                [&self.session, AGENT],
                |row| row.get(0),
            )
            .unwrap()
    }
}

#[tokio::test]
async fn compaction_applies_full_configuration_and_later_recursive_patch() {
    let fixture = PendingFixture::open().await;
    let config = resolvable_config();
    let request = PreparedUserMessage {
        product: PENDING_PRODUCT,
        session_id: &fixture.session,
        agent_id: AGENT,
        request_id: "typed-compact",
        body: "",
        title: None,
        config: &config,
        metadata: None,
    };
    fixture.provider
        .submit_pending_compaction(request, PendingCompactionConfig::Config, None)
        .await
        .unwrap();
    let ClaimedRun::Opened { run, .. } = fixture.claim("compact-only").await.unwrap() else {
        panic!("a complete configuration lets a compaction start from idle");
    };
    assert_eq!(run.snapshot.config["models"][0]["id"], "deep");
    assert!(run.snapshot.context.is_empty());
    assert_eq!(run.snapshot.compaction.purpose, crate::store::RunPurpose::CompactionOnly);
    let facts = fixture.facts("input.received");
    assert_eq!(facts[0].4["input"], json!({ "kind": "compact" }));
    assert_eq!(facts[0].4["request_id"], "typed-compact");
    assert_eq!(fixture.facts("run.started")[0].4["trigger"]["kind"], "compact");

    let fixture = PendingFixture::open().await;
    fixture.submit("normal", "start the run", &config).await;
    let ClaimedRun::Opened { grant, .. } = fixture.claim("normal-run").await.unwrap() else {
        panic!("expected normal run");
    };
    let patch = json!({ "agent": { "system_prompt": "Patched system prompt" } })
        .as_object().unwrap().clone();
    fixture.provider
        .submit_pending_compaction(
            PreparedUserMessage { session_id: &fixture.session, ..request },
            PendingCompactionConfig::Patch(&patch),
            Some("precise scope"),
        )
        .await
        .unwrap();
    let receipt = fixture.provider.intake_step(&fixture.session, AGENT, "normal-run", &grant.token)
        .await.unwrap();
    assert!(receipt.messages.is_empty());
    let facts = fixture.facts("input.received");
    assert_eq!(facts[1].4["input"], json!({ "kind": "compact", "instruction": "precise scope" }));
    assert_eq!(facts[1].4["config_patch"], json!(patch));
    let persisted: Value = serde_json::from_str(&fixture.agent().2.unwrap()).unwrap();
    assert_eq!(persisted["agent"]["system_prompt"], "Patched system prompt");
}

#[tokio::test]
async fn idle_compaction_leaves_the_next_request_queued() {
    let fixture = PendingFixture::open().await;
    let config = resolvable_config();
    for (request_id, instruction) in [("compact-1", "first"), ("compact-2", "second")] {
        fixture.provider
            .submit_pending_compaction(
                PreparedUserMessage {
                    product: PENDING_PRODUCT,
                    session_id: &fixture.session,
                    agent_id: AGENT,
                    request_id,
                    body: "",
                    title: None,
                    config: &config,
                    metadata: None,
                },
                PendingCompactionConfig::Config,
                Some(instruction),
            )
            .await
            .unwrap();
    }

    let ClaimedRun::Opened { run, .. } = fixture.claim("compact-only").await.unwrap() else {
        panic!("the oldest compaction request should start a Run");
    };
    assert_eq!(run.snapshot.compaction.purpose, crate::store::RunPurpose::CompactionOnly);
    let facts = fixture.facts("input.received");
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].4["request_id"], "compact-1");
    assert_eq!(facts[0].4["input"]["instruction"], "first");
    assert_eq!(run.snapshot.compaction.intent_through, Some(facts[0].0 as u64));
    let queued: String = fixture.inspector().query_row(
        "SELECT request_id FROM inbox WHERE session_id = ?1 AND agent_id = ?2",
        [&fixture.session, AGENT],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(queued, "compact-2");
}

// Both inputs leave the inbox in a single claim transaction. The agent stays
// idle and releases its credential without starting a Run.
#[tokio::test]
async fn all_refused_inputs_release_the_claim_and_start_no_run() {
    let f = PendingFixture::open().await;
    f.submit("bad-1", "first refused", &unresolvable_config()).await;
    f.submit("bad-2", "second refused", &unresolvable_config()).await;
    let before = f.agent();
    assert_eq!(f.inspector().query_row("SELECT count(*) FROM inbox", [], |r| r.get::<_, i64>(0)).unwrap(), 2);

    let claimed = f.claim("never-started").await.unwrap();
    assert!(matches!(claimed, ClaimedRun::Idle), "{claimed:?}");
    assert!(!f.lease_held(), "an idle claim releases its credential");

    let rejected = f.facts("input.rejected");
    assert_eq!(rejected.len(), 2);
    for ((_seq, run_id, step, source_key, content), request_id) in
        rejected.iter().zip(["bad-1", "bad-2"])
    {
        assert!(run_id.is_none(), "no Run exists to own the refusal");
        assert!(step.is_none(), "a refusal carries no step");
        assert!(source_key.as_deref().is_some_and(|k| k.starts_with("product-input:")));
        assert_eq!(content["request_id"], request_id);
        assert!(content["received_at"].as_f64().is_some_and(|t| t > 0.0));
        assert_eq!(content["kind"], "message");
        assert_eq!(content["error"]["code"], "INVALID_CONFIG");
        assert!(
            content["error"]["message"].as_str().is_some_and(|m| !m.trim().is_empty()),
            "the refusal carries a public safe reason"
        );
        assert_eq!(content.as_object().unwrap().len(), 4, "no other field leaks: {content}");
    }
    assert!(f.facts("input.received").is_empty());
    assert!(f.facts("run.started").is_empty());

    let after = f.agent();
    assert_eq!(after.0, "idle");
    assert_eq!(after.1, None);
    assert_eq!(after.2, before.2, "the effective configuration is untouched");
    assert_eq!(after.3, before.3 + 1, "the batch advances the document revision once");
    assert_eq!(after.4, before.4 + 1, "the inbox shares the commit revision");
    assert_eq!(after.5, before.5 + 2, "each refusal has its own journal position");
    assert_eq!(
        f.inspector().query_row("SELECT count(*) FROM inbox", [], |r| r.get::<_, i64>(0)).unwrap(),
        0,
        "both refused inputs left the inbox"
    );
}

// A valid input starts the Run and sets its configuration even when an earlier
// input in the same batch is rejected.
#[tokio::test]
async fn a_refused_input_does_not_block_a_valid_one_in_the_same_batch() {
    let f = PendingFixture::open().await;
    // Arrival order: the refused input is first, so it would have been the
    // waking input had it not been refused.
    f.submit("bad", "refused first", &unresolvable_config()).await;
    f.submit("good", "valid second", &resolvable_config()).await;

    let claimed = f.claim("started-run").await.unwrap();
    let ClaimedRun::Opened { run, .. } = claimed else {
        panic!("the valid input must start the Run: {claimed:?}");
    };
    assert_eq!(run.run_id, "started-run");
    assert_eq!(run.snapshot.version.journal_seq, 4, "creation, Run start, and two input facts");
    assert!(f.lease_held());

    let rejected = f.facts("input.rejected");
    assert_eq!(rejected.len(), 1);
    assert_eq!(rejected[0].1, None, "a refusal stands on its own, even beside a Run");
    assert_eq!(rejected[0].2, None, "a refusal carries no step");
    assert_eq!(rejected[0].4["request_id"], "bad");

    let received = f.facts("input.received");
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].4["request_id"], "good");
    assert_eq!(received[0].1.as_deref(), Some("started-run"));

    let started = f.facts("run.started");
    assert_eq!(started.len(), 1);
    assert_eq!(started[0].4["trigger"]["request_id"], "good", "the valid input is the trigger");
    assert!(matches!(started[0].4["purpose"].as_str(), Some("normal")));

    let (status, run_id, config, ..) = f.agent();
    assert_eq!((status.as_str(), run_id.as_deref()), ("running", Some("started-run")));
    let config: Value = serde_json::from_str(&config.unwrap()).unwrap();
    assert_eq!(config["models"][0]["id"], "deep", "only the valid input's configuration applies");
    assert_eq!(run.snapshot.config["models"][0]["id"], "deep");
    assert_eq!(f.inspector().query_row("SELECT count(*) FROM inbox", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
}

// A refusal is recorded at the next step boundary and leaves the active Run's
// messages and configuration untouched.
#[tokio::test]
async fn an_active_run_keeps_its_configuration_when_a_later_input_is_refused() {
    let f = PendingFixture::open().await;
    f.submit("good", "start the run", &resolvable_config()).await;
    let ClaimedRun::Opened { grant, run } = f.claim("active-run").await.unwrap() else {
        panic!("the first input must start the Run");
    };
    assert_eq!(run.snapshot.config_seq, 3);
    f.submit("bad-late", "refused while running", &unresolvable_config()).await;
    let before = f.agent();
    let intake = f
        .provider
        .intake_step(&f.session, AGENT, "active-run", &grant.token)
        .await
        .unwrap();
    assert!(intake.messages.is_empty(), "a refused input never reaches the model");
    assert!(intake.config.is_none(), "a refused input changes no configuration");
    assert_eq!(intake.config_seq, run.snapshot.config_seq);
    assert_eq!(intake.version.journal_seq, run.snapshot.version.journal_seq + 1);
    assert_eq!(intake.previous.revision, u64::try_from(before.3).unwrap());
    assert_eq!(intake.version.revision, intake.previous.revision + 1);

    let rejected = f.facts("input.rejected");
    assert_eq!(rejected.len(), 1);
    assert_eq!(rejected[0].1, None, "a refusal stands on its own, even inside an active Run");
    assert_eq!(rejected[0].2, None, "a refusal carries no step");
    assert_eq!(rejected[0].4["request_id"], "bad-late");

    let after = f.agent();
    assert_eq!(after.0, "running");
    assert_eq!(after.2, before.2, "the persisted configuration is byte-identical");
    assert_eq!(f.inspector().query_row("SELECT count(*) FROM inbox", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    assert!(f.lease_held(), "the active Run keeps its credential");
}

#[tokio::test]
async fn equivalent_catalog_configuration_keeps_the_original_change_source() {
    let f = PendingFixture::open().await;
    let config = resolvable_config();
    f.submit("initial-config", "first message", &config).await;
    let ClaimedRun::Opened { grant, run } = f.claim("active-run").await.unwrap() else {
        panic!("the first input must start the Run");
    };

    f.submit("same-config", "a later message", &config).await;
    let intake = f.provider.intake_step(&f.session, AGENT, "active-run", &grant.token).await.unwrap();
    assert_eq!(intake.messages.len(), 1);
    assert!(intake.config.is_none());
    assert_eq!(intake.config_seq, run.snapshot.config_seq);
    let facts = f.facts("input.received");
    assert_eq!(facts[1].4["request_id"], "same-config");
    assert!(facts[1].4.get("config").is_none());
    let source: String = f.inspector().query_row(
        "SELECT config_request_id FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
        [&f.session, AGENT], |row| row.get(0),
    ).unwrap();
    assert_eq!(source, "initial-config");
}

// ---------------------------------------------------------------------------
// HK-15: a synchronous hook's cross-round state at a read boundary. The
// adopted answer's state update is committed with the inputs it rode in with.
// ---------------------------------------------------------------------------

fn applied(hook_id: &str, action: &str, state: Option<Value>) -> crate::store::HookAppliedDraft {
    crate::store::HookAppliedDraft {
        hook_id: hook_id.into(),
        hook_event: "step_boundary".into(),
        event_id: format!("event-{hook_id}"),
        action: action.into(),
        boundary_id: "b_01".into(),
        title: (action == "inject").then(|| format!("{hook_id} title")),
        text: (action == "inject").then(|| format!("{hook_id} text")),
        state,
    }
}

/// The `hook.applied` rows of this agent, oldest first, with the columns a
/// replay or a reader would key on: `(seq, run_id, step, source_key, content)`.
fn hook_applied_rows(inspector: &Connection, session: &str) -> Vec<(i64, Option<String>, Option<i64>, Option<String>, Value)> {
    inspector
        .prepare_cached(
            "SELECT seq, run_id, step, source_key, content FROM journal
             WHERE session_id = ?1 AND agent_id = ?2 AND type = 'hook.applied' ORDER BY seq",
        )
        .unwrap()
        .query_map([session, AGENT], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                serde_json::from_str(&row.get::<_, String>(4)?).unwrap(),
            ))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// `(key, value, updated_run, updated_step)` of every committed tool-state key.
fn tool_state_rows(inspector: &Connection, session: &str) -> Vec<(String, Value, String, i64)> {
    inspector
        .prepare_cached(
            "SELECT key, value, updated_run, updated_step FROM view_tool_state
             WHERE session_id = ?1 AND agent_id = ?2 ORDER BY key",
        )
        .unwrap()
        .query_map([session, AGENT], |row| {
            Ok((
                row.get(0)?,
                serde_json::from_str(&row.get::<_, String>(1)?).unwrap(),
                row.get(2)?,
                row.get(3)?,
            ))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

// @proves HK-15 HK-10 V-19
// A `pass` answer with a state update is one `hook.applied` row, committed in
// the transaction that read the inputs, after every `input.received` of that
// batch. The row projects to the handler's `hook:{id}` key in the tool-state
// view and returns the same increment to Runtime.
#[tokio::test]
async fn a_pass_with_state_is_committed_after_the_inputs_of_the_same_batch() {
    use crate::store::BoundaryIntake;

    let f = Fixture::new();
    let provider = SqliteProvider::open(&f.directory.path().join("engine.db"), NonZeroU16::MIN)
        .await
        .unwrap();
    let mut peer = f.peer();
    Fixture::send(&mut peer, &f.session, "unread");
    let state = json!({"project_revision": "rev-12", "seen_notes": 1});
    // The committed position the transaction starts from. The queued input has
    // already advanced the document revision; it has not touched the Journal.
    let before = provider.read_run_snapshot(&f.session, AGENT, RUN, &f.lease).await.unwrap().version;
    // The boundary freezes the batch it was offered (HK-10).
    let peeked = provider.peek_step_boundary(&f.session, AGENT, RUN, &f.lease, 0).await.unwrap();
    assert_eq!(peeked.pending.len(), 1);
    let boundary = BoundaryIntake {
        arrivals: peeked.pending.iter().map(|input| input.arrival).collect(),
        injections: Vec::new(),
        applied: vec![applied("tracker", "pass", Some(state.clone()))],
        terminal: None,
    };
    let crate::store::BoundaryIntakeOutcome::Read(receipt) = provider
        .intake_frozen_step(&f.session, AGENT, RUN, &f.lease, 0, boundary, RunWriteGuard::unrestricted())
        .await
        .unwrap()
    else {
        panic!("the boundary reads input")
    };

    // One transaction: the input and the state row share the batch's revision.
    assert_eq!(receipt.previous, before);
    assert_eq!(receipt.version.revision, before.revision + 1);
    assert_eq!(receipt.version.journal_seq, before.journal_seq + 2, "one input, one state row");
    assert_eq!(receipt.messages.len(), 1);
    let inspector = f.inspector();
    let rows = hook_applied_rows(&inspector, &f.session);
    let [(_seq, run_id, step, source_key, content)] = rows.as_slice() else {
        panic!("exactly one state row: {rows:?}")
    };
    assert_eq!(run_id.as_deref(), Some(RUN));
    assert_eq!(*step, Some(0));
    assert_eq!(source_key.as_deref(), Some("hook:tracker:current-run:step:0:applied"));
    assert_eq!(
        content,
        &json!({
            "hook_id": "tracker", "hook_event": "step_boundary", "event_id": "event-tracker",
            "action": "pass", "boundary_id": "b_01", "state": state,
        })
    );
    // After the input, in the same transaction: the row's seq is the input's successor.
    let input_seq: i64 = inspector
        .query_row(
            "SELECT seq FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND type = 'input.received'
             AND json_extract(content, '$.request_id') = 'unread'",
            [&f.session, AGENT],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(rows[0].0, input_seq + 1);
    // Same transaction, same clock sample: `consume` samples the clock once
    // and stamps every row of the batch with it, so equality of the two rows'
    // times is the durable witness that no second transaction wrote the state.
    let (input_at, state_at): (f64, f64) = inspector
        .query_row(
            "SELECT max(CASE WHEN seq = ?3 THEN occurred_at END),
                    max(CASE WHEN seq = ?4 THEN occurred_at END)
             FROM journal WHERE session_id = ?1 AND agent_id = ?2",
            rusqlite::params![f.session, AGENT, input_seq, rows[0].0],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert!(input_at > 0.0 && state_at > 0.0);
    assert_eq!(input_at, state_at, "one clock sample for the whole batch");
    // One reservation for the whole batch: the rows are contiguous positions.
    let positions: Vec<i64> = inspector
        .prepare_cached(
            "SELECT seq FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND seq > ?3 ORDER BY seq",
        )
        .unwrap()
        .query_map(rusqlite::params![f.session, AGENT, before.journal_seq as i64], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(positions, [input_seq, rows[0].0], "the batch took exactly two contiguous positions");

    // V-19: the view key is the handler's namespace, stamped with the row's coordinates.
    assert_eq!(tool_state_rows(&inspector, &f.session), vec![
        ("hook:tracker".into(), state.clone(), RUN.into(), 0)
    ]);
    // Runtime applies the same increment to its in-memory committed view.
    assert_eq!(receipt.tool_state.len(), 1);
    assert_eq!(receipt.tool_state[0].key, "hook:tracker");
    let entry = receipt.tool_state[0].entry.as_ref().expect("an object replaces the state");
    assert_eq!(entry.value, state);
    assert_eq!((entry.updated_run.as_str(), entry.updated_step), (RUN, 0));

    // The next read point answers `state_reads` from the committed view.
    let snapshot = provider.peek_step_boundary(&f.session, AGENT, RUN, &f.lease, 0).await.unwrap();
    assert_eq!(snapshot.hook_states, [("tracker".into(), state.as_object().unwrap().clone())].into_iter().collect());
}

// @proves HK-15 HK-10 IB-03
// An `inject` answer that also carries a state update writes both rows in one
// transaction: the notice in the inbox (read into the context) and the state
// row in the Journal. Their source keys differ by the `:applied` suffix, so
// each registers its own run-source identity.
#[tokio::test]
async fn an_inject_with_state_keeps_its_notice_and_state_row_under_distinct_keys() {
    use crate::store::{BoundaryInjection, BoundaryIntake};

    let f = Fixture::new();
    let provider = SqliteProvider::open(&f.directory.path().join("engine.db"), NonZeroU16::MIN)
        .await
        .unwrap();
    let state = json!({"project_revision": "rev-13", "seen_notes": 2});
    let before = provider.read_run_snapshot(&f.session, AGENT, RUN, &f.lease).await.unwrap().version;
    let boundary = BoundaryIntake {
        arrivals: Default::default(),
        injections: vec![BoundaryInjection {
            source_key: "hook:tracker:current-run:step:0".into(),
            title: "项目提示".into(),
            body: "项目已更新到 rev-13。".into(),
        }],
        applied: vec![applied("tracker", "inject", Some(state.clone()))],
        terminal: None,
    };
    let crate::store::BoundaryIntakeOutcome::Read(receipt) = provider
        .intake_frozen_step(&f.session, AGENT, RUN, &f.lease, 0, boundary, RunWriteGuard::unrestricted())
        .await
        .unwrap()
    else {
        panic!("the boundary reads the injection")
    };
    assert_eq!(receipt.messages.len(), 1, "the injected notice enters the context");
    assert_eq!(receipt.messages[0]["content"], "项目已更新到 rev-13。");
    let inspector = f.inspector();
    // Only this batch's inputs: the Run's own first input was committed earlier.
    let received: Vec<String> = inspector
        .prepare_cached(
            "SELECT source_key FROM journal WHERE session_id = ?1 AND agent_id = ?2
             AND type = 'input.received' AND run_id = ?3 AND seq > ?4 ORDER BY seq",
        )
        .unwrap()
        .query_map(rusqlite::params![f.session, AGENT, RUN, before.journal_seq as i64], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(received, ["hook:tracker:current-run:step:0"]);
    let rows = hook_applied_rows(&inspector, &f.session);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].3.as_deref(), Some("hook:tracker:current-run:step:0:applied"));
    assert_eq!(rows[0].4["action"], "inject");
    assert_eq!(rows[0].4["title"], "tracker title");
    assert_eq!(rows[0].4["text"], "tracker text");
    assert_eq!(rows[0].4["state"], state);
    // Both identities are registered once each, in handler order after the input.
    let identities: Vec<(String, String)> = inspector
        .prepare_cached(
            "SELECT source_key, kind FROM run_source_identity
             WHERE session_id = ?1 AND agent_id = ?2 AND run_id = ?3 AND seq > ?4 ORDER BY seq",
        )
        .unwrap()
        .query_map(rusqlite::params![f.session, AGENT, RUN, before.journal_seq as i64], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(identities, [
        ("hook:tracker:current-run:step:0".into(), "input.received".into()),
        ("hook:tracker:current-run:step:0:applied".into(), "hook.applied".into()),
    ]);
    assert_eq!(tool_state_rows(&inspector, &f.session), vec![
        ("hook:tracker".into(), state.clone(), RUN.into(), 0)
    ]);
    assert_eq!(receipt.tool_state.len(), 1);
}

// @proves HK-15 HK-10 IB-03 V-26
// The source key `hook:{handler}:{run}:{point}:applied` names one logical
// event. A boundary replayed after its answer committed finds that row and
// writes nothing: no reserved position, no revision, no increment, and the
// Journal's own unique index is the backstop. A *different* answer for the
// same key is not a new event either: the read point's `event_id` identifies
// the event across retries, and an answer that already took effect accepts no
// second one. It is skipped without an error, the view keeps the first value,
// and a handler that wants to change state again does so at the next read point.
#[tokio::test]
async fn replaying_a_boundary_does_not_write_its_state_row_twice() {
    use crate::store::BoundaryIntake;

    let f = Fixture::new();
    let provider = SqliteProvider::open(&f.directory.path().join("engine.db"), NonZeroU16::MIN)
        .await
        .unwrap();
    let state = json!({"seen_notes": 3});
    let frozen = || BoundaryIntake {
        arrivals: Default::default(),
        injections: Vec::new(),
        applied: vec![applied("tracker", "pass", Some(state.clone()))],
        terminal: None,
    };
    let crate::store::BoundaryIntakeOutcome::Read(first) = provider
        .intake_frozen_step(&f.session, AGENT, RUN, &f.lease, 0, frozen(), RunWriteGuard::unrestricted())
        .await
        .unwrap()
    else {
        panic!("the boundary commits the state row")
    };
    assert_eq!(first.version.journal_seq, f.run.snapshot.version.journal_seq + 1);
    assert_eq!(first.tool_state.len(), 1);
    // Same (hook, run, point) again, with no inputs left to read.
    let crate::store::BoundaryIntakeOutcome::Read(replay) = provider
        .intake_frozen_step(&f.session, AGENT, RUN, &f.lease, 0, frozen(), RunWriteGuard::unrestricted())
        .await
        .unwrap()
    else {
        panic!("the replay is idempotent")
    };
    assert_eq!(replay.previous, first.version);
    assert_eq!(replay.version, first.version, "a replayed state row changes nothing");
    assert!(replay.tool_state.is_empty(), "no second increment for Runtime");
    let inspector = f.inspector();
    assert_eq!(hook_applied_rows(&inspector, &f.session).len(), 1);
    let registered: i64 = inspector
        .query_row(
            "SELECT count(*) FROM run_source_identity
             WHERE session_id = ?1 AND agent_id = ?2 AND source_key = 'hook:tracker:current-run:step:0:applied'",
            [&f.session, AGENT],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(registered, 1, "one run-source identity for the replayed answer");
    assert_eq!(tool_state_rows(&inspector, &f.session), vec![
        ("hook:tracker".into(), state.clone(), RUN.into(), 0)
    ]);

    // A second, different answer for the same (hook, run, point) is not a new
    // event. The read point's `event_id` identifies one logical event across
    // retries (HK-15), and an event whose answer already took effect does not
    // accept a second one: the late or re-asked answer is dropped without an
    // error, exactly like an answer that arrives after its handler was removed
    // from the configuration. A handler changes state again at the next read
    // point, which is a different key.
    let mut later = applied("tracker", "pass", Some(json!({"seen_notes": 99, "rogue": true})));
    later.event_id = "a-reasked-answer".into();
    let second = BoundaryIntake {
        arrivals: Default::default(),
        injections: Vec::new(),
        applied: vec![later],
        terminal: None,
    };
    let crate::store::BoundaryIntakeOutcome::Read(dropped) = provider
        .intake_frozen_step(&f.session, AGENT, RUN, &f.lease, 0, second, RunWriteGuard::unrestricted())
        .await
        .unwrap()
    else {
        panic!("a repeated answer is skipped, not an error")
    };
    assert_eq!(dropped.previous, first.version);
    assert_eq!(dropped.version, first.version, "the second answer writes nothing");
    assert!(dropped.tool_state.is_empty(), "Runtime never hears of the second answer");
    let inspector = f.inspector();
    assert_eq!(hook_applied_rows(&inspector, &f.session).len(), 1, "still the first answer's row");
    assert_eq!(hook_applied_rows(&inspector, &f.session)[0].4["event_id"], "event-tracker");
    // The view keeps the first answer's value; nothing of the second leaked.
    assert_eq!(tool_state_rows(&inspector, &f.session), vec![
        ("hook:tracker".into(), state.clone(), RUN.into(), 0)
    ]);
    let leaked: i64 = inspector
        .query_row(
            "SELECT count(*) FROM view_tool_state WHERE session_id = ?1 AND value LIKE '%rogue%'",
            [&f.session],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(leaked, 0);
    let registered: i64 = inspector
        .query_row(
            "SELECT count(*) FROM run_source_identity
             WHERE session_id = ?1 AND agent_id = ?2 AND source_key = 'hook:tracker:current-run:step:0:applied'",
            [&f.session, AGENT],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(registered, 1, "the second answer registers no identity of its own");
}

// @proves HK-15 V-19
// The next boundary's snapshot carries every handler's committed state, read
// from the view. A `null` replacement clears the handler's state and the next
// snapshot no longer offers it; the clearing row itself is still committed.
#[tokio::test]
async fn the_boundary_snapshot_reads_committed_hook_states_and_a_null_clears_them() {
    use crate::store::BoundaryIntake;

    let mut f = Fixture::new();
    let provider = SqliteProvider::open(&f.directory.path().join("engine.db"), NonZeroU16::MIN)
        .await
        .unwrap();
    async fn hook_states(
        provider: &SqliteProvider, session: &str, lease: &LeaseToken, step: u64,
    ) -> std::collections::BTreeMap<String, Map<String, Value>> {
        provider
            .peek_step_boundary(session, AGENT, RUN, lease, step)
            .await
            .unwrap()
            .hook_states
    }
    let states = |step| hook_states(&provider, &f.session, &f.lease, step);
    assert!(states(0).await.is_empty(), "no handler has committed state yet");
    // Two handlers answer in declaration order; the batch keeps that order.
    let tracker = json!({"project_revision": "rev-12"});
    let guard = json!({"denied_count": 0});
    let frozen = BoundaryIntake {
        arrivals: Default::default(),
        injections: Vec::new(),
        applied: vec![
            applied("tracker", "pass", Some(tracker.clone())),
            applied("guard", "pass", Some(guard.clone())),
        ],
        terminal: None,
    };
    let crate::store::BoundaryIntakeOutcome::Read(receipt) = provider
        .intake_frozen_step(&f.session, AGENT, RUN, &f.lease, 0, frozen, RunWriteGuard::unrestricted())
        .await
        .unwrap()
    else {
        panic!("the boundary commits both state rows")
    };
    let inspector = f.inspector();
    let rows = hook_applied_rows(&inspector, &f.session);
    assert_eq!(
        rows.iter().map(|row| row.4["hook_id"].as_str().unwrap().to_owned()).collect::<Vec<_>>(),
        ["tracker", "guard"],
        "declaration order is the row order"
    );
    assert_eq!(receipt.tool_state.iter().map(|change| change.key.as_str()).collect::<Vec<_>>(),
        ["hook:tracker", "hook:guard"]);
    assert_eq!(states(0).await, [
        ("guard".into(), guard.as_object().unwrap().clone()),
        ("tracker".into(), tracker.as_object().unwrap().clone()),
    ].into_iter().collect());

    // A later read point. One handler answers once per logical event: the
    // `event_id` of a read point identifies that event across retries (HK-15),
    // so a different answer is a different boundary. Close step 0 so step 1
    // opens the next one.
    let step_boundary = crate::store::RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &f.session,
        agent_id: AGENT,
        run_id: RUN,
        lease: &f.lease,
        expected: receipt.version,
        rows: &[
            model_facts()[0].clone(),
            model_facts()[1].clone(),
            RunCommitRow {
                kind: RunRowKind::StepEnded,
                source_key: "close-step-0".into(),
                content: json!({"outcome": "completed"}).as_object().unwrap().clone(),
            },
        ],
    };
    let crate::store::RunCommitOutcome::Committed { version: closed, .. } =
        f.worker.commit_run(step_boundary).unwrap()
    else {
        panic!("step 0 closes")
    };

    // `state: null` clears one handler's whole state, at that later boundary.
    let mut clear = applied("tracker", "pass", Some(Value::Null));
    clear.boundary_id = "b_02".into();
    clear.event_id = "event-tracker-2".into();
    let clear = BoundaryIntake {
        arrivals: Default::default(),
        injections: Vec::new(),
        applied: vec![clear],
        terminal: None,
    };
    let crate::store::BoundaryIntakeOutcome::Read(receipt) = provider
        .intake_frozen_step(&f.session, AGENT, RUN, &f.lease, 1, clear, RunWriteGuard::unrestricted())
        .await
        .unwrap()
    else {
        panic!("the clear commits")
    };
    assert_eq!(receipt.previous, closed);
    assert_eq!(receipt.version.journal_seq, closed.journal_seq + 1, "only inputs close a step; the clear is the one row");
    let rows = hook_applied_rows(&inspector, &f.session);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2].2, Some(1), "the clear belongs to the step it was adopted at");
    assert_eq!(rows[2].3.as_deref(), Some("hook:tracker:current-run:step:1:applied"));
    assert_eq!(rows[2].4["state"], Value::Null);
    assert_eq!(tool_state_rows(&inspector, &f.session), vec![
        ("hook:guard".into(), guard.clone(), RUN.into(), 0)
    ], "the clear removes the handler's key and leaves the other handler alone");
    let cleared = receipt.tool_state[0].clone();
    assert_eq!(cleared.key, "hook:tracker");
    assert!(cleared.entry.is_none(), "Runtime removes the key too");
    assert_eq!(states(1).await, [("guard".into(), guard.as_object().unwrap().clone())].into_iter().collect());
}

// @proves HK-15 HK-10
// The Store is the last gate on an answer's declared shape, and there is a
// single shape: the Journal registry's `hook.applied` (order 8). A draft that
// lacks a field its action requires is refused outright; nothing is read or
// written "the old way". An invalid draft is refused before any write, so the
// batch commits nothing: no input is consumed and no row, view key or version
// changes. Among the refused shapes: a `pass` with no state update (no row at
// all), an `inject` with no state update or missing its notice, a state that
// is neither an object nor a clear, an event that does not travel with an
// intake batch, and a handler id that would split its own source key.
#[tokio::test]
async fn an_invalid_state_draft_refuses_the_whole_batch_before_any_write() {
    use crate::store::BoundaryIntake;

    let f = Fixture::new();
    let provider = SqliteProvider::open(&f.directory.path().join("engine.db"), NonZeroU16::MIN)
        .await
        .unwrap();
    let mut peer = f.peer();
    Fixture::send(&mut peer, &f.session, "unread");
    // Sampled after the queued input: an inbox write advances the document
    // revision on its own, and the invariant under test is that a refused batch
    // leaves the committed version exactly as it found it.
    let before = provider.read_run_snapshot(&f.session, AGENT, RUN, &f.lease).await.unwrap().version;
    assert_eq!(before.journal_seq, f.run.snapshot.version.journal_seq, "the queued input is not read yet");
    let inspector = f.inspector();
    for bad in [
        // A `pass` with no state update is no row at all (HK-10).
        applied("tracker", "pass", None),
        // An `inject` with no state update is only its inbox notice, which is
        // not a `hook.applied` row. The intake carries state updates only.
        {
            let mut draft = applied("tracker", "inject", None);
            draft.boundary_id = "b_02".into();
            draft
        },
        // An `inject` carries its title and text; a state update alone is not one.
        {
            let mut draft = applied("tracker", "inject", Some(json!({"k": "v"})));
            draft.text = None;
            draft
        },
        {
            let mut draft = applied("tracker", "inject", None);
            draft.title = Some(String::new());
            draft
        },
        // A `pass` carries no notice.
        {
            let mut draft = applied("tracker", "pass", Some(json!({"k": "v"})));
            draft.title = Some("a pass carries no notice".into());
            draft
        },
        // Only `step_boundary` answers travel with an intake batch.
        {
            let mut draft = applied("tracker", "pass", Some(json!({"k": "v"})));
            draft.hook_event = "pre_tool".into();
            draft
        },
        // A state replacement is an object or a clear.
        {
            let mut draft = applied("tracker", "pass", Some(json!({"k": "v"})));
            draft.state = Some(json!("a scalar"));
            draft
        },
        {
            let mut draft = applied("tracker", "pass", Some(json!({"k": "v"})));
            draft.state = Some(json!([1, 2]));
            draft
        },
        // The handler id is composed into the source key and may not split it.
        {
            let mut draft = applied("tracker", "pass", Some(json!({"k": "v"})));
            draft.hook_id = "trac:ker".into();
            draft
        },
        {
            let mut draft = applied("tracker", "pass", Some(json!({"k": "v"})));
            draft.hook_id = String::new();
            draft
        },
        {
            let mut draft = applied("tracker", "pass", Some(json!({"k": "v"})));
            draft.boundary_id = "b_\u{1}".into();
            draft
        },
        {
            let mut draft = applied("tracker", "pass", Some(json!({"k": "v"})));
            draft.action = "rewrite".into();
            draft
        },
    ] {
        let boundary = BoundaryIntake {
            arrivals: Default::default(),
            injections: Vec::new(),
            applied: vec![bad],
            terminal: None,
        };
        assert!(
            matches!(
                provider.intake_frozen_step(&f.session, AGENT, RUN, &f.lease, 0, boundary, RunWriteGuard::unrestricted()).await,
                Err(StoreError::RequestConflict)
            ),
            "the draft is refused"
        );
        let inbox: i64 = inspector
            .query_row("SELECT count(*) FROM inbox WHERE session_id = ?1", [&f.session], |row| row.get(0))
            .unwrap();
        assert_eq!(inbox, 1, "the unread input is still queued");
        assert!(hook_applied_rows(&inspector, &f.session).is_empty());
        assert!(tool_state_rows(&inspector, &f.session).is_empty());
    }
    // Two answers from one handler at one boundary is not a shape the contract has.
    let twice = BoundaryIntake {
        arrivals: Default::default(),
        injections: Vec::new(),
        applied: vec![
            applied("tracker", "pass", Some(json!({"a": 1}))),
            applied("tracker", "pass", Some(json!({"b": 2}))),
        ],
        terminal: None,
    };
    assert!(matches!(
        provider.intake_frozen_step(&f.session, AGENT, RUN, &f.lease, 0, twice, RunWriteGuard::unrestricted()).await,
        Err(StoreError::RequestConflict)
    ));
    assert!(hook_applied_rows(&inspector, &f.session).is_empty());
    let after = provider.read_run_snapshot(&f.session, AGENT, RUN, &f.lease).await.unwrap().version;
    assert_eq!(after, before, "a refused batch leaves the committed version untouched");
}

// @proves HK-15 HK-02 MB-05
// The boundary snapshot answers `state_reads` from the committed tool-state
// view alone. Only `hook:{id}` keys are offered, with the prefix removed as the
// handler id; a tool's or the MCP protocol's own state never leaks into a
// handler's namespace, and the read needs no Journal access at all.
#[tokio::test]
async fn the_boundary_snapshot_reads_hook_states_from_the_view_without_the_journal() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let f = Fixture::new();
    let provider = SqliteProvider::open(&f.directory.path().join("engine.db"), NonZeroU16::MIN)
        .await
        .unwrap();
    // Seed committed states the way a `hook.applied` row leaves them (V-19).
    f.inspector()
        .execute_batch(
            "INSERT INTO view_tool_state (product_id, session_id, agent_id, key, value, updated_run, updated_step)
             SELECT 'intake-fixture', session_id, 'm', 'hook:tracker',
                    '{\"project_revision\":\"rev-12\",\"seen_notes\":1}', 'earlier-run', 3 FROM view_agent
               WHERE session_id IN (SELECT session_id FROM view_agent WHERE agent_id = 'm');
             INSERT INTO view_tool_state (product_id, session_id, agent_id, key, value, updated_run, updated_step)
             SELECT 'intake-fixture', session_id, 'm', 'hook:guard', '{\"denied_count\":0}', 'earlier-run', 4 FROM view_agent
               WHERE session_id IN (SELECT session_id FROM view_agent WHERE agent_id = 'm');
             INSERT INTO view_tool_state (product_id, session_id, agent_id, key, value, updated_run, updated_step)
             SELECT 'intake-fixture', session_id, 'm', 'anywhere-mcp:tracker',
                    '{\"shared\":true}', 'earlier-run', 4 FROM view_agent
               WHERE session_id IN (SELECT session_id FROM view_agent WHERE agent_id = 'm');
             INSERT INTO view_tool_state (product_id, session_id, agent_id, key, value, updated_run, updated_step)
             SELECT 'intake-fixture', session_id, 'm', 'workspace_fallback', '{\"x\":1}', 'earlier-run', 4 FROM view_agent
               WHERE session_id IN (SELECT session_id FROM view_agent WHERE agent_id = 'm');
             INSERT INTO view_tool_state (product_id, session_id, agent_id, key, value, updated_run, updated_step)
             SELECT 'intake-fixture', session_id, 'm', 'hooked', '{\"prefix-lookalike\":1}', 'earlier-run', 4 FROM view_agent
               WHERE session_id IN (SELECT session_id FROM view_agent WHERE agent_id = 'm');",
        )
        .unwrap();
    // A cold read on the provider's observation connection, with every Journal
    // read denied: the snapshot is answered by the view or not at all.
    let session = f.session.clone();
    let lease = f.lease.clone();
    provider.observations.store.lock().await.connection_mut().authorizer(Some(|context: AuthContext<'_>| match context.action {
        AuthAction::Read { table_name: "journal", .. } => Authorization::Deny,
        _ => Authorization::Allow,
    })).unwrap();
    let snapshot = provider.peek_step_boundary(&session, AGENT, RUN, &lease, 0).await.unwrap();
    assert_eq!(snapshot.hook_states, [
        ("guard".into(), json!({"denied_count": 0}).as_object().unwrap().clone()),
        ("tracker".into(), json!({"project_revision": "rev-12", "seen_notes": 1}).as_object().unwrap().clone()),
    ].into_iter().collect());
}

// @proves HK-15 HK-10
// The frozen batch is rechecked with the state rows in play: an input withdrawn
// between the peek and the commit voids the whole boundary, the state update
// included, and the next boundary re-asks.
#[tokio::test]
async fn a_withdrawn_input_voids_the_state_update_of_the_same_boundary() {
    use crate::store::{BoundaryIntake, WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore};

    let f = Fixture::new();
    let provider = SqliteProvider::open(&f.directory.path().join("engine.db"), NonZeroU16::MIN)
        .await
        .unwrap();
    let mut peer = f.peer();
    let config = resolvable_config();
    peer.submit_pending(
        PendingMessage::try_from(PreparedUserMessage {
            product: PRODUCT,
            session_id: &f.session,
            agent_id: AGENT,
            request_id: "withdrawn",
            body: "withdrawn",
            title: None,
            config: &config,
            metadata: None,
        })
        .unwrap(),
    )
    .unwrap();
    let stale = provider.peek_step_boundary(&f.session, AGENT, RUN, &f.lease, 0).await.unwrap();
    assert_eq!(stale.pending.len(), 1);
    let boundary = BoundaryIntake {
        arrivals: stale.pending.iter().map(|input| input.arrival).collect(),
        injections: Vec::new(),
        applied: vec![applied("tracker", "pass", Some(json!({"seen_notes": 1})))],
        terminal: None,
    };
    assert!(matches!(
        provider.withdraw_pending_input(WithdrawPendingInput {
            product: PRODUCT,
            session_id: &f.session,
            input_request_id: "withdrawn",
            expected_arrival: None,
        })
        .await
        .unwrap(),
        WithdrawPendingOutcome::Withdrawn { .. }
    ));
    assert!(matches!(
        provider.intake_frozen_step(&f.session, AGENT, RUN, &f.lease, 0, boundary, RunWriteGuard::unrestricted()).await,
        Err(StoreError::BoundaryInputsChanged)
    ));
    let inspector = f.inspector();
    assert!(hook_applied_rows(&inspector, &f.session).is_empty(), "the state update was voided with its batch");
    assert!(tool_state_rows(&inspector, &f.session).is_empty());
}

// @proves HK-15 HK-10
// The execution-start claim path commits the state rows with `run.started` and
// the inputs, under the `exec_start` read point, and the opened snapshot
// already carries them in its tool state.
#[tokio::test]
async fn an_execution_start_commits_its_state_rows_with_the_run_start() {
    use crate::store::{ClaimedRun, HookAppliedDraft, OpenRunMode, StartIntake};

    let fixture = PendingFixture::open().await;
    // A boundary is prepared only for a configuration that declares a
    // synchronous `step_boundary` handler (HK-10).
    let mut config = resolvable_config();
    config.insert("hooks".into(), json!({"step_boundary": [{"hooks": [{"id": "tracker"}]}]}));
    fixture.submit("start", "start the run", &config).await;
    let ClaimedRun::Boundary { grant, start } = fixture
        .provider
        .claim_run_with_boundary(
            PENDING_PRODUCT.product_id,
            &fixture.session,
            AGENT,
            "started-run",
            "worker",
            true,
            RunWriteGuard::unrestricted(),
        )
        .await
        .unwrap()
    else {
        panic!("a step_boundary handler prepares a boundary before the Run starts")
    };
    let state = json!({"project_revision": "rev-12", "seen_notes": 1});
    let boundary = crate::store::BoundaryIntake {
        arrivals: start.snapshot.pending.iter().map(|input| input.arrival).collect(),
        injections: Vec::new(),
        applied: vec![HookAppliedDraft {
            hook_id: "tracker".into(),
            hook_event: "step_boundary".into(),
            event_id: "event-start".into(),
            action: "pass".into(),
            boundary_id: "b_01".into(),
            title: None,
            text: None,
            state: Some(state.clone()),
        }],
        terminal: None,
    };
    let crate::store::RunOpening::Opened(Some(opened)) = fixture
        .provider
        .open_run_in_mode(
            &fixture.session,
            AGENT,
            "started-run",
            &grant.token,
            OpenRunMode::Frozen(StartIntake { trigger_arrival: start.trigger_arrival, boundary }),
            RunWriteGuard::unrestricted(),
        )
        .await
        .unwrap()
    else {
        panic!("the frozen boundary starts the Run")
    };
    assert_eq!(opened.snapshot.version.journal_seq, 4, "creation, Run start, input, state row");
    let inspector = fixture.inspector();
    let rows = hook_applied_rows(&inspector, &fixture.session);
    let [(_seq, run_id, step, source_key, content)] = rows.as_slice() else {
        panic!("exactly one state row: {rows:?}")
    };
    assert_eq!(run_id.as_deref(), Some("started-run"));
    assert_eq!(*step, Some(0));
    assert_eq!(source_key.as_deref(), Some("hook:tracker:started-run:exec_start:applied"));
    assert_eq!(content["state"], state);
    let started_seq: i64 = inspector
        .query_row(
            "SELECT seq FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND type = 'run.started'",
            [&fixture.session, AGENT],
            |row| row.get(0),
        )
        .unwrap();
    let received_seq: i64 = inspector
        .query_row(
            "SELECT seq FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND type = 'input.received'",
            [&fixture.session, AGENT],
            |row| row.get(0),
        )
        .unwrap();
    assert!(started_seq < received_seq && received_seq < rows[0].0, "run.started, then inputs, then state rows");
    // The opened snapshot is loaded after the same transaction and already carries it.
    let entry = opened.snapshot.tool_state.get("hook:tracker").expect("the state is in the snapshot");
    assert_eq!(entry.value, state);
    assert_eq!((entry.updated_run.as_str(), entry.updated_step), ("started-run", 0));
}

#[path = "tests/config_patch_tests.rs"]
mod config_patch_tests;
