use std::{
    io::Read,
    num::{NonZeroU16, NonZeroU64},
    path::PathBuf,
};

use anywhere_engine_store::{
    providers::sqlite::{SqliteProvider, SqliteStore},
    store::{
        ApprovalAnswer, ApprovalReviewer, ApprovedAction, ArchiveError, ArchiveSession,
        ArchiveStore, ArchiveTarget, BlockResolution, BlockRun, BlockStart, BlockTarget,
        BlockingStore, ChildDispatch, ChildPermission, CompactionArchive, PendingCompactionConfig,
        CompactionOperation, CompactionReceipt, CompactionResult, CompactionScope, CompactionStore,
        CompactionTrigger, ConfigProvenanceScope, ConfigProvenanceStore, ContextCoordinate,
        CreateSessionWithBackground, CreationBackground, CrossAgentDeliveryStore, DeliveryEffect,
        DeliveryKind, ExternalWaitBlock, ForkOutcome, LeaseStatus, LeaseToken, MessageAdmission,
        NewSession, PreparedUserMessage, ProductSource, QueueSubagentStop,
        RewindForkStore, RunCommit, RunCommitOutcome, RunCommitRow, RunObservationClosure,
        RunObservationStore, RunObservationTarget, RunRowKind, RunVersion, RunWriteGuard,
        ScheduledAdmissionStore, SessionAdmission, SessionFork, SessionRewind, StopAgent, StopOutcome,
        StopStore, StoreError, SuspendOutcome,
        ToolDelivery, ToolDeliveryAction, WaitAnswer, WaitStart, WakeLookup, WakeStore, child_agent_id_for,
        delivery_id_for,
        observe::{
            ObservationSource, ObserveAuthorization, ObserveError, ObserveStore, ObserveTarget,
            SessionLifecycle, SessionStatusItem, TimelineSelection,
        },
    },
};
use flate2::bufread::GzDecoder;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[path = "support/archive_compaction.rs"]
mod archive_compaction;

const AGENT: &str = "m";
const CHILD: &str = "z-child";
const RUN: &str = "old-run";
const CHILD_RUN: &str = "child-run";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "archive-fixture",
    product_auth_version: 2,
    product_key_version: 3,
    expires_at: f64::MAX,
};

fn request_config(model_id: &str) -> Value {
    json!({
        "models": [{
            "id": model_id,
            "provider": "openai-responses",
            "name": "fixture",
            "base_url": "https://model.example.com/v1",
            "context_window_tokens": 32768,
            "max_tokens": 1024,
            "input_types": ["text/plain"]
        }],
        "agent": {"name": "assistant", "model_policy": {"model_id": model_id}, "tools": []},
        "permission": {"preset": "readonly"}
    })
}

struct Fixture {
    _directory: tempfile::TempDir,
    path: PathBuf,
    session: String,
    worker: SqliteStore,
    archive: SqliteProvider,
    inspect: Connection,
}

impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        let worker = SqliteStore::open(&path).unwrap();
        let inspect = Connection::open(&path).unwrap();
        for id in [PRODUCT.product_id, "other-product"] {
            inspect.execute("INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version, product_key_version)
                              VALUES (?1, ?1, 'fixture', '2026-01-01T00:00:00Z', 2, 3)", [id]).unwrap();
        }
        let archive = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        let SessionAdmission::Created(session) = archive
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: AGENT,
                    metadata: json!({"tags": ["fixture"]}).as_object(),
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
            worker,
            archive,
            inspect,
        }
    }

    fn target(&self) -> ArchiveTarget<'_> {
        ArchiveTarget {
            product: PRODUCT,
            session_id: &self.session,
        }
    }

    fn archive_request(&self, close_active: bool, retention_seconds: f64) -> ArchiveSession<'_> {
        ArchiveSession {
            target: self.target(),
            close_active,
            retention_seconds,
            holder: "archive-node",
        }
    }

    async fn send(&self, request_id: &str, config: Value) -> (i64, f64) {
        let (agent_id, scheduled) = self
            .archive
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: AGENT,
                request_id,
                body: request_id,
                title: None,
                config: config.as_object().unwrap(),
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(agent_id, AGENT);
        let MessageAdmission::Delivered(receipt) = scheduled.admission else {
            panic!("fixture must admit new input")
        };
        (receipt.arrival, receipt.received_at)
    }

    fn claim(&mut self) -> LeaseToken {
        self.worker
            .acquire_lease(&self.session, AGENT, "worker")
            .unwrap()
            .unwrap()
            .token
    }

    fn journal_kinds(&self) -> Vec<String> {
        self.inspect
            .prepare("SELECT type FROM journal WHERE agent_id = ?1 ORDER BY seq")
            .unwrap()
            .query_map([AGENT], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn add_child(&self) {
        // The child admission port is not yet wired. Seed its declared creation fact.
        let content = json!({
            "parent_agent_id": AGENT, "parent_call_id": "fixture-call", "name": "fixture-child",
            "product_id": PRODUCT.product_id,
        })
        .to_string();
        let digest = format!("{:x}", Sha256::digest(content.as_bytes()));
        let tx = self.inspect.unchecked_transaction().unwrap();
        let seq: i64 = tx.query_row(
            "UPDATE view_agent SET journal_head = journal_head + 1
             WHERE session_id = ?1 AND agent_id = ?2 RETURNING journal_head",
            params![self.session, AGENT], |row| row.get(0),
        ).unwrap();
        tx.execute(
            "INSERT INTO journal (session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest, product_id)
             VALUES (?1, ?2, ?3, 'session.created', unixepoch('subsec'), 3, ?4, ?5, ?6)",
            params![self.session, CHILD, seq, content, &digest[..16], PRODUCT.product_id],
        ).unwrap();
        tx.execute(
            "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
                                      creation_state, status, folded_through, rev, agent_rev, inbox_rev)
             VALUES (?1, ?2, ?3, ?4, 'created', 'idle', ?5, 1, 1, 0)",
            params![self.session, CHILD, PRODUCT.product_id, AGENT, seq],
        ).unwrap();
        tx.commit().unwrap();
    }

    fn start_child(&mut self) -> LeaseToken {
        self.add_child();
        self.inspect
            .execute(
                "INSERT INTO inbox (session_id, agent_id, source_key, kind, title, body, wake,
                                config, request_id, source_principal, product_id)
             VALUES (?1, ?2, 'rq-child-input', 'user_message', 'Child input', 'Child input', 1,
                     '{}', 'child-input', '{}', ?3)",
                params![self.session, CHILD, PRODUCT.product_id],
            )
            .unwrap();
        let token = self
            .worker
            .acquire_lease(&self.session, CHILD, "child-worker")
            .unwrap()
            .unwrap()
            .token;
        assert!(
            self.worker
                .open_run(&self.session, CHILD, CHILD_RUN, &token)
                .unwrap()
                .is_some()
        );
        token
    }

    fn observed_target(&self) -> ObserveTarget<'_> {
        ObserveTarget {
            session_id: &self.session,
            agent_id: AGENT,
        }
    }

    fn stored_payload(&self, agent_id: &str) -> Vec<u8> {
        self.inspect
            .query_row(
                "SELECT payload FROM archive_block WHERE session_id = ?1 AND agent_id = ?2",
                params![self.session, agent_id],
                |row| row.get(0),
            )
            .unwrap()
    }
}

// @proves AR-03 CP-10 CP-11 CP-12
#[tokio::test]
async fn pending_manual_compaction_survives_archive() {
    let fixture = Fixture::new().await;
    archive_compaction::pending_compaction_roundtrip(
        &fixture.archive,
        &fixture.archive,
        PRODUCT,
        AGENT,
    )
    .await;
}

#[tokio::test]
async fn current_archive_requires_a_committed_witness_to_confirm_a_replay() {
    let fixture = Fixture::new().await;
    let archive = &fixture.archive;
    let request = fixture.archive_request(false, 120.0);
    let first = archive.archive_current(request, "archive-first").await.unwrap();
    let packed = fixture.stored_payload(AGENT);

    assert!(matches!(
        archive.archive_current(fixture.archive_request(true, 120.0), "archive-first").await,
        Err(ArchiveError::Store(StoreError::RequestConflict))
    ));
    assert!(matches!(
        archive.archive_current(request, "archive-unseen").await,
        Err(ArchiveError::Store(StoreError::InvalidIdentity))
    ));
    assert_eq!(fixture.stored_payload(AGENT), packed);
    let retry = archive.archive_current(request, "archive-first").await.unwrap();
    assert_eq!(retry.retention_until, first.retention_until);

    archive.restore_current(fixture.target(), "restore-first").await.unwrap();
    let replay = archive.archive_current(request, "archive-first").await.unwrap();
    assert_eq!(replay.retention_until, first.retention_until);
    let mut fact: Value = serde_json::from_str(&fixture.inspect.query_row(
        "SELECT content FROM journal WHERE session_id = ?1 AND agent_id = ?2
         AND product_id = ?3 AND type = 'session.archived'",
        params![fixture.session, AGENT, PRODUCT.product_id],
        |row| row.get::<_, String>(0),
    ).unwrap()).unwrap();
    assert_eq!(fact.as_object_mut().unwrap().remove("close_active"), Some(json!(false)));
    let historical_fact = fact.to_string();
    let digest = format!("{:x}", Sha256::digest(historical_fact.as_bytes()));
    fixture.inspect.execute(
        "UPDATE journal SET content = ?4, content_digest = ?5 WHERE session_id = ?1
         AND agent_id = ?2 AND product_id = ?3 AND type = 'session.archived'",
        params![fixture.session, AGENT, PRODUCT.product_id, historical_fact, &digest[..16]],
    ).unwrap();
    let early_check_replay = archive.archive_current(request, "archive-first").await.unwrap();
    assert_eq!(early_check_replay.retention_until, first.retention_until);
    assert!(matches!(
        archive.archive_current(fixture.archive_request(true, 120.0), "archive-first").await,
        Err(ArchiveError::Store(StoreError::RequestConflict))
    ));
    assert!(matches!(
        archive.delete_current(fixture.target(), true).await,
        Err(ArchiveError::SessionNotArchived)
    ));
}

// @scenario archive-admission-races@47e3300a8c23bb20
// @scenario archive-active-and-unread@187a4909b5f21304
// @scenario archive-session@c0f323e541828b1a
// @scenario archive-pending@164cd7e12adc6bd9
// @scenario archive-block-compression@369fc0f196eefc50
// @scenario archive-close-active@331eb0ca38137d13
#[tokio::test]
async fn archive_closes_work_only_when_authorized_and_restores_original_history() {
    // AR-01, AR-02, AR-03, AR-08, AR-13, AR-14, AR-15.
    let mut fixture = Fixture::new().await;
    let mut first = request_config("fixture");
    first["gone"] = json!(true);
    fixture.send("first", first).await;
    let token = fixture.claim();
    assert!(matches!(
        fixture.archive.archive_current(fixture.archive_request(false, 120.0), "archive").await,
        Err(ArchiveError::CurrentBlocked {
            activity: "idle", pending_block_count: 0, queued_input_count: 1,
        })
    ));
    assert!(matches!(
        fixture.worker.lease_status(&fixture.session, AGENT, &token).unwrap(),
        LeaseStatus::Held { .. }
    ));

    let opened = fixture
        .worker
        .open_run(&fixture.session, AGENT, RUN, &token)
        .unwrap()
        .unwrap();
    let rows = [
        row(RunRowKind::StepStarted, "step", json!({})),
        row(
            RunRowKind::ModelCall,
            "model",
            json!({"outcome": "completed", "attempts": 1,
            "retries": [], "message": {"role": "assistant", "content": "fixture reply", "tool_calls": [
                {"id": "call", "name": "fixture", "arguments": {}}]}}),
        ),
        row(
            RunRowKind::ToolDispatched,
            "dispatch",
            json!({"call_id": "call", "arguments": {}, "allow_basis": {}}),
        ),
    ];
    let RunCommitOutcome::Committed { version, .. } = fixture
        .worker
        .commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &fixture.session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &token,
            expected: opened.snapshot.version,
            rows: &rows,
        })
        .unwrap()
    else {
        panic!("fixture should commit a step")
    };
    fixture.send("intake", request_config("changed")).await;
    let queued = fixture.send("queued", request_config("next")).await;
    let child_token = fixture.start_child();
    assert!(matches!(
        fixture.archive.archive_current(fixture.archive_request(false, 120.0), "archive").await,
        Err(ArchiveError::CurrentBlocked {
            activity: "running", pending_block_count: 0, queued_input_count: 2,
        })
    ));
    for (agent, lease) in [(AGENT, &token), (CHILD, &child_token)] {
        assert!(matches!(
            fixture.worker.lease_status(&fixture.session, agent, lease).unwrap(),
            LeaseStatus::Held { .. }
        ));
    }
    let foreign_product = ProductSource {
        product_id: "other-product",
        ..PRODUCT
    };
    assert!(matches!(
        fixture
            .archive
            .archive_current(ArchiveSession {
                target: ArchiveTarget {
                    product: foreign_product,
                    ..fixture.target()
                },
                ..fixture.archive_request(true, 120.0)
            }, "archive")
            .await,
        Err(ArchiveError::SessionNotFound)
    ));
    let store = fixture.archive.clone();
    let other = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    let request = fixture.archive_request(true, 120.0);
    let (first, second) = tokio::join!(
        store.archive_current(request, "archive"),
        other.archive_current(request, "archive")
    );
    let (first, second) = (first.unwrap(), second.unwrap());
    let (fresh, retry) = if first.rows_packed > 0 {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(fresh.agents, [AGENT, CHILD]);
    // Main adds tool/step/Run ends and the marker. Child has three existing
    // facts and adds its Run end and marker.
    assert_eq!(
        fresh.rows_packed,
        usize::try_from(version.journal_seq + 4 + 5).unwrap()
    );
    let stopped: Vec<_> = fresh
        .stopped
        .iter()
        .map(|entry| (entry.agent_id.as_str(), entry.run_id.as_str()))
        .collect();
    assert_eq!(stopped, [(AGENT, RUN), (CHILD, CHILD_RUN)]);
    let retiring = RunObservationTarget {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session,
        agent_id: stopped[0].0,
        run_id: stopped[0].1,
    };
    assert_eq!(
        fixture
            .archive
            .run_observation_closure(retiring)
            .await
            .unwrap(),
        Some(RunObservationClosure::Archived)
    );
    assert_eq!(retry.rows_packed, 0);
    assert!(retry.stopped.is_empty());
    assert_eq!(retry.retention_until, fresh.retention_until);
    assert!(fresh.retention_until.unwrap() > 0.0);
    assert!(fixture.journal_kinds().is_empty());
    let (header, hot): (Vec<u8>, i64) = fixture.inspect.query_row(
        "SELECT substr(payload,1,4), (SELECT count(*) FROM view_agent) + (SELECT count(*) FROM view_context)
            + (SELECT count(*) FROM view_timeline) + (SELECT count(*) FROM inbox)
            + (SELECT count(*) FROM lease) FROM archive_block",
        [], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
    assert_eq!(header, b"ACZ1");
    assert_eq!(hot, 0);
    assert!(matches!(
        fixture.worker.acquire_lease(&fixture.session, AGENT, "old"),
        Err(StoreError::SessionArchived)
    ));
    let status = fixture.archive.session_status_read(PRODUCT, std::slice::from_ref(&fixture.session)).await.unwrap();
    assert!(matches!(&status[..], [SessionStatusItem::Found(session)]
        if session.main_agent_id == AGENT && session.lifecycle == SessionLifecycle::Archived));
    let foreign = fixture
        .archive
        .session_status_read(foreign_product, std::slice::from_ref(&fixture.session))
        .await
        .unwrap();
    assert!(matches!(&foreign[..], [SessionStatusItem::NotFound { .. }]));
    assert!(matches!(
        fixture
            .archive
            .timeline(
                PRODUCT,
                fixture.observed_target(),
                TimelineSelection::Run { run_id: RUN }
            )
            .await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));

    let restored = fixture
        .archive
        .restore_current(fixture.target(), "restore")
        .await
        .unwrap();
    assert_eq!(restored, [AGENT, CHILD]);
    // A retirement cue delayed until after restore confirms the same Run from
    // the rebuilt terminal row, even though the archive block is gone.
    let closure = fixture
        .archive
        .run_observation_closure(retiring)
        .await
        .unwrap();
    assert!(matches!(
        closure,
        Some(RunObservationClosure::Ended { revision }) if revision > i64::try_from(version.revision).unwrap()
    ));
    assert_eq!(
        fixture.archive.run_observation_closure(RunObservationTarget {
            product_id: "other-product",
            ..retiring
        }).await.unwrap(),
        None
    );
    assert_eq!(
        fixture
            .archive
            .run_observation_closure(RunObservationTarget {
                run_id: CHILD_RUN,
                ..retiring
            })
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        fixture
            .archive
            .restore_current(fixture.target(), "restore")
            .await
            .unwrap(),
        restored
    );
    let kinds = fixture.journal_kinds();
    assert_eq!(
        &kinds[kinds.len() - 5..],
        [
            "tool.ended",
            "step.ended",
            "run.ended",
            "session.archived",
            "session.restored"
        ]
    );
    let recovered: (i64, f64, bool, i64, i64) = fixture.inspect.query_row(
        "SELECT arrival, received_at, wake, a.rev, a.folded_through
         FROM inbox JOIN view_agent AS a USING (session_id, agent_id)
         WHERE request_id = 'queued'", [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?))).unwrap();
    assert_eq!(
        (recovered.0, recovered.1, recovered.2),
        (queued.0, queued.1, false)
    );
    assert!(recovered.3 > i64::try_from(version.revision).unwrap());
    let (main_tail, session_tail, journal_head, total, distinct): (i64, i64, i64, i64, i64) =
        fixture.inspect.query_row(
            "SELECT max(CASE WHEN j.agent_id = ?2 THEN j.seq END), max(j.seq), a.journal_head,
                    count(*), count(DISTINCT j.seq)
             FROM journal j JOIN view_agent a ON a.session_id = j.session_id AND a.agent_id = ?2
             WHERE j.session_id = ?1",
            params![fixture.session, AGENT],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
        ).unwrap();
    assert_eq!(recovered.4, main_tail);
    assert_eq!(journal_head, session_tail);
    assert!(session_tail > main_tail, "restoring the child advances only the session allocation head");
    assert_eq!(total, distinct, "archive and restore markers each get a unique session sequence");
    let timeline = fixture
        .archive
        .timeline(
            PRODUCT,
            fixture.observed_target(),
            TimelineSelection::Run { run_id: RUN },
        )
        .await
        .unwrap()
        .into_json();
    assert_eq!(timeline["rev"], recovered.3);
    assert_eq!(
        timeline["run"]["payload"]["stop_reason"]["kind"],
        "user_stopped"
    );
    let tool = timeline["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "tool.ended")
        .unwrap();
    assert_eq!(tool["payload"]["interruption"], "unknown");
    let child_end: i64 = fixture.inspect.query_row(
        "SELECT seq FROM journal WHERE session_id = ?1 AND agent_id = ?2
         AND run_id = ?3 AND type = 'run.ended'",
        params![fixture.session, CHILD, CHILD_RUN],
        |row| row.get(0),
    ).unwrap();
    let result_id = delivery_id_for(
        &fixture.session,
        CHILD,
        u64::try_from(child_end).unwrap(),
        DeliveryKind::ReturnResult,
    );
    let docs = fixture
        .archive
        .timeline_changes(
            ObserveAuthorization::Request(PRODUCT),
            fixture.observed_target(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        docs.inbox
            .items
            .iter()
            .map(|item| item.request_id.as_str())
            .collect::<Vec<_>>(),
        ["intake", "queued", result_id.as_str()]
    );
    assert_eq!(docs.inbox.items[1].received_at, Some(queued.1));
    assert_eq!(docs.inbox.items[2].kind, "subagent_result");
    assert_eq!(docs.inbox.items[2].origin, Some(json!({"agent_id": CHILD})));
    for (agent_id, token) in [(AGENT, &token), (CHILD, &child_token)] {
        assert_eq!(
            fixture
                .worker
                .lease_status(&fixture.session, agent_id, token)
                .unwrap(),
            LeaseStatus::Lost
        );
    }
    let claim = fixture.claim();
    assert!(
        fixture
            .worker
            .open_run(&fixture.session, AGENT, "next", &claim)
            .unwrap()
            .is_none()
    );
    fixture.send("new", request_config("new")).await;
    let claim = fixture.claim();
    let next = fixture
        .worker
        .open_run(&fixture.session, AGENT, "next", &claim)
        .unwrap()
        .unwrap();
    assert!(
        next.snapshot
            .context
            .iter()
            .any(|message| message["kind"] == "run_interrupted")
    );
    assert!(next.snapshot.context.iter().any(|message| message["tool_call_id"] == "call" && message["outcome"] == "interrupted"));
    assert!(
        next.snapshot
            .context
            .iter()
            .any(|message| message["content"] == "queued")
    );
}

#[tokio::test]
async fn archive_restore_advances_the_timeline_reset_once_per_rebuild() {
    let fixture = Fixture::new().await;
    let observed = fixture.observed_target();
    let mut previous = fixture
        .archive
        .observation_watermark_with_reset(ObserveAuthorization::Request(PRODUCT), observed)
        .await
        .unwrap();
    assert_eq!(previous.timeline_reset_rev, 0);
    let auth = ObserveAuthorization::Established(ObservationSource::from_authenticated(PRODUCT));

    for cycle in 0..2 {
        let archive_id = format!("archive-{cycle}");
        let restore_id = format!("restore-{cycle}");
        let archived = fixture
            .archive
            .archive_current(fixture.archive_request(false, 600.0), &archive_id)
            .await
            .unwrap();
        assert!(archived.rows_packed > 0);
        let archive_retry = fixture
            .archive
            .archive_current(fixture.archive_request(false, 30.0), &archive_id)
            .await
            .unwrap();
        assert_eq!(archive_retry.rows_packed, 0);
        assert_eq!(archive_retry.retention_until, archived.retention_until);

        assert_eq!(
            fixture
                .archive
                .restore_current(fixture.target(), &restore_id)
                .await
                .unwrap(),
            [AGENT]
        );
        // Both authorization reads see a hot session. The reset revision must
        // reveal the intervening rebuild even if the observer never saw it cold.
        let rebuilt = fixture
            .archive
            .observation_watermark_with_reset(auth, observed)
            .await
            .unwrap();
        assert!(rebuilt.revision > previous.revision);
        assert_eq!(rebuilt.timeline_reset_rev, rebuilt.revision);
        let docs = fixture
            .archive
            .timeline_changes(auth, observed, None)
            .await
            .unwrap();
        assert_eq!(docs.rev, rebuilt.revision);
        assert_eq!(docs.timeline_reset_rev, rebuilt.timeline_reset_rev);
        assert_eq!(
            fixture
                .archive
                .restore_current(fixture.target(), &restore_id)
                .await
                .unwrap(),
            [AGENT]
        );
        let restored_again = fixture
            .archive
            .observation_watermark_with_reset(auth, observed)
            .await
            .unwrap();
        assert_eq!(restored_again, rebuilt);
        previous = rebuilt;
    }
}

// @scenario archive-delete-policy@d26790392da9547e
#[tokio::test]
async fn delete_requires_policy_and_the_owner_and_preserves_the_marker() {
    // AR-04, AR-05, AR-10, AR-13.
    let fixture = Fixture::new().await;
    assert!(matches!(
        fixture
            .archive
            .restore_current(fixture.target(), "restore")
            .await,
        Err(ArchiveError::SessionNotFound)
    ));
    assert!(matches!(
        fixture
            .archive
            .delete_current(fixture.target(), true)
            .await,
        Err(ArchiveError::SessionNotArchived)
    ));
    let original = fixture
        .archive
        .archive_current(fixture.archive_request(false, 600.0), "archive")
        .await
        .unwrap();
    let retry = fixture
        .archive
        .archive_current(fixture.archive_request(false, 30.0), "archive")
        .await
        .unwrap();
    assert_eq!(retry.retention_until, original.retention_until);
    assert_eq!(retry.rows_packed, 0);
    assert!(matches!(
        fixture
            .archive
            .delete_current(fixture.target(), false)
            .await,
        Err(ArchiveError::DeleteDisabled)
    ));
    let wrong_product = ArchiveTarget {
        product: ProductSource {
            product_id: "other-product",
            ..PRODUCT
        },
        ..fixture.target()
    };
    assert!(matches!(
        fixture.archive.delete_current(wrong_product, true).await,
        Err(ArchiveError::SessionNotFound)
    ));
    assert_eq!(
        fixture
            .archive
            .delete_current(fixture.target(), true)
            .await
            .unwrap(),
        [AGENT]
    );
    assert!(matches!(
        fixture.archive.delete_current(fixture.target(), true).await,
        Err(ArchiveError::SessionNotFound)
    ));
    assert!(matches!(
        fixture
            .archive
            .restore_current(fixture.target(), "restore")
            .await,
        Err(ArchiveError::SessionNotFound)
    ));
    for request_id in ["archive", "archive-after-delete"] {
        assert!(matches!(
            fixture
                .archive
                .archive_current(fixture.archive_request(false, 600.0), request_id)
                .await,
            Err(ArchiveError::SessionNotFound)
        ));
    }
    let (owner, cleared): (String, bool) = fixture.inspect.query_row(
        "SELECT product_id, payload IS NULL AND retention_until IS NULL FROM archive_block WHERE session_id = ?1",
        [&fixture.session], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
    assert_eq!(owner, PRODUCT.product_id);
    assert!(cleared);
}

// @scenario archive-purge-current-identity@f5a07613fcdb6d34
// @scenario purged-session-rejects-reuse@a56e125d6bc3b518
// @scenario startup-history-bounded@7858309bde68d74f
#[tokio::test]
async fn expiry_checks_every_block_and_rolls_back_a_refused_clear() {
    let fixture = Fixture::new().await;
    fixture.add_child();
    let archive = &fixture.archive;
    let report = archive
        .archive_current(fixture.archive_request(false, f64::EPSILON), "archive")
        .await
        .unwrap();
    assert_eq!(report.agents, [AGENT, CHILD]);
    let due = report.retention_until.unwrap();
    let payloads = [fixture.stored_payload(AGENT), fixture.stored_payload(CHILD)];
    let set_child_deadline = |deadline| {
        fixture.inspect
            .execute(
                "UPDATE archive_block SET retention_until = ?1 WHERE session_id = ?2 AND agent_id = ?3",
                params![deadline, fixture.session, CHILD],
            )
            .unwrap();
    };
    let stored_deadlines = || {
        fixture
            .inspect
            .prepare(
                "SELECT retention_until FROM archive_block WHERE session_id = ?1 ORDER BY agent_id",
            )
            .unwrap()
            .query_map([&fixture.session], |row| row.get::<_, Option<f64>>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };

    set_child_deadline(due + 3600.0);
    let partial = archive.purge_expired_archives(None).await.unwrap();
    assert_eq!((partial.blocks_cleared, partial.failed_sessions), (0, 0));
    assert_eq!(stored_deadlines(), [Some(due), Some(due + 3600.0)]);
    assert_eq!(
        [fixture.stored_payload(AGENT), fixture.stored_payload(CHILD)],
        payloads
    );

    set_child_deadline(due);
    fixture
        .inspect
        .execute_batch(
            "CREATE TRIGGER refuse_clear BEFORE UPDATE ON archive_block
         WHEN NEW.payload IS NULL AND OLD.agent_id = 'z-child'
         BEGIN SELECT RAISE(IGNORE); END;",
        )
        .unwrap();
    let failed = archive.purge_expired_archives(None).await.unwrap();
    assert_eq!((failed.blocks_cleared, failed.failed_sessions), (0, 1));
    assert_eq!(stored_deadlines(), [Some(due), Some(due)]);
    assert_eq!(
        [fixture.stored_payload(AGENT), fixture.stored_payload(CHILD)],
        payloads
    );

    fixture
        .inspect
        .execute_batch("DROP TRIGGER refuse_clear")
        .unwrap();
    let cleared = archive.purge_expired_archives(None).await.unwrap();
    assert_eq!((cleared.blocks_cleared, cleared.failed_sessions), (2, 0));
    assert_eq!(stored_deadlines(), [None, None]);
    assert!(matches!(
        archive.restore_current(fixture.target(), "restore").await,
        Err(ArchiveError::SessionNotFound)
    ));
}

// @scenario archive-restore-failure-and-legacy@f1ef7c34841eabfb
#[tokio::test]
async fn failed_pack_rolls_back_run_stop_and_retention_purge_hides_deleted_payload() {
    let mut fixture = Fixture::new().await;
    fixture.send("first", request_config("fixture")).await;
    let token = fixture.claim();
    let opened = fixture
        .worker
        .open_run(&fixture.session, AGENT, RUN, &token)
        .unwrap()
        .unwrap();
    fixture
        .inspect
        .execute_batch(
            "CREATE TRIGGER fail_pack BEFORE INSERT ON archive_block BEGIN
        SELECT RAISE(ABORT, 'fixture pack failure'); END;",
        )
        .unwrap();
    assert!(matches!(
        fixture
            .archive
            .archive_current(fixture.archive_request(true, 120.0), "archive")
            .await,
        Err(ArchiveError::Store(StoreError::Backend(_)))
    ));
    assert_eq!(
        fixture.journal_kinds().len(),
        usize::try_from(opened.snapshot.version.journal_seq).unwrap()
    );
    assert!(matches!(
        fixture
            .worker
            .lease_status(&fixture.session, AGENT, &token)
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
    fixture
        .inspect
        .execute_batch("DROP TRIGGER fail_pack;")
        .unwrap();

    // A positive duration below the database clock's representable resolution
    // yields an already due deadline without waiting or changing any host clock.
    fixture
        .archive
        .archive_current(fixture.archive_request(true, f64::EPSILON), "archive")
        .await
        .unwrap();
    let page = fixture.archive.purge_expired_archives(None).await.unwrap();
    assert_eq!(page.blocks_cleared, 1);
    let allowed: bool = fixture
        .inspect
        .query_row("SELECT payload IS NULL FROM archive_block", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert!(allowed);
    assert!(matches!(
        fixture.archive.restore_current(fixture.target(), "restore").await,
        Err(ArchiveError::SessionNotFound)
    ));
}

async fn accept_child_dispatch(
    fixture: &mut Fixture,
    dispatch_rows: &[RunCommitRow],
    delivery: ToolDelivery<'_>,
) -> (LeaseToken, RunVersion, RunVersion) {
    let mut config = request_config("fixture");
    config["subagents"] = json!([{"name": "reader"}]);
    fixture.send("dispatch-input", config).await;
    let token = fixture.claim();
    let opened = fixture
        .worker
        .open_run(&fixture.session, AGENT, RUN, &token)
        .unwrap()
        .unwrap();
    let rows = [
        row(RunRowKind::StepStarted, "dispatch-step", json!({})),
        row(RunRowKind::ModelCall, "dispatch-model", json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "content": "", "tool_calls": [{
                "id": "dispatch-child", "name": "DispatchSubagent",
                "arguments": {"name": "reader", "task_title": "Initial title", "task": "Read the fixture"}
            }]}
        })),
    ];
    let request = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session,
        agent_id: AGENT,
        run_id: RUN,
        lease: &token,
        expected: opened.snapshot.version,
        rows: &rows,
    };
    let RunCommitOutcome::Committed { version, .. } = fixture.worker.commit_run(request).unwrap()
    else {
        panic!("dispatch step must commit")
    };
    let RunCommitOutcome::Committed { version: dispatched, .. } = fixture
        .worker
        .commit_run_with_delivery(
            RunCommit { expected: version, rows: dispatch_rows, ..request },
            delivery,
        )
        .unwrap()
    else {
        panic!("dispatch and its delivery must commit")
    };
    (token, version, dispatched)
}

fn child_dispatch() -> ([RunCommitRow; 1], ToolDeliveryAction) {
    let rows = [row(RunRowKind::ToolDispatched, "dispatch-trigger", json!({
        "call_id": "dispatch-child", "arguments": {}, "allow_basis": {}
    }))];
    let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "reader".into(),
        agent_name: None,
        title: Some("Initial title".into()),
        task: "Read the fixture".into(),
        config: json!({"model": {"name": "fixture"}}).as_object().unwrap().clone(),
        permission: ChildPermission::Inherit,
        background: Vec::new(),
        workspaces: None,
    });
    (rows, action)
}

// @scenario delivery-pump-stop-recovery@556779d0f9006ede
// @scenario archive-intake-lock-order@029a486fad293ea1
// @proves AR-02 AR-08 IB-03 SA-02
// @scenario archive-pending-child-result@d0302ffc2bee24bf
#[tokio::test]
async fn archive_preserves_delivery_identity_and_quiets_only_the_effective_wake() {
    let mut fixture = Fixture::new().await;
    let (dispatch_rows, action) = child_dispatch();
    let delivery = ToolDelivery {
        dispatch_source_key: &dispatch_rows[0].source_key,
        action: &action,
    };
    let (token, version, dispatched) = accept_child_dispatch(&mut fixture, &dispatch_rows, delivery).await;
    let request = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session,
        agent_id: AGENT,
        run_id: RUN,
        lease: &token,
        expected: version,
        rows: &dispatch_rows,
    };
    let DeliveryEffect::Applied { agent_id: child, inbox: Some(_), .. } =
        apply_only_delivery(&mut fixture.worker)
    else {
        panic!("delivery must create the child and its initial input")
    };
    let RunCommitOutcome::Committed { version: parent_end, .. } = fixture.worker.commit_run(RunCommit {
        expected: dispatched,
        rows: &[
            row(RunRowKind::ToolEnded, "dispatch-result", json!({
                "call_id": "dispatch-child", "outcome": "completed",
                "message": {"role": "tool",
                    "content": json!({"agent_id": child, "status": "dispatched"}).to_string(),
                    "tool_call_id": "dispatch-child", "tool_name": "DispatchSubagent", "is_error": false}
            })),
            row(RunRowKind::StepEnded, "dispatch-step-end", json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, "dispatch-run-end", completed_run()),
        ],
        ..request
    }).unwrap() else {
        panic!("parent run must complete before packing")
    };
    let child_lease = fixture.worker.acquire_lease(&fixture.session, &child, "worker").unwrap().unwrap().token;
    let opened = fixture.worker.open_run(&fixture.session, &child, CHILD_RUN, &child_lease).unwrap().unwrap();
    assert!(matches!(fixture.worker.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session, agent_id: &child, run_id: CHILD_RUN,
        lease: &child_lease, expected: opened.snapshot.version,
        rows: &[
            row(RunRowKind::StepStarted, "reader-step", json!({})),
            row(RunRowKind::ModelCall, "reader-model", json!({"outcome": "completed", "attempts": 1,
                "retries": [], "message": {"role": "assistant", "content": "done", "tool_calls": []}})),
            row(RunRowKind::StepEnded, "reader-step-end", json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, "reader-run-end", completed_run()),
        ],
    }).unwrap(), RunCommitOutcome::Committed { .. }));
    let due = fixture.worker.due_deliveries(
        fixture.worker.delivery_scan_boundary().unwrap(), None, 2,
    ).unwrap();
    let [result] = due.as_slice() else { panic!("expected one pending child result") };
    assert!(matches!(
        fixture.archive.archive_current(fixture.archive_request(false, 120.0), "archive").await,
        Err(ArchiveError::CurrentBlocked {
            activity: "idle", pending_block_count: 0, queued_input_count: 0,
        })
    ));
    let after_refusal = fixture.worker.due_deliveries(
        fixture.worker.delivery_scan_boundary().unwrap(), None, 2,
    ).unwrap();
    assert_eq!(after_refusal.len(), 1);
    assert_eq!(after_refusal[0].delivery_id, result.delivery_id);
    let DeliveryEffect::Applied { agent_id, inbox: Some(result), .. } =
        apply_only_delivery(&mut fixture.worker)
    else {
        panic!("child result must be delivered before archive admission")
    };
    assert_eq!(agent_id, AGENT);
    let MessageAdmission::Delivered(receipt) = result.admission else {
        panic!("expected a new inbox receipt")
    };

    let snapshot_inbox = || fixture.inspect.query_row(
        "SELECT arrival, received_at, request_id, origin, wake, requested_wake
         FROM inbox WHERE session_id = ?1 AND agent_id = ?2",
        params![fixture.session, AGENT],
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?, row.get::<_, String>(2)?,
                  row.get::<_, String>(3)?, row.get::<_, bool>(4)?, row.get::<_, Option<bool>>(5)?)),
    ).unwrap();
    let snapshot_digests = || fixture.inspect.prepare(
        "SELECT agent_id, seq, source_key, type, delivery_digest, content_digest FROM journal
         WHERE session_id = ?1 AND delivery_digest IS NOT NULL ORDER BY agent_id, seq",
    ).unwrap().query_map([&fixture.session], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?,
        row.get::<_, String>(2)?, row.get::<_, String>(3)?, row.get::<_, String>(4)?, row.get::<_, String>(5)?)),
    ).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    let child_identity = || fixture.inspect.query_row(
        "SELECT parent_agent_id, parent_call_id, definition_name, task_title, creation_state, metadata
         FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
        params![fixture.session, child],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
                  row.get::<_, String>(3)?, row.get::<_, String>(4)?, row.get::<_, String>(5)?)),
    ).unwrap();
    let before = snapshot_inbox();
    assert_eq!((before.0, before.1), (receipt.arrival, receipt.received_at));
    assert_eq!(serde_json::from_str::<Value>(&before.3).unwrap(), json!({"agent_id": child}));
    assert!(before.4);
    let digests = snapshot_digests();
    assert_eq!(digests.iter().map(|row| row.3.as_str()).collect::<Vec<_>>(), ["input.received", "tool.dispatched"]);
    assert!(digests.iter().all(|row| row.4.len() == 64 && row.5.len() == 16));
    let identity = child_identity();
    assert_eq!((&*identity.0, &*identity.1, &*identity.2, &*identity.3, &*identity.4),
        (AGENT, "dispatch-child", "reader", "Initial title", "created"));

    assert!(matches!(
        fixture.archive.archive_current(fixture.archive_request(false, 120.0), "archive").await,
        Err(ArchiveError::CurrentBlocked {
            activity: "idle", pending_block_count: 0, queued_input_count: 1,
        })
    ));
    assert_eq!(snapshot_inbox(), before);
    for cycle in 0..2 {
        let archive_id = format!("archive-close-{cycle}");
        let restore_id = format!("restore-{cycle}");
        fixture.archive.archive_current(fixture.archive_request(true, 120.0), &archive_id).await.unwrap();
        fixture.archive.restore_current(fixture.target(), &restore_id).await.unwrap();
        let after = snapshot_inbox();
        assert_eq!((after.0, after.1, &after.2, &after.3), (before.0, before.1, &before.2, &before.3));
        assert!(!after.4);
        assert_eq!(after.5, Some(true));
        assert_eq!(snapshot_digests(), digests);
        assert_eq!(child_identity(), identity);
        assert_eq!(
            fixture
                .worker
                .confirm_run_with_delivery(request, delivery)
                .unwrap()
                .map(|receipt| receipt.version),
            Some(dispatched)
        );
        assert!(fixture.archive.wake_target(&fixture.session, AGENT).await.unwrap().is_none());
    }

    let ForkOutcome::Forked { session_id, .. } = fixture.archive.fork_session(SessionFork {
        product: PRODUCT, source_session_id: &fixture.session,
        request_id: "fork-delivery", checkpoint_id: &format!("cp-{}", parent_end.journal_seq),
    }).await.unwrap() else {
        panic!("expected a fork of the restored prefix")
    };
    let (digest, historical_child, imported, live_children): (String, String, bool, i64) = fixture.inspect.query_row(
        "SELECT delivery_digest, content ->> '$.child_agent_id', imported,
             (SELECT count(*) FROM view_agent WHERE session_id = ?1 AND parent_agent_id IS NOT NULL)
         FROM journal WHERE session_id = ?1 AND source_key = 'dispatch-trigger'",
        [&session_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    ).unwrap();
    let original_digest = digests.iter().find(|row| row.2 == "dispatch-trigger").unwrap();
    assert_eq!((digest, historical_child, imported, live_children), (original_digest.4.clone(), child, true, 0));
}

// @scenario subagent-agent-name@a589833aba8352e3
// @proves BL-30 SA-02 AR-02
#[tokio::test]
async fn a_child_keeps_its_agent_name_through_the_parent_run_and_an_archive_restore_cycle() {
    let mut fixture = Fixture::new().await;
    let (dispatch_rows, mut action) = child_dispatch();
    // BL-30: the dispatch declares the child's own name next to its template.
    if let ToolDeliveryAction::CreateSubagent(dispatch) = &mut action {
        dispatch.agent_name = Some("🛠️ 修复-①".into());
    }
    let delivery = ToolDelivery {
        dispatch_source_key: &dispatch_rows[0].source_key,
        action: &action,
    };
    let (token, version, dispatched) = accept_child_dispatch(&mut fixture, &dispatch_rows, delivery).await;
    let DeliveryEffect::Applied { agent_id: child, inbox: Some(_), .. } =
        apply_only_delivery(&mut fixture.worker)
    else {
        panic!("delivery must create the child and its initial input")
    };
    let named = |fixture: &Fixture| -> (Option<String>, Option<String>) {
        fixture.inspect.query_row(
            "SELECT definition_name, agent_name FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
            params![fixture.session, child],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap()
    };
    // The template name and the agent name are two different words on one row.
    assert_eq!(named(&fixture), (Some("reader".into()), Some("🛠️ 修复-①".into())));
    let request = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session,
        agent_id: AGENT,
        run_id: RUN,
        lease: &token,
        expected: version,
        rows: &dispatch_rows,
    };
    let RunCommitOutcome::Committed { version: parent_end, .. } = fixture.worker.commit_run(RunCommit {
        expected: dispatched,
        rows: &[
            row(RunRowKind::ToolEnded, "dispatch-result", json!({
                "call_id": "dispatch-child", "outcome": "completed",
                "message": {"role": "tool",
                    "content": json!({"agent_id": child, "status": "dispatched"}).to_string(),
                    "tool_call_id": "dispatch-child", "tool_name": "DispatchSubagent", "is_error": false}
            })),
            row(RunRowKind::StepEnded, "dispatch-step-end", json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, "dispatch-run-end", completed_run()),
        ],
        ..request
    }).unwrap() else {
        panic!("parent run must complete before packing")
    };
    fixture.archive.archive_current(fixture.archive_request(true, 120.0), "archive-named").await.unwrap();
    assert!(fixture.inspect.query_row(
        "SELECT count(*) FROM view_agent WHERE session_id = ?1", params![fixture.session],
        |row| row.get::<_, i64>(0)).unwrap() == 0);
    fixture.archive.restore_current(fixture.target(), "restore-named").await.unwrap();
    // BL-30: the name is rebuilt from the child's session.created, byte for byte.
    assert_eq!(named(&fixture), (Some("reader".into()), Some("🛠️ 修复-①".into())));
    let created: String = fixture.inspect.query_row(
        "SELECT content FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND type = 'session.created'",
        params![fixture.session, child], |row| row.get(0)).unwrap();
    assert_eq!(serde_json::from_str::<Value>(&created).unwrap()["agent_name"], "🛠️ 修复-①");
    let _ = parent_end;
}

// @scenario compaction-archive-directory@6f498b67eb099e9d
// @proves CP-20
#[tokio::test]
async fn child_compaction_stays_local_during_and_after_parent_run_and_fork_restore() {
    let mut fixture = Fixture::new().await;
    let (dispatch_rows, mut action) = child_dispatch();
    let ToolDeliveryAction::CreateSubagent(child_config) = &mut action else {
        unreachable!();
    };
    child_config.background = vec![json!({"role": "user", "content": "Earlier child history"})];
    let delivery = ToolDelivery { dispatch_source_key: &dispatch_rows[0].source_key, action: &action };
    let (token, _, dispatched) = accept_child_dispatch(&mut fixture, &dispatch_rows, delivery).await;
    let DeliveryEffect::Applied { agent_id: child, .. } = apply_only_delivery(&mut fixture.worker)
    else { panic!("expected a child") };
    let parent = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session,
        agent_id: AGENT,
        run_id: RUN,
        lease: &token,
        expected: dispatched,
        rows: &[
            row(RunRowKind::ToolEnded, "dispatch-result", json!({
                "call_id": "dispatch-child", "outcome": "completed",
                "message": {"role": "tool", "content": "child started", "tool_call_id": "dispatch-child",
                    "tool_name": "DispatchSubagent", "is_error": false}
            })),
            row(RunRowKind::StepEnded, "dispatch-step-end", json!({"outcome": "completed"})),
        ],
    };
    let RunCommitOutcome::Committed { version: closed_step, .. } = fixture.worker.commit_run(parent).unwrap()
    else { panic!("expected the dispatch step to finish") };
    let parent = RunCommit {
        expected: closed_step,
        rows: &[
            row(RunRowKind::StepStarted, "parent-answer-step", json!({})),
            row(RunRowKind::ModelCall, "parent-answer", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "usage": {"prompt_tokens": 16, "completion_tokens": 5},
                "context_archive_seq": 0,
                "message": {"role": "assistant", "content": "Parent answer", "tool_calls": []}
            })),
        ],
        ..parent
    };
    let RunCommitOutcome::Committed { version: answered, .. } = fixture.worker.commit_run(parent).unwrap()
    else { panic!("expected the parent answer") };
    let target = ObserveTarget { session_id: &fixture.session, agent_id: AGENT };
    let before = fixture.archive.context_with_wire(PRODUCT, target).await.unwrap();
    assert_eq!(before.wire_source().unwrap().usage_baseline(), Some(21));

    let child_lease = fixture.worker.acquire_lease(&fixture.session, &child, "worker").unwrap().unwrap().token;
    let opened = fixture.worker.open_run(&fixture.session, &child, CHILD_RUN, &child_lease).unwrap().unwrap();
    let child_compaction = commit_context_compaction(&fixture, CompactionScope {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session,
        agent_id: &child,
        run_id: CHILD_RUN,
        lease: &child_lease,
        expected: opened.snapshot.version,
        step: 0,
    }, 0, completed_context_compaction(opened.snapshot.context_coordinates[1], "Child handoff")).await;

    let local = fixture.archive.read_compaction_archives(
        PRODUCT.product_id, &fixture.session, &child, CHILD_RUN, 50,
    ).await.unwrap();
    assert_eq!(local.latest_seq, child_compaction.version.journal_seq);
    assert_eq!(local.entries.len(), 1);

    let running = fixture.archive.context_with_wire(PRODUCT, target).await.unwrap();
    let wire = running.wire_source().unwrap();
    assert!(wire.compaction_archives.entries.is_empty());
    assert_eq!(wire.usage_baseline(), Some(21));

    let RunCommitOutcome::Committed { version: ended, .. } = fixture.worker.commit_run(RunCommit {
        expected: answered,
        rows: &[
            row(RunRowKind::StepEnded, "parent-answer-step-end", json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, "parent-end", completed_run()),
        ],
        ..parent
    }).unwrap() else { panic!("expected the parent to finish") };
    let idle = fixture.archive.context_with_wire(PRODUCT, target).await.unwrap();
    let wire = idle.wire_source().unwrap();
    assert_eq!(wire.compaction_archives.latest_seq, 0);
    assert_eq!(wire.usage_baseline(), Some(21));
    assert!(wire.compaction_archives.entries.is_empty());

    let ForkOutcome::Forked { session_id, .. } = fixture.archive.fork_session(SessionFork {
        product: PRODUCT,
        source_session_id: &fixture.session,
        request_id: "fork-child-archive",
        checkpoint_id: &format!("cp-{}", ended.journal_seq),
    }).await.unwrap() else { panic!("expected a fork") };
    let forked = ObserveTarget { session_id: &session_id, agent_id: AGENT };
    let archive_target = ArchiveTarget { product: PRODUCT, session_id: &session_id };
    let fork_context = fixture.archive.context_with_wire(PRODUCT, forked).await.unwrap();
    assert!(fork_context.wire_source().unwrap().compaction_archives.entries.is_empty());
    fixture.archive.archive_current(ArchiveSession {
        target: archive_target, close_active: false, retention_seconds: 120.0, holder: "archive-node",
    }, "archive-fork").await.unwrap();
    fixture.archive.restore_current(archive_target, "restore-fork").await.unwrap();
    let restored = fixture.archive.context_with_wire(PRODUCT, forked).await.unwrap();
    assert!(restored.wire_source().unwrap().compaction_archives.entries.is_empty());
}

// @scenario archive-admission-races@47e3300a8c23bb20
// @scenario delivery-crash-points@c65cf428a73925a5
// @scenario process-registry-edges@532e2dcdfa75c28b
// @proves AR-01 AR-12 AR-15 BP-05 O-03 O-04
// @scenario archive-close-active@331eb0ca38137d13
#[tokio::test]
async fn archive_settles_deliveries_and_abandons_processes_under_one_write_lock() {
    let mut fixture = Fixture::new().await;
    let record_process = |fixture: &Fixture, agent: &str, id: &str| {
        fixture.inspect.execute(
            "INSERT INTO background_process (session_id, agent_id, process_id, call_id, device_id,
                                             stable_device_id, runtime_instance_id, note, registered_at, product_id)
             VALUES (?1, ?2, ?3, ?4, 'offline-fixture', 'stable-device', ?5, ?3, 1.0, ?6)",
            params![fixture.session, agent, id, format!("launch-{agent}-{id}"),
                    (agent == AGENT).then_some("original-runtime"), PRODUCT.product_id],
        ).unwrap();
    };
    record_process(&fixture, AGENT, "process-000");
    assert!(matches!(
        fixture.archive.archive_current(fixture.archive_request(false, 120.0), "archive-idle").await,
        Err(ArchiveError::CurrentBlocked {
            activity: "idle", pending_block_count: 0, queued_input_count: 0,
        })
    ));
    assert_eq!(
        fixture.inspect.query_row(
            "SELECT process_id FROM background_process WHERE session_id = ?1 AND agent_id = ?2",
            params![fixture.session, AGENT],
            |row| row.get::<_, String>(0),
        ).unwrap(),
        "process-000"
    );

    fixture.start_child();
    for index in 1..100 {
        record_process(&fixture, AGENT, &format!("process-{index:03}"));
    }
    record_process(&fixture, CHILD, "process-000");
    let (dispatch_rows, action) = child_dispatch();
    accept_child_dispatch(&mut fixture, &dispatch_rows, ToolDelivery {
        dispatch_source_key: &dispatch_rows[0].source_key,
        action: &action,
    }).await;
    let child = child_agent_id_for(&fixture.session, "dispatch-child").unwrap();
    let stop = fixture.archive.enqueue_subagent_stop(QueueSubagentStop {
        product: PRODUCT,
        session_id: &fixture.session,
        child_agent_id: CHILD,
    }).await.unwrap().unwrap();
    let stop_claim = fixture.worker.claim_delivery(&stop).unwrap().unwrap();
    let counts = || fixture.inspect.query_row(
        "SELECT (SELECT count(*) FROM delivery_outbox), (SELECT count(*) FROM background_process),
                (SELECT count(*) FROM journal WHERE type = 'run.ended'),
                (SELECT count(*) FROM view_agent WHERE creation_state = 'dispatched'),
                (SELECT count(*) FROM lease), (SELECT count(*) FROM archive_block)",
        [],
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?,
                  row.get::<_, i64>(3)?, row.get::<_, i64>(4)?, row.get::<_, i64>(5)?)),
    ).unwrap();
    assert_eq!(counts(), (2, 101, 0, 1, 2, 0));
    assert!(matches!(
        fixture.archive.archive_current(fixture.archive_request(false, 120.0), "archive-activity").await,
        Err(ArchiveError::CurrentBlocked { activity: "running", .. })
    ));
    assert_eq!(counts(), (2, 101, 0, 1, 2, 0));
    fixture.inspect.execute_batch(
        "CREATE TRIGGER fail_archive BEFORE INSERT ON archive_block WHEN NEW.agent_id = 'z-child'
         BEGIN SELECT RAISE(ABORT, 'fixture pack failure'); END;",
    ).unwrap();
    let close = fixture.archive_request(true, 120.0);
    assert!(matches!(
        fixture.archive.archive_current(close, "archive-activity").await,
        Err(ArchiveError::Store(StoreError::Backend(_)))
    ));
    assert_eq!(counts(), (2, 101, 0, 1, 2, 0));
    fixture.inspect.execute_batch("DROP TRIGGER fail_archive").unwrap();

    let packed = fixture.archive.archive_current(close, "archive-activity").await.unwrap();
    assert_eq!(packed.abandoned_processes.len(), 101);
    for identity in &packed.abandoned_processes {
        let key = &identity.key;
        assert_eq!(key.session_id, fixture.session);
        assert_eq!(identity.call_id, format!("launch-{}-{}", key.agent_id, key.process_id));
        assert_eq!(identity.device_id, "offline-fixture");
        assert_eq!(identity.stable_device_id.as_deref(), Some("stable-device"));
        assert_eq!(identity.runtime_instance_id.as_deref(), (key.agent_id == AGENT).then_some("original-runtime"));
    }
    let replay = fixture.archive.archive_current(close, "archive-activity").await.unwrap();
    assert_eq!(replay.retention_until, packed.retention_until);
    assert!(replay.abandoned_processes.is_empty());
    assert!(replay.stopped.is_empty());
    assert_eq!(packed.agents, [child.as_str(), AGENT, CHILD]);
    let stopped: Vec<_> = packed.stopped.iter().map(|run| (run.agent_id.as_str(), run.run_id.as_str())).collect();
    assert_eq!(stopped, [(AGENT, RUN), (CHILD, CHILD_RUN)]);
    assert_eq!(counts(), (0, 0, 0, 0, 0, 3));
    assert_eq!(fixture.worker.apply_delivery(&stop_claim, "fixture-pump").unwrap(), DeliveryEffect::NotClaimed);
    fixture.archive.restore_current(fixture.target(), "restore-activity").await.unwrap();
    let fields: String = fixture.inspect.query_row(
        "SELECT content FROM journal WHERE product_id = ?1 AND session_id = ?2
         AND agent_id = ?3 AND type = 'session.archived'",
        params![PRODUCT.product_id, fixture.session, AGENT],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(serde_json::from_str::<Value>(&fields).unwrap()["close_active"], true);
    assert_eq!(counts(), (0, 0, 2, 0, 0, 0));
    let deliveries: Vec<(String, String, String, bool, bool)> = fixture.inspect.prepare(
        "SELECT agent_id, kind, origin ->> '$.agent_id', wake, requested_wake
         FROM inbox WHERE session_id = ?1 ORDER BY arrival",
    ).unwrap().query_map([&fixture.session], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)))
        .unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(deliveries, [
        (child.clone(), "user_message".into(), AGENT.into(), false, true),
        (AGENT.into(), "subagent_result".into(), CHILD.into(), false, true),
    ]);
    assert!(fixture.archive.wake_targets(&[
            WakeLookup { product_id: PRODUCT.product_id, session_id: &fixture.session, agent_id: AGENT },
            WakeLookup { product_id: PRODUCT.product_id, session_id: &fixture.session, agent_id: &child },
        ]).await.unwrap().is_empty());
}

fn completed_run() -> Value {
    json!({"outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "done"}})
}

fn apply_only_delivery(store: &mut SqliteStore) -> DeliveryEffect {
    let due = store.due_deliveries(store.delivery_scan_boundary().unwrap(), None, 2).unwrap();
    let [candidate] = due.as_slice() else { panic!("expected one accepted delivery") };
    let claim = store.claim_delivery(&candidate.delivery_id).unwrap().unwrap();
    store.apply_delivery(&claim, "worker").unwrap()
}

// @scenario archive-restore-failure-and-legacy@f1ef7c34841eabfb
#[tokio::test]
async fn current_restore_reads_legacy_plain_text_and_refuses_a_bundle_without_receipt_times() {
    let fixture = Fixture::new().await;
    let (arrival, received_at) = fixture.send("legacy", request_config("fixture")).await;
    let compact_config = serde_json::Map::new();
    let compact = PreparedUserMessage {
        product: PRODUCT,
        session_id: &fixture.session,
        agent_id: AGENT,
        request_id: "legacy-compact",
        body: "Compact without adding this message to the context",
        title: None,
        config: &compact_config,
        metadata: None,
    };
    let (_, scheduled) = fixture
        .archive
        .submit_pending_compaction(compact, PendingCompactionConfig::Inherited, None)
        .await
        .unwrap();
    let MessageAdmission::Delivered(compact_receipt) = scheduled.admission else {
        panic!("expected a new compaction request");
    };
    fixture
        .archive
        .archive_current(fixture.archive_request(true, 120.0), "archive")
        .await
        .unwrap();

    // Older SQLite archives stored raw inbox INTEGER flags in plain JSON and
    // may omit the compaction flags. Those shapes still decode. The receipt
    // time, however, now lives on the inbox row itself: a bundle that carries
    // none for an item cannot be restored, because there is no separate
    // receipt to hold it and the row refuses a missing time.
    let payload = fixture.stored_payload(AGENT);
    let mut json_bytes = Vec::new();
    GzDecoder::new(&payload[8..])
        .read_to_end(&mut json_bytes)
        .unwrap();
    let mut legacy: Value = serde_json::from_slice(&json_bytes).unwrap();
    let [ordinary, manual] = legacy["inbox"].as_array_mut().unwrap().as_mut_slice() else {
        panic!("expected both pending requests in the archive");
    };
    assert_eq!(ordinary["arrival"], arrival);
    assert_eq!(manual["arrival"], compact_receipt.arrival);
    assert_eq!(ordinary["received_at"], received_at);
    assert_eq!(manual["received_at"], compact_receipt.received_at);
    assert_eq!(manual["compaction_intent"], true);
    assert_eq!(manual["into_model_input"], false);
    ordinary["wake"] = json!(1);
    for field in [
        "compaction_intent",
        "into_model_input",
        "origin",
        "requested_wake",
    ] {
        ordinary.as_object_mut().unwrap().remove(field);
    }
    manual["wake"] = json!(1);
    manual["compaction_intent"] = json!(1);
    manual["into_model_input"] = json!(0);
    manual["origin"] = Value::Null;
    manual["requested_wake"] = Value::Null;
    for fact in legacy["rows"].as_array_mut().unwrap() {
        let fields = fact.as_object_mut().unwrap();
        fields.remove("call_id");
        fields.remove("commit_first_seq");
        fields.remove("commit_revision");
        fields.remove("delivery_digest");
    }
    let restorable = legacy.to_string();
    // The variant every older writer produced: no receipt time at all.
    legacy["inbox"][0]
        .as_object_mut()
        .unwrap()
        .remove("received_at");
    let without_time = legacy.to_string();
    let cold = || {
        fixture.inspect.query_row(
            "SELECT (SELECT count(*) FROM archive_block WHERE payload IS NOT NULL AND session_id = ?1),
                    (SELECT count(*) FROM journal) + (SELECT count(*) FROM view_agent)
                  + (SELECT count(*) FROM view_timeline) + (SELECT count(*) FROM view_context)
                  + (SELECT count(*) FROM inbox)",
            [&fixture.session],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        ).unwrap()
    };
    let install = |bytes: &str| {
        fixture
            .inspect
            .execute(
                "UPDATE archive_block SET payload = ?1 WHERE session_id = ?2",
                params![bytes, fixture.session],
            )
            .unwrap()
    };
    install(&without_time);
    assert!(matches!(
        fixture.archive.restore_current(fixture.target(), "restore-legacy").await,
        Err(ArchiveError::Store(StoreError::InconsistentState))
    ));
    // Refused as a whole: the block is untouched and no hot row survived.
    let (cold_blocks, hot): (i64, i64) = cold();
    assert_eq!((cold_blocks, hot), (1, 0));
    assert!(fixture.journal_kinds().is_empty());

    install(&restorable);
    assert_eq!(
        fixture
            .archive
            .restore_current(fixture.target(), "restore-legacy")
            .await
            .unwrap(),
        [AGENT]
    );
    assert_eq!(
        fixture.archive.restore_current(fixture.target(), "restore-legacy").await.unwrap(),
        [AGENT]
    );
    let input: (i64, bool, f64, String, bool, bool) = fixture
        .inspect
        .query_row(
            "SELECT arrival, wake, received_at, body, compaction_intent, into_model_input
             FROM inbox WHERE request_id = 'legacy'",
            [],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(
        input,
        (arrival, true, received_at, "legacy".to_owned(), false, true)
    );
    let compact_time: f64 = fixture
        .inspect
        .query_row(
            "SELECT received_at FROM inbox WHERE request_id = 'legacy-compact'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(compact_time, compact_receipt.received_at);
    assert_eq!(
        fixture
            .archive
            .submit_pending_compaction(compact, PendingCompactionConfig::Inherited, None)
            .await
            .unwrap()
            .1
            .admission,
        MessageAdmission::AlreadyDelivered(compact_receipt)
    );
    assert_eq!(
        fixture.journal_kinds(),
        ["session.created", "session.archived", "session.restored"]
    );
    let optional_fields: i64 = fixture.inspect.query_row(
        "SELECT (SELECT count(*) FROM journal WHERE delivery_digest IS NOT NULL)
              + (SELECT count(*) FROM inbox WHERE origin IS NOT NULL OR requested_wake IS NOT NULL)",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(optional_fields, 0);
    // The block was consumed by the successful restore, not left behind.
    assert_eq!(cold().0, 0);
}

// @scenario archive-restore-failure-and-legacy@f1ef7c34841eabfb
#[tokio::test]
async fn corrupt_second_block_rolls_back_restoration_of_the_entire_session() {
    let fixture = Fixture::new().await;
    fixture.add_child();
    fixture.send("pending", request_config("fixture")).await;
    let report = fixture
        .archive
        .archive_current(fixture.archive_request(true, 120.0), "archive")
        .await
        .unwrap();
    assert_eq!(report.agents, [AGENT, CHILD]);
    let original = fixture.stored_payload(CHILD);
    let truncated = &original[..original.len() - 1];
    fixture
        .inspect
        .execute(
            "UPDATE archive_block SET payload = ?1 WHERE session_id = ?2 AND agent_id = ?3",
            params![truncated, fixture.session, CHILD],
        )
        .unwrap();
    assert!(matches!(
        fixture.archive.restore_current(fixture.target(), "restore").await,
        Err(ArchiveError::Store(StoreError::InconsistentState))
    ));
    let (cold, hot): (i64, i64) = fixture
        .inspect
        .query_row(
            "SELECT (SELECT count(*) FROM archive_block WHERE payload IS NOT NULL),
                (SELECT count(*) FROM journal) + (SELECT count(*) FROM view_agent)
              + (SELECT count(*) FROM view_timeline) + (SELECT count(*) FROM view_context)
              + (SELECT count(*) FROM inbox)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((cold, hot), (2, 0));
    fixture
        .inspect
        .execute(
            "UPDATE archive_block SET payload = ?1 WHERE session_id = ?2 AND agent_id = ?3",
            params![original, fixture.session, CHILD],
        )
        .unwrap();
    assert_eq!(
        fixture
            .archive
            .restore_current(fixture.target(), "restore")
            .await
            .unwrap(),
        [AGENT, CHILD]
    );
}

#[tokio::test]
async fn fork_boundary_survives_archive_and_respects_rewind() {
    let mut fixture = Fixture::new().await;
    fixture.send("source", request_config("fixture")).await;
    let token = fixture.claim();
    fixture
        .worker
        .open_run(&fixture.session, AGENT, RUN, &token)
        .unwrap()
        .unwrap();
    let StopOutcome::Accepted { version, .. } = fixture
        .worker
        .stop_agent(StopAgent {
            product: PRODUCT,
            session_id: &fixture.session,
            agent_id: AGENT,
            holder: "fixture-node",
        })
        .unwrap()
    else {
        panic!("source Run must have a terminal boundary")
    };
    let fork_product = ProductSource {
        product_auth_version: 3,
        product_key_version: 4,
        ..PRODUCT
    };
    fixture
        .inspect
        .execute(
            "UPDATE products SET product_auth_version = ?2, product_key_version = ?3 WHERE id = ?1",
            params![
                fork_product.product_id,
                fork_product.product_auth_version,
                fork_product.product_key_version
            ],
        )
        .unwrap();
    let checkpoint_id = format!("cp-{}", version.journal_seq);
    let ForkOutcome::Forked { session_id, .. } = fixture
        .archive
        .fork_session(SessionFork {
            product: fork_product,
            source_session_id: &fixture.session,
            request_id: "fork",
            checkpoint_id: &checkpoint_id,
        })
        .await
        .unwrap()
    else {
        panic!("fixture must produce a new fork")
    };
    let target = ArchiveTarget {
        product: fork_product,
        session_id: &session_id,
    };
    fixture
        .archive
        .archive_current(ArchiveSession {
            target,
            close_active: false,
            retention_seconds: 120.0,
            holder: "fixture-node",
        }, "archive")
        .await
        .unwrap();
    fixture.archive.restore_current(target, "restore").await.unwrap();

    let (config_seq, copied_source, fork_seq, imported): (i64, String, i64, bool) = fixture
        .inspect
        .query_row(
            "SELECT a.config_seq, a.source_principal, j.seq, j.imported
         FROM view_agent AS a JOIN journal AS j USING (session_id, agent_id)
         WHERE a.session_id = ?1 AND j.type = 'session.forked'",
            [&session_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    let copied: Value = serde_json::from_str(&copied_source).unwrap();
    assert_eq!(
        copied,
        json!({"product_id": PRODUCT.product_id, "product_auth_version": "2", "product_key_version": "3"})
    );
    assert_eq!(u64::try_from(fork_seq).unwrap(), version.journal_seq + 1);
    assert!(!imported);
    let bound_to_retired_claims = fixture
        .archive
        .config_provenance(ConfigProvenanceScope {
            session_id: &session_id,
            agent_id: AGENT,
            product_id: PRODUCT.product_id,
            config_seq: NonZeroU64::try_from(u64::try_from(config_seq).unwrap()).unwrap(),
        })
        .await
        .unwrap();
    assert_eq!(bound_to_retired_claims, None);

    let observe = ObserveTarget {
        session_id: &session_id,
        agent_id: AGENT,
    };
    let context = fixture
        .archive
        .context(fork_product, observe)
        .await
        .unwrap();
    let source = fixture.archive.context(fork_product, fixture.observed_target()).await.unwrap();
    let mut fork_entries = context.wire_entries();
    for entry in source.wire_entries() {
        assert_eq!(fork_entries.next(), Some(entry));
    }
    let reminder = fork_entries.next().unwrap().1;
    assert_eq!(reminder["kind"], "agent_fork");
    assert_eq!(reminder["payload"]["session_id"], session_id);
    assert!(fork_entries.next().is_none());

    let timeline = fixture
        .archive
        .timeline(
            fork_product,
            observe,
            TimelineSelection::Page {
                runs: 20,
                before: None,
                expand_recent: 20,
            },
        )
        .await
        .unwrap()
        .into_json();
    let divider = timeline["runs"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|run| run["items"].as_array().into_iter().flatten())
        .find(|entry| entry["kind"] == "session.forked")
        .unwrap();
    assert_eq!(divider["payload"]["source_session_id"], fixture.session);
    assert_eq!(divider["payload"]["checkpoint_id"], checkpoint_id);
    assert_eq!(divider["payload"]["copied_through_seq"], version.journal_seq);

    fixture
        .archive
        .rewind_session(SessionRewind {
            product: fork_product,
            session_id: &session_id,
            request_id: "rewind",
            checkpoint_id: "cp-0",
        })
        .await
        .unwrap();
    let context = fixture
        .archive
        .context(fork_product, observe)
        .await
        .unwrap();
    assert_eq!(context.wire_entries().len(), 0);
}

// @scenario session-metadata@429f1bb77eec946e
#[tokio::test]
async fn rewind_to_creation_and_restore_preserve_background_and_session_identity() {
    let fixture = Fixture::new().await;
    let metadata = json!({"title": "Original metadata"});
    let background = CreationBackground::new(vec![json!({
        "role": "user", "content": "Earlier context", "origin": "user", "timestamp": 12,
    })])
    .unwrap();
    let SessionAdmission::Created(session_id) = fixture
        .archive
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "background",
                main_agent_id: AGENT,
                metadata: metadata.as_object(),
            },
            background,
        )
        .await
        .unwrap()
    else {
        panic!("fixture must create a new agent")
    };
    let observe = ObserveTarget {
        session_id: &session_id,
        agent_id: AGENT,
    };
    let context = fixture.archive.context(PRODUCT, observe).await.unwrap();
    assert_eq!(context.wire_entries().len(), 1);
    fixture
        .archive
        .rewind_session(SessionRewind {
            product: PRODUCT,
            session_id: &session_id,
            request_id: "rewind-background",
            checkpoint_id: "cp-0",
        })
        .await
        .unwrap();
    let target = ArchiveTarget {
        product: PRODUCT,
        session_id: &session_id,
    };
    fixture
        .archive
        .archive_current(ArchiveSession {
            target,
            close_active: false,
            retention_seconds: 120.0,
            holder: "fixture-node",
        }, "archive")
        .await
        .unwrap();
    assert_eq!(
        fixture.archive.restore_current(target, "restore").await.unwrap(),
        [AGENT]
    );
    let context = fixture.archive.context(PRODUCT, observe).await.unwrap();
    let mut restored = context.wire_entries();
    assert_eq!(restored.next().unwrap().1["content"], "Earlier context");
    assert!(restored.next().is_none());
    let (owner, stored_metadata): (String, String) = fixture
        .inspect
        .query_row(
            "SELECT product_id, metadata FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
            params![session_id, AGENT],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(owner, PRODUCT.product_id);
    assert_eq!(
        serde_json::from_str::<Value>(&stored_metadata).unwrap(),
        metadata
    );
}

// @scenario journal-row-integrity@dc9e4295df2a1895
#[tokio::test]
async fn committed_rows_carry_one_digest_shape_across_archive_and_back() {
    let mut fixture = Fixture::new().await;
    fixture.send("digest-probe", request_config("fixture")).await;
    let lease = fixture.claim();
    let opened = fixture
        .worker
        .open_run(&fixture.session, AGENT, RUN, &lease)
        .unwrap()
        .unwrap();
    let rows = [
        row(RunRowKind::StepStarted, "digest-step", json!({})),
        row(RunRowKind::ModelCall, "digest-model", json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "content": "行内容 with unicode 中文", "tool_calls": []},
        })),
    ];
    let RunCommitOutcome::Committed { .. } = fixture
        .worker
        .commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &fixture.session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &lease,
            expected: opened.snapshot.version,
            rows: &rows,
        })
        .unwrap()
    else {
        panic!("fixture should commit the digest probe rows")
    };
    let original: Vec<(i64, String, String, i64)> = {
        let mut statement = fixture
            .inspect
            .prepare(
                "SELECT seq, content, content_digest, format_version FROM journal
                 WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq",
            )
            .unwrap();
        statement
            .query_map(params![fixture.session, AGENT], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    assert!(original.len() >= 3, "intake and step rows must be committed");
    for (_, content, digest, format) in &original {
        let expected = format!("{:x}", Sha256::digest(content.as_bytes()));
        assert_eq!(digest, &expected[..16], "one digest algorithm for every row");
        assert_eq!(format, &3, "the current journal format version");
    }

    fixture
        .archive
        .archive_current(fixture.archive_request(true, 600.0), "archive")
        .await
        .unwrap();
    fixture.archive.restore_current(fixture.target(), "restore").await.unwrap();
    let restored: Vec<(i64, String, String, i64)> = {
        let mut statement = fixture
            .inspect
            .prepare(
                "SELECT seq, content, content_digest, format_version FROM journal
                 WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq",
            )
            .unwrap();
        statement
            .query_map(params![fixture.session, AGENT], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    let kinds = fixture.journal_kinds();
    assert!(
        kinds.contains(&"session.archived".to_owned())
            && kinds.contains(&"session.restored".to_owned()),
        "the close-active archive appends its own markers: {kinds:?}"
    );
    assert!(
        restored.starts_with(&original),
        "every row packed and restored with its original sequence, content, digest and format"
    );
}

// @proves D-05 D-06 S-05 AR-03
#[tokio::test]
async fn archive_restores_closed_approval_and_wait_without_reviving_the_parked_run() {
    let mut fixture = Fixture::new().await;
    fixture.send("park-for-user", request_config("fixture")).await;
    let lease = fixture.claim();
    let opened = fixture
        .worker
        .open_run(&fixture.session, AGENT, RUN, &lease)
        .unwrap()
        .unwrap();
    let approval = BlockStart::Approval {
        action: ApprovedAction {
            name: "Read".into(),
            title: "Review this action".into(),
            arguments: Default::default(),
            resolved_paths: None,
            resolved_file: None,
            bash_execution: None,
            device_directories: None,
            mcp_execution: None,
        },
        reason: Default::default(),
        reviewer: ApprovalReviewer::User,
        deadline: fixture.archive.block_clock().await.unwrap() + 600.0,
    };
    let wait = BlockStart::Wait(WaitStart::External {
        block: ExternalWaitBlock {
            kind: "question".into(),
            payload: Default::default(),
        timeout_result: None,
        },
        deadline: None,
    });
    let approval_id = approval.id(RUN, "ask");
    let approved_id = approval.id(RUN, "wait");
    let wait_id = wait.id(RUN, "wait");
    let rows = [
        row(RunRowKind::StepStarted, "open-block-step", json!({})),
        row(
            RunRowKind::ModelCall,
            "model-proposes-blocks",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "", "tool_calls": [
                    {"id": "ask", "name": "Read", "arguments": {}},
                    {"id": "wait", "name": "Read", "arguments": {}},
                ]},
            }),
        ),
        approval.row(&approval_id, "ask").unwrap(),
        approval.row(&approved_id, "wait").unwrap(),
    ];
    assert!(matches!(
        fixture
            .worker
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &fixture.session,
                agent_id: AGENT,
                run_id: RUN,
                lease: &lease,
                expected: opened.snapshot.version,
                rows: &rows,
            })
            .unwrap(),
        RunCommitOutcome::Committed { .. }
    ));
    let BlockResolution::Resolved {
        version: approved,
        wake: false,
    } = fixture
        .archive
        .approve(
            BlockTarget {
                product: PRODUCT,
                session_id: &fixture.session,
                agent_id: AGENT,
                block_id: &approved_id,
            },
            ApprovalAnswer::Approved,
        )
        .await
        .unwrap()
    else {
        panic!("the approval must commit under the current lease")
    };
    let BlockStart::Approval { action, .. } = &approval else {
        unreachable!()
    };
    let mut dispatch = action.dispatch_fields();
    dispatch.insert("call_id".into(), json!("wait"));
    dispatch.insert(
        "allow_basis".into(),
        json!({"basis": "approved", "block_id": approved_id}),
    );
    let rows = [
        row(
            RunRowKind::ToolDispatched,
            "dispatch-wait",
            Value::Object(dispatch),
        ),
        wait.row(&wait_id, "wait").unwrap(),
    ];
    assert!(matches!(
        fixture
            .worker
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &fixture.session,
                agent_id: AGENT,
                run_id: RUN,
                lease: &lease,
                expected: approved,
                rows: &rows,
            })
            .unwrap(),
        RunCommitOutcome::Committed { .. }
    ));
    assert_eq!(
        fixture
            .archive
            .suspend_run(BlockRun {
                session_id: &fixture.session,
                agent_id: AGENT,
                run_id: RUN,
                lease: &lease,
            })
            .await
            .unwrap(),
        SuspendOutcome::Parked
    );
    assert!(matches!(
        fixture.archive.archive_current(fixture.archive_request(false, 120.0), "parked-archive").await,
        Err(ArchiveError::CurrentBlocked {
            activity: "running",
            pending_block_count: 2,
            queued_input_count: 0,
        })
    ));

    let stopped = fixture
        .archive
        .stop_agent(StopAgent {
            product: PRODUCT,
            session_id: &fixture.session,
            agent_id: AGENT,
            holder: "fixture-node",
        })
        .await
        .unwrap();
    assert!(matches!(stopped, StopOutcome::Accepted { run_id, wake: false, .. } if run_id == RUN));
    let read_history = || async {
        fixture
            .archive
            .timeline(
                PRODUCT,
                fixture.observed_target(),
                TimelineSelection::Run { run_id: RUN },
            )
            .await
            .unwrap()
            .into_json()
    };
    let hot = read_history().await;
    let tool_payload = |history: &Value, key: &str| {
        history["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["entry_key"] == key)
            .unwrap()["payload"]
            .clone()
    };
    let approval_card = tool_payload(&hot, "tool:ask");
    let wait_card = tool_payload(&hot, "tool:wait");
    assert_eq!(approval_card["approval_request"]["block_id"], approval_id);
    assert_eq!(approval_card["approval_result"]["outcome"], "cancelled");
    assert_eq!(wait_card["approval_result"]["outcome"], "approved");
    assert_eq!(wait_card["wait_request"]["block_id"], wait_id);
    assert_eq!(wait_card["wait_result"]["outcome"], "cancelled");
    let context = context_rows(&fixture.inspect, &fixture.session);
    fixture
        .archive
        .archive_current(fixture.archive_request(false, 120.0), "archive")
        .await
        .unwrap();
    let packed = fixture.stored_payload(AGENT);
    let mut json = Vec::new();
    GzDecoder::new(&packed[8..]).read_to_end(&mut json).unwrap();
    let mut missing_end: Value = serde_json::from_slice(&json).unwrap();
    // Keep coordinates and digests valid while taking away the parked approval's
    // terminal fact. Rebuild must reject the still-open checkpoint.
    let replaced = missing_end["rows"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|fact| fact["type"] == "approval.ended" && fact["call_id"] == "ask")
        .unwrap();
    let digest = format!("{:x}", Sha256::digest(b"{}"));
    replaced["type"] = json!("session.restored");
    replaced["content"] = json!("{}");
    replaced["content_digest"] = json!(&digest[..16]);
    fixture
        .inspect
        .execute(
            "UPDATE archive_block SET payload = ?1 WHERE session_id = ?2",
            params![missing_end.to_string(), fixture.session],
        )
        .unwrap();
    assert!(matches!(
        fixture.archive.restore_current(fixture.target(), "restore").await,
        Err(ArchiveError::Store(StoreError::InconsistentState))
    ));
    assert!(fixture.journal_kinds().is_empty());
    assert!(context_rows(&fixture.inspect, &fixture.session).is_empty());

    fixture
        .inspect
        .execute(
            "UPDATE archive_block SET payload = ?1 WHERE session_id = ?2",
            params![packed, fixture.session],
        )
        .unwrap();
    fixture
        .archive
        .restore_current(fixture.target(), "restore")
        .await
        .unwrap();
    let restored = read_history().await;
    assert_eq!(tool_payload(&restored, "tool:ask"), approval_card);
    assert_eq!(tool_payload(&restored, "tool:wait"), wait_card);
    assert_eq!(
        restored["run"]["payload"]["stop_reason"]["kind"],
        "user_stopped"
    );
    // SV-10: the restored view carries the human-readable reason text, the
    // same shape a live stop commit writes — never the whole reason object.
    let reason: String = fixture
        .inspect
        .query_row(
            "SELECT last_reason FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
            params![fixture.session, AGENT],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        reason,
        restored["run"]["payload"]["stop_reason"]["text"].as_str().unwrap()
    );
    assert_eq!(context_rows(&fixture.inspect, &fixture.session), context);
    let block = |block_id| BlockTarget {
        product: PRODUCT,
        session_id: &fixture.session,
        agent_id: AGENT,
        block_id,
    };
    assert_eq!(
        fixture
            .archive
            .approve(block(&approval_id), ApprovalAnswer::Approved)
            .await
            .unwrap(),
        BlockResolution::AlreadyResolved
    );
    assert_eq!(
        fixture
            .archive
            .resolve(
                block(&wait_id),
                WaitAnswer::Resolved {
                    content: "late reply".into()
                }
            )
            .await
            .unwrap(),
        BlockResolution::AlreadyResolved
    );
    assert!(
        fixture
            .archive
            .wake_target(&fixture.session, AGENT)
            .await
            .unwrap()
            .is_none()
    );
}

// @proves CP-04 CP-06 CP-07 CP-08 CP-18 AR-03 RW-06 F-01
// @scenario compaction-summary-handoff@1181979e82fbeae9
// @scenario folded-context-body-release@10aeae6eca2cd4fe
#[tokio::test]
async fn committed_compaction_rebuilds_the_same_context_after_archive_fork_and_rewind() {
    let mut fixture = Fixture::new().await;
    let background = CreationBackground::new(vec![
        json!({"role": "user", "content": "original prefix"}),
        json!({"role": "user", "content": "same row, retained index"}),
    ])
    .unwrap();
    let SessionAdmission::Created(session) = fixture
        .archive
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "compact-create",
                main_agent_id: AGENT,
                metadata: None,
            },
            background,
        )
        .await
        .unwrap()
    else {
        panic!("fixture must create a new session")
    };
    fixture.session = session;

    fixture.send("before-compact", request_config("fixture")).await;
    let first_lease = fixture.claim();
    let first = fixture
        .worker
        .open_run(&fixture.session, AGENT, RUN, &first_lease)
        .unwrap()
        .unwrap();
    let first_cut = ContextCoordinate { seq: 1, idx: 1 };
    let first_compaction = commit_context_compaction(
        &fixture,
        CompactionScope {
            product_id: PRODUCT.product_id,
            session_id: &fixture.session,
            agent_id: AGENT,
            run_id: RUN,
            lease: &first_lease,
            expected: first.snapshot.version,
            step: 0,
        },
        first.snapshot.compaction.count,
        completed_context_compaction(first_cut, "first summary"),
    )
    .await;
    let first_seq = i64::try_from(first_compaction.version.journal_seq).unwrap();
    let StopOutcome::Accepted {
        version: first_end, ..
    } = fixture
        .worker
        .stop_agent(StopAgent {
            product: PRODUCT,
            session_id: &fixture.session,
            agent_id: AGENT,
            holder: "fixture-node",
        })
        .unwrap()
    else {
        panic!("first Run must have a terminal boundary")
    };
    let first_rows = context_rows(&fixture.inspect, &fixture.session);
    assert_eq!(
        (first_rows[0].seq, first_rows[0].idx, first_rows[0].last_seq),
        (1, 0, first_seq)
    );
    assert_eq!(
        (first_rows[0].state.as_str(), first_rows[0].message.as_ref()),
        ("folded", None)
    );
    assert_eq!(first_rows[1].last_seq, 1);
    assert_eq!(
        first_rows[1].message.as_ref().unwrap()["content"],
        "same row, retained index"
    );

    const NEXT_RUN: &str = "next-compaction-run";
    fixture.send("after-compact", request_config("fixture")).await;
    let next_lease = fixture.claim();
    let next = fixture
        .worker
        .open_run(&fixture.session, AGENT, NEXT_RUN, &next_lease)
        .unwrap()
        .unwrap();
    let next_cut = *next.snapshot.context_coordinates.last().unwrap();
    let scope = CompactionScope {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session,
        agent_id: AGENT,
        run_id: NEXT_RUN,
        lease: &next_lease,
        expected: next.snapshot.version,
        step: 0,
    };
    let second = commit_context_compaction(
        &fixture,
        scope,
        next.snapshot.compaction.count,
        completed_context_compaction(next_cut, "replacement summary"),
    )
    .await;
    let second_seq = i64::try_from(second.version.journal_seq).unwrap();
    let after_success = context_rows(&fixture.inspect, &fixture.session);
    let failed = commit_context_compaction(
        &fixture,
        CompactionScope {
            expected: second.version,
            ..scope
        },
        second.state.count,
        CompactionResult::Failed {
            reason: "model failed".into(),
            model: None,
            usage: None,
        },
    )
    .await;
    assert!(failed.projection.is_none());
    assert_eq!(
        context_rows(&fixture.inspect, &fixture.session),
        after_success
    );
    let StopOutcome::Accepted {
        version: second_end,
        ..
    } = fixture
        .worker
        .stop_agent(StopAgent {
            product: PRODUCT,
            session_id: &fixture.session,
            agent_id: AGENT,
            holder: "fixture-node",
        })
        .unwrap()
    else {
        panic!("second Run must have a terminal boundary")
    };

    let archives = fixture.archive.read_compaction_archives(
        PRODUCT.product_id, &fixture.session, AGENT, NEXT_RUN, 50,
    ).await.unwrap();
    assert_eq!(archives.entries.len(), 2, "failed compactions leave no directory entry");
    assert_eq!(archives.latest_seq, second.version.journal_seq);
    let hot = context_rows(&fixture.inspect, &fixture.session);
    let old_summary = hot
        .iter()
        .find(|entry| entry.key == format!("summary:{first_seq}"))
        .unwrap();
    assert_eq!(
        (
            old_summary.last_seq,
            old_summary.state.as_str(),
            old_summary.message.as_ref()
        ),
        (second_seq, "folded", None)
    );
    assert_eq!(
        hot[0], first_rows[0],
        "already-folded rows keep their original last_seq"
    );
    let target = fixture.observed_target();
    let before = fixture.archive.context(PRODUCT, target).await.unwrap();
    let mut before_entries = before.wire_entries();
    assert_eq!(
        before_entries.next().unwrap().1["content"],
        "replacement summary"
    );
    assert_eq!(before_entries.next().unwrap().1["content"], "after-compact");
    assert_eq!(
        before_entries.next().unwrap().1["kind"],
        "context_compacted"
    );

    fixture
        .archive
        .archive_current(fixture.archive_request(false, 120.0), "archive")
        .await
        .unwrap();
    assert!(context_rows(&fixture.inspect, &fixture.session).is_empty());
    fixture
        .archive
        .restore_current(fixture.target(), "restore")
        .await
        .unwrap();
    assert_eq!(context_rows(&fixture.inspect, &fixture.session), hot);
    let restored_archives = fixture.archive.read_compaction_archives(
        PRODUCT.product_id, &fixture.session, AGENT, NEXT_RUN, 50,
    ).await.unwrap();
    assert_eq!(restored_archives.entries, archives.entries);
    assert_eq!(restored_archives.latest_seq, archives.latest_seq);
    fixture.inspect.execute("ALTER TABLE journal RENAME TO fixture_journal", []).unwrap();
    let restored = fixture.archive.context(PRODUCT, target).await.unwrap();
    assert!(restored.wire_entries().eq(before.wire_entries()));
    let history = fixture
        .archive
        .timeline(PRODUCT, target, TimelineSelection::Run { run_id: NEXT_RUN })
        .await
        .unwrap()
        .into_json();
    let outcomes: Vec<_> = history["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["kind"] == "context.compaction")
        .map(|item| item["payload"]["outcome"].as_str().unwrap())
        .collect();
    assert_eq!(outcomes, ["completed", "failed"]);
    fixture.inspect.execute("ALTER TABLE fixture_journal RENAME TO journal", []).unwrap();

    let ForkOutcome::Forked { session_id, .. } = fixture
        .archive
        .fork_session(SessionFork {
            product: PRODUCT,
            source_session_id: &fixture.session,
            request_id: "fork-compact",
            checkpoint_id: &format!("cp-{}", second_end.journal_seq),
        })
        .await
        .unwrap()
    else {
        panic!("fixture must fork the compacted prefix")
    };
    let forked = context_rows(&fixture.inspect, &session_id);
    let (reminder, copied) = forked.split_last().unwrap();
    assert_eq!(copied, hot);
    assert_eq!(reminder.seq, i64::try_from(second_end.journal_seq + 1).unwrap());
    assert_eq!(reminder.message.as_ref().unwrap()["kind"], "agent_fork");
    fixture
        .archive
        .rewind_session(SessionRewind {
            product: PRODUCT,
            session_id: &fixture.session,
            request_id: "rewind-compaction",
            checkpoint_id: &format!("cp-{}", first_end.journal_seq),
        })
        .await
        .unwrap();
    assert_eq!(context_rows(&fixture.inspect, &fixture.session), first_rows);
    let after_rewind = fixture.archive.read_compaction_archives(
        PRODUCT.product_id, &fixture.session, AGENT, RUN, 50,
    ).await.unwrap();
    assert_eq!(after_rewind.entries, archives.entries[..1]);
    assert_eq!(after_rewind.latest_seq, first_seq as u64);
    let fork_archives = fixture.archive.read_compaction_archives(
        PRODUCT.product_id, &session_id, AGENT, NEXT_RUN, 50,
    ).await.unwrap();
    assert_eq!(fork_archives.entries, archives.entries);
    assert_eq!(fork_archives.latest_seq, archives.latest_seq);
    assert_eq!(context_rows(&fixture.inspect, &session_id), forked);
}

#[derive(Debug, PartialEq)]
struct ContextRow {
    seq: i64,
    idx: i64,
    key: String,
    last_seq: i64,
    state: String,
    message: Option<Value>,
}

fn context_rows(db: &Connection, session: &str) -> Vec<ContextRow> {
    db.prepare(
        "SELECT seq, idx, entry_key, last_seq, state, message FROM view_context
                WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq, idx",
    )
    .unwrap()
    .query_map(params![session, AGENT], |row| {
        Ok(ContextRow {
            seq: row.get(0)?,
            idx: row.get(1)?,
            key: row.get(2)?,
            last_seq: row.get(3)?,
            state: row.get(4)?,
            message: row
                .get::<_, Option<String>>(5)?
                .map(|body| serde_json::from_str(&body).unwrap()),
        })
    })
    .unwrap()
    .collect::<Result<_, _>>()
    .unwrap()
}

async fn commit_context_compaction(
    fixture: &Fixture,
    scope: CompactionScope<'_>,
    count: u64,
    result: CompactionResult,
) -> CompactionReceipt {
    let operation = CompactionOperation {
        operation_id: format!("{}:{}:{}", scope.run_id, scope.step, count + 1),
        trigger: CompactionTrigger::Predictive,
        intent_through: None,
        hook_notes: Vec::new(),
        hook_applied: Vec::new(),
    };
    fixture
        .archive
        .begin_compaction(scope, &operation, RunWriteGuard::unrestricted())
        .await
        .unwrap();
    fixture
        .archive
        .commit_compaction(scope, &operation, &result, RunWriteGuard::unrestricted())
        .await
        .unwrap()
}

fn completed_context_compaction(cut: ContextCoordinate, summary: &str) -> CompactionResult {
    CompactionResult::Completed {
        name: "Fixture compaction".into(),
        description: None,
        cut,
        summary: summary.into(),
        archive: CompactionArchive {
            device_id: "test-device".into(),
            path: "/fixture/.anywhere/compaction/committed.md".into(),
        },
        message: json!({"role":"system-reminder", "kind":"context_compacted", "title":"上下文已压缩",
            "content":"Retained history follows the summary. /fixture/.anywhere/compaction/committed.md", "timestamp": 0, "metadata": {}}),
        model: None,
        usage: None,
    }
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: key.into(),
        content: content.as_object().unwrap().clone(),
    }
}
