use std::{num::NonZeroU16, path::PathBuf};

use anywhere_engine_store::{
    providers::sqlite::{SqliteProvider, SqliteStore},
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground, CreationBackground, ForkOutcome,
        SessionFork, LeaseToken, MessageAdmission, NewSession, PreparedUserMessage, ProductSource, SessionRewind,
        RewindCommit, RewindForkError, RewindForkStore, RewindReceipt, RewindRejection, RunCommit, RunCommitOutcome,
        RunCommitRow, RunRowKind, RunVersion, ScheduledAdmissionStore, SessionAdmission, StoreError,
        WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore, environment_source_key,
        observe::ObserveStore,
    },
};
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "history-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const FOREIGN: ProductSource<'static> = ProductSource {
    product_id: "foreign-fixture",
    ..PRODUCT
};
const MAIN: &str = "source-main";
const CHILD_DEFINITION: &str = "approved-worker";
const CHILD_TASK: &str = "Fixture task";

/// The session ID of one real next-generation creation: a fresh 128-bit identity.
fn fresh_session_id(value: &str) {
    let hex = value.strip_prefix("s-").unwrap_or_else(|| panic!("{value} lacks the engine `s-` prefix"));
    assert_eq!(hex.len(), 32, "{value} is not a 128-bit identity");
    assert!(hex.bytes().all(|byte| byte.is_ascii_hexdigit()), "{value} is not hex");
}

/// A complete next-generation declaration selecting one catalogue model. The
/// committed baseline keeps the declaration; the model it selects is read back
/// from `agent.model_policy.model_id`.
fn declaration(model_id: &str) -> Map<String, Value> {
    json!({
        "models": [{
            "id": model_id, "name": "fixture-model", "provider": "openai-responses",
            "base_url": "https://model.example.com/v1",
            "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": "opaque"}},
            "context_window_tokens": 64000, "max_tokens": 4096, "input_types": ["text/plain"],
        }],
        "agent": {
            "name": "assistant", "label": "Fixture", "system_prompt": "Answer briefly.",
            "model_policy": {"model_id": model_id}, "tools": ["Read"],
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
    source: String,
    inspect: Connection,
}

impl Fixture {
    /// Create the source session the way `POST /sessions/create` does: through
    /// the current entry, with a fresh session ID allocated by the store.
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.sqlite3");
        drop(SqliteStore::open(&path).unwrap());
        let inspect = Connection::open(&path).unwrap();
        for product in [PRODUCT.product_id, FOREIGN.product_id] {
            inspect.execute(
                "INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, ?1, 'fixture', 'fixture')",
                [product],
            ).unwrap();
        }
        let SessionAdmission::Created(source) = SqliteProvider::open(&path, NonZeroU16::new(8).unwrap())
            .await
            .unwrap()
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create-source",
                    main_agent_id: MAIN,
                    metadata: json!({"tags": ["fixture"]}).as_object(),
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fixture should create source")
        };
        fresh_session_id(&source);
        Self {
            _directory: directory,
            path,
            source,
            inspect,
        }
    }

    fn writer(&self) -> SqliteStore {
        SqliteStore::open(&self.path).unwrap()
    }

    async fn provider(&self) -> SqliteProvider {
        SqliteProvider::open(&self.path, NonZeroU16::new(8).unwrap())
            .await
            .unwrap()
    }

    fn rewind<'a>(&'a self, request_id: &'a str, checkpoint_id: &'a str) -> SessionRewind<'a> {
        SessionRewind {
            product: PRODUCT,
            session_id: &self.source,
            request_id,
            checkpoint_id,
        }
    }

    fn fork<'a>(&'a self, request_id: &'a str, checkpoint_id: &'a str) -> SessionFork<'a> {
        SessionFork {
            product: PRODUCT,
            source_session_id: &self.source,
            request_id,
            checkpoint_id,
        }
    }

    /// Submit one product input the way `POST /sessions/inputs/submit` does.
    /// The configuration is a complete declaration whose policy selects a model
    /// named after the request, so the committed baseline names its own source.
    async fn send(&self, session: &str, _agent: &str, request: &str) {
        let config = declaration(request);
        let (_, scheduled) = SqliteProvider::open(&self.path, NonZeroU16::new(8).unwrap())
            .await
            .unwrap()
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: session,
                agent_id: "",
                request_id: request,
                body: request,
                title: None,
                config: &config,
                metadata: None,
            })
            .await
            .unwrap();
        let MessageAdmission::Delivered(_) = scheduled.admission else {
            panic!("fixture input should be newly delivered, got {:?}", scheduled.admission);
        };
    }

    fn lease(&self, session: &str, agent: &str) -> LeaseToken {
        self.writer()
            .acquire_lease(session, agent, "fixture-node")
            .unwrap()
            .unwrap()
            .token
    }

    fn child(&self, agent: &str, dispatch_run: &str) -> LeaseToken {
        // Seed a created child until ordinary child admission has a Store port.
        let parent_call_id = format!("call-{dispatch_run}");
        let content = json!({
            "parent_agent_id": MAIN,
            "parent_call_id": parent_call_id,
            "name": CHILD_DEFINITION,
            "task_title": CHILD_TASK,
            "product_id": PRODUCT.product_id,
        }).to_string();
        let digest = format!("{:x}", Sha256::digest(content.as_bytes()));
        let tx = self.inspect.unchecked_transaction().unwrap();
        let seq: i64 = tx.query_row(
            "UPDATE view_agent SET journal_head = journal_head + 1
             WHERE session_id = ?1 AND agent_id = ?2 RETURNING journal_head",
            params![self.source, MAIN], |row| row.get(0),
        ).unwrap();
        tx.execute(
            "INSERT INTO journal (session_id, agent_id, seq, type, occurred_at, format_version, content, content_digest, product_id)
             VALUES (?1, ?2, ?3, 'session.created', unixepoch('subsec'), 3, ?4, ?5, ?6)",
            params![self.source, agent, seq, content, &digest[..16], PRODUCT.product_id],
        ).unwrap();
        tx.execute(
            "INSERT INTO view_agent (session_id, agent_id, parent_agent_id, product_id,
               parent_call_id, definition_name, task_title,
               creation_state, status, folded_through, rev, agent_rev, inbox_rev)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'created', 'idle', ?8, 1, 1, 0)",
            params![self.source, agent, MAIN, PRODUCT.product_id, parent_call_id,
                CHILD_DEFINITION, CHILD_TASK, seq],
        ).unwrap();
        tx.commit().unwrap();
        self.lease(&self.source, agent)
    }

    async fn finish(&self, session: &str, agent: &str, run: &str, dispatch_child: Option<&str>) -> u64 {
        self.finish_with_notice(session, agent, run, dispatch_child, None).await
    }

    /// Submit `run` as a product input, then drive it to a finished Run.
    async fn finish_with_notice(
        &self,
        session: &str,
        agent: &str,
        run: &str,
        dispatch_child: Option<&str>,
        notice: Option<RunCommitRow>,
    ) -> u64 {
        self.send(session, agent, run).await;
        self.complete(session, agent, run, dispatch_child, notice).await
    }

    /// Drive an input that is already queued into a finished Run. Used when the
    /// test itself submitted the input under the same request number.
    async fn complete(
        &self,
        session: &str,
        agent: &str,
        run: &str,
        dispatch_child: Option<&str>,
        notice: Option<RunCommitRow>,
    ) -> u64 {
        let lease = self.lease(session, agent);
        let mut writer = self.writer();
        let mut expected = writer
            .open_run(session, agent, run, &lease)
            .unwrap()
            .unwrap()
            .snapshot
            .version;
        if let Some(notice) = notice {
            let boundary = RunCommit {
                product_id: PRODUCT.product_id,
                session_id: session,
                agent_id: agent,
                run_id: run,
                lease: &lease,
                expected,
                rows: std::slice::from_ref(&notice),
            };
            let mut invalid = notice.clone();
            invalid.source_key.insert_str(0, "fork-");
            assert!(matches!(
                writer.commit_run(RunCommit {
                    rows: &[invalid],
                    ..boundary
                }),
                Err(StoreError::RequestConflict)
            ));
            let RunCommitOutcome::Committed { version, .. } = writer.commit_run(boundary).unwrap()
            else {
                panic!("fixture should commit a fresh boundary notice")
            };
            expected = version;
        }
        let row = |kind, key, content: Value| RunCommitRow {
            kind,
            source_key: format!("{run}-{key}"),
            content: content.as_object().unwrap().clone(),
        };
        let call = format!("call-{run}");
        let proposals = dispatch_child.map_or_else(|| json!([]), |_| json!([
            {"id": call, "name": "DispatchSubagent", "arguments": {"name": "worker", "task": CHILD_TASK}}
        ]));
        let mut rows = vec![
            row(RunRowKind::StepStarted, "step", json!({})),
            row(
                RunRowKind::ModelCall,
                "answer",
                json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": format!("answer-{run}"), "tool_calls": proposals},
                }),
            ),
        ];
        if let Some(child) = dispatch_child {
            rows.push(row(RunRowKind::ToolDispatched, "dispatch", json!({
                "call_id": call, "name": "DispatchSubagent",
                "arguments": {"name": CHILD_DEFINITION, "task": CHILD_TASK}, "allow_basis": {},
            })));
            rows.push(row(RunRowKind::ToolEnded, "result", json!({
                "call_id": call, "outcome": "completed", "message": {
                    "role": "tool", "tool_call_id": call, "content": json!({"agent_id": child}).to_string(),
                },
            })));
        }
        rows.extend([
            row(RunRowKind::StepEnded, "step-end", json!({"outcome": "completed"})),
            row(RunRowKind::RunEnded, "end", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
            })),
        ]);
        let RunCommitOutcome::Committed { version, .. } = writer
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: session,
                agent_id: agent,
                run_id: run,
                lease: &lease,
                expected,
                rows: &rows,
            })
            .unwrap()
        else {
            panic!("fixture should commit a fresh run")
        };
        version.journal_seq
    }

    async fn source_run(&self, run: &str) -> u64 {
        self.finish(&self.source, MAIN, run, None).await
    }

    fn journal_rows(&self, agent: &str) -> Vec<(u64, String, String)> {
        self.inspect
            .prepare("SELECT seq, type, content FROM journal WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq")
            .unwrap()
            .query_map(params![self.source, agent], |row| {
                let seq: i64 = row.get(0)?;
                let seq = u64::try_from(seq).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, seq))?;
                Ok((seq, row.get(1)?, row.get(2)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    fn count(&self, sql: &str, session: &str) -> i64 {
        self.inspect
            .query_row(sql, [session], |row| row.get(0))
            .unwrap()
    }

    fn revisions(&self, session: &str) -> (i64, i64, i64) {
        self.inspect
            .query_row(
                "SELECT rev, inbox_rev, timeline_reset_rev FROM view_agent WHERE session_id = ?1",
                [session],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
    }

    fn card(&self, session: &str, entry_key: &str) -> Value {
        let raw: String = self
            .inspect
            .query_row(
                "SELECT payload FROM view_timeline WHERE session_id = ?1 AND entry_key = ?2",
                params![session, entry_key],
                |row| row.get(0),
            )
            .unwrap();
        serde_json::from_str(&raw).unwrap()
    }

    fn origin(&self, session: &str) -> Value {
        let raw: String = self.inspect.query_row(
            "SELECT content FROM journal WHERE session_id = ?1 AND source_key = 'session-fork:' || ?1 AND type = 'session.forked'",
            [session], |row| row.get(0),
        ).unwrap();
        serde_json::from_str(&raw).unwrap()
    }

    fn dst(&self, outcome: ForkOutcome, end: u64) -> String {
        let ForkOutcome::Forked {
            session_id,
            copied_rows,
            up_to_seq,
            ..
        } = outcome
        else {
            panic!("expected fresh fork")
        };
        assert_eq!((copied_rows, up_to_seq), (end, end));
        session_id
    }
}

fn duplicate(outcome: Result<RewindCommit, RewindForkError>) -> Option<RewindReceipt> {
    let Err(RewindForkError::RewindRejected {
        reason: RewindRejection::Duplicate,
        receipt,
    }) = outcome
    else {
        panic!("expected duplicate rewind")
    };
    receipt
}

// @scenario session-fork-full-prefix@d6882080bac76163
#[tokio::test]
async fn session_fork_preserves_interleaved_journal_and_own_request_identity() {
    const CHILD: &str = "historical-child";
    let fixture = Fixture::new().await;
    let first = fixture.finish(&fixture.source, MAIN, "dispatch", Some(CHILD)).await;
    let _child_lease = fixture.child(CHILD, "dispatch");
    let end = fixture.source_run("selected").await;
    let source_tail = fixture.source_run("source-tail").await;
    let provider = fixture.provider().await;
    let public_items = provider.session_timeline(PRODUCT, &fixture.source, 100, None).await.unwrap()
        .items.into_iter().flat_map(|entry| entry.into_session_items()).collect::<Vec<_>>();
    let checkpoint = public_items.iter()
        .find(|item| item["kind"] == "checkpoint" && item["rev"] == end)
        .and_then(|item| {
            assert_eq!(item["checkpoint_actions"], json!(["fork", "rewind"]));
            item["checkpoint_id"].as_str()
        })
        .expect("closed main Run should expose its checkpoint");
    let request = SessionFork {
        product: PRODUCT,
        source_session_id: &fixture.source,
        request_id: "session-fork-request",
        checkpoint_id: checkpoint,
    };
    assert!(matches!(
        provider.fork_session(SessionFork { product: FOREIGN, ..request }).await,
        Err(RewindForkError::SessionNotFound)
    ));
    let ForkOutcome::Forked { session_id, agent_id, .. } =
        provider.fork_session(request).await.unwrap()
    else { panic!("expected fresh fork") };
    assert_eq!(agent_id, MAIN);

    let rows_through = |session: &str, seq: u64| -> Vec<Vec<rusqlite::types::Value>> {
        let mut query = fixture.inspect.prepare(
            "SELECT product_id, agent_id, seq, type, run_id, step, source_key, occurred_at, format_version,
                    content, content_digest, call_id, commit_first_seq, commit_revision, delivery_digest
             FROM journal WHERE product_id = ?1 AND session_id = ?2 AND seq <= ?3 ORDER BY seq",
        ).unwrap();
        query.query_map(params![PRODUCT.product_id, session, i64::try_from(seq).unwrap()], |row| {
            (0..15).map(|column| row.get(column)).collect()
        }).unwrap().collect::<rusqlite::Result<_>>().unwrap()
    };
    let prefix = rows_through(&fixture.source, end);
    assert!(prefix.iter().any(|row| row[1] == CHILD.to_owned().into()));
    assert_eq!(rows_through(&session_id, end), prefix);
    assert_eq!(
        fixture.count("SELECT count(*) FROM view_agent WHERE session_id = ?1 AND status = 'idle'", &session_id),
        1
    );
    for table in ["lease", "inbox"] {
        assert_eq!(fixture.count(&format!("SELECT count(*) FROM {table} WHERE session_id = ?1"), &session_id), 0);
    }
    let copied_marker = fixture.card(&session_id, &format!("card:{}", end + 1));
    assert_eq!(copied_marker["source_session_id"], fixture.source);
    assert_eq!(copied_marker["copied_through_seq"], end);
    let exists = ForkOutcome::AlreadyExists { session_id: session_id.clone(), agent_id: MAIN.into() };
    assert_eq!(provider.fork_session(request).await.unwrap(), exists);
    assert!(matches!(
        provider.fork_session(SessionFork { checkpoint_id: &format!("cp-{first}"), ..request }).await,
        Err(RewindForkError::Store(StoreError::RequestConflict))
    ));

    // The product submits to the session; the entry locates the main agent.
    let selected = declaration("new");
    let (_, scheduled) = fixture
        .provider()
        .await
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: &session_id,
            agent_id: "",
            request_id: "selected",
            body: "A new message in the target",
            title: None,
            config: &selected,
            metadata: None,
        })
        .await
        .unwrap();
    assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
    let target_tail = fixture.finish(&session_id, MAIN, "target-tail", None).await;
    assert_eq!(rows_through(&fixture.source, source_tail).len(), source_tail as usize);
    let target = ArchiveTarget { product: PRODUCT, session_id: &session_id };
    provider.archive_current(ArchiveSession {
        target,
        retention_seconds: 3600.0,
        close_active: false,
        holder: "fixture-node",
    }, "archive-fork-target").await.unwrap();
    assert_eq!(provider.fork_session(request).await.unwrap(), exists);
    provider.restore_current(target, "restore-fork-target").await.unwrap();
    assert_eq!(rows_through(&session_id, end), prefix);

    let ForkOutcome::Forked { session_id: nested, .. } = provider.fork_session(SessionFork {
        source_session_id: &session_id,
        request_id: "nested-session-fork",
        checkpoint_id: &format!("cp-{target_tail}"),
        product: PRODUCT,
    }).await.unwrap() else { panic!("expected second fork") };
    assert_eq!(rows_through(&nested, target_tail), rows_through(&session_id, target_tail));
}

// @scenario fork-session@88bd1676b9502045
// @scenario session-metadata@b86ed77a2086bf04
// @scenario persistent-tool-call-identity@d75039b27c67debf
// @scenario rewind-run@3461cc13e504c27b
// @scenario rewind-to-seq@9925a844a182ffee
// @scenario rewind-boundary@d2501db9f953afc9
// @scenario rewind-admission-race@ed4b721e2b10b2a7
// @proves RW-01 RW-02 RW-03 RW-04 RW-05 RW-06 RW-09 RW-12 V-03 V-20 IB-09
#[tokio::test]
async fn rewind_folds_live_rows_keeps_inbox_and_receipts_and_fences_leases() {
    let fixture = Fixture::new().await;
    let first = fixture.source_run("first").await;
    let second = fixture.source_run("second").await;
    fixture.send(&fixture.source, MAIN, "waiting").await;
    let owner = fixture.provider().await;
    let other = fixture.provider().await;
    let lease = fixture.lease(&fixture.source, MAIN);
    let checkpoint = format!("cp-{}", first);
    let request = fixture.rewind("rewind-fixture", &checkpoint);
    assert!(matches!(
        owner.rewind_session(request).await,
        Err(RewindForkError::AgentBusy)
    ));
    let mut worker = fixture.writer();
    assert!(worker.release_lease(&fixture.source, MAIN, &lease).unwrap());
    assert!(matches!(owner.rewind_session(request).await, Err(RewindForkError::AgentBusy)));
    let withdraw = |input_request_id| WithdrawPendingInput {
        product: PRODUCT, session_id: &fixture.source, input_request_id,
        expected_arrival: None,
    };
    assert!(matches!(
        owner.withdraw_pending_input(withdraw("waiting")).await.unwrap(),
        WithdrawPendingOutcome::Withdrawn { .. }
    ));
    let before = fixture.revisions(&fixture.source);
    assert_eq!(before.2, 0);
    let (left, right) = tokio::join!(owner.rewind_session(request), other.rewind_session(request));
    let (committed, retried) = match (left, right) {
        (Ok(committed), retried) | (retried, Ok(committed)) => (committed, retried),
        _ => panic!("exactly one rewind must win"),
    };
    let receipt = committed.receipt;
    assert_eq!(committed.timeline_reset.revision, before.0 + 1);
    assert_eq!(duplicate(retried), Some(receipt.clone()));
    assert_eq!(receipt.seq, second + 1);
    let key: String = fixture
        .inspect
        .query_row(
            "SELECT source_key FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND seq = ?3",
            params![fixture.source, MAIN, i64::try_from(receipt.seq).unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        key,
        "rewind-971d7673d1082b67457e38f9a8b127a88146a31deed38ff68d7c59da76c30c9c"
    );
    assert_eq!(
        serde_json::to_value(&receipt).unwrap(),
        json!({
            "kind": "rewind", "outcome": "completed", "request_id": request.request_id,
            "session_id": fixture.source, "agent_id": MAIN, "to_seq": first, "seq": second + 1,
        })
    );
    let after: (i64, i64, String) = fixture.inspect.query_row(
        "SELECT rev, inbox_rev, json_extract(config, '$.agent.model_policy.model_id') FROM view_agent WHERE session_id = ?1",
        [&fixture.source], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    assert_eq!(after, (before.0 + 1, before.1, "first".into()));
    let reset = committed.timeline_reset.revision;
    assert_eq!(fixture.revisions(&fixture.source), (reset, before.1, reset));
    assert_eq!(
        fixture.count(
            "SELECT count(*) FROM inbox WHERE session_id = ?1",
            &fixture.source
        ),
        0
    );
    assert_eq!(
        fixture.count(
            "SELECT count(*) FROM view_timeline WHERE session_id = ?1 AND kind = 'run'",
            &fixture.source
        ),
        1
    );
    assert_eq!(fixture.card(&fixture.source, "first")["fork_to_seq"], first);
    assert_eq!(fixture.card(&fixture.source, "first")["rewind_to_seq"], 0);
    assert!(matches!(
        owner.rewind_session(fixture.rewind("dead-target", &format!("cp-{}", second))).await,
        Err(RewindForkError::RewindRejected {
            reason: RewindRejection::DeadZone,
            receipt: None
        })
    ));
    fixture.send(&fixture.source, MAIN, "adjacent-send").await;
    assert_eq!(
        duplicate(owner.rewind_session(request).await),
        Some(receipt.clone())
    );
    assert_eq!(
        fixture.revisions(&fixture.source),
        (reset + 1, reset + 1, reset)
    );
    assert!(matches!(
        owner.withdraw_pending_input(withdraw("adjacent-send")).await.unwrap(),
        WithdrawPendingOutcome::Withdrawn { .. }
    ));
    let zero = owner
        .rewind_session(fixture.rewind("rewind-zero", &format!("cp-{}", 0)))
        .await
        .unwrap();
    assert_eq!(zero.receipt.seq, receipt.seq + 1);
    let zero_revision = zero.timeline_reset.revision;
    assert_eq!(zero_revision, reset + 3);
    assert_eq!(
        fixture.count(
            "SELECT count(*) FROM view_timeline WHERE session_id = ?1",
            &fixture.source
        ),
        0
    );
    let lease = fixture.lease(&fixture.source, MAIN);
    assert_eq!(duplicate(owner.rewind_session(request).await), Some(receipt));
    assert_eq!(
        fixture.revisions(&fixture.source),
        (zero_revision, reset + 2, zero_revision)
    );
    assert_eq!(
        duplicate(
            owner
                .rewind_session(SessionRewind {
                    checkpoint_id: "cp-0",
                    ..request
                })
                .await
        ),
        None
    );
    assert!(matches!(
        owner
            .rewind_session(SessionRewind {
                product: FOREIGN,
                ..request
            })
            .await,
        Err(RewindForkError::SessionNotFound)
    ));
    fixture.send(&fixture.source, MAIN, "fresh-after-zero").await;
    let opened = worker
        .open_run(&fixture.source, MAIN, "after-zero", &lease)
        .unwrap()
        .unwrap();
    assert_eq!(opened.snapshot.context.len(), 1);
    assert_eq!(opened.snapshot.context[0]["content"], "fresh-after-zero");
    assert_eq!(opened.snapshot.config["model"]["id"], "fresh-after-zero");
    assert_eq!(fixture.revisions(&fixture.source).2, zero_revision);
    assert_eq!(fixture.count("SELECT count(*) FROM view_agent WHERE session_id = ?1 AND json_extract(metadata, '$.tags[0]') = 'fixture'", &fixture.source), 1);
    assert_eq!(
        fixture.count(
            "SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'session.rewound'",
            &fixture.source
        ),
        2
    );
}

#[tokio::test]
// @scenario rebuilt-views-resume-normal-reads@38df9965e64ac998
async fn rebuilt_history_matches_the_committed_prefix_without_reading_the_journal() {
    use anywhere_engine_store::store::{
        ScheduledAdmissionStore,
        observe::{ObserveAuthorization, ObserveTarget, RevisionFloor, SessionHistoryCursor,
            SessionHistoryRead, SessionObservationTarget, Timeline},
    };

    let fixture = Fixture::new().await;
    let provider = fixture.provider().await;
    let subject = |session_id, agent_id| SessionObservationTarget { session_id, agent_id: Some(agent_id) };
    let source = subject(&fixture.source, MAIN);
    let first = fixture.finish(&fixture.source, MAIN, "first", Some("child")).await;
    let prefix = async |target| {
        let Timeline::Run { items, .. } = provider.session_observation_run(PRODUCT, target, "first")
            .await.unwrap() else { panic!("expected the retained Run") };
        items.into_iter().map(|card| {
            let mut item = card.into_session_item();
            item.as_object_mut().unwrap().remove("agent_id");
            item
        }).collect::<Vec<_>>()
    };
    let expected = prefix(source).await;
    assert!(expected.iter().any(|item| item["kind"] == "tool.ended"));
    fixture.source_run("rewound").await;
    let auth = ObserveAuthorization::Request(PRODUCT);
    let SessionHistoryRead::Page { page, watermark: old, .. } = provider
        .session_observation_history(PRODUCT, source, 1, 0, None).await.unwrap()
    else { panic!("expected the original opening page") };
    let old_cursor = SessionHistoryCursor {
        agent_id: MAIN, timeline_reset_rev: old.timeline_reset_rev, before: page.before.unwrap(),
    };

    provider.rewind_session(fixture.rewind("rewind-rebuild", &format!("cp-{}", first))).await.unwrap();
    fixture.inspect.execute("ALTER TABLE journal RENAME TO fixture_journal", []).unwrap();
    assert_eq!(prefix(source).await, expected);
    assert!(matches!(provider.session_observation_history(
        PRODUCT, source, 1, 0, Some(old_cursor),
    ).await.unwrap(), SessionHistoryRead::Reset));
    fixture.inspect.execute("ALTER TABLE fixture_journal RENAME TO journal", []).unwrap();

    let ForkOutcome::Forked { session_id: fork, agent_id, .. } =
        provider.fork_session(fixture.fork("fork-rebuild", &format!("cp-{}", first))).await.unwrap()
    else { panic!("expected fork of the retained prefix") };
    let forked = subject(&fork, &agent_id);
    let (_, pre_archive) = provider.session_observation_watermark(auth, source).await.unwrap();
    let target = ArchiveTarget { product: PRODUCT, session_id: &fixture.source };
    provider.archive_current(ArchiveSession {
        target, retention_seconds: 120.0, close_active: false, holder: "fixture-node",
    }, "archive-history-rebuild").await.unwrap();
    provider.restore_current(target, "restore-history-rebuild").await.unwrap();

    fixture.inspect.execute("ALTER TABLE journal RENAME TO fixture_journal", []).unwrap();
    let pre_archive_cursor = SessionHistoryCursor {
        timeline_reset_rev: pre_archive.timeline_reset_rev, ..old_cursor
    };
    assert!(matches!(provider.session_observation_history(
        PRODUCT, source, 1, 0, Some(pre_archive_cursor),
    ).await.unwrap(), SessionHistoryRead::Reset));
    for target in [source, forked] {
        assert_eq!(prefix(target).await, expected);
        let SessionHistoryRead::Page { page, watermark, target_agent_id } = provider
            .session_observation_history(PRODUCT, target, 1, 0, None).await.unwrap()
        else { panic!("expected a rebuilt opening page") };
        let opening = page.opening.unwrap();
        assert_eq!(opening.watermark, watermark);
        assert_eq!(opening.agent.summary.last_outcome.as_deref(), Some("completed"));
        assert!(page.items.into_iter().any(|card| card.entry_key == "first"));
        let changes = provider.timeline_changes(auth, ObserveTarget {
            session_id: target.session_id, agent_id: &target_agent_id,
        }, Some(RevisionFloor::After(0))).await.unwrap().into_docs_json();
        assert_eq!(changes["rev"], watermark.revision);
        assert!(changes["timeline"].as_array().unwrap().iter().any(|card| card["kind"] == "tool.ended"));
    }
    let config = json!({
        "agent":{"model_policy":{"model_id":"fixture"}},
        "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                   "base_url":"https://example.invalid/v1"}],
        "permission":{"preset":"readonly"},
    });
    let (_, receipt) = provider.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: &fixture.source, agent_id: MAIN, request_id: "continue",
        body: "continue", title: None, config: config.as_object().unwrap(), metadata: None,
    }).await.unwrap();
    assert!(matches!(receipt.admission, MessageAdmission::Delivered(_)));
    fixture.inspect.execute("ALTER TABLE fixture_journal RENAME TO journal", []).unwrap();

    fixture.finish(&fixture.source, MAIN, "next", Some("next-child")).await;
    fixture.inspect.execute("ALTER TABLE journal RENAME TO fixture_journal", []).unwrap();
    let Timeline::Run { items, .. } = provider.session_observation_run(PRODUCT, source, "next")
        .await.unwrap()
    else { panic!("expected continued Run") };
    let continued: Vec<_> = items.into_iter().map(|entry| entry.into_session_item()).collect();
    assert!(continued.iter().any(|item| item["request_id"] == "continue"));
    assert!(continued.iter().any(|item| item["kind"] == "tool.ended"));
    let SessionHistoryRead::Page { page, watermark, .. } = provider
        .session_observation_history(PRODUCT, source, 1, 0, None).await.unwrap()
    else { panic!("expected continued opening page") };
    let next_page = SessionHistoryCursor {
        agent_id: MAIN, timeline_reset_rev: watermark.timeline_reset_rev, before: page.before.unwrap(),
    };
    let SessionHistoryRead::Page { page, .. } = provider
        .session_observation_history(PRODUCT, source, 1, 0, Some(next_page)).await.unwrap()
    else { panic!("expected retained history page") };
    assert!(page.items.iter().any(|entry| entry.entry_key == "first"));
}

#[tokio::test]
async fn session_sequences_survive_rewind_fork_archive_and_restore() {
    const CHILD: &str = "child-a";
    let fixture = Fixture::new().await;
    let provider = fixture.provider().await;
    let mut writer = fixture.writer();
    let first_end = fixture.finish(&fixture.source, MAIN, "first", Some(CHILD)).await;
    let child_lease = fixture.child(CHILD, "first");
    assert!(
        writer
            .release_lease(&fixture.source, CHILD, &child_lease)
            .unwrap()
    );
    let main_before = fixture.journal_rows(MAIN);
    let child_before = fixture.journal_rows(CHILD);
    let child_created = child_before[0].0;
    assert_eq!(child_created, first_end + 1);
    let rewind = provider.rewind_session(fixture.rewind("rewind-all", &format!("cp-{}", 0))).await.unwrap();
    assert_eq!(rewind.receipt.seq, child_created + 1);
    assert_eq!(
        fixture.count(
            "SELECT journal_head FROM view_agent WHERE session_id = ?1 AND parent_agent_id IS NULL",
            &fixture.source,
        ),
        i64::try_from(rewind.receipt.seq).unwrap(),
    );
    let rewound = fixture.journal_rows(MAIN);
    assert_eq!(&rewound[..main_before.len()], main_before.as_slice());
    assert_eq!(fixture.journal_rows(CHILD), child_before);

    let target = ArchiveTarget {
        product: PRODUCT,
        session_id: &fixture.source,
    };
    let archive = || ArchiveSession {
        target,
        retention_seconds: 3600.0,
        close_active: false,
        holder: "fixture-node",
    };
    provider.archive_current(archive(), "archive-sequences").await.unwrap();
    let draft = RunCommitRow {
        kind: RunRowKind::StepStarted,
        source_key: "late-uncommitted".into(),
        content: Default::default(),
    };
    let late = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &fixture.source,
        agent_id: CHILD,
        run_id: "late",
        lease: &child_lease,
        expected: RunVersion {
            journal_seq: child_created,
            revision: 1,
        },
        rows: std::slice::from_ref(&draft),
    };
    assert!(matches!(
        writer.commit_run(late),
        Err(StoreError::SessionArchived)
    ));
    assert!(fixture.journal_rows(MAIN).is_empty());
    assert!(fixture.journal_rows(CHILD).is_empty());

    provider.restore_current(target, "restore-sequences").await.unwrap();
    for (agent, prefix, archive_kind, restore_kind) in [
        (MAIN, &rewound, "session.archived", "session.restored"),
        (CHILD, &child_before, "session.archived", "session.restored"),
    ] {
        let restored = fixture.journal_rows(agent);
        assert_eq!(&restored[..prefix.len()], prefix.as_slice());
        assert_eq!(restored.len(), prefix.len() + 2);
        assert!(restored.windows(2).all(|pair| pair[0].0 < pair[1].0), "{agent}");
        assert_eq!(restored[prefix.len()].1, archive_kind);
        assert_eq!(restored[prefix.len() + 1].1, restore_kind);
    }
    let restored = fixture.journal_rows(MAIN);
    let child_restored = fixture.journal_rows(CHILD);
    let restored_head = restored.last().unwrap().0.max(child_restored.last().unwrap().0);
    // The input is submitted here so the queued row is what the run-ID check
    // below is made against; the Run then reads that same row instead of
    // submitting the request number a second time.
    fixture.send(&fixture.source, MAIN, "after-restore").await;
    let lease = fixture.lease(&fixture.source, MAIN);
    assert!(matches!(
        writer.open_run(&fixture.source, MAIN, "first", &lease),
        Err(StoreError::RequestConflict)
    ));
    assert!(writer.release_lease(&fixture.source, MAIN, &lease).unwrap());
    let next_end = fixture.complete(&fixture.source, MAIN, "after-restore", None, None).await;
    let continued = fixture.journal_rows(MAIN);
    assert_eq!(&continued[..restored.len()], restored.as_slice());
    assert_eq!(continued[restored.len()].0, restored_head + 1);
    let mut session_seqs: Vec<_> = continued.iter().chain(&child_restored).map(|r| r.0).collect();
    session_seqs.sort_unstable();
    assert_eq!(session_seqs, (1..=next_end).collect::<Vec<_>>());

    let ForkOutcome::Forked { session_id, copied_rows, up_to_seq, .. } =
        provider.fork_session(fixture.fork("after-restore", &format!("cp-{}", next_end))).await.unwrap()
    else { panic!("fork must copy the complete session prefix") };
    assert_eq!(up_to_seq, next_end);
    assert_eq!(copied_rows, next_end);
    assert_eq!(fixture.count("SELECT count(*) FROM journal WHERE session_id = ?1", &session_id),
        i64::try_from(copied_rows + 1).unwrap());
    fixture.send(&session_id, MAIN, "fork-input").await;
    let lease = fixture.lease(&session_id, MAIN);
    assert!(matches!(
        writer.open_run(&session_id, MAIN, "first", &lease),
        Err(StoreError::RequestConflict)
    ));
    assert_eq!(
        writer.open_run(&session_id, MAIN, "fork-run", &lease)
            .unwrap().unwrap().run_id,
        "fork-run"
    );

    provider.archive_current(archive(), "archive-before-delete").await.unwrap();
    provider.delete_current(target, true).await.unwrap();
    assert!(matches!(
        writer.commit_run(late),
        Err(StoreError::SessionArchived)
    ));
    assert!(fixture.journal_rows(MAIN).is_empty());
    assert!(fixture.journal_rows(CHILD).is_empty());
}

#[tokio::test]
async fn run_identifiers_are_unique_across_agents_in_a_session() {
    let fixture = Fixture::new().await;
    fixture.finish(&fixture.source, MAIN, "shared-run", Some("child")).await;
    let lease = fixture.child("child", "shared-run");
    // Seed the parent delivery alongside the fixture's created child.
    fixture.inspect.execute(
        "INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake,
                            config, request_id, source_principal, origin)
         VALUES (?1, ?2, 'child', 'child-input', 'user_message', 'Task', 'child-input', 1,
                 '{}', 'child-input', '{}', ?3)",
        params![PRODUCT.product_id, fixture.source, json!({"agent_id": MAIN}).to_string()],
    ).unwrap();
    let mut writer = fixture.writer();
    assert!(matches!(
        writer.open_run(&fixture.source, "child", "shared-run", &lease),
        Err(StoreError::RequestConflict)
    ));
    let opened = writer.open_run(&fixture.source, "child", "child-run", &lease)
        .unwrap().unwrap();
    assert_eq!(opened.run_id, "child-run");
    assert!(opened.snapshot.context.iter().any(|message| message["content"] == "child-input"));
}

// @proves RW-06 V-03 J-02
#[tokio::test]
async fn rewind_rolls_back_marker_and_projection_if_publish_or_verification_fails() {
    let fixture = Fixture::new().await;
    let provider = fixture.provider().await;
    let first = fixture.source_run("first").await;
    let second = fixture.source_run("second").await;
    let before = fixture.revisions(&fixture.source);
    fixture
        .inspect
        .execute_batch(
            "CREATE TRIGGER fail_replay BEFORE INSERT ON view_context
         BEGIN SELECT RAISE(ABORT, 'fixture publication failure'); END;",
        )
        .unwrap();
    let checkpoint = format!("cp-{}", first);
    let request = fixture.rewind("try-rewind", &checkpoint);
    assert!(matches!(
        provider.rewind_session(request).await,
        Err(RewindForkError::Store(StoreError::Backend(_)))
    ));
    assert!(matches!(
        provider.fork_session(fixture.fork("try-fork", &format!("cp-{}", first))).await,
        Err(RewindForkError::Store(StoreError::Backend(_)))
    ));
    assert_eq!(fixture.revisions(&fixture.source), before);
    for sql in [
        "SELECT count(*) FROM journal WHERE session_id <> ?1",
        "SELECT count(*) FROM view_agent WHERE session_id <> ?1",
        "SELECT count(*) FROM view_timeline WHERE session_id <> ?1",
    ] {
        assert_eq!(fixture.count(sql, &fixture.source), 0);
    }
    assert_eq!(
        fixture.count(
            "SELECT max(seq) FROM journal WHERE session_id = ?1",
            &fixture.source
        ),
        second as i64
    );
    assert_eq!(
        fixture.card(&fixture.source, "second")["fork_to_seq"],
        second
    );
    fixture
        .inspect
        .execute_batch("DROP TRIGGER fail_replay")
        .unwrap();
    fixture
        .inspect
        .execute(
            "UPDATE journal SET content = '{}' WHERE session_id = ?1 AND seq = ?2",
            params![fixture.source, i64::try_from(second - 2).unwrap()],
        )
        .unwrap();
    assert!(matches!(
        provider.rewind_session(request).await,
        Err(RewindForkError::Store(StoreError::InconsistentState))
    ));
    assert_eq!(
        fixture.count(
            "SELECT max(seq) FROM journal WHERE session_id = ?1",
            &fixture.source
        ),
        second as i64
    );
    assert_eq!(
        fixture.card(&fixture.source, "second")["rewind_to_seq"],
        first
    );
    assert_eq!(fixture.revisions(&fixture.source), before);
}

// @scenario fork-session@88bd1676b9502045
// @proves F-01 F-02 F-07 F-08 RQ-02 IB-09 V-03 J-02 SK-02
// @scenario journal-row-integrity@9558b2b983836f95
#[tokio::test]
async // @scenario fork-timeline@8569ed43ff05deed
// @scenario fork-long-background@79901933efb8e117
fn fork_copies_only_the_verified_prefix_preserves_identity_and_reuses_its_own_marker() {
    let fixture = Fixture::new().await;
    let first = fixture.source_run("first").await;
    let second = fixture.source_run("second").await;
    fixture.provider().await
        .rewind_session(fixture.rewind("hide-second", &format!("cp-{first}"))).await
        .unwrap();
    let third = fixture.source_run("third").await;
    let suffix = fixture.source_run("suffix").await;
    fixture.send(&fixture.source, MAIN, "source-active").await;
    let source_lease = fixture.lease(&fixture.source, MAIN);
    fixture
        .writer()
        .open_run(&fixture.source, MAIN, "source-active", &source_lease)
        .unwrap()
        .unwrap();
    fixture.send(&fixture.source, MAIN, "source-mail").await;
    fixture
        .inspect
        .execute(
            "UPDATE journal SET content = '{}' WHERE session_id = ?1 AND seq = ?2",
            params![fixture.source, i64::try_from(suffix).unwrap()],
        )
        .unwrap();
    let store = fixture.provider().await;
    for target in [0, 1, u64::MAX] {
        assert!(matches!(
            store
                .fork_session(fixture.fork("invalid-destination", &format!("cp-{}", target)))
                .await,
            Err(RewindForkError::NotABoundary)
        ));
    }
    assert!(matches!(
        store
            .fork_session(fixture.fork("damaged-destination", &format!("cp-{}", suffix)))
            .await,
        Err(RewindForkError::Store(StoreError::InconsistentState))
    ));
    let older = fixture.dst(
        store.fork_session(fixture.fork("older", &format!("cp-{first}"))).await.unwrap(),
        first,
    );
    let checkpoint = format!("cp-{}", third);
    let request = fixture.fork("recent", &checkpoint);
    let latest = fixture.dst(store.fork_session(request).await.unwrap(), third);
    assert_eq!(
        store.fork_session(request).await.unwrap(),
        ForkOutcome::AlreadyExists {
            session_id: latest.clone(),
            agent_id: MAIN.into(),
        }
    );
    assert!(matches!(
        store
            .fork_session(SessionFork {
                checkpoint_id: &format!("cp-{first}"),
                ..request
            })
            .await,
        Err(RewindForkError::Store(StoreError::RequestConflict))
    ));
    assert!(matches!(
        store
            .fork_session(SessionFork {
                product: FOREIGN,
                ..request
            })
            .await,
        Err(RewindForkError::SessionNotFound)
    ));
    assert_eq!(fixture.card(&older, "first")["rewind_to_seq"], 0);
    assert!(matches!(
        store.fork_session(fixture.fork("dead-fork", &format!("cp-{second}"))).await,
        Err(RewindForkError::NotABoundary)
    ));
    assert_eq!(fixture.card(&latest, "third")["rewind_to_seq"], first);
    assert_eq!(fixture.revisions(&latest), (1, 0, 0));
    assert_eq!(
        fixture.count(
            "SELECT count(*) FROM view_timeline WHERE session_id = ?1 AND kind = 'run'",
            &latest
        ),
        2
    );
    assert_eq!(
        fixture.count("SELECT count(*) FROM inbox WHERE session_id = ?1", &latest),
        0
    );
    assert_eq!(
        fixture.count("SELECT count(*) FROM lease WHERE session_id = ?1", &latest),
        0
    );
    assert_eq!(
        fixture.count(
            "SELECT count(*) FROM view_agent WHERE session_id = ?1",
            &latest
        ),
        1
    );
    let preserved: i64 = fixture
        .inspect
        .query_row(
            "SELECT count(*) FROM journal a JOIN journal b USING (seq)
         WHERE a.session_id = ?1 AND a.agent_id = ?2 AND b.session_id = ?3 AND b.agent_id = ?4
             AND a.type = b.type AND a.run_id IS b.run_id AND a.step IS b.step
             AND a.content = b.content AND a.content_digest = b.content_digest
             AND a.format_version = b.format_version AND a.occurred_at = b.occurred_at
             AND b.source_key IS a.source_key AND b.imported = 1",
            params![fixture.source, MAIN, latest, MAIN],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(preserved, i64::try_from(third).unwrap());
    let marker = fixture.origin(&latest);
    assert_eq!(marker["copied_through_seq"], third);
    assert_eq!(marker["message"]["kind"], "agent_fork");
    assert_eq!(marker["message"]["payload"]["session_id"], latest);
    let divider = fixture.card(&latest, &format!("card:{}", third + 1));
    assert_eq!(
        divider,
        json!({"source_session_id": fixture.source, "copied_through_seq": third, "checkpoint_id": checkpoint})
    );
    assert_eq!(fixture.count("SELECT count(*) FROM view_context WHERE session_id = ?1 AND json_extract(message, '$.kind') = 'agent_fork'", &latest), 1);
    assert_eq!(fixture.count("SELECT count(*) FROM view_agent WHERE session_id = ?1 AND run_id = 'source-active' AND status = 'running'", &fixture.source), 1);
    assert!(
        fixture
            .writer()
            .release_lease(&fixture.source, MAIN, &source_lease)
            .unwrap()
    );
}

async fn finish_environment_run(fixture: &Fixture, session: &str, agent: &str, run: &str) -> u64 {
    let notice = RunCommitRow {
        kind: RunRowKind::BoundaryNotice,
        source_key: environment_source_key(run, 0),
        content: json!({
            "kind": "system_notice", "source": "environment", "title": "Environment Notice",
            "messages": [{"role": "system-reminder", "kind": "workspace_init", "title": "Workspace", "content": run}],
            "tool_state_update": {"environment": {"version": 1, "active": run}},
        })
        .as_object()
        .unwrap()
        .clone(),
    };
    fixture.finish_with_notice(session, agent, run, None, Some(notice)).await
}

// @proves F-01 F-02 R-11 CF-19 V-03
#[tokio::test]
async fn fork_rebuilds_environment_notices_through_chained_copies_and_archive() {
    let fixture = Fixture::new().await;
    let provider = fixture.provider().await;
    let source_end = finish_environment_run(&fixture, &fixture.source, MAIN, "source-run").await;
    let checkpoint = format!("cp-{}", source_end);
    let request = fixture.fork("environment-middle", &checkpoint);
    let middle = fixture.dst(provider.fork_session(request).await.unwrap(), source_end);
    let middle_end = finish_environment_run(&fixture, &middle, MAIN, "middle-run").await;

    let fork_middle = |request_id, checkpoint_id| SessionFork {
        source_session_id: &middle,
        request_id,
        checkpoint_id,
        ..request
    };
    let middle_checkpoint = format!("cp-{middle_end}");
    let leaf = fixture.dst(
        provider.fork_session(fork_middle("leaf", &middle_checkpoint)).await.unwrap(),
        middle_end,
    );
    // Forking before the source marker still retargets its previously copied rows.
    let early = fixture.dst(
        provider.fork_session(fork_middle("early", &checkpoint)).await.unwrap(),
        source_end,
    );
    assert_eq!(
        fixture.count(
            "SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'session.forked'",
            &early
        ),
        1
    );
    provider
        .rewind_session(SessionRewind {
            session_id: &early,

            ..fixture.rewind("hide-early-marker", &format!("cp-{}", source_end))
        }).await
        .unwrap();

    let environment = |session: &str| {
        fixture.inspect.query_row(
            "SELECT json_extract(value, '$.active'), updated_run, updated_step FROM view_tool_state
             WHERE session_id = ?1 AND key = 'environment'",
            [session],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?)),
        ).unwrap()
    };
    let notices = |session: &str| {
        let mut query = fixture.inspect.prepare(
            "SELECT j.source_key, c.message FROM journal j JOIN view_context c USING (session_id, agent_id, seq)
             WHERE j.session_id = ?1 AND json_extract(j.content, '$.source') = 'environment' ORDER BY j.seq",
        ).unwrap();
        query
            .query_map([session], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let source_notice = notices(&fixture.source).pop().unwrap();
    let middle_notice = notices(&middle).pop().unwrap();
    assert_eq!(source_notice.0, "environment:source-run:0");
    assert_eq!(middle_notice.0, "environment:middle-run:0");
    let copied_source = source_notice;
    let copied_middle = middle_notice;
    assert_eq!(
        notices(&leaf),
        [copied_source.clone(), copied_middle.clone()]
    );
    assert_eq!(notices(&early), [copied_source.clone()]);

    // The fork can rebuild from its archive even after the source is gone.
    let archive = |session_id| ArchiveSession {
        target: ArchiveTarget {
            product: PRODUCT,
            session_id,
        },
        retention_seconds: 60.0,
        close_active: false,
        holder: "fixture-node",
    };
    for session in [&fixture.source, &middle] {
        let request = archive(session);
        provider.archive_current(request, "archive-origin").await.unwrap();
        provider
            .delete_current(request.target, true)
            .await
            .unwrap();
    }
    for (session, run, expected) in [
        (
            &leaf,
            "middle-run",
            vec![copied_source.clone(), copied_middle],
        ),
        (&early, "source-run", vec![copied_source]),
    ] {
        let request = archive(session);
        let state = (run.to_owned(), run.to_owned(), 0);
        assert_eq!(environment(session), state);
        provider.archive_current(request, "archive-environment").await.unwrap();
        assert_eq!(
            fixture.count("SELECT count(*) FROM journal WHERE session_id = ?1", session),
            0
        );
        provider.restore_current(request.target, "restore-environment").await.unwrap();
        assert_eq!(environment(session), state);
        assert_eq!(notices(session), expected);
    }
}

// @proves R-11 F-01 RW-06
#[tokio::test]
async fn rewind_rejects_invalid_environment_keys_on_both_sides_of_the_fork_boundary() {
    let fixture = Fixture::new().await;
    let provider = fixture.provider().await;
    let end = finish_environment_run(&fixture, &fixture.source, MAIN, "source-run").await;
    let checkpoint = format!("cp-{}", end);
    let request = fixture.fork("environment-middle", &checkpoint);
    let middle = fixture.dst(provider.fork_session(request).await.unwrap(), end);
    let new_end = finish_environment_run(&fixture, &middle, MAIN, "middle-run").await;
    let rewind_checkpoint = format!("cp-{new_end}");
    let rewind = SessionRewind {
        session_id: &middle,
        ..fixture.rewind("check-environment-key", &rewind_checkpoint)
    };
    let before = fixture.revisions(&middle);
    let replace_key = |old: &str, new: &str| {
        assert_eq!(
            fixture
                .inspect
                .execute(
                    "UPDATE journal SET source_key = ?3 WHERE session_id = ?1 AND source_key = ?2",
                    params![middle, old, new],
                )
                .unwrap(),
            1
        );
    };
    for (valid, invalid) in [
        ("environment:source-run:0", "fork-environment:source-run:0"),
        (
            "environment:source-run:0",
            "environment:source-run:1",
        ),
        ("environment:middle-run:0", "fork-environment:middle-run:0"),
    ] {
        replace_key(valid, invalid);
        assert!(
            matches!(
                provider.rewind_session(rewind).await,
                Err(RewindForkError::Store(StoreError::InconsistentState))
            ),
            "invalid key: {invalid}"
        );
        assert_eq!(fixture.revisions(&middle), before);
        assert_eq!(
            fixture.count("SELECT max(seq) FROM journal WHERE session_id = ?1", &middle),
            new_end as i64
        );
        replace_key(invalid, valid);
    }
    assert_eq!(provider.rewind_session(rewind).await.unwrap().receipt.seq, new_end + 1);
}

// @scenario fork-session@88bd1676b9502045
// @scenario rewind-run@3461cc13e504c27b
// @scenario rewind-boundary@d2501db9f953afc9
// @proves F-07 F-08 RW-10
#[tokio::test]
// @scenario fork-inherited-subagents@51043579f244517c
// @scenario fork-session-reminder@6e92cfcd101d86c3
async fn chained_fork_uses_the_owners_static_dispatch_references_after_rewind() {
    let fixture = Fixture::new().await;
    let provider = fixture.provider().await;
    let a = fixture.finish(&fixture.source, MAIN, "a", Some("child-a")).await;
    let child_lease = fixture.child("child-a", "a");
    let checkpoint = format!("cp-{}", a);
    let request = fixture.fork("middle", &checkpoint);
    let middle = fixture.dst(provider.fork_session(request).await.unwrap(), a);
    provider
        .rewind_session(fixture.rewind("rewind-parent-with-child", &format!("cp-{}", a))).await
        .unwrap();
    assert!(
        fixture
            .writer()
            .release_lease(&fixture.source, "child-a", &child_lease)
            .unwrap()
    );
    assert_eq!(
        fixture.count(
            "SELECT count(*) FROM journal WHERE session_id = ?1 AND agent_id = 'child-a'",
            &fixture.source
        ),
        1
    );
    assert_eq!(
        fixture.count(
            "SELECT count(*) FROM view_agent WHERE session_id = ?1",
            &middle
        ),
        1
    );
    let b = fixture.finish(&middle, MAIN, "b", Some("child-b")).await;
    let leaf = fixture.dst(
        provider
            .fork_session(SessionFork {
                source_session_id: &middle,
                request_id: "leaf",
                checkpoint_id: &format!("cp-{b}"),
                ..request
            }).await
            .unwrap(),
        b,
    );
    assert_eq!(
        fixture.origin(&leaf)["inherited_subagents"],
        json!([
            {"source_session_id": fixture.source, "agent_id": "child-a", "name": "approved-worker", "task_title": "Fixture task"},
            {"source_session_id": middle, "agent_id": "child-b", "name": "approved-worker", "task_title": "Fixture task"},
        ])
    );
    let indexed = fixture.count("SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'tool.ended' AND call_id IS NOT NULL", &leaf);
    assert_eq!(indexed, 2);
    provider
        .rewind_session(SessionRewind {
            session_id: &middle,

            ..fixture.rewind("hide-middle-origin", &format!("cp-{}", a))
        }).await
        .unwrap();
    let early = fixture.dst(
        provider
            .fork_session(SessionFork {
                source_session_id: &middle,
                request_id: "early",
                ..request
            }).await
            .unwrap(),
        a,
    );
    assert_eq!(
        fixture.origin(&early)["inherited_subagents"],
        json!([
            {"source_session_id": fixture.source, "agent_id": "child-a", "name": "approved-worker", "task_title": "Fixture task"},
        ])
    );
    let mut old_marker = fixture.origin(&middle);
    old_marker
        .as_object_mut()
        .unwrap()
        .remove("inherited_subagents");
    let raw = old_marker.to_string();
    let digest = format!("{:x}", Sha256::digest(raw.as_bytes()));
    fixture.inspect.execute(
        "UPDATE journal SET content = ?2, content_digest = ?3 WHERE session_id = ?1 AND source_key = 'session-fork:' || ?1",
        params![middle, raw, &digest[..16]],
    ).unwrap();
    assert!(matches!(
        provider.fork_session(SessionFork {
            source_session_id: &middle,
            request_id: "unresolved",
            ..request
        }).await,
        Err(RewindForkError::IncompleteForkOrigin)
    ));
    assert_eq!(
        fixture.count(
            "SELECT count(*) FROM view_agent WHERE session_id = ?1",
            &early
        ),
        1
    );
}

// @proves SK-09 F-01
#[tokio::test]
async fn fork_preserves_the_config_writer_generation_and_separately_records_the_new_creator() {
    use anywhere_engine_store::store::{ConfigProvenanceScope, ConfigProvenanceStore};
    use std::num::NonZeroU64;

    let fixture = Fixture::new().await;
    let end = fixture.source_run("old-config").await;
    fixture
        .inspect
        .execute(
            "UPDATE products SET product_key_version = 2 WHERE id = ?1",
            [PRODUCT.product_id],
        )
        .unwrap();
    let checkpoint = format!("cp-{end}");
    let request = SessionFork {
        product: ProductSource {
            product_key_version: 2,
            ..PRODUCT
        },
        ..fixture.fork("new-creator", &checkpoint)
    };
    let provider = fixture.provider().await;
    let target = fixture.dst(provider.fork_session(request).await.unwrap(), end);
    assert_eq!(
        fixture.origin(&target)["source_principal"]["product_key_version"],
        "2"
    );
    let (config_seq, key, name): (i64, String, String) = fixture
        .inspect
        .query_row(
            "SELECT config_seq, json_extract(source_principal, '$.product_key_version'),
                json_extract(config, '$.agent.model_policy.model_id') FROM view_agent WHERE session_id = ?1",
            [&target],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(key, "1");
    assert_eq!(name, "old-config");
    assert!(
        provider
            .config_provenance(ConfigProvenanceScope {
                session_id: &target,
                agent_id: MAIN,
                product_id: PRODUCT.product_id,
                config_seq: NonZeroU64::new(u64::try_from(config_seq).unwrap()).unwrap(),
            })
            .await
            .unwrap()
            .is_none()
    );
}

// @proves AR-03 AR-05 SK-09
// @scenario purged-session-rejects-reuse@8e7a04c20454805b
#[tokio::test]
async fn archived_sources_and_purged_targets_do_not_reenter_history_mutation() {
    let fixture = Fixture::new().await;
    let provider = fixture.provider().await;
    let end = fixture.source_run("source-finished").await;
    let checkpoint = format!("cp-{}", end);
    let request = fixture.fork("archived-fork", &checkpoint);
    let target = fixture.dst(provider.fork_session(request).await.unwrap(), end);
    for session in [&fixture.source, &target] {
        let target = ArchiveTarget {
            product: PRODUCT,
            session_id: session,
        };
        provider
            .archive_current(ArchiveSession {
                target,
                retention_seconds: 60.0,
                close_active: false,
                holder: "fixture-node",
            }, "archive-before-delete")
            .await
            .unwrap();
        provider.delete_current(target, true).await.unwrap();
    }
    assert!(matches!(
        provider.rewind_session(fixture.rewind("archived", &format!("cp-{}", end))).await,
        Err(RewindForkError::Store(StoreError::SessionArchived))
    ));
    assert!(matches!(
        provider.fork_session(request).await,
        Err(RewindForkError::SessionNotFound)
    ));
    assert!(matches!(
        provider
            .fork_session(SessionFork {
                request_id: "no-archive-copy",
                ..request
            })
            .await,
        Err(RewindForkError::SessionNotFound)
    ));
    assert_eq!(
        fixture.count(
            "SELECT count(*) FROM journal WHERE session_id = ?1",
            &target
        ),
        0
    );
    assert_eq!(
        fixture.count(
            "SELECT count(*) FROM view_agent WHERE session_id = ?1",
            &target
        ),
        0
    );
}
