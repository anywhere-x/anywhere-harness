// @scenario run-terminal-boundary@94d467a632bbc237
use std::{future::Future, num::NonZeroU16, num::NonZeroU64, path::PathBuf};

use anywhere_engine_store::{
    providers::sqlite::{SqliteProvider, SqliteStore},
    store::{
        CommittedToolState, CreateSessionWithBackground, CreationBackground, LeaseStatus,
        LeaseToken, MessageAdmission, ModelCallOutcome, NewSession, OpenedRunKind,
        PreparedUserMessage, ProductSource, ReplayReceipt, RunCommit, RunCommitOutcome,
        RunCommitRow, RunCommitStep, RunCommitStore, RunRowKind, RunVersion,
        ScheduledAdmissionStore, SessionAdmission, StoreError,
    },
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Map, Value, json};

const AGENT: &str = "main";
const RUN: &str = "original";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

/// Run one current-entry call from a synchronous test. The Run commit contract
/// is written against the synchronous store, while session creation and product
/// input only exist behind the asynchronous provider entry.
fn current<F: Future>(call: impl FnOnce() -> F) -> F::Output {
    tokio::runtime::Runtime::new().unwrap().block_on(call())
}

/// The complete next-generation declaration every product input in this file
/// carries. The policy names the one catalogue entry, so the Store can resolve
/// the Runtime view at intake and derive the context meter from the model's
/// completion usage (V-19).
fn declaration() -> Map<String, Value> {
    json!({
        "models": [{
            "id": "fixture-model-id", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
            "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": "opaque"}},
            "context_window_tokens": 64000, "max_tokens": 4096, "input_types": ["text/plain"],
        }],
        "agent": {
            "name": "assistant", "label": "Fixture", "system_prompt": "Answer briefly.",
            "model_policy": {"model_id": "fixture-model-id"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

/// The completion usage the model reports with its answer. The context meter
/// (V-19) is the sum of the last complete usage's input and output tokens.
fn usage() -> Value {
    json!({"prompt_tokens": 1200, "completion_tokens": 80})
}

struct Fixture {
    _directory: tempfile::TempDir,
    path: PathBuf,
    session: String,
}

impl Fixture {
    /// Create the session through the current entry, the way
    /// `POST /sessions/create` does, with a fresh ID the store allocates.
    async fn create(path: &std::path::Path, request_id: &str) -> String {
        let provider = SqliteProvider::open(path, NonZeroU16::MIN).await.unwrap();
        let SessionAdmission::Created(session) = provider
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id,
                    main_agent_id: AGENT,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fixture should create the agent")
        };
        session
    }

    async fn start() -> (Self, SqliteStore, LeaseToken, RunVersion) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("run.db");
        let mut store = SqliteStore::open(&path).unwrap();
        Connection::open(&path)
            .unwrap()
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('fixture', 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
                [],
            )
            .unwrap();
        let session = Self::create(&path, "create").await;
        let fixture = Self {
            _directory: directory,
            path,
            session,
        };
        fixture.admit("first").await;
        let token = fixture.claim(&mut store, "first-node");
        let opened = store
            .open_run(&fixture.session, AGENT, RUN, &token)
            .unwrap()
            .unwrap();
        (fixture, store, token, opened.snapshot.version)
    }

    fn connect(&self) -> SqliteStore {
        SqliteStore::open(&self.path).unwrap()
    }

    fn inspect(&self) -> Connection {
        Connection::open(&self.path).unwrap()
    }

    fn claim(&self, store: &mut SqliteStore, node: &str) -> LeaseToken {
        store
            .acquire_lease(&self.session, AGENT, node)
            .unwrap()
            .unwrap()
            .token
    }

    /// One product input through the current entry (`POST /sessions/inputs/submit`).
    /// Each call in this file uses a distinct `request_id`, so every one is a
    /// new delivery.
    async fn admit(&self, request_id: &str) {
        let (_, scheduled) = self
            .provider()
            .await
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id,
                body: request_id,
                title: None,
                config: &declaration(),
                metadata: None,
            })
            .await
            .unwrap();
        assert!(
            matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "the input {request_id:?} is a new delivery, got {:?}",
            scheduled.admission
        );
    }

    async fn provider(&self) -> SqliteProvider {
        SqliteProvider::open(&self.path, NonZeroU16::MIN).await.unwrap()
    }

    fn request<'a>(
        &'a self,
        lease: &'a LeaseToken,
        expected: RunVersion,
        rows: &'a [RunCommitRow],
    ) -> RunCommit<'a> {
        RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &self.session,
            agent_id: AGENT,
            run_id: RUN,
            lease,
            expected,
            rows,
        }
    }
}

fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: source_key.to_owned(),
        content: content.as_object().unwrap().clone(),
    }
}

/// One completed model step as the Runtime hands it to the Store: the step
/// opened, then the model's completed call with its completion usage. A real
/// model always reports usage with a completed answer, and the context meter
/// (V-19) is derived from it.
fn model_step(prefix: &str, reply: Value) -> [RunCommitRow; 2] {
    [
        row(
            RunRowKind::StepStarted,
            &format!("{prefix}-step"),
            json!({}),
        ),
        row(
            RunRowKind::ModelCall,
            &format!("{prefix}-model"),
            json!({
                "outcome": "completed", "attempts": 1, "retries": [], "usage": usage(), "message": reply,
            }),
        ),
    ]
}

fn reply(calls: &[&str]) -> Value {
    reply_text("", calls)
}

fn reply_text(text: &str, calls: &[&str]) -> Value {
    json!({"role": "assistant", "content": text, "tool_calls": calls.iter().map(|id| json!({
        "id": id, "name": "fixture", "arguments": {"raw": true},
    })).collect::<Vec<_>>()})
}

fn dispatch(call_id: &str) -> RunCommitRow {
    row(
        RunRowKind::ToolDispatched,
        &format!("dispatch-{call_id}"),
        json!({
            "call_id": call_id, "arguments": {"effective": true}, "allow_basis": {"kind": "fixture"},
        }),
    )
}

fn tool_result(call_id: &str, outcome: &str) -> RunCommitRow {
    row(
        RunRowKind::ToolEnded,
        &format!("result-{call_id}"),
        json!({
            "call_id": call_id, "outcome": outcome,
            "message": {"role": "tool", "tool_call_id": call_id, "content": "fixture result"},
        }),
    )
}

fn ending() -> [RunCommitRow; 2] {
    [
        row(
            RunRowKind::StepEnded,
            "end-step",
            json!({"outcome": "completed"}),
        ),
        row(
            RunRowKind::RunEnded,
            "end-run",
            json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
            }),
        ),
    ]
}

#[tokio::test]
async fn a_terminal_commit_declares_no_execution_sample() {
    let (fixture, _, lease, expected) = Fixture::start().await;
    let provider = fixture.provider().await;
    let model = model_step("answer", reply_text("answer", &[]));
    let open = provider.commit_run(fixture.request(&lease, expected, &model)).await.unwrap();
    let RunCommitOutcome::Committed { lease_remaining_seconds, version, .. } = open else {
        panic!("a non-terminal batch commits")
    };
    let sample = lease_remaining_seconds.expect("a non-terminal batch declares remaining seconds");
    assert!((0.0..=30.0).contains(&sample), "the sample is the live credential's remaining seconds: {sample}");
    let terminal = ending();
    let closed = provider.commit_run(fixture.request(&lease, version, &terminal)).await.unwrap();
    let RunCommitOutcome::Committed { lease_remaining_seconds, .. } = closed else {
        panic!("the run-ending batch commits")
    };
    assert_eq!(
        lease_remaining_seconds, None,
        "deleting the credential in this transaction declares no execution-right sample"
    );
}

// @proves TS-05 SV-15
// @scenario toolsource-prepare-resume@d55b2f27da28d72c
#[test]
fn takeover_recovers_committed_tool_discovery_from_the_view() {
    for source in [
        json!({"name":"fixture", "kind":"mcp", "status":"ok", "tools":[]}),
        json!({"name":"fixture", "kind":"mcp", "status":"failed", "reason":"fixture unavailable"}),
    ] {
        let (fixture, mut first, old, initial) = current(Fixture::start);
        let discovery = [row(RunRowKind::ToolsResolved, "discovery", json!({"mode":"initial","sources":[source.clone()]}))];
        let version = committed(first.commit_run(fixture.request(&old, initial, &discovery)).unwrap());
        let step = model_step("first", reply(&[]));
        let head = committed(first.commit_run(fixture.request(&old, version, &step)).unwrap());
        let control = fixture.inspect();
        assert_eq!(control.execute(
            "DELETE FROM journal WHERE session_id=?1 AND agent_id=?2 AND seq=?3 AND type='tools.resolved'",
            params![&fixture.session, AGENT, i64::try_from(version.journal_seq).unwrap()],
        ).unwrap(), 1);
        assert_eq!(control.query_row("SELECT max(seq) FROM journal WHERE session_id=?1 AND agent_id=?2",
            params![&fixture.session, AGENT], |row| row.get::<_, i64>(0)).unwrap(), i64::try_from(head.journal_seq).unwrap());
        assert_eq!(control.execute(
            "UPDATE lease SET expires_at=unixepoch('subsec') - 1 WHERE session_id=?1 AND agent_id=?2",
            params![&fixture.session, AGENT],
        ).unwrap(), 1);
        let mut second = fixture.connect();
        let new = fixture.claim(&mut second, "second-node");
        let run = second.open_run(&fixture.session, AGENT, "proposed", &new)
            .unwrap().expect("takeover must resume the original run");
        let catalogue = run.snapshot.tool_sources.as_sources().unwrap();
        assert_eq!(serde_json::to_value(&catalogue["fixture"]).unwrap(), source);
    }
}

fn committed(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("expected a fresh commit")
    };
    version
}

/// The version an exact replay's receipt names, for the assertions that
/// compare a replay against the version its original commit returned. The
/// receipt's range and preceding position are asserted by name where they
/// are the subject of a test.
fn replayed(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::AlreadyCommitted {
        receipt: ReplayReceipt { version, .. },
    } = outcome
    else {
        panic!("expected an exact replay")
    };
    version
}

fn count(connection: &Connection, query: &str) -> i64 {
    connection.query_row(query, [], |row| row.get(0)).unwrap()
}

fn journal_sequence(connection: &Connection, session: &str) -> Vec<(u64, Option<String>)> {
    connection
        .prepare("SELECT seq, source_key FROM journal WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq")
        .unwrap()
        .query_map(params![session, AGENT], |row| {
            let seq: i64 = row.get(0)?;
            let seq = u64::try_from(seq).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, seq))?;
            Ok((seq, row.get(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

// @proves J-03
#[tokio::test]
async fn journal_assigns_consecutive_numbers_to_competing_batches_at_commit() {
    let (fixture, worker, lease, initial) = Fixture::start().await;
    drop(worker);
    let left = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    let right = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    let observer = fixture.inspect();
    let before = journal_sequence(&observer, &fixture.session);
    assert_eq!(
        before.iter().map(|row| row.0).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(initial.journal_seq, 3);

    let step = |name: &str| {
        let [start, model] = model_step(name, reply(&[]));
        [
            start,
            model,
            row(
                RunRowKind::StepEnded,
                &format!("{name}-close"),
                json!({"outcome":"completed"}),
            ),
        ]
    };
    let first = step("first-candidate");
    let second = step("second-candidate");
    assert_eq!(journal_sequence(&observer, &fixture.session), before);
    let (one, two) = tokio::join!(
        left.commit_run(fixture.request(&lease, initial, &first)),
        right.commit_run(fixture.request(&lease, initial, &second)),
    );
    let (winner, loser, after_winner) = match (one, two) {
        (Ok(won), Err(StoreError::RequestConflict)) => (&first, &second, committed(won)),
        (Err(StoreError::RequestConflict), Ok(won)) => (&second, &first, committed(won)),
        other => panic!("one batch must commit and the other must conflict: {other:?}"),
    };
    let numbered = |start: u64, batch: &[RunCommitRow]| {
        (start..)
            .zip(batch.iter().map(|row| Some(row.source_key.clone())))
            .collect::<Vec<_>>()
    };
    let mut expected = before;
    expected.extend(numbered(4, winner));
    assert_eq!(after_winner.journal_seq, 6);
    assert_eq!(journal_sequence(&observer, &fixture.session), expected);

    let finish = committed(
        left.commit_run(fixture.request(&lease, after_winner, loser))
            .await
            .unwrap(),
    );
    expected.extend(numbered(7, loser));
    assert_eq!(finish.journal_seq, 9);
    assert_eq!(
        replayed(
            right
                .commit_run(fixture.request(&lease, after_winner, loser))
                .await
                .unwrap()
        ),
        finish
    );
    assert_eq!(journal_sequence(&observer, &fixture.session), expected);

    let duplicate = observer.execute(
        "INSERT INTO journal (session_id, agent_id, seq, type, source_key, occurred_at,
            format_version, content, content_digest, product_id)
         SELECT session_id, 'fixture-other-agent', seq, type, 'fixture-unused-source', occurred_at,
            format_version, content, content_digest, product_id
         FROM journal WHERE session_id = ?1 AND agent_id = ?2 AND seq = 1",
        params![fixture.session, AGENT],
    );
    assert!(matches!(
        duplicate,
        Err(rusqlite::Error::SqliteFailure(error, _))
            if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
    ));
    assert_eq!(journal_sequence(&observer, &fixture.session), expected);
}

#[test]
fn a_session_head_behind_its_subject_rejects_the_batch_without_writing() {
    let (fixture, mut worker, lease, version) = current(Fixture::start);
    let observer = fixture.inspect();
    let rows = journal_sequence(&observer, &fixture.session);
    let head = i64::try_from(version.journal_seq).unwrap();
    observer
        .execute("UPDATE view_agent SET journal_head = ?1", [head - 1])
        .unwrap();
    let batch = model_step("first", reply(&[]));
    assert!(matches!(
        worker.commit_run(fixture.request(&lease, version, &batch)),
        Err(StoreError::InconsistentState)
    ));
    assert_eq!(journal_sequence(&observer, &fixture.session), rows);
    assert_eq!(count(&observer, "SELECT journal_head FROM view_agent"), head - 1);
    assert_eq!(count(&observer, "SELECT folded_through FROM view_agent"), head);
    assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 1);
}

#[test]
fn resumed_wall_budget_uses_the_persisted_start_on_the_database_clock() {
    let (fixture, mut worker, lease, _) = current(Fixture::start);
    let observer = fixture.inspect();
    observer
        .execute(
            "UPDATE view_agent SET started_at = unixepoch('subsec') - 60",
            [],
        )
        .unwrap();
    let elapsed = || -> f64 {
        observer
            .query_row(
                "SELECT unixepoch('subsec') - started_at FROM view_agent",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };
    let before = elapsed();
    let resumed = worker
        .open_run(&fixture.session, AGENT, RUN, &lease)
        .unwrap()
        .unwrap();
    let after = elapsed();
    assert_eq!(resumed.kind, OpenedRunKind::Resumed);
    assert!((before..=after).contains(&resumed.snapshot.elapsed_wall_seconds));
    observer
        .execute(
            "UPDATE view_agent SET started_at = unixepoch('subsec') + 3600",
            [],
        )
        .unwrap();
    let future = worker
        .open_run(&fixture.session, AGENT, RUN, &lease)
        .unwrap()
        .unwrap();
    assert_eq!(future.snapshot.elapsed_wall_seconds, 0.0);
}

// @scenario step-close-batch@810e5b7adcd994bc
// @proves C-03 C-05 C-07
#[tokio::test]
async fn a_step_close_batch_carries_its_buffered_tool_results_in_one_transaction() {
    // C-03/C-05: the runtime buffers tool.ended drafts and lands them with the
    // step.ended close in ONE fenced transaction; the batch replays as a whole.
    let (fixture, _worker, old, expected) = Fixture::start().await;
    let store = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    let model = model_step("first", reply(&["call-1"]));
    let after_model = committed(
        store
            .commit_run(fixture.request(&old, expected, &model))
            .await
            .unwrap(),
    );
    let dispatch = [dispatch("call-1")];
    let after_dispatch = committed(
        store
            .commit_run(fixture.request(&old, after_model, &dispatch))
            .await
            .unwrap(),
    );
    // The close batch: buffered tool result first, step end last (R-04 order).
    let close = [
        tool_result("call-1", "completed"),
        row(
            RunRowKind::StepEnded,
            "close-step-1",
            json!({"outcome": "completed"}),
        ),
    ];
    let close_request = fixture.request(&old, after_dispatch, &close);
    let outcome = store.commit_run(close_request).await.unwrap();
    let version = committed(outcome);
    assert_eq!(version.journal_seq, after_dispatch.journal_seq + 2);
    let connection = fixture.inspect();
    assert_eq!(
        count(
            &connection,
            "SELECT count(*) FROM journal WHERE type IN ('tool.ended', 'step.ended')"
        ),
        2
    );
    assert_eq!(
        count(
            &connection,
            "SELECT count(*) FROM journal WHERE commit_first_seq IS NOT NULL AND type = 'step.ended'"
        ),
        1,
        "the close batch's last row carries the replay anchor for the whole batch"
    );
    // C-02: the anchor's value is the sequence the batch's first row took, i.e.
    // one past the version the batch was planned from. A replay reads this
    // column to bound the original batch, so it must name the real first row.
    let (first_seq, tool_seq, step_seq, anchor_first, anchor_last): (
        i64,
        i64,
        i64,
        Option<i64>,
        i64,
    ) = connection
        .query_row(
            "SELECT min(seq),
                    (SELECT seq FROM journal WHERE type = 'tool.ended' AND source_key = 'result-call-1'),
                    (SELECT seq FROM journal WHERE type = 'step.ended' AND source_key = 'close-step-1'),
                    (SELECT commit_first_seq FROM journal WHERE source_key = 'close-step-1'),
                    (SELECT seq FROM journal WHERE source_key = 'close-step-1' AND commit_first_seq IS NOT NULL)
             FROM journal WHERE type IN ('tool.ended', 'step.ended')",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
        )
        .unwrap();
    let expected_first = i64::try_from(after_dispatch.journal_seq).unwrap() + 1;
    let expected_last = i64::try_from(version.journal_seq).unwrap();
    assert_eq!(
        (first_seq, tool_seq, step_seq),
        (expected_first, expected_first, expected_last)
    );
    assert_eq!(
        anchor_first,
        Some(expected_first),
        "the anchor names the batch's first row"
    );
    assert_eq!(
        anchor_last, expected_last,
        "only the batch's last row carries the anchor"
    );
    // C-02: an identical replay is idempotent, a changed batch is refused.
    let replay = fixture.request(&old, after_dispatch, &close);
    assert!(matches!(
        store.commit_run(replay).await.unwrap(),
        RunCommitOutcome::AlreadyCommitted { .. }
    ));
}

// @scenario store-commit-failure-recovery@ef93150f43fb9877
// @scenario terminal-takeover@8f1edcc33f8037f3
// @proves T-10 T-13 C-01 C-02 L-05
#[tokio::test]
async fn terminal_batch_releases_its_lease_and_replays_without_touching_a_new_run() {
    // C-01, C-02, T-10, T-13: end and release share a transaction with the closing step.
    let (fixture, mut other, old, expected) = Fixture::start().await;
    let worker = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    let model = model_step("first", reply(&[]));
    let before_end = committed(
        worker
            .commit_run(fixture.request(&old, expected, &model))
            .await
            .unwrap(),
    );
    let end = ending();
    let result = worker
        .commit_run(fixture.request(&old, before_end, &end))
        .await
        .unwrap();
    let RunCommitOutcome::Committed {
        previous,
        version,
        delta,
        ..
    } = result
    else {
        panic!("expected terminal commit")
    };
    assert_eq!(previous, before_end);
    assert_eq!(delta.step, Some(RunCommitStep::Ended { number: 1 }));
    assert!(delta.session_became_idle);
    assert_eq!(version.journal_seq, before_end.journal_seq + 2);
    let observer = fixture.inspect();
    assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 0);
    assert_eq!(
        count(
            &observer,
            "SELECT count(*) FROM view_agent WHERE status = 'idle' AND last_outcome = 'completed'"
        ),
        1
    );

    fixture.admit("new").await;
    let new = fixture.claim(&mut other, "new-node");
    let next = other
        .open_run(&fixture.session, AGENT, "next", &new)
        .unwrap()
        .unwrap();
    assert_eq!(next.kind, OpenedRunKind::Started);
    assert!(next.snapshot.open_step.is_none());
    assert!(next.snapshot.last_step_ended.is_none());
    assert_eq!(next.snapshot.context.len(), 3);

    assert_eq!(
        replayed(
            other
                .commit_run(fixture.request(&old, before_end, &end))
                .unwrap()
        ),
        version
    );
    let mut changed = ending();
    changed[1].content["stop_reason"]["text"] = json!("different");
    assert!(matches!(
        other.commit_run(fixture.request(&new, before_end, &changed)),
        Err(StoreError::RequestConflict)
    ));
    assert!(matches!(
        other.commit_run(fixture.request(&new, before_end, &end[1..])),
        Err(StoreError::RequestConflict)
    ));
    assert!(matches!(
        other.commit_run(fixture.request(
            &old,
            next.snapshot.version,
            &model_step("late", reply(&[]))
        )),
        Err(StoreError::LeaseDenied)
    ));
    assert!(matches!(
        other.commit_run(fixture.request(
            &new,
            next.snapshot.version,
            &model_step("old-run", reply(&[]))
        )),
        Err(StoreError::RequestConflict)
    ));
    assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 1);
    assert_eq!(
        count(
            &observer,
            "SELECT count(*) FROM journal WHERE type = 'run.ended'"
        ),
        1
    );
}

#[test]
fn terminal_batch_declares_idle_only_within_its_own_product_and_session() {
    for (other_product, other_session, becomes_idle) in [
        (PRODUCT.product_id, None, false),
        ("another-product", None, true),
        (PRODUCT.product_id, Some("another-session"), true),
    ] {
        let (fixture, mut worker, lease, initial) = current(Fixture::start);
        let observer = fixture.inspect();
        observer.execute(
            "INSERT INTO view_agent
             (product_id, session_id, agent_id, parent_agent_id, creation_state, status,
              run_id, folded_through, rev, agent_rev, inbox_rev)
             VALUES (?1, ?2, 'other-agent', ?3, 'created', 'running', 'other-run', 1, 1, 1, 0)",
            params![other_product, other_session.unwrap_or(&fixture.session), AGENT],
        ).unwrap();
        let model = model_step("first", reply(&[]));
        let RunCommitOutcome::Committed { version, delta, .. } = worker
            .commit_run(fixture.request(&lease, initial, &model))
            .unwrap()
        else {
            panic!("expected a fresh step commit");
        };
        assert!(!delta.session_became_idle);

        // A queued input has no active Run and does not prevent the transition.
        current(|| fixture.admit("queued"));
        let end = ending();
        let closing = fixture.request(&lease, version, &end);
        let RunCommitOutcome::Committed { delta, .. } = worker.commit_run(closing).unwrap()
        else {
            panic!("expected a fresh terminal commit");
        };
        assert_eq!(delta.session_became_idle, becomes_idle);
        assert!(matches!(
            worker.commit_run(fixture.request(&lease, version, &end)).unwrap(),
            RunCommitOutcome::AlreadyCommitted { .. }
        ));
    }
}

// @scenario execution-outcome-edges@07a51664c29b33f8
// @proves EX-03 C-04
#[test]
fn every_terminal_outcome_rejects_all_late_row_kinds_without_partial_state() {
    for (outcome, reason) in [
        ("completed", "model_completed"),
        ("failed", "failed"),
        ("interrupted", "user_stopped"),
    ] {
        let (fixture, mut writer, lease, initial) = current(Fixture::start);
        let observer = fixture.inspect();
        let open = committed(writer.commit_run(fixture.request(
            &lease, initial, &model_step("terminal", reply(&[])),
        )).unwrap());
        let mut end = ending();
        end[0].content["outcome"] = json!(outcome);
        end[1].content["outcome"] = json!(outcome);
        end[1].content["stop_reason"] = json!({"kind": reason, "text": "fixture terminal"});
        if outcome != "completed" {
            end[1].content.insert("message".into(), json!({"role":"system-reminder", "kind":"fixture",
                "content":"fixture terminal", "title":"Fixture", "timestamp":0,
                "metadata":{}, "payload":{}}));
        }
        let final_version = committed(writer.commit_run(fixture.request(&lease, open, &end)).unwrap());
        assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 0);
        let before: Vec<(i64, String, String)> = observer.prepare(
            "SELECT seq, type, content FROM journal ORDER BY seq",
        ).unwrap().query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap().collect::<Result<_, _>>().unwrap();
        let view: (String, String, i64) = observer.query_row(
            "SELECT status, last_outcome, rev FROM view_agent", [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).unwrap();
        assert_eq!((view.0.as_str(), view.1.as_str()), ("idle", outcome));
        let model = model_step("late", reply(&[]));
        for draft in [model[0].clone(), model[1].clone(), dispatch("late-tool"),
            tool_result("late-tool", "completed"), end[1].clone()] {
            let late = [RunCommitRow { source_key: format!("late-{}", draft.source_key), ..draft }];
            assert!(writer.commit_run(fixture.request(&lease, final_version, &late)).is_err());
        }
        let after: Vec<(i64, String, String)> = observer.prepare(
            "SELECT seq, type, content FROM journal ORDER BY seq",
        ).unwrap().query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap().collect::<Result<_, _>>().unwrap();
        assert_eq!(after, before);
        let after_view: (String, String, i64) = observer.query_row(
            "SELECT status, last_outcome, rev FROM view_agent", [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).unwrap();
        assert_eq!(after_view, view);
        assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 0);
    }
}

// @scenario journal-lease-expired@707f895d78324eec
// @scenario persistent-tool-call-identity@d75039b27c67debf
// @proves T-11 T-12 T-14 S-07
#[test]
fn open_step_reopens_with_original_reply_and_distinct_tool_states() {
    let (fixture, mut first, old, start) = current(Fixture::start);
    let mut original = reply(&["pending", "in-flight", "first", "second"]);
    let model = model_step("first", original.clone());
    let open = committed(
        first
            .commit_run(fixture.request(&old, start, &model))
            .unwrap(),
    );
    let results = [
        dispatch("in-flight"),
        dispatch("first"),
        dispatch("second"),
        tool_result("second", "completed"),
        tool_result("first", "completed"),
    ];
    let tools = committed(
        first
            .commit_run(fixture.request(&old, open, &results))
            .unwrap(),
    );
    let observer = fixture.inspect();
    let model_at: f64 = observer.query_row(
        "SELECT occurred_at FROM journal WHERE type = 'model.call' AND run_id = ?1",
        [RUN], |row| row.get(0),
    ).unwrap();
    original["timestamp"] = json!(model_at);
    observer
        .execute("UPDATE lease SET expires_at = 0", [])
        .unwrap();
    assert!(matches!(
        first.commit_run(fixture.request(&old, tools, &ending())),
        Err(StoreError::LeaseDenied)
    ));
    drop(first);

    let mut second = fixture.connect();
    let new = fixture.claim(&mut second, "takeover");
    let resumed = second
        .open_run(&fixture.session, AGENT, "unused", &new)
        .unwrap()
        .unwrap();
    assert_eq!(resumed.kind, OpenedRunKind::Resumed);
    assert_eq!(resumed.run_id, RUN);
    assert_eq!(resumed.snapshot.version, tools);
    assert_eq!(resumed.snapshot.step, 1);
    let open_step = resumed.snapshot.open_step.unwrap();
    assert_eq!(open_step.model_outcome, ModelCallOutcome::Completed);
    assert_eq!(open_step.reply, Some(original));
    assert_eq!(
        open_step
            .tools
            .iter()
            .map(|tool| tool.call_id.as_str())
            .collect::<Vec<_>>(),
        ["pending", "in-flight", "first", "second"]
    );
    assert!(matches!(
        open_step.tools[0].state,
        CommittedToolState::Pending
    ));
    let CommittedToolState::Dispatched { content } = &open_step.tools[1].state else {
        panic!("dispatched call must be available for recovery")
    };
    assert_eq!(content["arguments"], json!({"effective": true}));
    assert!(matches!(
        open_step.tools[2].state,
        CommittedToolState::Ended { .. }
    ));
    assert_eq!(
        open_step
            .completed_tools
            .iter()
            .map(|message| message["tool_call_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["second", "first"]
    );
    assert_eq!(resumed.snapshot.context.len(), 4);
    assert!(matches!(
        second.intake_step(&fixture.session, AGENT, RUN, &new),
        Err(StoreError::RequestConflict)
    ));
    assert!(matches!(
        second.commit_run(fixture.request(&new, tools, &ending())),
        Err(StoreError::RequestConflict)
    ));
    assert!(matches!(
        second.commit_run(fixture.request(&new, tools, &model_step("restart", reply(&[])))),
        Err(StoreError::RequestConflict)
    ));

    let mut unknown = tool_result("in-flight", "interrupted");
    unknown
        .content
        .insert("interruption".to_owned(), json!("unknown"));
    let closed = [
        tool_result("pending", "denied"),
        unknown,
        ending()[0].clone(),
    ];
    let version = committed(
        second
            .commit_run(fixture.request(&new, tools, &closed))
            .unwrap(),
    );
    let reopened = second
        .open_run(&fixture.session, AGENT, "unused", &new)
        .unwrap()
        .unwrap();
    assert!(reopened.snapshot.open_step.is_none());
    let closed_step = reopened.snapshot.last_step_ended.unwrap();
    assert_eq!(closed_step.number.get(), 1);
    assert_eq!(closed_step.content["outcome"], "completed");
    assert_eq!(reopened.snapshot.version, version);
    assert!(matches!(
        second.commit_run(fixture.request(&new, version, &model_step("reuse", reply(&["first"])))),
        Err(StoreError::RequestConflict)
    ));
}

// @proves C-01 C-02 C-07 T-13 L-05
#[test]
fn sql_failures_roll_back_following_step_and_terminal_lease() {
    let (fixture, mut worker, lease, initial) = current(Fixture::start);
    let observer = fixture.inspect();
    let before_model = journal_sequence(&observer, &fixture.session);
    let model = model_step("first", reply(&[]));
    assert!(matches!(
        worker.commit_run(fixture.request(&lease, initial, &model[..1])),
        Err(StoreError::RequestConflict)
    ));
    observer
        .execute_batch(
            "CREATE TRIGGER fail_model BEFORE INSERT ON journal WHEN NEW.type = 'model.call'
        BEGIN SELECT RAISE(ABORT, 'injected model write failure'); END;",
        )
        .unwrap();
    assert!(matches!(
        worker.commit_run(fixture.request(&lease, initial, &model)),
        Err(StoreError::Backend(_))
    ));
    assert_eq!(
        count(
            &observer,
            "SELECT count(*) FROM journal WHERE type = 'step.started'"
        ),
        0
    );
    assert_eq!(count(&observer, "SELECT count(*) FROM view_context"), 1);
    assert_eq!(count(&observer, "SELECT step FROM view_agent"), 0);
    assert_eq!(journal_sequence(&observer, &fixture.session), before_model);
    assert_eq!(count(&observer, "SELECT journal_head FROM view_agent"), i64::try_from(initial.journal_seq).unwrap());
    observer.execute_batch("DROP TRIGGER fail_model").unwrap();

    let open = committed(
        worker
            .commit_run(fixture.request(&lease, initial, &model))
            .unwrap(),
    );
    let mut expected = before_model;
    expected.extend((initial.journal_seq + 1..).zip(model.iter().map(|row| Some(row.source_key.clone()))));
    assert_eq!(journal_sequence(&observer, &fixture.session), expected);
    let [step_end, run_end] = ending();
    let illegal_tail = [step_end, run_end, dispatch("too-late")];
    assert!(matches!(
        worker.commit_run(fixture.request(&lease, open, &illegal_tail)),
        Err(StoreError::RequestConflict)
    ));
    assert_eq!(
        count(
            &observer,
            "SELECT count(*) FROM journal WHERE type = 'run.ended'"
        ),
        0
    );
    assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 1);
    observer
        .execute_batch(
            "CREATE TRIGGER fail_release BEFORE DELETE ON lease
        BEGIN SELECT RAISE(ABORT, 'injected lease release failure'); END;",
        )
        .unwrap();
    let end = ending();
    assert!(matches!(
        worker.commit_run(fixture.request(&lease, open, &end)),
        Err(StoreError::Backend(_))
    ));
    assert_eq!(
        count(
            &observer,
            "SELECT count(*) FROM journal WHERE type IN ('step.ended','run.ended')"
        ),
        0
    );
    assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 1);
    let same = worker
        .open_run(&fixture.session, AGENT, RUN, &lease)
        .unwrap()
        .unwrap();
    assert!(same.snapshot.open_step.is_some());
    assert_eq!(same.snapshot.version, open);
    observer.execute_batch("DROP TRIGGER fail_release").unwrap();
    committed(
        worker
            .commit_run(fixture.request(&lease, open, &end))
            .unwrap(),
    );
    assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 0);
}

#[test]
fn final_model_failure_and_inbox_only_revision_have_explicit_receipts() {
    let (fixture, mut worker, lease, expected) = current(Fixture::start);
    current(|| fixture.admit("late"));
    let failed = [
        row(RunRowKind::StepStarted, "open-failed", json!({})),
        row(
            RunRowKind::ModelCall,
            "failed-model",
            json!({
                "outcome": "failed", "attempts": 2,
                "retries": [{"failure_kind": "retryable", "reason": "fixture timeout", "retry_after_ms": 1000}],
                "failure_kind": "retryable", "reason": "fixture failure",
            }),
        ),
    ];
    let RunCommitOutcome::Committed {
        previous,
        version,
        delta,
        ..
    } = worker
        .commit_run(fixture.request(&lease, expected, &failed))
        .unwrap()
    else {
        panic!("expected failed-call commit")
    };
    assert_eq!(previous.journal_seq, expected.journal_seq);
    assert_eq!(previous.revision, expected.revision + 1);
    assert_eq!(version.journal_seq, expected.journal_seq + 2);
    assert!(delta.messages.is_empty());
    assert!(matches!(
        delta.step,
        Some(RunCommitStep::Open {
            model_outcome: ModelCallOutcome::Failed,
            reply: None,
            ..
        })
    ));
    let snapshot = worker
        .open_run(&fixture.session, AGENT, RUN, &lease)
        .unwrap()
        .unwrap()
        .snapshot;
    assert_eq!(
        snapshot.open_step.unwrap().model_outcome,
        ModelCallOutcome::Failed
    );
    assert_eq!(snapshot.context.len(), 1);
    assert!(matches!(
        worker.commit_run(fixture.request(&lease, expected, &ending())),
        Err(StoreError::RequestConflict)
    ));
    let close = [row(
        RunRowKind::StepEnded,
        "failed-step",
        json!({"outcome": "failed", "reason": "fixture failure"}),
    )];
    let closed = committed(
        worker
            .commit_run(fixture.request(&lease, version, &close))
            .unwrap(),
    );
    assert_eq!(closed.revision, version.revision);
    assert_eq!(closed.journal_seq, version.journal_seq + 1);
    assert_eq!(
        replayed(
            worker
                .commit_run(fixture.request(&lease, expected, &failed))
                .unwrap()
        ),
        version
    );
    let snapshot = worker
        .open_run(&fixture.session, AGENT, RUN, &lease)
        .unwrap()
        .unwrap()
        .snapshot;
    assert_eq!(
        snapshot.last_step_ended.unwrap().content["outcome"],
        "failed"
    );
    let next = worker
        .intake_step(&fixture.session, AGENT, RUN, &lease)
        .unwrap();
    assert_eq!(next.messages[0]["content"], "late");
}

#[path = "support/resolve_manual_compaction.rs"]
mod manual_compaction;

async fn admit_manual_compaction(fixture: &Fixture, provider: &SqliteProvider) {
    use anywhere_engine_store::store::PendingCompactionConfig;

    let (_, scheduled) = provider
        .submit_pending_compaction(
            PreparedUserMessage {
                product: PRODUCT,
                session_id: &fixture.session,
                agent_id: "",
                request_id: "manual",
                body: "",
                title: None,
                config: &declaration(),
                metadata: None,
            },
            PendingCompactionConfig::Inherited,
            None,
        )
        .await
        .unwrap();
    assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
}

// @proves CP-13
#[tokio::test]
async fn ordinary_completed_terminal_waits_for_manual_compaction() {
    use anywhere_engine_store::store::{CompactionScope, CompactionStore, RunWriteGuard};

    let (fixture, _, lease, expected) = Fixture::start().await;
    let provider = fixture.provider().await;
    let model = model_step("answer", reply_text("answer", &[]));
    let open = committed(provider.commit_run(fixture.request(&lease, expected, &model)).await.unwrap());
    admit_manual_compaction(&fixture, &provider).await;

    let terminal = ending();
    let request = fixture.request(&lease, open, &terminal);
    let observer = fixture.inspect();
    let before = durable_state(&observer, &fixture.session);
    let refused = provider.commit_run(request).await;
    assert!(matches!(refused, Err(StoreError::PendingManualCompaction)), "{refused:?}");
    assert_eq!(durable_state(&observer, &fixture.session), before);

    let scope = CompactionScope {
        product_id: PRODUCT.product_id,
        session_id: &fixture.session,
        agent_id: AGENT,
        run_id: RUN,
        lease: &lease,
        expected: open,
        step: 1,
    };
    let intake = provider.intake_compaction(scope, RunWriteGuard::unrestricted()).await.unwrap();
    let request = RunCommit { expected: intake.version, ..request };
    assert!(matches!(provider.commit_run(request).await, Err(StoreError::PendingManualCompaction)));
    let expected = manual_compaction::resolve_manual_compaction(
        &provider,
        CompactionScope { expected: intake.version, ..scope },
        intake.intent_through.unwrap(),
    )
    .await;
    let closed = committed(provider.commit_run(RunCommit { expected, ..request }).await.unwrap());
    assert_eq!(closed.journal_seq, expected.journal_seq + 2);
    assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 0);
}

// @proves CP-13
#[tokio::test]
async fn manual_compaction_does_not_block_mid_run_step_end_or_unsuccessful_terminal() {
    for (outcome, reason) in [("failed", "failed"), ("interrupted", "user_stopped")] {
        let (fixture, _, lease, expected) = Fixture::start().await;
        let provider = fixture.provider().await;
        let model = model_step("answer", reply_text("answer", &[]));
        let open = committed(provider.commit_run(fixture.request(&lease, expected, &model)).await.unwrap());
        admit_manual_compaction(&fixture, &provider).await;
        let step = ending();
        let stepped = committed(provider.commit_run(fixture.request(&lease, open, &step[..1])).await.unwrap());
        let terminal = [row(RunRowKind::RunEnded, "terminal", json!({
            "outcome": outcome, "stop_reason": {"kind": reason, "text": "fixture terminal"},
            "message": {"role": "system_reminder", "kind": "fixture", "content": "fixture terminal"},
        }))];
        let closed = committed(provider.commit_run(fixture.request(&lease, stepped, &terminal)).await.unwrap());
        assert_eq!(closed.journal_seq, stepped.journal_seq + 1);
        let observer = fixture.inspect();
        assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 0);
        let last_outcome: String = observer.query_row(
            "SELECT last_outcome FROM view_agent", [], |row| row.get(0),
        ).unwrap();
        assert_eq!(last_outcome, outcome);
        assert_eq!(count(&observer, "SELECT count(*) FROM inbox WHERE compaction_intent = 1"), 1);
    }
}

/// Everything a stale terminal request could change, read from an independent
/// connection: the journal, the agent document, the timeline projection and
/// the credential. Lease `expires_at` is excluded: it is the clock the test
/// itself moves, not a fact the request writes.
/// The observation watermark -- `(rev, timeline_reset_rev)` -- read with the
/// same single statement the SQLite `ObserveStore` uses (`view_agent`), so a
/// replay or a refused stale request that moved it would show here.
fn watermark(observer: &Connection, session: &str) -> (i64, i64) {
    observer
        .prepare_cached(
            "SELECT a.rev, a.timeline_reset_rev FROM view_agent AS a
              WHERE a.session_id = ?1 AND a.agent_id = ?2",
        )
        .unwrap()
        .query_row(params![session, AGENT], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
}

fn durable_state(observer: &Connection, session: &str) -> (Vec<Value>, Value, Vec<Value>) {
    let journal = observer
        .prepare_cached(
            "SELECT seq, type, run_id, step, source_key, content, content_digest, commit_first_seq,
                    commit_revision
             FROM journal WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq",
        )
        .unwrap()
        .query_map(params![session, AGENT], |row| {
            Ok(json!([
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<i64>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, String>(6)?,
                row.get::<_, Option<i64>>(7)?,
                row.get::<_, Option<i64>>(8)?,
            ]))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    let agent = observer
        .query_row(
            "SELECT status, run_id, step, open_model_seq, last_step_end_seq, folded_through, rev,
                    agent_rev, inbox_rev, finished_at, last_outcome, last_completed
             FROM view_agent WHERE session_id = ?1 AND agent_id = ?2",
            params![session, AGENT],
            |row| {
                Ok(json!([
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                    row.get::<_, Option<i64>>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, Option<f64>>(9)?,
                    row.get::<_, Option<String>>(10)?,
                    row.get::<_, Option<f64>>(11)?,
                ]))
            },
        )
        .unwrap();
    let timeline = observer
        .prepare_cached(
            "SELECT seq, idx, entry_key, last_seq, rev, run_id, step, kind, request_id, payload
             FROM view_timeline WHERE session_id = ?1 AND agent_id = ?2 ORDER BY seq, idx",
        )
        .unwrap()
        .query_map(params![session, AGENT], |row| {
            Ok(json!([
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<i64>>(6)?,
                row.get::<_, String>(7)?,
                row.get::<_, Option<String>>(8)?,
                row.get::<_, String>(9)?,
            ]))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    (journal, agent, timeline)
}

fn lease_row(observer: &Connection, session: &str) -> Option<(String, String)> {
    observer
        .query_row(
            "SELECT token, holder FROM lease WHERE session_id = ?1 AND agent_id = ?2",
            params![session, AGENT],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .unwrap()
}

/// The closing batch of the Run: the final model reply, its step end and the
/// Run end, as one text-only final batch. It is what the Runtime hands the
/// Store when a plain-text answer completes the Run, so the same object is
/// the original node's "closing transaction" and the exact replay of it.
fn text_closing(prefix: &str, text: &str) -> Vec<RunCommitRow> {
    let mut batch = Vec::with_capacity(4);
    batch.push(row(
        RunRowKind::StepStarted,
        &format!("{prefix}-step"),
        json!({}),
    ));
    batch.push(row(
        RunRowKind::ModelCall,
        &format!("{prefix}-model"),
        json!({
            "outcome": "completed", "attempts": 1, "retries": [], "usage": usage(),
            "message": reply_text(text, &[]),
        }),
    ));
    batch.extend(ending());
    batch
}

// @proves L-04 L-05 T-10 C-01 C-02
// p0-terminal-before-commit-takeover, step 3, Store layer: the original node's
// terminal request is released after its credential expired, once with nobody
// having taken over and once after another node replaced the credential. Both
// must refuse without touching the journal, the agent document, the timeline
// projection or the successor's credential; the lawful holder then closes.
// @scenario p0-terminal-before-commit-takeover@9f5e6f20ab43564f
#[tokio::test]
async fn stale_terminal_requests_are_refused_without_touching_durable_state() {
    for replaced in [false, true] {
        let (fixture, mut original, old, initial) = Fixture::start().await;
        let open = committed(
            original
                .commit_run(fixture.request(&old, initial, &model_step("first", reply(&[]))))
                .unwrap(),
        );
        let observer = fixture.inspect();
        // The original node's closing transaction, parked before COMMIT.
        let terminal = [
            row(
                RunRowKind::StepEnded,
                "original-end-step",
                json!({"outcome": "completed"}),
            ),
            row(
                RunRowKind::RunEnded,
                "original-end-run",
                json!({
                    "outcome": "completed",
                    "stop_reason": {"kind": "model_completed", "text": "original node reply"},
                }),
            ),
        ];
        let before = durable_state(&observer, &fixture.session);
        let held = lease_row(&observer, &fixture.session);
        let watermark_before = watermark(&observer, &fixture.session);
        assert_eq!(
            held.as_ref().map(|(_, holder)| holder.as_str()),
            Some("first-node")
        );

        // The database clock, not a sleep: the row is due now and nobody claimed it.
        let due = observer
            .query_row("SELECT unixepoch('subsec') - 1", [], |row| {
                row.get::<_, f64>(0)
            })
            .unwrap();
        assert_eq!(
            observer
                .execute(
                    "UPDATE lease SET expires_at = ?3 WHERE session_id = ?1 AND agent_id = ?2",
                    params![&fixture.session, AGENT, due],
                )
                .unwrap(),
            1
        );
        assert_eq!(
            lease_row(&observer, &fixture.session),
            held,
            "the expired credential is still the stored one: nobody took over"
        );
        assert!(matches!(
            original.commit_run(fixture.request(&old, open, &terminal)),
            Err(StoreError::LeaseDenied)
        ));
        assert_eq!(durable_state(&observer, &fixture.session), before);
        assert_eq!(lease_row(&observer, &fixture.session), held);
        assert_eq!(
            watermark(&observer, &fixture.session),
            watermark_before,
            "a refused expired credential does not move the observation watermark"
        );

        if replaced {
            let mut successor = fixture.connect();
            let new = fixture.claim(&mut successor, "second-node");
            let resumed = successor
                .open_run(&fixture.session, AGENT, "proposed-by-successor", &new)
                .unwrap()
                .unwrap();
            assert_eq!(
                (resumed.kind, resumed.run_id.as_str()),
                (OpenedRunKind::Resumed, RUN)
            );
            assert_eq!(
                resumed.snapshot.version, open,
                "the refused request left the committed position intact"
            );
            let current = lease_row(&observer, &fixture.session);
            assert_eq!(
                current.as_ref().map(|(_, holder)| holder.as_str()),
                Some("second-node")
            );
            assert_ne!(current, held);
            let after_takeover = durable_state(&observer, &fixture.session);
            assert_eq!(
                after_takeover.0, before.0,
                "a takeover writes no journal fact"
            );

            // The original node's request is released again, now against the successor.
            assert!(matches!(
                original.commit_run(fixture.request(&old, open, &terminal)),
                Err(StoreError::LeaseDenied)
            ));
            assert_eq!(durable_state(&observer, &fixture.session), after_takeover);
            assert_eq!(
                lease_row(&observer, &fixture.session),
                current,
                "the refused request did not delete the successor's credential"
            );
            // Its read-only confirmation sees nothing durable, so it cannot
            // conclude that its batch had committed.
            let runtime = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
                .await
                .unwrap();
            assert_eq!(
                runtime
                    .confirm_terminal_commit(fixture.request(&old, open, &terminal))
                    .await
                    .unwrap(),
                None
            );
            assert_eq!(durable_state(&observer, &fixture.session), after_takeover);
            assert_eq!(
                watermark(&observer, &fixture.session),
                watermark_before,
                "a refused replaced credential does not move the observation watermark"
            );

            // The lawful holder closes the same Run; the original reply never
            // becomes a fact and there is exactly one terminal.
            let closed = committed(
                successor
                    .commit_run(fixture.request(&new, open, &ending()))
                    .unwrap(),
            );
            assert_eq!(closed.journal_seq, open.journal_seq + 2);
            assert_eq!(lease_row(&observer, &fixture.session), None);
            let after = durable_state(&observer, &fixture.session);
            assert_eq!(
                count(
                    &observer,
                    "SELECT count(*) FROM journal WHERE type IN ('run.started', 'run.ended')"
                ),
                2
            );
            assert_eq!(
                after.0.iter().filter(|fact| fact[1] == "run.ended").count(),
                1
            );
            assert!(
                after.0.iter().all(|fact| {
                    !fact[4]
                        .as_str()
                        .is_some_and(|key| key.starts_with("original-end"))
                }),
                "the original node's closing never becomes a fact"
            );
            // Idle, still naming the Run it closed, at the one step it ran.
            assert_eq!(
                after.1.as_array().unwrap()[..3],
                [json!("idle"), json!(RUN), json!(1)]
            );
            assert!(matches!(
                original.commit_run(fixture.request(&old, open, &terminal)),
                Err(StoreError::LeaseDenied)
            ));
            assert_eq!(durable_state(&observer, &fixture.session), after);
        } else {
            // Nobody took over: the original credential is due but the row is
            // still its own. A terminal batch written under it is refused too.
            assert!(matches!(
                original.commit_run(fixture.request(&old, open, &ending())),
                Err(StoreError::LeaseDenied)
            ));
            assert_eq!(durable_state(&observer, &fixture.session), before);
            assert_eq!(lease_row(&observer, &fixture.session), held);
            assert_eq!(
                original
                    .lease_status(&fixture.session, AGENT, &old)
                    .unwrap(),
                LeaseStatus::Lost
            );
        }
    }
}

// @proves C-02 C-01 T-10 L-05 MB-02
// p0-terminal-after-commit-notification-loss, step 4, Store layer: the
// closing transaction committed but the Runtime never received the receipt.
// The same stable identity and content are submitted again, and the read-only
// confirmation the Runtime uses after an ambiguous commit is asked first.
// Both answer with the committed terminal; the journal, the agent document,
// the timeline projection (the observation version a subscriber resumes from)
// and the released credential stay exactly as the commit left them.
// @scenario p0-terminal-after-commit-notification-loss@f0f46e7bd96a4ff0
#[tokio::test]
async fn a_resubmitted_terminal_batch_returns_the_committed_end_without_writing() {
    let (fixture, _worker, lease, initial) = Fixture::start().await;
    let runtime = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    let observer = fixture.inspect();
    let terminal = text_closing("closing", "the final answer");
    let foreign = RunCommit {
        product_id: "another-product",
        ..fixture.request(&lease, initial, &terminal)
    };
    assert!(matches!(
        runtime.commit_run(foreign).await,
        Err(StoreError::Forbidden)
    ));
    // Nothing of this batch is durable yet: the confirmation sees no anchor.
    assert_eq!(
        runtime
            .confirm_terminal_commit(fixture.request(&lease, initial, &terminal))
            .await
            .unwrap(),
        None
    );
    let RunCommitOutcome::Committed {
        previous,
        version: closed,
        delta,
        ..
    } = runtime
        .commit_run(fixture.request(&lease, initial, &terminal))
        .await
        .unwrap()
    else {
        panic!("expected the terminal commit")
    };
    assert_eq!(previous, initial);
    assert_eq!(closed.journal_seq, initial.journal_seq + 4);
    assert!(matches!(
        delta.step,
        Some(RunCommitStep::Ended { number: 1 })
    ));
    assert!(
        delta.observation.is_some(),
        "the text-only final batch carries its public documents"
    );
    let after_commit = durable_state(&observer, &fixture.session);
    assert_eq!(runtime.confirm_terminal_commit(foreign).await.unwrap(), None);
    assert_eq!(lease_row(&observer, &fixture.session), None);
    let observation_version = |state: &Vec<Value>| {
        state
            .iter()
            .map(|card| (card[0].clone(), card[3].clone(), card[4].clone()))
            .collect::<Vec<_>>()
    };
    let committed_observation = observation_version(&after_commit.2);
    // The receipt the Store declares for this batch, from its own anchor and
    // the subject's journal: the batch occupies the four sequences after the
    // version it followed, and the subject's last sequence before it is that
    // version's own. Neither path below derives any of this from `initial`.
    let expected = ReplayReceipt {
        version: closed,
        first_seq: NonZeroU64::new(initial.journal_seq + 1).unwrap(),
        preceding: Some(NonZeroU64::new(initial.journal_seq).unwrap()),
    };

    // The receipt was lost: the Runtime confirms read-only, then resubmits the
    // very same request. Neither path may write.
    let watermark_before = watermark(&observer, &fixture.session);
    assert_eq!(
        runtime
            .confirm_terminal_commit(fixture.request(&lease, initial, &terminal))
            .await
            .unwrap(),
        Some(expected)
    );
    let RunCommitOutcome::AlreadyCommitted { receipt } = runtime
        .commit_run(fixture.request(&lease, initial, &terminal))
        .await
        .unwrap()
    else {
        panic!("expected an exact replay")
    };
    assert_eq!(receipt, expected);
    // A different connection to the same file answers the same.
    let mut successor = fixture.connect();
    let peer = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    assert_eq!(
        peer.confirm_terminal_commit(fixture.request(&lease, initial, &terminal))
            .await
            .unwrap(),
        Some(expected)
    );
    assert_eq!(
        replayed(
            successor
                .commit_run(fixture.request(&lease, initial, &terminal))
                .unwrap()
        ),
        closed
    );
    assert_eq!(durable_state(&observer, &fixture.session), after_commit);
    assert_eq!(lease_row(&observer, &fixture.session), None);
    assert_eq!(
        watermark(&observer, &fixture.session),
        watermark_before,
        "a replay does not move the observation watermark"
    );

    // A resubmission is not the same batch once its identity or content changes.
    let mut altered = terminal.clone();
    altered[3].content["stop_reason"]["text"] = json!("another end");
    for invalid in [
        altered.as_slice(),
        &terminal[..3],
        terminal[1..].to_vec().as_slice(),
    ] {
        assert!(matches!(
            runtime
                .confirm_terminal_commit(fixture.request(&lease, initial, invalid))
                .await,
            Err(StoreError::RequestConflict)
        ));
        assert!(matches!(
            runtime
                .commit_run(fixture.request(&lease, initial, invalid))
                .await,
            Err(StoreError::RequestConflict)
        ));
    }
    // The confirmation is for terminal batches only.
    assert!(matches!(
        runtime
            .confirm_terminal_commit(fixture.request(
                &lease,
                initial,
                &model_step("not-terminal", reply(&[]))
            ))
            .await,
        Err(StoreError::RequestConflict)
    ));
    assert_eq!(durable_state(&observer, &fixture.session), after_commit);
    assert_eq!(lease_row(&observer, &fixture.session), None);

    // The ended Run is not reopened by a later holder, and the observation
    // version a subscriber would resume from is the committed one.
    fixture.admit("next").await;
    let next = fixture.claim(&mut successor, "next-node");
    let started = successor
        .open_run(&fixture.session, AGENT, "next", &next)
        .unwrap()
        .unwrap();
    assert_eq!(started.kind, OpenedRunKind::Started);
    assert_ne!(started.run_id, RUN);
    let after_new_run = durable_state(&observer, &fixture.session);
    assert_eq!(
        observation_version(&after_new_run.2)[..committed_observation.len()],
        committed_observation[..],
        "the committed terminal cards keep their identity and revision under a new Run"
    );
    assert_eq!(
        after_new_run
            .0
            .iter()
            .filter(|fact| fact[1] == "run.ended")
            .count(),
        1,
        "one official terminal across both Runs"
    );
    // The subject's journal grew with the new Run, all of it above the batch.
    // The receipt still names the same preceding position: what the subject
    // recorded before the batch's first row did not change, and neither the
    // new Run's rows nor the caller's stale `initial` move it.
    assert!(after_new_run.0.len() > after_commit.0.len());
    assert_eq!(
        peer.confirm_terminal_commit(fixture.request(&lease, initial, &terminal))
            .await
            .unwrap(),
        Some(expected)
    );
    assert_eq!(
        replayed(
            successor
                .commit_run(fixture.request(&lease, initial, &terminal))
                .unwrap()
        ),
        closed
    );
    assert_eq!(durable_state(&observer, &fixture.session), after_new_run);
    assert_eq!(
        lease_row(&observer, &fixture.session).map(|(_, holder)| holder),
        Some("next-node".to_owned()),
        "the replay of the ended Run leaves the new Run's credential alone"
    );
}

// @proves C-02 MB-02
// The receipt of an exact replay names the subject's real preceding Journal
// position: the last sequence the same session and agent recorded before the
// batch's first row, whichever Run or writer put it there. It is what a
// consumer that knows the subject's projection watermark reconciles against,
// so it must not be the Run's own previous batch, must not move when the
// subject records more, and must not depend on what the caller expected.
#[tokio::test]
async fn a_replay_receipt_names_the_subjects_preceding_position() {
    let (fixture, mut worker, first_lease, initial) = Fixture::start().await;
    let runtime = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    let observer = fixture.inspect();
    let closed = committed(
        runtime
            .commit_run(fixture.request(
                &first_lease,
                initial,
                &[model_step("first", reply(&[])), ending()].concat(),
            ))
            .await
            .unwrap(),
    );
    assert_eq!(lease_row(&observer, &fixture.session), None);
    let run_one = journal_sequence(&observer, &fixture.session);

    // A later input and a new Run put rows of this subject above the first
    // Run: the input's intake facts and the new Run's `run.started`, none of
    // them the first Run's.
    fixture.admit("next").await;
    let lease = fixture.claim(&mut worker, "next-node");
    let opened = worker
        .open_run(&fixture.session, AGENT, "next", &lease)
        .unwrap()
        .unwrap();
    assert_eq!(opened.kind, OpenedRunKind::Started);
    let before_batch = journal_sequence(&observer, &fixture.session);
    assert!(before_batch.len() > run_one.len());
    let step = model_step("second", reply(&[]));
    let request = RunCommit {
        run_id: "next",
        ..fixture.request(&lease, opened.snapshot.version, &step)
    };
    let second = committed(runtime.commit_run(request).await.unwrap());
    assert_eq!(
        second.journal_seq,
        opened.snapshot.version.journal_seq + step.len() as u64
    );

    // The receipt names the batch's own range and, before it, the row the
    // subject recorded right before that range: here the new Run's start, not
    // the first Run's terminal and not a position derived from `expected`.
    let expected = ReplayReceipt {
        version: second,
        first_seq: NonZeroU64::new(opened.snapshot.version.journal_seq + 1).unwrap(),
        preceding: Some(NonZeroU64::new(opened.snapshot.version.journal_seq).unwrap()),
    };
    assert_ne!(expected.preceding, NonZeroU64::new(closed.journal_seq));
    assert_eq!(
        before_batch.last().map(|(seq, _)| *seq),
        expected.preceding.map(|seq| seq.get()),
        "the preceding position is the subject's last row, whoever wrote it"
    );
    assert_eq!(
        runtime.confirm_run_commit(request).await.unwrap(),
        Some(expected)
    );
    let RunCommitOutcome::AlreadyCommitted { receipt } = runtime.commit_run(request).await.unwrap()
    else {
        panic!("expected an exact replay")
    };
    assert_eq!(receipt, expected);

    // The caller's expectation does not shape the receipt: a stale position
    // from the first Run and a revision the intake already moved past both
    // answer with the same receipt.
    for stale in [
        initial,
        closed,
        RunVersion {
            revision: opened.snapshot.version.revision - 1,
            journal_seq: opened.snapshot.version.journal_seq,
        },
    ] {
        let stale = RunCommit {
            expected: stale,
            ..request
        };
        assert_eq!(
            runtime.confirm_run_commit(stale).await.unwrap(),
            Some(expected)
        );
        assert_eq!(replayed(runtime.commit_run(stale).await.unwrap()), second);
    }

    // The subject's last row before the batch is fixed once recorded. Reading
    // the receipt again still names it, from the journal and not from the caller.
    let durable = durable_state(&observer, &fixture.session);
    assert_eq!(
        runtime.confirm_run_commit(request).await.unwrap(),
        Some(expected),
        "the preceding position is read from the journal, not from the caller"
    );
    assert_eq!(durable_state(&observer, &fixture.session), durable);
}

#[tokio::test]
async fn a_suspending_dispatch_deletes_the_lease_in_that_commit() {
    let (fixture, _store, token, version) = Fixture::start().await;
    let provider = fixture.provider().await;
    let block_id = "b-0123456789abcdef0123456789abcdef";
    let mut rows = model_step("suspend", reply(&["call-1"])).to_vec();
    rows.push(dispatch("call-1"));
    rows.push(row(
        RunRowKind::WaitStarted,
        &format!("block-start:{block_id}"),
        json!({
            "awaiting": "inbox",
            "deadline": 4_000_000_000.0,
            "block_id": block_id,
            "call_id": "call-1",
        }),
    ));
    let refused = provider.commit_run_releasing_lease_guarded(
        fixture.request(&token, version, &rows),
        anywhere_engine_store::store::RunWriteGuard::new(|| Err(StoreError::WriteCancelled)),
    ).await;
    assert!(matches!(refused, Err(StoreError::WriteCancelled)), "{refused:?}");
    let db = fixture.inspect();
    assert_eq!(db.query_row("SELECT count(*) FROM lease", [], |row| row.get::<_, i64>(0)).unwrap(), 1);
    assert_eq!(db.query_row("SELECT count(*) FROM journal WHERE type = 'wait.started'", [], |row| row.get::<_, i64>(0)).unwrap(), 0);
    drop(db);
    let outcome = provider
        .commit_run_releasing_lease(fixture.request(&token, version, &rows))
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        RunCommitOutcome::Committed { lease_remaining_seconds: None, .. }
    ));
    let request = fixture.request(&token, version, &rows);
    let receipt = provider.confirm_run_releasing_lease(request).await.unwrap().unwrap();
    assert_eq!(replayed(provider.commit_run_releasing_lease(request).await.unwrap()), receipt.version);
    assert!(matches!(provider.confirm_run_commit(request).await, Err(StoreError::RequestConflict)));
    assert!(matches!(provider.commit_run(request).await, Err(StoreError::RequestConflict)));
    let db = fixture.inspect();
    assert_eq!(db.query_row("SELECT count(*) FROM lease", [], |row| row.get::<_, i64>(0)).unwrap(), 0);
    let span: i64 = db.query_row(
        "SELECT seq - commit_first_seq FROM journal WHERE type = 'wait.started'",
        [],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(span, 3, "step, model, dispatch and wait share one commit");
}

#[tokio::test]
async fn a_dispatch_and_wait_keeps_the_lease_when_the_producer_does_not_release_it() {
    let (fixture, _store, token, version) = Fixture::start().await;
    let provider = fixture.provider().await;
    let block_id = "b-0123456789abcdef0123456789abcdef";
    let mut rows = model_step("suspend", reply(&["call-1"])).to_vec();
    rows.push(dispatch("call-1"));
    rows.push(row(
        RunRowKind::WaitStarted,
        &format!("block-start:{block_id}"),
        json!({
            "awaiting": "inbox",
            "deadline": 4_000_000_000.0,
            "block_id": block_id,
            "call_id": "call-1",
        }),
    ));
    // Same rows as the suspending commit. Another call of this step is still
    // unsettled, so the producer does not declare a release (L-05).
    let outcome = provider
        .commit_run(fixture.request(&token, version, &rows))
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        RunCommitOutcome::Committed { lease_remaining_seconds: Some(_), .. }
    ));
    // L-05 / C-02. A retry cannot retroactively release the credential by
    // changing the intention of an already durable ordinary wait.
    let retry = provider.commit_run_releasing_lease(fixture.request(&token, version, &rows)).await;
    assert!(matches!(retry, Err(StoreError::RequestConflict)), "{retry:?}");
    let request = fixture.request(&token, version, &rows);
    assert!(matches!(provider.confirm_run_releasing_lease(request).await, Err(StoreError::RequestConflict)));
    assert!(provider.confirm_run_commit(request).await.unwrap().is_some());
    rows.last_mut().unwrap().content.insert("lease_released".into(), json!(true));
    assert!(matches!(provider.commit_run(fixture.request(&token, version, &rows)).await,
        Err(StoreError::RequestConflict)));
    let db = fixture.inspect();
    assert_eq!(db.query_row("SELECT count(*) FROM lease", [], |row| row.get::<_, i64>(0)).unwrap(), 1);
}
