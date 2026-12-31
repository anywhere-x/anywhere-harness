#[cfg(feature = "database-contract-tests")]
#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::num::NonZeroU16;

use std::collections::BTreeMap;

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, BoundaryIntake, BoundaryIntakeOutcome,
        CreateSessionWithBackground, CreationBackground, ForkOutcome, HookAppliedDraft, LeaseStore, LeaseToken,
        NewSession, OpenedRun, PreparedUserMessage,
        ProductSource, ProductStore, ReplayReceipt, RewindForkStore, RunCommit, RunCommitOutcome,
        RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunVersion, RunWriteGuard,
        ScheduledAdmissionStore, SessionAdmission, SessionFork, SessionRewind, StoreError, ToolState,
        hook_state,
    },
};
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};

/// A complete next-generation declaration: the policy names the one catalogue
/// entry. A session's first product input is the one that declares its
/// configuration.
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

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "tool-state-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "first-run";
const KEY: &str = "skill-sync:sample";
const PUBLIC_KEY: &str = "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n";

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: key.into(), content: content.as_object().unwrap().clone() }
}

// @proves TS-09 V-19 R-06
#[tokio::test]
async fn successful_tool_end_publishes_the_declared_value_and_its_coordinates() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("state.db");
    let writer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    writer.product_put(PRODUCT.product_id, "Fixture", PUBLIC_KEY).await.unwrap();
    let SessionAdmission::Created(session) = writer.create_session_current(
        NewSession { product: PRODUCT, request_id: "create", main_agent_id: AGENT, metadata: None },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("fresh fixture must create an agent") };
    writer.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: &session, agent_id: "", request_id: "message", body: "sync sample",
        title: None, config: &declaration(), metadata: None,
    }).await.unwrap();
    let lease = writer.acquire_lease(&session, AGENT, "first-node").await.unwrap().unwrap().token;
    let opened = writer.open_run(&session, AGENT, RUN, &lease).await.unwrap().unwrap();
    let declaration = json!({"device":"fixture-device", "version":"v1", "path":"/assets/sample/first"});
    let rows = [
        row(RunRowKind::StepStarted, "step", json!({})),
        row(RunRowKind::ModelCall, "model", json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"", "tool_calls":[{"id":"read", "name":"Skill", "arguments":{"skill":"sample"}}]},
        })),
        row(RunRowKind::ToolDispatched, "dispatch", json!({
            "call_id":"read", "arguments":{"skill":"sample"}, "allow_basis":{"kind":"fixture"},
        })),
        row(RunRowKind::ToolEnded, "result", json!({
            "call_id":"read", "outcome":"completed",
            "message":{"role":"tool", "tool_call_id":"read", "tool_name":"Skill", "content":"sample text"},
            "tool_state_update":{(KEY):declaration},
        })),
    ];
    let request = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: AGENT, run_id: RUN, lease: &lease,
        expected: opened.snapshot.version, rows: &rows,
    };
    let observer = Connection::open(path).unwrap();
    observer.execute_batch(
        "CREATE TRIGGER reject_tool_state AFTER INSERT ON view_tool_state
         BEGIN SELECT RAISE(ABORT, 'injected projection failure'); END;",
    ).unwrap();
    assert!(writer.commit_run(request).await.is_err());
    let rows_after_failure: (i64, i64) = observer.query_row(
        "SELECT (SELECT count(*) FROM journal WHERE source_key = 'result'),
                (SELECT count(*) FROM view_tool_state)",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_eq!(rows_after_failure, (0, 0));
    assert_eq!(writer.read_run_snapshot(&session, AGENT, RUN, &lease).await.unwrap().version, opened.snapshot.version);
    observer.execute_batch("DROP TRIGGER reject_tool_state").unwrap();
    let RunCommitOutcome::Committed { version, .. } = writer.commit_run(request).await
        .expect("successful tool.ended must accept and atomically publish its tool_state_update")
    else { panic!("fresh batch must commit") };
    let (fact, value, updated_run, updated_step): (String, String, String, i64) = observer.query_row(
        "SELECT j.content, t.value, t.updated_run, t.updated_step
         FROM journal j JOIN view_tool_state t USING (session_id, agent_id)
         WHERE j.session_id = ?1 AND j.agent_id = ?2 AND j.source_key = 'result' AND t.key = ?3",
        params![session, AGENT, KEY],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    ).unwrap();
    assert_eq!(serde_json::from_str::<Value>(&fact).unwrap()["tool_state_update"][KEY], declaration);
    assert_eq!(serde_json::from_str::<Value>(&value).unwrap(), declaration);
    assert_eq!((updated_run.as_str(), updated_step), (RUN, 1));
    let RunCommitOutcome::AlreadyCommitted {
        receipt: ReplayReceipt {
            version: replayed, ..
        },
    } = writer.commit_run(request).await.unwrap()
    else {
        panic!("the same batch replays exactly")
    };
    assert_eq!(replayed, version);
}

async fn next_run<S: ScheduledAdmissionStore + LeaseStore + RunIntakeStore>(
    worker: &S,
    session: &str,
    run: &str,
) -> (LeaseToken, OpenedRun) {
    worker.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: session, agent_id: "", request_id: run, body: "sync sample",
        title: None, config: &declaration(), metadata: None,
    }).await.unwrap();
    let token = worker.acquire_lease(session, AGENT, "fixture-node").await.unwrap().unwrap().token;
    let opened = worker.open_run(session, AGENT, run, &token).await.unwrap().unwrap();
    (token, opened)
}

fn tool_end_update(call: &str, update: Option<&Value>) -> RunCommitRow {
    let mut content = json!({
        "call_id":call, "outcome":"completed",
        "message":{"role":"tool", "tool_call_id":call, "tool_name":"Skill", "content":"sample text"},
    });
    if let Some(update) = update {
        content["tool_state_update"] = json!({(KEY):update});
    }
    row(RunRowKind::ToolEnded, &format!("{call}-result"), content)
}

fn opening(call: &str) -> [RunCommitRow; 3] {
    [
        row(RunRowKind::StepStarted, &format!("{call}-step"), json!({})),
        row(RunRowKind::ModelCall, &format!("{call}-model"), json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"", "tool_calls":[{"id":call, "name":"Skill", "arguments":{"skill":"sample"}}]},
        })),
        row(RunRowKind::ToolDispatched, &format!("{call}-dispatch"), json!({
            "call_id":call, "arguments":{"skill":"sample"}, "allow_basis":{"kind":"fixture"},
        })),
    ]
}

fn closing(run: &str) -> [RunCommitRow; 2] {
    [
        row(RunRowKind::StepEnded, &format!("{run}-step-end"), json!({"outcome":"completed"})),
        row(RunRowKind::RunEnded, &format!("{run}-end"), json!({
            "outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Complete"},
        })),
    ]
}

fn written(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else { panic!("fresh commit expected") };
    version
}

fn assert_state(state: &ToolState, expected: &Value, updated_run: &str) {
    let entry = state.get(KEY).expect("committed tool state");
    assert_eq!(&entry.value, expected);
    assert_eq!((&*entry.updated_run, entry.updated_step), (updated_run, 1));
}

async fn contract<S>(writer: &S, peer: &S)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + ArchiveStore + LeaseStore + ProductStore
        + RewindForkStore + RunCommitStore + RunIntakeStore,
{
    writer.product_put(PRODUCT.product_id, "Fixture", PUBLIC_KEY).await.unwrap();
    let SessionAdmission::Created(session) = writer.create_session_current(
        NewSession { product: PRODUCT, request_id: "create", main_agent_id: AGENT, metadata: None },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("fresh fixture must create an agent") };
    let original = json!({"device":"dev-a", "version":"", "path":"/assets/sample/first"});
    let changed = json!({"device":"dev-b", "version":"v2", "path":"/assets/sample/second"});
    let (lease, opened) = next_run(writer, &session, RUN).await;
    assert!(opened.snapshot.tool_state.is_empty());
    let mut first = opening("first-call").to_vec();
    first.push(tool_end_update("first-call", Some(&original)));
    let receipt = writer.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: AGENT, run_id: RUN, lease: &lease,
        expected: opened.snapshot.version, rows: &first,
    }).await.unwrap();
    let RunCommitOutcome::Committed { version, delta, .. } = receipt else { panic!("fresh state commit") };
    assert_eq!(delta.tool_state.len(), 1);
    let mut confirmed = ToolState::new();
    delta.tool_state.into_iter().for_each(|change| change.apply(&mut confirmed));
    assert_state(&confirmed, &original, RUN);
    assert!(writer.release_lease(&session, AGENT, &lease).await.unwrap());
    let successor = peer.acquire_lease(&session, AGENT, "second-node").await.unwrap().unwrap().token;
    let resumed = peer.open_run(&session, AGENT, "unused", &successor).await.unwrap().unwrap();
    assert_eq!(resumed.run_id, RUN);
    assert_eq!(resumed.snapshot.version, version);
    assert_eq!(resumed.snapshot.tool_state, confirmed);
    let first_end = written(peer.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: AGENT, run_id: RUN, lease: &successor,
        expected: version, rows: &closing(RUN),
    }).await.unwrap());

    let next = "second-run";
    let (next_lease, opened) = next_run(writer, &session, next).await;
    assert_state(&opened.snapshot.tool_state, &original, RUN);
    let head = written(writer.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: AGENT, run_id: next, lease: &next_lease,
        expected: opened.snapshot.version, rows: &opening("second-call"),
    }).await.unwrap());
    let update = [tool_end_update("second-call", Some(&changed))];
    let pending = RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: AGENT, run_id: next, lease: &next_lease,
        expected: head, rows: &update,
    };
    assert!(matches!(writer.commit_run(RunCommit { lease: &successor, ..pending }).await, Err(StoreError::LeaseDenied)));
    assert!(matches!(writer.commit_run(RunCommit { run_id: RUN, ..pending }).await, Err(StoreError::RequestConflict)));
    let still_current = peer.read_run_snapshot(&session, AGENT, next, &next_lease).await.unwrap();
    assert_eq!(still_current.version, head);
    assert_state(&still_current.tool_state, &original, RUN);
    let head = written(writer.commit_run(pending).await.unwrap());
    let RunCommitOutcome::AlreadyCommitted {
        receipt: ReplayReceipt {
            version: replayed, ..
        },
    } = writer.commit_run(pending).await.unwrap()
    else {
        panic!("the same batch replays exactly")
    };
    assert_eq!(replayed, head);
    let other_update = [tool_end_update("second-call", Some(&original))];
    assert!(matches!(writer.commit_run(RunCommit { rows: &other_update, ..pending }).await, Err(StoreError::RequestConflict)));
    let mut second_end = closing(next);
    // The second Run's committed update survives an ordinary terminal commit.
    let second_terminal = written(writer.commit_run(RunCommit { expected: head, rows: &second_end, ..pending }).await.unwrap());
    let ForkOutcome::Forked { session_id: forked, .. } = peer.fork_session(SessionFork {
        product: PRODUCT, source_session_id: &session,
        request_id: "fork", checkpoint_id: &format!("cp-{}", second_terminal.journal_seq),
    }).await.unwrap() else { panic!("fresh fork") };
    let (fork_lease, fork_open) = next_run(peer, &forked, "fork-run").await;
    assert_state(&fork_open.snapshot.tool_state, &changed, next);
    let mut deletion = opening("fork-call").to_vec();
    deletion.push(tool_end_update("fork-call", Some(&Value::Null)));
    let fork_head = written(peer.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &forked, agent_id: AGENT, run_id: "fork-run", lease: &fork_lease,
        expected: fork_open.snapshot.version, rows: &deletion,
    }).await.unwrap());
    assert!(writer.read_run_snapshot(&forked, AGENT, "fork-run", &fork_lease).await.unwrap().tool_state.is_empty());
    second_end = closing("fork-run");
    written(peer.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &forked, agent_id: AGENT, run_id: "fork-run", lease: &fork_lease,
        expected: fork_head, rows: &second_end,
    }).await.unwrap());

    let archive = ArchiveTarget { product: PRODUCT, session_id: &session };
    writer.archive_current(ArchiveSession {
        target: archive, retention_seconds: 3600.0, close_active: false, holder: "fixture-node",
    }, "archive-tool-state").await.unwrap();
    peer.restore_current(archive, "restore-tool-state").await.unwrap();
    let (lease, opened) = next_run(writer, &session, "after-archive").await;
    assert_state(&opened.snapshot.tool_state, &changed, next);
    let mut ordinary = opening("ordinary-call").to_vec();
    ordinary.push(tool_end_update("ordinary-call", None));
    ordinary.extend(closing("after-archive"));
    let RunCommitOutcome::Committed { delta, .. } = writer.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: AGENT, run_id: "after-archive", lease: &lease,
        expected: opened.snapshot.version, rows: &ordinary,
    }).await.unwrap() else { panic!("fresh tool and terminal commit") };
    assert!(delta.tool_state.is_empty());

    peer.rewind_session(SessionRewind {
        product: PRODUCT, session_id: &session, request_id: "rewind",
        checkpoint_id: &format!("cp-{}", first_end.journal_seq),
    }).await.unwrap();
    let (lease, opened) = next_run(writer, &session, "after-rewind").await;
    assert_state(&opened.snapshot.tool_state, &original, RUN);
    assert!(writer.release_lease(&session, AGENT, &lease).await.unwrap());
}

// @proves TS-09 V-19 R-06 RW-06 AR-08 F-01
#[tokio::test]
async fn sqlite_tool_state_survives_takeover_rewind_archive_and_fork() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tool-state.db");
    let writer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let peer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    contract(&writer, &peer).await;
}

// ---------------------------------------------------------------------------
// HK-15: a synchronous hook's cross-round state, the same contract on every
// Store. The assertions read only public Store behavior and the durable rows a
// reader would key on, so one body runs unchanged against SQLite, PostgreSQL
// and MySQL.
// ---------------------------------------------------------------------------

/// The `hook.applied` rows of this agent, oldest first: `(seq, step, source_key, content)`.
type AppliedRow = (i64, Option<i64>, Option<String>, Value);
/// `(key, value, updated_run, updated_step)` of one committed tool-state key.
type StateRow = (String, Value, String, i64);

/// What a test reads back from the durable store. Each provider offers the
/// same four reads against its own database.
trait HookStateProbe {
    async fn applied_rows(&mut self, session: &str) -> Vec<AppliedRow>;
    async fn tool_state_rows(&mut self, session: &str) -> Vec<StateRow>;
    /// `run_source_identity` rows of one source-key prefix, oldest first: `(source_key, kind)`.
    async fn source_identities(&mut self, session: &str, key_prefix: &str) -> Vec<(String, String)>;
    async fn unread_inputs(&mut self, session: &str) -> i64;
}

fn applied(hook_id: &str, action: &str, event: &str, state: Option<Value>) -> HookAppliedDraft {
    HookAppliedDraft {
        hook_id: hook_id.into(),
        hook_event: "step_boundary".into(),
        event_id: event.into(),
        action: action.into(),
        boundary_id: format!("b_{event}"),
        title: (action == "inject").then(|| format!("{hook_id} title")),
        text: (action == "inject").then(|| format!("{hook_id} text")),
        state,
    }
}

fn states<S: RunIntakeStore>(
    store: &S, session: &str, run: &str, lease: &LeaseToken, step: u64,
) -> impl Future<Output = BTreeMap<String, serde_json::Map<String, Value>>> + Send {
    async move {
        store.peek_step_boundary(session, AGENT, run, lease, step).await.unwrap().hook_states
    }
}

/// Close the Run's current step with one text-only model reply, so the next
/// read point opens the following step.
async fn advance_step<S: RunCommitStore + RunIntakeStore>(
    store: &S, session: &str, run: &str, lease: &LeaseToken, expected: RunVersion,
) -> RunVersion {
    let rows = [
        row(RunRowKind::StepStarted, &format!("hook-{run}-step-start-{}", expected.journal_seq), json!({})),
        row(RunRowKind::ModelCall, &format!("hook-{run}-step-model-{}", expected.journal_seq), json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"", "tool_calls":[]},
        })),
        row(RunRowKind::StepEnded, &format!("hook-{run}-step-end-{}", expected.journal_seq), json!({"outcome":"completed"})),
    ];
    let RunCommitOutcome::Committed { version, .. } = store.commit_run(RunCommit {
        product_id: PRODUCT.product_id, session_id: session, agent_id: AGENT, run_id: run,
        lease, expected, rows: &rows,
    }).await.unwrap_or_else(|error| panic!("advance_step({run}) at {expected:?}: {error:?}")) else { panic!("the step closes") };
    version
}

async fn frozen<S: RunIntakeStore>(
    store: &S, session: &str, run: &str, lease: &LeaseToken, step: u64, intake: BoundaryIntake,
) -> anywhere_engine_store::store::StepIntake {
    let BoundaryIntakeOutcome::Read(receipt) = store
        .intake_frozen_step(session, AGENT, run, lease, step, intake, RunWriteGuard::unrestricted())
        .await
        .unwrap_or_else(|error| panic!("the boundary at step {step} reads: {error:?}"))
    else {
        panic!("a state-carrying boundary reads input")
    };
    receipt
}

async fn hook_state_contract<S, P>(writer: &S, peer: &S, probe: &mut P)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + ArchiveStore + LeaseStore + ProductStore
        + RewindForkStore + RunCommitStore + RunIntakeStore,
    P: HookStateProbe + ?Sized,
{
    writer.product_put(PRODUCT.product_id, "Fixture", PUBLIC_KEY).await.unwrap();
    let SessionAdmission::Created(session) = writer.create_session_current(
        NewSession { product: PRODUCT, request_id: "create", main_agent_id: AGENT, metadata: None },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("fresh fixture must create an agent") };
    let (lease, opened) = next_run(writer, &session, RUN).await;
    let tracker = json!({"project_revision": "rev-12", "seen_notes": 1});
    let guard = json!({"denied_count": 0});
    assert!(states(writer, &session, RUN, &lease, 0).await.is_empty(), "no handler has committed state yet");

    // 1. `pass` + state: one row, after the inputs, same transaction, and the
    //    same increment back to Runtime. A second handler keeps declaration order.
    let boundary = BoundaryIntake {
        arrivals: Default::default(), injections: Vec::new(),
        applied: vec![applied("tracker", "pass", "first", Some(tracker.clone())),
                      applied("guard", "pass", "guard-first", Some(guard.clone()))],
        terminal: None,
    };
    let receipt = frozen(writer, &session, RUN, &lease, 0, boundary).await;
    assert_eq!(receipt.version.journal_seq, opened.snapshot.version.journal_seq + 2, "two handlers, two state rows");
    assert_eq!(receipt.version.revision, opened.snapshot.version.revision + 1);
    assert_eq!(receipt.tool_state.iter().map(|change| change.key.as_str()).collect::<Vec<_>>(),
        ["hook:tracker", "hook:guard"], "declaration order, the same increment for Runtime");
    let mut confirmed = ToolState::new();
    receipt.tool_state.into_iter().for_each(|change| change.apply(&mut confirmed));
    assert_eq!(hook_state(&confirmed, "tracker", &["project_revision".to_owned(), "seen_notes".to_owned()]).unwrap(),
        tracker.as_object().unwrap().clone());
    let rows = probe.applied_rows(&session).await;
    assert_eq!(rows.iter().map(|row| row.3["hook_id"].as_str().unwrap().to_owned()).collect::<Vec<_>>(), ["tracker", "guard"]);
    assert_eq!(rows[0].2.as_deref(), Some("hook:tracker:first-run:step:0:applied"));
    assert_eq!(rows[0].3["action"], "pass");
    assert_eq!(rows[0].3["state"], tracker);
    assert_eq!(rows[1].2.as_deref(), Some("hook:guard:first-run:step:0:applied"));
    assert_eq!(probe.tool_state_rows(&session).await, vec![
        ("hook:guard".into(), guard.clone(), RUN.into(), 0),
        ("hook:tracker".into(), tracker.clone(), RUN.into(), 0),
    ], "V-19: the view key is the handler's namespace, stamped with the row's coordinates");
    assert_eq!(states(writer, &session, RUN, &lease, 0).await, [
        ("guard".into(), guard.as_object().unwrap().clone()),
        ("tracker".into(), tracker.as_object().unwrap().clone()),
    ].into_iter().collect(), "the next read point answers `state_reads` from the committed view");

    // 2. `inject` + state, at the next read point: the notice and the state row
    //    are one transaction under distinct source keys, each with its own
    //    run-source identity. One handler answers once per logical event
    //    (HK-15), so the inject is adopted at step 1, a different read point.
    advance_step(writer, &session, RUN, &lease, receipt.version).await;
    let revised = json!({"project_revision": "rev-13", "seen_notes": 2});
    let inject = BoundaryIntake {
        arrivals: Default::default(),
        injections: vec![anywhere_engine_store::store::BoundaryInjection {
            source_key: "hook:tracker:first-run:step:1".into(),
            title: "项目提示".into(), body: "项目已更新到 rev-13。".into(),
        }],
        applied: vec![applied("tracker", "inject", "second", Some(revised.clone()))],
        terminal: None,
    };
    let injected = frozen(writer, &session, RUN, &lease, 1, inject).await;
    assert_eq!(injected.messages.len(), 1, "the injected notice enters the context");
    assert_eq!(injected.messages[0]["content"], "项目已更新到 rev-13。");
    let rows = probe.applied_rows(&session).await;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2].1, Some(1), "the state row belongs to the read point it was adopted at");
    assert_eq!(rows[2].2.as_deref(), Some("hook:tracker:first-run:step:1:applied"));
    assert_eq!(rows[2].3["action"], "inject");
    assert_eq!(rows[2].3["state"], revised);
    assert_eq!(probe.source_identities(&session, "hook:tracker:first-run:step:1").await, [
        ("hook:tracker:first-run:step:1".into(), "input.received".into()),
        ("hook:tracker:first-run:step:1:applied".into(), "hook.applied".into()),
    ], "the notice and the state row each register once, the input first");
    let after_inject = states(writer, &session, RUN, &lease, 1).await;
    assert_eq!(after_inject["tracker"]["project_revision"], "rev-13", "the inject's state replaced the handler's whole state");
    assert_eq!(after_inject["tracker"]["seen_notes"], 2);
    assert_eq!(probe.tool_state_rows(&session).await, vec![
        ("hook:guard".into(), guard.clone(), RUN.into(), 0),
        ("hook:tracker".into(), revised.clone(), RUN.into(), 1),
    ], "V-19: the key is stamped with the row's own coordinates");

    // 3. A replayed boundary writes nothing: the same source key is one event.
    //    A different answer for the same (handler, run, read point) is not a
    //    new event either: it is dropped without an error.
    let replay = BoundaryIntake {
        arrivals: Default::default(), injections: Vec::new(),
        applied: vec![applied("tracker", "pass", "reasked", Some(json!({"seen_notes": 99})))],
        terminal: None,
    };
    let before_replay = frozen(writer, &session, RUN, &lease, 1, replay).await;
    assert_eq!(before_replay.version, injected.version, "a replayed answer changes nothing");
    assert!(before_replay.tool_state.is_empty(), "Runtime never hears of the replay");
    assert_eq!(probe.applied_rows(&session).await.len(), 3, "no second row for one event");

    // 4. An invalid draft refuses the whole batch before any write.
    let before_invalid = writer.read_run_snapshot(&session, AGENT, RUN, &lease).await.unwrap().version;
    let queued = BoundaryIntake {
        arrivals: Default::default(), injections: Vec::new(),
        applied: vec![applied("guard", "pass", "invalid", None)],
        terminal: None,
    };
    assert!(matches!(
        writer.intake_frozen_step(&session, AGENT, RUN, &lease, 1, queued, RunWriteGuard::unrestricted()).await,
        Err(StoreError::RequestConflict)
    ));
    assert_eq!(probe.applied_rows(&session).await.len(), 3, "a refused batch writes no row");
    assert_eq!(writer.read_run_snapshot(&session, AGENT, RUN, &lease).await.unwrap().version, before_invalid);

    // 5. Takeover: a second node resumes the Run and reads the same state.
    assert!(writer.release_lease(&session, AGENT, &lease).await.unwrap());
    let successor = peer.acquire_lease(&session, AGENT, "second-node").await.unwrap().unwrap().token;
    let resumed = peer.open_run(&session, AGENT, "unused", &successor).await.unwrap().unwrap();
    assert_eq!(resumed.run_id, RUN);
    assert_eq!(hook_state(&resumed.snapshot.tool_state, "tracker", &["project_revision".to_owned(), "seen_notes".to_owned()]).unwrap(),
        revised.as_object().unwrap().clone(), "the committed replacement survived the takeover");
    assert_eq!(hook_state(&resumed.snapshot.tool_state, "guard", &["denied_count".to_owned()]).unwrap(), guard.as_object().unwrap().clone());
    assert_eq!(states(peer, &session, RUN, &successor, 1).await, [
        ("guard".into(), guard.as_object().unwrap().clone()),
        ("tracker".into(), revised.as_object().unwrap().clone()),
    ].into_iter().collect());

    // 6. End the first Run at a text-only step. Its terminal is the checkpoint
    //    a fork and a rewind can name.
    let finished = advance_step(peer, &session, RUN, &successor, resumed.snapshot.version).await;
    let first_terminal = written(peer.commit_run(RunCommit {
        product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: RUN,
        lease: &successor, expected: finished, rows: &[row(RunRowKind::RunEnded, "hook-first-run-end", json!({
            "outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Complete"},
        }))],
    }).await.unwrap());
    let checkpoint = format!("cp-{}", first_terminal.journal_seq);

    // 7. Fork: the new session reads the source's state at the checkpoint.
    let ForkOutcome::Forked { session_id: forked, .. } = writer.fork_session(SessionFork {
        product: PRODUCT, source_session_id: &session, request_id: "fork", checkpoint_id: &checkpoint,
    }).await.unwrap() else { panic!("fresh fork") };
    let (_fork_lease, fork_open) = next_run(writer, &forked, "fork-run").await;
    assert_eq!(hook_state(&fork_open.snapshot.tool_state, "tracker", &["project_revision".to_owned(), "seen_notes".to_owned()]).unwrap(),
        revised.as_object().unwrap().clone(), "the fork reads the source's state at the checkpoint");
    assert_eq!(hook_state(&fork_open.snapshot.tool_state, "guard", &["denied_count".to_owned()]).unwrap(), guard.as_object().unwrap().clone());
    let fork_rows = probe.applied_rows(&forked).await;
    assert_eq!(fork_rows.len(), 3, "the fork carries the state rows up to its checkpoint");
    assert_eq!(fork_rows[2].2.as_deref(), Some("hook:tracker:first-run:step:1:applied"));
    assert_eq!(fork_rows[2].3["state"], revised, "the copied rows are the committed facts, unchanged");
    assert_eq!(probe.source_identities(&forked, "hook:").await.len(), 0,
        "a fork copies history as imported rows: they replay the view and register no new execution identity");

    // 8. `null` clears, in a later Run: the clearing row is still committed,
    //    the key leaves the view, and the next request omits the handler's
    //    `state`. The other handler's state is untouched.
    let second_run = "second-run";
    let (second_lease, second_open) = next_run(writer, &session, second_run).await;
    assert_eq!(hook_state(&second_open.snapshot.tool_state, "tracker", &["project_revision".to_owned()]).unwrap()["project_revision"], "rev-13",
        "a new Run of the same agent reads back the state an earlier Run committed");
    let clear = BoundaryIntake {
        arrivals: Default::default(), injections: Vec::new(),
        applied: vec![applied("tracker", "pass", "clear", Some(Value::Null))],
        terminal: None,
    };
    let cleared = frozen(writer, &session, second_run, &second_lease, 0, clear).await;
    assert_eq!(cleared.version.journal_seq, second_open.snapshot.version.journal_seq + 1, "only inputs close a step; the clear is the one row");
    assert_eq!(cleared.tool_state.len(), 1);
    assert_eq!(cleared.tool_state[0].key, "hook:tracker");
    assert!(cleared.tool_state[0].entry.is_none(), "Runtime removes the key too");
    let rows = probe.applied_rows(&session).await;
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[3].2.as_deref(), Some("hook:tracker:second-run:step:0:applied"), "a later Run is a different read point");
    assert_eq!(rows[3].3["state"], Value::Null);
    assert_eq!(probe.tool_state_rows(&session).await, vec![
        ("hook:guard".into(), guard.clone(), RUN.into(), 0)
    ], "the clear removes the handler's key and leaves the other handler alone");
    assert_eq!(states(writer, &session, second_run, &second_lease, 0).await, [("guard".into(), guard.as_object().unwrap().clone())].into_iter().collect(),
        "the next request omits the cleared handler's `state`");
    let second_finished = advance_step(writer, &session, second_run, &second_lease, cleared.version).await;
    written(writer.commit_run(RunCommit {
        product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: second_run,
        lease: &second_lease, expected: second_finished, rows: &[row(RunRowKind::RunEnded, "hook-second-run-end", json!({
            "outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Complete"},
        }))],
    }).await.unwrap());

    // 9. Rewind to the first Run's terminal: the clear came later, so the
    //    state returns to the replacement the checkpoint's history ends with.
    peer.rewind_session(SessionRewind {
        product: PRODUCT, session_id: &session, request_id: "rewind", checkpoint_id: &checkpoint,
    }).await.unwrap();
    let (lease, opened) = next_run(peer, &session, "after-rewind").await;
    assert_eq!(hook_state(&opened.snapshot.tool_state, "tracker", &["project_revision".to_owned(), "seen_notes".to_owned()]).unwrap(),
        revised.as_object().unwrap().clone(),
        "the rewind drops the later clear: the state is the last one committed before the checkpoint");
    assert_eq!(hook_state(&opened.snapshot.tool_state, "guard", &["denied_count".to_owned()]).unwrap(), guard.as_object().unwrap().clone());
    // A rewind keeps the Journal and appends its marker: the rows past the
    // checkpoint stay as facts and leave the effective history. The state is
    // rebuilt from the prefix alone, which is what the snapshot shows above.
    assert_eq!(probe.applied_rows(&session).await.len(), 4, "the rewound rows stay in the Journal");
    assert_eq!(probe.source_identities(&session, "hook:").await.len(), 5,
        "four state rows and the one injection: a rewind moves the boundary, it deletes no identity");
    let rewound_head = advance_step(peer, &session, "after-rewind", &lease, opened.snapshot.version).await;
    peer.commit_run(RunCommit {
        product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: "after-rewind",
        lease: &lease, expected: rewound_head, rows: &[row(RunRowKind::RunEnded, "after-rewind-end", json!({
            "outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Complete"},
        }))],
    }).await.unwrap();

    // 10. Archive and restore: the restored view is replayed from the Journal,
    //     and still answers the same state.
    let archive = ArchiveTarget { product: PRODUCT, session_id: &session };
    peer.archive_current(ArchiveSession {
        target: archive, retention_seconds: 3600.0, close_active: false, holder: "fixture-node",
    }, "archive-hook-state").await.unwrap();
    writer.restore_current(archive, "restore-hook-state").await.unwrap();
    let (lease, opened) = next_run(writer, &session, "after-archive").await;
    assert_eq!(hook_state(&opened.snapshot.tool_state, "tracker", &["project_revision".to_owned(), "seen_notes".to_owned()]).unwrap(),
        revised.as_object().unwrap().clone(), "the archive replays the committed state");
    assert_eq!(hook_state(&opened.snapshot.tool_state, "guard", &["denied_count".to_owned()]).unwrap(), guard.as_object().unwrap().clone());
    let after_archive = advance_step(writer, &session, "after-archive", &lease, opened.snapshot.version).await;
    writer.commit_run(RunCommit {
        product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: "after-archive",
        lease: &lease, expected: after_archive, rows: &[row(RunRowKind::RunEnded, "after-archive-end", json!({
            "outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Complete"},
        }))],
    }).await.unwrap();
    assert_eq!(probe.applied_rows(&session).await.len(), 4);
    assert_eq!(probe.source_identities(&session, "hook:").await.len(), 5,
        "four state rows and the one injection, each registered once");
    assert_eq!(probe.unread_inputs(&session).await, 0, "every input was read");
}

/// One body, three Stores. SQLite runs everywhere; PostgreSQL and MySQL run
/// under the cluster fixture with `--features database-contract-tests`.
// @proves HK-15 HK-10 V-19 C-09
#[tokio::test]
async fn sqlite_hook_state_survives_takeover_archive_rewind_and_fork() {
    struct SqliteProbe(Connection);
    impl HookStateProbe for SqliteProbe {
        async fn applied_rows(&mut self, session: &str) -> Vec<AppliedRow> {
            self.0.prepare_cached(
                "SELECT seq, step, source_key, content FROM journal
                 WHERE session_id = ?1 AND agent_id = ?2 AND type = 'hook.applied' ORDER BY seq",
            ).unwrap().query_map([session, AGENT], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, serde_json::from_str(&row.get::<_, String>(3)?).unwrap()))
            }).unwrap().collect::<Result<_, _>>().unwrap()
        }
        async fn tool_state_rows(&mut self, session: &str) -> Vec<StateRow> {
            self.0.prepare_cached(
                "SELECT key, value, updated_run, updated_step FROM view_tool_state
                 WHERE session_id = ?1 AND agent_id = ?2 ORDER BY key",
            ).unwrap().query_map(params![session, AGENT], |row| {
                Ok((row.get(0)?, serde_json::from_str(&row.get::<_, String>(1)?).unwrap(), row.get(2)?, row.get(3)?))
            }).unwrap().collect::<Result<_, _>>().unwrap()
        }
        async fn source_identities(&mut self, session: &str, key_prefix: &str) -> Vec<(String, String)> {
            self.0.prepare_cached(
                "SELECT source_key, kind FROM run_source_identity
                 WHERE session_id = ?1 AND agent_id = ?2 AND source_key LIKE ?3 || '%' ORDER BY seq",
            ).unwrap().query_map(params![session, AGENT, key_prefix], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap().collect::<Result<_, _>>().unwrap()
        }
        async fn unread_inputs(&mut self, session: &str) -> i64 {
            self.0.query_row("SELECT count(*) FROM inbox WHERE session_id = ?1", [session], |row| row.get(0)).unwrap()
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hook-state.db");
    let writer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let peer = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let mut probe = SqliteProbe(Connection::open(&path).unwrap());
    hook_state_contract(&writer, &peer, &mut probe).await;
}

#[cfg(feature = "database-contract-tests")]
mod databases {
    use std::{env, num::NonZeroU32, time::{Duration, SystemTime, UNIX_EPOCH}};

    use anywhere_engine_store::providers::{mysql::MysqlProvider, postgres::PostgresProvider};
    use sqlx_core::{connection::Connection, query::query, query_as::query_as, query_scalar::query_scalar};
    use sqlx_mysql::{MySql, MySqlConnectOptions, MySqlConnection};
    use sqlx_postgres::{PgConnectOptions, PgConnection, Postgres};

    use super::{HookStateProbe, contract, hook_state_contract};

    /// A database/schema name that is unique within this process: the two
    /// MySQL tests run in parallel and could otherwise ask for a name in the
    /// same nanosecond. A per-process counter makes the name unique regardless
    /// of when the clock is read.
    fn namespace() -> String {
        static SEQUENCE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let sequence = SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        format!("tool_state_{}_{nonce}_{sequence}", std::process::id())
    }

    const BUDGET: Duration = Duration::from_secs(10);

    #[tokio::test]
    async fn postgres_tool_state_survives_takeover_rewind_archive_and_fork() {
        let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL").expect("isolated PG fixture").parse().unwrap();
        let mut admin = PgConnection::connect_with(&options).await.unwrap();
        let schema = namespace();

        let options = crate::pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
        let result = tokio::spawn(async move {
            let writer = PostgresProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
            writer.initialize_schema().await.unwrap();
            let peer = PostgresProvider::connect(options, NonZeroU32::MIN, BUDGET).await.unwrap();
            contract(&writer, &peer).await;
        }).await;
    crate::pg_statement_counts::drop_database(&mut admin, &schema, true).await;
        result.unwrap();
    }

    #[tokio::test]
    async fn mysql_tool_state_survives_takeover_rewind_archive_and_fork() {
        let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL").expect("isolated MySQL fixture").parse().unwrap();
        let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
        let database = namespace();
        query(&format!("CREATE DATABASE {database}")).execute(&mut admin).await.unwrap();
        let options = options.database(&database);
        let result = tokio::spawn(async move {
            let writer = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
            writer.initialize_schema().await.unwrap();
            let peer = MysqlProvider::connect(options, NonZeroU32::MIN, BUDGET).await.unwrap();
            contract(&writer, &peer).await;
        }).await;
        query(&format!("DROP DATABASE {database}")).execute(&mut admin).await.unwrap();
        result.unwrap();
    }


    struct PostgresProbe(PgConnection);
    impl HookStateProbe for PostgresProbe {
        async fn applied_rows(&mut self, session: &str) -> Vec<super::AppliedRow> {
            query_as::<Postgres, (i64, Option<i64>, Option<String>, String)>(
                "SELECT seq, step, source_key, content FROM journal
                 WHERE session_id = $1 AND agent_id = $2 AND type = 'hook.applied' ORDER BY seq",
            ).bind(session).bind(super::AGENT).fetch_all(&mut self.0).await.unwrap()
                .into_iter()
                .map(|(seq, step, key, content)| (seq, step, key, serde_json::from_str(&content).unwrap()))
                .collect()
        }
        async fn tool_state_rows(&mut self, session: &str) -> Vec<super::StateRow> {
            query_as::<Postgres, (String, String, String, i64)>(
                "SELECT key, value, updated_run, updated_step FROM view_tool_state
                 WHERE session_id = $1 AND agent_id = $2 ORDER BY key",
            ).bind(session).bind(super::AGENT).fetch_all(&mut self.0).await.unwrap()
                .into_iter()
                .map(|(key, value, run, step)| (key, serde_json::from_str(&value).unwrap(), run, step))
                .collect()
        }
        async fn source_identities(&mut self, session: &str, key_prefix: &str) -> Vec<(String, String)> {
            query_as::<Postgres, (String, String)>(
                "SELECT source_key, kind FROM run_source_identity
                 WHERE session_id = $1 AND agent_id = $2 AND source_key LIKE $3 || '%' ORDER BY seq",
            )
            .bind(session).bind(super::AGENT).bind(key_prefix)
            .fetch_all(&mut self.0).await.unwrap()
        }
        async fn unread_inputs(&mut self, session: &str) -> i64 {
            sqlx_core::query_scalar::query_scalar::<_, i64>("SELECT count(*) FROM inbox WHERE session_id = $1")
                .bind(session).fetch_one(&mut self.0).await.unwrap()
        }
    }

    // @proves HK-15 HK-10 V-19 C-09
    #[tokio::test]
    async fn postgres_hook_state_survives_takeover_archive_rewind_and_fork() {
        let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
            .expect("isolated PG fixture")
            .parse()
            .unwrap();
        let mut admin = PgConnection::connect_with(&options).await.unwrap();
        let schema = namespace();

        let options = crate::pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
        let result = tokio::spawn(async move {
            let writer = PostgresProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
            writer.initialize_schema().await.unwrap();
            let peer = PostgresProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
            let mut probe = PostgresProbe(PgConnection::connect_with(&options).await.unwrap());
            hook_state_contract(&writer, &peer, &mut probe).await;
        })
        .await;
    crate::pg_statement_counts::drop_database(&mut admin, &schema, true).await;
        result.unwrap();
    }

    struct MysqlProbe(MySqlConnection);
    impl HookStateProbe for MysqlProbe {
        async fn applied_rows(&mut self, session: &str) -> Vec<super::AppliedRow> {
            query_as::<MySql, (i64, Option<i64>, String, String)>(
                "SELECT seq, step, source_key COLLATE utf8mb4_0900_ai_ci, content FROM journal
                 WHERE session_id = ? AND agent_id = ? AND type = 'hook.applied' ORDER BY seq",
            )
            .bind(session).bind(super::AGENT)
            .fetch_all(&mut self.0).await.unwrap()
            .into_iter()
            .map(|(seq, step, key, content)| (seq, step, Some(key), serde_json::from_str(&content).unwrap()))
            .collect()
        }
        async fn tool_state_rows(&mut self, session: &str) -> Vec<super::StateRow> {
            query_as::<MySql, (String, String, String, i64)>(
                "SELECT `key` COLLATE utf8mb4_0900_ai_ci, value COLLATE utf8mb4_0900_ai_ci,
                        updated_run COLLATE utf8mb4_0900_ai_ci, updated_step
                 FROM view_tool_state WHERE session_id = ? AND agent_id = ? ORDER BY `key`",
            )
            .bind(session).bind(super::AGENT)
            .fetch_all(&mut self.0).await.unwrap()
            .into_iter()
            .map(|(key, value, run, step)| (key, serde_json::from_str(&value).unwrap(), run, step))
            .collect()
        }
        async fn source_identities(&mut self, session: &str, key_prefix: &str) -> Vec<(String, String)> {
            query_as::<MySql, (String, String)>(
                "SELECT source_key COLLATE utf8mb4_0900_ai_ci, kind COLLATE utf8mb4_0900_ai_ci
                 FROM run_source_identity WHERE session_id = ? AND agent_id = ? AND source_key LIKE ? ORDER BY seq",
            )
            .bind(session).bind(super::AGENT).bind(format!("{key_prefix}%"))
            .fetch_all(&mut self.0).await.unwrap()
        }
        async fn unread_inputs(&mut self, session: &str) -> i64 {
            query_scalar("SELECT count(*) FROM inbox WHERE session_id = ?")
                .bind(session).fetch_one(&mut self.0).await.unwrap()
        }
    }

    // @proves HK-15 HK-10 V-19 C-09
    #[tokio::test]
    async fn mysql_hook_state_survives_takeover_archive_rewind_and_fork() {
        let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
            .expect("isolated MySQL fixture")
            .parse()
            .unwrap();
        let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
        let database = namespace();
        query(&format!("CREATE DATABASE {database}")).execute(&mut admin).await.unwrap();
        let options = options.database(&database);
        let result = tokio::spawn(async move {
            let writer = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
            writer.initialize_schema().await.unwrap();
            let peer = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET).await.unwrap();
            let mut probe = MysqlProbe(MySqlConnection::connect_with(&options).await.unwrap());
            hook_state_contract(&writer, &peer, &mut probe).await;
        })
        .await;
        query(&format!("DROP DATABASE {database}")).execute(&mut admin).await.unwrap();
        result.unwrap();
    }
}
