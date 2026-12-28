//! K-13, T-13: the stop gate's failure exit closes every pair the Run opened.
//!
//! A step cannot end over a tool that was dispatched and never settled (the
//! Store refuses it, on every provider). These tests drive that exit over a
//! Run whose open step holds exactly such a tool, and read the journal back.
//!
//! That state is not reachable through the kernel today: the only vetoable end
//! gate is `finish_final_reply`, whose reply declares no tool, and a dispatch
//! can only exist for a declared call. The branch under test is kept because
//! that invariant holds by derivation alone — asynchronous tools or a stop in
//! mid-step would open this path — and it is the correct terminal shape for it.

use super::{Boundaries, Resident, RunControl, RunModel, RunWrites, Terminal, fact, terminal_row};
use crate::execution::{AdvanceTarget, ModelExchange, RunTools, ToolAuthorization, ToolCompletion};
use crate::execution::budget::RunClock;
use crate::run_state::{EffectiveConfig, IntakeError, LogicalStep, RunIdentity, RunState};
use anywhere_engine_core::{AssistantMessage, Message, PortError, PortFuture, ToolCall};
use anywhere_engine_store::providers::sqlite::SqliteProvider;
use anywhere_engine_store::store::{
    CreateSessionWithBackground, CreationBackground, LeaseStore, NewSession, OpenedRunKind,
    PreparedUserMessage, ProductSource, ProductStore, RunCommit, RunCommitOutcome, RunCommitRow,
    RunCommitStore, RunIntakeStore, RunRowKind, ScheduledAdmissionStore, SessionAdmission, StoreError,
};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::num::NonZeroU16;
use std::sync::Arc;
use tokio::sync::Mutex;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "runtime-stop-failure",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

/// The database wall clock a snapshot would have sampled. Any finite value
/// works; it only stamps the settled tool's duration.
const DATABASE_NOW: f64 = 1_700_000_000.0;

/// One Run whose step 1 is open on a model reply that declared one tool, and
/// whose tool is dispatched with no result — the state a holder is in while
/// the device is still executing the call.
struct OpenDispatch {
    directory: tempfile::TempDir,
    store: SqliteProvider,
    session: String,
    lease: anywhere_engine_store::store::LeaseToken,
}

impl OpenDispatch {
    fn identity(&self) -> RunIdentity {
        RunIdentity {
            product_id: PRODUCT.product_id.to_owned(),
            session_id: self.session.clone(),
            agent_id: "agent".into(),
            run_id: "run".into(),
        }
    }

    /// The journal rows of the Run, oldest first: `(type, step, content)`.
    fn facts(&self) -> Vec<(String, Option<u64>, Value)> {
        let db = Connection::open(self.directory.path().join("stop-failure.db")).unwrap();
        db.prepare("SELECT type, step, content FROM journal WHERE run_id = 'run' ORDER BY seq")
            .unwrap()
            .query_map([], |row| {
                let content: String = row.get(2)?;
                let step: Option<i64> = row.get(1)?;
                Ok((
                    row.get(0)?,
                    step.map(|value| u64::try_from(value).unwrap()),
                    serde_json::from_str(&content).unwrap(),
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    }

    /// How many distinct commits the named row types of this Run were written in.
    fn commits(&self, types: &str) -> i64 {
        let db = Connection::open(self.directory.path().join("stop-failure.db")).unwrap();
        db.query_row(
            &format!("SELECT count(DISTINCT commit_first_seq) FROM journal WHERE run_id = 'run' AND type IN ({types})"),
            [],
            |row| row.get(0),
        )
        .unwrap()
    }

    fn count(&self, sql: &str) -> i64 {
        let db = Connection::open(self.directory.path().join("stop-failure.db")).unwrap();
        db.query_row(sql, [], |row| row.get(0)).unwrap()
    }
}

async fn open_dispatch() -> OpenDispatch {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("stop-failure.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    store
        .product_put(
            PRODUCT.product_id,
            "Fixture",
            "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n",
        )
        .await
        .unwrap();
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "create",
                main_agent_id: "agent",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fresh test session")
    };
    let config = json!({"model": {"provider": "openai", "name": "model-a", "input_types": ["text/plain"]}});
    store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: &session,
            agent_id: "agent",
            request_id: "send",
            body: "hello",
            title: None,
            config: &pending_config(config.as_object().unwrap()),
            metadata: None,
        })
        .await
        .unwrap();
    let lease = store.acquire_lease(&session, "agent", "holder").await.unwrap().unwrap().token;
    let opened = store.open_run(&session, "agent", "run", &lease).await.unwrap().unwrap();
    let reply = crate::message_codec::encode_message(&Message::Assistant(AssistantMessage {
        tool_calls: vec![ToolCall { id: "pending".into(), name: "fixture".into(), ..ToolCall::default() }],
        finished_reason: "tool_calls".into(),
        ..AssistantMessage::default()
    }))
    .unwrap();
    let identity = RunIdentity {
        product_id: PRODUCT.product_id.to_owned(),
        session_id: session.clone(),
        agent_id: "agent".into(),
        run_id: "run".into(),
    };
    let rows = [
        fact(&identity, 1, RunRowKind::StepStarted, json!({})).unwrap(),
        fact(
            &identity,
            1,
            RunRowKind::ModelCall,
            json!({ "outcome": "completed", "attempts": 1, "retries": [], "message": reply }),
        )
        .unwrap(),
        fact(
            &identity,
            1,
            RunRowKind::ToolDispatched,
            json!({ "call_id": "pending", "arguments": {}, "allow_basis": {"kind": "fixture"} }),
        )
        .unwrap(),
    ];
    let RunCommitOutcome::Committed { .. } = store
        .commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session,
            agent_id: "agent",
            run_id: "run",
            lease: &lease,
            expected: opened.snapshot.version,
            rows: &rows,
        })
        .await
        .unwrap()
    else {
        panic!("expected a fresh commit")
    };
    OpenDispatch { directory, store, session, lease }
}

/// The batch the stop gate's failure exit used to submit on its own: a step end
/// and the failed terminal, nothing for the unfinished tool.
fn former_batch(run: &RunIdentity) -> [RunCommitRow; 2] {
    [
        fact(run, 1, RunRowKind::StepEnded, json!({ "outcome": "failed" })).unwrap(),
        terminal_row(run, Terminal::Failed, Some("stop handler failed")).unwrap(),
    ]
}

/// The holder's view of the claimed Run, as `drive` assembles it.
struct Holder {
    control: Arc<RunControl>,
    resident: Mutex<Resident<()>>,
    _deadline: tokio::time::Instant,
}

async fn holder(open: &OpenDispatch) -> Holder {
    let opened = open.store.open_run(&open.session, "agent", "run", &open.lease).await.unwrap().unwrap();
    let loaded = RunState::hydrate_snapshot(open.identity(), open.lease.clone(), opened.kind, opened.snapshot).unwrap();
    // The precondition of every case below: one call is dispatched and unfinished.
    assert_eq!(loaded.dispatched.keys().collect::<Vec<_>>(), ["pending"]);
    assert!(loaded.blocks.is_empty(), "the dispatch holds no block");
    let started = tokio::time::Instant::now();
    let control = Arc::new(RunControl::new(started, 600.0, None));
    control.bind_run(PRODUCT.product_id, &open.session, "agent", "run");
    let resident = Mutex::new(Resident {
        compaction_archives: Default::default(),
        archive_limit: anywhere_engine_store::store::compaction::DEFAULT_ARCHIVE_LIMIT,
        state: loaded.state,
        forwarding: None,
        continuations: Default::default(),
        dispatched: loaded.dispatched,
        tool_rewrites: loaded.tool_rewrites,
        blocks: crate::execution::blocking::RunBlocks::loaded(loaded.blocks),
        start_pending: false,
        released_lease: false,
    });
    Holder { control, resident, _deadline: started }
}

/// The stop gate's failure exit of one claimed Run, with nothing else of the driver.
/// Every borrowed part keeps its own lifetime: the result may not outlive the writes.
fn boundaries<'a, 'claim>(
    holder: &'a Holder,
    writes: &'a RunWrites<'claim, SqliteProvider>,
) -> Boundaries<'a, 'claim, SqliteProvider, NoModel, NoTools> {
    Boundaries {
        store: writes,
        clock: RunClock { database_elapsed: Default::default(), sampled_at: tokio::time::Instant::now() },
        database_now: DATABASE_NOW,
        window: &holder.control,
        resident: &holder.resident,
        model: &NoModel,
        tools: &NoTools,
        is_main: true,
        end_pending: false,
        stop_applied: Vec::new(),
        compaction_trigger: None,
        compacted_at_pre_step: false,
        recovery_only_context: false,
        estimate: None,
        sync_tool_context: false,
        vetoes: 0,
    }
}

fn target<'a>(open: &'a OpenDispatch) -> AdvanceTarget<'a> {
    AdvanceTarget {
        product_id: PRODUCT.product_id,
        session_id: &open.session,
        agent_id: "agent",
        proposed_run_id: "run",
        holder: "holder",
    }
}

struct NoTools;

impl RunTools for NoTools {
    fn prepare<'a>(
        &'a self,
        _: &'a EffectiveConfig,
        _: &'a ToolCall,
    ) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        panic!("no tool is prepared on this path")
    }

    fn execute<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall) -> PortFuture<'a, ToolCompletion> {
        panic!("no tool is executed on this path")
    }
}

struct NoModel;

impl RunModel for NoModel {
    type Forwarding = ();

    fn call<'a>(
        &'a self,
        _: &'a RunIdentity,
        _: &'a EffectiveConfig,
        _: &'a [Message],
        _: Option<()>,
    ) -> PortFuture<'a, ModelExchange<()>> {
        panic!("no model is called on this path")
    }
}

// @proves T-13
// Negative control: the shape the stop gate's failure exit used to submit is
// refused over a dispatched tool with no result. The fix must not pass by
// relaxing the Store; it passes by closing the tool first.
#[tokio::test]
async fn a_step_end_over_an_unfinished_tool_is_refused() {
    let open = open_dispatch().await;
    let snapshot = open.store.read_run_snapshot(&open.session, "agent", "run", &open.lease).await.unwrap();
    let mut state = RunState::hydrate_snapshot(open.identity(), open.lease.clone(), OpenedRunKind::Resumed, snapshot).unwrap().state;
    let before = state.committed().version;
    let rows = open.facts();
    assert_eq!(rows.len(), 5, "the Run opened, read its input, started the step, called the model and dispatched");
    let result = state.commit_batch(&open.store, &former_batch(&open.identity())).await;
    assert!(
        matches!(result, Err(IntakeError::Storage(StoreError::RequestConflict))),
        "a step cannot end over a dispatched tool with no result: {result:?}"
    );
    // Nothing was written: the refusal is whole-batch (C-01).
    assert_eq!(state.committed().version, before);
    assert_eq!(open.facts(), rows, "the refused batch left no row behind");
}

// @proves K-13 T-13 S-01
// With a tool of the open step dispatched and unfinished, the stop gate's
// failure exit closes every pair the Run opened in one transaction: the tool is
// settled as RESULT_UNKNOWN, the step ends failed, the Run ends failed with the
// hook's reason, and no half-open step is left behind.
#[tokio::test]
async fn the_stop_failure_closes_an_unfinished_tool_in_the_terminal_transaction() {
    let open = open_dispatch().await;
    let holder = holder(&open).await;
    let writes = RunWrites::new(&open.store, &holder.control, &target(&open), &open.lease);
    boundaries(&holder, &writes)
        .finish_stop_failure("stop handler \"gate\" declared fail")
        .await
        .unwrap();

    // The holder's view agrees the Run is over and nothing is in flight.
    {
        let resident = holder.resident.lock().await;
        assert!(resident.dispatched.is_empty(), "the settled call is no longer in flight");
        assert!(matches!(resident.state.committed().step, LogicalStep::Ended { number: 1 }));
    }
    let facts = open.facts();
    assert_eq!(
        facts.iter().map(|(kind, _, _)| kind.as_str()).collect::<Vec<_>>(),
        ["run.started", "input.received", "step.started", "model.call", "tool.dispatched", "tool.ended", "step.ended", "run.ended"],
        "the tool, the step and the Run close together, after the dispatch"
    );
    // One transaction: the three closing rows share one commit anchor.
    assert_eq!(open.commits("'tool.ended', 'step.ended', 'run.ended'"), 1);

    // All three closing rows belong to step 1.
    assert_eq!(
        facts[5..].iter().map(|(_, step, _)| *step).collect::<Vec<_>>(),
        [Some(1), Some(1), None],
        "the tool and the step carry step 1; the Run end is the Run's own"
    );
    let ended = &facts[5].2;
    assert_eq!(ended["call_id"], "pending");
    assert_eq!(ended["outcome"], "interrupted");
    assert_eq!(ended["interruption"], "unknown");
    assert_eq!(ended["error"]["code"], "RESULT_UNKNOWN");
    assert_eq!(ended["error"]["result_certainty"], "unknown");
    assert_eq!(ended["message"]["tool_call_id"], "pending");
    assert_eq!(ended["message"]["outcome"], "interrupted");
    assert_eq!(ended["message"]["system_reminders"][0]["kind"], "tool_interrupted");

    let (step, run) = (&facts[6].2, &facts[7].2);
    assert_eq!(step["outcome"], "failed");
    assert_eq!(run["outcome"], "failed");
    assert_eq!(run["stop_reason"]["kind"], "failed");
    assert!(run["stop_reason"]["text"].as_str().unwrap().contains("declared fail"));
    assert_eq!(run["message"]["kind"], "run_failed");

    // T-10: no open step behind an ended Run, and the credential went with it (L-05).
    assert_eq!(open.count("SELECT count(*) FROM lease"), 0);
    assert_eq!(open.count("SELECT count(*) FROM journal WHERE run_id = 'run' AND type = 'run.ended'"), 1);
}

// @proves K-13 T-10
// Symmetric with `finish_failure`: once the Store ended the Run there is
// nothing left to close, and a second step end is never submitted.
#[tokio::test]
async fn the_stop_failure_writes_nothing_once_the_run_already_ended() {
    let open = open_dispatch().await;
    let holder = holder(&open).await;
    let writes = RunWrites::new(&open.store, &holder.control, &target(&open), &open.lease);
    let boundaries = boundaries(&holder, &writes);
    boundaries.finish_stop_failure("first").await.unwrap();
    let before = open.facts();
    boundaries.finish_stop_failure("second").await.unwrap();
    assert_eq!(open.facts(), before, "an ended Run is never ended twice");
    assert_eq!(open.count("SELECT count(*) FROM journal WHERE run_id = 'run' AND type = 'step.ended'"), 1);
}

// @proves R-12 T-13
// The kernel handed back "interrupted" and neither declared state holds: the
// execution right is still valid and no stop was initiated. The Run is wound
// down as `failed`, never left half open behind a projection error, and the
// reason states that this was an unexpected cancellation.
//
// This state is not reachable through the kernel today. Every model and tool
// I/O goes through `RunControl::external`, which asserts that an interruption
// always carries a stop reason, and `reason()` never clears one it recorded.
// The disposition is driven directly so the R-12 leg is still locked: a future
// port that can be cancelled without a reason would otherwise meet a Runtime
// that reports a projection fault and writes no terminal.
#[tokio::test]
async fn an_unexpected_cancellation_ends_the_run_as_failed() {
    use crate::execution::UNEXPECTED_CANCELLATION;

    let open = open_dispatch().await;
    let holder = holder(&open).await;
    let writes = RunWrites::new(&open.store, &holder.control, &target(&open), &open.lease);
    let terminal = boundaries(&holder, &writes).settle_interrupted(&holder.control).await.unwrap();
    assert_eq!(terminal, Terminal::Failed);

    let facts = open.facts();
    assert_eq!(
        facts.iter().map(|(kind, _, _)| kind.as_str()).collect::<Vec<_>>(),
        ["run.started", "input.received", "step.started", "model.call", "tool.dispatched", "tool.ended", "step.ended", "run.ended"],
        "the in-flight tool, the step and the Run close together"
    );
    // T-13: the dispatched call with no result is closed as RESULT_UNKNOWN, in
    // the same transaction as the terminal.
    assert_eq!(facts[5].2["outcome"], "interrupted");
    assert_eq!(facts[5].2["error"]["code"], "RESULT_UNKNOWN");
    assert_eq!(open.commits("'tool.ended', 'step.ended', 'run.ended'"), 1);
    assert_eq!(facts[6].2["outcome"], "failed");

    let ended = &facts[7].2;
    assert_eq!(ended["outcome"], "failed");
    assert_eq!(ended["stop_reason"]["kind"], "failed");
    assert_eq!(
        ended["stop_reason"]["text"],
        format!("Failure reason: {UNEXPECTED_CANCELLATION}"),
        "the reason says this was an unexpected cancellation"
    );
    // R-12: the failed ending carries its reminder on the same row.
    assert_eq!(ended["message"]["kind"], "run_failed");
    assert_eq!(ended["message"]["title"], "Previous Run Failed");
    assert_eq!(open.count("SELECT count(*) FROM lease"), 0);
    assert_eq!(open.count("SELECT count(*) FROM journal WHERE run_id = 'run' AND type = 'run.ended'"), 1);
    // The holder's view agrees nothing is in flight.
    let resident = holder.resident.lock().await;
    assert!(resident.dispatched.is_empty());
    assert!(matches!(resident.state.committed().step, LogicalStep::Ended { number: 1 }));
}

// @proves R-12 S-05 L-05 L-09
// Negative controls: the two declared states keep their own handling and are
// never read as a business failure. A node shutdown hands over and a lost
// execution right writes not one row; neither leaves a failed terminal, so no
// user stop is fabricated and no shutdown is turned into a business failure.
#[tokio::test]
async fn shutdown_and_lease_loss_are_not_wound_down_as_failures() {
    use crate::execution::lease::StopReason;

    for (reason, contains) in [
        (StopReason::Shutdown, "handing off on shutdown"),
        (StopReason::LeaseLost, "lease"),
    ] {
        let open = open_dispatch().await;
        let holder = holder(&open).await;
        let writes = RunWrites::new(&open.store, &holder.control, &target(&open), &open.lease);
        holder.control.request_stop(reason);
        let before = open.facts();
        let error = boundaries(&holder, &writes)
            .settle_interrupted(&holder.control)
            .await
            .expect_err("a declared state surfaces its own error");
        let text = error.to_string();
        assert!(text.contains(contains), "{reason:?} surfaces its own error, got {text:?}");
        assert_eq!(open.facts(), before, "{reason:?} writes not one row");
        assert_eq!(open.count("SELECT count(*) FROM journal WHERE run_id = 'run' AND type = 'run.ended'"), 0);
    }
}

use pending_fixture_config::pending_config;

#[path = "../../../tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
