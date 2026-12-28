// @proves SV-10 V-19 V-20
//! SV-10: a subagent's commit raises the main agent's revision in the same
//! transaction, exactly once, so the main agent's event pipe is told and its
//! `docs.subagents` document advances.
//!
//! One provider-neutral contract, asserted only through public Store ports and the
//! public JSON they produce, so it holds for every provider. SQLite runs it always.
//! PostgreSQL and MySQL run it under `database-contract-tests` once their write
//! path carries the same change (see `databases` below).

use std::num::NonZeroU16;

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget,
        ChildDispatch, ChildPermission, CreateSessionWithBackground, CreationBackground,
        CrossAgentDeliveryStore, DeliveryCommitStore,
        DeliveryEffect, LeaseStore, MessageAdmission, NewSession, PreparedUserMessage, ProductSource, ProductStore, RunCommit,
        RunCommitOutcome, RunCommitRow, RunCommitStore, ReplayReceipt, RunIntakeStore, RunRowKind,
        RunVersion, ScheduledAdmissionStore,
        BlockRun, BlockStart, BlockingStore, ExternalWaitBlock, RunWriteGuard, SessionAdmission,
        QueueSubagentStop, SessionBlockAnswer, SessionBlockResolution, SessionBlockTarget, StopAgent,
        StopOutcome, StopStore, StoreError, SuspendOutcome,
        ToolDelivery, ToolDeliveryAction, WaitAnswer, WaitStart,
        observe::{
            ObserveAuthorization, ObserveStore, ObserveTarget, RevisionFloor, SessionHistoryRead,
            SessionObservationTarget, docs::{CommittedDocsStore, DocsBatch, DocsDelivery, ParentRevision},
        },
    },
};
use serde_json::{Value, json};

#[cfg(feature = "database-contract-tests")]
#[path = "support/subagent_parent_revision_databases.rs"]
mod databases;

/// What the contract needs from a Store: the subagent write path, its observation
/// reads, and the publisher port. Every provider satisfies this.
trait Store:
    CreateSessionWithBackground
    + ArchiveStore
    + BlockingStore
    + CrossAgentDeliveryStore
    + DeliveryCommitStore
    + LeaseStore
    + ProductStore
    + RunCommitStore
    + RunIntakeStore
    + StopStore
    + ObserveStore
    + CommittedDocsStore
    + ScheduledAdmissionStore
    + Sync
{
}
impl<T> Store for T where
    T: CreateSessionWithBackground
        + ArchiveStore
        + BlockingStore
        + CrossAgentDeliveryStore
        + DeliveryCommitStore
        + LeaseStore
        + ProductStore
        + RunCommitStore
        + RunIntakeStore
        + StopStore
        + ObserveStore
        + CommittedDocsStore
        + ScheduledAdmissionStore
        + Sync
{
}

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "subagent-revision-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const MAIN: &str = "m";
const MAIN_RUN: &str = "main-run";
const CHILD_RUN: &str = "child-run";

/// One product input through the current entry (`POST /sessions/inputs/submit`).
/// The public entry addresses the session: the main agent is located inside the
/// write transaction.
async fn submit<S: ScheduledAdmissionStore>(store: &S, session: &str, request_id: &str, body: &str, config: Value) {
    let (agent_id, scheduled) = store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: session, agent_id: "",
            request_id, body, title: None,
            config: config.as_object().unwrap(), metadata: None,
        })
        .await
        .unwrap();
    assert_eq!(agent_id, MAIN, "the main agent is located inside the write");
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the input {request_id:?} is a new delivery, got {:?}",
        scheduled.admission
    );
}

/// A complete next-generation declaration: the caller's own top-level keys
/// (the subagent definitions) declared verbatim, plus the catalogue and the
/// main agent's declaration that a next-generation input has to carry.
fn declaration(top_level: Value) -> Value {
    let mut declaration = json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    });
    declaration
        .as_object_mut()
        .unwrap()
        .extend(top_level.as_object().unwrap().clone());
    declaration
}

fn fact(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: source_key.into(), content: content.as_object().unwrap().clone() }
}

/// A model answer that dispatches one subagent, with its `tool.dispatched` row.
fn dispatch_rows() -> [RunCommitRow; 3] {
    [
        fact(RunRowKind::StepStarted, "step", json!({})),
        fact(RunRowKind::ModelCall, "model", json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"", "tool_calls":[
                {"id":"call-1", "name":"DispatchSubagent", "arguments":{}}
            ]},
        })),
        fact(RunRowKind::ToolDispatched, "dispatch", json!({
            "call_id":"call-1", "arguments":{}, "allow_basis":{},
        })),
    ]
}

/// The rest of the main agent's run: the tool result, the step and the Run end.
fn finish_rows() -> [RunCommitRow; 3] {
    [
        fact(RunRowKind::ToolEnded, "result-call-1", json!({
            "call_id":"call-1", "outcome":"completed",
            "message": {"role":"tool", "tool_call_id":"call-1", "content":"dispatched"},
        })),
        fact(RunRowKind::StepEnded, "step-end", json!({"outcome":"completed"})),
        fact(RunRowKind::RunEnded, "run-end", json!({
            "outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Complete"},
        })),
    ]
}

/// One whole step: it opens, the model answers without tool calls, and it closes.
/// The model call changes the agent's documents; the boundaries do not.
fn model_step(source: &str) -> [RunCommitRow; 3] {
    [
        fact(RunRowKind::StepStarted, &format!("{source}-start"), json!({})),
        fact(RunRowKind::ModelCall, source, json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"working", "tool_calls":[]},
        })),
        fact(RunRowKind::StepEnded, &format!("{source}-end"), json!({"outcome":"completed"})),
    ]
}

// The production adapter owns matching and decryption. This Store-level fixture
// supplies a deterministic matcher; the child snapshot explicitly selects it.
fn test_output_mask() -> anywhere_engine_store::store::observe::OutputMaskFactory {
    use anywhere_engine_store::store::observe::{OutputMask, OutputMaskFactory};
    OutputMaskFactory::new(|config| {
        config.get("model_output_redaction")?.as_array()?.iter().any(|word| word == "fixture-hidden")
            .then(|| OutputMask::new(|text| text.replace("fixture-hidden", "[redacted]")))
    })
}

fn action() -> ToolDeliveryAction {
    ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "reader".into(),
        agent_name: None,
        title: Some("Read the fixture".into()),
        task: "Read the fixture".into(),
        config: json!({"skills":[{"name":"sample"}], "model_output_redaction":["fixture-hidden"]}).as_object().unwrap().clone(),
        permission: ChildPermission::Inherit,
        background: Vec::new(),
        workspaces: None,
    })
}

/// The public directory document of one committed batch, as the pipe carries it.
async fn directory_of<S: Store>(store: &S, session: &str, from: i64, to: i64) -> Value {
    let batch = store
        .committed_docs(PRODUCT.product_id, ObserveTarget { session_id: session, agent_id: MAIN }, from, to)
        .await
        .unwrap();
    let envelope = serde_json::to_value(DocsBatch::decode(&batch.encode().unwrap()).unwrap()).unwrap();
    // A committed batch is incremental: it never carries a snapshot's `live`.
    assert!(envelope["docs"].get("live").is_none(), "{}", envelope);
    let rows = &envelope["docs"]["subagents"];
    let Some(rows) = rows.as_array() else { return Value::Null; };
    json!({
        "rev": rows.iter().map(|row| row["rev"].as_i64().unwrap()).max().unwrap(),
        "items": rows.iter().map(|row| &row["item"]).collect::<Vec<_>>(),
    })
}

/// The public directory document of a whole snapshot.
async fn directory_page<S: Store>(store: &S, session: &str, child: &Value) {
    let page = store.session_subagents(PRODUCT, session, 1, None).await.unwrap().unwrap();
    assert!(page.after.is_none());
    assert_eq!(page.items.into_iter().map(|row| row.into_json()).collect::<Vec<_>>(), vec![child.clone()]);
    let stale = anywhere_engine_store::store::observe::SubagentPageCursor {
        parent_agent_id: "other-parent".into(),
        generation: 0,
        after_agent_id: child["agent_id"].as_str().unwrap().to_owned(),
    };
    assert!(store.session_subagents(PRODUCT, session, 1, Some(stale)).await.unwrap().is_none());
}

async fn rename_definition(store: &impl Store) {
    let session = session(store, "rename-child", Some("Reader")).await;
    let (lease, opened) = Box::pin(open(store, &session, MAIN, MAIN_RUN, "main-node")).await;
    let (_, dispatch_rev, dispatched) = Box::pin(dispatch(store, &session, &lease, opened)).await;
    let opening = opening_directory(store, &session).await;
    let child = opening[0]["agent_id"].as_str().unwrap();
    assert!(matches!(
        Box::pin(commit(store, &session, MAIN, MAIN_RUN, &lease, dispatched, &finish_rows())).await,
        RunCommitOutcome::Committed { .. }
    ));
    // The renamed definition is a complete declaration whose `subagents`
    // differ only in the label; the rest of the declaration is unchanged.
    submit(
        store,
        &session,
        "rename-directory-definition",
        "Rename the reader",
        declaration(json!({"subagents":[{"name":"reader","label":"Renamed Reader"}]})),
    )
    .await;
    let before = revision(store, &session, MAIN).await;
    assert!(before > dispatch_rev);
    Box::pin(open(store, &session, MAIN, "rename-run", "rename-node")).await;
    let after = revision(store, &session, MAIN).await;
    let directory = directory_of(store, &session, before, after).await;
    assert_eq!(directory["items"].as_array().unwrap().len(), 1);
    assert_eq!(directory["items"][0]["agent_id"], child);
    assert_eq!(directory["items"][0]["label"], "Renamed Reader");
    assert_eq!(directory["rev"], after);
}

async fn snapshot_directory<S: Store>(store: &S, session: &str, after: i64) -> Value {
    let snapshot = store
        .timeline_changes(
            ObserveAuthorization::Request(PRODUCT),
            ObserveTarget { session_id: session, agent_id: MAIN },
            Some(RevisionFloor::After(after)),
        )
        .await
        .unwrap();
    snapshot.into_docs_json()["subagents"].clone()
}

async fn opening_directory<S: Store>(store: &S, session: &str) -> Value {
    let page = store.session_timeline(PRODUCT, session, 20, None).await.unwrap();
    page.opening.unwrap().into_snapshot(session)["subagents"].clone()
}

async fn revision<S: Store>(store: &S, session: &str, agent: &str) -> i64 {
    store
        .observation_watermark(ObserveAuthorization::Request(PRODUCT), ObserveTarget { session_id: session, agent_id: agent })
        .await
        .unwrap()
}

async fn open<S: Store>(
    store: &S,
    session: &str,
    agent: &str,
    run: &str,
    holder: &str,
) -> (anywhere_engine_store::store::LeaseToken, RunVersion) {
    let lease = store.acquire_lease(session, agent, holder).await.unwrap().unwrap().token;
    let before = revision(store, session, agent).await;
    let opened = store.open_run(session, agent, run, &lease).await.unwrap().unwrap();
    match opened.kind {
        anywhere_engine_store::store::OpenedRunKind::Started => {
            let transition = opened.start_transition.expect("a fresh start carries its committed interval");
            assert_eq!(i64::try_from(transition.previous.revision).unwrap(), before);
            let parent = store.parent_revision(PRODUCT.product_id, session, agent).await.unwrap();
            assert_eq!(transition.parent_revision, parent);
        }
        anywhere_engine_store::store::OpenedRunKind::Resumed => assert!(opened.start_transition.is_none()),
    }
    (lease, opened.snapshot.version)
}

async fn commit<S: Store>(
    store: &S,
    session: &str,
    agent: &str,
    run: &str,
    lease: &anywhere_engine_store::store::LeaseToken,
    expected: RunVersion,
    rows: &[RunCommitRow],
) -> RunCommitOutcome {
    store
        .commit_run(RunCommit { product_id: PRODUCT.product_id, session_id: session, agent_id: agent, run_id: run, lease, expected, rows })
        .await
        .unwrap_or_else(|error| panic!("commit {agent}/{run} rows {:?}: {error:?}", rows.iter().map(|row| (row.kind, row.source_key.as_str())).collect::<Vec<_>>()))
}

/// A fresh session whose main agent holds the definition `reader` and has one
/// input waiting.
async fn session<S: Store>(store: &S, key: &str, label: Option<&str>) -> String {

    if store.product_get(PRODUCT.product_id).await.unwrap().is_none() {
        store
            .product_put(PRODUCT.product_id, "Fixture", "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n")
            .await
            .unwrap();
    }
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession { product: PRODUCT, request_id: key, main_agent_id: MAIN, metadata: None },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fresh fixture session")
    };
    let definition = match label {
        Some(label) => json!({"name":"reader", "label": label}),
        None => json!({"name":"reader"}),
    };
    submit(store, &session, key, "dispatch a reader", declaration(json!({"subagents":[definition]}))).await;
    session
}

/// Dispatch one subagent from the main agent's open Run. Returns the main agent's
/// revision before and after, and the committed batch's version.
async fn dispatch<S: Store>(store: &S, session: &str, lease: &anywhere_engine_store::store::LeaseToken, expected: RunVersion) -> (i64, i64, RunVersion) {
    let before = revision(store, session, MAIN).await;
    let action = action();
    let RunCommitOutcome::Committed { version, .. } = store
        .commit_run_with_delivery(
            RunCommit { product_id: PRODUCT.product_id, session_id: session, agent_id: MAIN, run_id: MAIN_RUN, lease, expected, rows: &dispatch_rows() },
            ToolDelivery { dispatch_source_key: "dispatch", action: &action },
            RunWriteGuard::unrestricted(),
        )
        .await
        .unwrap()
    else {
        panic!("the dispatch batch commits once")
    };
    (before, revision(store, session, MAIN).await, version)
}

async fn contract<S: Store>(store: &S) {
    let session = session(store, "create", Some("Reader")).await;

    // A main agent has no parent to announce to, and neither does an unknown row.
    assert_eq!(store.parent_revision(PRODUCT.product_id, &session, MAIN).await.unwrap(), None);
    assert_eq!(store.parent_revision(PRODUCT.product_id, &session, "no-such-agent").await.unwrap(), None);
    assert_eq!(opening_directory(store, &session).await, json!([]));
    let before_dispatch = revision(store, &session, MAIN).await;
    assert_eq!(
        directory_of(store, &session, 0, before_dispatch).await,
        Value::Null,
        "an agent without children receives no directory document"
    );

    // ---- Moment 1 (V-20): the main agent's own dispatch row -----------------
    let (main_lease, mut main_version) = open(store, &session, MAIN, MAIN_RUN, "main-node").await;
    let (before, after, version) = dispatch(store, &session, &main_lease, main_version).await;
    main_version = version;
    // The dispatch row is a document change of the main agent's own Run and is the
    // only thing that raises the parent here: a raise of its own would jump twice.
    assert_eq!(after, before + 1, "the dispatch row raises the main revision exactly once");
    let listed = opening_directory(store, &session).await;
    let [child] = listed.as_array().unwrap().as_slice() else { panic!("the accepted dispatch is listed") };
    let child_id = child["agent_id"].as_str().unwrap();
    let ParentRevision { agent_id: parent_id, revision: parent_revision } = store.parent_revision(PRODUCT.product_id, &session, child_id).await.unwrap().expect("the child names its parent");
    assert_eq!(parent_id, MAIN);
    assert_eq!(parent_revision, after);
    // An accepted dispatch alone is a directory. It is versioned by the revision
    // the dispatch row raised, so the next incremental batch carries it.
    let directory = directory_of(store, &session, before, after).await;
    assert_eq!(directory["rev"], after);
    assert_eq!(directory["items"].as_array().unwrap().len(), 1);
    assert_eq!(directory["items"][0]["agent_id"], child_id);
    assert_eq!(directory["items"][0]["status"], "dispatched");
    assert_eq!(directory["items"][0]["parent_call_id"], "call-1");
    assert!(directory["items"][0]["run_id"].is_null(), "nothing is registered yet");
    assert_eq!(directory["items"][0]["name"], "reader");
    assert_eq!(directory["items"][0]["label"], "Reader");
    Box::pin(directory_page(store, &session, child)).await;

    // ---- Moment 2: the delivery takes effect and writes `session.created` ------
    let due = store.due_deliveries(store.delivery_scan_boundary().await.unwrap(), None, 2).await.unwrap();
    let [pending] = due.as_slice() else { panic!("one real child delivery") };
    let claim = store.claim_delivery(&pending.delivery_id).await.unwrap().unwrap();
    let before_creation = revision(store, &session, MAIN).await;
    let DeliveryEffect::Applied { agent_id: created, inbox: Some(_), .. } =
        store.apply_delivery(&claim, "delivery-node").await.unwrap()
    else {
        panic!("the delivery creates the child and its initial configuration input")
    };
    assert_eq!(created, child_id);
    let after_creation = revision(store, &session, MAIN).await;
    // `session.created` and the delivered input each advance the child's agent-state
    // document inside this one transaction. The parent rises once for the commit.
    assert_eq!(after_creation, before_creation + 1, "one transaction raises the parent once, not once per statement");
    let registered = directory_of(store, &session, after, after_creation).await;
    assert_eq!(registered["items"][0]["status"], "idle");
    assert_eq!(registered["items"][0]["dispatch_run"], json!({
        "parent_call_id": "call-1", "trigger_request_id": pending.delivery_id,
        "run_id": null, "outcome": null, "started_at": null, "finished_at": null,
    }));

    // ---- Moment 3: the subagent starts a Run --------------------------------
    let (child_lease, mut child_version) = open(store, &session, &created, CHILD_RUN, "child-node").await;
    let after_start = revision(store, &session, MAIN).await;
    assert_eq!(after_start, after_creation + 1, "a subagent starting a Run raises the parent once");
    let directory = directory_of(store, &session, after_creation, after_start).await;
    assert_eq!(directory["items"][0]["status"], "running");
    assert_eq!(directory["items"][0]["run_id"], CHILD_RUN);
    assert!(directory["items"][0]["started_at"].is_number(), "the Run has a start time");
    assert_eq!(directory["items"][0]["dispatch_run"]["run_id"], CHILD_RUN);
    assert_eq!(directory["items"][0]["dispatch_run"]["started_at"], directory["items"][0]["started_at"]);
    assert_eq!(directory["items"][0]["first_round_started_at"], directory["items"][0]["started_at"]);

    // ---- Moment 3 again: an ordinary commit of the subagent -----------------
    store.intake_step(&session, &created, CHILD_RUN, &child_lease).await.unwrap();
    let before_step = revision(store, &session, MAIN).await;
    let RunCommitOutcome::Committed { version, previous, .. } = commit(
        store, &session, &created, CHILD_RUN, &child_lease, child_version, &model_step("child-model"),
    ).await else {
        panic!("the subagent's step commits")
    };
    assert!(version.revision > previous.revision, "a model step changes the agent's documents");
    child_version = version;
    let after_step = revision(store, &session, MAIN).await;
    assert_eq!(after_step, before_step + 1, "a subagent commit that changes its agent state raises the parent once");
    assert_eq!(store.parent_revision(PRODUCT.product_id, &session, &created).await.unwrap().unwrap().revision, after_step);

    // Idempotence: the exact replay of that batch is not a new commit.
    let RunCommitOutcome::AlreadyCommitted {
        receipt: ReplayReceipt {
            version: replayed, ..
        },
    } = commit(
        store, &session, &created, CHILD_RUN, &child_lease, child_version, &model_step("child-model"),
    ).await
    else {
        panic!("the same batch replays exactly")
    };
    assert_eq!(replayed.revision, child_version.revision);
    assert_eq!(revision(store, &session, MAIN).await, after_step, "an exact replay does not raise the parent again");
    // Applying the same delivery again is not a new commit either.
    assert!(matches!(
        store.apply_delivery(&claim, "delivery-node").await.unwrap(),
        DeliveryEffect::NotClaimed
    ));
    assert_eq!(revision(store, &session, MAIN).await, after_step);

    // An intake with nothing to consume changes no document and raises nothing.
    let empty = store.intake_step(&session, &created, CHILD_RUN, &child_lease).await.unwrap();
    assert_eq!(empty.previous.revision, empty.version.revision);
    assert_eq!(revision(store, &session, MAIN).await, after_step, "an empty intake does not raise the parent");

    // ---- The main agent's own later commit still raises only itself ---------
    let before_own = revision(store, &session, MAIN).await;
    let before_child = revision(store, &session, &created).await;
    let RunCommitOutcome::Committed { .. } =
        commit(store, &session, MAIN, MAIN_RUN, &main_lease, main_version, &finish_rows()).await
    else {
        panic!("the main agent finishes its Run")
    };
    assert_eq!(revision(store, &session, MAIN).await, before_own + 1);
    assert_eq!(revision(store, &session, &created).await, before_child, "a main agent commit does not touch the child");
    assert_eq!(directory_of(store, &session, before_own, before_own + 1).await, Value::Null);

    // ---- A refused subagent transaction raises nothing (atomicity) ----------
    let before_refused = revision(store, &session, MAIN).await;
    // A stale expectation refuses the whole write before it starts.
    let stale = RunVersion { journal_seq: child_version.journal_seq - 1, revision: child_version.revision };
    let refused = store
        .commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session, agent_id: &created, run_id: CHILD_RUN, lease: &child_lease,
            expected: stale, rows: &model_step("refused"),
        })
        .await;
    assert!(matches!(refused, Err(StoreError::RequestConflict)), "{refused:?}");
    assert_eq!(revision(store, &session, MAIN).await, before_refused, "a refused commit leaves the parent where it was");
    // A commit under a lease this agent does not hold is refused at the fence.
    // The lease is the main agent's, so the child's own lease check fails.
    let foreign = store.acquire_lease(&session, MAIN, "foreign-node").await.unwrap().unwrap().token;
    let refused = store
        .commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &session, agent_id: &created, run_id: CHILD_RUN, lease: &foreign,
            expected: child_version, rows: &model_step("foreign"),
        })
        .await;
    assert!(refused.is_err(), "a commit under another agent's lease is refused: {refused:?}");
    assert_eq!(
        revision(store, &session, MAIN).await,
        before_refused,
        "a commit refused at the fence leaves the parent where it was"
    );

    // ---- The snapshot and the incremental batch agree -----------------------
    let watermark = store
        .observation_watermark_with_reset(ObserveAuthorization::Request(PRODUCT), ObserveTarget { session_id: &session, agent_id: MAIN })
        .await
        .unwrap();
    let snapshot = snapshot_directory(store, &session, before_own).await;
    assert_eq!(snapshot["rev"], watermark.revision, "the directory is versioned by the main agent's revision");
    assert_eq!(snapshot["items"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["items"][0]["status"], "running");
    assert_eq!(snapshot["items"][0]["result_preview"], "");

    let (child_lease, child_version) = Box::pin(observe_child_question(
        store, &session, &created, &child_lease, child_version,
    )).await;

    Box::pin(verify_child_result_and_restore(
        store, &session, &created, &child_lease, child_version, watermark.revision, &foreign,
    )).await;
}

async fn verify_child_result_and_restore(
    store: &impl Store,
    session: &str,
    child: &str,
    child_lease: &anywhere_engine_store::store::LeaseToken,
    child_version: RunVersion,
    before: i64,
    parent_lease: &anywhere_engine_store::store::LeaseToken,
) {
    let expected = "结果".repeat(200);
    let answer = format!("fixture-hidden{expected}尾");
    // The public preview comes from this Run's final timeline card, including
    // its step's replacement, while the private delivery preserves the answer.
    let public = format!("[redacted]{expected}尾");
    let public_preview: String = public.chars().take(400).collect();
    let mut rows = model_step("final-child-model");
    rows[1].content.insert("message".into(), json!({
        "role": "assistant",
        "content": answer,
        "tool_calls": [],
    }));
    let mut rows = rows.to_vec();
    rows.push(fact(RunRowKind::RunEnded, "child-end", json!({
        "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
    })));
    assert!(matches!(
        commit(store, session, child, CHILD_RUN, child_lease, child_version, &rows).await,
        RunCommitOutcome::Committed { .. }
    ));
    let after_end = revision(store, session, MAIN).await;
    let listed = opening_directory(store, session).await;
    let [item] = listed.as_array().unwrap().as_slice() else { panic!("the completed child is listed") };
    assert_eq!(item["last_outcome"], "completed");
    assert_eq!(item["result_preview"], public_preview);
    assert_eq!(item["dispatch_run"]["run_id"], CHILD_RUN);
    assert_eq!(item["dispatch_run"]["outcome"], "completed");
    assert_eq!(item["dispatch_run"]["finished_at"], item["finished_at"]);
    assert_eq!(item["first_round_finished_at"], item["finished_at"]);
    let updated = directory_of(store, session, before, after_end).await;
    assert_eq!(&updated["items"][0], item);
    assert_eq!(snapshot_directory(store, session, 0).await, updated);

    let due = store.due_deliveries(store.delivery_scan_boundary().await.unwrap(), None, 2).await.unwrap();
    let [pending] = due.as_slice() else { panic!("one result delivery") };
    let claim = store.claim_delivery(&pending.delivery_id).await.unwrap().unwrap();
    assert!(matches!(
        store.apply_delivery(&claim, "delivery-node").await.unwrap(),
        DeliveryEffect::Applied { .. }
    ));
    let page = store.session_timeline(PRODUCT, session, 20, None).await.unwrap();
    let snapshot = page.opening.unwrap().into_snapshot(session);
    let [result] = snapshot["queued_inputs"].as_array().unwrap().as_slice()
        else { panic!("one result in the parent's inbox") };
    assert_eq!(result["kind"], "subagent_result");
    assert_eq!(result["title"], "Read the fixture");
    // SA-04: the queued item carries the delivered answer. A delivery is not
    // model output on the parent's timeline, so neither agent's redaction list
    // is applied to it: the declared word `fixture-hidden` is shown as sent,
    // even though both the parent's and the child's step config declare it. The
    // answer is 1217 bytes, under the preview bound, so it is published whole.
    // The child's own timeline and the directory's `result_preview` above stay
    // masked; the clipping of an overlong delivery is pinned by
    // `dispatch_subagent/redaction.rs`.
    assert_eq!(result["content"], answer);

    assert!(store.release_lease(session, MAIN, parent_lease).await.unwrap());
    let target = ArchiveTarget { product: PRODUCT, session_id: session };
    store.archive_current(ArchiveSession {
        target, retention_seconds: 600.0, close_active: true, holder: "archive-fixture",
    }, "archive-subagent-parent-revision").await.unwrap();
    store.restore_current(target, "restore-subagent-parent-revision").await.unwrap();
    let restored = opening_directory(store, session).await;
    assert_eq!(restored[0]["result_preview"], public_preview);
    for key in ["dispatch_run", "first_round_started_at", "first_round_finished_at"] {
        assert_eq!(restored[0][key], item[key]);
    }

}

async fn observe_child_question(
    store: &impl Store,
    session: &str,
    child: &str,
    child_lease: &anywhere_engine_store::store::LeaseToken,
    child_version: RunVersion,
) -> (anywhere_engine_store::store::LeaseToken, RunVersion) {
    let main = ObserveTarget { session_id: session, agent_id: MAIN };
    let auth = ObserveAuthorization::Request(PRODUCT);
    let (mut main_snapshot, _) = Box::pin(store.timeline_changes(auth, main, None)).await.unwrap()
        .into_session_update(session);
    let before_wait = revision(store, session, MAIN).await;
    let (block, call) = Box::pin(park_child_question(store, session, child, child_lease, child_version)).await;
    let after_wait = revision(store, session, MAIN).await;
    let batch = Box::pin(store.committed_docs(PRODUCT.product_id, main, before_wait, after_wait)).await.unwrap();
    let batch = DocsBatch::decode(&batch.encode().unwrap()).unwrap();
    let DocsDelivery::Send(frame) = batch.delivery_after(batch.scope(), before_wait, after_wait).unwrap()
        else { panic!("the child wait advances the main subscription") };
    let update = frame.session_update(&mut main_snapshot);
    let opening = Box::pin(main_observation_opening(store, session)).await;
    assert_eq!(update["snapshot"]["pending_blocks"], opening["pending_blocks"]);
    let [pending] = opening["pending_blocks"].as_array().unwrap().as_slice()
        else { panic!("one child question") };
    assert_eq!(pending["agent_id"], child);
    assert_eq!(pending["block_id"], block);
    assert_eq!(pending["block"], json!({"kind":"question","payload":{"question":"Choose an environment"}}));
    let SessionBlockResolution::Recorded { agent_id, version, wake: true } = Box::pin(store.respond_to_session_block(
        SessionBlockTarget { config_update: None, product: PRODUCT, session_id: session, block_id: &block },
        SessionBlockAnswer::ToolResult(WaitAnswer::Resolved { content: "staging".into() }),
    )).await.unwrap() else { panic!("the answer resumes the original child") };
    assert_eq!(agent_id, child);
    let after_answer = revision(store, session, MAIN).await;
    let batch = Box::pin(store.committed_docs(PRODUCT.product_id, main, after_wait, after_answer)).await.unwrap();
    let DocsDelivery::Send(frame) = batch.delivery_after(batch.scope(), after_wait, after_answer).unwrap()
        else { panic!("the child answer advances the main subscription") };
    assert_eq!(frame.session_update(&mut main_snapshot)["snapshot"]["pending_blocks"], json!([]));
    let (child_lease, resumed) = open(store, session, child, CHILD_RUN, "child-node").await;
    assert!(resumed.journal_seq >= version.journal_seq);
    let RunCommitOutcome::Committed { version: finished, .. } = commit(
        store, session, child, CHILD_RUN, &child_lease, resumed, &[
            fact(RunRowKind::ToolEnded, "question-result", json!({
                "call_id":call, "outcome":"completed",
                "message":{"role":"tool", "tool_call_id":call, "content":"staging"},
            })),
            fact(RunRowKind::StepEnded, "question-end", json!({"outcome":"completed"})),
        ],
    ).await else { panic!("the child completes the answered step") };
    (child_lease, finished)
}

async fn park_child_question(
    store: &impl Store,
    session: &str,
    child: &str,
    child_lease: &anywhere_engine_store::store::LeaseToken,
    child_version: RunVersion,
) -> (String, &'static str) {
    let question = BlockStart::Wait(WaitStart::External {
        block: ExternalWaitBlock {
            kind: "question".into(),
            payload: serde_json::Map::from_iter([("question".into(), json!("Choose an environment"))]),
        timeout_result: None,
        },
        deadline: None,
    });
    let call = "choose-env";
    let block = question.id(CHILD_RUN, call);
    let rows = [
        fact(RunRowKind::StepStarted, "question-step", json!({})),
        fact(RunRowKind::ModelCall, "question-model", json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"", "tool_calls":[
                {"id":call, "name":"AskUserQuestion", "arguments":{}}
            ]},
        })),
        fact(RunRowKind::ToolDispatched, "question-dispatch", json!({
            "call_id":call, "arguments":{}, "allow_basis":{},
        })),
        question.row(&block, call).unwrap(),
    ];
    assert!(matches!(commit(store, session, child, CHILD_RUN, child_lease, child_version, &rows).await,
        RunCommitOutcome::Committed { .. }));
    assert_eq!(store.suspend_run(BlockRun {
        session_id: session, agent_id: child, run_id: CHILD_RUN, lease: child_lease,
    }).await.unwrap(), SuspendOutcome::Parked);
    (block, call)
}

async fn main_observation_opening(store: &impl Store, session: &str) -> Value {
    let SessionHistoryRead::Page { page, .. } = Box::pin(store.session_observation_history(
        PRODUCT, SessionObservationTarget { session_id: session, agent_id: None }, 20, 0, None,
    )).await.unwrap() else { panic!("main opening") };
    page.opening.unwrap().into_snapshot(session)
}

async fn stopping_child_clears_main_pending(store: &impl Store, request_id: &str, queued: bool) {
    let session = session(store, request_id, None).await;
    let (main_lease, main_version) = open(store, &session, MAIN, MAIN_RUN, "main-node").await;
    dispatch(store, &session, &main_lease, main_version).await;
    let due = store.due_deliveries(store.delivery_scan_boundary().await.unwrap(), None, 2).await.unwrap();
    let [pending] = due.as_slice() else { panic!("one child delivery") };
    let claim = store.claim_delivery(&pending.delivery_id).await.unwrap().unwrap();
    let DeliveryEffect::Applied { agent_id: child, .. } = store.apply_delivery(&claim, "delivery-node").await.unwrap()
        else { panic!("the child is registered") };
    let (child_lease, child_version) = open(store, &session, &child, CHILD_RUN, "child-node").await;
    let (block, _) = Box::pin(park_child_question(store, &session, &child, &child_lease, child_version)).await;
    let mut snapshot = Box::pin(main_observation_opening(store, &session)).await;
    let [pending] = snapshot["pending_blocks"].as_array().unwrap().as_slice()
        else { panic!("one child question before stop") };
    assert_eq!(pending["block_id"], block);
    assert_eq!(pending["agent_id"], child);
    let before_stop = revision(store, &session, MAIN).await;
    if queued {
        let id = Box::pin(store.enqueue_subagent_stop(QueueSubagentStop {
            product: PRODUCT, session_id: &session, child_agent_id: &child,
        })).await.unwrap().unwrap();
        let claim = store.claim_delivery(&id).await.unwrap().unwrap();
        assert!(matches!(Box::pin(store.apply_delivery(&claim, "stop-node")).await.unwrap(),
            DeliveryEffect::Applied { stopped_run: Some(stopped), .. } if stopped.run_id == CHILD_RUN));
    } else {
        assert!(matches!(Box::pin(store.stop_agent(StopAgent {
            product: PRODUCT, session_id: &session, agent_id: &child, holder: "stop-node",
        })).await.unwrap(), StopOutcome::Accepted { run_id, .. } if run_id == CHILD_RUN));
    }

    let after_stop = revision(store, &session, MAIN).await;
    assert_eq!(after_stop, before_stop + 1, "the stop advances the main subscription once");
    let main = ObserveTarget { session_id: &session, agent_id: MAIN };
    let batch = Box::pin(store.committed_docs(PRODUCT.product_id, main, before_stop, after_stop)).await.unwrap();
    let DocsDelivery::Send(frame) = batch.delivery_after(batch.scope(), before_stop, after_stop).unwrap()
        else { panic!("the main subscription delivers the stopped child update") };
    assert_eq!(frame.session_update(&mut snapshot)["snapshot"]["pending_blocks"], json!([]));
    assert_eq!(Box::pin(main_observation_opening(store, &session)).await["pending_blocks"], json!([]));
}

#[tokio::test]
// @scenario subagent-pending-in-main-chat@34923d617c0ed27f
async fn sqlite_stopped_child_removes_pending_from_main_subscription() {
    for queued in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let store = SqliteProvider::open(&root.path().join("stopped-child.db"), NonZeroU16::MIN).await.unwrap();
        Box::pin(stopping_child_clears_main_pending(&store, "stopped-child", queued)).await;
    }
}

// @scenario list-subagents-committed-directory@b95852b368679400
#[tokio::test]
// @scenario subagent-pending-in-main-chat@34923d617c0ed27f
async fn sqlite_subagent_commits_raise_the_main_agent_revision_once_per_transaction() {
    let root = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(&root.path().join("subagents.db"), NonZeroU16::MIN).await.unwrap()
        .with_output_mask_factory(test_output_mask());
    contract(&store).await;
}

#[tokio::test]
async fn sqlite_parent_config_updates_directory_labels() {
    let root = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(&root.path().join("rename-child.db"), NonZeroU16::MIN).await.unwrap();
    Box::pin(rename_definition(&store)).await;
}

/// The provider-specific caller checks the whole persisted session sequence up to the last receipt.
async fn shared_session_sequence(store: &impl Store) -> (String, u64) {
    let session = session(store, "shared-sequence", None).await;
    let (main_lease, main_open) = open(store, &session, MAIN, MAIN_RUN, "main-node").await;
    let (_, _, dispatched) = dispatch(store, &session, &main_lease, main_open).await;
    let due = store.due_deliveries(store.delivery_scan_boundary().await.unwrap(), None, 2).await.unwrap();
    let [pending] = due.as_slice() else { panic!("one child delivery") };
    let claim = store.claim_delivery(&pending.delivery_id).await.unwrap().unwrap();
    let DeliveryEffect::Applied { agent_id: child, .. } = store.apply_delivery(&claim, "delivery-node").await.unwrap() else {
        panic!("the child's creation and input commit")
    };
    let (child_lease, child_open) = open(store, &session, &child, CHILD_RUN, "child-node").await;
    assert!(child_open.journal_seq > dispatched.journal_seq, "the child starts after the parent's dispatch");
    let RunCommitOutcome::Committed { version: main_closed, previous, .. } =
        commit(store, &session, MAIN, MAIN_RUN, &main_lease, dispatched, &finish_rows()).await
    else { panic!("the parent finishes after the child opens") };
    assert_eq!(previous.journal_seq, dispatched.journal_seq);
    assert!(main_closed.journal_seq > child_open.journal_seq);

    let rows = model_step("child-model");
    let RunCommitOutcome::Committed { version: child_step, previous, .. } =
        commit(store, &session, &child, CHILD_RUN, &child_lease, child_open, &rows).await
    else { panic!("the child commits after the parent finishes") };
    assert_eq!(previous.journal_seq, child_open.journal_seq);
    let RunCommitOutcome::AlreadyCommitted { receipt } =
        commit(store, &session, &child, CHILD_RUN, &child_lease, child_open, &rows).await
    else { panic!("the child can replay its batch exactly") };
    assert_eq!(receipt.version, child_step);
    assert_eq!(receipt.first_seq.get(), main_closed.journal_seq + 1);
    assert_eq!(receipt.preceding.map(|seq| seq.get()), Some(child_open.journal_seq));
    (session, child_step.journal_seq)
}

// @scenario session-journal-shared-sequence@55d2f331de11f4fd
#[tokio::test]
async fn sqlite_main_and_child_share_a_sequence_without_moving_each_others_position() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("session-sequence.db");
    let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let (session, last_seq) = shared_session_sequence(&store).await;
    let reader = rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut query = reader.prepare("SELECT seq FROM journal WHERE session_id = ?1 ORDER BY seq").unwrap();
    let actual = query.query_map([&session], |row| row.get::<_, i64>(0)).unwrap()
        .collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(actual, (1..=i64::try_from(last_seq).unwrap()).collect::<Vec<_>>());
}

/// L-04 (2026-12 revision): a fresh commit that keeps its credential declares the
/// execution-right sample. A batch that ends the run and deletes the credential
/// declares none. A subagent's commit names the parent revision it raised
/// (SV-10). The product authorization snapshot stays `None` while no commit
/// transaction reads the product auth columns.
#[tokio::test]
async fn sqlite_commit_receipt_carries_execution_sample_and_parent_revision() {
    let root = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(&root.path().join("receipt-sample.db"), NonZeroU16::MIN).await.unwrap();
    let session = session(&store, "receipt-sample", None).await;
    let (main_lease, main_open) = open(&store, &session, MAIN, MAIN_RUN, "main-node").await;
    let (_, _, dispatched) = dispatch(&store, &session, &main_lease, main_open).await;
    let due = store.due_deliveries(store.delivery_scan_boundary().await.unwrap(), None, 2).await.unwrap();
    let [pending] = due.as_slice() else { panic!("one child delivery") };
    let claim = store.claim_delivery(&pending.delivery_id).await.unwrap().unwrap();
    let DeliveryEffect::Applied { agent_id: child, .. } =
        store.apply_delivery(&claim, "delivery-node").await.unwrap()
    else {
        panic!("the delivery creates the child")
    };

    // The main agent's finish deletes its credential, so the receipt declares no
    // execution-right sample. There is no parent to raise.
    let RunCommitOutcome::Committed { lease_remaining_seconds, parent_revision, product_auth, .. } =
        commit(&store, &session, MAIN, MAIN_RUN, &main_lease, dispatched, &finish_rows()).await
    else { panic!("the main agent commits its final batch") };
    assert_eq!(
        lease_remaining_seconds, None,
        "a run-ending batch deletes the credential and declares no execution-right sample"
    );
    assert_eq!(parent_revision, None, "a main agent has no parent to raise");
    assert_eq!(product_auth, None, "no commit transaction reads the product auth columns yet");

    // A subagent's fresh commit: the sample and the raised parent revision.
    let (child_lease, child_open) = open(&store, &session, &child, CHILD_RUN, "child-node").await;
    let before_step = revision(&store, &session, MAIN).await;
    let RunCommitOutcome::Committed { lease_remaining_seconds, parent_revision, .. } =
        commit(&store, &session, &child, CHILD_RUN, &child_lease, child_open, &model_step("child-model")).await
    else { panic!("the child commits its step") };
    let sample =
        lease_remaining_seconds.expect("the child's fresh commit declares the execution-right sample");
    assert!((0.0..=30.0).contains(&sample), "the sample is the credential's remaining seconds: {sample}");
    assert_eq!(
        parent_revision,
        Some(ParentRevision { agent_id: MAIN.to_owned(), revision: before_step + 1 }),
        "the child's commit names the parent revision it raised in the same transaction",
    );
}

// The opening snapshot lists a directory that was accepted but not registered
// yet (V-20), and so does the next incremental batch: the dispatch row raised the
// main revision, and the directory is versioned by that revision.
#[tokio::test]
async fn sqlite_an_unregistered_dispatch_alone_is_carried_by_the_next_incremental_batch() {
    let root = tempfile::tempdir().unwrap();
    let store = SqliteProvider::open(&root.path().join("dispatch-only.db"), NonZeroU16::MIN).await.unwrap();
    let session = session(&store, "create", None).await;
    let (lease, expected) = open(&store, &session, MAIN, MAIN_RUN, "main-node").await;
    let (before, after, _) = dispatch(&store, &session, &lease, expected).await;
    assert_eq!(after, before + 1);
    let directory = directory_of(&store, &session, before, after).await;
    assert_eq!(directory["rev"], after, "the directory is versioned by the revision the dispatch row raised");
    assert_eq!(directory["items"].as_array().unwrap().len(), 1);
    assert_eq!(directory["items"][0]["status"], "dispatched");
    assert_eq!(directory["items"][0]["label"], "reader", "a definition without a label is named by its name");
    assert!(directory["items"][0]["run_id"].is_null());
    // The opening snapshot of a connection opened after the dispatch lists it too.
    let snapshot = snapshot_directory(&store, &session, 0).await;
    assert_eq!(snapshot["items"][0]["status"], "dispatched");
    assert_eq!(snapshot["rev"], after);
}
