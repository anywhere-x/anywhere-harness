//! C-03 / R-06 on SQLite. A main agent's text-only final batch — the one
//! `PreparedRunCommit::closes_text_step` names — carries the public documents
//! it changed out of the committing transaction itself (`RunCommitDelta::
//! observation`), so publication needs no `committed_docs` read afterwards.
//!
//! The contract is equality, not shape: the batch the commit returns is the
//! batch the authorized reader would have read for `(previous.revision,
//! version.revision]`, byte for byte. Whatever the commit cannot rebuild from
//! what it already read and wrote is `None`, and the reader stays the source.
//!
//! On SQLite a main agent that has a subagent directory is one of those cases:
//! the directory needs every child row, which this commit does not read.

#[path = "support/text_close_compaction.rs"]
mod batch;

use std::{num::NonZeroU16, sync::Arc};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ChildDispatch, ChildPermission, CreateSessionWithBackground, CreationBackground,
        CrossAgentDeliveryStore, DeliveryCommitStore,
        DeliveryEffect, HookNotice, LeaseStore, MessageAdmission, NewSession, OpenedRunKind,
        PreparedUserMessage, ProductSource, ReplayReceipt, RunCommit, RunCommitOutcome, RunCommitRow,
        RunCommitStore, RunIntakeStore,
        RunRowKind, RunVersion, RunWriteGuard, ScheduledAdmissionStore, SessionAdmission, StoreError,
        ToolDelivery, ToolDeliveryAction,
        observe::{
            ObserveTarget,
            docs::{CommittedDocsStore, DocsBatch, DocsCoverage, DocsScope},
        },
    },
};
use batch::{model_call, row, text_close_batch};
use serde_json::{Map, Value, json};
use tempfile::TempDir;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "direct-docs-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const MAIN: &str = "main";
const RUN: &str = "direct-docs-run";

/// The model's answer names a usage, so the agent row carries a measured meter
/// (`context_used`): the public `context_usage` then needs no context estimate.
const METERED_REPLY: u64 = 110;

/// A declaration with every section the public agent document projects: the
/// model, the permission and the context window. The window is what makes a
/// missing meter require a context estimate.
///
/// `subagents` is here so `dispatch_child` finds its definition; it does not by
/// itself put any row in the directory.

struct Fixture {
    _dir: TempDir,
    path: std::path::PathBuf,
    store: SqliteProvider,
    session: String,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("direct-docs.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES (?1, 'fixture', 'unused-test-public-key', '2026-01-01T00:00:00Z')",
                [PRODUCT.product_id],
            )
            .unwrap();
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = store
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: MAIN,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fixture must create a main agent");
        };
        Self { _dir: dir, path, store, session }
    }

    /// One product input through the current entry (`POST /sessions/inputs/submit`).
    /// The public entry addresses the session: the main agent is located inside
    /// the write transaction.
    async fn submit(&self, id: &str, config: Option<&Map<String, Value>>) {
        let config: &Map<String, Value> = match config {
            Some(config) => config,
            None => default_config(),
        };
        let (agent_id, scheduled) = self
            .store
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id: id,
                title: Some("a title"),
                body: "a question",
                config,
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(agent_id, MAIN, "the main agent is located inside the write");
        assert!(
            matches!(scheduled.admission, MessageAdmission::Delivered(_)),
            "the input {id:?} is a new delivery, got {:?}",
            scheduled.admission
        );
    }

    fn target(&self) -> ObserveTarget<'_> {
        ObserveTarget { session_id: &self.session, agent_id: MAIN }
    }

    /// Open a Run on one ordinary message. The agent is between steps; the
    /// returned version is the one its first step is committed against.
    async fn start(&self, config: Option<&Map<String, Value>>) -> (anywhere_engine_store::store::LeaseToken, RunVersion) {
        self.submit("open", config).await;
        let lease = self.store
            .acquire_lease(&self.session, MAIN, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = self
            .store
            .open_run(&self.session, MAIN, RUN, &lease)
            .await
            .unwrap()
            .expect("fixture must open a Run");
        assert_eq!(opened.kind, OpenedRunKind::Started);
        (lease, opened.snapshot.version)
    }
    async fn commit(
        &self,
        lease: &anywhere_engine_store::store::LeaseToken,
        expected: RunVersion,
        rows: &[RunCommitRow],
    ) -> Result<RunCommitOutcome, StoreError> {
        self.store
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &self.session,
                agent_id: MAIN,
                run_id: RUN,
                lease,
                expected,
                rows,
            })
            .await
    }

    async fn committed(
        &self,
        lease: &anywhere_engine_store::store::LeaseToken,
        expected: RunVersion,
        rows: &[RunCommitRow],
    ) -> Committed {
        self.committed_as(MAIN, RUN, lease, expected, rows).await
    }

    async fn committed_as(
        &self,
        agent: &str,
        run: &str,
        lease: &anywhere_engine_store::store::LeaseToken,
        expected: RunVersion,
        rows: &[RunCommitRow],
    ) -> Committed {
        match self
            .store
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &self.session,
                agent_id: agent,
                run_id: run,
                lease,
                expected,
                rows,
            })
            .await
            .unwrap()
        {
            RunCommitOutcome::Committed { previous, version, delta, .. } => {
                Committed { previous, version, observation: delta.observation }
            }
            RunCommitOutcome::AlreadyCommitted { .. } => panic!("expected a fresh commit"),
        }
    }

    /// Open a Run on one ordinary message under a given run id. The agent is
    /// between steps; the returned version is the one its first step is
    /// committed against.
    async fn start_run(&self, run: &str) -> (anywhere_engine_store::store::LeaseToken, RunVersion) {
        // Each Run opens on its own message; a request id repeats nothing.
        self.submit(run, None).await;
        let lease = self.store
            .acquire_lease(&self.session, MAIN, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = self
            .store
            .open_run(&self.session, MAIN, run, &lease)
            .await
            .unwrap()
            .expect("fixture must open a Run");
        assert_eq!(opened.kind, OpenedRunKind::Started);
        (lease, opened.snapshot.version)
    }

    /// The authorized reader's batch for the interval a commit covered.
    async fn read_back(&self, committed: &Committed) -> Vec<u8> {
        let from = i64::try_from(committed.previous.revision).unwrap();
        let to = i64::try_from(committed.version.revision).unwrap();
        self.store
            .committed_docs(PRODUCT.product_id, self.target(), from, to)
            .await
            .unwrap()
            .encode()
            .unwrap()
    }

    /// Dispatch one subagent from the main agent's open Run and close that
    /// step with the tool's result. Returns the version the next step starts from.
    async fn dispatch_child(&self, lease: &anywhere_engine_store::store::LeaseToken, expected: RunVersion) -> RunVersion {
        let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
            definition_name: "reader".into(),
            agent_name: None,
            title: Some("Read the fixture".into()),
            task: "Read the fixture".into(),
            config: json!({"skills": [{"name": "sample"}]}).as_object().unwrap().clone(),
            permission: ChildPermission::Inherit,
            background: Vec::new(),
            workspaces: None,
        });
        let RunCommitOutcome::Committed { version, .. } = self
            .store
            .commit_run_with_delivery(
                RunCommit {
                    product_id: PRODUCT.product_id,
                    session_id: &self.session,
                    agent_id: MAIN,
                    run_id: RUN,
                    lease,
                    expected,
                    rows: &[
                        row(RunRowKind::StepStarted, "dispatch-started", json!({})),
                        row(
                            RunRowKind::ModelCall,
                            "dispatch-model",
                            json!({
                                "outcome": "completed", "attempts": 1, "retries": [],
                                "message": {"role": "assistant", "content": "", "tool_calls": [
                                    {"id": "call-1", "name": "DispatchSubagent", "arguments": {}}]},
                            }),
                        ),
                        row(
                            RunRowKind::ToolDispatched,
                            "dispatch",
                            json!({"call_id": "call-1", "arguments": {}, "allow_basis": {}}),
                        ),
                    ],
                },
                ToolDelivery { dispatch_source_key: "dispatch", action: &action },
                RunWriteGuard::unrestricted(),
            )
            .await
            .unwrap()
        else {
            panic!("the dispatch batch commits once");
        };
        // The accepted dispatch alone is a directory entry (V-20), before the
        // delivery registers the child.
        self.committed(
            lease,
            version,
            &[
                row(
                    RunRowKind::ToolEnded,
                    "result-call-1",
                    json!({
                        "call_id": "call-1", "outcome": "completed",
                        "message": {"role": "tool", "tool_call_id": "call-1", "content": "dispatched"},
                    }),
                ),
                row(RunRowKind::StepEnded, "dispatch-step-end", json!({"outcome": "completed"})),
            ],
        )
        .await
        .version
    }
}

struct Committed {
    previous: RunVersion,
    version: RunVersion,
    observation: Option<Arc<DocsBatch>>,
}

/// The text-only final batch, with the model's usage on its call.
fn metered_close(tag: &str, reply: &str, reasoning: Option<&str>) -> Vec<RunCommitRow> {
    let mut rows = text_close_batch(tag, reply);
    let model = rows
        .iter_mut()
        .find(|row| row.kind == RunRowKind::ModelCall)
        .expect("the final batch records its reply");
    model.content.insert(
        "usage".into(),
        json!({"prompt_tokens": METERED_REPLY - 10, "completion_tokens": 10}),
    );
    if let Some(reasoning) = reasoning {
        model.content
            .get_mut("message")
            .and_then(Value::as_object_mut)
            .expect("the reply is an object")
            .insert("reasoning".into(), json!(reasoning));
    }
    rows
}

/// One complete step that leaves the Run open: the reply alone, with a usage.
fn metered_step(tag: &str, reply: &str) -> Vec<RunCommitRow> {
    let mut model = model_call(tag, reply, vec![]);
    model.content.insert(
        "usage".into(),
        json!({"prompt_tokens": METERED_REPLY - 10, "completion_tokens": 10}),
    );
    vec![
        row(RunRowKind::StepStarted, &format!("{tag}-started"), json!({})),
        model,
        row(
            RunRowKind::StepEnded,
            &format!("{tag}-step-end"),
            json!({"outcome": "completed"}),
        ),
    ]
}

/// The declaration of every Run the fixture opens unless a test says
/// otherwise. The main agent's policy names the one catalogue entry; the
/// permission and the subagent definitions are the caller's own top-level
/// keys; `agent.context` declares the window the public document reports.
static CONFIG: std::sync::OnceLock<Map<String, Value>> = std::sync::OnceLock::new();

fn default_config() -> &'static Map<String, Value> {
    CONFIG.get_or_init(|| {
        json!({
            "models": [{
                "id": "fixture-model", "name": "Fixture Model", "provider": "openai-chat",
                "base_url": "http://127.0.0.1:9/v1",
            }],
            "agent": {
                "name": "assistant", "label": "Main",
                "model_policy": {"model_id": "fixture-model"}, "tools": ["Read"],
                "context": {"window": 200_000, "trigger_ratio": 0.8},
            },
            "permission": {"preset": "workspace", "presence": "visible", "attitude": "ask"},
            "subagents": [{"name": "reader", "label": "Reader"}],
        })
        .as_object()
        .unwrap()
        .clone()
    })
}

/// The commit's batch and the reader's batch name the same scope and interval,
/// and carry the same bytes.
async fn assert_same_as_reader(fixture: &Fixture, committed: &Committed) -> Value {
    let observation = committed
        .observation
        .as_deref()
        .expect("a main agent's text-only final batch carries its public documents");
    assert_eq!(observation.scope(), &DocsScope::new(fixture.target(), PRODUCT.product_id));
    assert_eq!(
        observation.coverage(),
        DocsCoverage {
            from_rev: i64::try_from(committed.previous.revision).unwrap(),
            to_rev: i64::try_from(committed.version.revision).unwrap(),
        }
    );
    let direct = observation.encode().unwrap();
    let read = fixture.read_back(committed).await;
    assert_eq!(
        direct, read,
        "the commit's documents are the reader's documents, byte for byte"
    );
    assert_eq!(
        DocsBatch::decode(&direct).unwrap(),
        *observation,
        "the batch revalidates through the same decoder the transport uses"
    );
    serde_json::from_slice(&direct).unwrap()
}

// @scenario step-close-batch@810e5b7adcd994bc
// @proves C-03 R-06 V-20 SV-01 SV-03
#[tokio::test]
async fn sqlite_text_close_carries_the_public_batch_out_of_the_commit() {
    let fixture = Fixture::new().await;
    let (lease, version) = fixture.start(None).await;
    // A hook notice of this Run is still in the mailbox. The final batch
    // retires it in the same transaction; it is never a public inbox item.
    let notice = fixture
        .store
        .write_hook_notice(
            &fixture.session,
            MAIN,
            &HookNotice {
                run_id: RUN,
                source_key: "hook:veto",
                title: "Hook",
                body: "a veto the stop gate has not read",
            },
            &lease,
        )
        .await
        .unwrap();
    assert!(notice, "the notice is new");

    let closed = fixture
        .committed(&lease, version, &metered_close("fast", "the final answer", Some("weighing it")))
        .await;
    assert_eq!(closed.version.revision, closed.previous.revision + 1);
    let docs = assert_same_as_reader(&fixture, &closed).await;

    // The reader's coverage of that interval: the agent document and the
    // timeline, nothing else. The hook notice left no public inbox item and
    // the mailbox revision did not move, so no inbox document travels.
    let agent = &docs["docs"]["agent"];
    assert_eq!(agent["status"], "idle", "{docs}");
    assert_eq!(agent["run_id"], RUN);
    assert_eq!(agent["last_outcome"], "completed");
    assert_eq!(agent["last_completed"]["run_id"], RUN);
    assert_eq!(agent["rev"], i64::try_from(closed.version.revision).unwrap());
    assert_eq!(agent["step"], 1);
    assert_eq!(agent["context_usage"]["used"], METERED_REPLY);
    assert_eq!(agent["context_usage"]["basis"], "usage");
    assert_eq!(agent["context_usage"]["complete"], true);
    assert_eq!(agent["context_usage"]["window"], 200_000);
    assert_eq!(agent["model"]["name"], "Fixture Model");
    assert_eq!(agent["permission"]["preset"], "workspace");
    assert_eq!(agent["stage"], Value::Null, "a closed Run has no open tool stage");
    assert!(docs["docs"].get("inbox").is_none(), "{docs}");
    assert!(docs["docs"].get("subagents").is_none(), "no child was dispatched");

    // The timeline holds the Run's conclusion and the reply, by coordinate:
    // the Run card keeps the coordinate of the Run's start, the reply's
    // cards follow the model call. The reasoning card is stored first.
    let timeline = docs["docs"]["timeline"].as_array().unwrap();
    let kinds: Vec<&str> = timeline.iter().map(|entry| entry["kind"].as_str().unwrap()).collect();
    assert_eq!(kinds, ["run", "model.call.reasoning", "model.call.content"], "{timeline:?}");
    let run = &timeline[0];
    assert_eq!(timeline[1]["payload"]["reasoning"], "weighing it");
    assert_eq!(timeline[2]["payload"]["content"], "the final answer");
    assert_eq!(run["run_id"], RUN);
    assert_eq!(run["payload"]["title"], "a title");
    assert_eq!(run["payload"]["outcome"], "completed");
    assert_eq!(run["payload"]["stop_reason"]["kind"], "model_completed");
    assert_eq!(run["payload"]["fork_to_seq"], run["last_seq"]);
    assert!(run["payload"]["ended_at"].is_number());
    assert_eq!(
        (timeline[1]["seq"].as_i64(), timeline[1]["idx"].as_i64(), timeline[2]["idx"].as_i64()),
        (timeline[2]["seq"].as_i64(), Some(0), Some(1)),
        "a model call stores its reasoning card before its text card"
    );
    for entry in timeline {
        assert_eq!(entry["rev"], i64::try_from(closed.version.revision).unwrap());
        assert_eq!(entry["agent_id"], MAIN);
    }
    // The terminal card's own coordinates: the Run ended as the first Run of the
    // agent, so there is nothing to rewind to and the fork point is the end.
    assert_eq!(run["payload"]["rewind_to_seq"], 0);
    // Nothing private travelled.
    assert!(!docs.to_string().contains("a veto the stop gate"));
}

// The terminal coordinates of a later Run name the Run before it. The reader
// derives them from `view_timeline`; the commit must agree without that read.
// @proves C-03 SV-02
#[tokio::test]
async fn a_later_text_close_names_the_run_before_it() {
    let fixture = Fixture::new().await;
    let mut previous_end = 0_i64;
    for (run, answer) in [("first-run", "the first answer"), ("second-run", "the second answer")] {
        let (lease, version) = fixture.start_run(run).await;
        let closed = fixture
            .committed_as(MAIN, run, &lease, version, &metered_close(run, answer, None))
            .await;
        let docs = assert_same_as_reader(&fixture, &closed).await;
        let run_card = &docs["docs"]["timeline"][0];
        // A main agent's terminal card forks at its own end and rewinds to the Run
        // before it (zero for the agent's first Run). The commit names both.
        assert_eq!(run_card["payload"]["fork_to_seq"], run_card["last_seq"], "{run_card}");
        assert_eq!(run_card["payload"]["rewind_to_seq"], previous_end, "{run_card}");
        previous_end = run_card["last_seq"].as_i64().unwrap();
    }
}

// @proves C-03 SV-10
#[tokio::test]
async fn sqlite_text_close_with_a_subagent_directory_leaves_the_reader_the_batch() {
    let fixture = Fixture::new().await;
    let (lease, version) = fixture.start(None).await;
    // The Run first dispatches one subagent, so the directory is no longer
    // empty and is versioned by every later revision of the main agent.
    let version = fixture.dispatch_child(&lease, version).await;
    // The final answer is the next step, a text-only final batch.
    let closed = fixture
        .committed(&lease, version, &metered_close("fast", "the final answer", None))
        .await;
    assert!(
        closed.observation.is_none(),
        "the subagent directory is read by the authorized reader on SQLite"
    );
    let docs: Value = serde_json::from_slice(&fixture.read_back(&closed).await).unwrap();
    assert!(docs["docs"].get("subagents").is_none());
    assert!(docs["docs"].get("inbox").is_none(), "{docs}");
}

// @proves C-03 V-19
#[tokio::test]
async fn sqlite_text_close_leaves_the_reader_the_batch_when_the_meter_needs_an_estimate() {
    let fixture = Fixture::new().await;
    let (lease, version) = fixture.start(None).await;
    // The reply names no usage and nothing before it measured one, so the
    // public `context_usage` is an estimate of the whole context. That read
    // is not part of the commit, and the commit says so.
    let closed = fixture
        .committed(&lease, version, &text_close_batch("fast", "the final answer"))
        .await;
    assert!(
        closed.observation.is_none(),
        "a meter that needs the context is the reader's to estimate"
    );
    let docs: Value = serde_json::from_slice(&fixture.read_back(&closed).await).unwrap();
    let usage = &docs["docs"]["agent"]["context_usage"];
    assert_eq!(usage["basis"], "estimate", "{usage}");
    assert_eq!(usage["used"], Value::Null, "the estimate is made at publication");
    assert_eq!(usage["reason"], "projection_unavailable");
}

// @proves C-03 CF-10
#[tokio::test]
async fn sqlite_text_close_carries_the_batch_with_the_default_window() {
    // A complete declaration that declares no window anywhere: neither
    // `agent.context` nor the catalogue entry's `context_window_tokens`.
    let config: Map<String, Value> = json!({
        "models": [{
            "id": "fixture-model", "name": "Fixture Model", "provider": "openai-chat",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Main",
            "model_policy": {"model_id": "fixture-model"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone();
    let fixture = Fixture::new().await;
    let (lease, version) = fixture.start(Some(&config)).await;
    // CF-10: a declared window is used, and an undeclared one is the Runtime
    // default (128_000) -- an agent always has a window. The reply names a
    // usage, so the meter is the model's own and needs no context estimate:
    // nothing is left for the reader to add, and the commit carries the batch.
    let closed = fixture
        .committed(&lease, version, &metered_close("fast", "the final answer", None))
        .await;
    let docs = assert_same_as_reader(&fixture, &closed).await;
    let usage = &docs["docs"]["agent"]["context_usage"];
    assert_eq!(usage["window"], 128_000, "an undeclared window is the Runtime default");
    assert_eq!(usage["used"], METERED_REPLY);
    assert_eq!(usage["basis"], "usage");
    assert_eq!(usage["complete"], true);
}

// @proves C-03 C-02
#[tokio::test]
async fn sqlite_ordinary_steps_and_closes_carry_no_observation() {
    let fixture = Fixture::new().await;
    let (lease, version) = fixture.start(None).await;
    // An ordinary step is committed the same way as before.
    let step = fixture
        .committed(&lease, version, &metered_step("first", "an interim reply"))
        .await;
    assert!(step.observation.is_none(), "only the final batch carries documents");
    // The fallback shape of an ordinary close: the reply was recorded on its
    // own, the step is still open, and the close holds the step end and the
    // Run end with no model call of their own.
    let settled = fixture
        .committed(
            &lease,
            step.version,
            &[
                row(RunRowKind::StepStarted, "second-started", json!({})),
                model_call("second", "the reply on its own", vec![]),
            ],
        )
        .await;
    assert!(settled.observation.is_none(), "the reply alone is not a final batch");
    let ordinary = fixture
        .committed(&lease, settled.version, &batch::ordinary_close("second"))
        .await;
    assert!(ordinary.observation.is_none(), "the ordinary close is not a final batch");
    let docs: Value = serde_json::from_slice(&fixture.read_back(&ordinary).await).unwrap();
    assert_eq!(docs["docs"]["agent"]["status"], "idle", "the reader still has the close");
}

// @proves C-03 C-05
#[tokio::test]
async fn sqlite_a_tooled_close_leaves_the_reader_the_batch() {
    let fixture = Fixture::new().await;
    let (lease, version) = fixture.start(None).await;
    // The model calls one tool, which leaves the step open on that call.
    let settled = fixture
        .committed(
            &lease,
            version,
            &[
                row(RunRowKind::StepStarted, "started", json!({})),
                model_call(
                    "model",
                    "",
                    vec![json!({"id": "close-tool", "name": "fixture", "arguments": {}})],
                ),
            ],
        )
        .await;
    assert!(settled.observation.is_none());
    // The tool result then rides with the step end and the Run end. Its card
    // is hydrated from the tool's journal fact, which is the reader's read.
    let tooled = fixture
        .committed(&lease, settled.version, &batch::tooled_close("close"))
        .await;
    assert!(
        tooled.observation.is_none(),
        "a close that carries a tool end is not the text-only final batch"
    );
    let docs: Value = serde_json::from_slice(&fixture.read_back(&tooled).await).unwrap();
    assert_eq!(docs["docs"]["agent"]["status"], "idle", "the reader still has the close");
    assert!(
        docs["docs"]["timeline"].as_array().unwrap().iter().any(|entry| entry["kind"] == "tool.ended"),
        "{docs}"
    );
}

// @proves C-03
#[tokio::test]
async fn sqlite_exact_replays_carry_no_observation() {
    let fixture = Fixture::new().await;
    let (lease, version) = fixture.start(None).await;
    // The original commit announced its interval.
    let closed = fixture
        .committed(&lease, version, &metered_close("fast", "the final answer", None))
        .await;
    assert!(closed.observation.is_some());
    // Its exact replay confirms and publishes nothing new.
    let RunCommitOutcome::AlreadyCommitted {
        receipt: ReplayReceipt { version, .. },
    } = fixture
        .commit(&lease, version, &metered_close("fast", "the final answer", None))
        .await
        .unwrap()
    else {
        panic!("the same batch replays exactly")
    };
    assert_eq!(version, closed.version);
}

// @proves C-03 SV-10
#[tokio::test]
async fn sqlite_subagent_text_close_leaves_the_reader_the_batch() {
    let fixture = Fixture::new().await;
    let (lease, version) = fixture.start(None).await;
    let version = fixture.dispatch_child(&lease, version).await;
    // The main agent ends its Run right after the dispatching step.
    fixture.committed(&lease, version, &[batch::run_ended("run-end")]).await;

    // The delivery creates the child, whose Run then ends with a text-only
    // final batch of its own.
    let due = fixture
        .store
        .due_deliveries(fixture.store.delivery_scan_boundary().await.unwrap(), None, 2)
        .await
        .unwrap();
    let [pending] = due.as_slice() else { panic!("one real child delivery") };
    let claim = fixture.store.claim_delivery(&pending.delivery_id).await.unwrap().unwrap();
    let DeliveryEffect::Applied { agent_id: child, inbox: Some(_), .. } = fixture
        .store
        .apply_delivery(&claim, "delivery-node")
        .await
        .unwrap()
    else {
        panic!("the delivery creates the child and its initial input");
    };
    let child_lease = fixture
        .store
        .acquire_lease(&fixture.session, &child, "child-node")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = fixture
        .store
        .open_run(&fixture.session, &child, "child-run", &child_lease)
        .await
        .unwrap()
        .unwrap();
    let outcome = fixture
        .store
        .commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &fixture.session,
            agent_id: &child,
            run_id: "child-run",
            lease: &child_lease,
            expected: opened.snapshot.version,
            rows: &metered_close("child", "the child's answer", None),
        })
        .await
        .unwrap();
    let RunCommitOutcome::Committed { delta, .. } = outcome else {
        panic!("the child's final batch commits");
    };
    assert!(
        delta.observation.is_none(),
        "a subagent's documents reach its watcher through the reader"
    );
}

#[tokio::test]
async fn a_failed_unique_dispatch_rolls_back_the_step_and_the_child() {
    let fixture = Fixture::new().await;
    let (lease, version) = fixture.start_run("unique-rollback").await;
    rusqlite::Connection::open(&fixture.path).unwrap().execute_batch(
        "CREATE TRIGGER fail_unique_dispatch BEFORE INSERT ON journal
         WHEN NEW.type = 'tool.ended'
         BEGIN SELECT RAISE(ABORT, 'injected unique dispatch failure'); END;",
    ).unwrap();
    let action = ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "reader".into(),
        agent_name: None,
        title: Some("Read the fixture".into()),
        task: "Read the fixture".into(),
        config: json!({"skills": [{"name": "sample"}]}).as_object().unwrap().clone(),
        permission: ChildPermission::Inherit,
        background: Vec::new(),
        workspaces: None,
    });
    let rows = [
        row(RunRowKind::StepStarted, "step", json!({})),
        row(RunRowKind::ModelCall, "model", json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "content": "派一个", "tool_calls": [
                {"id": "call-1", "name": "DispatchSubagent", "arguments": {}}
            ]},
        })),
        row(RunRowKind::ToolDispatched, "dispatch", json!({
            "call_id": "call-1", "arguments": {}, "allow_basis": {},
        })),
        row(RunRowKind::ToolEnded, "ended", json!({
            "call_id": "call-1", "outcome": "completed",
            "message": {"role": "tool", "tool_call_id": "call-1", "content": "dispatched"},
        })),
        row(RunRowKind::StepEnded, "step-end", json!({"outcome": "completed"})),
    ];
    let error = fixture.store.commit_run_with_delivery(
        RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &fixture.session,
            agent_id: MAIN,
            run_id: "unique-rollback",
            lease: &lease,
            expected: version,
            rows: &rows,
        },
        ToolDelivery { dispatch_source_key: "dispatch", action: &action },
        RunWriteGuard::unrestricted(),
    ).await.unwrap_err();
    assert!(matches!(error, StoreError::Backend(_)), "{error:?}");
    let db = rusqlite::Connection::open(&fixture.path).unwrap();
    let count = |sql: &str| db.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap();
    assert_eq!(count("SELECT count(*) FROM journal WHERE type IN ('step.started','model.call','tool.dispatched','tool.ended','step.ended')"), 0);
    assert_eq!(count("SELECT count(*) FROM delivery_outbox"), 0);
    assert_eq!(count("SELECT count(*) FROM view_agent WHERE creation_state = 'dispatched'"), 0);
}

// @proves C-03 V-13 V-20
#[tokio::test]
async fn sqlite_tool_card_has_one_write_per_commit_and_keeps_the_original_coordinate() {
    let fixture = Fixture::new().await;
    let (lease, version) = fixture.start(None).await;
    let db = rusqlite::Connection::open(&fixture.path).unwrap();
    db.execute_batch(
        "CREATE TABLE card_writes (seq INTEGER, last_seq INTEGER);
         CREATE TRIGGER record_insert AFTER INSERT ON view_timeline WHEN NEW.entry_key = 'tool:call-1'
         BEGIN INSERT INTO card_writes VALUES (NEW.seq, NEW.last_seq); END;
         CREATE TRIGGER record_update AFTER UPDATE ON view_timeline WHEN NEW.entry_key = 'tool:call-1'
         BEGIN INSERT INTO card_writes VALUES (NEW.seq, NEW.last_seq); END;",
    ).unwrap();
    fixture.dispatch_child(&lease, version).await;
    let writes: Vec<(i64, i64)> = db.prepare("SELECT seq, last_seq FROM card_writes ORDER BY rowid").unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?))).unwrap().collect::<Result<_, _>>().unwrap();
    let facts: Vec<i64> = db.prepare(
        "SELECT seq FROM journal WHERE type IN ('model.call','tool.dispatched','tool.ended') ORDER BY seq",
    ).unwrap().query_map([], |row| row.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
    let [proposal, dispatch, result] = facts[..] else { panic!("the three facts must remain durable") };
    assert_eq!(writes, [(proposal, dispatch), (proposal, result)]);
}
