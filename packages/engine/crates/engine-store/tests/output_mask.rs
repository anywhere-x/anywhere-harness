//! CF-30 on SQLite. A step whose configuration declares model-output terms
//! commits cards already masked with that step's own list; the public read
//! faces serve the produced cards exactly as stored and never re-mask with the
//! agent's current configuration. A step that declares nothing stores its
//! original text, and the journal facts always keep the original text.

use std::num::NonZeroU16;

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ApprovalReviewer, ApprovedAction, BlockStart, BlockingStore,
        CreateSessionWithBackground, CreationBackground, LeaseStore, LeaseToken, MessageAdmission, NewSession,
        OpenedRunKind, PreparedUserMessage, ProductSource, RunCommit, RunCommitOutcome,
        RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunVersion,
        ScheduledAdmissionStore, SessionAdmission,
        observe::{
            ObserveAuthorization, ObserveStore, ObserveTarget, OutputMask, OutputMaskFactory,
            RevisionFloor, SessionHistoryRead, SessionObservationTarget, Timeline, TimelineSelection,
            docs::CommittedDocsStore,
        },
    },
};
use serde_json::{Map, Value, json};
use tempfile::TempDir;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "output-mask-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const MAIN: &str = "main";
const RUN: &str = "mask-run";

/// The step-mask factory the store uses at projection time: it reads the
/// effective configuration's declared `model_output_redaction` term list and
/// builds one whole-term replacer for that step. Steps whose configuration
/// declares no list project their original text.
fn declared_terms_factory() -> OutputMaskFactory {
    OutputMaskFactory::new(|config: &Map<String, Value>| {
        let terms = config.get("model_output_redaction")?.as_array()?;
        let terms: Vec<String> = terms
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        eprintln!("FACTORY terms={terms:?}");
        if terms.is_empty() {
            return None;
        }
        Some(OutputMask::new(move |text| {
            let mut out = text.to_owned();
            for term in &terms {
                out = out.replace(term, "[redacted]");
            }
            out
        }))
    })
}

fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: source_key.to_owned(), content: content.as_object().unwrap().clone() }
}

/// The base fixture configuration with one declared term.
fn config(term: &str) -> Map<String, Value> {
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
        "permission": {"preset": "readonly"},
        "model_output_redaction": [term],
    })
    .as_object()
    .unwrap()
    .clone()
}

struct Fixture {
    _dir: TempDir,
    /// The SQLite file the fixture's provider serves, for direct journal reads.
    db_path: std::path::PathBuf,
    store: SqliteProvider,
    session: String,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("output-mask.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES (?1, 'fixture', 'unused-test-public-key', '2026-01-01T00:00:00Z')",
                [PRODUCT.product_id],
            )
            .unwrap();
        let SessionAdmission::Created(session) = store
            .create_session_current(
                NewSession { product: PRODUCT, request_id: "create", main_agent_id: MAIN, metadata: None },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fixture must create a main agent");
        };
        Self { _dir: dir, db_path: path, store, session }
    }

    /// Attach the declared-terms mask factory the production wiring attaches.
    fn with_factory(mut self) -> Self {
        self.store = self.store.with_output_mask_factory(declared_terms_factory());
        self
    }

    fn target(&self) -> ObserveTarget<'_> {
        ObserveTarget { session_id: &self.session, agent_id: MAIN }
    }

    fn session_target(&self) -> SessionObservationTarget<'_> {
        SessionObservationTarget { session_id: &self.session, agent_id: None }
    }

    async fn start(&self) -> (LeaseToken, RunVersion) {
        self.start_with(&config("SEKRIT")).await
    }

    async fn start_with(&self, cfg: &Map<String, Value>) -> (LeaseToken, RunVersion) {
        self.start_with_seq(cfg, 1).await
    }

    async fn start_with_seq(&self, cfg: &Map<String, Value>, config_seq: i64) -> (LeaseToken, RunVersion) {
        let mut cfg = cfg.clone();
        cfg.insert("config_seq".into(), json!(config_seq));
        let (_, scheduled) = self
            .store
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id: "open",
                title: Some("a title"),
                body: "a question",
                config: &cfg,
                metadata: None,
            })
            .await
            .unwrap();
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
        let lease = self.store.acquire_lease(&self.session, MAIN, "worker").await.unwrap().unwrap().token;
        let opened = self.store.open_run(&self.session, MAIN, RUN, &lease).await.unwrap().unwrap();
        assert_eq!(opened.kind, OpenedRunKind::Started);
        (lease, opened.snapshot.version)
    }

    async fn commit(&self, lease: &LeaseToken, expected: RunVersion, rows: &[RunCommitRow]) -> RunVersion {
        let RunCommitOutcome::Committed { version, .. } = self
            .store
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
            .unwrap()
        else {
            panic!("expected a fresh commit");
        };
        version
    }
}

/// Every timeline entry payload of one `Timeline` as JSON.
fn timeline_payloads(timeline: Timeline) -> Vec<(String, Value)> {
    let json = timeline.into_json();
    let mut out = Vec::new();
    match &json["runs"] {
        Value::Array(runs) => {
            for group in runs {
                if let Some(run) = group["run"].as_object() {
                    out.push((run["kind"].as_str().unwrap().to_owned(), run["payload"].clone()));
                }
                for item in group["items"].as_array().unwrap() {
                    out.push((item["kind"].as_str().unwrap().to_owned(), item["payload"].clone()));
                }
            }
        }
        _ => {
            for item in json["items"].as_array().unwrap() {
                out.push((item["kind"].as_str().unwrap().to_owned(), item["payload"].clone()));
            }
        }
    }
    out
}

/// The batch as its public SSE frame: only changes after `safe_rev` are carried.
fn frame(batch: &anywhere_engine_store::store::observe::docs::DocsBatch, safe_rev: i64) -> Value {
    use anywhere_engine_store::store::observe::docs::DocsDelivery;
    match batch.delivery_after(batch.scope(), safe_rev, batch.coverage().to_rev).unwrap() {
        DocsDelivery::Send(frame) => frame.to_json(),
        _ => panic!("the batch delivers"),
    }
}

fn find<'a>(payloads: &'a [(String, Value)], kind: &str) -> &'a Value {
    &payloads.iter().find(|(k, _)| k == kind).unwrap_or_else(|| panic!("missing {kind}")).1
}

fn assert_model_cards_masked(payloads: &[(String, Value)]) {
    let content = find(payloads, "model.call.content");
    assert_eq!(content["content"], json!("reply [redacted]"));
    let reasoning = find(payloads, "model.call.reasoning");
    assert_eq!(reasoning["reasoning"], json!("think [redacted]"));
    let proposal = find(payloads, "model.call.tool_call");
    assert_eq!(proposal["arguments"], json!({"path": "/tmp/[redacted]", "nested": {"k": "[redacted]"}}));
    assert_eq!(proposal["name"], json!("Read"));
    assert_eq!(proposal["call_id"], json!("call-1"));
}

fn model_rows() -> Vec<RunCommitRow> {
    vec![
        row(RunRowKind::StepStarted, "step-started", json!({})),
        row(
            RunRowKind::ModelCall,
            "model",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {
                    "role": "assistant",
                    "content": "reply SEKRIT",
                    "reasoning": "think SEKRIT",
                    "tool_calls": [{
                        "id": "call-1", "name": "Read",
                        "arguments": {"path": "/tmp/SEKRIT", "nested": {"k": "SEKRIT"}},
                    }],
                },
            }),
        ),
    ]
}

// @proves CF-30
#[tokio::test]
async fn sqlite_cards_committed_masked_are_served_verbatim_on_every_public_read() {
    let f = Fixture::new().await.with_factory();
    let (lease, version) = f.start().await;
    let version = f.commit(&lease, version, &model_rows()).await;

    // The run detail read.
    let detail = f.store.timeline(PRODUCT, f.target(), TimelineSelection::Run { run_id: RUN }).await.unwrap();
    let payloads = timeline_payloads(detail);
    assert_model_cards_masked(&payloads);
    // The user input is not model output.
    assert_eq!(find(&payloads, "input.received")["messages"][0]["content"], json!("a question"));

    // The page read serves the same produced cards.
    let page = f.store.timeline(PRODUCT, f.target(), TimelineSelection::Page { runs: 5, before: None, expand_recent: 5 }).await.unwrap();
    assert_model_cards_masked(&timeline_payloads(page));

    // The session faces.
    let session_target = f.session_target();
    let SessionHistoryRead::Page { page, .. } = f.store
        .session_observation_history(PRODUCT, session_target, 5, 5, None)
        .await
        .unwrap()
    else {
        panic!("history page");
    };
    let items: Vec<(String, Value)> = page.items.into_iter()
        .map(|entry| (entry.kind.name().to_owned(), entry.into_json()["payload"].clone()))
        .collect();
    assert_model_cards_masked(&items);
    let run = f.store.session_observation_run(PRODUCT, session_target, RUN).await.unwrap();
    assert_model_cards_masked(&timeline_payloads(run));
    let session_page = f.store.session_timeline(PRODUCT, &f.session, 20, None).await.unwrap();
    let items: Vec<(String, Value)> = session_page.items.into_iter()
        .map(|entry| (entry.kind.name().to_owned(), entry.into_json()["payload"].clone()))
        .collect();
    assert_model_cards_masked(&items);

    // The SSE catch-up read.
    let auth = ObserveAuthorization::Request(PRODUCT);
    let changes = f.store.timeline_changes(auth, f.target(), Some(RevisionFloor::After(0))).await.unwrap();
    let docs = changes.into_docs_json();
    let payloads: Vec<(String, Value)> = docs["timeline"].as_array().unwrap().iter()
        .map(|entry| (entry["kind"].as_str().unwrap().to_owned(), entry["payload"].clone()))
        .collect();
    assert_model_cards_masked(&payloads);

    // The committed docs read: the public frame carries the produced cards.
    let to = i64::try_from(version.revision).unwrap();
    let batch = f.store.committed_docs(PRODUCT.product_id, f.target(), 0, to).await.unwrap();
    let wire = frame(&batch, 0);
    let payloads: Vec<(String, Value)> = wire["timeline"].as_array().unwrap().iter()
        .map(|entry| (entry["kind"].as_str().unwrap().to_owned(), entry["payload"].clone()))
        .collect();
    assert_model_cards_masked(&payloads);

    // The journal fact keeps the original model output; masking lives only on
    // the projected cards, never re-derived from a configuration at read time.
    let stored: String = rusqlite::Connection::open(&f.db_path).unwrap()
        .query_row(
            "SELECT content FROM journal WHERE session_id=?1 AND type='model.call'",
            [&f.session], |row| row.get(0),
        ).unwrap();
    assert!(stored.contains("SEKRIT"), "the fact keeps the original model output");
}

// @proves CF-30
#[tokio::test]
async fn sqlite_a_step_without_declared_terms_stores_and_serves_original_text() {
    // No factory attached: nothing was ever declared, so cards keep the
    // original text and the journal has no mirror to serve.
    let f = Fixture::new().await;
    let (lease, version) = f.start().await;
    f.commit(&lease, version, &model_rows()).await;

    let detail = f.store.timeline(PRODUCT, f.target(), TimelineSelection::Run { run_id: RUN }).await.unwrap();
    let payloads = timeline_payloads(detail);
    assert_eq!(find(&payloads, "model.call.content")["content"], json!("reply SEKRIT"));
    assert_eq!(find(&payloads, "model.call.reasoning")["reasoning"], json!("think SEKRIT"));
    assert_eq!(
        find(&payloads, "model.call.tool_call")["arguments"],
        json!({"path": "/tmp/SEKRIT", "nested": {"k": "SEKRIT"}})
    );
}

// @proves CF-30
#[tokio::test]
async fn sqlite_an_approval_card_committed_masked_keeps_its_envelope() {
    let f = Fixture::new().await.with_factory();
    let (lease, version) = f.start().await;
    let version = f
        .commit(
            &lease,
            version,
            &[
                row(RunRowKind::StepStarted, "step-started", json!({})),
                row(
                    RunRowKind::ModelCall,
                    "model",
                    json!({
                        "outcome": "completed", "attempts": 1, "retries": [],
                        "message": {"role": "assistant", "content": "I will read it.", "tool_calls": [
                            {"id": "call-read", "name": "Read", "arguments": {"path": "SEKRIT"}},
                        ]},
                    }),
                ),
            ],
        )
        .await;
    let approval = BlockStart::Approval {
        action: ApprovedAction {
            name: "Read".into(),
            title: "Read SEKRIT".into(),
            arguments: Map::from_iter([("path".into(), json!("SEKRIT"))]),
            resolved_paths: None,
            resolved_file: None,
            bash_execution: None,
            device_directories: None,
            mcp_execution: None,
        },
        reason: Map::new(),
        reviewer: ApprovalReviewer::User,
        deadline: f.store.block_clock().await.unwrap() + 120.0,
    }
    .row("b-read", "call-read")
    .unwrap();
    f.commit(&lease, version, &[approval]).await;

    let run = f.store.session_observation_run(PRODUCT, f.session_target(), RUN).await.unwrap();
    let payloads = timeline_payloads(run);
    let approval = find(&payloads, "approval.started");
    assert_eq!(approval["title"], json!("Read [redacted]"));
    assert_eq!(approval["arguments"], json!({"path": "[redacted]"}));
    // The public approval_request keeps the envelope only; the action's
    // name/title/arguments surface at the top level (masked above).
    assert!(approval["approval_request"].get("action").is_none());
    assert_eq!(approval["call_id"], json!("call-read"));
    assert_eq!(approval["approval_request"]["block_id"], json!("b-read"));
    // The proposal merged into the same card key: one item, now the approval
    // card, carrying the masked arguments (no separate proposal card remains).
    assert!(payloads.iter().all(|(kind, _)| kind != "model.call.tool_call"));
}

// @proves CF-30
#[tokio::test]
async fn sqlite_context_reads_serve_the_stored_original_with_existing_field_filters() {
    // The context debug read never re-masks with a configuration: a mirrored
    // step's context row stores the original message, and the read projects it
    // with the existing whitelist/field filtering only.
    let f = Fixture::new().await.with_factory();
    let (lease, version) = f.start().await;
    f.commit(&lease, version, &model_rows()).await;

    let context = f.store.context(PRODUCT, f.target()).await.unwrap();
    let json = context.into_json(&f.session, MAIN, true);
    let entries = json["entries"].as_array().unwrap();
    let assistant = entries.iter().find(|m| m["role"] == "assistant").unwrap();
    assert_eq!(assistant["content"], json!("reply SEKRIT"), "no read-time re-masking");
    assert_eq!(assistant["reasoning"], json!("think SEKRIT"));
    assert_eq!(assistant["tool_calls"][0]["arguments"], json!({"path": "/tmp/SEKRIT", "nested": {"k": "SEKRIT"}}));
    // The existing field filter: `title` is not whitelisted for context entries.
    assert!(assistant["tool_calls"][0].get("title").is_none());
    let user = entries.iter().find(|m| m["role"] == "user").unwrap();
    assert_eq!(user["content"], json!("a question"));

    // The wire read is the same original message.
    let wired = f.store.context_with_wire(PRODUCT, f.target()).await.unwrap();
    let wire: Vec<_> = wired.wire_entries().collect();
    let assistant = wire.iter().map(|(_, m)| m).find(|m| m["role"] == "assistant").unwrap();
    assert_eq!(assistant["content"], json!("reply SEKRIT"));
}

// @proves CF-30
#[tokio::test]
async fn sqlite_each_step_keeps_the_terms_of_its_own_step_across_a_config_change() {
    let f = Fixture::new().await.with_factory();
    // The Run opens under a list that names OLDFRUIT: the step below is
    // declared under it, so its reply must be masked with that very list.
    let (lease, version) = f.start_with(&config("OLDFRUIT")).await;
    // Step 1, declared under a list that names OLDFRUIT.
    f.commit(&lease, version, &[
        row(RunRowKind::StepStarted, "step-1", json!({})),
        row(
            RunRowKind::ModelCall,
            "model-1",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "answer with OLDFRUIT inside", "tool_calls": []},
            }),
        ),
        row(RunRowKind::StepEnded, "step-1-end", json!({"outcome": "completed"})),
    ])
    .await;
    // The boundary replaces the list: OLDFRUIT is removed, NEWFRUIT is added.
    let mut changed = serde_json::Map::new();
    changed.insert("model_output_redaction".into(), json!(["NEWFRUIT"]));
    let (_, scheduled) = f.store.submit_pending_config_patch(PreparedUserMessage {
        product: PRODUCT, session_id: &f.session, agent_id: "", request_id: "change-list",
        title: None, body: "go on", config: &config("OLDFRUIT"), metadata: None,
    }, &changed).await.unwrap();
    assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
    f.store.intake_step(&f.session, MAIN, RUN, &lease).await.unwrap();
    {
        let conn = rusqlite::Connection::open(&f.db_path).unwrap();
        let (seq, terms): (i64, Option<String>) = conn.query_row(
            "SELECT config_seq, config FROM view_agent WHERE session_id=?1 AND agent_id='main'",
            [&f.session], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert!(terms.as_deref().is_some_and(|text| text.contains("NEWFRUIT")),
            "the boundary replaced the list before step 2 (seq={seq})");
    }
    // Step 2, declared under the new list.
    f.commit(
        &lease,
        f.store.open_run(&f.session, MAIN, RUN, &lease).await.unwrap().unwrap().snapshot.version,
        &[
            row(RunRowKind::StepStarted, "step-2", json!({})),
            row(
                RunRowKind::ModelCall,
                "model-2",
                json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "answer with NEWFRUIT inside", "tool_calls": []},
                }),
            ),
            row(RunRowKind::StepEnded, "step-2-end", json!({"outcome": "completed"})),
        ],
    )
    .await;
    // A third boundary clears the list entirely: a later step declares nothing.
    let removed = json!({ "remove": ["/model_output_redaction"] }).as_object().unwrap().clone();
    f.store.submit_pending_config_patch(PreparedUserMessage {
        product: PRODUCT, session_id: &f.session, agent_id: "", request_id: "clear-list",
        title: None, body: "go on", config: &config("NEWFRUIT"), metadata: None,
    }, &removed).await.unwrap();
    f.store.intake_step(&f.session, MAIN, RUN, &lease).await.unwrap();
    {
        let conn = rusqlite::Connection::open(&f.db_path).unwrap();
        let terms: Option<String> = conn.query_row(
            "SELECT config FROM view_agent WHERE session_id=?1 AND agent_id='main'",
            [&f.session], |r| r.get(0)).unwrap();
        assert!(terms.as_deref().is_none_or(|text| !text.contains("NEWFRUIT")),
            "the boundary cleared the list before step 3");
    }
    f.commit(
        &lease,
        f.store.open_run(&f.session, MAIN, RUN, &lease).await.unwrap().unwrap().snapshot.version,
        &[
            row(RunRowKind::StepStarted, "step-3", json!({})),
            row(
                RunRowKind::ModelCall,
                "model-3",
                json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "plain OLDFRUIT and NEWFRUIT", "tool_calls": []},
                }),
            ),
            row(RunRowKind::StepEnded, "step-3-end", json!({"outcome": "completed"})),
        ],
    )
    .await;

    // The read serves each card exactly as its own step produced it: step 1
    // keeps OLDFRUIT masked (removing the term cannot re-expose it), step 2
    // keeps NEWFRUIT masked (it never knew OLDFRUIT), step 3 shows both terms.
    let timeline = f.store.timeline(PRODUCT, f.target(), TimelineSelection::Run { run_id: RUN }).await.unwrap();
    let contents: Vec<String> = timeline_payloads(timeline).iter()
        .filter(|(kind, _)| kind == "model.call.content")
        .map(|(_, card)| card["content"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(contents.len(), 3, "all three steps produced a reply card");
    assert_eq!(contents[0], "answer with [redacted] inside", "step 1 keeps its own list");
    assert_eq!(contents[1], "answer with [redacted] inside", "step 2 keeps its own list");
    assert_eq!(contents[2], "plain OLDFRUIT and NEWFRUIT", "a step declaring nothing shows its text");

    // The journal keeps all three originals.
    let stored: Vec<String> = rusqlite::Connection::open(&f.db_path).unwrap()
        .prepare("SELECT content FROM journal WHERE session_id=?1 AND type='model.call' ORDER BY seq").unwrap()
        .query_map([&f.session], |r| r.get::<_, String>(0)).unwrap()
        .map(|r| r.unwrap()).collect();
    assert_eq!(stored.len(), 3);
    assert!(stored[0].contains("OLDFRUIT") && stored[1].contains("NEWFRUIT") && stored[2].contains("OLDFRUIT"));
}

/// The tool card of `run` as the public face serves it, by `call_id`.
async fn tool_card(f: &Fixture, run: &str, session: Option<&str>) -> Value {
    let session_id = session.unwrap_or(&f.session);
    let target = ObserveTarget { session_id, agent_id: MAIN };
    let timeline = f.store.timeline(PRODUCT, target, TimelineSelection::Run { run_id: run }).await.unwrap();
    timeline_payloads(timeline).into_iter()
        .find(|(kind, _)| kind == "tool.ended" || kind == "model.call.tool_call")
        .map(|(_, card)| card)
        .expect("the tool card is served")
}

// Tool arguments are a JSON object in the fact, so a declared term can sit in a
// number token. CF-30 matches "structured JSON by decoded token", the same as
// CF-29: a number argument equal to a declared term is replaced like a string,
// at the step's own projection.
// @scenario model-output-redaction@beefd1e07543e210
// @proves CF-30
#[tokio::test]
async fn sqlite_a_number_argument_equal_to_a_declared_term_is_replaced_like_a_string() {
    let f = Fixture::new().await.with_factory();
    let (lease, version) = f.start_with(&config("8645019")).await;
    f.commit(
        &lease,
        version,
        &[
            row(RunRowKind::StepStarted, "step-started", json!({})),
            row(
                RunRowKind::ModelCall,
                "model",
                json!({
                    "outcome": "completed", "attempts": 1, "retries": [],
                    "message": {"role": "assistant", "content": "Calling.", "tool_calls": [
                        {"id": "call-num", "name": "Bash", "arguments": {
                            "code": 8645019, "keep": 7, "note": "ok",
                        }},
                    ]},
                }),
            ),
        ],
    )
    .await;

    let run = f.store.timeline(PRODUCT, f.target(), TimelineSelection::Run { run_id: RUN }).await.unwrap();
    let payloads = timeline_payloads(run);
    let proposal = find(&payloads, "model.call.tool_call");
    // Compare structurally: the whole log pipeline redacts digit runs in messages.
    assert_eq!(proposal["arguments"]["code"], json!("[redacted]"), "the number argument must be replaced");
    assert_eq!(proposal["arguments"]["keep"], json!(7), "an undeclared number keeps its type");
    assert_eq!(proposal["arguments"]["note"], json!("ok"));
    // The persisted fact keeps the original number token.
    let stored: String = rusqlite::Connection::open(&f.db_path).unwrap()
        .query_row(
            "SELECT content FROM journal WHERE session_id=?1 AND type='model.call'",
            [&f.session], |row| row.get(0),
        ).unwrap();
    assert!(stored.contains("8645019"), "the fact keeps the original number token");
}

/// A public card is published whole: the step's mask runs on the
/// model-output fields and the masked text is stored at its full length — no
/// clip, no ellipsis (V-13), and a declared term is replaced whole, never
/// stored in half. The same projection rebuilds the card on archive restore
/// and on fork, so the rebuilt card is byte-for-byte the committed one.
// @proves CF-30 V-13
// @scenario timeline-card-keeps-long-text@9e026d36225a1bf5
#[tokio::test]
async fn sqlite_a_masked_card_is_published_whole_and_rebuilds_identically_on_restore_and_fork() {
    use anywhere_engine_store::store::{ArchiveSession, ArchiveStore, ArchiveTarget, ForkOutcome, RewindForkStore, SessionFork};

    // A title far past the former 4096-byte preview clip, with the declared
    // term well past that line: under the old clip everything from the term on
    // was cut away; now the whole title, mask included, reaches the card.
    const HEAD: usize = 6000;
    let f = Fixture::new().await.with_factory();
    let (lease, version) = f.start_with(&config("SEKRITTERM")).await;
    let mut title = "x".repeat(HEAD);
    let tail = "SEKRITTERM and the rest of a very long title that used to be clipped away";
    title.push_str(tail);
    let version = f
        .commit(
            &lease,
            version,
            &[
                row(RunRowKind::StepStarted, "step-started", json!({})),
                row(
                    RunRowKind::ModelCall,
                    "model",
                    json!({
                        "outcome": "completed", "attempts": 1, "retries": [],
                        "message": {"role": "assistant", "content": "done", "tool_calls": [
                            {"id": "call-long", "name": "Read", "title": title, "arguments": {}},
                        ]},
                    }),
                ),
                row(RunRowKind::ToolDispatched, "dispatch", json!({
                    "call_id": "call-long", "arguments": {}, "allow_basis": {},
                })),
                row(RunRowKind::ToolEnded, "ended", json!({
                    "call_id": "call-long", "outcome": "completed",
                    "message": {"role": "tool", "tool_call_id": "call-long", "content": "ok"},
                })),
                row(RunRowKind::StepEnded, "step-ended", json!({"outcome": "completed"})),
                row(RunRowKind::RunEnded, "run-ended", json!({
                    "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
                })),
            ],
        )
        .await;

    let committed = tool_card(&f, RUN, None).await;
    let committed_title = committed["title"].as_str().expect("the title is a string").to_owned();
    // The whole title is published — past the former clip line, with no ellipsis — and the
    // term is replaced whole by the mark: no fragment of it is ever stored in half.
    let masked_tail = tail.replacen("SEKRITTERM", "[redacted]", 1);
    assert_eq!(committed_title, format!("{}{masked_tail}", "x".repeat(HEAD)));
    assert!(!committed_title.contains("SEKR"), "the card shows a fragment of the term");
    assert!(!committed_title.ends_with('…'), "the card is not clipped");

    // Archive and restore: the card is rebuilt from the journal fact by the
    // same step projection, byte-for-byte the committed one.
    let source = f.session.clone();
    let target = ArchiveTarget { product: PRODUCT, session_id: &source };
    f.store
        .archive_current(
            ArchiveSession { target, retention_seconds: 120.0, close_active: true, holder: "archive-node" },
            "archive-1",
        )
        .await
        .unwrap();
    f.store.restore_current(target, "restore-1").await.unwrap();
    assert_eq!(tool_card(&f, RUN, None).await, committed, "restore must rebuild the committed card byte-for-byte");

    // Fork from the closed Run's checkpoint: a new session, the same card.
    let checkpoint = format!("cp-{}", version.journal_seq);
    let ForkOutcome::Forked { session_id: forked, .. } = f
        .store
        .fork_session(SessionFork {
            product: PRODUCT,
            source_session_id: &source,
            request_id: "fork-1",
            checkpoint_id: &checkpoint,
        })
        .await
        .unwrap() else {
        panic!("the checkpoint forks into a new session");
    };
    assert_eq!(tool_card(&f, RUN, Some(&forked)).await, committed, "fork must rebuild the committed card byte-for-byte");
}

/// A `pre_tool` rewrite restates the call's arguments with text the hook
/// wrote. It is projected with the same step's mask, so the one card the call
/// is served as carries the masked arguments after the merge — and the journal
/// keeps the hook's original text.
// @proves CF-30
#[tokio::test]
async fn sqlite_a_pre_tool_rewrite_merges_into_one_card_masked_with_the_steps_terms() {
    let f = Fixture::new().await.with_factory();
    let (lease, version) = f.start().await;
    let version = f.commit(&lease, version, &[
        row(RunRowKind::StepStarted, "step-1", json!({})),
        row(
            RunRowKind::ModelCall,
            "model-1",
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "calling",
                    "tool_calls": [{"id": "call-rw", "name": "Read", "arguments": {"path": "/tmp/plain"}}]},
            }),
        ),
    ]).await;
    f.commit(&lease, version, &[
        row(RunRowKind::HookApplied, "rewrite", json!({
            "hook_event": "pre_tool", "action": "rewrite", "hook_id": "h", "event_id": "e1",
            "call_id": "call-rw", "arguments": {"path": "/tmp/SEKRIT"},
        })),
    ]).await;

    let timeline = f.store.timeline(PRODUCT, f.target(), TimelineSelection::Run { run_id: RUN }).await.unwrap();
    let cards: Vec<(String, Value)> = timeline_payloads(timeline).into_iter()
        .filter(|(kind, _)| kind == "model.call.tool_call" || kind == "tool.ended")
        .collect();
    assert_eq!(cards.len(), 1, "the rewritten call is served as one card");
    assert_eq!(cards[0].1["arguments"], json!({"path": "/tmp/[redacted]"}),
        "the rewrite is masked with the step's terms at projection");

    // The journal keeps the hook's original arguments.
    let stored: String = rusqlite::Connection::open(&f.db_path).unwrap()
        .query_row(
            "SELECT content FROM journal WHERE session_id=?1 AND type='hook.applied'",
            [&f.session], |row| row.get(0),
        ).unwrap();
    assert!(stored.contains("/tmp/SEKRIT"), "the fact keeps the hook's original text");
}
