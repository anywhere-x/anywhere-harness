// @proves SK-09 V-13 V-20 SV-01 SV-02
use std::num::NonZeroU16;

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CompactionArchive, CompactionOperation, CompactionResult, CompactionScope, CompactionStore,
        CompactionTrigger, ContextCoordinate, CreateSessionWithBackground, CreationBackground, LeaseStore,
        NewSession, PendingCompactionConfig, PreparedUserMessage, ProductSource, RunCommit, RunCommitOutcome,
        RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunWriteGuard, ScheduledAdmissionStore,
        SessionAdmission, StoreError,
        observe::{
            DebugJournalStore, JournalWindow, ObservationSource, ObserveAuthorization, ObserveError, ObserveStore,
            ObserveTarget, RevisionFloor, TimelineCoordinate, TimelineSelection,
        },
    },
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

#[path = "support/committed_docs.rs"]
mod committed_docs;
#[path = "support/context_usage.rs"]
mod context_usage;
#[path = "support/observation_watermark.rs"]
mod observation_watermark;
#[path = "support/tool_sources.rs"]
mod tool_sources;

/// The complete next-generation declaration every input in this file carries:
/// the policy names the one catalogue entry `model-id`, so the public agent
/// face still reports `model.id == "model-id"` and the credential stays sealed.
/// `fixture-confidential` is the private marker the redaction assertions look for.
fn declaration() -> Value {
    json!({
        "models": [{
            "id": "model-id", "name": "fixture-model", "provider": "openai-chat",
            "base_url": "http://example.invalid",
            "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": "fixture-confidential"}},
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "model-id"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
}

// @scenario toolsource-prepare-resume@498cac44752af72c
// @proves V-19 SV-09 TS-03 TS-05 TS-06
#[tokio::test]
async fn sqlite_tool_source_projection_agrees_across_providers() {
    let fixture = Fixture::new().await;
    let peer = SqliteProvider::open(&fixture._dir.path().join("observe.db"), NonZeroU16::new(2).unwrap())
        .await.unwrap();
    let (session, resolved_seq, config_seq, reference_seq, definition_seq) =
        tool_sources::assert_tool_source_projection(&fixture.store, &peer, OWNER).await;
    let read_content = |seq| fixture.db.query_row(
        "SELECT content FROM journal WHERE product_id = ?1 AND session_id = ?2 AND seq = ?3",
        params![OWNER.product_id, &session, i64::try_from(seq).unwrap()],
        |row| row.get::<_, String>(0),
    ).unwrap();
    tool_sources::assert_stored_catalogue(&read_content(resolved_seq), config_seq);
    tool_sources::assert_stored_definition_reference(&read_content(reference_seq), definition_seq);
}

const OWNER: ProductSource<'static> = ProductSource {
    product_id: "observer-owner",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const OTHER: ProductSource<'static> = ProductSource {
    product_id: "observer-other",
    ..OWNER
};

struct Fixture {
    _dir: TempDir,
    db: Connection,
    store: SqliteProvider,
    session: String,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("observe.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
            .await
            .unwrap();
        let db = Connection::open(path).unwrap();
        for product in [OWNER, OTHER] {
            db.execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES (?1, 'fixture', 'unused-test-public-key', '2026-01-01T00:00:00Z')",
                [product.product_id],
            )
            .unwrap();
        }
        let metadata = json!({"page": "fixture"});
        let SessionAdmission::Created(session) = store
            .create_session_current(
                NewSession {
                    product: OWNER,
                    request_id: "observation",
                    main_agent_id: "m",
                    metadata: metadata.as_object(),
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fresh fixture")
        };
        Self {
            _dir: dir,
            db,
            store,
            session,
        }
    }

    fn target(&self) -> ObserveTarget<'_> {
        ObserveTarget {
            session_id: &self.session,
            agent_id: "m",
        }
    }

    async fn begin(
        &self,
        run: &str,
        message: &str,
    ) -> (
        anywhere_engine_store::store::LeaseToken,
        anywhere_engine_store::store::RunVersion,
    ) {
        let config = declaration();
        let metadata = json!({"label": "fixture", "request_id": "custom-meta-not-a-trigger"});
        let (_, scheduled) = self.store
            .submit_pending_message(PreparedUserMessage {
                product: OWNER,
                session_id: &self.session,
                agent_id: "",
                request_id: message,
                body: "汉".repeat(4000).as_str(),
                title: Some("fixture title"),
                config: config.as_object().unwrap(),
                metadata: metadata.as_object(),
            })
            .await
            .unwrap();
        assert!(
            matches!(scheduled.admission, anywhere_engine_store::store::MessageAdmission::Delivered(_)),
            "each run's input is a new delivery, got {:?}",
            scheduled.admission
        );
        let lease = self
            .store
            .acquire_lease(&self.session, "m", "fixture-worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = self
            .store
            .open_run(&self.session, "m", run, &lease)
            .await
            .unwrap()
            .unwrap();
        (lease, opened.snapshot.version)
    }

    async fn complete(&self, run: &str, message: &str, tool: bool) {
        let (lease, _) = self.begin(run, message).await;
        self.finish(run, &lease, tool).await;
    }

    async fn finish(&self, run: &str, lease: &anywhere_engine_store::store::LeaseToken, tool: bool) {
        self.finish_with_text(run, lease, tool, "visible answer", "thinking preview", "result").await;
    }

    async fn finish_with_text(
        &self, run: &str, lease: &anywhere_engine_store::store::LeaseToken, tool: bool,
        content: &str, reasoning: &str, result: &str,
    ) {
        let calls = if tool {
            json!([{"id":"tool-id","name":"fixture","arguments":{"known":true}}])
        } else {
            json!([])
        };
        let mut batch = vec![
            fact(run, "step", RunRowKind::StepStarted, json!({})),
            fact(
                run,
                "model",
                RunRowKind::ModelCall,
                json!({
                    "outcome":"completed", "attempts":1, "retries":[],
                    "message":{"role":"assistant", "content":content, "reasoning":reasoning,
                        "tool_calls":calls, "continuation":{"encrypted_content":"fixture-confidential"},
                        "unknown":"fixture-confidential"},
                }),
            ),
        ];
        if tool {
            batch.push(fact(run, "tool-dispatch", RunRowKind::ToolDispatched, json!({
                "call_id":"tool-id", "arguments":{"known":true,"authorization":"fixture-confidential"},
                "allow_basis":{"kind":"fixture"}, "resolved_file":{"private":"fixture-confidential"},
            })));
            batch.push(fact(run, "tool-result", RunRowKind::ToolEnded, json!({
                "call_id":"tool-id", "outcome":"completed",
                "message":{"role":"tool","tool_call_id":"tool-id","tool_name":"fixture","content":result,"duration_ms":0},
                "file_change":{"path":"example.txt","device_id":"local-test","change":"modified",
                               "added":1,"removed":0,"patch":"+test","patch_truncated":false},
            })));
        }
        batch.extend([
            fact(run, "step-end", RunRowKind::StepEnded, json!({"outcome":"completed"})),
            fact(run, "run-end", RunRowKind::RunEnded, json!({
                "outcome":"completed","stop_reason":{"kind":"model_completed","text":"Completed"},
            })),
        ]);
        for rows in [batch[..2].as_ref(), batch[2..].as_ref()] {
            let current = self
                .store
                .open_run(&self.session, "m", run, lease)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                self.store
                    .commit_run(RunCommit {
                        product_id: OWNER.product_id,
                        session_id: &self.session,
                        agent_id: "m",
                        run_id: run,
                        lease,
                        expected: current.snapshot.version,
                        rows,
                    })
                    .await
                    .unwrap(),
                RunCommitOutcome::Committed { .. }
            ));
        }
    }
}

// @scenario timeline-long-model-text@d618e77b55f81a8e
#[tokio::test]
async fn timeline_preserves_long_model_text_and_tool_text_alike() {
    let f = Fixture::new().await;
    let (lease, before) = f.begin("long-text", "long-text").await;
    let content = "汉🙂\n".repeat(900);
    let reasoning = "思🤔\n".repeat(901);
    let result = "工🔧\n".repeat(902);
    f.finish_with_text("long-text", &lease, true, &content, &reasoning, &result).await;
    let page = f.store.timeline(OWNER, f.target(), TimelineSelection::Run { run_id: "long-text" })
        .await.unwrap().into_json();
    let card = |kind: &str| page["items"].as_array().unwrap().iter()
        .find(|card| card["kind"] == kind).unwrap();
    assert_eq!(card("model.call.content")["payload"]["content"].as_str().unwrap().as_bytes(), content.as_bytes());
    assert_eq!(card("model.call.reasoning")["payload"]["reasoning"].as_str().unwrap().as_bytes(), reasoning.as_bytes());
    // V-13: the projection clips nothing; the tool body reaches the card exactly as committed.
    let tool = card("tool.ended")["payload"]["message"]["content"].as_str().unwrap();
    assert_eq!(tool.as_bytes(), result.as_bytes());
    assert!(!tool.ends_with('…'));

    // The docs wire decoder reapplies the field projection as a validation
    // check. A second projection must preserve the complete model text.
    let docs = committed_docs::assert_public_projection(
        &f.store, ObserveAuthorization::Request(OWNER), f.target(), OWNER.product_id,
        before.revision as i64, before.revision as i64 + 1, "fixture-confidential",
    ).await;
    for kind in ["model.call.content", "model.call.reasoning", "tool.ended"] {
        let streamed = docs["timeline"].as_array().unwrap().iter()
            .find(|item| item["kind"] == kind).unwrap();
        assert_eq!(streamed["payload"], card(kind)["payload"]);
    }
}

// @scenario timeline-long-compaction-text@20c45b590e2a39cd
// @proves V-13 SV-02 SV-03
#[tokio::test]
async fn compaction_card_keeps_a_long_summary_in_full_with_no_bound() {
    let f = Fixture::new().await;
    // Two background messages so the cut can fold the first and retain the second (CP-03).
    let background = CreationBackground::new(vec![
        json!({"role": "user", "content": "fold this prefix"}),
        json!({"role": "user", "content": "retain this tail"}),
    ]).unwrap();
    let SessionAdmission::Created(session) = f.store.create_session_current(
        NewSession { product: OWNER, request_id: "compact-long", main_agent_id: "m", metadata: None },
        background,
    ).await.unwrap() else { panic!("fresh compaction fixture") };
    let target = ObserveTarget { session_id: &session, agent_id: "m" };
    let auth = ObserveAuthorization::Request(OWNER);
    let before = f.store.observation_watermark(auth, target).await.unwrap();
    // open_run reads a pending input into the run; seed one like the other compaction fixtures.
    let config = declaration();
    f.store.submit_pending_message(PreparedUserMessage {
        product: OWNER, session_id: &session, agent_id: "", request_id: "compact-seed",
        body: "seed", title: None, config: config.as_object().unwrap(), metadata: None,
    }).await.unwrap();
    let lease = f.store.acquire_lease(&session, "m", "compact-worker").await.unwrap().unwrap().token;
    let opened = f.store.open_run(&session, "m", "compact-run", &lease).await.unwrap().unwrap();
    let scope = CompactionScope {
        product_id: OWNER.product_id, session_id: &session, agent_id: "m", run_id: "compact-run",
        lease: &lease, expected: opened.snapshot.version, step: 0,
    };
    let operation = CompactionOperation {
        operation_id: "compact-run:0:1".into(), trigger: CompactionTrigger::Predictive,
        intent_through: None, hook_notes: Vec::new(), hook_applied: Vec::new(),
    };
    f.store.begin_compaction(scope, &operation, RunWriteGuard::unrestricted()).await.unwrap();
    // A handoff summary past the former 4 KiB tool preview and past the former 40 KiB
    // compaction allowance alike: the card projection clips nothing.
    // "汉" is three UTF-8 bytes: 20000 repeats = 60000 bytes.
    let summary = "汉".repeat(20_000);
    let result = CompactionResult::Completed {
        name: "Fixture compaction".into(),
        description: None,
        cut: ContextCoordinate { seq: 1, idx: 1 },
        summary: summary.clone(),
        message: json!({"role": "system-reminder", "kind": "context_compacted", "title": "Context Compacted",
            "content": "Retained history follows. /fixture/.anywhere/compaction/committed.md",
            "timestamp": 0, "metadata": {}}),
        archive: CompactionArchive { device_id: "fixture-device".into(),
            path: "/fixture/.anywhere/compaction/committed.md".into() },
        model: None, usage: None,
    };
    let receipt = f.store.commit_compaction(scope, &operation, &result, RunWriteGuard::unrestricted()).await.unwrap();
    let after = receipt.version.revision as i64;

    let card = |page: &Value| page["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "context.compaction").unwrap().clone();
    // History detail (SV-02): the summary survives byte-for-byte, no ellipsis, no bound.
    let detail = f.store.timeline(OWNER, target, TimelineSelection::Run { run_id: "compact-run" })
        .await.unwrap().into_json();
    let detail_card = card(&detail);
    let kept = detail_card["payload"]["summary"].as_str().unwrap();
    assert_eq!(kept.as_bytes(), summary.as_bytes(), "the long summary is published whole, not clipped at 4096 or 40960");
    assert!(!kept.ends_with('…'));
    assert_eq!(kept.len(), summary.len());
    // The committed docs wire (SV-03) reapplies the projection and must agree byte-for-byte.
    let docs = committed_docs::assert_public_projection(
        &f.store, auth, target, OWNER.product_id, before, after, "fixture-confidential",
    ).await;
    let streamed = docs["timeline"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "context.compaction").unwrap();
    assert_eq!(streamed["payload"], detail_card["payload"]);
    // The catch-up read (SV-03) projects the same card from the committed view.
    let changes = f.store.timeline_changes(auth, target, Some(RevisionFloor::After(before)))
        .await.unwrap().into_docs_json();
    let catchup = changes["timeline"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "context.compaction").unwrap();
    assert_eq!(catchup["payload"], detail_card["payload"]);
}

#[tokio::test]
async fn collapsed_run_excludes_later_input_reusing_trigger_request_id() {
    let f = Fixture::new().await;
    let (lease, _) = f.begin("reuse", "same-request").await;
    let config = declaration();
    let (_, scheduled) = f.store.submit_pending_message(PreparedUserMessage {
        product: OWNER, session_id: &f.session, agent_id: "", request_id: "same-request",
        body: "later interruption", title: None, config: config.as_object().unwrap(), metadata: None,
    }).await.unwrap();
    assert!(matches!(scheduled.admission, anywhere_engine_store::store::MessageAdmission::Delivered(_)));
    let target = f.target();
    let queued = f.store.timeline_changes(ObserveAuthorization::Request(OWNER), target, None)
        .await.unwrap().into_docs_json();
    let arrival = &queued["inbox"]["items"][0]["arrival"];
    assert!(arrival.is_u64());
    f.store.intake_step(&f.session, "m", "reuse", &lease).await.unwrap();
    f.finish("reuse", &lease, false).await;
    let expanded = f.store.timeline(OWNER, f.target(), TimelineSelection::Run { run_id: "reuse" })
        .await.unwrap().into_json();
    let inputs: Vec<_> = expanded["items"].as_array().unwrap().iter()
        .filter(|card| card["kind"] == "input.received").collect();
    assert_eq!(inputs.len(), 2);
    assert_eq!(inputs[1]["payload"]["messages"][0]["content"], "later interruption");
    assert_eq!(&inputs[1]["payload"]["inbox_arrival"], arrival);
    assert_ne!(inputs[0]["payload"]["inbox_arrival"], *arrival);
    // M-11: the step-boundary read of an already-started Run declares its
    // timing on the card and the message list; the run-opening input has none.
    assert_eq!(inputs[1]["payload"]["mid_run"], json!(true));
    assert_eq!(inputs[1]["payload"]["messages"][0]["mid_run"], json!(true));
    assert!(inputs[0]["payload"].get("mid_run").is_none());
    assert!(inputs[0]["payload"]["messages"][0].get("mid_run").is_none());
    let mut facts = f.db.prepare(
        "SELECT content FROM journal WHERE session_id=?1 AND agent_id='m' AND run_id='reuse' AND type='input.received' ORDER BY seq",
    ).unwrap();
    let persisted: Vec<Value> = facts.query_map([&f.session], |row| row.get::<_, String>(0)).unwrap()
        .map(|row| serde_json::from_str(&row.unwrap()).unwrap()).collect();
    assert_eq!(persisted.len(), 2);
    assert!(persisted[0].get("mid_run").is_none());
    assert!(persisted[0]["messages"][0].get("mid_run").is_none());
    assert_eq!(persisted[1]["mid_run"], json!(true));
    assert_eq!(persisted[1]["messages"][0]["mid_run"], json!(true));
    let page = f.store.timeline(OWNER, f.target(), page(None)).await.unwrap().into_json();
    assert_eq!(as_kinds(&page["runs"][0]["items"]), ["input.received", "model.call.content"]);
    assert_eq!(page["runs"][0]["items"][0]["entry_key"], inputs[0]["entry_key"]);
    assert_eq!(page["runs"][0]["run"]["payload"]["trigger_entry_key"], inputs[0]["entry_key"]);
    assert_eq!(expanded["run"]["payload"]["trigger_entry_key"], inputs[0]["entry_key"]);
    let docs = f.store.timeline_changes(ObserveAuthorization::Request(OWNER), f.target(), Some(RevisionFloor::After(0)))
        .await.unwrap().into_docs_json();
    let streamed_run = docs["timeline"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "run").unwrap();
    let streamed_input = docs["timeline"].as_array().unwrap().iter()
        .find(|item| item["entry_key"] == inputs[1]["entry_key"]).unwrap();
    assert_eq!(streamed_input["payload"], inputs[1]["payload"]);
    assert_eq!(streamed_run["payload"]["trigger_entry_key"], inputs[0]["entry_key"]);
    assert!(streamed_run["payload"].get("trigger_input_seq").is_none());
}

const HOOK_FAILURE: &str = "Failure reason: before_model hook refused the input";

fn failed_terminal(run: &str) -> RunCommitRow {
    fact(run, "hook-failed", RunRowKind::RunEnded, json!({
        "outcome": "failed", "stop_reason": {"kind": "failed", "text": HOOK_FAILURE},
        "message": {"role": "system_reminder", "kind": "run_failed", "content": HOOK_FAILURE},
    }))
}

#[tokio::test]
async fn sqlite_terminal_only_failure_closes_open_step_and_replays_exactly() {
    let f = Fixture::new().await;
    let (lease, expected) = f.begin("open-failure", "initial").await;
    let opened = [
        fact("open-failure", "step", RunRowKind::StepStarted, json!({})),
        fact("open-failure", "model", RunRowKind::ModelCall, json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "content": "partial", "tool_calls": [
                {"id": "tool-id", "name": "fixture", "arguments": {}}
            ]},
        })),
    ];
    let request = |expected, rows| RunCommit {
        product_id: OWNER.product_id, session_id: &f.session, agent_id: "m", run_id: "open-failure",
        lease: &lease, expected, rows,
    };
    let RunCommitOutcome::Committed { version, .. } = f.store.commit_run(request(expected, &opened)).await.unwrap()
        else { panic!("expected open step") };
    let terminal = [failed_terminal("open-failure")];
    assert!(matches!(f.store.commit_run(request(version, &terminal)).await, Err(StoreError::RequestConflict)));
    let completed = [
        fact("open-failure", "tool-dispatch", RunRowKind::ToolDispatched, json!({
            "call_id":"tool-id", "arguments":{}, "allow_basis":{"kind":"fixture"},
        })),
        fact("open-failure", "tool-result", RunRowKind::ToolEnded, json!({
            "call_id":"tool-id", "outcome":"completed",
            "message":{"role":"tool","tool_call_id":"tool-id","tool_name":"fixture","content":"result"},
        })),
    ];
    let RunCommitOutcome::Committed { version, .. } = f.store.commit_run(request(version, &completed)).await.unwrap()
        else { panic!("expected resolved tool") };
    let finish = request(version, &terminal);
    let RunCommitOutcome::Committed { version: ended, .. } = f.store.commit_run(finish).await.unwrap()
        else { panic!("expected terminal commit") };
    assert_eq!(ended.journal_seq, version.journal_seq + 2);
    assert!(f.store.confirm_terminal_commit(finish).await.unwrap().is_some());
    assert!(matches!(f.store.commit_run(finish).await.unwrap(), RunCommitOutcome::AlreadyCommitted { .. }));
    assert_failure_tail(&f, "open-failure", true);
}

#[tokio::test]
async fn sqlite_between_step_boundary_failure_writes_only_the_terminal() {
    use anywhere_engine_store::store::{BoundaryIntake, BoundaryIntakeOutcome, RunWriteGuard};

    let f = Fixture::new().await;
    let (lease, version) = f.begin("between-failure", "initial").await;
    let boundary = f.store.peek_step_boundary(&f.session, "m", "between-failure", &lease, 0).await.unwrap();
    let failed = BoundaryIntake {
        arrivals: boundary.pending.iter().map(|input| input.arrival).collect(),
        injections: Vec::new(), applied: Vec::new(), terminal: Some(failed_terminal("between-failure")),
    };
    let BoundaryIntakeOutcome::Failed(RunCommitOutcome::Committed { version: ended, .. }) = f.store
        .intake_frozen_step(&f.session, "m", "between-failure", &lease, 0, failed, RunWriteGuard::unrestricted())
        .await.unwrap() else { panic!("expected boundary terminal commit") };
    assert_eq!(ended.journal_seq, version.journal_seq + 1);
    assert_failure_tail(&f, "between-failure", false);
}

fn assert_failure_tail(f: &Fixture, run: &str, had_open_step: bool) {
    let mut stmt = f.db.prepare(
        "SELECT type, content FROM journal WHERE session_id=?1 AND agent_id='m' AND run_id=?2 ORDER BY seq",
    ).unwrap();
    let rows = stmt.query_map(params![f.session, run], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    }).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    let (kind, content) = rows.last().unwrap();
    assert_eq!(kind, "run.ended");
    let content: Value = serde_json::from_str(content).unwrap();
    assert_eq!(content["outcome"], "failed");
    assert_eq!(content["stop_reason"]["text"], HOOK_FAILURE);
    let step_ends: Vec<_> = rows.iter().filter(|(kind, _)| kind == "step.ended").collect();
    assert_eq!(step_ends.len(), usize::from(had_open_step));
    assert_eq!(rows.iter().filter(|(kind, _)| kind == "step.started").count(), step_ends.len());
    if had_open_step {
        assert_eq!(rows[rows.len() - 2], *step_ends[0]);
        let content: Value = serde_json::from_str(&step_ends[0].1).unwrap();
        assert_eq!(content["outcome"], "failed");
    }
}

#[tokio::test]
async fn committed_docs_delivers_inbox_removal_and_input_card_together() {
    use anywhere_engine_store::store::observe::docs::CommittedDocsStore;

    let fixture = Fixture::new().await;
    let store = &fixture.store;
    let auth = ObserveAuthorization::Request(OWNER);
    let target = fixture.target();
    let before = store.observation_watermark(auth, target).await.unwrap();
    // A next-generation compaction request. It is this session's first input,
    // so it declares the complete configuration instead of inheriting one.
    let config = declaration();
    store
        .submit_pending_compaction(
            PreparedUserMessage {
                product: OWNER,
                session_id: target.session_id,
                agent_id: "",
                request_id: "pending-input",
                body: "",
                title: None,
                config: config.as_object().unwrap(),
                metadata: None,
            },
            PendingCompactionConfig::Config,
            None,
        )
        .await
        .unwrap();
    let admitted = store.observation_watermark(auth, target).await.unwrap();
    let pending = committed_docs::assert_public_projection(
        store,
        auth,
        target,
        OWNER.product_id,
        before,
        admitted,
        "fixture-confidential",
    )
    .await;
    let pending_card = &pending["inbox"]["items"][0];
    assert_eq!(pending_card["request_id"], "pending-input");
    assert_eq!(pending_card["content"], "");
    assert_eq!(pending_card["compaction_intent"], true);
    assert!(pending.get("timeline").is_none());

    let lease = store
        .acquire_lease(target.session_id, target.agent_id, "fixture-worker")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = store
        .open_run(target.session_id, target.agent_id, "run", &lease)
        .await
        .unwrap()
        .unwrap();
    let run_rev = opened.snapshot.version.revision as i64;
    let intake = committed_docs::assert_public_projection(
        store,
        auth,
        target,
        OWNER.product_id,
        admitted,
        run_rev,
        "fixture-confidential",
    )
    .await;
    assert_eq!(intake["inbox"]["items"], json!([]));
    let card = intake["timeline"]
        .as_array()
        .unwrap()
        .iter()
        .find(|card| card["kind"] == "input.received")
        .unwrap();
    assert_eq!(card["payload"]["request_id"], pending_card["request_id"]);
    assert_eq!(card["payload"]["compaction_intent"], pending_card["compaction_intent"]);
    assert!(card["payload"].get("into_model_input").is_none());
    // A next-generation compaction request is an instruction, not a model
    // message: the journal row carries no `messages` (the model input is
    // null), and the timeline card projects exactly one synthetic user entry
    // whose content is the instruction — empty when the request had none.
    // Nothing from it enters the context.
    assert_eq!(
        card["payload"]["messages"],
        json!([{"role": "user", "content": "", "timestamp": card["payload"]["messages"][0]["timestamp"]}]),
        "a compaction card carries only the synthetic instruction message: {}",
        card["payload"]
    );
    assert_eq!(card["rev"], run_rev);
    assert_eq!(intake["inbox"]["rev"], run_rev);

    fixture.db.execute(
        "UPDATE products SET status = 'disabled' WHERE id = ?1",
        [OWNER.product_id],
    ).unwrap();
    assert!(matches!(
        store.committed_docs(OWNER.product_id, target, admitted, run_rev).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));
}

fn fact(run: &str, label: &str, kind: RunRowKind, value: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: format!("{run}:{label}"),
        content: value.as_object().unwrap().clone(),
    }
}

fn page(before: Option<&str>) -> TimelineSelection<'_> {
    TimelineSelection::Page {
        runs: 1,
        before: before.map(|s| TimelineCoordinate::parse(s).unwrap()),
        expand_recent: 0,
    }
}

// SQLite store coverage for the committed-view boundary. The long-session
// scenario also exercises the server, runtime, and all three database providers.
// @proves C-01 C-02 V-26
#[tokio::test]
async fn sqlite_history_paging_and_catchup_see_only_committed_batches() {
    let f = Fixture::new().await;
    f.complete("older", "older-input", true).await;
    f.complete("newer", "newer-input", false).await;
    let (lease, expected) = f.begin("active", "active-input").await;
    let writer = SqliteProvider::open(&f._dir.path().join("observe.db"), NonZeroU16::MIN)
        .await
        .unwrap();
    let auth = ObserveAuthorization::Request(OWNER);
    let read_run = async || {
        f.store
            .timeline(
                OWNER,
                f.target(),
                TimelineSelection::Run { run_id: "active" },
            )
            .await
            .unwrap()
            .into_json()
    };
    let read_journal = async || {
        f.store
            .journal(
                OWNER,
                f.target(),
                JournalWindow {
                    limit: 2,
                    before_seq: None,
                },
            )
            .await
            .unwrap()
            .into_json(&f.session, "m")
    };
    let before = f
        .store
        .observation_watermark(auth, f.target())
        .await
        .unwrap();
    let previous_run = read_run().await;
    let previous_journal = read_journal().await;
    let rows = [
        fact("active", "step", RunRowKind::StepStarted, json!({})),
        fact(
            "active",
            "model",
            RunRowKind::ModelCall,
            json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "content": "committed answer", "tool_calls": []},
            }),
        ),
    ];
    let commit = RunCommit {
        product_id: OWNER.product_id,
        session_id: &f.session,
        agent_id: "m",
        run_id: "active",
        lease: &lease,
        expected,
        rows: &rows,
    };
    f.db.execute_batch(
        "CREATE TRIGGER reject_model_card AFTER INSERT ON view_timeline
         WHEN NEW.kind = 'model.call.content' AND NEW.run_id = 'active'
         BEGIN SELECT RAISE(ABORT, 'injected model card failure'); END;",
    )
    .unwrap();
    let Err(StoreError::Backend(error)) = writer.commit_run(commit).await else {
        panic!("the model-card trigger must abort the transaction");
    };
    assert!(matches!(
        error.downcast_ref::<rusqlite::Error>(),
        Some(rusqlite::Error::SqliteFailure(_, Some(message))) if message == "injected model card failure"
    ));
    assert_eq!(
        f.store
            .observation_watermark(auth, f.target())
            .await
            .unwrap(),
        before
    );
    assert_eq!(read_run().await, previous_run);
    assert_eq!(read_journal().await, previous_journal);
    f.db.execute_batch("DROP TRIGGER reject_model_card")
        .unwrap();

    let RunCommitOutcome::Committed { version, .. } = writer.commit_run(commit).await.unwrap()
    else {
        panic!("expected successful retry")
    };
    assert_eq!(version.journal_seq, expected.journal_seq + 2);
    let committed = f
        .store
        .observation_watermark(auth, f.target())
        .await
        .unwrap();
    assert!(committed > before);
    let journal = read_journal().await;
    assert_eq!(journal["items"][0]["type"], "model.call");
    assert_eq!(journal["items"][1]["type"], "step.started");
    assert!(matches!(
        f.store.commit_run(commit).await.unwrap(),
        RunCommitOutcome::AlreadyCommitted { receipt } if receipt.version == version
    ));
    assert_eq!(read_journal().await, journal);
    assert_eq!(
        f.store
            .observation_watermark(auth, f.target())
            .await
            .unwrap(),
        committed
    );

    // Remove journal access for the ordinary reads, then resume from the last
    // acknowledged revision to recover the committed answer without its hint.
    f.db.execute_batch("ALTER TABLE journal RENAME TO fixture_journal")
        .unwrap();
    let opening = f
        .store
        .timeline(OWNER, f.target(), page(None))
        .await
        .unwrap()
        .into_json();
    assert_eq!(opening["runs"][0]["run"]["entry_key"], "active");
    let history = f
        .store
        .timeline(OWNER, f.target(), page(opening["before"].as_str()))
        .await
        .unwrap()
        .into_json();
    assert_eq!(history["runs"][0]["run"]["entry_key"], "newer");
    let run = read_run().await;
    let updated = f
        .store
        .timeline_changes(auth, f.target(), Some(RevisionFloor::After(before)))
        .await
        .unwrap()
        .into_docs_json();
    let cards = updated["timeline"].as_array().unwrap();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0]["kind"], "model.call.content");
    assert_eq!(cards[0]["payload"]["content"], "committed answer");
    assert!(run["items"].as_array().unwrap().contains(&cards[0]));
    assert_eq!(updated["rev"], committed);
}

// @proves CP-11 V-23 SV-02 SV-03 SV-08
#[tokio::test]
async fn input_cards_use_their_committed_compaction_intent() {
    let f = Fixture::new().await;
    for (run, request, intent) in [
        ("manual", "manual-request", Some(true)),
        ("ordinary", "empty-request", Some(false)),
        ("unknown", "unknown-request", None),
    ] {
        f.complete(run, request, false).await;
        // Use the same empty message in each card, including a historical
        // projection that carries no declaration.
        f.db.execute(
            "UPDATE view_timeline
             SET payload = json_patch(json_set(payload, '$.messages[0].content', ''), ?3)
             WHERE session_id = ?1 AND agent_id = 'm' AND request_id = ?2",
            params![f.session, request, json!({"compaction_intent": intent}).to_string()],
        ).unwrap();
    }

    let auth = ObserveAuthorization::Request(OWNER);
    let opening = f.store.timeline_changes(auth, f.target(), Some(RevisionFloor::After(0)))
        .await.unwrap().into_docs_json();
    let mut before = None;
    for (run, request, intent) in [
        ("unknown", "unknown-request", None),
        ("ordinary", "empty-request", Some(false)),
        ("manual", "manual-request", Some(true)),
    ] {
        let history = f.store.timeline(OWNER, f.target(), page(before.as_deref())).await.unwrap().into_json();
        before = history["before"].as_str().map(str::to_owned);
        let card = &history["runs"][0]["items"][0];
        assert_eq!(card["run_id"], run);
        assert_eq!(card["payload"]["request_id"], request);
        assert_eq!(card["payload"]["messages"][0]["content"], "");
        assert_eq!(card["payload"].get("compaction_intent").map(|flag| flag.as_bool().unwrap()), intent);
        assert!(opening["timeline"].as_array().unwrap().contains(card));
        let expanded = f.store.timeline(OWNER, f.target(), TimelineSelection::Run { run_id: run })
            .await.unwrap().into_json();
        assert!(expanded["items"].as_array().unwrap().contains(card));
    }
    let stale_count: i64 = f.db.query_row(
        "SELECT count(*) FROM view_timeline WHERE session_id = ?1 AND kind = 'input.received'
           AND json_type(payload, '$.compaction_intent') IS NULL",
        [&f.session], |row| row.get(0),
    ).unwrap();
    assert_eq!(stale_count, 1, "reading preserves the card with no declaration");
}

fn as_kinds(items: &Value) -> Vec<&str> {
    items
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["kind"].as_str().unwrap())
        .collect()
}

// @scenario timeline-storage-window@b395dea96fe18681
// @scenario timeline-tool-card-hydration@556753609e9bea18
// @scenario timeline-terminal-actual-tail@9c7a2286338b51d7
// @scenario session-history-lazy-runs@f9b42dd652625d22
#[tokio::test]
async fn packs_run_pages_and_reuses_committed_tool_cards_for_changes() {
    let f = Fixture::new().await;
    let (lease, expected) = f.begin("first", "quoted-\"-request").await;
    let sources = [fact("first", "discovery", RunRowKind::ToolsResolved, json!({
        "mode":"initial", "sources":[{"kind":"mcp","name":"docs","status":"failed","reason":"mcp_timeout"}],
    }))];
    f.store.commit_run(RunCommit {
        product_id: OWNER.product_id,
        session_id: &f.session,
        agent_id: "m",
        run_id: "first",
        lease: &lease,
        expected,
        rows: &sources,
    }).await.unwrap();
    f.finish("first", &lease, true).await;
    let first_rev = f
        .store
        .observation_watermark(ObserveAuthorization::Request(OWNER), f.target())
        .await
        .unwrap();
    f.complete("second", "next", false).await;
    // The ordinary read path has no access to the journal in this fixture.
    f.db.execute("ALTER TABLE journal RENAME TO fixture_journal", []).unwrap();
    let newest = f
        .store
        .timeline(OWNER, f.target(), page(None))
        .await
        .unwrap()
        .into_json();
    assert_eq!(newest["runs"][0]["run"]["entry_key"], "second");
    assert_eq!(
        as_kinds(&newest["runs"][0]["items"]),
        ["input.received", "model.call.content"]
    );
    assert!(newest.get("agent").is_none());
    let older = f
        .store
        .timeline(OWNER, f.target(), page(newest["before"].as_str()))
        .await
        .unwrap()
        .into_json();
    assert_eq!(older["runs"][0]["run"]["entry_key"], "first");
    assert_eq!(as_kinds(&older["runs"][0]["items"]), ["input.received", "tools.resolved"]);
    assert_eq!(
        older["runs"][0]["items"][1]["payload"],
        json!({"failed_sources":[{"name":"docs","reason":"mcp_timeout"}]})
    );
    assert_eq!(
        older["runs"][0]["items"][0]["payload"]["request_id"],
        "quoted-\"-request"
    );
    // V-13: the 12000-byte user message (4000 × "汉") reaches the card whole; the fixture body
    // was chosen to exceed the former 4096-byte clip on purpose.
    assert_eq!(
        older["runs"][0]["items"][0]["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap()
            .len(),
        4000 * "汉".len()
    );
    assert_eq!(older["agent"]["last_completed"]["run_id"], "second");
    assert_eq!(older["rev"], newest["rev"]);
    let historical = f
        .store
        .timeline(
            OWNER,
            f.target(),
            TimelineSelection::Run { run_id: "first" },
        )
        .await
        .unwrap()
        .into_json();
    let tool = historical["items"].as_array().unwrap().last().unwrap();
    assert_eq!(tool["kind"], "tool.ended");
    assert_eq!(tool["payload"]["message"]["content"], "result");
    assert_eq!(tool["payload"]["message"]["duration_ms"], 0);
    assert_eq!(tool["payload"]["file_change"]["device_id"], "local-test");
    assert_eq!(
        tool["replaces"],
        json!(["live:tool_call:tool-id", "live:tool_output:tool-id"])
    );
    assert!(tool["payload"].get("result_seq").is_none());
    assert!(!historical.to_string().contains("fixture-confidential"));
    let auth = ObserveAuthorization::Request(OWNER);
    let delta = f
        .store
        .timeline_changes(auth, f.target(), Some(RevisionFloor::AtLeast(first_rev)))
        .await
        .unwrap();
    let docs = delta.into_docs_json();
    assert_eq!(docs["rev"], newest["rev"]);
    assert!(docs["timeline"].as_array().unwrap().contains(tool));
    let published = committed_docs::assert_public_projection(
        &f.store,
        auth,
        f.target(),
        OWNER.product_id,
        0,
        first_rev,
        "fixture-confidential",
    )
    .await;
    assert!(published["timeline"].as_array().unwrap().contains(tool));
    assert!(
        f.store
            .timeline_changes(auth, f.target(), None)
            .await
            .unwrap()
            .into_docs_json()
            .get("timeline")
            .is_none()
    );
    // Connection catch-up excludes the acknowledged revision: the first run's
    // tool card must stay out while the later run's items still flow.
    let catchup = f
        .store
        .timeline_changes(auth, f.target(), Some(RevisionFloor::After(first_rev)))
        .await
        .unwrap()
        .into_docs_json();
    assert_eq!(catchup["rev"], newest["rev"]);
    assert!(!catchup.to_string().contains("example.txt"));
    assert!(catchup["timeline"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["kind"] == "input.received"));
    for (path, value, unsupported) in [
        ("$.message.content", json!("damaged"), false),
        ("$.call_id", json!("foreign-call"), false),
        ("$.work_format_version", json!(999), true),
    ] {
        let original: String = f.db.query_row(
            "SELECT payload FROM view_timeline
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = 'm' AND entry_key = 'tool:tool-id'",
            params![OWNER.product_id, f.session], |row| row.get(0),
        ).unwrap();
        f.db.execute(
            "UPDATE view_timeline SET payload = json_set(payload, ?3, json(?4))
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = 'm' AND entry_key = 'tool:tool-id'",
            params![OWNER.product_id, f.session, path, value.to_string()],
        ).unwrap();
        let matches_error = |error| matches!((unsupported, error),
            (false, ObserveError::Store(StoreError::InconsistentState))
            | (true, ObserveError::Store(StoreError::UnsupportedJournalFormat)));
        assert!(matches_error(f.store.timeline(
            OWNER, f.target(), TimelineSelection::Run { run_id: "first" },
        ).await.err().expect("damaged historical card must be rejected")));
        assert!(matches_error(f.store.timeline_changes(
            auth, f.target(), Some(RevisionFloor::AtLeast(first_rev)),
        ).await.err().expect("damaged committed changes must be rejected")));
        f.db.execute(
            "UPDATE view_timeline SET payload = ?3
             WHERE product_id = ?1 AND session_id = ?2 AND agent_id = 'm' AND entry_key = 'tool:tool-id'",
            params![OWNER.product_id, f.session, original],
        ).unwrap();
    }
    f.db.execute("ALTER TABLE fixture_journal RENAME TO journal", []).unwrap();
    let (_lease, _version) = f.begin("third", "running").await;
    let agent = f
        .store
        .agents(OWNER, &f.session)
        .await
        .unwrap()
        .remove(0)
        .into_json(true);
    assert_eq!(agent["status"], "running");
    assert_eq!(agent["last_completed"]["run_id"], "second");
    assert_eq!(agent["model"]["id"], "model-id");
    assert!(!agent.to_string().contains("fixture-confidential"));
}

#[tokio::test]
async fn revalidates_both_versions_owner_and_initial_expiry_inside_the_store() {
    let f = Fixture::new().await;
    let target = f.target();
    let expired = ProductSource {
        expires_at: 0.0,
        ..OWNER
    };
    let source = ObserveAuthorization::Established(ObservationSource::from_authenticated(expired));
    assert!(matches!(
        f.store
            .observation_watermark(ObserveAuthorization::Request(expired), target)
            .await,
        Err(ObserveError::Store(StoreError::UnverifiedProduct))
    ));
    assert!(f.store.observation_watermark(source, target).await.is_ok());
    assert!(matches!(
        f.store.agents(OTHER, &f.session).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));
    assert!(matches!(
        f.store.context(OTHER, target).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));
    let status = f
        .store
        .session_status_read(OTHER, &[f.session.clone(), f.session.clone()])
        .await
        .unwrap();
    assert_eq!(
        status
            .into_iter()
            .map(|s| s.into_json())
            .collect::<Vec<_>>(),
        [json!({"session_id":f.session, "result":"not_found"})]
    );
    for sql in [
        "UPDATE products SET product_key_version = 2 WHERE id = ?1",
        "UPDATE products SET product_key_version = 1, product_auth_version = 2 WHERE id = ?1",
        "UPDATE products SET product_auth_version = 1, status = 'disabled' WHERE id = ?1",
        "DELETE FROM products WHERE id = ?1",
    ] {
        f.db.execute(sql, [OWNER.product_id]).unwrap();
        assert!(matches!(
            f.store.observation_watermark(source, target).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
        assert!(matches!(
            f.store.timeline_changes(source, target, None).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
        assert!(matches!(
            f.store.session_status_read(OWNER, &[]).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
    }
}

// @proves V-19 SV-09 SK-09
#[tokio::test]
async fn sqlite_context_reads_the_same_baseline_as_agent_state() {
    let fixture = Fixture::new().await;
    context_usage::assert_context_usage(&fixture.store, &fixture.store, OWNER, OTHER).await;
}

#[tokio::test]
async fn sqlite_context_entries_anchor_points_to_the_committed_tool_card() {
    let fixture = Fixture::new().await;
    let read_context = async || {
        fixture.store.context(OWNER, fixture.target()).await.unwrap()
            .into_json(&fixture.session, "m", true)
    };
    assert!(read_context().await.get("source_anchor").is_none());
    fixture.complete("anchored-run", "anchored-input", true).await;
    let context = read_context().await;
    let timeline = fixture.store.timeline(OWNER, fixture.target(), TimelineSelection::Run {
        run_id: "anchored-run",
    }).await.unwrap().into_json();
    let tool = timeline["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "tool.ended").unwrap();
    let entry = context["entries"].as_array().unwrap().iter()
        .find(|entry| entry["role"] == "tool").unwrap();
    assert_ne!(tool["seq"], tool["last_seq"]);
    assert_eq!(context["source_anchor"], json!({
        "context_entry_id": entry["id"],
        "seq": tool["seq"],
        "idx": tool["idx"],
        "entry_key": tool["entry_key"],
        "run_id": tool["run_id"],
    }));
}

// @proves SV-03 SK-09 AR-02 AR-08 V-20
#[tokio::test]
async fn sqlite_watermark_reflects_archive_restore_and_clear() {
    let f = Fixture::new().await;
    observation_watermark::assert_archive_boundary(&f.store, &f.store, OWNER, OTHER).await;
}

#[tokio::test]
async fn journal_uses_a_server_cap_and_strict_stable_sequence_cursor() {
    let f = Fixture::new().await;
    let raw = "{}";
    let digest: String = Sha256::digest(raw.as_bytes())[..8]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    f.db.execute("WITH RECURSIVE n(s) AS (VALUES(2) UNION ALL SELECT s+1 FROM n WHERE s < 507)
        INSERT INTO journal (session_id,agent_id,seq,type,occurred_at,format_version,content,content_digest,product_id)
        SELECT ?1,'m',s,'step.started',1,3,?2,?3,?4 FROM n", params![f.session, raw, digest, OWNER.product_id]).unwrap();
    let chunk = f
        .store
        .journal(
            OWNER,
            f.target(),
            JournalWindow {
                limit: u64::MAX,
                before_seq: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(chunk.items.len(), 500);
    assert_eq!(chunk.items[0].seq, 507);
    assert_eq!(chunk.next_before_seq, Some(8));
    let next = f
        .store
        .journal(
            OWNER,
            f.target(),
            JournalWindow {
                limit: 500,
                before_seq: chunk.next_before_seq,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        next.items.iter().map(|row| row.seq).collect::<Vec<_>>(),
        [7, 6, 5, 4, 3, 2, 1]
    );
    assert_eq!(next.next_before_seq, None);
}

#[tokio::test]
async fn journal_paginates_by_body_bytes_without_cutting_or_skipping_facts() {
    let fixture = Fixture::new().await;
    let text = "界".repeat(300_000);
    let body = json!({"kind":"user_message","title":text}).to_string();
    let oversized = json!({"kind":"user_message","title":"界".repeat(350_000)}).to_string();
    for seq in 2_i64..=7 {
        let raw = if seq == 7 { &oversized } else { &body };
        let digest: String = Sha256::digest(raw.as_bytes())[..8].iter()
            .map(|byte| format!("{byte:02x}")).collect();
        fixture.db.execute(
            "INSERT INTO journal (session_id,agent_id,seq,type,occurred_at,format_version,content,content_digest,product_id)
             VALUES (?1,'m',?2,'input.received',1,3,?3,?4,?5)",
            params![fixture.session, seq, raw, digest, OWNER.product_id],
        ).unwrap();
    }
    let page = fixture.store.journal(OWNER, fixture.target(), JournalWindow {
        limit: 10, before_seq: None,
    }).await.unwrap();
    assert_eq!(page.items.iter().map(|row| row.seq).collect::<Vec<_>>(), [7, 6, 5, 4, 3]);
    assert_eq!(page.next_before_seq, Some(3));
    let page = page.into_json(&fixture.session, "m");
    assert_eq!(page["items"][0]["type"], "input.received");
    assert_eq!(page["items"][0]["payload"], json!({"status":"too_large"}));
    assert_eq!(page["items"][1]["payload"]["title"], text);
    let next = fixture.store.journal(OWNER, fixture.target(), JournalWindow {
        limit: 10, before_seq: Some(3),
    }).await.unwrap();
    assert_eq!(next.items.iter().map(|row| row.seq).collect::<Vec<_>>(), [2, 1]);
    assert_eq!(next.next_before_seq, None);
    assert_eq!(next.into_json(&fixture.session, "m")["items"][0]["payload"]["title"], text);
}
