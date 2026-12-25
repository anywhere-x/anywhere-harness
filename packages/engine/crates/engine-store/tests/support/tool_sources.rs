use anywhere_engine_store::store::{
    ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground, CreationBackground, ForkOutcome,
    LeaseStore, LeaseToken, McpToolDeclaration, NewSession, OpenedRunKind, PreparedUserMessage, ProductSource,
    ReplayReceipt, RewindForkStore, RunCommit, RunCommitOutcome, RunCommitRow,
    RunCommitStore, RunIntakeStore, RunRowKind, RunVersion, RunWriteGuard, ScheduledAdmissionStore,
    SessionAdmission, SessionFork, SessionRewind, StoreError, ToolSourceMode,
    observe::{
        DebugJournalStore, JournalWindow, ObserveAuthorization, ObserveError, ObserveStore, ObserveTarget,
        RevisionFloor, TimelineSelection,
        docs::{CommittedDocsStore, DocsBatch, DocsDelivery},
    },
};
use serde_json::{Value, json};

const MAIN: &str = "sources-main";
const PRIVATE: &str = "synthetic-private-tool-body";

pub async fn assert_tool_source_projection(
    writer: &(impl CreateSessionWithBackground + ArchiveStore + LeaseStore + RewindForkStore + RunCommitStore + RunIntakeStore + ScheduledAdmissionStore),
    peer: &(impl ArchiveStore + CommittedDocsStore + LeaseStore + ObserveStore + DebugJournalStore + RunIntakeStore),
    owner: ProductSource<'_>,
) -> (String, u64, u64, u64, u64) {
    let SessionAdmission::Created(session) = writer.create_session_current(NewSession {
        product: owner, request_id: "tool-sources-contract", main_agent_id: MAIN, metadata: None,
    }, CreationBackground::default()).await.unwrap() else { panic!("fresh session") };
    let target = ObserveTarget { session_id: &session, agent_id: MAIN };
    let auth = ObserveAuthorization::Request(owner);
    let tool = json!({
        "name":"secret_op", "title":"Synthetic title", "description":"Fixture operation",
        "inputSchema":{"type":"object", "properties":{"query":{"type":"string"}}},
        "annotations":{"readOnlyHint":true},
    });
    let patch = json!({
        "agent":{"model_policy":{"model_id":"fixture"}},
        "models":[{"id":"fixture", "name":"fixture", "provider":"openai-responses",
            "base_url":"http://127.0.0.1:9/v1"}],
        "permission":{"preset":"readonly"},
        "mcps":[{"name":"tools-gateway", "transport":"http", "url":"http://127.0.0.1:9/mcp",
            "tools":[tool.clone()]}],
    });
    writer.submit_pending_config_patch(PreparedUserMessage {
        product: owner, session_id: &session, agent_id: MAIN, request_id: "sources-first-input",
        body: "synthetic catalogue input", title: None, config: &serde_json::Map::new(), metadata: None,
    }, patch.as_object().unwrap()).await.unwrap();
    let lease = writer.acquire_lease(&session, MAIN, "discovery").await.unwrap().unwrap().token;
    let started = writer.open_run(&session, MAIN, "first-run", &lease).await.unwrap().unwrap();
    assert!(!started.snapshot.tool_sources.is_initialized());
    assert_eq!(sources(peer, auth, target).await, json!([]));

    let catalogue = json!([McpToolDeclaration::from_mcp("tools-gateway", &tool).unwrap()]);
    let discovery = [row(RunRowKind::ToolsResolved, "sources-first", json!({"mode":"initial","sources":[
        {"name":"z-offline", "kind":"mcp", "status":"failed", "reason":"mcp_timeout",
            "detail":{"endpoint":PRIVATE}},
        {"name":"tools-gateway", "kind":"mcp", "status":"ok", "tools":catalogue,
            "detail":{"pre_resolved":true,"token":PRIVATE}},
    ]}))];
    let request = commit(owner.product_id, target, "first-run", &lease, started.snapshot.version, &discovery);
    assert!(matches!(writer.commit_run_guarded(request, RunWriteGuard::new(|| Err(StoreError::WriteCancelled))).await,
        Err(StoreError::WriteCancelled)));
    assert_eq!(sources(peer, auth, target).await, json!([]));
    assert!(!peer.read_run_snapshot(&session, MAIN, "first-run", &lease).await.unwrap().tool_sources.is_initialized());
    let RunCommitOutcome::Committed { previous, version, delta, .. } = writer.commit_run(request).await.unwrap()
    else { panic!("first source discovery must commit") };
    assert_eq!(delta.tool_sources.len(), 1);
    assert_eq!(delta.tool_sources[0].mode, ToolSourceMode::Initial);
    assert_eq!(delta.tool_sources[0].sources.len(), 2);
    assert_eq!(version.journal_seq, previous.journal_seq + 1);
    assert_eq!(version.revision, previous.revision + 1);
    let first_sources = json!([
        {"name":"tools-gateway", "kind":"mcp", "status":"ok", "reason":"", "tool_count":1},
        {"name":"z-offline", "kind":"mcp", "status":"failed", "reason":"mcp_timeout", "tool_count":0},
    ]);
    let batch = peer.committed_docs(owner.product_id, target, previous.revision as i64, version.revision as i64).await.unwrap();
    let wire = batch.encode().unwrap();
    assert!(!std::str::from_utf8(&wire).unwrap().contains(PRIVATE));
    let docs = DocsBatch::decode(&wire).unwrap();
    let DocsDelivery::Send(frame) = docs.delivery_after(batch.scope(), previous.revision as i64, version.revision as i64).unwrap()
    else { panic!("source-only commit must publish an agent document") };
    let frame = frame.to_json();
    sdk_fixture("discovery", &frame);
    assert_eq!(sources(peer, auth, target).await, first_sources, "SV-09 must expose the first committed discovery");
    assert_eq!(frame["agent"]["tool_sources"], first_sources);
    let mut forbidden = serde_json::to_value(&docs).unwrap();
    forbidden["docs"]["agent"]["tool_sources"][0]["tools"] = catalogue.clone();
    assert!(DocsBatch::decode(&serde_json::to_vec(&forbidden).unwrap()).is_err());
    let catchup = peer.timeline_changes(auth, target, Some(RevisionFloor::After(previous.revision as i64)))
        .await.unwrap().into_docs_json();
    assert_eq!(catchup["agent"]["tool_sources"], first_sources);
    let expected_warning = json!({"failed_sources":[{"name":"z-offline","reason":"mcp_timeout"}]});
    let warnings = catchup["timeline"].as_array().unwrap();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0]["kind"], "tools.resolved");
    assert_eq!(warnings[0]["payload"], expected_warning);
    assert_eq!(frame["timeline"], catchup["timeline"]);
    let history = peer.timeline(owner, target, TimelineSelection::Page { runs: 10, before: None, expand_recent: 0 })
        .await.unwrap().into_json();
    assert_eq!(history["agent"]["tool_sources"], first_sources);
    let journal = peer.journal(owner, target, JournalWindow { limit: 20, before_seq: None })
        .await.unwrap().into_json(&session, MAIN);
    let resolution = journal["items"].as_array().unwrap().iter()
        .find(|item| item["type"] == "tools.resolved").unwrap();
    assert_eq!(resolution["payload"]["mode"], "initial");
    assert_eq!(resolution["payload"]["sources"], json!([
        {"name":"z-offline","kind":"mcp","status":"failed","tools":[]},
        {"name":"tools-gateway","kind":"mcp","status":"ok","tools":public_catalogue(&tool)},
    ]));
    assert!(!journal.to_string().contains(PRIVATE));
    let RunCommitOutcome::AlreadyCommitted {
        receipt: ReplayReceipt {
            version: replayed, ..
        },
    } = writer.commit_run(request).await.unwrap()
    else {
        panic!("the same batch replays exactly")
    };
    assert_eq!(replayed, version);
    let mut conflicting = discovery.clone();
    conflicting[0].content.get_mut("sources").unwrap()[1]["tools"][0]["description"] =
        json!("A different fixture operation");
    assert!(matches!(
        writer.commit_run(commit(owner.product_id, target, "first-run", &lease, started.snapshot.version, &conflicting)).await,
        Err(StoreError::RequestConflict)
    ));
    assert_eq!(
        peer.journal(owner, target, JournalWindow { limit: 20, before_seq: None })
            .await.unwrap().into_json(&session, MAIN),
        journal,
    );

    assert!(writer.release_lease(&session, MAIN, &lease).await.unwrap());
    let recovered_lease = peer.acquire_lease(&session, MAIN, "takeover").await.unwrap().unwrap().token;
    let resumed = peer.open_run(&session, MAIN, "ignored-proposed-run", &recovered_lease).await.unwrap().unwrap();
    assert_eq!(resumed.kind, OpenedRunKind::Resumed);
    assert_eq!(resumed.snapshot.version, version);
    let recovered_sources = resumed.snapshot.tool_sources.as_sources().unwrap();
    assert_eq!(recovered_sources["tools-gateway"].tools.as_ref().unwrap(), catalogue.as_array().unwrap());
    assert_eq!(recovered_sources["z-offline"].reason.as_deref(), Some("mcp_timeout"));
    let duplicate = [row(RunRowKind::ToolsResolved, "sources-duplicate", json!({"mode":"delta","sources":[
        {"name":"a-extra", "kind":"mcp", "status":"ok", "tools":[]},
        {"name":"a-extra", "kind":"mcp", "status":"removed"},
    ]}))];
    assert!(matches!(writer.commit_run(commit(owner.product_id, target, "first-run", &recovered_lease, version, &duplicate)).await,
        Err(StoreError::RequestConflict)));
    assert_eq!(sources(peer, auth, target).await, first_sources);
    assert_eq!(peer.read_run_snapshot(&session, MAIN, "first-run", &recovered_lease).await.unwrap().version, version);

    let step = [
        row(RunRowKind::StepStarted, "first-step", json!({})),
        row(RunRowKind::ModelCall, "first-model", json!({"outcome":"completed", "attempts":1,"retries":[],
            "message":{"role":"assistant", "content":"continue", "tool_calls":[]}})),
        row(RunRowKind::StepEnded, "first-step-ended", json!({"outcome":"completed"})),
    ];
    let between = applied(writer.commit_run(commit(owner.product_id, target, "first-run", &recovered_lease, version, &step)).await.unwrap());
    assert_eq!(sources(peer, auth, target).await, first_sources);
    let second_discovery = [row(RunRowKind::ToolsResolved, "sources-next", json!({"mode":"delta","sources":[
        {"name":"a-extra", "kind":"mcp", "status":"ok", "tools":[]},
        {"name":"tools-gateway", "kind":"mcp", "status":"ok", "tools":[]},
        {"name":"z-offline", "kind":"mcp", "status":"removed"},
    ]}))];
    let next_request = commit(owner.product_id, target, "first-run", &recovered_lease, between, &second_discovery);
    let newer = applied(writer.commit_run(next_request).await.unwrap());
    let accumulated = json!([
        {"name":"a-extra", "kind":"mcp", "status":"ok", "reason":"", "tool_count":0},
        {"name":"tools-gateway", "kind":"mcp", "status":"ok", "reason":"", "tool_count":0},
    ]);
    assert_eq!(sources(peer, auth, target).await, accumulated);
    let snapshot = peer.read_run_snapshot(&session, MAIN, "first-run", &recovered_lease).await.unwrap();
    let recovered_sources = snapshot.tool_sources.as_sources().unwrap();
    assert_eq!(recovered_sources["tools-gateway"].tools.as_ref().unwrap().len(), 0);
    assert!(!recovered_sources.contains_key("z-offline"));
    assert!(matches!(
        writer.commit_run(next_request).await.unwrap(),
        RunCommitOutcome::AlreadyCommitted { receipt } if receipt.version == newer
    ));
    let repeated = [row(RunRowKind::ToolsResolved, "sources-repeat", json!({
        "mode":"delta",
        "sources":[{"name":"a-extra","kind":"mcp","status":"ok","tools":[],
            "detail":{"fixture":"updated descriptor"}}],
    }))];
    let repeat_request = commit(owner.product_id, target, "first-run", &recovered_lease, newer, &repeated);
    let updated = applied(writer.commit_run(repeat_request).await.unwrap());
    let journal = peer.journal(owner, target, JournalWindow {
        limit: 1, before_seq: Some(updated.journal_seq as i64 + 1),
    }).await.unwrap().into_json(&session, MAIN);
    assert_eq!(journal["items"][0]["seq"], updated.journal_seq);
    assert_eq!(journal["items"][0]["payload"], json!({
        "mode":"delta","sources":[{"name":"a-extra","kind":"mcp","status":"ok","tools":[]}],
    }));
    let mut conflicting = repeated.clone();
    conflicting[0].content["sources"][0]["tools"] = json!([{"name":"a-extra.changed"}]);
    assert!(matches!(
        writer.commit_run(commit(owner.product_id, target, "first-run", &recovered_lease, newer, &conflicting)).await,
        Err(StoreError::RequestConflict)
    ));
    assert!(matches!(
        writer.commit_run(repeat_request).await.unwrap(),
        RunCommitOutcome::AlreadyCommitted { receipt } if receipt.version == updated
    ));
    let end = [terminal("first-end")];
    let first_end = applied(writer.commit_run(commit(owner.product_id, target, "first-run", &recovered_lease, updated, &end)).await.unwrap());
    assert_eq!(sources(peer, auth, target).await, accumulated);

    admit(writer, owner, target, "sources-second-input").await;
    let next_lease = writer.acquire_lease(&session, MAIN, "next-run").await.unwrap().unwrap().token;
    let next_run = writer.open_run(&session, MAIN, "second-run", &next_lease).await.unwrap().unwrap();
    assert!(!next_run.snapshot.tool_sources.is_initialized());
    let reset = peer.timeline_changes(auth, target, None).await.unwrap().into_docs_json();
    assert_eq!(reset["agent"]["tool_sources"], json!([]));
    sdk_fixture("next-run", &reset);
    let empty = [row(RunRowKind::ToolsResolved, "sources-second-run", json!({"mode":"initial","sources":[]}))];
    let initialized = applied(writer.commit_run(commit(owner.product_id, target, "second-run", &next_lease, next_run.snapshot.version, &empty)).await.unwrap());
    let snapshot = peer.read_run_snapshot(&session, MAIN, "second-run", &next_lease).await.unwrap();
    assert!(snapshot.tool_sources.as_sources().unwrap().is_empty());
    let next = [row(RunRowKind::ToolsResolved, "sources-second-run-next", json!({"mode":"delta","sources":[
        {"name":"z-offline", "kind":"mcp", "status":"ok", "tools":[]},
    ]})), terminal("second-end")];
    applied(writer.commit_run(commit(owner.product_id, target, "second-run", &next_lease, initialized, &next)).await.unwrap());
    assert_eq!(sources(peer, auth, target).await, json!([
        {"name":"z-offline", "kind":"mcp", "status":"ok", "reason":"", "tool_count":0},
    ]));
    Box::pin(assert_rebuilt_tool_sources(writer, peer, owner, target, first_end.journal_seq, &accumulated)).await;
    (session, version.journal_seq, started.snapshot.config_seq, updated.journal_seq, newer.journal_seq)
}

pub fn assert_stored_definition_reference(content: &str, definition_seq: u64) {
    let content: Value = serde_json::from_str(content).unwrap();
    let source = &content["sources"][0];
    assert_eq!(source["name"], "a-extra");
    assert_eq!(source["definition_seq"], definition_seq);
    assert!(source.get("tools").is_none());
    assert!(source.get("config_seq").is_none());
}

pub fn assert_stored_catalogue(content: &str, config_seq: u64) {
    let content: Value = serde_json::from_str(content).unwrap();
    let declared = &content["sources"][1];
    assert_eq!(declared["name"], "tools-gateway");
    assert_eq!(declared["config_seq"], config_seq);
    assert!(declared.get("tools").is_none());
}

fn public_catalogue(tool: &Value) -> Value {
    json!([{
        "name":"tools-gateway.secret_op", "title":tool["title"], "description":tool["description"],
        "input_schema":tool["inputSchema"], "read_only":true,
    }])
}

async fn assert_rebuilt_tool_sources(
    writer: &(impl ArchiveStore + RewindForkStore),
    peer: &(impl ArchiveStore + ObserveStore),
    owner: ProductSource<'_>,
    target: ObserveTarget<'_>,
    to_seq: u64,
    expected: &Value,
) {
    let auth = ObserveAuthorization::Request(owner);
    let checkpoint_id = format!("cp-{to_seq}");
    let ForkOutcome::Forked { session_id: fork, agent_id, .. } = Box::pin(writer.fork_session(SessionFork {
        product: owner, source_session_id: target.session_id, request_id: "sources-fork",
        checkpoint_id: &checkpoint_id,
    })).await.unwrap() else { panic!("first Run must fork") };
    assert_eq!(&sources(peer, auth, ObserveTarget { session_id: &fork, agent_id: &agent_id }).await, expected);
    Box::pin(writer.rewind_session(SessionRewind {
        product: owner, session_id: target.session_id, request_id: "sources-rewind",
        checkpoint_id: &checkpoint_id,
    })).await.unwrap();
    assert_eq!(&sources(peer, auth, target).await, expected);
    let archive = ArchiveTarget { product: owner, session_id: target.session_id };
    Box::pin(writer.archive_current(ArchiveSession {
        target: archive, retention_seconds: 300.0, close_active: false, holder: "sources-archive",
    }, "archive-tool-sources")).await.unwrap();
    assert!(matches!(peer.timeline_changes(auth, target, None).await, Err(ObserveError::Store(StoreError::AgentNotFound))));
    Box::pin(peer.restore_current(archive, "restore-tool-sources")).await.unwrap();
    assert_eq!(&sources(peer, auth, target).await, expected);
}

fn sdk_fixture(label: &str, frame: &Value) {
    if std::env::var_os("ANYWHERE_TEST_TOOL_SOURCE_SDK_FIXTURE").is_some() {
        assert!(!frame.to_string().contains(PRIVATE));
        println!("SV09_SDK_FIXTURE {label} {frame}");
    }
}

async fn sources(store: &impl ObserveStore, auth: ObserveAuthorization<'_>, target: ObserveTarget<'_>) -> Value {
    store.timeline_changes(auth, target, None).await.unwrap().into_docs_json()["agent"]["tool_sources"].clone()
}

/// A later product input. The session already has a committed catalogue, so the
/// input is submitted with the configuration in force rather than re-declaring it.
async fn admit(store: &impl ScheduledAdmissionStore, owner: ProductSource<'_>, target: ObserveTarget<'_>, id: &str) {
    let (_, scheduled) = store.submit_pending_inherited_config(PreparedUserMessage {
        product: owner, session_id: target.session_id, agent_id: "", request_id: id,
        body: "synthetic discovery input", title: None, config: &serde_json::Map::new(), metadata: None,
    }).await.unwrap();
    assert!(matches!(scheduled.admission, anywhere_engine_store::store::MessageAdmission::Delivered(_)),
        "a later input is a new delivery, got {:?}", scheduled.admission);
}

fn row(kind: RunRowKind, key: &str, value: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: key.into(), content: value.as_object().unwrap().clone() }
}

fn terminal(key: &str) -> RunCommitRow {
    row(RunRowKind::RunEnded, key, json!({"outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Completed"}}))
}

fn commit<'a>(product_id: &'a str, target: ObserveTarget<'a>, run_id: &'a str, lease: &'a LeaseToken, expected: RunVersion, rows: &'a [RunCommitRow]) -> RunCommit<'a> {
    RunCommit { product_id: product_id, session_id: target.session_id, agent_id: target.agent_id, run_id, lease, expected, rows }
}

fn applied(outcome: RunCommitOutcome) -> RunVersion {
    let RunCommitOutcome::Committed { version, .. } = outcome else { panic!("expected a new commit") };
    version
}
