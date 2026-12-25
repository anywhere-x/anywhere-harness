use super::*;

use anywhere_engine_store::store::{
    CompactionArchive, CompactionOperation, CompactionResult, CompactionScope, CompactionStore,
    CompactionTrigger, RunWriteGuard,
};

#[path = "../engine_fixture_support/dispatch_responses.rs"]
mod dispatch_responses;
use dispatch_responses::Responses;

const BUDGET: Duration = Duration::from_secs(15);
const SUBMIT: &str = "/sessions/inputs/submit";
const RECEIPT: &str = "/sessions/inputs/read";
const TIMELINE: &str = "/sessions/timeline/read";

// @scenario input-receipt-read@093bd1f52c0de275
#[tokio::test]
async fn input_receipts_follow_durable_state_while_the_run_is_open() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    store.product_put(OWNER, "fixture", &public_key).await.unwrap();
    store.product_put(OTHER, "other fixture", &public_key).await.unwrap();
    let signer = SigningKey::new(key);
    let bearer = jwt(&signer, OWNER);
    let foreign = jwt(&signer, OTHER);
    let server = FixtureEngine::start(directory.path());
    let mut model = Responses::start().await;
    let config = json!({
        "agent":{"model_policy":{"model_id":"receipt-model"},"tools":["ListSubagents"]},
        "models":[model.model("receipt-model","fixture")],
        "permission":{"preset":"readonly"},
    });
    let created = server.ok("/sessions/create", &bearer, json!({
        "request_id":"receipt-fixture","main_agent_id":"m",
    }));
    let session = created["session_id"].as_str().unwrap().to_owned();
    let read = |request_id| json!({"session_id":session,"request_id":request_id});
    let receipt = |request_id| server.ok(RECEIPT, &bearer, read(request_id));
    let timeline = || server.ok(TIMELINE, &bearer, json!({"session_id":session,"limit":1,"expand_recent":1}));
    let submit = |request_id, body, config: &Value| json!({
        "session_id":session,"request_id":request_id,"input":{"kind":"message","text":body},"config":config,
    });
    let first = "lost-response";
    let client = reqwest::Client::builder().no_proxy().pool_max_idle_per_host(0).build().unwrap();
    tokio::time::timeout(BUDGET, async {
        loop {
            let status = client.get(format!("http://{}/readyz", server.address)).send().await.unwrap().status();
            if status.is_success() {
                break;
            }
            assert_eq!(status, reqwest::StatusCode::SERVICE_UNAVAILABLE);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("SQLite startup recovery completes before the fixture takes the lease");
    let before_history = timeline();
    let mut history_events = session_events::SessionEvents::subscribe(
        &client, &format!("http://{}", server.address), &bearer, &session, &before_history["observation_cursor"], BUDGET,
    ).await;
    history_events.until(|event, _| event == "live_snapshot").await;
    server.ok(SUBMIT, &bearer, submit("first-input", "Earlier fixture input", &config));
    model.next().await.finish("Earlier fixture reply");
    history_events.until(|event, data| event == "update"
        && data["snapshot"]["activity"] == "idle"
        && data["snapshot"]["agents"][0]["last_outcome"] == "completed"
    ).await;
    drop(history_events);
    let held = store.acquire_lease(&session, "m", "fixture-receipt").await.unwrap().unwrap().token;
    let opening = timeline();
    let mut events = session_events::SessionEvents::subscribe(
        &client, &format!("http://{}", server.address), &bearer, &session, &opening["observation_cursor"], BUDGET,
    ).await;
    events.until(|event, _| event == "live_snapshot").await;

    // Send once and discard the response body. The independent read correlates the original ID.
    let response = client.post(format!("http://{}{SUBMIT}", server.address)).bearer_auth(&bearer)
        .json(&submit(first, "First admitted body", &config)).send().await.unwrap();
    let status = response.status();
    if status != reqwest::StatusCode::OK {
        let error: Value = response.json().await.unwrap();
        panic!("input submission failed with {status}: {}", error["error"]);
    }
    drop(response);
    let (_, queued) = events.until(|event, update| {
        event == "update" && update["snapshot"]["queued_inputs"][0]["request_id"] == first
    }).await;
    assert_eq!(queued["snapshot"]["queued_inputs"].as_array().unwrap().len(), 1);
    let queued_page = timeline();
    assert_eq!(queued_page["snapshot"]["queued_inputs"], queued["snapshot"]["queued_inputs"]);
    assert_eq!(receipt(first), json!({"request_id":first,"status":"queued"}));
    assert_eq!(timeline()["observation_cursor"], queued_page["observation_cursor"]);
    assert_eq!(server.post(RECEIPT, Some(&foreign), read(first)).0, 400);
    assert!(store.release_lease(&session, "m", &held).await.unwrap());
    let turn = model.next().await;
    assert!(turn.request["input"].to_string().contains("First admitted body"));
    let (_, running) = events.until(|event, update| event == "update"
        && update["upsert_items"].as_array().is_some_and(|items| {
            items.iter().any(|item| item["kind"] == "input" && item["request_id"] == first)
        })
    ).await;
    let run = running["snapshot"]["agents"][0]["run_id"].as_str().unwrap();
    assert_eq!(receipt(first), json!({"request_id":first,"status":"read"}));
    let running_page = timeline();
    assert_eq!(running_page["snapshot"]["agents"][0]["run_id"], run);
    assert!(running_page["items"].as_array().unwrap().iter()
        .any(|item| item["kind"] == "input" && item["request_id"] == first));

    // The first occurrence is already read. A later input with that ID wins while queued.
    server.ok(SUBMIT, &bearer, submit(first, "Second admitted body", &config));
    // Fixture setup for a non-waking product input. The open Run consumes it
    // through the usual step boundary with its original admission identity.
    let writer = rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    writer.busy_timeout(HTTP_BUDGET).unwrap();
    assert_eq!(writer.execute(
        "UPDATE inbox SET wake = 0 WHERE product_id=?1 AND session_id=?2 AND request_id=?3",
        rusqlite::params![OWNER, session, first],
    ).unwrap(), 1);
    drop(writer);
    assert_eq!(receipt(first), json!({"request_id":first,"status":"queued"}));
    let removed = "withdrawn";
    server.ok(SUBMIT, &bearer, submit(removed, "Must never be read", &config));
    assert_eq!(receipt(removed)["status"], "queued");
    assert_eq!(server.ok("/sessions/inputs/withdraw", &bearer, json!({
        "session_id":session,"input_request_id":removed,
    })), json!({"input_request_id":removed,"status":"withdrawn"}));
    assert_eq!(receipt(removed), json!({"request_id":removed,"status":"unknown"}));

    let update = "independent-config";
    server.ok(SUBMIT, &bearer, json!({
        "session_id":session,"request_id":update,"input":{"kind":"config_update"},
        "config_patch":{"agent":{"system_prompt":"New fixture prompt"}},
    }));
    assert_eq!(receipt(update)["status"], "queued");
    let rejected = "invalid-config";
    let mut invalid = config.clone();
    invalid["agent"]["model_policy"]["model_id"] = json!("not-in-fixture");
    assert_eq!(server.ok(SUBMIT, &bearer, submit(rejected, "Must be rejected", &invalid)),
        json!({"request_id":rejected,"status":"accepted"}));
    assert_eq!(receipt(rejected)["status"], "queued");
    let db = rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();

    turn.tool("receipt-boundary", "ListSubagents", &json!({}));
    let second_turn = model.next().await;
    assert!(second_turn.request["input"].to_string().contains("Second admitted body"));
    assert!(!second_turn.request["input"].to_string().contains("Must never be read"));
    assert!(!second_turn.request["input"].to_string().contains("Must be rejected"));
    assert_eq!(timeline()["snapshot"]["agents"][0]["run_id"], run);
    assert_eq!(receipt(first)["status"], "read");
    assert_eq!(receipt(update)["status"], "read");
    assert_eq!(receipt(rejected), json!({"request_id":rejected,"status":"rejected","error_code":"INVALID_CONFIG"}));
    second_turn.finish("Receipt fixture completed");
    events.until(|event, data| event == "update" && data["snapshot"]["activity"] == "idle").await;
    drop(events);
    let inputs = db.prepare(
        "SELECT json_extract(content,'$.messages[0].content'), json_extract(content,'$.wake')
         FROM journal WHERE product_id=?1 AND session_id=?2 AND type='input.received'
         AND json_extract(content,'$.request_id')=?3 ORDER BY seq",
    ).unwrap().query_map(rusqlite::params![OWNER, session, first], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
    }).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(inputs, [("First admitted body".into(), true), ("Second admitted body".into(), false)]);
    assert_eq!(receipt("first-input")["status"], "read", "the older Run lies outside the opening window");

    fold_context(&store, &server, &bearer, &session, &config).await;
    for (id, state) in [("first-input", "read"), (first, "read"), (update, "read"), (rejected, "rejected")] {
        assert_eq!(receipt(id)["status"], state);
    }

    for (path, status) in [("/sessions/archive", "archived"), ("/sessions/restore", "restored")] {
        assert_eq!(server.ok(path, &bearer, json!({"session_id":session,"request_id":status})),
            json!({"session_id":session,"request_id":status,"status":status}));
    }
    assert_eq!(receipt("first-input")["status"], "read");
    assert_eq!(receipt(first)["status"], "read");
    assert_eq!(receipt(update)["status"], "read");
    assert_eq!(receipt(rejected)["status"], "rejected");
    assert_eq!(receipt(removed)["status"], "unknown");

    let other_session = server.ok("/sessions/create", &foreign, json!({"request_id":"foreign-input-scope","main_agent_id":"m"}));
    let other_id = other_session["session_id"].as_str().unwrap();
    let held = store.acquire_lease(other_id, "m", "other-fixture").await.unwrap().unwrap().token;
    assert_eq!(server.ok(RECEIPT, &foreign, json!({"session_id":other_id,"request_id":first}))["status"], "unknown");
    server.ok(SUBMIT, &foreign, json!({
        "session_id":other_id,"request_id":first,"input":{"kind":"message","text":"Foreign body"},"config":config,
    }));
    assert_eq!(server.ok(RECEIPT, &foreign, json!({"session_id":other_id,"request_id":first}))["status"], "queued");
    assert_eq!(receipt(first)["status"], "read");
    assert_eq!(server.ok("/sessions/inputs/withdraw", &foreign, json!({
        "session_id":other_id,"input_request_id":first,
    }))["status"], "withdrawn");
    assert!(store.release_lease(other_id, "m", &held).await.unwrap());
}

async fn fold_context(
    store: &SqliteProvider, server: &FixtureEngine, bearer: &str, session: &str, config: &Value,
) {
    let run = "fixture-fold";
    let lease = store.acquire_lease(session, "m", "fixture-fold").await.unwrap().unwrap().token;
    server.ok(SUBMIT, bearer, json!({
        "session_id":session,"request_id":"fold-trigger","input":{"kind":"message","text":"Keep this tail"},
        "config":config,
    }));
    let opened = store.open_run(session, "m", run, &lease).await.unwrap().unwrap();
    assert_eq!(opened.run_id, run);
    let cut = *opened.snapshot.context_coordinates.last().expect("the new input is the retained tail");
    assert_eq!(opened.snapshot.context.last().unwrap()["content"], "Keep this tail");
    assert!(opened.snapshot.context_coordinates.len() > 1);
    let scope = CompactionScope {
        product_id: OWNER, session_id: session, agent_id: "m", run_id: run, lease: &lease,
        expected: opened.snapshot.version, step: 0,
    };
    let operation = CompactionOperation {
        operation_id: opened.snapshot.compaction.operation_id(run, 0).unwrap(),
        trigger: CompactionTrigger::Predictive, intent_through: None, hook_notes: vec![],
        hook_applied: Vec::new(),
    };
    store.begin_compaction(scope, &operation, RunWriteGuard::unrestricted()).await.unwrap();
    let folded = store.commit_compaction(scope, &operation, &CompactionResult::Completed {
        name: "Fixture compaction".into(),
        description: None,
        cut, summary: "Earlier fixture messages".into(),
        message: json!({"role":"system-reminder","kind":"context_compacted","title":"Context compacted",
            "content":"Retained fixture messages follow.","timestamp":0,"metadata":{}}),
        archive: CompactionArchive { device_id: "fixture".into(), path: "/fixture/.anywhere/compaction/content.md".into() },
        model: None, usage: None,
    }, RunWriteGuard::unrestricted()).await.unwrap();
    assert_eq!(folded.projection.expect("successful context compaction").retained, vec![cut]);
    assert_eq!(server.ok("/sessions/stop", bearer, json!({"session_id":session,"run_id":run})),
        json!({"status":"accepted","run_id":run}));
}
