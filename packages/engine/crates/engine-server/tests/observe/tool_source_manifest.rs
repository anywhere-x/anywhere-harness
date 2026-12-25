use super::*;
const ROUTE: &str = "/v1/journal";

// @scenario debug-input-config@d52ed9c4e0a0eaa8
#[tokio::test]
async fn debug_journal_keeps_original_configuration_and_dynamic_tool_declarations() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
    let key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let public_key = key.to_public_key().to_public_key_pem(LineEnding::LF).unwrap();
    for id in [OWNER, OTHER] {
        store.product_put(id, "fixture", &public_key).await.unwrap();
    }
    let source = ProductSource {
        product_id: OWNER,
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    let SessionAdmission::Created(session) = store.create_session_current(
        NewSession { product: source, request_id: "manifest-session", main_agent_id: "m", metadata: None },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("fresh fixture") };
    let old_seq = commit_manifest_run(&store, source, &session, "old-run", "Old tool").await;
    let new_seq = commit_manifest_run(&store, source, &session, "new-run", "New tool").await;
    let signer = SigningKey::new(key);
    let owner = jwt(&signer, OWNER);
    let other = jwt(&signer, OTHER);
    let server = FixtureEngine::start(directory.path());

    let query = |seq: i64| json!({"session_id":session,"agent_id":"m","before_seq":seq + 1,"limit":1});
    let old = json!({"mode":"initial","sources":[
        {"name":"fixture","kind":"mcp","status":"ok","tools":[
            {"name":"fixture.ask","title":"Old tool","description":"Ask a question","read_only":false,
             "input_schema":fixture_schema("old-run")}
        ]},
        {"name":"failed","kind":"mcp","status":"failed","tools":[]}
    ]});
    let historical = server.ok(ROUTE, &owner, query(old_seq));
    let historical_row = &historical["items"][0];
    assert_eq!(historical_row["seq"], old_seq);
    assert_eq!(historical_row["run_id"], "old-run");
    assert_eq!(historical_row["type"], "tools.resolved");
    assert_eq!(historical_row["payload"], old);
    assert_eq!(historical["page"]["next_before_seq"], old_seq);
    let newest = server.ok(ROUTE, &owner, query(new_seq));
    let new_tool = &newest["items"][0]["payload"]["sources"][0]["tools"][0];
    assert_eq!(new_tool["title"], "New tool");
    assert_eq!(new_tool["input_schema"], fixture_schema("new-run"));

    let page = server.ok(ROUTE, &owner, json!({"session_id":session,"agent_id":"m"}));
    let inputs: Vec<_> = page["items"].as_array().unwrap().iter()
        .filter(|row| row["type"] == "input.received" && row["payload"]["kind"] == "user_message")
        .collect();
    assert_eq!(inputs.len(), 2);
    assert_eq!(inputs[0]["payload"]["config"], json!({"__delta__":true,
        "changed":{"permission":{"preset":"full_ask","name":"new-run"}},"removed":[]}));
    assert_eq!(inputs[1]["payload"]["config"], json!({
        "__input_format":2,
        "agent":{"model_policy":{"model_id":"fixture-model"},"tools":["ListSubagents"]},
        "models":[{"id":"fixture-model","name":"fixture","provider":"openai-chat","base_url":"http://127.0.0.1:1"}],
        "permission":{"preset":"full_ask","name":"old-run"},
        "mcps":[{"name":"fixture","transport":"http","url":"https://fixture.invalid/mcp"}]
    }));
    assert_eq!(inputs[1]["payload"]["messages"][0]["content"], "字".repeat(5_000));
    let model = page["items"].as_array().unwrap().iter().find(|row| row["type"] == "model.call").unwrap();
    assert_eq!(model["payload"]["attempts"], 1);
    assert_eq!(model["payload"]["retries"], json!([]));
    assert!(!page.to_string().contains(SECRET));
    assert_eq!(server.post(ROUTE, None, query(old_seq)).0, 401);
    let wrong_agent = json!({"session_id":session,"agent_id":"other-agent"});
    let (status, cross_owner) = server.post(ROUTE, Some(&other), query(old_seq));
    assert_eq!((status, &cross_owner["error"]), (400, &json!("AGENT_NOT_FOUND")));
    assert_eq!(server.post(ROUTE, Some(&owner), wrong_agent), (status, cross_owner));

    let history = server.ok("/sessions/timeline/read", &owner, json!({"session_id":session}));
    let first_run = history["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "run" && item["run_id"] == "old-run").unwrap();
    let checkpoint = first_run["rewind_checkpoint_id"].as_str().unwrap();
    let rewound = server.ok("/sessions/rewind", &owner, json!({
        "session_id":session,"request_id":"rewind-fixture","checkpoint_id":checkpoint,
    }));
    assert_eq!(rewound, json!({"session_id":session,"request_id":"rewind-fixture","status":"rewound"}));
    assert_eq!(server.ok(ROUTE, &owner, query(old_seq))["items"][0]["payload"], old);

    // Modify only isolated fixture rows to check the public integrity and size outcomes.
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute("UPDATE journal SET format_version = 999 WHERE session_id = ?1 AND agent_id = 'm' AND seq = ?2",
        rusqlite::params![session, old_seq]).unwrap();
    let (status, body) = server.post(ROUTE, Some(&owner), query(old_seq));
    assert_eq!((status, &body["error"]), (500, &json!("JOURNAL_FORMAT_UNSUPPORTED")));
    db.execute("UPDATE journal SET content_digest = 'broken' WHERE session_id = ?1 AND agent_id = 'm' AND seq = ?2",
        rusqlite::params![session, new_seq]).unwrap();
    let (status, body) = server.post(ROUTE, Some(&owner), query(new_seq));
    assert_eq!((status, &body["error"]), (500, &json!("STORAGE_CORRUPTED")));
    db.execute("UPDATE journal SET content = ?3 WHERE session_id = ?1 AND agent_id = 'm' AND seq = ?2",
        rusqlite::params![session, new_seq, "界".repeat(1_048_576 / 3 + 1)]).unwrap();
    let oversized = server.ok(ROUTE, &owner, query(new_seq));
    assert_eq!(oversized["items"][0]["seq"], new_seq);
    assert_eq!(oversized["items"][0]["payload"], json!({"status":"too_large"}));

    store.product_register_local(OWNER, "rotated fixture", &public_key).await.unwrap();
    assert_eq!(server.post(ROUTE, Some(&owner), query(old_seq)).0, 401);
}

fn fixture_schema(run_id: &str) -> Value {
    json!({"type":"object","properties":{"query":{"type":"string","default":run_id}},"required":["query"]})
}

async fn commit_manifest_run(
    store: &SqliteProvider, source: ProductSource<'_>, session: &str, run_id: &str, title: &str,
) -> i64 {
    let config = json!({
        "model": {
            "name":"fixture","provider":"openai-chat","base_url":format!("http://127.0.0.1:1?key={SECRET}"),
            "api_key":{"$secret":SECRET},"extra_headers":{"X-Provider-Auth":SECRET}
        },
        "permission":{"preset":"full_ask","name":run_id},"tools":["ListSubagents"],
        "mcps":[{"name":"fixture","transport":"http","url":format!("https://fixture.invalid/mcp#key={SECRET}"),
            "meta":{"sessionKey":SECRET}}]
    });
    store.submit_pending_message(PreparedUserMessage {
        product: source, session_id: session, agent_id: "m", request_id: &format!("{run_id}-input"),
        body: &"字".repeat(5_000), title: Some(run_id), config: &pending_config(config.as_object().unwrap()), metadata: None,
    }).await.unwrap();
    let lease = store.acquire_lease(session, "m", "fixture").await.unwrap().unwrap().token;
    let opened = store.open_run(session, "m", run_id, &lease).await.unwrap().unwrap();
    let resolved = [row(RunRowKind::ToolsResolved, &format!("{run_id}-sources"), json!({"mode":"initial","sources":[
        {"name":"fixture","kind":"mcp","status":"ok","detail":{"protocol":SECRET},"tools":[{
            "name":"fixture.ask","title":title,"description":"Ask a question","read_only":false,
            "input_schema":fixture_schema(run_id),"wire_name":"ask",
            "annotations":{"vendor":SECRET},"operation":"call","extension":SECRET
        }]},
        {"name":"failed","kind":"mcp","status":"failed","reason":"Fixture source unavailable","detail":{"private":SECRET}}
    ]}))];
    let mut expected = opened.snapshot.version;
    let batches = [
        vec![row(RunRowKind::StepStarted, &format!("{run_id}-step"), json!({})),
            row(RunRowKind::ModelCall, &format!("{run_id}-model"), json!({
                "outcome":"completed","attempts":1,"retries":[],
                "message":encode_message(&Message::Assistant(AssistantMessage {
                    content:"Fixture reply".into(), ..AssistantMessage::default()
                })).unwrap()
            }))],
        vec![row(RunRowKind::StepEnded, &format!("{run_id}-step-end"), json!({"outcome":"completed"})),
            row(RunRowKind::RunEnded, &format!("{run_id}-end"), json!({
                "outcome":"completed","stop_reason":{"kind":"model_completed","text":"Complete"}
            }))],
    ];
    let mut manifest_seq = None;
    for rows in std::iter::once(resolved.as_slice()).chain(batches.iter().map(Vec::as_slice)) {
        let RunCommitOutcome::Committed { version, .. } = store.commit_run(RunCommit {
            product_id: OWNER,
            session_id: session, agent_id: "m", run_id, lease: &lease, expected, rows,
        }).await.unwrap() else { panic!("fresh run commit") };
        manifest_seq.get_or_insert(i64::try_from(version.journal_seq).unwrap());
        expected = version;
    }
    store.release_lease(session, "m", &lease).await.unwrap();
    manifest_seq.unwrap()
}

use pending_fixture_config::pending_config;

#[path = "../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
