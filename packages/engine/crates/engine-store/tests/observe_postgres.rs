#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{
    env,
    net::IpAddr,
    num::NonZeroU32,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, LeaseStore, MessageAdmission, NewSession,
        PreparedUserMessage, ProductSource, RunCommit,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind,
        ScheduledAdmissionStore, SessionAdmission, StoreError,
        observe::{
            DebugJournalStore, JournalWindow, ObservationSource, ObserveAuthorization, ObserveError, ObserveStore,
            ObserveTarget, RevisionFloor, TimelineCoordinate, TimelineSelection,
        },
    },
};
use serde_json::{Value, json};
use sqlx_core::{connection::Connection, query::query, query_scalar::query_scalar};
use sqlx_postgres::{PgConnectOptions, PgConnection};

#[path = "support/committed_docs.rs"]
mod committed_docs;
#[path = "support/context_usage.rs"]
mod context_usage;
#[path = "support/observation_watermark.rs"]
mod observation_watermark;
#[path = "support/session_status.rs"]
mod session_status;
#[path = "support/session_timeline.rs"]
mod session_timeline;
#[path = "support/tool_sources.rs"]
mod tool_sources;

/// The private value this fixture plants in the declaration and in the
/// model reply. It is the exact string the redaction assertions in
/// `run_contract` forbid from every public read.
const PRIVATE: &str = "fixture-secret";
const OWNER: ProductSource<'static> = ProductSource {
    product_id: "observe-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const OTHER: ProductSource<'static> = ProductSource {
    product_id: "observe-other",
    ..OWNER
};

// The one libtest entry of this harness; it runs every helper module below
// (`tool_sources`, `observation_watermark`, `context_usage`, `session_status`,
// `session_timeline`, `committed_docs`), so it is where their marks live.
// Partly exercised, not claimed: AR-03 / AR-04 (only the readers' archive gate
// and cleared-block shadowing), CF-23 (only the declared `model_id` echo),
// SV-12 (only the `reviewer = user` branch), CF-11.
// @proves AR-02 AR-08 SK-09 SV-01 SV-02 SV-03 SV-09 TS-03 TS-05 TS-06 V-13 V-19 V-20
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_public_observation_agrees_across_two_loopback_providers() {
    let setup_options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("PostgreSQL observation contract requires ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .expect("valid fixture connection options");
    let host = setup_options.get_host();
    assert!(
        setup_options.get_socket().is_none()
            && (host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())),
        "observation contract only connects to an explicit loopback test database"
    );
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let schema = format!("observe_contract_{}_{now}", std::process::id());
    let mut setup = PgConnection::connect_with(&setup_options).await.unwrap();

    let options = pg_statement_counts::isolate_database(&mut setup, &setup_options, &schema).await;
    let result = tokio::spawn(run_contract(options)).await;
    pg_statement_counts::drop_database(&mut setup, &schema, true).await;
    result.unwrap();
}

async fn run_contract(options: PgConnectOptions) {
    let capacity = NonZeroU32::new(2).unwrap();
    let budget = Duration::from_secs(10);
    let writer = PostgresProvider::connect(options.clone(), capacity, budget)
        .await
        .unwrap();
    writer.initialize_schema().await.unwrap();
    let reader = PostgresProvider::connect(options.clone(), capacity, budget)
        .await
        .unwrap();
    let mut fixture = PgConnection::connect_with(&options).await.unwrap();
    for source in [OWNER, OTHER] {
        query("INSERT INTO products (id,name,public_key_pem,created_at) VALUES ($1,$1,'fixture','2026-01-01T00:00:00Z')")
            .bind(source.product_id).execute(&mut fixture).await.unwrap();
    }
    let (session, resolved_seq, config_seq, reference_seq, definition_seq) =
        tool_sources::assert_tool_source_projection(&writer, &reader, OWNER).await;
    let content: String = query_scalar(
        "SELECT content FROM journal WHERE product_id = $1 AND session_id = $2 AND seq = $3",
    )
    .bind(OWNER.product_id)
    .bind(&session)
    .bind(i64::try_from(resolved_seq).unwrap())
    .fetch_one(&mut fixture)
    .await.unwrap();
    tool_sources::assert_stored_catalogue(&content, config_seq);
    let reference: String = query_scalar(
        "SELECT content FROM journal WHERE product_id = $1 AND session_id = $2 AND seq = $3",
    )
    .bind(OWNER.product_id)
    .bind(&session)
    .bind(i64::try_from(reference_seq).unwrap())
    .fetch_one(&mut fixture)
    .await.unwrap();
    tool_sources::assert_stored_definition_reference(&reference, definition_seq);
    observation_watermark::assert_archive_boundary(&writer, &reader, OWNER, OTHER).await;
    context_usage::assert_context_usage(&writer, &reader, OWNER, OTHER).await;
    session_status::assert_session_status_read(&writer, &reader, &mut fixture, OWNER, OTHER).await;
    session_timeline::assert_session_timeline(&writer, &reader, &mut fixture, OWNER, OTHER).await;
    let metadata = json!({"fixture": "observe"});
    let SessionAdmission::Created(session_id) = writer
        .create_session_current(
            NewSession {
                product: OWNER,
                request_id: "root",
                main_agent_id: "m",
                metadata: metadata.as_object(),
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fresh session")
    };
    let target = ObserveTarget {
        session_id: &session_id,
        agent_id: "m",
    };
    let auth = ObserveAuthorization::Request(OWNER);
    assert!(
        reader
            .timeline_changes(auth, target, None)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(matches!(
        reader.agents(OTHER, &session_id).await,
        Err(ObserveError::Store(StoreError::AgentNotFound))
    ));
    let inaccessible = reader
        .session_status_read(OTHER, &[session_id.clone(), session_id.clone()])
        .await
        .unwrap();
    assert_eq!(
        inaccessible
            .into_iter()
            .map(|status| status.into_json())
            .collect::<Vec<_>>(),
        [json!({"session_id":session_id,"result":"not_found"})]
    );

    let first = finish_run(&writer, &session_id, "r1", "input\"one", true).await;
    let second = finish_run(&writer, &session_id, "r2", "input-two", false).await;
    query("UPDATE view_agent SET timeline_reset_rev = $3 WHERE session_id = $1 AND agent_id = $2")
        .bind(target.session_id)
        .bind(target.agent_id)
        .bind(first as i64)
        .execute(&mut fixture)
        .await
        .unwrap();
    observation_watermark::assert_reset_snapshot(
        &reader,
        auth,
        target,
        anywhere_engine_store::store::observe::ObservationWatermark {
            revision: second as i64,
            timeline_reset_rev: first as i64,
        },
    )
    .await;
    let page = |before| TimelineSelection::Page {
        runs: 1,
        before,
        expand_recent: 0,
    };
    let newest = reader
        .timeline(OWNER, target, page(None))
        .await
        .unwrap()
        .into_json();
    assert_eq!(newest["rev"], second);
    assert_eq!(
        newest["runs"][0]["items"][1]["payload"]["content"],
        "reply\u{0}字"
    );
    assert_eq!(newest["runs"][0]["run"]["payload"]["title"], "title\u{0}字");
    let before = TimelineCoordinate::parse(newest["before"].as_str().unwrap()).unwrap();
    let older = reader
        .timeline(OWNER, target, page(Some(before)))
        .await
        .unwrap()
        .into_json();
    assert_eq!(older["runs"][0]["run"]["entry_key"], "r1");
    assert_eq!(older["runs"][0]["items"].as_array().unwrap().len(), 1);
    assert_eq!(
        older["runs"][0]["items"][0]["payload"]["request_id"],
        "input\"one"
    );
    assert_eq!(older["agent"]["last_completed"]["run_id"], "r2");
    assert_eq!(older["agent"]["metadata"], metadata);
    let detail = reader
        .timeline(OWNER, target, TimelineSelection::Run { run_id: "r1" })
        .await
        .unwrap()
        .into_json();
    let tool = detail["items"].as_array().unwrap().last().unwrap();
    assert_eq!(tool["kind"], "tool.ended");
    assert_eq!(tool["payload"]["message"]["content"], "tool result");
    assert_eq!(
        tool["replaces"],
        json!(["live:tool_call:call", "live:tool_output:call"])
    );
    assert!(tool["payload"].get("result_seq").is_none());
    let changes = reader
        .timeline_changes(auth, target, Some(RevisionFloor::AtLeast(first as i64)))
        .await
        .unwrap()
        .into_docs_json();
    assert_eq!(changes["rev"], second);
    assert!(changes["timeline"].as_array().unwrap().contains(tool));
    assert!(!changes.to_string().contains("fixture-secret"));
    let published = committed_docs::assert_public_projection(
        &reader,
        auth,
        target,
        OWNER.product_id,
        0,
        first as i64,
        "fixture-secret",
    )
    .await;
    assert!(published["timeline"].as_array().unwrap().contains(tool));

    let context = reader
        .context(OWNER, target)
        .await
        .unwrap()
        .into_json(&session_id, "m", true);
    assert_eq!(context["rev"], second);
    assert_eq!(context["entries"][0]["content"], "prompt\u{0}字");
    let answer = newest["runs"][0]["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "model.call.content").unwrap();
    let entry = context["entries"].as_array().unwrap().last().unwrap();
    assert_eq!(entry["content"], "reply\u{0}字");
    assert_eq!(context["source_anchor"], json!({
        "context_entry_id": entry["id"], "seq": answer["seq"], "idx": answer["idx"],
        "entry_key": answer["entry_key"], "run_id": "r2",
    }));
    assert!(!context.to_string().contains("fixture-secret"));
    let head = reader
        .journal(
            OWNER,
            target,
            JournalWindow {
                limit: 1,
                before_seq: None,
            },
        )
        .await
        .unwrap();
    let cursor = head.next_before_seq.unwrap();
    let older = reader
        .journal(
            OWNER,
            target,
            JournalWindow {
                limit: 1,
                before_seq: Some(cursor),
            },
        )
        .await
        .unwrap();
    assert_eq!(older.items[0].seq, head.items[0].seq - 1);
    let statuses = reader
        .session_status_read(OWNER, std::slice::from_ref(&session_id))
        .await
        .unwrap();
    let status = statuses.into_iter().next().unwrap().into_json();
    assert_eq!(status["summary"]["last_completed"]["run_id"], "r2");
    assert!(status["summary"]["last_activity_at"].is_number());

    let established =
        ObserveAuthorization::Established(ObservationSource::from_authenticated(OWNER));
    assert!(
        reader
            .observation_watermark(established, target)
            .await
            .is_ok()
    );
    for sql in [
        "UPDATE products SET product_key_version = 2 WHERE id = $1",
        "UPDATE products SET product_key_version = 1, product_auth_version = 2 WHERE id = $1",
        "UPDATE products SET product_auth_version = 1, status = 'disabled' WHERE id = $1",
        "DELETE FROM products WHERE id = $1",
    ] {
        query(sql)
            .bind(OWNER.product_id)
            .execute(&mut fixture)
            .await
            .unwrap();
        assert!(matches!(
            reader.observation_watermark(established, target).await,
            Err(ObserveError::Store(StoreError::UnverifiedProduct))
        ));
    }
}

async fn finish_run(
    store: &PostgresProvider,
    session: &str,
    run: &str,
    request: &str,
    tool: bool,
) -> u64 {
    // A complete next-generation declaration, the same shape the MySQL twin
    // runs (observe_mysql.rs). The private value sits in three places, so the
    // public read surface is checked against all of them: the catalogue
    // entry's sealed `api_key` and its `extra_headers`, and a device's `token`.
    // The value itself stays the one the redaction assertions below name.
    let config = json!({
        "models": [{
            "id": "fixture-model", "name": "test", "provider": "openai-chat", "temperature": 0.2,
            "base_url": "https://fixture.invalid",
            "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": PRIVATE}},
            "extra_headers": {"X-Fixture": PRIVATE},
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "system_prompt": "system\u{0}字",
            "model_policy": {"model_id": "fixture-model"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
        "devices": {"list": [
            {"id": "dev-http", "type": "http", "root": "/tmp", "base_url": "https://device.invalid",
                "token": {"$secret": {"kid":"fixture", "nonce":"AAAAAAAAAAAAAAAA", "ct":PRIVATE}}},
        ]},
    });
    // The public entry addresses the session: the main agent is located
    // inside the write transaction.
    let (located, scheduled) = store
        .submit_pending_message(PreparedUserMessage {
            product: OWNER,
            session_id: session,
            agent_id: "",
            request_id: request,
            body: "prompt\u{0}字",
            title: Some("title\u{0}字"),
            config: config.as_object().unwrap(),
            metadata: None,
        })
        .await
        .unwrap();
    assert_eq!(located, "m", "the main agent is located inside the write");
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the input is a new delivery, got {:?}",
        scheduled.admission
    );
    let lease = store
        .acquire_lease(session, "m", "writer")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = store
        .open_run(session, "m", run, &lease)
        .await
        .unwrap()
        .unwrap();
    let calls = if tool {
        json!([{"id":"call","name":"Read","arguments":{}}])
    } else {
        json!([])
    };
    let fact = |kind, source, content: Value| RunCommitRow {
        kind,
        source_key: format!("{run}:{source}"),
        content: content.as_object().unwrap().clone(),
    };
    let opening = [
        fact(RunRowKind::StepStarted, "step", json!({})),
        fact(
            RunRowKind::ModelCall,
            "model",
            json!({
                "outcome":"completed","attempts":1,"retries":[],"message":{"role":"assistant",
                    "content":"reply\u{0}字","tool_calls":calls,"continuation":{"encrypted_content":PRIVATE}},
            }),
        ),
    ];
    let mut ending = Vec::new();
    if tool {
        ending.push(fact(
            RunRowKind::ToolDispatched,
            "dispatch",
            json!({"call_id":"call","arguments":{},"allow_basis":{"kind":"fixture"}}),
        ));
        ending.push(fact(RunRowKind::ToolEnded, "tool", json!({"call_id":"call","outcome":"completed",
            "message":{"role":"tool","tool_call_id":"call","tool_name":"Read","content":"tool result"}})));
    }
    ending.extend([
        fact(RunRowKind::StepEnded, "step-end", json!({"outcome":"completed"})),
        fact(RunRowKind::RunEnded, "end", json!({"outcome":"completed","stop_reason":{"kind":"model_completed","text":"Complete"}})),
    ]);
    let mut expected = opened.snapshot.version;
    for rows in [opening.as_slice(), ending.as_slice()] {
        let RunCommitOutcome::Committed { version, .. } = store
            .commit_run(RunCommit {
                product_id: OWNER.product_id,
                session_id: session,
                agent_id: "m",
                run_id: run,
                lease: &lease,
                expected,
                rows,
            })
            .await
            .unwrap()
        else {
            panic!("fresh commit")
        };
        expected = version;
    }
    expected.revision
}
