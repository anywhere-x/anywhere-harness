use std::num::NonZeroU16;

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, LeaseStore, MessageAdmission, NewSession,
        PreparedUserMessage, ProductSource, RunIntakeStore, ScheduledAdmissionStore, SessionAdmission,
    },
};
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};

// @scenario inbox-received-time@1f6214f495677151
#[tokio::test]
async fn quieted_input_keeps_its_receipt_before_and_after_consumption() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let fixture = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let observer = Connection::open(&path).unwrap();
    observer
        .execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
         VALUES ('fixture', 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
    let product = ProductSource {
        product_id: "fixture",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    let SessionAdmission::Created(session_id) = fixture
        .create_session_current(
            NewSession { product, request_id: "creation", main_agent_id: "m", metadata: None },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fixture must create its session")
    };
    let config = declaration();
    let request = PreparedUserMessage {
        product,
        session_id: &session_id,
        agent_id: "",
        request_id: "quiet",
        body: "first body",
        title: None,
        config: &config,
        metadata: None,
    };
    let MessageAdmission::Delivered(original) = fixture.submit_pending_message(request).await.unwrap().1.admission
    else {
        panic!("first request must be delivered")
    };
    // The archive transition's persisted wake suppression is independent of the request.
    assert_eq!(
        observer
            .execute("UPDATE inbox SET wake = 0 WHERE arrival = ?1", [original.arrival])
            .unwrap(),
        1
    );
    // While the input is still queued its request number answers with the
    // first receipt, whatever the retry carries, and the suppression survives.
    for retry in [
        PreparedUserMessage { body: "first body", ..request },
        PreparedUserMessage { body: "other body", ..request },
    ] {
        assert_eq!(
            fixture.submit_pending_message(retry).await.unwrap().1.admission,
            MessageAdmission::AlreadyDelivered(original)
        );
    }
    let quiet: bool = observer
        .query_row(
            "SELECT wake = 0 FROM inbox WHERE arrival = ?1",
            [original.arrival],
            |row| row.get(0),
        )
        .unwrap();
    assert!(quiet, "a kept duplicate must not restore the wake flag");
    let quiet_key: String = observer
        .query_row(
            "SELECT source_key FROM inbox WHERE arrival = ?1",
            [original.arrival],
            |row| row.get(0),
        )
        .unwrap();
    assert_pending_key(&quiet_key, "quiet");

    // A quieted input does not wake a Run by itself; a waking input beside it
    // does, and the same intake reads both.
    fixture
        .submit_pending_message(PreparedUserMessage { request_id: "wake", ..request })
        .await
        .unwrap();
    let token = fixture.acquire_lease(&session_id, "m", "worker").await.unwrap().unwrap().token;
    let opened = fixture.open_run(&session_id, "m", "run", &token).await.unwrap().unwrap();
    assert_eq!(opened.snapshot.context.len(), 2, "the quiet input is read in the waking intake");
    let (run, stored_wake, timestamp, stored_key): (String, i64, f64, String) = observer
        .query_row(
            "SELECT run_id, json_extract(content, '$.wake'),
                    json_extract(content, '$.messages[0].timestamp'), source_key
             FROM journal WHERE session_id = ?1 AND type = 'input.received'
               AND json_extract(content, '$.request_id') = 'quiet'",
            params![session_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(run, "run");
    assert_eq!(stored_wake, 0, "the suppressed wake flag is what the fact records");
    assert_eq!(stored_key, quiet_key, "the fact carries the input's own stable source key");
    // The receipt time is fixed on the read input: it is the time the input
    // first entered the inbox, not the time it happened to be read.
    assert_eq!(timestamp, original.received_at);
    assert!(fixture.release_lease(&session_id, "m", &token).await.unwrap());

    // Once read, the same request number is a new input with its own receipt.
    // It never rewrites the first input's fact or its recorded time.
    let MessageAdmission::Delivered(replayed) = fixture.submit_pending_message(request).await.unwrap().1.admission
    else {
        panic!("a read request number admits a new input")
    };
    assert!(replayed.arrival > original.arrival);
    assert!(replayed.received_at >= original.received_at);
    let (facts, unchanged): (i64, i64) = observer
        .query_row(
            "SELECT (SELECT count(*) FROM journal WHERE session_id = ?1 AND type = 'input.received'
                        AND json_extract(content, '$.request_id') = 'quiet'),
                    (SELECT count(*) FROM journal WHERE session_id = ?1 AND source_key = ?2
                        AND json_extract(content, '$.messages[0].timestamp') = ?3)",
            params![session_id, quiet_key, original.received_at],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(facts, 1, "the original read input keeps exactly one fact");
    assert_eq!(unchanged, 1, "and its recorded time is untouched by the retry");
    let queued: i64 = observer
        .query_row(
            "SELECT count(*) FROM inbox WHERE session_id = ?1 AND request_id = 'quiet'",
            [&session_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(queued, 1, "the retry is queued as a new input");
}

/// One real next-generation delivery: a random 128-bit identity in its own
/// namespace, never derived from the product's `request_id`.
fn assert_pending_key(key: &str, request_id: &str) {
    let hex = key.strip_prefix("product-input:").unwrap_or_else(|| panic!("{key} lacks the namespace"));
    assert_eq!(hex.len(), 32, "{key} is not a 128-bit identity");
    assert!(hex.bytes().all(|byte| byte.is_ascii_hexdigit()), "{key} is not hex");
    assert!(!key.contains(request_id), "{key} must not embed the request_id");
}

/// A complete next-generation declaration the resolver accepts when read.
fn declaration() -> Map<String, Value> {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture", "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}
