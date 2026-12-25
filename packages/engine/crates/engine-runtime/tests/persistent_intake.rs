use std::num::NonZeroU16;

use anywhere_engine_core::{ContextUpdate, Message};
use anywhere_engine_runtime::run_state::{IntakeError, RunState, RunStateError};
use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground,
        LeaseStore, NewSession, OpenedRunKind, PreparedUserMessage, ProductSource,
        ScheduledAdmissionStore,
        SessionAdmission,
    },
};
use rusqlite::Connection;
use serde_json::{Value, json};

#[tokio::test]
async fn a_warm_run_applies_committed_input_deltas_and_a_new_holder_rebuilds_the_same_projection() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let first = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
        .await
        .unwrap();
    let second = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap())
        .await
        .unwrap();
    let database = Connection::open(&path).unwrap();
    let product = ProductSource {
        product_id: "fixture-product",
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    database.execute(
        "INSERT INTO products (id, name, public_key_pem, created_at) VALUES (?1, ?1, 'fixture', 'fixture')",
        [product.product_id],
    ).unwrap();
    let SessionAdmission::Created(session) = first
        .create_session_current(
            NewSession {
                product,
                request_id: "create",
                main_agent_id: "m",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("expected a new session");
    };
    let initial = json!({"model": {"name": "original"}, "temperature": 0.2});
    let initial = pending_config(initial.as_object().unwrap());
    let original_request = PreparedUserMessage {
        product,
        session_id: &session,
        agent_id: "m",
        request_id: "initial",
        body: "first input",
        title: None,
        config: &initial,
        metadata: None,
    };
    first.submit_pending_message(original_request).await.unwrap();
    let grant = first
        .acquire_lease(&session, "m", "first-node")
        .await
        .unwrap()
        .unwrap();
    let loaded = RunState::open_from_store(&first, product.product_id, &session, "m", "r-original", &grant.token)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded.kind, OpenedRunKind::Started);
    let mut run = loaded.state;
    let old_config = run.committed().config.clone().unwrap();
    assert_eq!(run.committed().version.journal_seq, 3);
    assert_eq!(old_config.value["model"]["name"], "original");
    assert!(matches!(
        run.read_before_model(&first).await.unwrap(),
        ContextUpdate::Unchanged
    ));

    let next = pending_config(json!({"model": {"name": "updated"}}).as_object().unwrap());
    second
        .submit_pending_message(PreparedUserMessage {
            request_id: "next",
            body: "next input",
            config: &next,
            ..original_request
        })
        .await
        .unwrap();
    assert_eq!(run.committed().config.as_ref(), Some(&old_config));
    let ContextUpdate::Append(messages) = run.read_before_model(&first).await.unwrap() else {
        panic!("expected committed input delta");
    };
    assert!(
        matches!(messages.as_slice(), [Message::User(message)] if message.content == "next input" && message.timestamp > 0.0)
    );
    assert_eq!(run.committed().context.len(), 2);
    assert_eq!(run.committed().version.journal_seq, 4);
    let updated_config = run.committed().config.as_ref().unwrap();
    assert_eq!(updated_config.source_seq.get(), 4);
    let mut expected = next.clone();
    expected.insert("model".into(), next["models"][0].clone());
    expected.insert("context".into(), json!({}));
    expected.insert("agent_name".into(), Value::Null);
    expected.insert("agent_label".into(), Value::Null);
    assert_eq!(updated_config.value.as_ref(), &expected);
    assert!(matches!(
        run.read_before_model(&first).await.unwrap(),
        ContextUpdate::Unchanged
    ));

    assert!(
        first
            .release_lease(&session, "m", &grant.token)
            .await
            .unwrap()
    );
    let replacement = second
        .acquire_lease(&session, "m", "second-node")
        .await
        .unwrap()
        .unwrap();
    let resumed = RunState::open_from_store(&second, product.product_id, &session, "m", "r-unused", &replacement.token)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resumed.kind, OpenedRunKind::Resumed);
    assert_eq!(resumed.state.committed(), run.committed());
    assert!(matches!(
        run.read_before_model(&first).await,
        Err(IntakeError::State(RunStateError::LeaseLost))
    ));
    let starts: i64 = database
        .query_row(
            "SELECT count(*) FROM journal WHERE type = 'run.started' AND run_id = 'r-original'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(starts, 1);
    let replacements: i64 = database
        .query_row(
            "SELECT count(*) FROM journal WHERE run_id = 'r-unused'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(replacements, 0);
}

use pending_fixture_config::pending_config;

#[path = "support/pending_fixture_config.rs"]
mod pending_fixture_config;
