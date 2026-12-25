use anywhere_engine_store::store::{
    MessageAdmission, PreparedUserMessage, ScheduledAdmissionStore,
};

use super::{
    AGENT, Connection, LeaseStatus, NonZeroU16, PRODUCT, SqliteProvider, SqliteStore, StoreError,
    current, fixture, params,
};

/// Submit one product input with a complete declaration, so the session has a
/// runnable input when the test asks what is runnable.
async fn submit(store: &SqliteProvider, session_id: &str) {
    let config = serde_json::json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {"name": "assistant", "label": "Fixture", "model_policy": {"model_id": "fixture"}, "tools": ["Read"]},
        "permission": {"preset": "readonly"},
    });
    let (_, scheduled) = store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id,
            agent_id: "",
            request_id: "clock-input",
            body: "clock input",
            title: None,
            config: config.as_object().unwrap(),
            metadata: None,
        })
        .await
        .unwrap();
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "the clock input is a new delivery, got {:?}",
        scheduled.admission
    );
}

#[test]
fn comparison_clock_expires_one_connections_lease_without_moving_persisted_time() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let (mut worker, session) = fixture(&path);
    let peer = SqliteStore::open(&path).unwrap();
    let inspector = Connection::open(&path).unwrap();
    current(|| async {
        let provider = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        submit(&provider, &session).await;
    });
    let grant = worker
        .acquire_lease(&session, AGENT, "worker")
        .unwrap()
        .unwrap();
    let expiry = || {
        inspector
            .query_row(
                "SELECT expires_at FROM lease WHERE session_id = ?1 AND agent_id = ?2",
                params![session, AGENT],
                |row| row.get::<_, f64>(0),
            )
            .unwrap()
    };
    let original_expiry = expiry();

    worker.set_test_clock_offset(60.0).unwrap();
    assert_eq!(
        worker.lease_status(&session, AGENT, &grant.token).unwrap(),
        LeaseStatus::Lost
    );
    assert_eq!(
        worker.renew_lease(&session, AGENT, &grant.token).unwrap(),
        LeaseStatus::Lost
    );
    assert!(matches!(
        worker.open_run(&session, AGENT, "fenced-run", &grant.token),
        Err(StoreError::LeaseDenied)
    ));
    assert!(matches!(
        peer.lease_status(&session, AGENT, &grant.token).unwrap(),
        LeaseStatus::Held { .. }
    ));
    assert!(peer.runnable_page(1, None).unwrap().targets.is_empty());
    assert_eq!(
        worker.runnable_page(1, None).unwrap().targets[0].session_id,
        session
    );
    assert_eq!(expiry(), original_expiry);

    worker.set_test_clock_offset(10.0).unwrap();
    assert!(matches!(
        worker.renew_lease(&session, AGENT, &grant.token).unwrap(),
        LeaseStatus::Held { remaining_seconds } if remaining_seconds > 19.0 && remaining_seconds <= 20.0
    ));
    let raw_remaining: f64 = inspector
        .query_row(
            "SELECT expires_at - unixepoch('subsec') FROM lease WHERE session_id = ?1",
            [&session],
            |row| row.get(0),
        )
        .unwrap();
    assert!(raw_remaining > 29.0 && raw_remaining <= 30.0);
}
