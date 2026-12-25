// @proves IB-03 M-06 SK-11

use std::num::NonZeroU16;

#[path = "support/image_admission.rs"]
mod image_admission;
#[cfg(feature = "database-contract-tests")]
#[path = "support/network_contracts.rs"]
mod network_contracts;

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground, CreationBackground,
        LeaseClaim, LeaseStatus, LeaseStore, MessageAdmission, NewSession, PreparedUserMessage,
        ProductSource, RunClaimStore, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore,
        RunIntakeStore, RunRowKind, ScheduledAdmissionStore, SessionAdmission,
        observe::ObserveStore,
    },
};
use rusqlite::{Connection, params};
use serde_json::json;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "contract-app",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};

/// The complete next-generation declaration every product input in this file
/// carries: the policy names the one catalogue entry.
fn declaration() -> serde_json::Map<String, serde_json::Value> {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

#[tokio::test]
async fn sqlite_isolates_admission_leases_and_opening_for_products_with_the_same_local_ids() {
    use sha2::{Digest, Sha256};

    const OTHER: ProductSource<'static> = ProductSource {
        product_id: "contract-other",
        ..PRODUCT
    };
    const SESSION: &str = "shared-session";
    const AGENT: &str = "shared-agent";
    const RUN: &str = "shared-run";
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let store = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let mut setup = Connection::open(&path).unwrap();
    let transaction = setup.transaction().unwrap();
    // Force a collision independently of the session ID generator.
    for product in [PRODUCT, OTHER] {
        transaction.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES (?1, ?1, 'fixture', '2026-01-01T00:00:00Z')",
            [product.product_id],
        ).unwrap();
        transaction.execute(
            "INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                                     folded_through, journal_head, rev, agent_rev, inbox_rev)
             VALUES (?1, ?2, ?3, 'created', 'idle', 1, 1, 1, 1, 0)",
            params![product.product_id, SESSION, AGENT],
        ).expect("different products can store the same local session and agent numbers");
        let content = json!({"product_id": product.product_id}).to_string();
        let digest = format!("{:x}", Sha256::digest(content.as_bytes()));
        transaction.execute(
            "INSERT INTO journal (product_id, session_id, agent_id, seq, type, occurred_at,
                                  format_version, content, content_digest)
             VALUES (?1, ?2, ?3, 1, 'session.created', 1, 3, ?4, ?5)",
            params![product.product_id, SESSION, AGENT, content, &digest[..16]],
        ).unwrap();
    }
    transaction.commit().unwrap();

    // The two products may use the same request number for different inputs:
    // a request number is only ever matched inside its own product.
    let config = declaration();
    for (product, body) in [(PRODUCT, "first product"), (OTHER, "second product")] {
        let (agent_id, scheduled) = store
            .submit_pending_message(PreparedUserMessage {
                product,
                session_id: SESSION,
                agent_id: "",
                request_id: "shared-input-number",
                body,
                title: None,
                config: &config,
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(agent_id, AGENT, "the main agent is located inside the write");
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
    }

    let LeaseClaim::Granted(first) = store.claim_lease(PRODUCT.product_id, SESSION, AGENT, "first").await.unwrap()
    else { panic!("first product must obtain its lease") };
    let LeaseClaim::Granted(second) = store.claim_lease(OTHER.product_id, SESSION, AGENT, "second").await.unwrap()
    else { panic!("second product must obtain an independent lease") };
    assert_ne!(first.token, second.token);
    assert!(store.release_lease(SESSION, AGENT, &first.token).await.unwrap());
    assert!(matches!(
        store.lease_status(SESSION, AGENT, &second.token).await.unwrap(),
        LeaseStatus::Held { .. }
    ));
    for (product, body) in [(PRODUCT, "first product"), (OTHER, "second product")] {
        let opening = store.session_timeline(product, SESSION, 10, None).await.unwrap().opening.unwrap();
        assert_eq!(opening.main_agent_id, AGENT);
        assert_eq!(opening.inbox.items.len(), 1);
        assert_eq!(opening.inbox.items[0].content, body);
    }
    let LeaseClaim::Granted(first) = store.claim_lease(PRODUCT.product_id, SESSION, AGENT, "first").await.unwrap()
    else { panic!("first product must be able to reclaim its released lease") };
    let mut executions = Vec::new();
    for (product, grant, question, answer) in [
        (PRODUCT, first, "first product", "first answer"),
        (OTHER, second, "second product", "second answer"),
    ] {
        let opened = store.open_run(SESSION, AGENT, RUN, &grant.token).await.unwrap().unwrap();
        assert_eq!(opened.snapshot.version.journal_seq, 3);
        assert_eq!(opened.snapshot.context.len(), 1);
        assert_eq!(opened.snapshot.context[0]["content"], question);
        executions.push((product, grant, opened.snapshot.version, answer));
    }
    for (product, grant, expected, answer) in &executions {
        let rows = [
            (RunRowKind::StepStarted, "shared-step", json!({})),
            (RunRowKind::ModelCall, "shared-answer", json!({
                "outcome": "completed", "attempts": 1, "retries": [],
                "message": {"role": "assistant", "tool_calls": [], "content": answer},
            })),
            (RunRowKind::StepEnded, "shared-end-step", json!({"outcome": "completed"})),
            (RunRowKind::RunEnded, "shared-end-run", json!({
                "outcome": "completed", "stop_reason": {"kind": "model_completed", "text": "Complete"},
            })),
        ].map(|(kind, source_key, content)| RunCommitRow {
            kind, source_key: source_key.into(), content: content.as_object().unwrap().clone(),
        });
        let commit = RunCommit {
            product_id: product.product_id, session_id: SESSION, agent_id: AGENT, run_id: RUN,
            lease: &grant.token, expected: *expected, rows: &rows,
        };
        let RunCommitOutcome::Committed { version, delta, .. } = store.commit_run(commit).await.unwrap()
        else { panic!("each product must commit independently") };
        assert_eq!(delta.first_seq.get(), 4);
        assert_eq!(version.journal_seq, 7);
        assert_eq!(store.lease_status(SESSION, AGENT, &grant.token).await.unwrap(), LeaseStatus::Lost);
        if product.product_id == PRODUCT.product_id {
            assert!(matches!(
                store.lease_status(SESSION, AGENT, &executions[1].1.token).await.unwrap(),
                LeaseStatus::Held { .. }
            ));
        }
        assert!(matches!(store.commit_run(commit).await.unwrap(), RunCommitOutcome::AlreadyCommitted { .. }));
        let page = store.session_timeline(*product, SESSION, 20, None).await.unwrap();
        let replies: Vec<_> = page.items.into_iter().map(|item| item.into_session_item())
            .filter(|item| item["kind"] == "assistant_message").map(|item| item["text"].clone()).collect();
        assert_eq!(replies, [json!(answer)]);
    }
    let target = ArchiveTarget { product: PRODUCT, session_id: SESSION };
    store.archive_current(ArchiveSession {
        target, retention_seconds: 60.0, close_active: true, holder: "archive-worker",
    }, "archive-store-contract").await.unwrap();
    assert!(store.session_timeline(PRODUCT, SESSION, 20, None).await.is_err());
    let page = store.session_timeline(OTHER, SESSION, 20, None).await.unwrap();
    assert_eq!(page.opening.unwrap().agent.summary.last_outcome.as_deref(), Some("completed"));
    store.restore_current(target, "restore-store-contract").await.unwrap();
    assert!(store.session_timeline(PRODUCT, SESSION, 20, None).await.unwrap().opening.is_some());
}

/// The admission contract every store answers through the current entry
/// points: `POST /sessions/create` and `POST /sessions/inputs/submit`.
async fn admission_contract<S>(first: &S, second: &S) -> String
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + ObserveStore,
{
    let creation = NewSession {
        product: PRODUCT,
        request_id: "contract-create",
        main_agent_id: "m",
        metadata: None,
    };
    let (first_reply, second_reply) = tokio::join!(
        first.create_session_current(creation, CreationBackground::default()),
        second.create_session_current(creation, CreationBackground::default())
    );
    let id = match (first_reply.unwrap(), second_reply.unwrap()) {
        (SessionAdmission::Created(id), SessionAdmission::AlreadyExists(same))
        | (SessionAdmission::AlreadyExists(same), SessionAdmission::Created(id)) => {
            assert_eq!(id, same);
            id
        }
        outcomes => panic!("expected one session and one repeat, got {outcomes:?}"),
    };
    let config = declaration();
    let message = PreparedUserMessage {
        product: PRODUCT,
        session_id: &id,
        // The public entry addresses the session: the main agent is located
        // inside the write transaction and returned.
        agent_id: "",
        request_id: "contract-message",
        body: "test input",
        title: None,
        config: &config,
        metadata: None,
    };
    let (agent_id, delivered) = first.submit_pending_message(message).await.unwrap();
    assert_eq!(agent_id, "m");
    let MessageAdmission::Delivered(receipt) = delivered.admission else {
        panic!("expected the first message delivery");
    };
    assert!(delivered.projection.is_some(), "a new delivery advances the documents");
    let (_, repeated) = second.submit_pending_message(message).await.unwrap();
    assert_eq!(repeated.admission, MessageAdmission::AlreadyDelivered(receipt));
    assert!(
        repeated.projection.is_none() && repeated.wake.is_none(),
        "a repeat of a queued input writes nothing and wakes nobody"
    );
    // A queued input keeps its request number: the same number with other
    // content is answered with the first input's receipt and the first input
    // stays the one queued. Nothing is delivered twice and nothing conflicts.
    let (_, other_body) = second
        .submit_pending_message(PreparedUserMessage { body: "different", ..message })
        .await
        .unwrap();
    assert_eq!(other_body.admission, MessageAdmission::AlreadyDelivered(receipt));
    assert!(other_body.projection.is_none());
    let mut other_config = config.clone();
    other_config.insert("declared".into(), json!(true));
    let (_, other_config) = second
        .submit_pending_message(PreparedUserMessage { config: &other_config, ..message })
        .await
        .unwrap();
    assert_eq!(other_config.admission, MessageAdmission::AlreadyDelivered(receipt));
    assert!(other_config.projection.is_none());
    // The first input is still the queued one, with its own body.
    let opening = first.session_timeline(PRODUCT, &id, 10, None).await.unwrap().opening.unwrap();
    assert_eq!(opening.inbox.items.len(), 1);
    assert_eq!(opening.inbox.items[0].request_id, "contract-message");
    assert_eq!(opening.inbox.items[0].content, "test input");
    id
}

async fn lease_contract(first: &impl LeaseStore, second: &impl LeaseStore, id: &str) {
    let (left, right) = tokio::join!(
        first.acquire_lease(id, "m", "a"),
        second.acquire_lease(id, "m", "b")
    );
    let initial = match (left.unwrap(), right.unwrap()) {
        (Some(grant), None) | (None, Some(grant)) => grant,
        outcomes => panic!("expected one held lease, got {outcomes:?}"),
    };
    assert!(initial.remaining_seconds > 0.0 && initial.remaining_seconds <= 30.0);
    assert!(matches!(
        first.renew_lease(id, "m", &initial.token).await.unwrap(),
        LeaseStatus::Held { .. }
    ));
    assert!(second.release_lease(id, "m", &initial.token).await.unwrap());
    let next = second.acquire_lease(id, "m", "b").await.unwrap().unwrap();
    assert_ne!(initial.token, next.token);
    assert_eq!(
        first.renew_lease(id, "m", &initial.token).await.unwrap(),
        LeaseStatus::Lost
    );
    assert!(!first.release_lease(id, "m", &initial.token).await.unwrap());
    assert!(matches!(
        second.lease_status(id, "m", &next.token).await.unwrap(),
        LeaseStatus::Held { .. }
    ));
}

// @scenario user-image-identity-policy@e8166d663b545062
// @scenario store-port-swap@4166a3762ab7b554
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_implements_the_shared_admission_and_lease_contracts() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let capacity = NonZeroU16::new(8).unwrap();
    let first = SqliteProvider::open(&path, capacity).await.unwrap();
    let setup = Connection::open(&path).unwrap();
    setup
        .execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
         VALUES (?1, ?1, 'fixture', '2026-01-01T00:00:00Z')",
            [PRODUCT.product_id],
        )
        .unwrap();
    let second = SqliteProvider::open(&path, capacity).await.unwrap();
    let id = admission_contract(&first, &second).await;
    lease_contract(&first, &second, &id).await;
    image_admission::image_contract(&first, &second, image_admission::Fixture::Sqlite(setup)).await;
}
