use std::{num::NonZeroU16, path::PathBuf};

use rusqlite::{
    Connection,
    hooks::{AuthAction, AuthContext, Authorization},
};
use serde_json::{Map, Value};

use super::SqliteProvider;
use crate::store::{
    ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground, CreationBackground,
    InboxReceipt, LeaseStore, LeaseToken, MessageAdmission, NewSession, NormalizedImage,
    PreparedUserMessage, ProductSource, RunIntakeStore, ScheduledAdmission, ScheduledAdmissionStore,
    SessionAdmission, StoreError, WakeTarget,
};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "fixture-product",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "m";

struct Fixture {
    provider: SqliteProvider,
    db_path: PathBuf,
    session_id: String,
    _dir: tempfile::TempDir,
}

impl Fixture {
    async fn open() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("admission.db");
        let provider = SqliteProvider::open(&db_path, NonZeroU16::MIN)
            .await
            .unwrap();
        Connection::open(&db_path)
            .unwrap()
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES (?1, 'fixture', 'fixture', 'fixture')",
                [PRODUCT.product_id],
            )
            .unwrap();
        let SessionAdmission::Created(session_id) = provider
            .create_session_current(
                NewSession {
                    product: PRODUCT,
                    request_id: "create",
                    main_agent_id: AGENT,
                    metadata: None,
                },
                CreationBackground::default(),
            )
            .await
            .unwrap()
        else {
            panic!("fixture session already exists");
        };
        Self {
            provider,
            db_path,
            session_id,
            _dir: dir,
        }
    }

    fn message<'a>(
        &'a self,
        request_id: &'a str,
        config: &'a Map<String, Value>,
    ) -> PreparedUserMessage<'a> {
        PreparedUserMessage {
            product: PRODUCT,
            session_id: &self.session_id,
            agent_id: AGENT,
            request_id,
            body: "fixture message",
            title: None,
            config,
            metadata: None,
        }
    }

    fn observer(&self) -> Connection {
        Connection::open(&self.db_path).unwrap()
    }

    fn target(&self) -> WakeTarget {
        WakeTarget {
            session_id: self.session_id.clone(),
            agent_id: AGENT.to_owned(),
            product_id: PRODUCT.product_id.to_owned(),
        }
    }
}

fn delivered(result: ScheduledAdmission, expected_wake: Option<WakeTarget>) -> InboxReceipt {
    assert_eq!(result.wake, expected_wake);
    assert!(result.projection.is_some());
    let MessageAdmission::Delivered(receipt) = result.admission else {
        panic!("expected a new delivery, got {:?}", result.admission);
    };
    receipt
}

// Pending product input (semantic/specs/05-sdk/contracts/next-design-schemas/sessions/input-receipt.schema.json).
// The request identity is only consulted against pending external product
// inputs. Once read or withdrawn, the same request_id becomes a new input
// with its own stable source key, so two real reads never share a journal row.
// ---------------------------------------------------------------------------

fn pending_rows(observer: &Connection, session_id: &str) -> Vec<(String, String, i64, i64)> {
    observer
        .prepare(
            "SELECT source_key, request_id, arrival, input_format FROM inbox
             WHERE session_id = ?1 AND agent_id = ?2 AND kind = 'user_message'
             ORDER BY arrival",
        )
        .unwrap()
        .query_map([session_id, AGENT], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Every next-generation source key is a random 128-bit identity in its own
/// namespace, never derived from the product's request_id.
fn assert_pending_key(key: &str, request_id: &str) {
    let hex = key.strip_prefix("product-input:").unwrap_or_else(|| panic!("{key} lacks the namespace"));
    assert_eq!(hex.len(), 32, "{key} is not a 128-bit identity");
    assert!(hex.bytes().all(|byte| byte.is_ascii_hexdigit()), "{key} is not hex");
    assert!(!key.contains(request_id), "{key} must not embed the request_id");
}

fn source_key_of(observer: &Connection, session_id: &str, request_id: &str) -> String {
    observer
        .query_row(
            "SELECT source_key FROM inbox
             WHERE session_id = ?1 AND agent_id = ?2 AND request_id = ?3",
            [session_id, AGENT, request_id],
            |row| row.get(0),
        )
        .unwrap()
}

fn input_source_keys(observer: &Connection, session_id: &str) -> Vec<Option<String>> {
    observer
        .prepare(
            "SELECT source_key FROM journal
             WHERE session_id = ?1 AND agent_id = ?2 AND type = 'input.received'
             ORDER BY seq",
        )
        .unwrap()
        .query_map([session_id, AGENT], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

async fn claim_and_open(provider: &SqliteProvider, session_id: &str, run_id: &str) -> LeaseToken {
    let token = provider
        .acquire_lease(session_id, AGENT, "pending-worker")
        .await
        .unwrap()
        .unwrap()
        .token;
    provider
        .open_run(session_id, AGENT, run_id, &token)
        .await
        .unwrap()
        .unwrap();
    token
}

#[tokio::test]
async fn pending_submit_locates_the_main_agent_and_ignores_the_request_agent_id() {
    let fixture = Fixture::open().await;
    let provider = &fixture.provider;
    let config = Map::new();
    let mut message = fixture.message("first", &config);
    // The entry point may not know the agent. A bogus agent_id must not matter.
    message.agent_id = "not-the-main-agent";

    let (main_agent, result) = provider.submit_pending_message(message).await.unwrap();
    assert_eq!(main_agent, AGENT);
    let receipt = delivered(result, Some(fixture.target()));
    let rows = pending_rows(&fixture.observer(), &fixture.session_id);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, "first");
    assert_eq!(rows[0].2, receipt.arrival);
    assert_eq!(rows[0].3, 2, "next-generation rows declare input_format = 2");
    assert_pending_key(&rows[0].0, "first");
}

#[tokio::test]
async fn pending_submit_with_the_same_request_id_keeps_the_first_pending_input() {
    let fixture = Fixture::open().await;
    let provider = &fixture.provider;
    let config = Map::new();
    let (main_agent, first) = provider
        .submit_pending_message(fixture.message("same", &config))
        .await
        .unwrap();
    assert_eq!(main_agent, AGENT);
    let receipt = delivered(first, Some(fixture.target()));

    // A different body under the same pending request_id does not replace the first.
    let mut different = fixture.message("same", &config);
    different.body = "a different body entirely";
    let mut observer = fixture.observer();
    let before: i64 = observer
        .query_row("SELECT rev FROM view_agent", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        provider.submit_pending_message(different).await.unwrap(),
        (
            AGENT.to_owned(),
            ScheduledAdmission {
                admission: MessageAdmission::AlreadyDelivered(receipt),
                wake: None,
                projection: None,
            }
        )
    );
    let rows = pending_rows(&observer, &fixture.session_id);
    assert_eq!(rows.len(), 1);
    let stored_body: String = observer
        .query_row(
            "SELECT body FROM inbox WHERE request_id = 'same'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored_body, "fixture message");
    let after: i64 = observer
        .query_row("SELECT rev FROM view_agent", [], |row| row.get(0))
        .unwrap();
    assert_eq!(before, after, "a kept duplicate must not bump any revision");
}

#[tokio::test]
async fn pending_submit_keeps_first_image_references_through_intake() {
    let fixture = Fixture::open().await;
    let provider = &fixture.provider;
    let config = serde_json::json!({
        "agent": {"model_policy": {"model_id": "fixture"}},
        "models": [{"id":"fixture", "provider":"openai-responses", "name":"fixture", "base_url":"https://model.example.com/v1"}],
        "permission": {"preset":"readonly"}
    }).as_object().unwrap().clone();
    let mut message = fixture.message("image", &config);
    message.body = "";
    let first = NormalizedImage {
        device_id: "local".into(),
        path: "media/first.png".into(),
        mime_type: "image/png".into(),
        filename: "first.png".into(),
        size: 42,
        tokens_estimated: Some(18),
    };
    let (_, admission) = provider
        .submit_pending_message_with_images(message, std::slice::from_ref(&first))
        .await
        .unwrap();
    let receipt = delivered(admission, Some(fixture.target()));
    let retry = NormalizedImage {
        path: "media/retry.png".into(),
        filename: "retry.png".into(),
        ..first.clone()
    };
    let (_, duplicate) = provider
        .submit_pending_message_with_images(message, &[retry])
        .await
        .unwrap();
    assert_eq!(duplicate.admission, MessageAdmission::AlreadyDelivered(receipt));

    let token = provider
        .acquire_lease(&fixture.session_id, AGENT, "pending-worker")
        .await.unwrap().unwrap().token;
    let opened = provider
        .open_run(&fixture.session_id, AGENT, "image-run", &token)
        .await.unwrap().unwrap();
    let accepted: Vec<_> = opened.snapshot.context.iter()
        .filter_map(|message| message.get("attachments"))
        .collect();
    assert_eq!(accepted, vec![&serde_json::json!([first])]);
}

#[tokio::test]
async fn pending_submit_after_withdrawal_admits_a_new_input_with_its_own_source_key() {
    let fixture = Fixture::open().await;
    let provider = &fixture.provider;
    let config = Map::new();
    let (_, first) = provider
        .submit_pending_message(fixture.message("again", &config))
        .await
        .unwrap();
    let receipt = delivered(first, Some(fixture.target()));
    let observer = fixture.observer();
    let first_key = source_key_of(&observer, &fixture.session_id, "again");
    assert_pending_key(&first_key, "again");
    assert!(input_source_keys(&observer, &fixture.session_id).is_empty());

    // Withdraw the pending row directly. The legacy withdrawal entry point keeps
    // its own `rq-` contract and is not the way to address a next-generation input.
    observer
        .execute(
            "DELETE FROM inbox WHERE session_id = ?1 AND agent_id = ?2 AND source_key = ?3",
            [&fixture.session_id, AGENT, first_key.as_str()],
        )
        .unwrap();
    assert!(pending_rows(&observer, &fixture.session_id).is_empty());

    let (_, second) = provider
        .submit_pending_message(fixture.message("again", &config))
        .await
        .unwrap();
    let second = delivered(second, Some(fixture.target()));
    assert!(second.arrival > receipt.arrival);
    let rows = pending_rows(&observer, &fixture.session_id);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, "again");
    assert_eq!(rows[0].2, second.arrival);
    let second_key = source_key_of(&observer, &fixture.session_id, "again");
    assert_pending_key(&second_key, "again");
    assert_ne!(first_key, second_key, "each real delivery gets its own stable key");
}

#[tokio::test]
async fn pending_submit_after_a_real_read_admits_a_new_input_and_both_reads_commit() {
    let fixture = Fixture::open().await;
    let provider = &fixture.provider;
    let config = serde_json::json!({
        "agent": {"model_policy": {"model_id": "fixture"}},
        "models": [{"id":"fixture", "provider":"openai-responses", "name":"fixture", "base_url":"https://model.example.com/v1"}],
        "permission": {"preset":"readonly"}
    }).as_object().unwrap().clone();
    let (_, first) = provider
        .submit_pending_message(fixture.message("twice", &config))
        .await
        .unwrap();
    let first = delivered(first, Some(fixture.target()));

    // Read #1 through the real lease + open_run path.
    let token = claim_and_open(provider, &fixture.session_id, "run-1").await;
    let observer = fixture.observer();
    let first_key = input_source_keys(&observer, &fixture.session_id)
        .into_iter()
        .next()
        .flatten()
        .expect("the first read commits an input.received fact");
    assert_pending_key(&first_key, "twice");
    assert!(pending_rows(&observer, &fixture.session_id).is_empty());

    // Same request_id again while the run is open: a new input with its own key.
    let (_, second) = provider
        .submit_pending_message(fixture.message("twice", &config))
        .await
        .unwrap();
    let second = delivered(second, None);
    assert!(second.arrival > first.arrival);
    let rows = pending_rows(&observer, &fixture.session_id);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, "twice");
    let second_key = source_key_of(&observer, &fixture.session_id, "twice");
    assert_ne!(first_key, second_key);

    // Read #2 through the real step-boundary intake. The second fact must not
    // collide with the first on journal_source_key.
    let intake = provider
        .intake_step(&fixture.session_id, AGENT, "run-1", &token)
        .await
        .unwrap();
    assert_eq!(intake.messages.len(), 1);
    assert_eq!(
        input_source_keys(&observer, &fixture.session_id),
        vec![Some(first_key), Some(second_key)]
    );
    let request_ids: Vec<String> = observer
        .prepare(
            "SELECT json_extract(content, '$.request_id') FROM journal
             WHERE session_id = ?1 AND agent_id = ?2 AND type = 'input.received'
             ORDER BY seq",
        )
        .unwrap()
        .query_map([&fixture.session_id, AGENT], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(request_ids, Vec::<String>::from(["twice".to_owned(), "twice".to_owned()]));
}

#[tokio::test]
async fn pending_submit_keeps_the_authorization_gates() {
    let fixture = Fixture::open().await;
    let provider = &fixture.provider;
    let config = Map::new();
    // A session in the same database that belongs to another product.
    let observer = fixture.observer();
    let foreign: String = observer
        .query_row(
            "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                     folded_through, rev, agent_rev, inbox_rev)
             VALUES ('s-foreign', 'm', 'another-product', 'created', 'idle', 1, 1, 1, 0)
             RETURNING session_id",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut forbidden = fixture.message("forbidden", &config);
    forbidden.session_id = foreign.as_str();
    assert!(matches!(
        provider.submit_pending_message(forbidden).await,
        Err(StoreError::Forbidden)
    ));
    // No main agent at all for this session.
    let mut stranger = fixture.message("stranger", &config);
    stranger.session_id = "s-does-not-exist";
    assert!(matches!(
        provider.submit_pending_message(stranger).await,
        Err(StoreError::AgentNotFound)
    ));
    // A stale product authorization version.
    let mut revoked = fixture.message("revoked", &config);
    revoked.product.product_auth_version = 2;
    assert!(matches!(
        provider.submit_pending_message(revoked).await,
        Err(StoreError::UnverifiedProduct)
    ));
    let archived = fixture.message("archived", &config);
    fixture
        .observer()
        .execute(
            "INSERT INTO archive_block (product_id, session_id, agent_id, packed_at, payload)
             VALUES (?1, ?2, ?3, 0, x'00')",
            rusqlite::params![archived.product.product_id, fixture.session_id, AGENT],
        )
        .unwrap();
    assert!(matches!(
        provider.submit_pending_message(archived).await,
        Err(StoreError::SessionArchived)
    ));
    // None of the rejected submissions left a row or moved a revision.
    assert!(pending_rows(&fixture.observer(), &fixture.session_id).is_empty());
    assert!(pending_rows(&fixture.observer(), &foreign).is_empty());
    let revision: i64 = fixture
        .observer()
        .query_row(
            "SELECT rev FROM view_agent WHERE session_id = ?1",
            [&fixture.session_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(revision, 1);
}

#[tokio::test]
async fn pending_submit_is_idempotent_across_a_lost_reply() {
    let fixture = Fixture::open().await;
    let provider = &fixture.provider;
    let config = Map::new();
    let message = fixture.message("retry", &config);
    let (_, first) = provider.submit_pending_message(message).await.unwrap();
    let receipt = delivered(first, Some(fixture.target()));
    // The caller retries the identical request after losing the reply.
    assert_eq!(
        provider.submit_pending_message(message).await.unwrap(),
        (
            AGENT.to_owned(),
            ScheduledAdmission {
                admission: MessageAdmission::AlreadyDelivered(receipt),
                wake: None,
                projection: None,
            }
        )
    );
    assert_eq!(pending_rows(&fixture.observer(), &fixture.session_id).len(), 1);
}

// ---------------------------------------------------------------------------
// Next-generation creation (`POST /sessions/create`,
// semantic/specs/05-sdk/contracts/next-design-schemas/sessions/create.schema.json "response and retries").
//
// The session ID is a fresh 128-bit identity per real creation; the request
// identity is matched only against a session's OWN creation fact. A session
// that still exists (hot, or archived with its payload) answers its request
// again. Once it is permanently deleted, the same request creates anew.
// ---------------------------------------------------------------------------

fn creation<'a>(request_id: &'a str, metadata: Option<&'a Map<String, Value>>) -> NewSession<'a> {
    NewSession {
        product: PRODUCT,
        request_id,
        main_agent_id: AGENT,
        metadata,
    }
}

fn creation_rows(observer: &Connection, session_id: &str) -> Vec<(i64, String, String)> {
    observer
        .prepare(
            "SELECT seq, type, source_key FROM journal
             WHERE session_id = ?1 AND agent_id = ?2 AND type = 'session.created' AND seq = 1",
        )
        .unwrap()
        .query_map([session_id, AGENT], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn current_session_id(value: &str) -> &str {
    let hex = value
        .strip_prefix("s-")
        .unwrap_or_else(|| panic!("{value} lacks the engine `s-` prefix"));
    assert_eq!(hex.len(), 32, "{value} is not a 128-bit identity");
    assert!(hex.bytes().all(|byte| byte.is_ascii_hexdigit()), "{value} is not hex");
    hex
}

async fn archive_target(provider: &SqliteProvider, session_id: &str, request_id: &str) {
    let target = ArchiveTarget {
        product: PRODUCT,
        session_id,
    };
    provider
        .archive_current(ArchiveSession {
            target,
            retention_seconds: 600.0,
            close_active: false,
            holder: "creation-fixture",
        }, request_id)
        .await
        .unwrap();
}

/// Archive, then clear the payload: the session is permanently deleted and
/// only its purge marker remains in `archive_block`.
async fn delete_permanently(provider: &SqliteProvider, session_id: &str) {
    archive_target(provider, session_id, "archive-for-permanent-delete").await;
    provider
        .delete_current(ArchiveTarget { product: PRODUCT, session_id }, true)
        .await
        .unwrap();
}

async fn forbid_creation_journal_reads(provider: &SqliteProvider, forbid: bool) {
    let mut store = provider.admissions.store.lock().await;
    let connection = store.connection_mut();
    connection.authorizer(Some(move |context: AuthContext<'_>| match context.action {
        AuthAction::Read { table_name: "journal", .. } if forbid && context.accessor.is_none() => {
            Authorization::Deny
        }
        _ => Authorization::Allow,
    })).unwrap();
    assert_eq!(
        connection.query_row("SELECT seq FROM journal LIMIT 1", [], |row| row.get::<_, i64>(0)).is_err(),
        forbid,
        "the admission connection must enforce the expected direct journal access"
    );
}

#[tokio::test]
async fn current_creation_retries_return_the_existing_session_and_compare_content() {
    let fixture = Fixture::open().await;
    let provider = &fixture.provider;
    forbid_creation_journal_reads(provider, true).await;
    let metadata = serde_json::json!({"source": "new-chat", "tags": ["a", "b"]})
        .as_object()
        .unwrap()
        .clone();
    let background = || {
        CreationBackground::new(vec![serde_json::json!({
            "role": "user", "content": "这个项目使用 Rust。"
        })])
        .unwrap()
    };

    let first = provider
        .create_session_current(creation("create-001", Some(&metadata)), background())
        .await
        .unwrap();
    let SessionAdmission::Created(id) = first else {
        panic!("a fresh request creates the session, got {first:?}");
    };
    current_session_id(&id);

    // Same request, same content: the same session, no second creation fact.
    assert_eq!(
        provider
            .create_session_current(creation("create-001", Some(&metadata)), background())
            .await
            .unwrap(),
        SessionAdmission::AlreadyExists(id.clone())
    );
    let observer = fixture.observer();
    assert_eq!(creation_rows(&observer, &id).len(), 1);

    // Same request, different metadata or background: conflict, nothing written.
    let changed = serde_json::json!({"source": "new-chat"}).as_object().unwrap().clone();
    assert!(matches!(
        provider
            .create_session_current(creation("create-001", Some(&changed)), background())
            .await,
        Err(StoreError::RequestConflict)
    ));
    assert!(matches!(
        provider
            .create_session_current(creation("create-001", Some(&metadata)), CreationBackground::default())
            .await,
        Err(StoreError::RequestConflict)
    ));
    let mains: i64 = observer
        .query_row(
            "SELECT count(*) FROM view_agent WHERE parent_agent_id IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(mains, 2, "only the fixture session and this one exist; a conflicting retry creates nothing");
}

#[tokio::test]
async fn current_creation_after_permanent_delete_allocates_a_new_session_id() {
    let fixture = Fixture::open().await;
    let provider = &fixture.provider;
    forbid_creation_journal_reads(provider, true).await;
    let retry = || creation("create-002", None);
    let SessionAdmission::Created(original) = provider
        .create_session_current(retry(), CreationBackground::default())
        .await
        .unwrap()
    else {
        panic!("the first request creates the session");
    };

    // While archived (payload still present) the session still exists, so the
    // same request answers with the same session instead of creating another,
    // and its content is still compared.
    forbid_creation_journal_reads(provider, false).await;
    archive_target(provider, &original, "archive-before-restore").await;
    forbid_creation_journal_reads(provider, true).await;
    assert_eq!(
        provider
            .create_session_current(retry(), CreationBackground::default())
            .await
            .unwrap(),
        SessionAdmission::AlreadyExists(original.clone())
    );
    assert!(matches!(
        provider
            .create_session_current(creation("create-002", Some(&Map::new())), CreationBackground::default())
            .await,
        Err(StoreError::RequestConflict)
    ));

    assert!(matches!(
        provider.create_session_current(
            NewSession { main_agent_id: "different-main", ..retry() },
            CreationBackground::default(),
        ).await,
        Err(StoreError::RequestConflict)
    ));

    // Unarchive carries the locator back; the retry still finds the session.
    forbid_creation_journal_reads(provider, false).await;
    provider
        .restore_current(ArchiveTarget { product: PRODUCT, session_id: &original }, "restore-creation-fixture")
        .await
        .unwrap();
    forbid_creation_journal_reads(provider, true).await;
    assert_eq!(
        provider
            .create_session_current(retry(), CreationBackground::default())
            .await
            .unwrap(),
        SessionAdmission::AlreadyExists(original.clone())
    );

    // Permanent deletion: the purge marker of the old ID stays.
    forbid_creation_journal_reads(provider, false).await;
    delete_permanently(provider, &original).await;
    forbid_creation_journal_reads(provider, true).await;
    let observer = fixture.observer();
    let marker: bool = observer
        .query_row(
            "SELECT payload IS NULL AND retention_until IS NULL FROM archive_block WHERE session_id = ?1",
            [&original],
            |row| row.get(0),
        )
        .unwrap();
    assert!(marker, "the purge marker of the old ID is kept");

    let SessionAdmission::Created(renewed) = provider
        .create_session_current(retry(), CreationBackground::default())
        .await
        .unwrap()
    else {
        panic!("after a permanent delete the same request is a new request");
    };
    assert_ne!(renewed, original, "a new session gets a new ID");
    current_session_id(&renewed);
    assert_eq!(creation_rows(&observer, &renewed).len(), 1);
    // The old ID remains fenced by its purge marker. A write to it is refused
    // before anything is written, and reads as "session unavailable" (the
    // next-generation contract returns the same result for a deleted session as
    // for an unknown one), not as "archived": nothing of it exists any more.
    let empty = Map::new();
    let mut stale = fixture.message("stale", &empty);
    stale.session_id = original.as_str();
    assert!(matches!(provider.submit_pending_message(stale).await, Err(StoreError::AgentNotFound)));
    let inbox: i64 = observer
        .query_row("SELECT count(*) FROM inbox", [], |row| row.get(0))
        .unwrap();
    assert_eq!(inbox, 0, "the refused stale write leaves nothing behind");
}

#[tokio::test]
async fn current_creation_ids_are_unique_and_request_ids_are_isolated_per_product() {
    let fixture = Fixture::open().await;
    let provider = &fixture.provider;
    let observer = fixture.observer();
    observer
        .execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('another-product', 'fixture', 'fixture', 'fixture')",
            [],
        )
        .unwrap();
    let mut ids = std::collections::HashSet::new();
    for request_id in ["a", "b", "c"] {
        let SessionAdmission::Created(id) = provider
            .create_session_current(creation(request_id, None), CreationBackground::default())
            .await
            .unwrap()
        else {
            panic!("each fresh request creates its own session");
        };
        assert!(ids.insert(id), "session IDs never repeat");
    }
    // The same request_id under another product is its own request.
    let other = NewSession {
        product: ProductSource { product_id: "another-product", ..PRODUCT },
        request_id: "a",
        main_agent_id: AGENT,
        metadata: None,
    };
    let SessionAdmission::Created(foreign) = provider
        .create_session_current(other, CreationBackground::default())
        .await
        .unwrap()
    else {
        panic!("another product creates its own session for the same request_id");
    };
    assert!(ids.insert(foreign), "request_ids are isolated per product");
    let mains: i64 = observer
        .query_row(
            "SELECT count(*) FROM view_agent WHERE parent_agent_id IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(mains, 5);
}

#[tokio::test]
async fn current_creation_keeps_the_authorization_gate() {
    let fixture = Fixture::open().await;
    let provider = &fixture.provider;
    let mut revoked = creation("revoked", None);
    revoked.product.product_auth_version = 2;
    assert!(matches!(
        provider
            .create_session_current(revoked, CreationBackground::default())
            .await,
        Err(StoreError::UnverifiedProduct)
    ));
    let mains: i64 = fixture
        .observer()
        .query_row(
            "SELECT count(*) FROM view_agent WHERE parent_agent_id IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(mains, 1, "only the fixture session exists; nothing was written");
}
