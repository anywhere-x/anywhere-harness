use std::{num::NonZeroU16, path::Path, sync::Barrier, thread};

use anywhere_engine_store::{
    providers::sqlite::{SqliteProvider, SqliteStore},
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground, CreationBackground, InboxReceipt,
        LeaseStore, MessageAdmission, NewSession, PreparedUserMessage, PendingCompactionConfig, PendingMessagePreflight, ProductSource,
        NormalizedImage, RunIntakeStore, ScheduledAdmission, ScheduledAdmissionStore, SessionAdmission,
        StoreError,
        observe::ObserveStore,
    },
};
use rusqlite::{Connection, OpenFlags, params};
use serde_json::{Map, Value};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "app-1",
    product_auth_version: 1,
    product_key_version: 2,
    expires_at: f64::MAX,
};
/// The pending-input identity contract covers product inputs only. A row in the
/// internal format (1) carries its own producer identity: the same product
/// `request_id` on a pending product input neither matches nor is matched by it.
#[tokio::test]
async fn pending_product_input_identity_never_matches_an_internal_format_row() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let (provider, session_id) = created(&path, session()).await;
    let config = Map::new();
    let fixture = Connection::open(&path).unwrap();
    fixture
        .execute(
            "INSERT INTO inbox (product_id, session_id, agent_id, source_key, kind, title, body, wake,
                                config, request_id, source_principal, input_format)
             VALUES (?1, ?2, 'm', 'internal:1', 'user_message', '', 'internal row', 1, '{}', 'same', '{}', 1)",
            params![PRODUCT.product_id, session_id],
        )
        .unwrap();
    let (_, result) = provider
        .submit_pending_message(PreparedUserMessage { request_id: "same", ..message(&session_id, &config) })
        .await
        .unwrap();
    let MessageAdmission::Delivered(receipt) = result.admission else {
        panic!("an internal-format row does not satisfy a product input, got {:?}", result.admission);
    };
    assert!(result.projection.is_some(), "the product input is a new delivery");
    let snapshot = provider.session_timeline(PRODUCT, &session_id, 20, None).await.unwrap().opening.unwrap();
    assert_eq!(snapshot.inbox.items.len(), 2, "the internal row is left in place");
    let pending: i64 = fixture
        .query_row(
            "SELECT count(*) FROM inbox WHERE request_id = 'same' AND input_format IN (2, 3, 4, 5, 6)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(pending, 1, "exactly one product input carries the request_id");
    let internal_arrival: i64 = fixture
        .query_row(
            "SELECT arrival FROM inbox WHERE source_key = 'internal:1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(receipt.arrival > internal_arrival, "the product input is admitted after the internal row");
    // The product input deduplicates against its own kind as before.
    let (_, repeated) = provider
        .submit_pending_message(PreparedUserMessage { request_id: "same", ..message(&session_id, &config) })
        .await
        .unwrap();
    assert_eq!(repeated.admission, MessageAdmission::AlreadyDelivered(receipt));
}

/// The preflight answers two questions for the product entry point: is this
/// `request_id` already queued, and what is the session's committed (sealed)
/// configuration. It only consults pending inputs; the committed view is the
/// declaration of the last input that changed the configuration, with the
/// engine's own format marker.
#[tokio::test]
async fn pending_message_preflight_checks_only_pending_inputs_and_reads_current_config() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let (provider, id) = created(&path, session()).await;
    async fn preflight(
        provider: &SqliteProvider,
        id: &str,
        product: ProductSource<'_>,
        request_id: &str,
    ) -> Result<PendingMessagePreflight, StoreError> {
        provider.pending_message_preflight(product, id, request_id).await
    }
    let original = declaration("original");
    let current = declaration("current");
    let request = message(&id, &original);
    let (_, receipt) = delivered(&provider, request).await;
    assert_eq!(
        preflight(&provider, &id, PRODUCT, request.request_id).await.unwrap(),
        PendingMessagePreflight::Pending,
    );
    assert!(matches!(
        preflight(&provider, &id, ProductSource { product_auth_version: 99, ..PRODUCT }, request.request_id).await,
        Err(StoreError::UnverifiedProduct)
    ));
    // Nothing is committed yet: a fresh session has no effective configuration.
    assert_eq!(
        preflight(&provider, &id, PRODUCT, "unseen").await.unwrap(),
        PendingMessagePreflight::Ready { agent_id: "m".into(), config: None },
    );

    // Reading the first input commits its declaration. `open_run` is the start
    // intake, so the input is consumed there and `intake_step` reads nothing more.
    let lease = provider.acquire_lease(&id, "m", "node").await.unwrap().unwrap().token;
    let opened = provider.open_run(&id, "m", "run", &lease).await.unwrap().unwrap();
    assert_eq!(opened.snapshot.context.len(), 1);
    assert!(!opened.snapshot.config.is_empty(), "the declaration is the Run's effective configuration");
    let committed = opened.snapshot.version;
    let step = provider.intake_step(&id, "m", "run", &lease).await.unwrap();
    assert_eq!(step.messages.len(), 0, "the start intake already consumed the input");
    assert_eq!(step.version, committed);
    assert!(receipt.received_at.is_finite());
    assert_eq!(
        preflight(&provider, &id, PRODUCT, request.request_id).await.unwrap(),
        PendingMessagePreflight::Ready { agent_id: "m".into(), config: Some(sealed(&original)) },
        "the read input commits exactly its own declaration",
    );
    // A second input changes the configuration when it is read, not before.
    let newer = PreparedUserMessage { request_id: "newer-config", config: &current, ..request };
    delivered(&provider, newer).await;
    assert_eq!(
        preflight(&provider, &id, PRODUCT, newer.request_id).await.unwrap(),
        PendingMessagePreflight::Pending,
    );
    assert_eq!(
        preflight(&provider, &id, PRODUCT, request.request_id).await.unwrap(),
        PendingMessagePreflight::Ready { agent_id: "m".into(), config: Some(sealed(&original)) },
        "a pending input never leaks into the committed view",
    );
    let read = provider.intake_step(&id, "m", "run", &lease).await.unwrap();
    assert_eq!(read.messages.len(), 1);
    assert_eq!(
        preflight(&provider, &id, PRODUCT, newer.request_id).await.unwrap(),
        PendingMessagePreflight::Ready { agent_id: "m".into(), config: Some(sealed(&current)) },
    );
    assert!(provider.release_lease(&id, "m", &lease).await.unwrap());
    assert_eq!(count(&read_only(&path), "SELECT count(*) FROM inbox"), 0);
}

/// The sealed configuration a next-generation input commits: its declaration
/// plus the engine's own format marker, compared as parsed views.
fn sealed(declaration: &Map<String, Value>) -> Map<String, Value> {
    let mut sealed = declaration.clone();
    sealed.insert("__input_format".into(), Value::from(2));
    sealed
}

fn session() -> NewSession<'static> {
    NewSession {
        product: PRODUCT,
        request_id: "R-1",
        main_agent_id: "m",
        metadata: None,
    }
}

/// The session ID of one real next-generation creation: a fresh 128-bit
/// identity, never derived from the product's request number.
fn assert_fresh_session_id(value: &str) {
    let hex = value
        .strip_prefix("s-")
        .unwrap_or_else(|| panic!("{value} lacks the engine `s-` prefix"));
    assert_eq!(hex.len(), 32, "{value} is not a 128-bit identity");
    assert!(hex.bytes().all(|byte| byte.is_ascii_hexdigit()), "{value} is not hex");
    assert_ne!(value, "s-c7a59f8a8dee62d9", "a fresh creation never reuses the legacy derived ID");
}

/// One catalogue entry that satisfies `catalog_config::resolve` when read.
fn catalogue_model(id: &str) -> Value {
    serde_json::json!({
        "id": id, "name": "fixture-model", "provider": "openai-responses",
        "base_url": "https://model.example.com/v1",
        "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": "opaque"}},
        "context_window_tokens": 64000, "max_tokens": 4096, "input_types": ["text/plain"],
    })
}

/// A complete next-generation declaration: the policy names the one catalogue
/// entry, so `resolve` derives the Runtime view (`model`) from it at intake.
fn declaration(model_id: &str) -> Map<String, Value> {
    serde_json::json!({
        "models": [catalogue_model(model_id)],
        "agent": {
            "name": "assistant", "label": "Fixture", "system_prompt": "Answer briefly.",
            "model_policy": {"model_id": model_id}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

#[tokio::test]
async fn pending_compaction_is_read_as_an_instruction_without_a_context_message() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let (provider, id) = created(&path, session()).await;
    // The Run starts on a real message with a complete declaration, so an
    // inherited compaction request has a configuration in force to inherit.
    delivered(&provider, message(&id, &declaration("fixture"))).await;
    let lease = provider.acquire_lease(&id, "m", "node").await.unwrap().unwrap().token;
    let opened = provider.open_run(&id, "m", "run", &lease).await.unwrap().unwrap();
    assert_eq!(opened.snapshot.context.len(), 1);
    let instruction = "first line\n  keep this spacing  ";
    provider
        .submit_pending_compaction(
            PreparedUserMessage { request_id: "compact", ..message(&id, &Map::new()) },
            PendingCompactionConfig::Inherited,
            Some(instruction),
        )
        .await
        .unwrap();
    let opening = provider.session_timeline(PRODUCT, &id, 20, None).await.unwrap().opening.unwrap();
    assert_eq!(opening.inbox.items.len(), 1);
    assert_eq!(opening.inbox.items[0].request_id, "compact");
    assert_eq!(opening.inbox.items[0].kind, "compact");
    assert_eq!(opening.inbox.items[0].content, instruction);

    let receipt = provider.intake_step(&id, "m", "run", &lease).await.unwrap();
    assert!(receipt.messages.is_empty());
    assert!(receipt.config.is_none(), "an inherited compaction changes no configuration");
    let observer = read_only(&path);
    let (run, content, key): (String, String, String) = observer.query_row(
        "SELECT run_id, content, source_key FROM journal WHERE session_id = ?1 AND seq = ?2 AND type = 'input.received'",
        params![id, i64::try_from(receipt.intent_through.unwrap()).unwrap()],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    assert_eq!(run, "run");
    let content: Value = serde_json::from_str(&content).unwrap();
    assert_eq!(content["request_id"], "compact");
    assert_eq!(content["input"], serde_json::json!({"kind":"compact", "instruction":instruction}));
    assert!(content.get("messages").is_none());
    assert_pending_key(&key, "compact");
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 0);
}

fn config(raw: &str) -> Map<String, Value> {
    serde_json::from_str(raw).unwrap()
}
/// The public entry point addresses the session, not an agent: `agent_id` is
/// empty and the main agent is located inside the write transaction.
fn message<'a>(session_id: &'a str, prepared: &'a Map<String, Value>) -> PreparedUserMessage<'a> {
    PreparedUserMessage {
        product: PRODUCT,
        session_id,
        agent_id: "",
        request_id: "input-1",
        body: "test input",
        title: None,
        config: prepared,
        metadata: None,
    }
}

/// One real next-generation delivery: a random 128-bit identity in its own
/// namespace, never derived from the product's `request_id`.
fn assert_pending_key(key: &str, request_id: &str) {
    let hex = key.strip_prefix("product-input:").unwrap_or_else(|| panic!("{key} lacks the namespace"));
    assert_eq!(hex.len(), 32, "{key} is not a 128-bit identity");
    assert!(hex.bytes().all(|byte| byte.is_ascii_hexdigit()), "{key} is not hex");
    assert!(!key.contains(request_id), "{key} must not embed the request_id");
}

fn count(connection: &Connection, query: &str) -> i64 {
    connection.query_row(query, [], |row| row.get(0)).unwrap()
}

fn read_only(path: &Path) -> Connection {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

fn open_fixture(path: &Path) -> SqliteStore {
    let store = SqliteStore::open(path).unwrap();
    let fixture = Connection::open(path).unwrap();
    for id in [PRODUCT.product_id, "another-product"] {
        fixture
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at, product_key_version)
             VALUES (?1, ?1, 'fixture', '2026-01-01T00:00:00Z', 2)",
                [id],
            )
            .unwrap();
    }
    store
}

/// Open the fixture through the current entry and create the session the way
/// `POST /sessions/create` does. Returns the provider and the new session ID.
async fn created(path: &Path, request: NewSession<'_>) -> (SqliteProvider, String) {
    let provider = SqliteProvider::open(path, NonZeroU16::MIN).await.unwrap();
    let SessionAdmission::Created(id) = provider
        .create_session_current(request, CreationBackground::default())
        .await
        .unwrap()
    else {
        panic!("expected a new session");
    };
    assert_fresh_session_id(&id);
    (provider, id)
}

/// The current `POST /sessions/inputs/submit` store call for a message that
/// carries a complete configuration declaration.
async fn submit(provider: &SqliteProvider, request: PreparedUserMessage<'_>) -> (String, ScheduledAdmission) {
    provider.submit_pending_message(request).await.unwrap()
}

/// Submit through the current entry and return the receipt of a new delivery.
async fn delivered(provider: &SqliteProvider, request: PreparedUserMessage<'_>) -> (String, InboxReceipt) {
    let (agent, scheduled) = submit(provider, request).await;
    let MessageAdmission::Delivered(receipt) = scheduled.admission else {
        panic!("expected a new delivery, got {:?}", scheduled.admission);
    };
    (agent, receipt)
}

#[tokio::test]
async fn pending_compaction_preserves_the_first_request_and_exact_instruction() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let (provider, id) = created(&path, session()).await;
    let empty = Map::new();
    let request = PreparedUserMessage {
        agent_id: "ignored",
        request_id: "compact-first",
        body: "",
        ..message(&id, &empty)
    };
    let (agent, first) = provider
        .submit_pending_compaction(request, PendingCompactionConfig::Inherited, Some(""))
        .await
        .unwrap();
    assert_eq!(agent, "m");
    let MessageAdmission::Delivered(receipt) = first.admission else {
        panic!("expected new admission");
    };
    assert!(first.wake.is_some());
    assert!(first.projection.is_some());
    let (_, duplicate) = provider
        .submit_pending_compaction(request, PendingCompactionConfig::Inherited, Some("replacement"))
        .await
        .unwrap();
    assert_eq!(duplicate.admission, MessageAdmission::AlreadyDelivered(receipt));
    assert!(duplicate.wake.is_none());
    assert!(duplicate.projection.is_none());
    for (request_id, mode, instruction) in [
        ("compact-full", PendingCompactionConfig::Config, None),
        ("compact-patch", PendingCompactionConfig::Patch(&empty), Some("保留首行\n  末行  ")),
    ] {
        provider
            .submit_pending_compaction(PreparedUserMessage { request_id, ..request }, mode, instruction)
            .await
            .unwrap();
    }
    let observer = read_only(&path);
    let mut statement = observer.prepare(
        "SELECT request_id, input_format, compaction_intent, into_model_input, body, source_key
         FROM inbox WHERE session_id = ?1 AND agent_id = 'm' ORDER BY arrival",
    ).unwrap();
    let mut rows = statement.query([&id]).unwrap();
    for (id, format, input) in [
        ("compact-first", 4, serde_json::json!({"kind":"compact", "instruction":""})),
        ("compact-full", 2, serde_json::json!({"kind":"compact"})),
        ("compact-patch", 3, serde_json::json!({"kind":"compact", "instruction":"保留首行\n  末行  "})),
    ] {
        let row = rows.next().unwrap().unwrap();
        assert_eq!(row.get::<_, String>(0).unwrap(), id);
        assert_eq!(row.get::<_, i64>(1).unwrap(), format);
        assert!(row.get::<_, bool>(2).unwrap());
        assert!(!row.get::<_, bool>(3).unwrap());
        let body: String = row.get(4).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&body).unwrap(), input);
        assert_pending_key(&row.get::<_, String>(5).unwrap(), id);
    }
    assert!(rows.next().unwrap().is_none());
}

// @scenario session-metadata@429f1bb77eec946e
// @scenario message-metadata@2bcd7a2ebb0ad66a
#[tokio::test]
async fn reopening_keeps_one_session_one_pending_request_and_the_original_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let attributes = config(r#"{"tags":["test"]}"#);
    let creation = NewSession {
        metadata: Some(&attributes),
        ..session()
    };
    let (store, id) = created(&path, creation).await;
    let observer = read_only(&path);
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 0);
    assert_eq!(count(&observer, "SELECT count(*) FROM view_agent WHERE status = 'idle'"), 1);
    // The creation fact keeps the product's request number as its own source key.
    assert_eq!(
        count(
            &observer,
            "SELECT count(*) FROM journal WHERE type = 'session.created' AND seq = 1 AND source_key = 'create-R-1'"
        ),
        1
    );
    assert_eq!(count(&observer, "PRAGMA auto_vacuum"), 2);
    drop(observer);

    let prepared = declaration("test-model");
    let reordered = reordered(&prepared);
    let input_metadata = config(r#"{"trace":{"two":2,"one":1}}"#);
    let request = PreparedUserMessage {
        metadata: Some(&input_metadata),
        ..message(&id, &prepared)
    };
    let (_, receipt) = delivered(&store, request).await;
    assert!(receipt.received_at.is_finite() && receipt.received_at > 0.0);
    drop(store);

    // Reopen: the same creation request answers with the same session, and the
    // still-queued input keeps its first receipt under an equal (re-ordered) declaration.
    let reopened = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    assert_eq!(
        reopened.create_session_current(creation, CreationBackground::default()).await.unwrap(),
        SessionAdmission::AlreadyExists(id.clone())
    );
    assert_eq!(
        reopened
            .submit_pending_message(PreparedUserMessage { config: &reordered, ..request })
            .await
            .unwrap()
            .1
            .admission,
        MessageAdmission::AlreadyDelivered(receipt)
    );
    let observer = read_only(&path);
    assert_eq!(count(&observer, "SELECT count(*) FROM journal"), 1);
    assert_eq!(
        count(
            &observer,
            "SELECT count(*) FROM inbox WHERE request_id = 'input-1' AND kind = 'user_message' AND wake = 1"
        ),
        1
    );
    // The receipt time lives on the inbox row itself: one row, one time, no
    // separate receipt table to stay in step with it.
    let persisted: (String, String, String, f64, i64, String) = observer
        .query_row(
            "SELECT body, config, metadata, received_at,
                    (SELECT count(*) FROM inbox WHERE received_at IS NULL), source_key
             FROM inbox",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
        )
        .unwrap();
    assert_eq!(persisted.3, receipt.received_at);
    assert_eq!(persisted.4, 0);
    // A new creation that did not create anything leaves the agent document alone.
    assert_eq!(count(&observer, "SELECT rev FROM view_agent"), 2);
    assert_eq!(count(&observer, "SELECT agent_rev FROM view_agent"), 2);
    assert_eq!(count(&observer, "SELECT inbox_rev FROM view_agent"), 2);
    assert_eq!(persisted.0, "test input");
    assert_eq!(config(&persisted.1), prepared, "the declaration is stored as declared");
    assert_eq!(config(&persisted.2), input_metadata);
    assert_pending_key(&persisted.5, "input-1");
}

/// The same object with every key order reversed, so an equal declaration is
/// compared by value and not by serialization order.
fn reordered(value: &Map<String, Value>) -> Map<String, Value> {
    let mut keys: Vec<String> = value.keys().cloned().collect();
    keys.reverse();
    Map::from_iter(keys.into_iter().map(|key| {
        let inner = value[&key].clone();
        (key, inner)
    }))
}

// @scenario message-metadata@2bcd7a2ebb0ad66a
#[tokio::test]
async fn a_used_key_rejects_content_changes_and_the_write_checks_product_ownership() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let (provider, id) = created(&path, session()).await;
    let empty_metadata = Map::new();
    // A creation request number is bound to its content: a changed main agent or
    // metadata is the same request with different content, which conflicts.
    for changed in [
        NewSession { main_agent_id: "other", ..session() },
        NewSession { metadata: Some(&empty_metadata), ..session() },
    ] {
        assert!(matches!(
            provider.create_session_current(changed, CreationBackground::default()).await,
            Err(StoreError::RequestConflict)
        ));
    }
    let prepared = declaration("same");
    let changed_config = declaration("different");
    let request = message(&id, &prepared);
    assert!(matches!(
        provider
            .submit_pending_message(PreparedUserMessage {
                product: ProductSource { product_id: "another-product", ..PRODUCT },
                ..request
            })
            .await,
        Err(StoreError::Forbidden)
    ));
    assert!(matches!(
        provider.submit_pending_message(PreparedUserMessage { session_id: "s-does-not-exist", ..request }).await,
        Err(StoreError::AgentNotFound)
    ));
    let (_, receipt) = delivered(&provider, request).await;
    let observer = read_only(&path);
    let revision = count(&observer, "SELECT rev FROM view_agent");
    // While the input is still queued, its request number answers with the first
    // receipt whatever the retry carries: the first input is kept, nothing is
    // re-delivered, and no second message is produced.
    for changed in [
        PreparedUserMessage { body: "different", ..request },
        PreparedUserMessage { config: &changed_config, ..request },
        PreparedUserMessage { metadata: Some(&empty_metadata), ..request },
    ] {
        assert_eq!(
            provider.submit_pending_message(changed).await.unwrap().1.admission,
            MessageAdmission::AlreadyDelivered(receipt)
        );
    }
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 1);
    assert_eq!(count(&observer, "SELECT rev FROM view_agent"), revision, "a kept duplicate bumps nothing");
    let stored: String = observer
        .query_row("SELECT body FROM inbox WHERE request_id = 'input-1'", [], |row| row.get(0))
        .unwrap();
    assert_eq!(stored, "test input", "the first input is kept verbatim");
    let stored: String = observer
        .query_row("SELECT config FROM inbox WHERE request_id = 'input-1'", [], |row| row.get(0))
        .unwrap();
    assert_eq!(config(&stored), prepared);
}

// @proves RQ-01 SK-03
// @scenario inbox-races@343c43aef07d87e4
#[tokio::test]
async fn a_pending_request_id_keeps_the_first_admission_whatever_the_retry_carries() {
    // RQ-01, SK-03: product input is deduplicated by session while it is
    // pending, and the same id returns the original admission result *and
    // keeps the content of the first admission*. The pending request number
    // is an idempotency key, not a content fingerprint: a retry that differs
    // in body, configuration, metadata, attachments or compaction intent is
    // answered with the first receipt and changes nothing. ("The same id with
    // different content is refused" belongs to the request numbers that name
    // one durable fact: session creation, SK-01, and rewind, RW-09.)
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let (provider, id) = created(&path, session()).await;
    let prepared = declaration("same");
    let request = message(&id, &prepared);
    let (agent, receipt) = delivered(&provider, request).await;
    assert_eq!(agent, "m");
    let observer = read_only(&path);
    let revision = count(&observer, "SELECT rev FROM view_agent");
    let metadata = serde_json::json!({"trace": {"step": [2, 1]}, "tags": []});
    let image = NormalizedImage {
        device_id: "test-device".into(),
        path: format!("/fixture/media/{:0>64x}.png", 0),
        mime_type: "image/png".into(),
        filename: "user-image-0.png".into(),
        size: 1_024,
        tokens_estimated: Some(64),
    };
    // Same content: the original receipt.
    let (_, same) = submit(&provider, message(&id, &prepared)).await;
    assert_eq!(same.admission, MessageAdmission::AlreadyDelivered(receipt));
    // Different body.
    let (_, changed) = submit(&provider, PreparedUserMessage { body: "different", ..request }).await;
    assert_eq!(changed.admission, MessageAdmission::AlreadyDelivered(receipt), "body");
    // Different title.
    let (_, changed) = submit(&provider, PreparedUserMessage { title: Some("different"), ..request }).await;
    assert_eq!(changed.admission, MessageAdmission::AlreadyDelivered(receipt), "title");
    // Different configuration.
    let (_, changed) = submit(
        &provider,
        PreparedUserMessage { config: &declaration("different"), ..request },
    )
    .await;
    assert_eq!(changed.admission, MessageAdmission::AlreadyDelivered(receipt), "config");
    // Different metadata.
    let (_, changed) = submit(
        &provider,
        PreparedUserMessage { metadata: metadata.as_object(), ..request },
    )
    .await;
    assert_eq!(changed.admission, MessageAdmission::AlreadyDelivered(receipt), "metadata");
    // Different attachments.
    let (_, scheduled) = provider
        .submit_pending_message_with_images(request, &[image])
        .await
        .unwrap();
    assert_eq!(scheduled.admission, MessageAdmission::AlreadyDelivered(receipt), "attachments");
    // A different input kind under the same id: a compaction instruction.
    let (_, scheduled) = provider
        .submit_pending_compaction(request, PendingCompactionConfig::Inherited, Some("keep"))
        .await
        .unwrap();
    assert_eq!(scheduled.admission, MessageAdmission::AlreadyDelivered(receipt), "compaction_intent");
    // The inbox still holds exactly the first admission, verbatim.
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 1);
    assert_eq!(count(&observer, "SELECT rev FROM view_agent"), revision, "a kept duplicate bumps nothing");
    let stored: (String, String, Option<String>, Option<String>) = observer
        .query_row(
            "SELECT body, config, metadata, attachments FROM inbox WHERE request_id = 'input-1'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(stored.0, "test input");
    assert_eq!(config(&stored.1), prepared);
    assert_eq!(stored.2, None, "the first admission carried no metadata");
    assert_eq!(stored.3, None, "the first admission carried no attachments");
    assert_eq!(
        count(&observer, "SELECT count(*) FROM inbox WHERE compaction_intent = 1"),
        0
    );
}

#[tokio::test]
async fn independent_connections_admit_the_same_key_once() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let (first, id) = created(&path, session()).await;
    let second = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    let prepared = declaration("fixture");
    let request = message(&id, &prepared);
    // Two independent connections race the same request number.
    let (left, right) = tokio::join!(first.submit_pending_message(request), second.submit_pending_message(request));
    let results = [left.unwrap().1.admission, right.unwrap().1.admission];
    let (delivered, repeated) = match results {
        [MessageAdmission::Delivered(delivered), MessageAdmission::AlreadyDelivered(repeated)]
        | [MessageAdmission::AlreadyDelivered(repeated), MessageAdmission::Delivered(delivered)] => (delivered, repeated),
        _ => panic!("one writer and one repeat required, got {results:?}"),
    };
    assert_eq!(delivered, repeated);
    assert_eq!(count(&read_only(&path), "SELECT count(*) FROM inbox"), 1);
}

#[tokio::test]
async fn a_view_failure_rolls_back_the_admission_and_receipt_together() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let (provider, id) = created(&path, session()).await;
    let fault = Connection::open(&path).unwrap();
    fault
        .execute_batch(
            "CREATE TRIGGER fail_inbox_revision BEFORE UPDATE OF inbox_rev ON view_agent BEGIN
            SELECT RAISE(ABORT, 'injected projection failure');
        END;",
        )
        .unwrap();
    let prepared = Map::new();
    let request = message(&id, &prepared);
    assert!(matches!(provider.submit_pending_message(request).await, Err(StoreError::Backend(_))));
    assert_eq!(count(&fault, "SELECT count(*) FROM inbox"), 0);
    assert_eq!(count(&fault, "SELECT rev FROM view_agent"), 1);
    fault.execute_batch("DROP TRIGGER fail_inbox_revision").unwrap();
    let MessageAdmission::Delivered(_) = provider.submit_pending_message(request).await.unwrap().1.admission else {
        panic!("the same request is admitted once the projection accepts it");
    };
    assert_eq!(count(&fault, "SELECT count(*) FROM inbox"), 1);
}

// @scenario source-principal-propagation@76fcd1a1c40f9486
// @scenario product-tenant-subject-boundary@3cdd957c5378aac2
#[tokio::test]
async fn revocation_fences_new_admission_and_preserves_the_original_provenance() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let (provider, id) = created(&path, session()).await;
    let prepared = Map::new();
    let request = message(&id, &prepared);
    let (_, receipt) = delivered(&provider, request).await;
    let fixture = Connection::open(&path).unwrap();
    let expired = ProductSource {
        expires_at: fixture.query_row("SELECT unixepoch('subsec')", [], |row| row.get(0)).unwrap(),
        ..PRODUCT
    };
    // An expired credential fences both creation and admission.
    assert!(matches!(
        provider
            .create_session_current(NewSession { product: expired, ..session() }, CreationBackground::default())
            .await,
        Err(StoreError::UnverifiedProduct)
    ));
    assert!(matches!(
        provider.submit_pending_message(PreparedUserMessage { product: expired, ..request }).await,
        Err(StoreError::UnverifiedProduct)
    ));
    fixture
        .execute("UPDATE products SET product_key_version = 3 WHERE id = ?1", [PRODUCT.product_id])
        .unwrap();

    // The old key version is no longer current.
    assert!(matches!(
        provider.create_session_current(session(), CreationBackground::default()).await,
        Err(StoreError::UnverifiedProduct)
    ));
    assert!(matches!(provider.submit_pending_message(request).await, Err(StoreError::UnverifiedProduct)));
    let rotated = ProductSource { product_key_version: 3, ..PRODUCT };
    // The same creation request under the rotated key still answers with its session.
    assert_eq!(
        provider
            .create_session_current(NewSession { product: rotated, ..session() }, CreationBackground::default())
            .await
            .unwrap(),
        SessionAdmission::AlreadyExists(id.clone())
    );
    // The already-accepted input keeps the provenance it was admitted under.
    let source: String = fixture
        .query_row("SELECT source_principal FROM inbox", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        config(&source),
        config(r#"{"product_id":"app-1","product_auth_version":"1","product_key_version":"2"}"#)
    );
    fixture
        .execute("UPDATE products SET status = 'disabled' WHERE id = ?1", [PRODUCT.product_id])
        .unwrap();
    assert!(matches!(
        provider
            .create_session_current(NewSession { product: rotated, ..session() }, CreationBackground::default())
            .await,
        Err(StoreError::UnverifiedProduct)
    ));
    assert_eq!(count(&fixture, "SELECT count(*) FROM journal"), 1);
    assert_eq!(count(&fixture, "SELECT count(*) FROM inbox"), 1);
    assert!(receipt.received_at.is_finite());
}

// @scenario purged-session-rejects-reuse@a56e125d6bc3b518
#[tokio::test]
async fn authorization_precedes_writing_and_a_purged_session_refuses_reuse() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let (provider, id) = created(&path, session()).await;
    let prepared = declaration("fixture");
    let request = message(&id, &prepared);
    // Every authorization gate is checked before anything is written: an
    // expired, foreign or unknown target leaves no inbox row behind.
    assert!(matches!(
        provider
            .submit_pending_message(PreparedUserMessage {
                product: ProductSource { expires_at: 0.0, ..PRODUCT },
                ..request
            })
            .await,
        Err(StoreError::UnverifiedProduct)
    ));
    assert!(matches!(
        provider
            .submit_pending_message(PreparedUserMessage {
                product: ProductSource { product_id: "another-product", ..PRODUCT },
                ..request
            })
            .await,
        Err(StoreError::Forbidden)
    ));
    assert!(matches!(
        provider
            .submit_pending_message(PreparedUserMessage { session_id: "s-does-not-exist", ..request })
            .await,
        Err(StoreError::AgentNotFound)
    ));
    let fixture = Connection::open(&path).unwrap();
    assert_eq!(count(&fixture, "SELECT count(*) FROM inbox"), 0);

    // Archive for real: the online agent row is replaced by an archived block
    // that still retains its payload, so the session exists but admits nothing.
    provider
        .archive_current(ArchiveSession {
            target: ArchiveTarget { product: PRODUCT, session_id: &id },
            retention_seconds: 600.0,
            close_active: false,
            holder: "purge-marker-fixture",
        }, "archive-before-purge")
        .await
        .unwrap();
    let retained: bool = fixture
        .query_row("SELECT payload IS NOT NULL FROM archive_block WHERE session_id = ?1", [&id], |row| row.get(0))
        .unwrap();
    assert!(retained, "the archived block retains its payload");
    assert!(matches!(provider.submit_pending_message(request).await, Err(StoreError::SessionArchived)));
    assert_eq!(count(&fixture, "SELECT count(*) FROM inbox"), 0);

    // The purge marker outlives the session: the ID answers as unknown and the
    // same creation request allocates a new session instead of reusing it (AR-05).
    provider
        .delete_current(ArchiveTarget { product: PRODUCT, session_id: &id }, true)
        .await
        .unwrap();
    assert!(matches!(provider.submit_pending_message(request).await, Err(StoreError::AgentNotFound)));
    let SessionAdmission::Created(renewed) = provider
        .create_session_current(session(), CreationBackground::default())
        .await
        .unwrap()
    else {
        panic!("after a permanent purge the same request is a new request");
    };
    assert_ne!(renewed, id, "a new session gets a new ID");
    assert_fresh_session_id(&renewed);
    let marker: bool = fixture
        .query_row(
            "SELECT payload IS NULL AND retention_until IS NULL FROM archive_block WHERE session_id = ?1",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert!(marker, "the purge marker of the old ID is kept");
    let leftover: i64 = fixture
        .query_row("SELECT count(*) FROM inbox WHERE session_id = ?1", [&id], |row| row.get(0))
        .unwrap();
    assert_eq!(leftover, 0, "the refused writes leave nothing behind");
    let remaining: i64 = fixture
        .query_row(
            "SELECT count(*) FROM view_agent WHERE session_id = ?1 AND parent_agent_id IS NULL",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(remaining, 0, "nothing of the purged session exists any more");
}

/// The preflight reports the session's committed (sealed) configuration and
/// whether this request is queued. Pending inputs are kept apart from it: a
/// queued declaration never shows through before it is read, and the preflight
/// itself writes nothing.
#[tokio::test]
async fn preflight_keeps_the_effective_sealed_config_separate_from_pending_inputs() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let (provider, id) = created(&path, session()).await;
    async fn preflight(
        provider: &SqliteProvider,
        id: &str,
        product: ProductSource<'_>,
        request_id: &str,
    ) -> Result<PendingMessagePreflight, StoreError> {
        provider.pending_message_preflight(product, id, request_id).await
    }
    assert_eq!(
        preflight(&provider, &id, PRODUCT, "unseen").await.unwrap(),
        PendingMessagePreflight::Ready { agent_id: "m".into(), config: None },
    );

    // Sealed envelopes are opaque to the store: the same key with a different
    // ciphertext is a different configuration, compared by its parsed view.
    let baseline = declaration_with("fixture", true, "AQ");
    let original = declaration_with("original", true, "Ag");
    let latest = declaration_with("latest", false, "Aw");
    delivered(&provider, message(&id, &baseline)).await;
    let lease = provider.acquire_lease(&id, "m", "node").await.unwrap().unwrap().token;
    let opened = provider.open_run(&id, "m", "run", &lease).await.unwrap().unwrap();
    assert_eq!(opened.snapshot.context.len(), 1);
    assert_eq!(
        preflight(&provider, &id, PRODUCT, "input-1").await.unwrap(),
        PendingMessagePreflight::Ready { agent_id: "m".into(), config: Some(sealed(&baseline)) },
        "the read input commits exactly its own declaration",
    );
    let input = PreparedUserMessage { request_id: "original", ..message(&id, &original) };
    let (_, receipt) = delivered(&provider, input).await;
    assert_eq!(
        preflight(&provider, &id, PRODUCT, input.request_id).await.unwrap(),
        PendingMessagePreflight::Pending,
    );
    assert_eq!(
        preflight(&provider, &id, PRODUCT, "unseen").await.unwrap(),
        PendingMessagePreflight::Ready { agent_id: "m".into(), config: Some(sealed(&baseline)) },
        "the queued declaration does not show through before it is read",
    );
    assert!(matches!(
        preflight(&provider, &id, ProductSource { product_id: "another-product", ..PRODUCT }, input.request_id).await,
        Err(StoreError::Forbidden)
    ));

    // A new number queues beside the pending one; a same-number retry keeps the
    // first. Neither moves the committed view, and the preflight writes nothing.
    delivered(&provider, PreparedUserMessage { request_id: "latest", ..message(&id, &latest) }).await;
    assert_eq!(
        provider.submit_pending_message(input).await.unwrap().1.admission,
        MessageAdmission::AlreadyDelivered(receipt),
    );
    let observer = read_only(&path);
    let revision = count(&observer, "SELECT rev FROM view_agent");
    let journal_count = count(&observer, "SELECT count(*) FROM journal");
    assert_eq!(
        preflight(&provider, &id, PRODUCT, input.request_id).await.unwrap(),
        PendingMessagePreflight::Pending,
    );
    assert_eq!(
        preflight(&provider, &id, PRODUCT, "latest").await.unwrap(),
        PendingMessagePreflight::Pending,
    );
    assert_eq!(
        preflight(&provider, &id, PRODUCT, "unseen").await.unwrap(),
        PendingMessagePreflight::Ready { agent_id: "m".into(), config: Some(sealed(&baseline)) },
    );
    assert!(matches!(
        preflight(&provider, &id, ProductSource { expires_at: 0.0, ..PRODUCT }, input.request_id).await,
        Err(StoreError::UnverifiedProduct)
    ));
    assert_eq!(count(&observer, "SELECT rev FROM view_agent"), revision, "the preflight writes nothing");
    assert_eq!(count(&observer, "SELECT count(*) FROM journal"), journal_count);

    // Reading the batch commits the last declaration that changed the
    // configuration; the earlier one is read first and leaves no trace of its own.
    let read = provider.intake_step(&id, "m", "run", &lease).await.unwrap();
    assert_eq!(read.messages.len(), 2);
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 0);
    assert_eq!(
        preflight(&provider, &id, PRODUCT, input.request_id).await.unwrap(),
        PendingMessagePreflight::Ready { agent_id: "m".into(), config: Some(sealed(&latest)) },
    );
    assert_eq!(
        preflight(&provider, &id, PRODUCT, "unseen").await.unwrap(),
        PendingMessagePreflight::Ready { agent_id: "m".into(), config: Some(sealed(&latest)) },
    );
    assert!(provider.release_lease(&id, "m", &lease).await.unwrap());
}

/// A complete declaration with one sealed credential and a boolean feature
/// flag, so two declarations differ only where the test means them to.
fn declaration_with(model_id: &str, feature: bool, ciphertext: &str) -> Map<String, Value> {
    let mut model = catalogue_model(model_id);
    model["api_key"] = serde_json::json!({"$secret": {"kid": "fixture", "nonce": "AA", "ct": ciphertext}});
    let mut config = serde_json::json!({
        "models": [model],
        "agent": {
            "name": "assistant", "label": "Fixture", "system_prompt": "Answer briefly.",
            "model_policy": {"model_id": model_id}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
        "feature": feature,
    })
    .as_object()
    .unwrap()
    .clone();
    config.insert("feature".into(), Value::Bool(feature));
    config
}

#[tokio::test]
async fn creation_retries_can_read_deep_metadata_written_by_the_store() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    let nested = (0..140).fold(Value::Bool(true), |inner, _| Value::Array(vec![inner]));
    let attributes = Map::from_iter([("nested".to_owned(), nested)]);
    let request = NewSession {
        metadata: Some(&attributes),
        ..session()
    };
    let (store, id) = created(&path, request).await;
    drop(store);
    // Reopened: the retry reads back the deeply nested metadata the store wrote.
    let reopened = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
    assert_eq!(
        reopened.create_session_current(request, CreationBackground::default()).await.unwrap(),
        SessionAdmission::AlreadyExists(id)
    );
}

/// A creation retry is matched through the session's own creation receipt.
/// An intact receipt answers with the same session; a damaged one is refused
/// as inconsistent state instead of being matched or creating a second session.
#[tokio::test]
async fn creation_retries_replay_an_intact_receipt_and_refuse_a_damaged_one() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    open_fixture(&path);
    // Tabs are legal in request IDs. NUL would make the identity ambiguous.
    let request = NewSession {
        request_id: "batch\t1",
        ..session()
    };
    let (store, id) = created(&path, request).await;
    assert_fresh_session_id(&id);
    let fixture = Connection::open(&path).unwrap();
    assert_eq!(
        store.create_session_current(request, CreationBackground::default()).await.unwrap(),
        SessionAdmission::AlreadyExists(id.clone())
    );
    // The receipt the retry compares is the creation digest on the agent document.
    let digest: Vec<u8> = fixture
        .query_row(
            "SELECT creation_content_digest FROM view_agent WHERE session_id = ?1 AND parent_agent_id IS NULL",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(digest.len(), 32, "the receipt is a SHA-256 digest");
    fixture
        .execute(
            "UPDATE view_agent SET creation_content_digest = NULL WHERE session_id = ?1 AND parent_agent_id IS NULL",
            [&id],
        )
        .unwrap();
    assert!(matches!(
        store.create_session_current(request, CreationBackground::default()).await,
        Err(StoreError::InconsistentState)
    ));
    fixture
        .execute(
            "UPDATE view_agent SET creation_content_digest = X'00' WHERE session_id = ?1 AND parent_agent_id IS NULL",
            [&id],
        )
        .unwrap();
    assert!(matches!(
        store.create_session_current(request, CreationBackground::default()).await,
        Err(StoreError::InconsistentState)
    ));
    // A damaged receipt neither creates a second session nor writes a new fact.
    assert_eq!(count(&fixture, "SELECT count(*) FROM journal"), 1);
    assert_eq!(
        count(&fixture, "SELECT count(*) FROM view_agent WHERE parent_agent_id IS NULL"),
        1
    );
}

#[test]
fn competing_initializers_open_the_same_complete_database() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    let rendezvous = Barrier::new(8);
    thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    rendezvous.wait();
                    SqliteStore::open(&path).unwrap()
                })
            })
            .collect();
        for handle in handles {
            drop(handle.join().unwrap());
        }
    });
    let observer = read_only(&path);
    assert_eq!(count(&observer, "PRAGMA auto_vacuum"), 2);
    assert_eq!(count(&observer, "SELECT count(*) FROM journal"), 0);
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 0);
    assert_eq!(directory.path().read_dir().unwrap().count(), 1);
}

#[test]
fn initialization_does_not_claim_an_existing_empty_file() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("reserved.db");
    std::fs::File::create_new(&path).unwrap();
    assert!(matches!(
        SqliteStore::open(&path),
        Err(StoreError::UnsupportedDatabase)
    ));
    assert_eq!(path.metadata().unwrap().len(), 0);
}

#[test]
fn opening_rejects_a_session_sequence_index_with_the_wrong_scope() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    drop(SqliteStore::open(&path).unwrap());
    let observer = Connection::open(&path).unwrap();
    observer.execute_batch(
        "DROP INDEX journal_session_sequence;
         CREATE UNIQUE INDEX journal_session_sequence ON journal (session_id, agent_id, seq);",
    ).unwrap();
    assert!(matches!(SqliteStore::open(&path), Err(StoreError::UnsupportedDatabase)));
}

/// A partial index is its WHERE clause. The startup identity check names the
/// key columns of `inbox_pending_request`, `journal_source_key`,
/// `view_agent_child_active` and `view_agent_child_pending`; an index rebuilt
/// under the same name and key but a different predicate passed that check and
/// then silently missed the rows the predicate excluded. The predicate text is
/// now compared against the schema's own, so a drifted predicate is refused.
#[test]
fn opening_rejects_a_named_partial_index_whose_predicate_drifted() {
    let drifts: [(&str, &str); 4] = [
        ("inbox_pending_request",
         "CREATE INDEX inbox_pending_request ON inbox (product_id, session_id, agent_id, request_id, arrival)
             WHERE kind = 'user_message' AND input_format IN (2, 3)"),
        ("journal_source_key",
         "CREATE UNIQUE INDEX journal_source_key ON journal (product_id, session_id, agent_id, source_key)
             WHERE source_key IS NOT NULL"),
        ("view_agent_child_active",
         "CREATE INDEX view_agent_child_active ON view_agent (product_id, session_id, parent_agent_id, agent_id)
             WHERE parent_agent_id IS NOT NULL AND status = 'running'"),
        ("view_agent_child_pending",
         "CREATE INDEX view_agent_child_pending ON view_agent (product_id, session_id, parent_agent_id, agent_id)
             WHERE parent_agent_id IS NOT NULL AND creation_state = 'dispatched' AND blocks IS NOT NULL"),
    ];
    for (name, rebuilt) in drifts {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        drop(SqliteStore::open(&path).unwrap());
        let observer = Connection::open(&path).unwrap();
        // The key columns are exactly the schema's: only the predicate differs.
        observer
            .execute_batch(&format!("DROP INDEX {name}; {rebuilt}"))
            .unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(
            matches!(SqliteStore::open(&path), Err(StoreError::UnsupportedDatabase)),
            "a drifted predicate on {name} must be refused"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before, "a refused start rewrites nothing");
    }
}

/// Control for the test above: the comparison is on the predicate's meaning
/// under whitespace normalization, not on the bytes of the statement. An index
/// recreated with the same predicate written across different lines and with
/// different indentation opens normally, so the check cannot be satisfied only
/// by a byte-for-byte coincidence with the schema file.
#[test]
fn opening_accepts_a_partial_index_recreated_with_the_same_predicate_in_other_whitespace() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    drop(SqliteStore::open(&path).unwrap());
    let observer = Connection::open(&path).unwrap();
    observer
        .execute_batch(
            "DROP INDEX inbox_pending_request;
         CREATE INDEX inbox_pending_request
             ON inbox (
                 product_id, session_id,
                 agent_id, request_id, arrival )
             WHERE
                 kind = 'user_message'
                 AND input_format IN (2, 3, 4, 5, 6);",
        )
        .unwrap();
    assert!(SqliteStore::open(&path).is_ok());
}

#[test]
fn opening_an_existing_unrelated_database_preserves_its_schema() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("other.db");
    let original = Connection::open(&path).unwrap();
    original
        .execute_batch("CREATE TABLE fixture (value INTEGER); INSERT INTO fixture VALUES (7);")
        .unwrap();
    assert!(matches!(
        SqliteStore::open(&path),
        Err(StoreError::UnsupportedDatabase)
    ));
    assert_eq!(count(&original, "SELECT value FROM fixture"), 7);
    assert_eq!(count(&original, "SELECT count(*) FROM sqlite_schema"), 1);
    assert_eq!(count(&original, "PRAGMA application_id"), 0);
}

#[test]
fn opening_accepts_a_fresh_v2_database_with_the_answer_locator_and_process_command_columns() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("engine.db");
    drop(SqliteStore::open(&path).unwrap());
    let observer = Connection::open(&path).unwrap();
    assert_eq!(count(&observer, "PRAGMA user_version"), 7);
    // The public answer is a locator, never a stored copy of the text: the
    // private answer stays in `subagent_result`, the public one is the card
    // `answer_seq` points to, and neither retired public column exists.
    let declared: bool = observer
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM pragma_table_info('view_agent')
                 WHERE name = 'answer_seq' AND type = 'INTEGER' AND \"notnull\" = 0)
             AND NOT EXISTS (SELECT 1 FROM pragma_table_info('view_agent')
                 WHERE name = 'subagent_result_public')
             AND NOT EXISTS (SELECT 1 FROM pragma_table_info('view_context')
                 WHERE name = 'public_output')
             AND (SELECT count(*) = 2 FROM pragma_table_info('background_process')
                 WHERE name IN ('command', 'cwd') AND type = 'TEXT' AND \"notnull\" = 0)
             AND (SELECT count(*) = 2 FROM pragma_table_info('view_process_directory')
                 WHERE name IN ('command', 'cwd') AND type = 'TEXT' AND \"notnull\" = 0)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(declared);
    // The locator is independent of the private answer: an agent may have
    // either without the other.
    observer
        .execute(
            "INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                                     subagent_result, answer_seq, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('p', 's', 'child', 'created', 'idle', 'private answer', 12, 1, 1, 1, 0)",
            [],
        )
        .unwrap();
    assert!(observer
        .execute(
            "INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                                     subagent_result, answer_seq, folded_through, rev, agent_rev, inbox_rev)
             VALUES ('p', 'other', 'empty', 'created', 'idle', NULL, NULL, 1, 1, 1, 0)",
            [],
        )
        .is_ok());
    observer
        .execute(
            "INSERT INTO view_context (product_id, session_id, agent_id, seq, idx, entry_key,
                                       last_seq, state, message)
             VALUES ('p', 's', 'child', 1, 0, 'ctx:1', 1, 'active', '{\"role\":\"assistant\"}')",
            [],
        )
        .unwrap();
    drop(observer);
    assert!(SqliteStore::open(&path).is_ok());
}

#[test]
fn opening_refuses_v39_and_missing_required_columns_without_rewriting() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("v39.db");
    drop(SqliteStore::open(&path).unwrap());
    let observer = Connection::open(&path).unwrap();
    observer.pragma_update(None, "user_version", 39).unwrap();
    drop(observer);
    let before = std::fs::read(&path).unwrap();
    assert!(matches!(
        SqliteStore::open(&path),
        Err(StoreError::SqliteSchemaVersionMismatch { found: 39, expected: 7 })
    ));
    assert_eq!(std::fs::read(&path).unwrap(), before);

    // The previous layout kept a public copy of the answer and of every model
    // message, and lacked `command`/`cwd` on process tables; the same version
    // number with any drift is refused and left untouched.
    for (idx, statement) in [
        "ALTER TABLE view_agent DROP COLUMN answer_seq",
        "ALTER TABLE view_agent ADD COLUMN subagent_result_public TEXT",
        "ALTER TABLE view_context ADD COLUMN public_output TEXT",
        "ALTER TABLE background_process DROP COLUMN command",
        "ALTER TABLE background_process DROP COLUMN cwd",
        "ALTER TABLE view_process_directory DROP COLUMN command",
        "ALTER TABLE view_process_directory DROP COLUMN cwd",
    ]
    .into_iter()
    .enumerate()
    {
        let path = directory.path().join(format!("layout-{idx}.db"));
        drop(SqliteStore::open(&path).unwrap());
        let observer = Connection::open(&path).unwrap();
        observer.execute(statement, []).unwrap();
        drop(observer);
        let before = std::fs::read(&path).unwrap();
        assert!(
            matches!(SqliteStore::open(&path), Err(StoreError::UnsupportedDatabase)),
            "{statement} must be refused"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}
