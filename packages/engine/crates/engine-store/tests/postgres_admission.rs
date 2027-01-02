#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;
// @proves IB-03 W-02

use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground,
        CreationBackground, InboxReceipt, LeaseStore,
        MessageAdmission, NewSession, NormalizedImage, PendingCompactionConfig, PendingMessagePreflight,
        PreparedUserMessage, ProductSource,
        ReceiptVersions, RunIntakeStore, ScheduledAdmission, ScheduledAdmissionStore,
        SessionAdmission, StopAgent, StopStore, StoreError, WakeTarget, WithdrawPendingInput,
        WithdrawPendingOutcome, WithdrawStore, observe::{InputReceiptStatus, ObserveStore},
    },
};
use serde_json::{Map, Value};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "fixture-admission",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";

#[tokio::test]
async fn a_database_missing_fork_provenance_is_refused_at_startup() {
    isolated(|mut fixture| async move {
        fixture.observer.execute("ALTER TABLE view_agent DROP COLUMN inherited_subagents")
            .await.unwrap();
        assert!(matches!(
            fixture.provider.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));
        let present: bool = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
             WHERE attrelid = 'view_agent'::regclass AND attname = 'inherited_subagents'
               AND NOT attisdropped)",
        ).fetch_one(&mut fixture.observer).await.unwrap();
        assert!(!present);
    }).await;
}

struct Fixture {
    provider: PostgresProvider,
    observer: PgConnection,
    session: String,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .expect("invalid PostgreSQL test connection configuration");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("admission_contract_{random}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let run = tokio::spawn(async move {
        let provider = PostgresProvider::connect(
            scoped.clone(),
            NonZeroU32::MIN,
            Duration::from_secs(10),
        )
        .await
        .unwrap();
        provider.initialize_schema().await.unwrap();
        let mut observer = PgConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', 'fixture')")
            .bind(PRODUCT.product_id)
            .execute(&mut observer)
            .await
            .unwrap();
        let SessionAdmission::Created(session) = provider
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
            panic!("expected a new fixture session");
        };
        test(Fixture {
            provider,
            observer,
            session,
        })
        .await;
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    run.unwrap();
}

fn message<'a>(
    session_id: &'a str,
    request_id: &'a str,
    config: &'a Map<String, Value>,
) -> PreparedUserMessage<'a> {
    PreparedUserMessage {
        product: PRODUCT,
        session_id,
        agent_id: AGENT,
        request_id,
        body: request_id,
        title: None,
        config,
        metadata: None,
    }
}

fn target(session: &str) -> WakeTarget {
    WakeTarget {
        session_id: session.to_owned(),
        agent_id: AGENT.to_owned(),
        product_id: PRODUCT.product_id.to_owned(),
    }
}

fn delivered(result: ScheduledAdmission, wake: Option<WakeTarget>) -> InboxReceipt {
    assert_eq!(result.wake, wake);
    assert!(result.projection.is_some());
    let MessageAdmission::Delivered(receipt) = result.admission else {
        panic!("expected new delivery, got {:?}", result.admission);
    };
    receipt
}

type InboxState = (i64, i64, i64, i64, i64);

async fn inbox_state(observer: &mut PgConnection, session: &str) -> InboxState {
    query_as(
        "SELECT (SELECT count(*) FROM inbox), (SELECT count(*) FROM inbox_receipt),
                rev, agent_rev, inbox_rev
         FROM view_agent WHERE session_id = $1 AND agent_id = $2",
    )
    .bind(session)
    .bind(AGENT)
    .fetch_one(observer)
    .await
    .unwrap()
}

// ---------------------------------------------------------------------------
// Pending product input (semantic/specs/05-sdk/contracts/next-design-schemas/sessions/input-receipt.schema.json).
// The request identity is only consulted against pending external product
// inputs. Once read or withdrawn, the same request_id becomes a new input
// with its own stable source key, so two real reads never share a journal row.
// ---------------------------------------------------------------------------

/// A next-generation declaration: a model catalog plus the main agent's policy,
/// and no top-level `model`. The legacy path cannot interpret this shape.
fn declaration() -> Map<String, Value> {
    serde_json::json!({
        "agent": {"model_policy": {"model_id": "fixture"}},
        "models": [{"id":"fixture", "provider":"openai-responses", "name":"fixture", "base_url":"https://model.example.com/v1"}],
        "permission": {"preset":"readonly"}
    })
    .as_object()
    .unwrap()
    .clone()
}

/// `(source_key, request_id, arrival, input_format)` of the agent's user messages.
async fn pending_rows(observer: &mut PgConnection, session_id: &str) -> Vec<(String, String, i64, i64)> {
    query_as(
        "SELECT source_key, request_id, arrival, input_format::bigint FROM inbox
         WHERE session_id = $1 AND agent_id = $2 AND kind = 'user_message'
         ORDER BY arrival",
    )
    .bind(session_id)
    .bind(AGENT)
    .fetch_all(observer)
    .await
    .unwrap()
}

/// Every next-generation source key is a random 128-bit identity in its own
/// namespace, never derived from the product's request_id.
fn assert_pending_key(key: &str, request_id: &str) {
    let hex = key
        .strip_prefix("product-input:")
        .unwrap_or_else(|| panic!("{key} lacks the namespace"));
    assert_eq!(hex.len(), 32, "{key} is not a 128-bit identity");
    assert!(hex.bytes().all(|byte| byte.is_ascii_hexdigit()), "{key} is not hex");
    assert!(!key.contains(request_id), "{key} must not embed the request_id");
}

async fn source_key_of(observer: &mut PgConnection, session_id: &str, request_id: &str) -> String {
    query_scalar("SELECT source_key FROM inbox WHERE session_id = $1 AND agent_id = $2 AND request_id = $3")
        .bind(session_id)
        .bind(AGENT)
        .bind(request_id)
        .fetch_one(observer)
        .await
        .unwrap()
}

/// `source_key` of every committed `input.received` fact, in journal order.
async fn input_source_keys(observer: &mut PgConnection, session_id: &str) -> Vec<Option<String>> {
    query_scalar::<_, Option<String>>(
        "SELECT source_key FROM journal
         WHERE session_id = $1 AND agent_id = $2 AND type = 'input.received'
         ORDER BY seq",
    )
    .bind(session_id)
    .bind(AGENT)
    .fetch_all(observer)
    .await
    .unwrap()
}

async fn revision(observer: &mut PgConnection, session_id: &str) -> i64 {
    query_scalar("SELECT rev FROM view_agent WHERE session_id = $1 AND agent_id = $2")
        .bind(session_id)
        .bind(AGENT)
        .fetch_one(observer)
        .await
        .unwrap()
}

#[tokio::test]
async fn postgres_pending_submit_locates_the_main_agent_and_ignores_the_request_agent_id() {
    isolated(|fixture| async move {
        let Fixture {
            provider,
            mut observer,
            session,
        } = fixture;
        let config = declaration();
        let mut message = message(&session, "first", &config);
        // The entry point may not know the agent. A bogus agent_id must not matter.
        message.agent_id = "not-the-main-agent";

        let (main_agent, result) = provider.submit_pending_message(message).await.unwrap();
        assert_eq!(main_agent, AGENT);
        let receipt = delivered(result, Some(target(&session)));
        let rows = pending_rows(&mut observer, &session).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, "first");
        assert_eq!(rows[0].2, receipt.arrival);
        assert_eq!(rows[0].3, 2, "next-generation rows declare input_format = 2");
        assert_pending_key(&rows[0].0, "first");
        assert_eq!(inbox_state(&mut observer, &session).await, (1, 1, 2, 2, 2));
    })
    .await;
}

#[tokio::test]
async fn postgres_pending_compaction_preserves_configuration_and_the_first_instruction() {
    use anywhere_engine_store::store::PendingCompactionConfig;

    isolated(|mut fixture| async move {
        let config = Map::new();
        let patch = serde_json::json!({"agent":{"label":"compact fixture"}});
        let patch = patch.as_object().unwrap();
        let request = message(&fixture.session, "compact-first", &config);
        let (agent, result) = fixture.provider
            .submit_pending_compaction(request, PendingCompactionConfig::Inherited, Some(""))
            .await
            .unwrap();
        assert_eq!(agent, AGENT);
        let receipt = delivered(result, Some(target(&fixture.session)));
        let (_, duplicate) = fixture.provider
            .submit_pending_compaction(request, PendingCompactionConfig::Inherited, Some("replacement"))
            .await
            .unwrap();
        assert_eq!(duplicate.admission, MessageAdmission::AlreadyDelivered(receipt));
        assert!(duplicate.wake.is_none());
        assert!(duplicate.projection.is_none());

        let instruction = "保留首行\n  末行  ";
        for (request_id, mode, instruction) in [
            ("compact-full", PendingCompactionConfig::Config, None),
            ("compact-patch", PendingCompactionConfig::Patch(patch), Some(instruction)),
        ] {
            let request = PreparedUserMessage { request_id, ..request };
            let (_, result) = fixture.provider
                .submit_pending_compaction(request, mode, instruction)
                .await
                .unwrap();
            delivered(result, Some(target(&fixture.session)));
        }

        let rows: Vec<(String, i64, bool, bool, Vec<u8>)> = query_as(
            "SELECT request_id, input_format::bigint, compaction_intent, into_model_input, body
             FROM inbox WHERE session_id = $1 AND agent_id = $2 ORDER BY arrival",
        )
        .bind(&fixture.session)
        .bind(AGENT)
        .fetch_all(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(rows.len(), 3);
        for ((request_id, format, intent, into_model_input, body), expected) in rows.into_iter().zip([
            ("compact-first", 4, serde_json::json!({"kind":"compact","instruction":""})),
            ("compact-full", 2, serde_json::json!({"kind":"compact"})),
            ("compact-patch", 3, serde_json::json!({"kind":"compact","instruction":instruction})),
        ]) {
            assert_eq!(request_id, expected.0);
            assert_eq!(format, expected.1);
            assert!(intent);
            assert!(!into_model_input);
            assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), expected.2);
        }
    })
    .await;
}

#[tokio::test]
async fn postgres_pending_message_preflight_reads_current_config_after_consumption() {
    isolated(|fixture| async move {
        let Fixture { provider, session, .. } = fixture;
        let original = declaration();
        let mut current = original.clone();
        current["agent"]["label"] = Value::String("current".into());
        let preflight = |product| provider.pending_message_preflight(product, &session, "images");
        assert_eq!(preflight(PRODUCT).await.unwrap(), PendingMessagePreflight::Ready {
            agent_id: AGENT.into(), config: None,
        });
        provider.submit_pending_message(message(&session, "images", &original)).await.unwrap();
        provider.submit_pending_message(message(&session, "newer", &current)).await.unwrap();
        assert_eq!(preflight(PRODUCT).await.unwrap(), PendingMessagePreflight::Pending);
        assert!(matches!(
            preflight(ProductSource { product_key_version: 99, ..PRODUCT }).await,
            Err(StoreError::UnverifiedProduct)
        ));
        let lease = provider.acquire_lease(&session, AGENT, "worker").await.unwrap().unwrap();
        provider.open_run(&session, AGENT, "active", &lease.token).await.unwrap().unwrap();
        let PendingMessagePreflight::Ready { agent_id, config: Some(config) } =
            preflight(PRODUCT).await.unwrap() else {
                panic!("expected current configuration after intake");
            };
        assert_eq!(agent_id, AGENT);
        assert_eq!(config["agent"], current["agent"]);
    }).await;
}

#[tokio::test]
async fn postgres_pending_submit_with_the_same_request_id_keeps_the_first_pending_input() {
    isolated(|fixture| async move {
        let Fixture {
            provider,
            mut observer,
            session,
        } = fixture;
        let config = declaration();
        let (main_agent, first) =
            provider.submit_pending_message(message(&session, "same", &config)).await.unwrap();
        assert_eq!(main_agent, AGENT);
        let receipt = delivered(first, Some(target(&session)));

        // A different body under the same pending request_id does not replace the first.
        let mut different = message(&session, "same", &config);
        different.body = "a different body entirely";
        let before = revision(&mut observer, &session).await;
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
        let rows = pending_rows(&mut observer, &session).await;
        assert_eq!(rows.len(), 1);
        let stored_body: Vec<u8> =
            query_scalar("SELECT body FROM inbox WHERE session_id = $1 AND request_id = 'same'")
                .bind(&session)
                .fetch_one(&mut observer)
                .await
                .unwrap();
        assert_eq!(stored_body, b"same");
        let after = revision(&mut observer, &session).await;
        assert_eq!(before, after, "a kept duplicate must not bump any revision");
        assert_eq!(inbox_state(&mut observer, &session).await, (1, 1, 2, 2, 2));
    })
    .await;
}

// @proves RQ-01 SK-03
#[tokio::test]
async fn postgres_pending_request_id_keeps_the_first_admission_whatever_the_retry_carries() {
    // RQ-01, SK-03, shared three-provider contract: product input is
    // deduplicated by session while it is pending, and the same id returns
    // the original admission result *and keeps the content of the first
    // admission*. The pending request number is an idempotency key, not a
    // content fingerprint: a retry that differs in body, title, configuration,
    // metadata, attachments or compaction intent is answered with the first
    // receipt and changes nothing.
    isolated(|mut fixture| async move {
        let config = declaration();
        let mut other = declaration();
        other["agent"] = serde_json::json!({"model_policy": {"model_id": "other"}});
        let request = message(&fixture.session, "idem-1", &config);
        let receipt = delivered(
            fixture.provider.submit_pending_message(request).await.unwrap().1,
            Some(target(&fixture.session)),
        );
        let before = inbox_state(&mut fixture.observer, &fixture.session).await;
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
        let (_, same) = fixture.provider.submit_pending_message(request).await.unwrap();
        assert_eq!(same.admission, MessageAdmission::AlreadyDelivered(receipt));
        let kept = |scheduled: ScheduledAdmission, label: &str| {
            assert!(scheduled.wake.is_none() && scheduled.projection.is_none(), "{label}");
            assert_eq!(scheduled.admission, MessageAdmission::AlreadyDelivered(receipt), "{label}");
        };
        // Different body.
        kept(fixture.provider.submit_pending_message(PreparedUserMessage { body: "different", ..request }).await.unwrap().1, "body");
        // Different title.
        kept(fixture.provider.submit_pending_message(PreparedUserMessage { title: Some("different"), ..request }).await.unwrap().1, "title");
        // Different configuration.
        kept(fixture.provider.submit_pending_message(PreparedUserMessage { config: &other, ..request }).await.unwrap().1, "config");
        // Different metadata.
        kept(fixture.provider.submit_pending_message(PreparedUserMessage { metadata: metadata.as_object(), ..request }).await.unwrap().1, "metadata");
        // Different attachments.
        kept(fixture.provider.submit_pending_message_with_images(request, &[image]).await.unwrap().1, "attachments");
        // A different input kind under the same id: a compaction instruction.
        kept(fixture.provider.submit_pending_compaction(request, PendingCompactionConfig::Inherited, Some("keep")).await.unwrap().1, "compaction_intent");
        assert_eq!(inbox_state(&mut fixture.observer, &fixture.session).await, before, "a kept duplicate writes nothing");
        let rows = pending_rows(&mut fixture.observer, &fixture.session).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, "idem-1");
        let (body, stored_config, stored_metadata, stored_attachments, compaction): (
            Vec<u8>, String, Option<String>, Option<String>, bool,
        ) = query_as(
            "SELECT body, config, metadata, attachments, compaction_intent FROM inbox
             WHERE session_id = $1 AND agent_id = $2 AND request_id = $3",
        )
        .bind(&fixture.session).bind(AGENT).bind("idem-1")
        .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(body, b"idem-1");
        assert_eq!(serde_json::from_str::<Value>(&stored_config).unwrap(), Value::Object(config));
        assert_eq!(stored_metadata, None, "the first admission carried no metadata");
        assert_eq!(stored_attachments, None, "the first admission carried no attachments");
        assert!(!compaction, "the first admission was no compaction instruction");
    }).await;
}

#[tokio::test]
async fn postgres_pending_config_patch_keeps_its_receipt_through_archive_and_withdrawal() {
    isolated(|mut fixture| async move {
        let config = declaration();
        let patch = serde_json::json!({"agent":{"label":"patch fixture"}});
        let (_, accepted) = fixture.provider.submit_pending_config_patch(
            message(&fixture.session, "patch-retry", &config), patch.as_object().unwrap(),
        ).await.unwrap();
        let receipt = delivered(accepted, Some(target(&fixture.session)));
        let before = pending_rows(&mut fixture.observer, &fixture.session).await;
        assert_eq!(before.len(), 1);
        assert_eq!(before[0].3, 3);
        let scope = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
        fixture.provider.archive_current(ArchiveSession {
            target: scope, retention_seconds: 120.0, close_active: true, holder: "archive",
        }, "archive-pending-config").await.unwrap();
        fixture.provider.restore_current(scope, "restore-pending-config").await.unwrap();
        assert_eq!(pending_rows(&mut fixture.observer, &fixture.session).await, before);

        let (_, retry) = fixture.provider.submit_pending_message(
            message(&fixture.session, "patch-retry", &config),
        ).await.unwrap();
        assert_eq!(retry.admission, MessageAdmission::AlreadyDelivered(receipt));
        let request = WithdrawPendingInput {
            product: PRODUCT, session_id: &fixture.session, input_request_id: "patch-retry",
            expected_arrival: None,
        };
        assert!(matches!(fixture.provider.withdraw_pending_input(request).await.unwrap(),
            WithdrawPendingOutcome::Withdrawn { .. }));
        assert!(pending_rows(&mut fixture.observer, &fixture.session).await.is_empty());
        assert_eq!(fixture.provider.withdraw_pending_input(request).await.unwrap(),
            WithdrawPendingOutcome::NotFound);
    }).await;
}

#[tokio::test]
async fn idle_config_update_commits_without_a_run() {
    isolated(|mut fixture| async move {
        let config = declaration();
        fixture.provider.submit_pending_config_update(
            message(&fixture.session, "configure", &config), true,
        ).await.unwrap();
        let lease = fixture.provider.acquire_lease(&fixture.session, AGENT, "worker").await.unwrap().unwrap();
        assert!(fixture.provider.open_run(&fixture.session, AGENT, "unused-run", &lease.token)
            .await.unwrap().is_none());
        assert!(pending_rows(&mut fixture.observer, &fixture.session).await.is_empty());
        let (status, source): (String, String) = query_as(
            "SELECT status, config_request_id FROM view_agent WHERE session_id = $1 AND agent_id = $2",
        ).bind(&fixture.session).bind(AGENT).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!((status.as_str(), source.as_str()), ("idle", "configure"));
        let (run_id, step, fact): (Option<String>, Option<i64>, Value) = query_as(
            "SELECT run_id, step, content::json FROM journal WHERE session_id = $1 AND type = 'input.received'",
        ).bind(&fixture.session).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!((run_id, step), (None, None));
        assert_eq!(fact["input"]["kind"], "config_update");
        assert_eq!(fact["config_patch"]["agent"]["model_policy"]["model_id"], "fixture");
        let target = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
        let receipt = || fixture.provider.session_input_status(PRODUCT, &fixture.session, "configure");
        assert_eq!(receipt().await.unwrap(), InputReceiptStatus::Read);
        fixture.provider.archive_current(ArchiveSession {
            target, retention_seconds: 120.0, close_active: false, holder: "receipt-test",
        }, "archive-input-receipt").await.unwrap();
        assert!(receipt().await.is_err());
        fixture.provider.restore_current(target, "restore-input-receipt").await.unwrap();
        assert_eq!(receipt().await.unwrap(), InputReceiptStatus::Read);
    }).await;
}

#[tokio::test]
async fn postgres_mcp_config_source_tracks_field_changes_and_survives_restore() {
    isolated(|mut fixture| async move {
        let mut base = declaration();
        let catalogue = |name| serde_json::json!([{
            "name": "fixture-mcp", "transport": "http", "url": "https://mcp.example.com",
            "tools": [{"name":name, "inputSchema":{"type":"object"}}],
        }]);
        base.insert("mcps".to_owned(), catalogue("original"));
        let target = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
        let mut expected = None;
        for (id, patch) in [
            ("configure", base),
            ("unrelated", serde_json::json!({"agent":{"label":"changed"}}).as_object().unwrap().clone()),
            ("replace", Map::from_iter([("mcps".to_owned(), catalogue("replacement"))])),
            ("delete", Map::from_iter([("remove".to_owned(), serde_json::json!(["/mcps"]))])),
        ] {
            fixture.provider.submit_pending_config_update(
                message(&fixture.session, id, &patch), true,
            ).await.unwrap();
            let lease = fixture.provider.acquire_lease(&fixture.session, AGENT, "worker").await.unwrap().unwrap();
            assert!(fixture.provider.open_run(&fixture.session, AGENT, "unused-run", &lease.token)
                .await.unwrap().is_none());
            let (latest, source): (i64, Option<i64>) = query_as(
                "SELECT config_seq, (config_sources ->> 'mcps')::bigint FROM view_agent
                 WHERE session_id = $1 AND agent_id = $2 AND config_request_id = $3",
            ).bind(&fixture.session).bind(AGENT).bind(id).fetch_one(&mut fixture.observer).await.unwrap();
            expected = match id {
                "configure" | "replace" => Some(latest),
                "delete" => None,
                _ => expected,
            };
            assert_eq!(source, expected, "{id}");
            if id == "unrelated" {
                fixture.provider.archive_current(ArchiveSession {
                    target, retention_seconds: 120.0, close_active: false, holder: "worker",
                }, "archive-source").await.unwrap();
                fixture.provider.restore_current(target, "restore-source").await.unwrap();
                let restored: Option<i64> = query_scalar(
                    "SELECT (config_sources ->> 'mcps')::bigint FROM view_agent WHERE session_id = $1 AND agent_id = $2",
                ).bind(&fixture.session).bind(AGENT).fetch_one(&mut fixture.observer).await.unwrap();
                assert_eq!(restored, expected);
            }
        }
    }).await;
}

#[tokio::test]
async fn postgres_pending_config_patch_reads_queue_in_order_and_records_the_actual_change() {
    isolated(|mut fixture| async move {
        let base = declaration();
        let patch = serde_json::json!({"agent":{"model_policy":{"model_id":"missing"}}});
        fixture.provider.submit_pending_config_patch(
            message(&fixture.session, "invalid", &base), patch.as_object().unwrap(),
        ).await.unwrap();
        let lease = fixture.provider.acquire_lease(&fixture.session, AGENT, "refused").await.unwrap().unwrap();
        assert!(fixture.provider.open_run(&fixture.session, AGENT, "refused", &lease.token)
            .await.unwrap().is_none());

        fixture.provider.submit_pending_message(message(&fixture.session, "base", &base)).await.unwrap();
        for (id, patch) in [
            ("first", serde_json::json!({"agent":{"label":"first"}})),
            ("second", serde_json::json!({"agent":{"description":"second"}})),
            ("equivalent", serde_json::json!({"agent":{"description":"second"}})),
        ] {
            fixture.provider.submit_pending_config_patch(
                message(&fixture.session, id, &base), patch.as_object().unwrap(),
            ).await.unwrap();
        }
        let lease = fixture.provider.acquire_lease(&fixture.session, AGENT, "worker").await.unwrap().unwrap();
        let opened = fixture.provider.open_run(&fixture.session, AGENT, "active", &lease.token)
            .await.unwrap().unwrap();
        assert_eq!(opened.snapshot.config["model"]["id"], "fixture");
        let (source, config): (String, Value) = query_as(
            "SELECT config_request_id, config::json FROM view_agent WHERE session_id = $1 AND agent_id = $2",
        ).bind(&fixture.session).bind(AGENT).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(source, "second");
        assert_eq!(config["agent"]["label"], "first");
        assert_eq!(config["agent"]["description"], "second");
        let facts: Vec<(String, i64, Value)> = query_as(
            "SELECT type, format_version, content::json FROM journal WHERE session_id = $1
             AND type IN ('input.received', 'input.rejected') ORDER BY seq",
        ).bind(&fixture.session).fetch_all(&mut fixture.observer).await.unwrap();
        assert_eq!(facts.iter().map(|(kind, version, _)| (kind.as_str(), *version)).collect::<Vec<_>>(),
            [("input.rejected", 3), ("input.received", 3), ("input.received", 4),
             ("input.received", 4), ("input.received", 4)]);
        assert_eq!(facts[0].2["error"]["code"], "INVALID_CONFIG");
        assert_eq!(facts[2].2["config_patch"], serde_json::json!({"agent":{"label":"first"}}));
        assert_eq!(facts[3].2["config_patch"], serde_json::json!({"agent":{"description":"second"}}));
        assert!(facts[4].2.get("config_patch").is_none());
        let recovered = fixture.provider.read_run_snapshot(&fixture.session, AGENT, "active", &lease.token)
            .await.unwrap();
        assert_eq!(recovered.config, opened.snapshot.config);
        assert_eq!(recovered.config_seq, opened.snapshot.config_seq);

        let patch = serde_json::json!({"remove":["/agent/label"]});
        fixture.provider.submit_pending_config_patch(
            message(&fixture.session, "remove", &base), patch.as_object().unwrap(),
        ).await.unwrap();
        let intake = fixture.provider.intake_step(&fixture.session, AGENT, "active", &lease.token)
            .await.unwrap();
        let expected = intake.config.unwrap();
        assert!(expected["agent"].get("label").is_none());
        assert_eq!(expected["agent"]["description"], "second");
        fixture.provider.stop_agent(StopAgent {
            product: PRODUCT, session_id: &fixture.session, agent_id: AGENT, holder: "stop",
        }).await.unwrap();
        let scope = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
        fixture.provider.archive_current(ArchiveSession {
            target: scope, retention_seconds: 120.0, close_active: false, holder: "archive",
        }, "archive-applied-config").await.unwrap();
        fixture.provider.restore_current(scope, "restore-applied-config").await.unwrap();
        let (restored_seq, restored_source, restored): (i64, String, Value) = query_as(
            "SELECT config_seq, config_request_id, config::json FROM view_agent WHERE session_id = $1 AND agent_id = $2",
        ).bind(&fixture.session).bind(AGENT).fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(restored_seq, i64::try_from(intake.config_seq).unwrap());
        assert_eq!(restored_source, "remove");
        assert!(restored["agent"].get("label").is_none());
        assert_eq!(restored["agent"]["description"], "second");
    }).await;
}

#[tokio::test]
async fn postgres_pending_submit_after_withdrawal_admits_a_new_input_with_its_own_source_key() {
    isolated(|fixture| async move {
        let Fixture {
            provider,
            mut observer,
            session,
        } = fixture;
        let config = declaration();
        let (_, first) =
            provider.submit_pending_message(message(&session, "again", &config)).await.unwrap();
        let receipt = delivered(first, Some(target(&session)));
        let first_key = source_key_of(&mut observer, &session, "again").await;
        assert_pending_key(&first_key, "again");
        assert!(input_source_keys(&mut observer, &session).await.is_empty());

        let request = WithdrawPendingInput { product: PRODUCT, session_id: &session, input_request_id: "again", expected_arrival: None };
        assert_eq!(provider.session_input_status(PRODUCT, &session, "again").await.unwrap(), InputReceiptStatus::Queued);
        let before = inbox_state(&mut observer, &session).await;
        assert_eq!(
            provider.withdraw_pending_input(request).await.unwrap(),
            WithdrawPendingOutcome::Withdrawn {
                agent_id: AGENT.to_owned(),
                versions: ReceiptVersions { previous: before.2, committed: before.2 + 1 },
            },
        );
        assert_eq!(inbox_state(&mut observer, &session).await, (0, 0, before.2 + 1, before.3 + 1, before.4 + 1));
        assert!(input_source_keys(&mut observer, &session).await.is_empty());
        assert_eq!(provider.withdraw_pending_input(request).await.unwrap(), WithdrawPendingOutcome::NotFound);

        assert_eq!(provider.session_input_status(PRODUCT, &session, "again").await.unwrap(), InputReceiptStatus::Unknown);
        let (_, second) =
            provider.submit_pending_message(message(&session, "again", &config)).await.unwrap();
        let second = delivered(second, Some(target(&session)));
        assert!(second.arrival > receipt.arrival);
        let rows = pending_rows(&mut observer, &session).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, "again");
        assert_eq!(rows[0].2, second.arrival);
        let second_key = source_key_of(&mut observer, &session, "again").await;
        assert_pending_key(&second_key, "again");
        assert_ne!(first_key, second_key, "each real delivery gets its own stable key");
    })
    .await;
}

#[tokio::test]
async fn postgres_pending_withdraw_and_read_in_are_mutually_exclusive() {
    isolated(|fixture| async move {
        let Fixture { provider, mut observer, session } = fixture;
        let config = declaration();
        let id = "race ";
        provider.submit_pending_message(message(&session, id, &config)).await.unwrap();
        let key = source_key_of(&mut observer, &session, id).await;
        let request = WithdrawPendingInput { product: PRODUCT, session_id: &session, input_request_id: id, expected_arrival: None };
        let before = inbox_state(&mut observer, &session).await;
        assert_eq!(provider.withdraw_pending_input(WithdrawPendingInput { input_request_id: "race", ..request }).await.unwrap(), WithdrawPendingOutcome::NotFound);
        assert_eq!(inbox_state(&mut observer, &session).await, before);
        let lease = provider.acquire_lease(&session, AGENT, "fixture-worker").await.unwrap().unwrap();
        let (withdrawal, opening) = tokio::join!(
            provider.withdraw_pending_input(request),
            provider.open_run(&session, AGENT, "run", &lease.token),
        );
        let facts = input_source_keys(&mut observer, &session).await;
        match (withdrawal.unwrap(), opening.unwrap()) {
            (WithdrawPendingOutcome::Withdrawn { agent_id, versions }, None) => {
                assert_eq!(agent_id, AGENT);
                assert_eq!(versions, ReceiptVersions { previous: before.2, committed: before.2 + 1 });
                assert!(facts.is_empty());
            }
            (WithdrawPendingOutcome::NotFound, Some(_)) => assert_eq!(facts, [Some(key)]),
            (withdrawal, opening) => panic!("expected one winner: {withdrawal:?}, {opening:?}"),
        }
        let after = inbox_state(&mut observer, &session).await;
        assert_eq!((after.0, after.1), (0, 0));
        assert_eq!(provider.withdraw_pending_input(request).await.unwrap(), WithdrawPendingOutcome::NotFound);
        assert_eq!(inbox_state(&mut observer, &session).await, after);
    }).await;
}

#[tokio::test]
async fn postgres_pending_submit_keeps_the_authorization_gates() {
    isolated(|fixture| async move {
        let Fixture {
            provider,
            mut observer,
            session,
        } = fixture;
        let config = declaration();
        // A session in the same schema that belongs to another product.
        let foreign: String = query_scalar(
            "INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                     folded_through, rev, agent_rev, inbox_rev)
             VALUES ('s-foreign', 'm', 'another-product', 'created', 'idle', 1, 1, 1, 0)
             RETURNING session_id",
        )
        .fetch_one(&mut observer)
        .await
        .unwrap();
        let mut forbidden = message(&session, "forbidden", &config);
        forbidden.session_id = foreign.as_str();
        assert!(matches!(
            provider.submit_pending_message(forbidden).await,
            Err(StoreError::Forbidden)
        ));
        // No main agent at all for this session.
        let mut stranger = message(&session, "stranger", &config);
        stranger.session_id = "s-does-not-exist";
        assert!(matches!(
            provider.submit_pending_message(stranger).await,
            Err(StoreError::AgentNotFound)
        ));
        // A stale product authorization version.
        let mut revoked = message(&session, "revoked", &config);
        revoked.product.product_auth_version = 2;
        assert!(matches!(
            provider.submit_pending_message(revoked).await,
            Err(StoreError::UnverifiedProduct)
        ));
        let archived = message(&session, "archived", &config);
        query("INSERT INTO archive_block (session_id, agent_id, product_id, packed_at, payload) VALUES ($1, $2, $3, 0, decode('00', 'hex'))")
            .bind(&session)
            .bind(AGENT)
            .bind(PRODUCT.product_id)
            .execute(&mut observer)
            .await
            .unwrap();
        assert!(matches!(
            provider.submit_pending_message(archived).await,
            Err(StoreError::SessionArchived)
        ));
        query("UPDATE archive_block SET payload = NULL WHERE session_id = $1 AND product_id = $2")
            .bind(&session)
            .bind(PRODUCT.product_id)
            .execute(&mut observer)
            .await
            .unwrap();
        assert!(matches!(
            provider.submit_pending_message(archived).await,
            Err(StoreError::AgentNotFound)
        ));
        // None of the rejected submissions left a row or moved a revision.
        assert!(pending_rows(&mut observer, &session).await.is_empty());
        assert!(pending_rows(&mut observer, &foreign).await.is_empty());
        assert_eq!(revision(&mut observer, &session).await, 1);
        assert_eq!(inbox_state(&mut observer, &session).await, (0, 0, 1, 1, 0));
    })
    .await;
}

#[tokio::test]
async fn postgres_pending_submit_is_idempotent_across_a_lost_reply() {
    isolated(|fixture| async move {
        let Fixture {
            provider,
            mut observer,
            session,
        } = fixture;
        let config = declaration();
        let message = message(&session, "retry", &config);
        let (_, first) = provider.submit_pending_message(message).await.unwrap();
        let receipt = delivered(first, Some(target(&session)));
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
        assert_eq!(pending_rows(&mut observer, &session).await.len(), 1);
    })
    .await;
}

/// The deduplication lookup and the insert share the session's write lock, so
/// two concurrent submissions of one request number cannot both insert.
#[tokio::test]
async fn postgres_pending_submit_deduplicates_concurrent_submissions_of_one_request() {
    isolated(|fixture| async move {
        let Fixture {
            provider,
            mut observer,
            session,
        } = fixture;
        let config = declaration();
        let (worker, peer) = (provider.clone(), provider.clone());
        let first = worker.submit_pending_message(message(&session, "race", &config));
        let second = peer.submit_pending_message(message(&session, "race", &config));
        let (a, b) = tokio::join!(first, second);
        let a = a.unwrap();
        let b = b.unwrap();
        assert_eq!(a.0, AGENT);
        assert_eq!(b.0, AGENT);
        let (deliveries, replayed) = match (&a.1.admission, &b.1.admission) {
            (MessageAdmission::Delivered(delivered), MessageAdmission::AlreadyDelivered(kept))
            | (MessageAdmission::AlreadyDelivered(kept), MessageAdmission::Delivered(delivered)) => {
                assert_eq!(delivered, kept, "the replay answers with the kept first receipt");
                (1, true)
            }
            _ => panic!("exactly one delivery and one replay expected, got {:?} / {:?}", a.1, b.1),
        };
        assert!(replayed);
        assert_eq!(deliveries, 1);
        assert_eq!(pending_rows(&mut observer, &session).await.len(), 1);
        assert_eq!(inbox_state(&mut observer, &session).await, (1, 1, 2, 2, 2));
    })
    .await;
}

/// The real consumption path of a next-generation input on PostgreSQL:
/// the first read commits `input.received`, hands Runtime the derived view
/// and persists the declaration; a re-submission while the Run is open is
/// read by the step-boundary intake under its own source key.
#[tokio::test]
async fn postgres_pending_input_is_read_by_the_first_open_and_a_later_resubmission() {
    isolated(|fixture| async move {
        let Fixture {
            provider,
            mut observer,
            session,
        } = fixture;
        let config = declaration();
        let (_, first) =
            provider.submit_pending_message(message(&session, "twice", &config)).await.unwrap();
        let first = delivered(first, Some(target(&session)));
        assert_eq!(provider.session_input_status(PRODUCT, &session, "twice").await.unwrap(), InputReceiptStatus::Queued);
        let first_key = source_key_of(&mut observer, &session, "twice").await;
        assert_pending_key(&first_key, "twice");

        // Read #1 through the real lease + open_run path. Runtime receives the
        // derived view: a concrete `model` resolved from the catalog entry the
        // policy names, not the declaration.
        let token = provider
            .acquire_lease(&session, AGENT, "pending-worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = provider
            .open_run(&session, AGENT, "run-1", &token)
            .await
            .unwrap()
            .expect("a valid next-generation input starts the Run");
        assert_eq!(opened.snapshot.config["model"]["id"], "fixture", "Runtime runs the catalog entry the policy names");
        assert_eq!(opened.snapshot.config["model"]["provider"], "openai-responses");
        assert!(opened.snapshot.config.get("models").is_some(), "the public catalog stays in the view");
        assert!(opened.snapshot.config.get("__input_format").is_none(), "the format marker is not a Runtime field");
        let keys = input_source_keys(&mut observer, &session).await;
        assert_eq!(keys, vec![Some(first_key.clone())], "the open commits one input.received fact under the inbox key");
        assert!(pending_rows(&mut observer, &session).await.is_empty(), "the read removes the row");
        // The persisted declaration keeps its recorded format and the original
        // catalog; the derived `model` never lands in it.
        let persisted: String =
            query_scalar("SELECT config FROM view_agent WHERE session_id = $1 AND agent_id = $2")
                .bind(&session)
                .bind(AGENT)
                .fetch_one(&mut observer)
                .await
                .unwrap();
        let persisted: Value = serde_json::from_str(&persisted).unwrap();
        assert_eq!(persisted["__input_format"], 2, "the format marker travels with the committed declaration");
        assert!(persisted.get("models").is_some(), "the catalog is kept as declared");
        assert!(persisted.get("model").is_none(), "no derived model is persisted");
        let (run_id, _): (String, i64) = query_as(
            "SELECT run_id, config_seq FROM view_agent WHERE session_id = $1 AND agent_id = $2",
        )
        .bind(&session)
        .bind(AGENT)
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert_eq!(run_id, "run-1", "the open started the Run");

        // Same request_id again while the run is open: a new input with its own key.
        assert_eq!(provider.session_input_status(PRODUCT, &session, "twice").await.unwrap(), InputReceiptStatus::Read);
        let (_, second) =
            provider.submit_pending_message(message(&session, "twice", &config)).await.unwrap();
        let second = delivered(second, None);
        assert!(second.arrival > first.arrival);
        let second_key = source_key_of(&mut observer, &session, "twice").await;
        assert_ne!(first_key, second_key);

        // Read #2 through the real step-boundary intake. The second fact must not
        // collide with the first on journal_source_key.
        assert_eq!(provider.session_input_status(PRODUCT, &session, "twice").await.unwrap(), InputReceiptStatus::Queued);
        let intake = provider
            .intake_step(&session, AGENT, "run-1", &token)
            .await
            .unwrap();
        assert_eq!(provider.session_input_status(PRODUCT, &session, "twice").await.unwrap(), InputReceiptStatus::Read);
        assert_eq!(intake.messages.len(), 1);
        assert_eq!(
            input_source_keys(&mut observer, &session).await,
            vec![Some(first_key), Some(second_key)]
        );
        let request_ids: Vec<String> = query_scalar(
            "SELECT content::json->>'request_id' FROM journal
             WHERE session_id = $1 AND agent_id = $2 AND type = 'input.received'
             ORDER BY seq",
        )
        .bind(&session)
        .bind(AGENT)
        .fetch_all(&mut observer)
        .await
        .unwrap();
        assert_eq!(request_ids, Vec::<String>::from(["twice".to_owned(), "twice".to_owned()]));
        let rejected: i64 = query_scalar("SELECT count(*) FROM journal WHERE type = 'input.rejected'")
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(rejected, 0, "a valid declaration is never refused");
    })
    .await;
}

/// A next-generation input whose declaration names a model the catalog does
/// not carry is refused when it is read. The refusal is one standalone
/// `input.rejected` fact committed by the same statement that removes the
/// inbox row; it starts no Run, changes no configuration, and releases the
/// lease. A valid input beside it still starts the Run.
#[tokio::test]
async fn postgres_pending_input_with_an_invalid_reference_is_rejected_atomically() {
    isolated(|fixture| async move {
        let Fixture {
            provider,
            mut observer,
            session,
        } = fixture;
        // The policy names a catalog entry that does not exist.
        let mut invalid = declaration();
        invalid.insert(
            "agent".into(),
            serde_json::json!({"model_policy": {"model_id": "missing-model"}}),
        );
        let (_, refused) =
            provider.submit_pending_message(message(&session, "invalid", &invalid)).await.unwrap();
        let refused = delivered(refused, Some(target(&session)));
        let refused_key = source_key_of(&mut observer, &session, "invalid").await;
        assert_pending_key(&refused_key, "invalid");

        // A refusal never wakes a Run: the open commits the refusal and
        // releases the lease instead of starting anything.
        assert_eq!(provider.session_input_status(PRODUCT, &session, "invalid").await.unwrap(), InputReceiptStatus::Queued);
        let token = provider
            .acquire_lease(&session, AGENT, "refusal-reader")
            .await
            .unwrap()
            .unwrap()
            .token;
        assert!(
            provider.open_run(&session, AGENT, "run-refused", &token).await.unwrap().is_none(),
            "a refused input does not start a Run"
        );
        // Same transaction: the row is gone and exactly one rejection fact exists.
        assert!(pending_rows(&mut observer, &session).await.is_empty(), "the refused row is removed");
        assert_eq!(provider.session_input_status(PRODUCT, &session, "invalid").await.unwrap(), InputReceiptStatus::Rejected);
        let facts: Vec<(String, Option<String>, Option<String>, Option<i64>)> = query_as(
            "SELECT type, source_key, run_id, step FROM journal
             WHERE session_id = $1 AND agent_id = $2 AND type IN ('input.received', 'input.rejected')
             ORDER BY seq",
        )
        .bind(&session)
        .bind(AGENT)
        .fetch_all(&mut observer)
        .await
        .unwrap();
        assert_eq!(
            facts,
            vec![("input.rejected".to_owned(), Some(refused_key.clone()), None, None)],
            "one standalone refusal under the inbox key, belonging to no Run and no step"
        );
        let content: Value = query_scalar(
            "SELECT content::json FROM journal WHERE session_id = $1 AND agent_id = $2 AND type = 'input.rejected'",
        )
        .bind(&session)
        .bind(AGENT)
        .fetch_one(&mut observer)
        .await
        .unwrap();
        assert_eq!(content["request_id"], "invalid");
        assert_eq!(content["received_at"], refused.received_at);
        assert_eq!(content["kind"], "message");
        assert_eq!(content["error"]["code"], "INVALID_CONFIG");
        let reason = content["error"]["message"].as_str().unwrap();
        assert!(!reason.is_empty(), "the refusal names the field");
        // The configuration in force is untouched and the agent never ran.
        let persisted: Option<String> =
            query_scalar("SELECT config FROM view_agent WHERE session_id = $1 AND agent_id = $2")
                .bind(&session)
                .bind(AGENT)
                .fetch_one(&mut observer)
                .await
                .unwrap();
        assert!(persisted.is_none(), "a refusal changes no configuration");
        let status: String =
            query_scalar("SELECT status FROM view_agent WHERE session_id = $1 AND agent_id = $2")
                .bind(&session)
                .bind(AGENT)
                .fetch_one(&mut observer)
                .await
                .unwrap();
        assert_eq!(status, "idle");
        let after = provider
            .acquire_lease(&session, AGENT, "after-refusal")
            .await
            .unwrap()
            .expect("the refusal-only open released its lease");
        assert!(
            provider.release_lease(&session, AGENT, &after.token).await.unwrap(),
            "the probe lease is released so the agent is idle and unleased again"
        );

        // The refused request number admits again as a new input: the earlier
        // one left the inbox, so nothing pending answers to it. The agent is
        // idle and unleased, so the new delivery can wake it.
        let (_, again) =
            provider.submit_pending_message(message(&session, "invalid", &invalid)).await.unwrap();
        delivered(again, Some(target(&session)));

        // A valid declaration beside a refused one: the refusal is retired by
        // the same open that starts the Run on the valid input.
        let config = declaration();
        let (_, valid) =
            provider.submit_pending_message(message(&session, "valid", &config)).await.unwrap();
        // The agent is idle with a pending row, so this delivery can wake it.
        delivered(valid, Some(target(&session)));
        let mixed = provider.acquire_lease(&session, AGENT, "mixed").await.unwrap().unwrap().token;
        let opened = provider
            .open_run(&session, AGENT, "run-mixed", &mixed)
            .await
            .unwrap()
            .expect("the valid input starts the Run");
        assert_eq!(opened.snapshot.config["model"]["id"], "fixture");
        let kinds: Vec<(String, String)> = query_as(
            "SELECT type, content::json->>'request_id' FROM journal
             WHERE session_id = $1 AND agent_id = $2 AND type IN ('input.received', 'input.rejected')
             ORDER BY seq",
        )
        .bind(&session)
        .bind(AGENT)
        .fetch_all(&mut observer)
        .await
        .unwrap();
        assert_eq!(
            kinds,
            vec![
                ("input.rejected".to_owned(), "invalid".to_owned()),
                ("input.rejected".to_owned(), "invalid".to_owned()),
                ("input.received".to_owned(), "valid".to_owned()),
            ],
            "both refusals precede the one read, in arrival order"
        );
        assert!(pending_rows(&mut observer, &session).await.is_empty());
    })
    .await;
}
