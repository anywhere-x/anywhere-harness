#![cfg(feature = "database-contract-tests")]
// @proves IB-03 W-02 CF-21 CF-23

//! Next-generation product input (`POST /sessions/inputs/submit`) on MySQL:
//! durable admission into the main agent's inbox, pending-input
//! deduplication, and the next-generation *read* (intake). Mirrors the SQLite
//! cases of `providers/sqlite/admission/tests.rs` (`pending_submit_*`) and
//! `providers/sqlite/run/tests.rs` on a real isolated MySQL.
//!
//! Two stages, one delivery. The public route calls the same trait override
//! directly, so admission and intake must land together: admission alone would
//! accept inputs that can never be read.
//!
//! * **Admission**: `pending_submit_*`.
//! * **Intake**: `all_refused_inputs_*`, `a_refused_input_does_not_block_*`,
//!   `an_active_run_keeps_*`, `equivalent_catalog_*`,
//!   `public_status_summarizes_*`.
//!   A declaration the resolver refuses becomes an `input.rejected` fact in the
//!   transaction that removes it — no Run, no step, no configuration change —
//!   and never blocks a valid input beside it. A valid declaration is persisted
//!   as written (with its `__input_format` marker) and the Runtime view is
//!   derived from it at read time and on every later reload.

use std::{env, future::Future, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, ClaimedRun, CreateSessionWithBackground,
        CreationBackground, InboxReceipt,
        LeaseStore, MessageAdmission, NewSession, NormalizedImage, PendingCompactionConfig,
        PendingMessagePreflight, PreparedUserMessage, ProductSource,
        ReceiptVersions, RunClaimStore, RunIntakeStore, RunWriteGuard, ScheduledAdmission,
        ScheduledAdmissionStore, SessionAdmission, StoreError, WakeTarget, WithdrawPendingInput,
        WithdrawPendingOutcome, WithdrawStore, observe::{InputReceiptStatus, ObserveStore},
    },
};
use serde_json::{Map, Value, json};
use sqlx_core::{
    connection::{ConnectOptions, Connection},
    executor::Executor,
    query::query,
    query_as::query_as,
    query_scalar::query_scalar,
    raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "pending-admission-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const BUDGET: Duration = Duration::from_secs(10);

struct Fixture {
    provider: MysqlProvider,
    worker: MysqlProvider,
    observer: MySqlConnection,
    session: String,
    /// The scoped connection of this test's one-off database, for a "restart".
    options: MySqlConnectOptions,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("database contract tests require ANYWHERE_TEST_MYSQL_URL")
        .parse::<MySqlConnectOptions>()
        .expect("invalid MySQL test connection configuration")
        .disable_statement_logging();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("pending_admission_{}", suffix.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let options = options.database(&database);
    let run = tokio::spawn(async move {
        let provider = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        provider.initialize_schema().await.unwrap();
        let worker = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let mut observer = MySqlConnection::connect_with(&options).await.unwrap();
        query(
            "INSERT INTO products (id, name, public_key_pem, created_at)
               VALUES (?, 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
        )
        .bind(PRODUCT.product_id)
        .execute(&mut observer)
        .await
        .unwrap();
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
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
            worker,
            observer,
            session,
            options,
        })
        .await;
    })
    .await;
    query(&format!("DROP DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    run.unwrap();
}

impl Fixture {
    /// A next-generation product input. `agent_id` is a placeholder on purpose:
    /// the entry point may not know the main agent, and admission must ignore it.
    fn pending<'a>(
        &'a self,
        request_id: &'a str,
        config: &'a Map<String, Value>,
    ) -> PreparedUserMessage<'a> {
        PreparedUserMessage {
            product: PRODUCT,
            session_id: &self.session,
            agent_id: "not-the-main-agent",
            request_id,
            body: "fixture message",
            title: None,
            config,
            metadata: None,
        }
    }

    fn target(&self) -> WakeTarget {
        WakeTarget {
            session_id: self.session.clone(),
            agent_id: AGENT.to_owned(),
            product_id: PRODUCT.product_id.to_owned(),
        }
    }

    async fn execute(&mut self, statement: &str) {
        self.observer.execute(raw_sql(statement)).await.unwrap();
    }

    async fn count(&mut self, statement: &str) -> i64 {
        query_scalar(statement)
            .fetch_one(&mut self.observer)
            .await
            .unwrap()
    }

    /// `(source_key, request_id, arrival, input_format)` of every user message, oldest first.
    async fn pending_rows(&mut self) -> Vec<(String, String, i64, i64)> {
        query_as(
            "SELECT source_key COLLATE utf8mb4_0900_ai_ci, request_id COLLATE utf8mb4_0900_ai_ci,
                    arrival, input_format
             FROM inbox WHERE session_id = ? AND agent_id = ? AND kind = 'user_message' ORDER BY arrival",
        )
        .bind(&self.session)
        .bind(AGENT)
        .fetch_all(&mut self.observer)
        .await
        .unwrap()
    }

    /// `(rev, agent_rev, inbox_rev)` of the main agent.
    async fn revisions(&mut self) -> (i64, i64, i64) {
        query_as("SELECT rev, agent_rev, inbox_rev FROM view_agent WHERE session_id = ? AND agent_id = ?")
            .bind(&self.session)
            .bind(AGENT)
            .fetch_one(&mut self.observer)
            .await
            .unwrap()
    }
}

fn delivered(result: ScheduledAdmission, wake: Option<WakeTarget>) -> InboxReceipt {
    assert_eq!(result.wake, wake);
    assert!(result.projection.is_some());
    let MessageAdmission::Delivered(receipt) = result.admission else {
        panic!("expected a new delivery, got {:?}", result.admission);
    };
    receipt
}

/// Every next-generation source key is a random 128-bit identity in its own
/// namespace, never derived from the product's `request_id`.
fn assert_pending_key(key: &str, request_id: &str) {
    let hex = key
        .strip_prefix("product-input:")
        .unwrap_or_else(|| panic!("{key} lacks the namespace"));
    assert_eq!(hex.len(), 32, "{key} is not a 128-bit identity");
    assert!(
        hex.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "{key} is not hex"
    );
    assert!(
        !key.contains(request_id),
        "{key} must not embed the request_id"
    );
}

#[tokio::test]
async fn pending_submit_locates_the_main_agent_and_ignores_the_request_agent_id() {
    isolated(|mut fixture| async move {
        let config = Map::new();
        let (main_agent, result) = fixture
            .provider
            .submit_pending_message(fixture.pending("first", &config))
            .await
            .unwrap();
        assert_eq!(main_agent, AGENT);
        let receipt = delivered(result, Some(fixture.target()));
        let rows = fixture.pending_rows().await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, "first");
        assert_eq!(rows[0].2, receipt.arrival);
        assert_eq!(rows[0].3, 2, "next-generation rows declare input_format = 2");
        assert_pending_key(&rows[0].0, "first");
        // The product's own request number stays in its column, verbatim.
        let stored: (String, String, String, i64) = query_as(
            "SELECT agent_id COLLATE utf8mb4_0900_ai_ci, body, request_id COLLATE utf8mb4_0900_ai_ci,
                    input_format FROM inbox WHERE arrival = ?",
        )
        .bind(receipt.arrival)
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(stored, (AGENT.to_owned(), "fixture message".to_owned(), "first".to_owned(), 2));
        assert_eq!(fixture.revisions().await, (2, 2, 2), "one committed delivery advances the three revisions once");
    })
    .await;
}

#[tokio::test]
async fn mysql_pending_compaction_preserves_configuration_and_the_first_instruction() {
    use anywhere_engine_store::store::PendingCompactionConfig;

    isolated(|mut fixture| async move {
        let config = Map::new();
        let patch = serde_json::json!({"agent":{"label":"compact fixture"}});
        let patch = patch.as_object().unwrap();
        let request = fixture.pending("compact-first", &config);
        let (agent, result) = fixture.provider
            .submit_pending_compaction(request, PendingCompactionConfig::Inherited, Some(""))
            .await
            .unwrap();
        assert_eq!(agent, AGENT);
        let receipt = delivered(result, Some(fixture.target()));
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
            delivered(result, Some(fixture.target()));
        }

        let rows: Vec<(String, i64, bool, bool, String)> = query_as(
            "SELECT request_id COLLATE utf8mb4_0900_ai_ci, input_format, compaction_intent, into_model_input, body
             FROM inbox WHERE session_id = ? AND agent_id = ? ORDER BY arrival",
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
            assert_eq!(serde_json::from_slice::<Value>(body.as_bytes()).unwrap(), expected.2);
        }
    })
    .await;
}

#[tokio::test]
async fn mysql_pending_message_preflight_reads_current_config_after_consumption() {
    isolated(|fixture| async move {
        let original = resolvable_config();
        let mut current = original.clone();
        current["agent"]["label"] = Value::String("current".into());
        let preflight = |product| fixture.provider.pending_message_preflight(product, &fixture.session, "images");
        assert_eq!(preflight(PRODUCT).await.unwrap(), PendingMessagePreflight::Ready {
            agent_id: AGENT.into(), config: None,
        });
        fixture.provider.submit_pending_message(fixture.pending("images", &original)).await.unwrap();
        fixture.provider.submit_pending_message(fixture.pending("newer", &current)).await.unwrap();
        assert_eq!(preflight(PRODUCT).await.unwrap(), PendingMessagePreflight::Pending);
        assert!(matches!(
            preflight(ProductSource { product_key_version: 99, ..PRODUCT }).await,
            Err(StoreError::UnverifiedProduct)
        ));
        let lease = fixture.provider.acquire_lease(&fixture.session, AGENT, "worker").await.unwrap().unwrap();
        fixture.provider.open_run(&fixture.session, AGENT, "active", &lease.token).await.unwrap().unwrap();
        let PendingMessagePreflight::Ready { agent_id, config: Some(config) } =
            preflight(PRODUCT).await.unwrap() else {
                panic!("expected current configuration after intake");
            };
        assert_eq!(agent_id, AGENT);
        assert_eq!(config["agent"], current["agent"]);
    }).await;
}

#[tokio::test]
async fn pending_submit_with_the_same_request_id_keeps_the_first_pending_input() {
    isolated(|mut fixture| async move {
        let config = Map::new();
        let (main_agent, first) = fixture
            .provider
            .submit_pending_message(fixture.pending("same", &config))
            .await
            .unwrap();
        assert_eq!(main_agent, AGENT);
        let receipt = delivered(first, Some(fixture.target()));
        let before = fixture.revisions().await;

        // A different body under the same pending request_id does not replace the first.
        let mut different = fixture.pending("same", &config);
        different.body = "a different body entirely";
        assert_eq!(
            fixture
                .provider
                .submit_pending_message(different)
                .await
                .unwrap(),
            (
                AGENT.to_owned(),
                ScheduledAdmission {
                    admission: MessageAdmission::AlreadyDelivered(receipt),
                    wake: None,
                    projection: None,
                }
            )
        );
        let rows = fixture.pending_rows().await;
        assert_eq!(rows.len(), 1);
        let stored_body: String = query_scalar("SELECT body FROM inbox WHERE request_id = 'same'")
            .fetch_one(&mut fixture.observer)
            .await
            .unwrap();
        assert_eq!(stored_body, "fixture message");
        assert_eq!(
            fixture.revisions().await,
            before,
            "a kept duplicate must not bump any revision"
        );
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox_receipt").await, 1);
        assert_eq!(fixture.provider.withdraw_pending_input(WithdrawPendingInput {
            product: PRODUCT, session_id: &fixture.session, input_request_id: "Same",
            expected_arrival: None,
        }).await.unwrap(), WithdrawPendingOutcome::NotFound);
        assert!(matches!(fixture.provider.withdraw_pending_input(WithdrawPendingInput {
            product: PRODUCT, session_id: &fixture.session, input_request_id: "same",
            expected_arrival: None,
        }).await.unwrap(), WithdrawPendingOutcome::Withdrawn { .. }));
    })
    .await;
}

// @proves RQ-01 SK-03
#[tokio::test]
async fn mysql_pending_request_id_keeps_the_first_admission_whatever_the_retry_carries() {
    // RQ-01, SK-03, shared three-provider contract: product input is
    // deduplicated by session while it is pending, and the same id returns
    // the original admission result *and keeps the content of the first
    // admission*. The pending request number is an idempotency key, not a
    // content fingerprint: a retry that differs in body, title, configuration,
    // metadata, attachments or compaction intent is answered with the first
    // receipt and changes nothing.
    isolated(|mut fixture| async move {
        let config = resolvable_config();
        let (main_agent, first) = fixture.provider.submit_pending_message(fixture.pending("idem-1", &config)).await.unwrap();
        assert_eq!(main_agent, AGENT);
        let receipt = delivered(first, Some(fixture.target()));
        let before = fixture.revisions().await;
        let metadata = json!({"trace": {"step": [2, 1]}, "tags": []});
        let image = NormalizedImage {
            device_id: "test-device".into(),
            path: format!("/fixture/media/{:0>64x}.png", 0),
            mime_type: "image/png".into(),
            filename: "user-image-0.png".into(),
            size: 1_024,
            tokens_estimated: Some(64),
        };
        let request = fixture.pending("idem-1", &config);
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
        kept(fixture.provider.submit_pending_message(PreparedUserMessage { config: &unresolvable_config(), ..request }).await.unwrap().1, "config");
        // Different metadata.
        kept(fixture.provider.submit_pending_message(PreparedUserMessage { metadata: metadata.as_object(), ..request }).await.unwrap().1, "metadata");
        // Different attachments.
        kept(fixture.provider.submit_pending_message_with_images(request, &[image]).await.unwrap().1, "attachments");
        // A different input kind under the same id: a compaction instruction.
        kept(fixture.provider.submit_pending_compaction(request, PendingCompactionConfig::Inherited, Some("keep")).await.unwrap().1, "compaction_intent");
        assert_eq!(fixture.revisions().await, before, "a kept duplicate bumps nothing");
        let rows = fixture.pending_rows().await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, "idem-1");
        let (body, stored_config, stored_metadata, stored_attachments, compaction): (
            String, String, Option<String>, Option<String>, bool,
        ) = query_as(
            "SELECT body COLLATE utf8mb4_0900_ai_ci, config COLLATE utf8mb4_0900_ai_ci,
                    metadata COLLATE utf8mb4_0900_ai_ci, attachments COLLATE utf8mb4_0900_ai_ci, compaction_intent
             FROM inbox WHERE session_id = ? AND agent_id = ? AND request_id = ?",
        )
        .bind(&fixture.session).bind(AGENT).bind("idem-1")
        .fetch_one(&mut fixture.observer).await.unwrap();
        assert_eq!(body, "fixture message");
        assert_eq!(serde_json::from_str::<Value>(&stored_config).unwrap(), Value::Object(config));
        assert_eq!(stored_metadata, None, "the first admission carried no metadata");
        assert_eq!(stored_attachments, None, "the first admission carried no attachments");
        assert!(!compaction, "the first admission was no compaction instruction");
    })
    .await;
}

#[tokio::test]
async fn pending_submit_after_withdrawal_admits_a_new_input_with_its_own_source_key() {
    isolated(|mut fixture| async move {
        let config = Map::new();
        let (_, first) = fixture
            .provider
            .submit_pending_message(fixture.pending("again", &config))
            .await
            .unwrap();
        let receipt = delivered(first, Some(fixture.target()));
        let first_key = fixture.pending_rows().await.remove(0).0;
        assert_pending_key(&first_key, "again");

        assert_eq!(fixture.provider.session_input_status(PRODUCT, &fixture.session, "again").await.unwrap(), InputReceiptStatus::Queued);
        let before = fixture.revisions().await;
        for different_id in ["Again", "again "] {
            let request = WithdrawPendingInput {
                product: PRODUCT,
                session_id: &fixture.session,
                input_request_id: different_id,
                expected_arrival: None,
            };
            assert_eq!(fixture.provider.withdraw_pending_input(request).await.unwrap(), WithdrawPendingOutcome::NotFound);
        }
        assert_eq!(fixture.revisions().await, before);
        let request = WithdrawPendingInput {
            product: PRODUCT,
            session_id: &fixture.session,
            input_request_id: "again",
            expected_arrival: None,
        };
        assert_eq!(
            fixture.provider.withdraw_pending_input(request).await.unwrap(),
            WithdrawPendingOutcome::Withdrawn {
                agent_id: AGENT.to_owned(),
                versions: ReceiptVersions { previous: before.0, committed: before.0 + 1 },
            },
        );
        assert!(fixture.pending_rows().await.is_empty());
        assert_eq!(fixture.count("SELECT count(*) FROM inbox_receipt").await, 0);
        assert_eq!(fixture.count("SELECT count(*) FROM journal").await, 1);
        assert_eq!(fixture.revisions().await, (before.0 + 1, before.1 + 1, before.2 + 1));

        assert_eq!(fixture.provider.session_input_status(PRODUCT, &fixture.session, "again").await.unwrap(), InputReceiptStatus::Unknown);
        let (_, second) = fixture
            .provider
            .submit_pending_message(fixture.pending("again", &config))
            .await
            .unwrap();
        let second = delivered(second, Some(fixture.target()));
        assert!(second.arrival > receipt.arrival);
        let rows = fixture.pending_rows().await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, "again");
        assert_eq!(rows[0].2, second.arrival);
        assert_pending_key(&rows[0].0, "again");
        assert_ne!(
            first_key, rows[0].0,
            "each real delivery gets its own stable key"
        );
    })
    .await;
}

#[tokio::test]
async fn pending_withdrawal_and_active_run_intake_have_one_winner() {
    isolated(|mut fixture| async move {
        let config = resolvable_config();
        fixture.submit("start", &config).await;
        let ClaimedRun::Opened { grant, run } = fixture.claim_run("active-run").await else {
            panic!("the first input must start the Run");
        };
        fixture.submit("race", &config).await;
        let before = fixture.revisions().await;
        let session = fixture.session.clone();
        let request = WithdrawPendingInput {
            product: PRODUCT,
            session_id: &session,
            input_request_id: "race",
            expected_arrival: None,
        };
        let (withdrawal, read_in) = tokio::join!(
            fixture.provider.withdraw_pending_input(request),
            fixture.worker.intake_step(&session, AGENT, &run.run_id, &grant.token),
        );
        let read_in = read_in.unwrap();
        let received = fixture.count("SELECT count(*) FROM journal WHERE type = 'input.received'").await;
        match withdrawal.unwrap() {
            WithdrawPendingOutcome::Withdrawn { agent_id, versions } => {
                assert_eq!(agent_id, AGENT);
                assert_eq!(versions, ReceiptVersions { previous: before.0, committed: before.0 + 1 });
                assert!(read_in.messages.is_empty());
                assert_eq!(received, 1);
            }
            WithdrawPendingOutcome::NotFound => {
                assert_eq!(read_in.messages.len(), 1);
                assert_eq!(received, 2);
            }
        }
        assert!(fixture.pending_rows().await.is_empty());
        assert_eq!(fixture.count("SELECT count(*) FROM inbox_receipt").await, 0);
        let after = fixture.revisions().await;
        assert_eq!(fixture.provider.withdraw_pending_input(request).await.unwrap(), WithdrawPendingOutcome::NotFound);
        assert_eq!(fixture.revisions().await, after);
    }).await;
}

#[tokio::test]
async fn pending_submit_keeps_the_authorization_gates() {
    isolated(|mut fixture| async move {
        let config = Map::new();
        // A session in the same database that belongs to another product.
        fixture
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
                 VALUES ('another-product', 'fixture', 'fixture', '2026-01-01T00:00:00Z');
                 INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                     folded_through, rev, agent_rev, inbox_rev)
                 VALUES ('s-foreign', 'm', 'another-product', 'created', 'idle', 1, 1, 1, 0)",
            )
            .await;
        let mut forbidden = fixture.pending("forbidden", &config);
        forbidden.session_id = "s-foreign";
        assert!(matches!(
            fixture.provider.submit_pending_message(forbidden).await,
            Err(StoreError::Forbidden)
        ));
        // No main agent at all for this session.
        let mut stranger = fixture.pending("stranger", &config);
        stranger.session_id = "s-does-not-exist";
        assert!(matches!(
            fixture.provider.submit_pending_message(stranger).await,
            Err(StoreError::AgentNotFound)
        ));
        // A stale product authorization version.
        let mut revoked = fixture.pending("revoked", &config);
        revoked.product.product_auth_version = 2;
        assert!(matches!(
            fixture.provider.submit_pending_message(revoked).await,
            Err(StoreError::UnverifiedProduct)
        ));
        // An expired product authorization.
        let mut expired = fixture.pending("expired", &config);
        expired.product.expires_at = 0.0;
        assert!(matches!(
            fixture.provider.submit_pending_message(expired).await,
            Err(StoreError::UnverifiedProduct)
        ));
        fixture
            .execute(&format!(
                "INSERT INTO archive_block (session_id, agent_id, packed_at, product_id, payload) VALUES ('{}', '{}', 0, '{}', X'00')",
                fixture.session, AGENT, PRODUCT.product_id
            ))
            .await;
        let archived = fixture.pending("archived", &config);
        assert!(matches!(
            fixture.provider.submit_pending_message(archived).await,
            Err(StoreError::SessionArchived)
        ));
        fixture.execute("UPDATE archive_block SET payload = NULL").await;
        assert!(matches!(
            fixture.provider.submit_pending_message(fixture.pending("archived", &config)).await,
            Err(StoreError::AgentNotFound)
        ));
        // None of the rejected submissions left a row or moved a revision.
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox_receipt").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM journal WHERE type <> 'session.created'").await, 0);
        let revision: i64 = query_scalar("SELECT rev FROM view_agent WHERE session_id = ?")
            .bind(&fixture.session)
            .fetch_one(&mut fixture.observer)
            .await
            .unwrap();
        assert_eq!(revision, 1);
    })
    .await;
}

#[tokio::test]
async fn pending_submit_waits_for_a_current_product_version_to_be_available() {
    isolated(|mut fixture| async move {
        let config = Map::new();
        let before = fixture.revisions().await;
        let mut rotation = fixture.observer.begin().await.unwrap();
        query("UPDATE products SET product_key_version = 2 WHERE id = ?")
            .bind(PRODUCT.product_id)
            .execute(&mut *rotation)
            .await
            .unwrap();

        assert!(matches!(
            fixture.provider.submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &fixture.session,
                agent_id: AGENT,
                request_id: "during-rotation",
                body: "fixture message",
                title: None,
                config: &config,
                metadata: None,
            }).await,
            Err(StoreError::Retryable(_))
        ));
        rotation.commit().await.unwrap();

        assert!(matches!(
            fixture.provider.submit_pending_message(fixture.pending("during-rotation", &config)).await,
            Err(StoreError::UnverifiedProduct)
        ));
        assert!(fixture.pending_rows().await.is_empty());
        assert_eq!(fixture.revisions().await, before);

        let mut current = fixture.pending("during-rotation", &config);
        current.product.product_key_version = 2;
        let (_, result) = fixture.provider.submit_pending_message(current).await.unwrap();
        delivered(result, Some(fixture.target()));
        assert_eq!(fixture.pending_rows().await.len(), 1);
    }).await;
}

#[tokio::test]
async fn pending_submit_is_idempotent_across_a_lost_reply() {
    isolated(|mut fixture| async move {
        let config = Map::new();
        let message = fixture.pending("retry", &config);
        let (_, first) = fixture
            .provider
            .submit_pending_message(message)
            .await
            .unwrap();
        let receipt = delivered(first, Some(fixture.target()));
        // The caller retries the identical request after losing the reply, on another
        // connection (another node), while the row is still pending.
        let (_, replay) = fixture
            .worker
            .submit_pending_message(message)
            .await
            .unwrap();
        assert_eq!(
            replay,
            ScheduledAdmission {
                admission: MessageAdmission::AlreadyDelivered(receipt),
                wake: None,
                projection: None,
            }
        );
        assert_eq!(fixture.pending_rows().await.len(), 1);
    })
    .await;
}

#[tokio::test]
async fn pending_submit_rolls_back_when_the_projection_or_commit_fails() {
    isolated(|mut fixture| async move {
        let config = Map::new();
        fixture
            .execute(
                "CREATE TRIGGER fixture_projection_failure BEFORE UPDATE ON view_agent
                 FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture projection failure'",
            )
            .await;
        assert!(matches!(
            fixture.provider.submit_pending_message(fixture.pending("failing", &config)).await,
            Err(StoreError::Backend(_))
        ));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 0);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox_receipt").await, 0);
        assert_eq!(fixture.revisions().await, (1, 1, 0));
        fixture.execute("DROP TRIGGER fixture_projection_failure").await;
        let (_, recovered) = fixture
            .provider
            .submit_pending_message(fixture.pending("failing", &config))
            .await
            .unwrap();
        delivered(recovered, Some(fixture.target()));
        assert_eq!(fixture.revisions().await, (2, 2, 2));
    })
    .await;
}

/// One catalogue entry that satisfies `catalog_config::resolve`.
fn catalogue_model(id: &str, level: Option<&str>) -> Value {
    let mut model = json!({
        "id": id, "name": "fixture-model", "provider": "openai-responses",
        "base_url": "https://model.example.com/v1",
        "api_key": {"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": "opaque"}},
        "context_window_tokens": 64000, "max_tokens": 4096, "input_types": ["text/plain"],
    });
    if let Some(level) = level {
        model["default_thinking_level"] = json!(level);
        model["thinking_levels"] =
            json!([{"id": level, "extra_body": {"reasoning": {"effort": level}}}]);
    }
    model
}

/// Resolvable: the policy names the one catalogue entry.
fn resolvable_config() -> Map<String, Value> {
    json!({
        "models": [catalogue_model("deep", Some("high"))],
        "agent": {
            "name": "assistant", "system_prompt": "Answer briefly.",
            "model_policy": {"model_id": "deep"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

/// Unresolvable: two catalogue entries and no policy selects between them.
fn unresolvable_config() -> Map<String, Value> {
    json!({
        "models": [catalogue_model("deep", None), catalogue_model("fast", None)],
        "agent": {"name": "assistant", "model_policy": null},
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

impl Fixture {
    /// The journal facts of one type, oldest first: `(seq, run_id, step, content)`.
    async fn facts(&mut self, kind: &str) -> Vec<(i64, Option<String>, Option<i64>, Value)> {
        query_as::<_, (i64, Option<String>, Option<i64>, String)>(
            "SELECT seq, run_id COLLATE utf8mb4_0900_ai_ci, step, content FROM journal
             WHERE session_id = ? AND agent_id = ? AND type = ? ORDER BY seq",
        )
        .bind(&self.session)
        .bind(AGENT)
        .bind(kind)
        .fetch_all(&mut self.observer)
        .await
        .unwrap()
        .into_iter()
        .map(|(seq, run_id, step, content)| {
            (seq, run_id, step, serde_json::from_str(&content).unwrap())
        })
        .collect()
    }

    /// `(status, run_id, config, config_request_id)`.
    async fn agent(&mut self) -> (String, Option<String>, Option<String>, Option<String>) {
        query_as(
            "SELECT status COLLATE utf8mb4_0900_ai_ci, run_id COLLATE utf8mb4_0900_ai_ci, config,
                    config_request_id COLLATE utf8mb4_0900_ai_ci
             FROM view_agent WHERE session_id = ? AND agent_id = ?",
        )
        .bind(&self.session)
        .bind(AGENT)
        .fetch_one(&mut self.observer)
        .await
        .unwrap()
    }

    async fn lease_held(&mut self) -> bool {
        self.count("SELECT COUNT(*) FROM lease").await == 1
    }

    async fn submit(&self, request_id: &str, config: &Map<String, Value>) -> InboxReceipt {
        let (_, result) = self
            .provider
            .submit_pending_message(self.pending(request_id, config))
            .await
            .unwrap();
        let MessageAdmission::Delivered(receipt) = result.admission else {
            panic!("expected a new delivery, got {:?}", result.admission);
        };
        receipt
    }

    async fn claim_run(&self, run_id: &str) -> ClaimedRun {
        self.worker
            .claim_and_open_run_guarded(
                PRODUCT.product_id,
                &self.session,
                AGENT,
                run_id,
                "worker",
                RunWriteGuard::unrestricted(),
            )
            .await
            .unwrap()
    }

    /// The public model summary `(id, name, provider, thinking_level)`, through the
    /// committed read.
    async fn public_model(&self) -> (Option<String>, String, String, Option<String>) {
        self.agent_model()
            .await
            .expect("a read next-generation input gives the agent a model summary")
    }

    async fn agent_model(&self) -> Option<(Option<String>, String, String, Option<String>)> {
        self.provider
            .agents(PRODUCT, &self.session)
            .await
            .unwrap()
            .into_iter()
            .find(|agent| agent.agent_id == AGENT)
            .expect("the main agent is in its own directory")
            .model
            .map(|model| (model.id, model.name, model.provider, model.thinking_level))
    }
}

// Both inputs leave the inbox in a single claim transaction. The agent stays
// idle and releases its credential without starting a Run.
#[tokio::test]
async fn all_refused_inputs_release_the_claim_and_start_no_run() {
    isolated(|mut fixture| async move {
        fixture.submit("bad-1", &unresolvable_config()).await;
        fixture.submit("bad-2", &unresolvable_config()).await;
        let before = fixture.agent().await;
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 2);

        assert_eq!(fixture.provider.session_input_status(PRODUCT, &fixture.session, "bad-1").await.unwrap(), InputReceiptStatus::Queued);
        let claimed = fixture.claim_run("never-started").await;
        assert!(matches!(claimed, ClaimedRun::Idle), "{claimed:?}");
        assert!(!fixture.lease_held().await, "an idle claim releases its credential");

        assert_eq!(fixture.provider.session_input_status(PRODUCT, &fixture.session, "bad-1").await.unwrap(), InputReceiptStatus::Rejected);
        let rejected = fixture.facts("input.rejected").await;
        assert_eq!(rejected.len(), 2);
        for ((_seq, run_id, step, content), request_id) in rejected.iter().zip(["bad-1", "bad-2"]) {
            assert!(run_id.is_none(), "no Run exists to own the refusal");
            assert!(step.is_none(), "a refusal carries no step");
            assert_eq!(content["request_id"], request_id);
            assert!(content["received_at"].as_f64().is_some_and(|t| t > 0.0));
            assert_eq!(content["kind"], "message");
            assert_eq!(content["error"]["code"], "INVALID_CONFIG");
            assert!(
                content["error"]["message"].as_str().is_some_and(|m| !m.trim().is_empty()),
                "the refusal carries a public safe reason"
            );
            assert_eq!(content.as_object().unwrap().len(), 4, "no other field leaks: {content}");
        }
        assert!(fixture.facts("input.received").await.is_empty());
        assert!(fixture.facts("run.started").await.is_empty());
        let (status, run_id, config, _) = fixture.agent().await;
        assert_eq!(status, "idle");
        assert!(run_id.is_none());
        assert_eq!(config, before.2, "the effective configuration is untouched");
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 0, "both refused inputs left the inbox");
        // The timeline shows the refusals beside no Run.
        let cards: i64 = fixture
            .count("SELECT COUNT(*) FROM view_timeline WHERE kind = 'input.rejected' AND run_id IS NULL")
            .await;
        assert_eq!(cards, 2);
    })
    .await;
}

// A valid input starts the Run and sets its configuration even when an earlier
// input in the same batch is rejected.
#[tokio::test]
async fn a_refused_input_does_not_block_a_valid_one_in_the_same_batch() {
    isolated(|mut fixture| async move {
        // Arrival order: the refused input is first, so it would have been the
        // waking input had it not been refused.
        fixture.submit("bad", &unresolvable_config()).await;
        fixture.submit("good", &resolvable_config()).await;

        let ClaimedRun::Opened { run, .. } = fixture.claim_run("started-run").await else {
            panic!("the valid input must start the Run");
        };
        assert_eq!(run.run_id, "started-run");
        assert_eq!(
            run.snapshot.version.journal_seq, 4,
            "creation, Run start, and two input facts"
        );
        assert!(fixture.lease_held().await);

        let rejected = fixture.facts("input.rejected").await;
        assert_eq!(rejected.len(), 1);
        assert_eq!(
            rejected[0].1, None,
            "a refusal stands on its own, even beside a Run"
        );
        assert_eq!(rejected[0].2, None, "a refusal carries no step");
        assert_eq!(rejected[0].3["request_id"], "bad");

        let received = fixture.facts("input.received").await;
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].3["request_id"], "good");
        assert_eq!(received[0].1.as_deref(), Some("started-run"));

        let started = fixture.facts("run.started").await;
        assert_eq!(started.len(), 1);
        assert_eq!(
            started[0].3["trigger"]["request_id"], "good",
            "the valid input is the trigger"
        );
        assert!(matches!(started[0].3["purpose"].as_str(), Some("normal")));

        let (status, run_id, config, _) = fixture.agent().await;
        assert_eq!(
            (status.as_str(), run_id.as_deref()),
            ("running", Some("started-run"))
        );
        let config: Value = serde_json::from_str(&config.unwrap()).unwrap();
        assert_eq!(
            config["models"][0]["id"], "deep",
            "only the valid input's configuration applies"
        );
        assert_eq!(
            config["__input_format"], 2,
            "the persisted declaration records its generation"
        );
        assert!(
            config.get("model").is_none(),
            "the declaration carries no flat model; the Runtime view does"
        );
        // The Runtime view the Run executes with is derived from the declaration.
        assert_eq!(run.snapshot.config["models"][0]["id"], "deep");
        assert_eq!(run.snapshot.config["model"]["id"], "deep");
        assert_eq!(run.snapshot.config["model"]["thinking_level"], "high");
        assert_eq!(run.snapshot.config["system_prompt"], "Answer briefly.");
        assert_eq!(run.snapshot.config["tools"], json!(["Read"]));
        assert_eq!(run.snapshot.config["context"]["window"], 64000);
        assert_eq!(run.snapshot.config["agent_name"], "assistant");
        assert!(
            run.snapshot.config.get("__input_format").is_none(),
            "the marker never reaches Runtime"
        );
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 0);
    })
    .await;
}

// A refusal is recorded at the next step boundary and leaves the active Run's
// messages and configuration untouched.
#[tokio::test]
async fn an_active_run_keeps_its_configuration_when_a_later_input_is_refused() {
    isolated(|mut fixture| async move {
        fixture.submit("good", &resolvable_config()).await;
        let ClaimedRun::Opened { grant, run } = fixture.claim_run("active-run").await else {
            panic!("the first input must start the Run");
        };
        assert_eq!(run.snapshot.config_seq, 3);
        fixture.submit("bad-late", &unresolvable_config()).await;
        // The refused input's own admission already advanced the revision once;
        // read the revision after that admission and before the intake.
        let before = fixture.agent().await;
        let admitted: i64 =
            query_scalar("SELECT rev FROM view_agent WHERE session_id = ? AND agent_id = ?")
                .bind(&fixture.session)
                .bind(AGENT)
                .fetch_one(&mut fixture.observer)
                .await
                .unwrap();
        let intake = fixture
            .worker
            .intake_step(&fixture.session, AGENT, "active-run", &grant.token)
            .await
            .unwrap();
        assert!(
            intake.messages.is_empty(),
            "a refused input never reaches the model"
        );
        assert!(
            intake.config.is_none(),
            "a refused input changes no configuration"
        );
        assert_eq!(intake.config_seq, run.snapshot.config_seq);
        assert_eq!(
            intake.version.journal_seq,
            run.snapshot.version.journal_seq + 1
        );
        assert_eq!(intake.previous.revision, u64::try_from(admitted).unwrap());
        assert_eq!(intake.version.revision, intake.previous.revision + 1);

        let rejected = fixture.facts("input.rejected").await;
        assert_eq!(rejected.len(), 1);
        assert_eq!(
            rejected[0].1, None,
            "a refusal stands on its own, even inside an active Run"
        );
        assert_eq!(rejected[0].2, None, "a refusal carries no step");
        assert_eq!(rejected[0].3["request_id"], "bad-late");

        let after = fixture.agent().await;
        assert_eq!(after.0, "running");
        assert_eq!(
            after.2, before.2,
            "the persisted configuration is byte-identical"
        );
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 0);
        assert!(
            fixture.lease_held().await,
            "the active Run keeps its credential"
        );
    })
    .await;
}

#[tokio::test]
async fn pending_submit_creates_a_new_source_after_the_first_input_is_read() {
    isolated(|mut fixture| async move {
        let config = resolvable_config();
        let first = fixture.submit("reusable", &config).await;
        assert_eq!(fixture.provider.session_input_status(PRODUCT, &fixture.session, "reusable").await.unwrap(), InputReceiptStatus::Queued);
        let first_key = fixture.pending_rows().await.remove(0).0;
        let ClaimedRun::Opened { grant, run } = fixture.claim_run("active-run").await else {
            panic!("the first input must start the Run");
        };
        assert_eq!(run.run_id, "active-run");
        assert!(fixture.pending_rows().await.is_empty());

        assert_eq!(fixture.provider.session_input_status(PRODUCT, &fixture.session, "reusable").await.unwrap(), InputReceiptStatus::Read);
        let second = fixture.submit("reusable", &config).await;
        let second_key = fixture.pending_rows().await.remove(0).0;
        assert!(second.arrival > first.arrival);
        assert_ne!(first_key, second_key);
        assert_eq!(fixture.provider.session_input_status(PRODUCT, &fixture.session, "reusable").await.unwrap(), InputReceiptStatus::Queued);
        let intake = fixture
            .worker
            .intake_step(&fixture.session, AGENT, &run.run_id, &grant.token)
            .await
            .unwrap();
        assert_eq!(fixture.provider.session_input_status(PRODUCT, &fixture.session, "reusable").await.unwrap(), InputReceiptStatus::Read);
        assert_eq!(intake.messages.len(), 1);
        assert!(fixture.pending_rows().await.is_empty());
        let keys: Vec<String> = query_scalar(
            "SELECT source_key COLLATE utf8mb4_0900_ai_ci FROM journal
             WHERE session_id = ? AND agent_id = ? AND type = 'input.received'
               AND JSON_UNQUOTE(JSON_EXTRACT(content, '$.request_id')) = ? ORDER BY seq",
        )
        .bind(&fixture.session)
        .bind(AGENT)
        .bind("reusable")
        .fetch_all(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(keys, [first_key, second_key]);
    })
    .await;
}

#[tokio::test]
async fn idle_config_update_commits_without_a_run() {
    isolated(|mut fixture| async move {
        let config = resolvable_config();
        fixture.provider.submit_pending_config_update(
            fixture.pending("configure", &config), false,
        ).await.unwrap();
        assert!(matches!(fixture.claim_run("unused-run").await, ClaimedRun::IdleIntake(_)));
        assert!(!fixture.lease_held().await);
        assert!(fixture.pending_rows().await.is_empty());
        let (status, run_id, _, source) = fixture.agent().await;
        assert_eq!(status, "idle");
        assert_eq!(run_id, None);
        assert_eq!(source.as_deref(), Some("configure"));
        let facts = fixture.facts("input.received").await;
        assert_eq!(facts.len(), 1);
        assert_eq!((facts[0].1.as_deref(), facts[0].2), (None, None));
        assert_eq!(facts[0].3["input"]["kind"], "config_update");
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
async fn equivalent_catalog_configuration_keeps_the_original_change_source() {
    isolated(|mut fixture| async move {
        let config = resolvable_config();
        fixture.submit("initial-config", &config).await;
        let ClaimedRun::Opened { grant, run } = fixture.claim_run("active-run").await else {
            panic!("the first input must start the Run");
        };

        fixture.submit("same-config", &config).await;
        let intake = fixture
            .worker
            .intake_step(&fixture.session, AGENT, "active-run", &grant.token)
            .await
            .unwrap();
        assert_eq!(intake.messages.len(), 1);
        assert!(intake.config.is_none());
        assert_eq!(intake.config_seq, run.snapshot.config_seq);
        let facts = fixture.facts("input.received").await;
        assert_eq!(facts[1].3["request_id"], "same-config");
        assert!(facts[1].3.get("config").is_none());
        let source = fixture.agent().await.3;
        assert_eq!(source.as_deref(), Some("initial-config"));
    })
    .await;
}

/// The public agent status names the model the policy selects, derived from the
/// persisted catalogue — never a flat `model` key the declaration does not have.
#[tokio::test]
async fn public_status_summarizes_the_model_selected_by_the_policy() {
    isolated(|fixture| async move {
        // Before any read the agent has no model at all.
        assert!(
            fixture
                .provider
                .agents(PRODUCT, &fixture.session)
                .await
                .unwrap()[0]
                .model
                .is_none()
        );
        fixture.submit("start", &resolvable_config()).await;
        let _ = fixture.claim_run("public-run").await;
        let model = fixture.public_model().await;
        assert_eq!(model.0.as_deref(), Some("deep"));
        assert_eq!(model.1, "fixture-model");
        assert_eq!(model.2, "openai-responses");
        assert_eq!(model.3.as_deref(), Some("high"));
    })
    .await;
}

#[tokio::test]
async fn mysql_pending_config_patch_keeps_its_format_through_archive_retry_and_withdrawal() {
    isolated(|mut fixture| async move {
        let patch = json!({"agent":{"label":"patched"}});
        let empty = Map::new();
        let (_, first) = fixture.provider.submit_pending_config_patch(
            fixture.pending("patch", &empty), patch.as_object().unwrap(),
        ).await.unwrap();
        let expected_wake = fixture.target();
        let receipt = delivered(first, Some(expected_wake));
        let rows = fixture.pending_rows().await;
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].1.as_str(), rows[0].2, rows[0].3), ("patch", receipt.arrival, 3));

        let target = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
        fixture.provider.archive_current(ArchiveSession {
            target, retention_seconds: 600.0, close_active: true, holder: "archive",
        }, "archive-pending-config").await.unwrap();
        fixture.provider.restore_current(target, "restore-pending-config").await.unwrap();
        assert_eq!(fixture.pending_rows().await, rows);

        let full = resolvable_config();
        let (_, retry) = fixture.provider.submit_pending_message(fixture.pending("patch", &full))
            .await.unwrap();
        assert_eq!(retry.admission, MessageAdmission::AlreadyDelivered(receipt));
        assert!(retry.wake.is_none());
        assert!(retry.projection.is_none());
        assert_eq!(fixture.pending_rows().await, rows);

        let withdrawal = WithdrawPendingInput {
            product: PRODUCT, session_id: &fixture.session, input_request_id: "patch",
            expected_arrival: None,
        };
        assert!(matches!(fixture.provider.withdraw_pending_input(withdrawal).await.unwrap(),
            WithdrawPendingOutcome::Withdrawn { .. }));
        assert!(fixture.pending_rows().await.is_empty());
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox_receipt").await, 0);
    }).await;
}

#[tokio::test]
async fn mysql_config_patch_intake_uses_each_committed_change_and_preserves_its_source() {
    isolated(|mut fixture| async move {
        let empty = Map::new();
        let invalid = json!({"agent":{"model_policy":{"model_id":"missing"}}});
        fixture.provider.submit_pending_config_patch(
            fixture.pending("invalid-first", &empty), invalid.as_object().unwrap(),
        ).await.unwrap();

        // A patch with no suitable base produces a refusal and leaves the
        // session idle, without a configuration or a Run.
        assert!(matches!(fixture.claim_run("idle").await, ClaimedRun::Idle));
        assert_eq!(fixture.facts("input.rejected").await[0].3["request_id"], "invalid-first");
        assert_eq!(fixture.agent().await.2, None);
        assert!(fixture.pending_rows().await.is_empty());

        let mut base = resolvable_config();
        base.get_mut("agent").unwrap()["label"] = json!("original");
        fixture.submit("full", &base).await;
        let ClaimedRun::Opened { grant, run } = fixture.claim_run("configured").await
            else { panic!("a complete configuration starts the Run") };

        let first = json!({"agent":{"label":"changed"}});
        let second = json!({"agent":{"description":"kept"}});
        let remove = json!({"remove":["/agent/label"]});
        for (id, patch) in [("first", &first), ("second", &second), ("repeat", &second), ("remove", &remove)] {
            fixture.provider.submit_pending_config_patch(
                fixture.pending(id, &empty), patch.as_object().unwrap(),
            ).await.unwrap();
        }
        let intake = fixture.worker.intake_step(
            &fixture.session, AGENT, "configured", &grant.token,
        ).await.unwrap();
        let config = intake.config.as_ref().unwrap();
        assert_eq!(config["agent"]["description"], "kept");
        assert!(!config["agent"].as_object().unwrap().contains_key("label"));
        assert_eq!(config["model"]["id"], "deep");
        assert!(intake.config_seq > run.snapshot.config_seq);
        let reloaded = fixture.worker.read_run_snapshot(
            &fixture.session, AGENT, "configured", &grant.token,
        ).await.unwrap();
        assert_eq!(&reloaded.config, config);
        assert_eq!(reloaded.config_seq, intake.config_seq);

        let formats: Vec<i64> = query_scalar(
            "SELECT format_version FROM journal WHERE type = 'input.received' ORDER BY seq",
        ).fetch_all(&mut fixture.observer).await.unwrap();
        assert_eq!(formats, [3, 4, 4, 4, 4]);
        let received = fixture.facts("input.received").await;
        assert_eq!(received[1].3["config_patch"], first);
        assert_eq!(received[2].3["config_patch"], second);
        assert!(received[3].3.get("config_patch").is_none());
        assert_eq!(received[4].3["config_patch"], remove);
        assert!(received[1..].iter().all(|(_, _, _, fact)| fact.get("config").is_none()));
        assert_eq!(fixture.agent().await.3.as_deref(), Some("remove"));

        let archived = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
        fixture.provider.archive_current(ArchiveSession {
            target: archived, retention_seconds: 600.0, close_active: true, holder: "archive",
        }, "archive-applied-config").await.unwrap();
        fixture.provider.restore_current(archived, "restore-applied-config").await.unwrap();
        let persisted: Value = serde_json::from_str(&fixture.agent().await.2.unwrap()).unwrap();
        assert_eq!(persisted["__input_format"], 2);
        assert_eq!(persisted["agent"]["description"], "kept");
        assert!(persisted["agent"].get("label").is_none());
    }).await;
}

#[tokio::test]
async fn mysql_first_valid_config_patch_recovers_catalog_selection_after_archive() {
    isolated(|fixture| async move {
        let empty = Map::new();
        fixture.provider.submit_pending_config_patch(
            fixture.pending("first-patch", &empty), &resolvable_config(),
        ).await.unwrap();
        let ClaimedRun::Opened { run, .. } = fixture.claim_run("first-run").await
            else { panic!("a complete patch can start the first Run") };
        assert_eq!(run.snapshot.config["model"]["id"], "deep");

        let target = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
        fixture.provider.archive_current(ArchiveSession {
            target, retention_seconds: 600.0, close_active: true, holder: "archive",
        }, "archive-catalog-config").await.unwrap();
        fixture.provider.restore_current(target, "restore-catalog-config").await.unwrap();
        // This input changes no field, so opening from it must use the
        // configuration rebuilt from the journal.
        fixture.provider.submit_pending_config_patch(
            fixture.pending("after-restore", &empty), &resolvable_config(),
        ).await.unwrap();
        let ClaimedRun::Opened { run, .. } = fixture.claim_run("restored-run").await
            else { panic!("the restored configuration can start a Run") };
        assert_eq!(run.snapshot.config["model"]["id"], "deep");
    }).await;
}

#[tokio::test]
async fn pending_withdrawal_respects_the_product_and_real_archive_lifecycle() {
    isolated(|mut fixture| async move {
        fixture.execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES ('foreign-product', 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
        ).await;
        let session = fixture.session.clone();
        let target = ArchiveTarget { product: PRODUCT, session_id: &session };
        let owner = WithdrawPendingInput {
            product: PRODUCT, session_id: &session, input_request_id: "pending-archive",
            expected_arrival: None,
        };
        let foreign = WithdrawPendingInput {
            product: ProductSource { product_id: "foreign-product", ..PRODUCT },
            ..owner
        };
        fixture.submit(owner.input_request_id, &resolvable_config()).await;
        let before = fixture.revisions().await;
        assert!(matches!(fixture.provider.withdraw_pending_input(foreign).await, Err(StoreError::AgentNotFound)));
        assert_eq!(fixture.revisions().await, before);
        assert_eq!(fixture.pending_rows().await.len(), 1);
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox_receipt").await, 1);

        fixture.provider.archive_current(ArchiveSession {
            target, retention_seconds: 600.0, close_active: true, holder: "pending-fixture",
        }, "archive-before-withdrawal").await.unwrap();
        assert_eq!(fixture.count("SELECT COUNT(*) FROM view_agent").await, 0);
        assert!(matches!(fixture.provider.withdraw_pending_input(owner).await, Err(StoreError::SessionArchived)));
        assert!(matches!(fixture.provider.withdraw_pending_input(foreign).await, Err(StoreError::AgentNotFound)));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM archive_block WHERE payload IS NOT NULL").await, 1);

        fixture.provider.delete_current(target, true).await.unwrap();
        assert_eq!(fixture.count("SELECT COUNT(*) FROM archive_block WHERE payload IS NULL").await, 1);
        assert!(matches!(fixture.provider.withdraw_pending_input(owner).await, Err(StoreError::AgentNotFound)));
    }).await;
}

#[tokio::test]
async fn pending_submit_reports_the_committed_revision_span() {
    isolated(|mut fixture| async move {
        let config = Map::new();
        let previous = fixture.revisions().await.0;
        let (_, result) = fixture
            .provider
            .submit_pending_message(fixture.pending("span", &config))
            .await
            .unwrap();
        assert_eq!(
            result.projection,
            Some(ReceiptVersions {
                previous,
                committed: previous + 1
            })
        );
        delivered(result, Some(fixture.target()));
        assert_eq!(
            fixture.revisions().await,
            (previous + 1, previous + 1, previous + 1)
        );
    })
    .await;
}

// ---------------------------------------------------------------------------
// Startup schema identity. MySQL has no `user_version`; `CREATE TABLE IF NOT
// EXISTS` leaves an existing `inbox` untouched, so a database from the previous
// layout must be refused at startup rather than at the first write.
// ---------------------------------------------------------------------------

/// `(exists, column)` of `inbox` in the current database.
async fn inbox_shape(observer: &mut MySqlConnection) -> (bool, bool) {
    query_as(
        "SELECT EXISTS (SELECT 1 FROM information_schema.TABLES
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'inbox'),
                EXISTS (SELECT 1 FROM information_schema.COLUMNS
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'inbox' AND COLUMN_NAME = 'input_format')",
    )
    .fetch_one(observer)
    .await
    .unwrap()
}

#[tokio::test]
async fn an_empty_database_starts_and_declares_the_supported_layout() {
    isolated(|mut fixture| async move {
        // The fixture already ran `initialize_schema` on a vacant database: the
        // statement above proves startup succeeded on an empty one.
        assert_eq!(inbox_shape(&mut fixture.observer).await, (true, true));
        // The public answer is a locator, never a stored copy of the text.
        let answer_locator: bool = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM information_schema.COLUMNS
                 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                   AND COLUMN_NAME = 'answer_seq' AND DATA_TYPE = 'bigint' AND IS_NULLABLE = 'YES')
               AND NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS
                 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
                   AND COLUMN_NAME = 'subagent_result_public')
               AND NOT EXISTS (SELECT 1 FROM information_schema.COLUMNS
                 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_context'
                   AND COLUMN_NAME = 'public_output')",
        )
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();
        assert!(answer_locator);
        // Repeating initialization on the supported layout is still accepted.
        fixture.provider.initialize_schema().await.unwrap();
        assert_eq!(inbox_shape(&mut fixture.observer).await, (true, true));
    })
    .await;
}

#[tokio::test]
async fn a_database_from_the_previous_layout_is_refused_at_startup() {
    isolated(|mut fixture| async move {
        // Put the inbox back into the previous layout: the exact shape before
        // `input_format` existed. `CREATE TABLE IF NOT EXISTS`
        // must not be trusted to complete it, and no migration is performed.
        fixture
            .execute(
                "ALTER TABLE inbox DROP CHECK inbox_model_or_control_input,
                     DROP COLUMN input_format,
                     ADD CHECK (into_model_input OR compaction_intent);
                 ANALYZE TABLE inbox",
            )
            .await;
        assert_eq!(
            inbox_shape(&mut fixture.observer).await,
            (true, false)
        );
        assert!(matches!(
            fixture.provider.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));
        // Refused means untouched: the old table was neither completed nor migrated.
        assert_eq!(
            inbox_shape(&mut fixture.observer).await,
            (true, false)
        );
        // A second provider on the same database — a restart — refuses the same way,
        // so startup can never succeed and leave the first write to find the column.
        let restarted = MysqlProvider::connect(fixture.options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        assert!(matches!(
            restarted.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));
        assert_eq!(
            inbox_shape(&mut fixture.observer).await,
            (true, false)
        );
    })
    .await;
}

#[tokio::test]
async fn a_database_missing_the_session_sequence_shape_is_refused_at_startup() {
    isolated(|mut fixture| async move {
        fixture.execute("ALTER TABLE journal DROP INDEX journal_session_sequence").await;
        assert!(matches!(
            fixture.provider.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));

        fixture.execute("CREATE INDEX journal_session_sequence ON journal (session_id, seq)").await;
        assert!(matches!(
            fixture.provider.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));

        fixture.execute("ALTER TABLE journal DROP INDEX journal_session_sequence,
                         ADD UNIQUE INDEX journal_session_sequence (session_id, seq);
                         ALTER TABLE view_agent DROP CHECK view_agent_session_head,
                         DROP COLUMN journal_head").await;
        assert!(matches!(
            fixture.provider.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));
    }).await;
}

#[tokio::test]
async fn a_database_missing_fork_provenance_is_refused_at_startup() {
    isolated(|mut fixture| async move {
        fixture.execute("ALTER TABLE view_agent DROP COLUMN inherited_subagents").await;
        assert!(matches!(
            fixture.provider.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));
        let present: bool = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM information_schema.COLUMNS
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
               AND COLUMN_NAME = 'inherited_subagents')",
        ).fetch_one(&mut fixture.observer).await.unwrap();
        assert!(!present);
    }).await;
}

#[tokio::test]
async fn a_database_missing_config_sources_is_refused_at_startup() {
    isolated(|mut fixture| async move {
        fixture.execute("ALTER TABLE view_agent DROP COLUMN config_sources").await;
        assert!(matches!(
            fixture.provider.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));
        let present: bool = query_scalar(
            "SELECT EXISTS (SELECT 1 FROM information_schema.COLUMNS
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent'
               AND COLUMN_NAME = 'config_sources')",
        ).fetch_one(&mut fixture.observer).await.unwrap();
        assert!(!present);
    }).await;
}

#[tokio::test]
async fn a_database_without_the_locator_or_with_a_public_copy_is_refused_at_startup() {
    // (what the fixture changes, the column it names, whether that column is
    // present in the refused layout). The previous layout kept a public copy
    // of the answer and of every model message.
    for (statement, table, column, present_before) in [
        ("ALTER TABLE view_agent DROP COLUMN answer_seq", "view_agent", "answer_seq", false),
        ("ALTER TABLE view_agent ADD COLUMN subagent_result_public LONGTEXT", "view_agent", "subagent_result_public", true),
        ("ALTER TABLE view_context ADD COLUMN public_output LONGTEXT", "view_context", "public_output", true),
    ] {
        isolated(move |mut fixture| async move {
            fixture.execute(statement).await;
            assert!(
                matches!(
                    fixture.provider.initialize_schema().await,
                    Err(StoreError::UnsupportedDatabase)
                ),
                "{statement} must be refused"
            );
            // Refused means untouched: a missing column is not added back and
            // a retired one is not dropped.
            let present: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM information_schema.COLUMNS
                 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
                   AND COLUMN_NAME = ?)",
            )
            .bind(table)
            .bind(column)
            .fetch_one(&mut fixture.observer)
            .await
            .unwrap();
            assert_eq!(present, present_before, "{statement}: the layout was rewritten");
        })
        .await;
    }
}

#[tokio::test]
async fn mysql_mcp_config_source_tracks_field_changes_and_survives_restore() {
    isolated(|mut fixture| async move {
        let catalogue = |name| json!([{
            "name": "fixture-mcp", "transport": "http", "url": "https://mcp.example.com",
            "tools": [{"name":name, "inputSchema":{"type":"object"}}],
        }]);
        let mut base = resolvable_config();
        base.insert("mcps".to_owned(), catalogue("original"));
        let target = ArchiveTarget { product: PRODUCT, session_id: &fixture.session };
        let mut expected = None;
        for (id, patch) in [
            ("configure", base),
            ("unrelated", json!({"agent":{"label":"changed"}}).as_object().unwrap().clone()),
            ("replace", Map::from_iter([("mcps".to_owned(), catalogue("replacement"))])),
            ("delete", Map::from_iter([("remove".to_owned(), json!(["/mcps"]))])),
        ] {
            fixture.provider.submit_pending_config_update(fixture.pending(id, &patch), true)
                .await.unwrap();
            assert!(matches!(fixture.claim_run("unused-run").await, ClaimedRun::IdleIntake(_)));
            let (latest, source): (i64, Option<i64>) = query_as(
                "SELECT config_seq, JSON_VALUE(config_sources, '$.mcps' RETURNING SIGNED)
                 FROM view_agent WHERE session_id = ? AND agent_id = ? AND config_request_id = ?",
            ).bind(&fixture.session).bind(AGENT).bind(id).fetch_one(&mut fixture.observer).await.unwrap();
            if patch.contains_key("mcps") {
                expected = Some(latest);
            } else if patch.contains_key("remove") {
                expected = None;
            }
            assert_eq!(source, expected, "{id}");
            if id == "unrelated" {
                fixture.provider.archive_current(ArchiveSession {
                    target, retention_seconds: 120.0, close_active: false, holder: "worker",
                }, "archive-mcp-config").await.unwrap();
                fixture.provider.restore_current(target, "restore-mcp-config").await.unwrap();
                let restored: Option<i64> = query_scalar(
                    "SELECT JSON_VALUE(config_sources, '$.mcps' RETURNING SIGNED)
                     FROM view_agent WHERE session_id = ? AND agent_id = ?",
                ).bind(&fixture.session).bind(AGENT).fetch_one(&mut fixture.observer).await.unwrap();
                assert_eq!(restored, expected);
            }
        }
    }).await;
}

// @proves DB-04
#[tokio::test]
async fn offline_schema_version_refuses_drift_without_repair() {
    isolated(|mut fixture| async move {
        fixture.execute(include_str!("support/mysql_v1_endpoints.sql")).await;
        fixture.execute(include_str!("support/legacy_compaction_cards.sql")).await;
        assert!(fixture.provider.initialize_schema().await.is_err());
        assert_eq!(fixture.provider.offline_database(false).await.unwrap(), Some(1));
        assert_eq!(fixture.provider.offline_database(true).await.unwrap(), Some(7));
        use anywhere_engine_store::store::CompactionStore;
        let parent = fixture.provider.read_compaction_archives(
            "registered", "archive-upgrade", "main", "run", 50,
        ).await.unwrap();
        assert!(parent.entries.is_empty());
        assert_eq!(fixture.count("SELECT count(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE()
            AND TABLE_NAME='view_timeline' AND INDEX_NAME='view_timeline_compaction'").await, 0);
        assert!(parent.baseline_matches());
        let child = fixture.provider.read_compaction_archives(
            "registered", "archive-upgrade", "child", "run", 50,
        ).await.unwrap();
        assert_eq!(child.latest_seq, 7);
        assert_eq!(child.entries[0].archive_name, "Child");
        assert!(!child.baseline_matches());

        assert_eq!(fixture.count("SELECT count(*) FROM device_endpoint_bindings WHERE endpoint='dep_v1'
            AND binding_kind='product' AND product_id='registered' AND reconnect_digest IS NULL").await, 1);
        // BL-30: v2 -> v3 adds the nullable agent name; startup then accepts the database.
        assert_eq!(fixture.count("SELECT count(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()
            AND TABLE_NAME = 'view_agent' AND COLUMN_NAME = 'agent_name' AND IS_NULLABLE = 'YES'").await, 1);
        assert!(fixture.provider.initialize_schema().await.is_ok());
        assert_eq!(fixture.provider.offline_database(true).await.unwrap(), Some(7));
        fixture.execute("UPDATE engine_schema SET version = 42").await;
        assert!(fixture.provider.initialize_schema().await.is_err());
        assert!(fixture.provider.offline_database(true).await.is_err());
        assert_eq!(fixture.provider.offline_database(false).await.unwrap(), Some(42));
        fixture.execute("UPDATE engine_schema SET version = 7; DROP TABLE admin_audit").await;
        assert!(fixture.provider.initialize_schema().await.is_err());
        assert!(query_scalar::<_, bool>("SELECT NOT EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'admin_audit')").fetch_one(&mut fixture.observer).await.unwrap());
    }).await;
}
