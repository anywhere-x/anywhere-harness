#![cfg(feature = "database-contract-tests")]
// @proves AR-05 CF-21

//! Next-generation creation (`POST /sessions/create`) on MySQL: the same-generation
//! session identity and creation-request deduplication of
//! `semantic/specs/05-sdk/contracts/next-design-schemas/sessions/create.schema.json` ("response and retries"). Mirrors the
//! SQLite cases `current_creation_*` of `providers/sqlite/admission/tests.rs` on a
//! real isolated MySQL.
//!
//! The session ID is a fresh 128-bit identity per real creation; the request
//! number is matched only against a session's OWN creation fact. A session that
//! still exists (hot, or archived with its payload) answers its request again;
//! once it is permanently deleted the same request creates anew with a new ID,
//! while the old ID stays fenced by its purge marker.

use std::{env, future::Future, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::mysql::MysqlProvider,
    store::{
        ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground,
        CreationBackground, NewSession, PreparedUserMessage, ProductSource,
        ScheduledAdmissionStore, SessionAdmission, StoreError,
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
    product_id: "create-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "m";
const BUDGET: Duration = Duration::from_secs(10);

struct Fixture {
    provider: MysqlProvider,
    second: MysqlProvider,
    observer: MySqlConnection,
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
    let database = format!("create_contract_{}", suffix.to_ascii_lowercase());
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
        let second = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        let mut observer = MySqlConnection::connect_with(&options).await.unwrap();
        query(
            "INSERT INTO products (id, name, public_key_pem, created_at)
               VALUES (?, 'fixture', 'fixture', '2026-01-01T00:00:00Z'),
                      ('another-product', 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
        )
        .bind(PRODUCT.product_id)
        .execute(&mut observer)
        .await
        .unwrap();
        test(Fixture {
            provider,
            second,
            observer,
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

fn creation<'a>(request_id: &'a str, metadata: Option<&'a Map<String, Value>>) -> NewSession<'a> {
    NewSession {
        product: PRODUCT,
        request_id,
        main_agent_id: AGENT,
        metadata,
    }
}

fn current_session_id(value: &str) -> &str {
    let hex = value
        .strip_prefix("s-")
        .unwrap_or_else(|| panic!("{value} lacks the engine `s-` prefix"));
    assert_eq!(hex.len(), 32, "{value} is not a 128-bit identity");
    assert!(
        hex.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "{value} is not hex"
    );
    hex
}

impl Fixture {
    /// The main rows that answer to one creation request number under `product`.
    async fn hot_locators(&mut self, product: &str, request_id: &str) -> Vec<String> {
        query_scalar(
            "SELECT session_id COLLATE utf8mb4_0900_ai_ci FROM view_agent
             WHERE creation_product = ? AND creation_request_digest = UNHEX(SHA2(CAST(? AS BINARY), 256))
               AND CAST(creation_request_id AS BINARY) = CAST(? AS BINARY)",
        )
        .bind(product)
        .bind(request_id)
        .bind(request_id)
        .fetch_all(&mut self.observer)
        .await
        .unwrap()
    }

    async fn count(&mut self, statement: &str) -> i64 {
        query_scalar(statement)
            .fetch_one(&mut self.observer)
            .await
            .unwrap()
    }

    async fn execute(&mut self, statement: &str) {
        self.observer.execute(raw_sql(statement)).await.unwrap();
    }

    async fn archive(&self, session_id: &str, request_id: &str) {
        self.provider
            .archive_current(
                ArchiveSession {
                    target: ArchiveTarget {
                        product: PRODUCT,
                        session_id,
                    },
                    retention_seconds: 600.0,
                    close_active: false,
                    holder: "creation-fixture",
                },
                request_id,
            )
            .await
            .unwrap();
    }

    /// Archive, then clear the payload: the session is permanently deleted and
    /// only its purge marker remains in `archive_block`.
    async fn delete_permanently(&self, session_id: &str) {
        self.archive(session_id, "archive-for-delete").await;
        self.provider
            .delete_current(
                ArchiveTarget {
                    product: PRODUCT,
                    session_id,
                },
                true,
            )
            .await
            .unwrap();
    }

    /// `(locator occupied, payload present)` of the session's main block.
    async fn block_shape(&mut self, session_id: &str) -> (bool, bool) {
        query_as(
            "SELECT (creation_product IS NOT NULL), (payload IS NOT NULL) FROM archive_block
             WHERE session_id = ? AND agent_id = ?",
        )
        .bind(session_id)
        .bind(AGENT)
        .fetch_one(&mut self.observer)
        .await
        .unwrap()
    }
}

async fn created(provider: &MysqlProvider, request: NewSession<'_>) -> String {
    let SessionAdmission::Created(id) = provider
        .create_session_current(request, CreationBackground::default())
        .await
        .unwrap()
    else {
        panic!("a fresh request creates the session");
    };
    current_session_id(&id);
    id
}

#[tokio::test]
async fn current_creation_retries_return_the_existing_session_and_compare_content() {
    isolated(|mut fixture| async move {
        let metadata = json!({"source": "new-chat", "tags": ["a", "b"]})
            .as_object()
            .unwrap()
            .clone();
        let background = || {
            CreationBackground::new(vec![json!({
                "role": "user", "content": "这个项目使用 Rust。"
            })])
            .unwrap()
        };

        let first = fixture
            .provider
            .create_session_current(creation("create-001", Some(&metadata)), background())
            .await
            .unwrap();
        let SessionAdmission::Created(id) = first else {
            panic!("a fresh request creates the session, got {first:?}");
        };
        current_session_id(&id);
        assert_eq!(fixture.hot_locators(PRODUCT.product_id, "create-001").await, std::slice::from_ref(&id));

        // Same request, same content: the same session, no second creation fact.
        assert_eq!(
            fixture
                .provider
                .create_session_current(creation("create-001", Some(&metadata)), background())
                .await
                .unwrap(),
            SessionAdmission::AlreadyExists(id.clone())
        );
        // ...also through another connection (another node).
        assert_eq!(
            fixture
                .second
                .create_session_current(creation("create-001", Some(&metadata)), background())
                .await
                .unwrap(),
            SessionAdmission::AlreadyExists(id.clone())
        );
        let creations: i64 = query_scalar(
            "SELECT COUNT(*) FROM journal WHERE type = 'session.created' AND source_key = 'create-create-001'",
        )
        .fetch_one(&mut fixture.observer)
        .await
        .unwrap();
        assert_eq!(creations, 1, "a retry writes no second creation fact");

        // Same request, different metadata or background: conflict, nothing written.
        let changed = json!({"source": "new-chat"}).as_object().unwrap().clone();
        assert!(matches!(
            fixture
                .provider
                .create_session_current(creation("create-001", Some(&changed)), background())
                .await,
            Err(StoreError::RequestConflict)
        ));
        assert!(matches!(
            fixture
                .provider
                .create_session_current(creation("create-001", Some(&metadata)), CreationBackground::default())
                .await,
            Err(StoreError::RequestConflict)
        ));
        assert!(matches!(
            fixture
                .provider
                .create_session_current(
                    NewSession { main_agent_id: "different-main", ..creation("create-001", Some(&metadata)) },
                    background(),
                )
                .await,
            Err(StoreError::RequestConflict)
        ));
        let mains: i64 = fixture
            .count("SELECT COUNT(*) FROM view_agent WHERE parent_agent_id IS NULL")
            .await;
        assert_eq!(mains, 1, "a conflicting retry creates nothing");
        assert_eq!(fixture.hot_locators(PRODUCT.product_id, "create-001").await, [id]);
    })
    .await;
}

#[tokio::test]
async fn long_creation_requests_replay_in_hot_and_archived_storage() {
    isolated(|fixture| async move {
        let prefix = "会话".repeat(201);
        let first = format!("{prefix}a");
        let second = format!("{prefix}b");
        let original = created(&fixture.provider, creation(&first, None)).await;
        let distinct = created(&fixture.provider, creation(&second, None)).await;
        assert_ne!(original, distinct, "a common prefix does not define request identity");

        assert_eq!(
            fixture.second.create_session_current(creation(&first, None), CreationBackground::default()).await.unwrap(),
            SessionAdmission::AlreadyExists(original.clone())
        );
        fixture.archive(&original, "archive-long-request").await;
        assert_eq!(
            fixture.second.create_session_current(creation(&first, None), CreationBackground::default()).await.unwrap(),
            SessionAdmission::AlreadyExists(original)
        );
    }).await;
}

#[tokio::test]
async fn current_creation_after_permanent_delete_allocates_a_new_session_id() {
    isolated(|mut fixture| async move {
        let retry = || creation("create-002", None);
        let original = created(&fixture.provider, retry()).await;

        // While archived (payload still present) the session still exists, so the
        // same request answers with the same session instead of creating another,
        // and its content is still compared from the packed block.
        fixture.archive(&original, "archive-for-restore").await;
        assert_eq!(
            fixture.block_shape(&original).await,
            (true, true),
            "the packed block keeps the locator"
        );
        assert_eq!(
            fixture
                .provider
                .create_session_current(retry(), CreationBackground::default())
                .await
                .unwrap(),
            SessionAdmission::AlreadyExists(original.clone())
        );
        assert!(matches!(
            fixture
                .provider
                .create_session_current(
                    creation("create-002", Some(&Map::new())),
                    CreationBackground::default()
                )
                .await,
            Err(StoreError::RequestConflict)
        ));
        assert!(matches!(
            fixture
                .provider
                .create_session_current(
                    NewSession {
                        main_agent_id: "different-main",
                        ..retry()
                    },
                    CreationBackground::default()
                )
                .await,
            Err(StoreError::RequestConflict)
        ));

        // Restoring carries the locator back so the retry still finds the session.
        fixture
            .provider
            .restore_current(
                ArchiveTarget {
                    product: PRODUCT,
                    session_id: &original,
                },
                "restore-creation-locator",
            )
            .await
            .unwrap();
        assert_eq!(
            fixture.hot_locators(PRODUCT.product_id, "create-002").await,
            std::slice::from_ref(&original)
        );
        assert_eq!(
            fixture
                .provider
                .create_session_current(retry(), CreationBackground::default())
                .await
                .unwrap(),
            SessionAdmission::AlreadyExists(original.clone())
        );

        // Permanent deletion: the purge marker of the old ID stays, and its request
        // number is free again (the locator is only occupied while a payload exists).
        fixture.delete_permanently(&original).await;
        assert_eq!(
            fixture.block_shape(&original).await,
            (false, false),
            "a cleared block is only a purge marker"
        );
        let marker: i64 = fixture
            .count(&format!(
                "SELECT COUNT(*) FROM archive_block WHERE session_id = '{original}'"
            ))
            .await;
        assert_eq!(marker, 1, "the purge marker of the old ID is kept");

        let renewed = created(&fixture.provider, retry()).await;
        assert_ne!(renewed, original, "a new session gets a new ID");
        assert_eq!(
            fixture.hot_locators(PRODUCT.product_id, "create-002").await,
            std::slice::from_ref(&renewed)
        );
        // The renewed request writes its own creation fact. The deleted session's
        // fact left the hot journal with its hot rows at archive time; only the
        // purge marker of the old ID remains, so this count is exactly one.
        let creations: i64 =
            query_scalar("SELECT COUNT(*) FROM journal WHERE source_key = 'create-create-002'")
                .fetch_one(&mut fixture.observer)
                .await
                .unwrap();
        assert_eq!(creations, 1);
        // The old ID remains fenced by its purge marker: a write to it is refused
        // before anything is written, and reads as "session not found".
        // The public entry addresses the session: the main agent is located
        // inside the write transaction, which is where the fence refuses.
        let empty = Map::new();
        assert!(matches!(
            fixture
                .provider
                .submit_pending_message(PreparedUserMessage {
                    product: PRODUCT,
                    session_id: &original,
                    agent_id: "",
                    request_id: "stale",
                    body: "stale",
                    title: None,
                    config: &empty,
                    metadata: None,
                })
                .await,
            Err(StoreError::AgentNotFound)
        ));
        assert_eq!(fixture.count("SELECT COUNT(*) FROM inbox").await, 0);
    })
    .await;
}

#[tokio::test]
async fn current_creation_ids_are_unique_and_request_ids_are_isolated_per_product() {
    isolated(|mut fixture| async move {
        let mut ids = std::collections::HashSet::new();
        for request_id in ["a", "b", "c"] {
            let id = created(&fixture.provider, creation(request_id, None)).await;
            assert!(ids.insert(id), "session IDs never repeat");
        }
        // The same request_id under another product is its own request.
        let other = NewSession {
            product: ProductSource {
                product_id: "another-product",
                ..PRODUCT
            },
            request_id: "a",
            main_agent_id: AGENT,
            metadata: None,
        };
        let foreign = created(&fixture.provider, other).await;
        assert!(
            ids.insert(foreign.clone()),
            "request_ids are isolated per product"
        );
        assert_eq!(
            fixture.hot_locators("another-product", "a").await,
            [foreign]
        );
        assert_eq!(fixture.hot_locators(PRODUCT.product_id, "a").await.len(), 1);
        let mains: i64 = fixture
            .count("SELECT COUNT(*) FROM view_agent WHERE parent_agent_id IS NULL")
            .await;
        assert_eq!(mains, 4);
    })
    .await;
}

#[tokio::test]
async fn current_creation_keeps_the_authorization_gate() {
    isolated(|mut fixture| async move {
        let mut revoked = creation("revoked", None);
        revoked.product.product_auth_version = 2;
        assert!(matches!(
            fixture
                .provider
                .create_session_current(revoked, CreationBackground::default())
                .await,
            Err(StoreError::UnverifiedProduct)
        ));
        let mut expired = creation("expired", None);
        expired.product.expires_at = 0.0;
        assert!(matches!(
            fixture
                .provider
                .create_session_current(expired, CreationBackground::default())
                .await,
            Err(StoreError::UnverifiedProduct)
        ));
        let mains: i64 = fixture
            .count("SELECT COUNT(*) FROM view_agent WHERE parent_agent_id IS NULL")
            .await;
        assert_eq!(mains, 0, "nothing was written");
    })
    .await;
}

// README 验收场景：两个同编号、异内容的合法请求并发到达 → 只创建一个会话，
// 另一请求收到 REQUEST_CONFLICT。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_concurrent_creations_of_one_request_create_one_session() {
    isolated(|fixture| async move {
        let metadata = json!({"which": "first"}).as_object().unwrap().clone();
        let other = json!({"which": "second"}).as_object().unwrap().clone();
        // Two providers, so the two requests race on different connections; the
        // request fence serializes them and the locator's UNIQUE key is the arbiter.
        let (first, second) = tokio::join!(
            fixture.provider.create_session_current(
                creation("race", Some(&metadata)),
                CreationBackground::default()
            ),
            fixture.second.create_session_current(
                creation("race", Some(&other)),
                CreationBackground::default()
            ),
        );
        // Exactly one wins with `Created`; the loser, whose content differs, is
        // refused with `REQUEST_CONFLICT` — never a second session, never a merge.
        let winners: Vec<String> = [&first, &second]
            .into_iter()
            .filter_map(|outcome| match outcome {
                Ok(SessionAdmission::Created(id)) => Some(id.clone()),
                _ => None,
            })
            .collect();
        let losers = [&first, &second]
            .into_iter()
            .filter(|outcome| matches!(outcome, Err(StoreError::RequestConflict)))
            .count();
        assert_eq!((winners.len(), losers), (1, 1), "{first:?} / {second:?}");
        let mut fixture = fixture;
        assert_eq!(
            fixture.hot_locators(PRODUCT.product_id, "race").await,
            winners,
            "exactly one session answers the request"
        );
        let mains: i64 = fixture
            .count("SELECT COUNT(*) FROM view_agent WHERE parent_agent_id IS NULL")
            .await;
        assert_eq!(mains, 1);
        // The surviving session answers the winner's content, and refuses the loser's.
        let (winner_metadata, loser_metadata) = if first.is_ok() {
            (&metadata, &other)
        } else {
            (&other, &metadata)
        };
        assert_eq!(
            fixture
                .provider
                .create_session_current(
                    creation("race", Some(winner_metadata)),
                    CreationBackground::default()
                )
                .await
                .unwrap(),
            SessionAdmission::AlreadyExists(winners[0].clone())
        );
        assert!(matches!(
            fixture
                .provider
                .create_session_current(
                    creation("race", Some(loser_metadata)),
                    CreationBackground::default()
                )
                .await,
            Err(StoreError::RequestConflict)
        ));
    })
    .await;
}

/// A database from the layout before the creation locator is refused at startup,
/// not at the first next-generation creation.
#[tokio::test]
async fn a_database_without_the_creation_locator_is_refused_at_startup() {
    isolated(|mut fixture| async move {
        // Put both tables back into the previous layout. The generated columns go
        // first: MySQL refuses to drop a column a generated column depends on.
        fixture
            .execute(
                "ALTER TABLE archive_block DROP INDEX archive_block_creation_request,
                     DROP COLUMN creation_product, DROP COLUMN creation_request_digest, DROP COLUMN creation_request_id;
                 ALTER TABLE view_agent DROP INDEX view_agent_creation_request,
                     DROP COLUMN creation_product, DROP COLUMN creation_request_digest, DROP COLUMN creation_request_id;
                 ANALYZE TABLE archive_block, view_agent",
            )
            .await;
        assert!(matches!(
            fixture.provider.initialize_schema().await,
            Err(StoreError::UnsupportedDatabase)
        ));
        // Refused means untouched: no column or index was silently created.
        let columns: i64 = fixture
            .count("SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'view_agent' AND COLUMN_NAME = 'creation_request_id'")
            .await;
        assert_eq!(columns, 0);
    })
    .await;
}
