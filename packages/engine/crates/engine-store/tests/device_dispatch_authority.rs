#[cfg(feature = "database-contract-tests")]
#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::num::{NonZeroU16, NonZeroU64};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        ConfigProvenanceScope, ConfigProvenanceStore, CreateSessionWithBackground, CreationBackground,
        LeaseStatus, LeaseStore, MessageAdmission, NewSession, PreparedUserMessage, ProductSource,
        ProductStatus, ProductStore, RunIntakeStore, ScheduledAdmissionStore, SessionAdmission,
    },
};
use rusqlite::{Connection, params};
use serde_json::json;

#[path = "support/device_dispatch_child.rs"]
mod child;

#[cfg(feature = "database-contract-tests")]
use sqlx_core::query::query;
#[cfg(feature = "database-contract-tests")]
use sqlx_mysql::MySqlConnection;
#[cfg(feature = "database-contract-tests")]
use sqlx_postgres::PgConnection;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "device-dispatch-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "primary";
const RUN: &str = "fixture-run";
const KEY: &str = "-----BEGIN PUBLIC KEY-----\nZml4dHVyZQ==\n-----END PUBLIC KEY-----\n";
const ROTATED_KEY: &str = "-----BEGIN PUBLIC KEY-----\nY2hhbmdlZA==\n-----END PUBLIC KEY-----\n";

// The observer connects to the freshly created namespace used by this test.
enum FixtureDb {
    Sqlite(Connection),
    #[cfg(feature = "database-contract-tests")]
    Postgres(PgConnection),
    #[cfg(feature = "database-contract-tests")]
    Mysql(MySqlConnection),
}

impl FixtureDb {
    async fn expire(&mut self, session: &str) {
        let changed = match self {
            Self::Sqlite(connection) => connection
                .execute(
                    "UPDATE lease SET expires_at = 0 WHERE session_id = ?1 AND agent_id = ?2",
                    params![session, AGENT],
                )
                .unwrap() as u64,
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(connection) => {
                query("UPDATE lease SET expires_at = 0 WHERE session_id = $1 AND agent_id = $2")
                    .bind(session)
                    .bind(AGENT)
                    .execute(connection)
                    .await
                    .unwrap()
                    .rows_affected()
            }
            #[cfg(feature = "database-contract-tests")]
            Self::Mysql(connection) => {
                query("UPDATE lease SET expires_at = 0 WHERE session_id = ? AND agent_id = ?")
                    .bind(session)
                    .bind(AGENT)
                    .execute(connection)
                    .await
                    .unwrap()
                    .rows_affected()
            }
        };
        assert_eq!(changed, 1, "expire this agent's original lease row");
    }

    async fn set_product(&mut self, status: &str, auth_version: i64) {
        self.set_product_versions(status, auth_version, 1).await;
    }

    async fn set_product_versions(&mut self, status: &str, auth_version: i64, key_version: i64) {
        let changed = match self {
            Self::Sqlite(connection) => connection
                .execute(
                    "UPDATE products SET status = ?1, product_auth_version = ?2, product_key_version = ?3 WHERE id = ?4",
                    params![status, auth_version, key_version, PRODUCT.product_id],
                )
                .unwrap() as u64,
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(connection) => {
                query("UPDATE products SET status = $1, product_auth_version = $2, product_key_version = $3 WHERE id = $4")
                    .bind(status)
                    .bind(auth_version)
                    .bind(key_version)
                    .bind(PRODUCT.product_id)
                    .execute(connection)
                    .await
                    .unwrap()
                    .rows_affected()
            }
            #[cfg(feature = "database-contract-tests")]
            Self::Mysql(connection) => {
                query("UPDATE products SET status = ?, product_auth_version = ?, product_key_version = ? WHERE id = ?")
                    .bind(status)
                    .bind(auth_version)
                    .bind(key_version)
                    .bind(PRODUCT.product_id)
                    .execute(connection)
                    .await
                    .unwrap()
                    .rows_affected()
            }
        };
        assert_eq!(changed, 1, "change only the fixture product row");
    }

    async fn set_child_config(&mut self, session: &str, child: &str, config: Option<&str>) {
        let changed = match self {
            Self::Sqlite(connection) => connection.execute(
                "UPDATE view_agent SET config = ?1 WHERE session_id = ?2 AND agent_id = ?3",
                params![config, session, child],
            ).unwrap() as u64,
            #[cfg(feature = "database-contract-tests")]
            Self::Postgres(connection) => query(
                "UPDATE view_agent SET config = $1 WHERE session_id = $2 AND agent_id = $3",
            ).bind(config).bind(session).bind(child).execute(connection).await.unwrap().rows_affected(),
            #[cfg(feature = "database-contract-tests")]
            Self::Mysql(connection) => query(
                "UPDATE view_agent SET config = ? WHERE session_id = ? AND agent_id = ?",
            ).bind(config).bind(session).bind(child).execute(connection).await.unwrap().rows_affected(),
        };
        assert_eq!(changed, 1, "change only the fixture child's config body");
    }
}

/// A complete declaration whose top-level `fixture_config` names the input, so
/// the configuration in force after an intake says which input last set it.
async fn send(store: &impl ScheduledAdmissionStore, session: &str, request: &str) {
    let config = json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {"name": "assistant", "label": "Fixture", "model_policy": {"model_id": "fixture"}, "tools": ["Read"]},
        "permission": {"preset": "readonly"},
        "fixture_config": request,
    });
    let (_, scheduled) = store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: session,
            agent_id: "",
            request_id: request,
            body: request,
            title: None,
            config: config.as_object().unwrap(),
            metadata: None,
        })
        .await
        .unwrap();
    assert!(
        matches!(scheduled.admission, MessageAdmission::Delivered(_)),
        "fixture input `{request}` must be delivered once, got {:?}",
        scheduled.admission
    );
}

async fn contract<S>(writer: &S, reader: &S, mut db: FixtureDb, shifted: Option<&S>)
where
    S: CreateSessionWithBackground + ScheduledAdmissionStore + ConfigProvenanceStore + LeaseStore + ProductStore
        + RunIntakeStore
        + anywhere_engine_store::store::CrossAgentDeliveryStore
        + anywhere_engine_store::store::RunCommitStore,
{
    writer
        .product_put(PRODUCT.product_id, "Fixture", KEY)
        .await
        .unwrap();
    child::contract(writer, reader, &mut db, shifted).await;
    let SessionAdmission::Created(session) = writer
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
        panic!("the isolated fixture must create a session");
    };
    send(writer, &session, "first-message").await;
    let original = writer
        .acquire_lease(&session, AGENT, "node-one")
        .await
        .unwrap()
        .unwrap()
        .token;
    let open = writer
        .open_run(&session, AGENT, RUN, &original)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(open.run_id, RUN);
    let original_scope = ConfigProvenanceScope {
        session_id: &session,
        agent_id: AGENT,
        product_id: PRODUCT.product_id,
        config_seq: NonZeroU64::new(open.snapshot.config_seq).unwrap(),
    };
    let provenance = reader
        .config_provenance(original_scope)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            provenance.product_auth_version,
            provenance.product_key_version
        ),
        (1, 1)
    );
    assert_eq!(
        reader
            .dispatch_config_provenance(original_scope, &original)
            .await
            .unwrap(),
        Some(provenance.clone())
    );

    // A queued input leaves the original configuration effective until intake.
    send(writer, &session, "follow-up").await;
    assert_eq!(
        reader
            .dispatch_config_provenance(original_scope, &original)
            .await
            .unwrap(),
        Some(provenance.clone())
    );
    let intake = writer
        .intake_step(&session, AGENT, RUN, &original)
        .await
        .unwrap();
    assert_eq!(intake.config.unwrap()["fixture_config"], "follow-up");
    let scope = ConfigProvenanceScope {
        config_seq: NonZeroU64::new(intake.config_seq).unwrap(),
        ..original_scope
    };
    assert!(scope.config_seq > original_scope.config_seq);
    assert_eq!(
        reader
            .dispatch_config_provenance(original_scope, &original)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        reader
            .dispatch_config_provenance(scope, &original)
            .await
            .unwrap(),
        Some(provenance.clone())
    );

    // Expire in place, so the first failure is exercised while the old row exists.
    db.expire(&session).await;
    assert_eq!(
        reader
            .lease_status(&session, AGENT, &original)
            .await
            .unwrap(),
        LeaseStatus::Lost
    );
    assert_eq!(
        reader.config_provenance(scope).await.unwrap(),
        Some(provenance.clone())
    );
    assert_eq!(
        reader
            .dispatch_config_provenance(scope, &original)
            .await
            .unwrap(),
        None
    );
    let new = writer
        .acquire_lease(&session, AGENT, "node-two")
        .await
        .unwrap()
        .unwrap()
        .token;
    assert_ne!(original, new);
    assert_eq!(
        reader
            .dispatch_config_provenance(scope, &original)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        reader
            .dispatch_config_provenance(scope, &new)
            .await
            .unwrap(),
        Some(provenance.clone())
    );

    for (status, auth_version, expected_status) in [
        ("disabled", 1, ProductStatus::Disabled),
        ("enabled", 2, ProductStatus::Enabled),
    ] {
        db.set_product(status, auth_version).await;
        let product = reader
            .product_get(PRODUCT.product_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                product.status,
                product.product_auth_version,
                product.product_key_version
            ),
            (expected_status, auth_version, 1)
        );
        assert!(matches!(
            reader.lease_status(&session, AGENT, &new).await.unwrap(),
            LeaseStatus::Held { .. }
        ));
        assert_eq!(
            reader
                .dispatch_config_provenance(scope, &new)
                .await
                .unwrap(),
            None,
            "status={status}, auth={auth_version}"
        );
        db.set_product("enabled", 1).await;
        assert_eq!(
            reader
                .dispatch_config_provenance(scope, &new)
                .await
                .unwrap(),
            Some(provenance.clone())
        );
    }

    let rotated = writer
        .product_register_local(PRODUCT.product_id, "Fixture", ROTATED_KEY)
        .await
        .unwrap();
    assert_eq!(
        (
            rotated.status,
            rotated.product_auth_version,
            rotated.product_key_version
        ),
        (ProductStatus::Enabled, 1, 2)
    );
    assert!(matches!(
        reader.lease_status(&session, AGENT, &new).await.unwrap(),
        LeaseStatus::Held { .. }
    ));
    assert_eq!(
        reader
            .dispatch_config_provenance(scope, &new)
            .await
            .unwrap(),
        None
    );
}

// @proves L-06 L-09 DV-40
#[tokio::test]
// @scenario device-execution@e603d3fdeab05c8a
async fn sqlite_dispatch_uses_both_current_authorities() {
    let root = tempfile::tempdir().unwrap();
    let database = root.path().join("authority.db");
    let writer = SqliteProvider::open(&database, NonZeroU16::MIN)
        .await
        .unwrap();
    let reader = SqliteProvider::open(&database, NonZeroU16::MIN)
        .await
        .unwrap();
    #[cfg(feature = "database-contract-tests")]
    let shifted = {
        let provider = SqliteProvider::open(&database, NonZeroU16::MIN).await.unwrap();
        provider.set_test_clock_offset(60.0).await.unwrap();
        Some(provider)
    };
    #[cfg(not(feature = "database-contract-tests"))]
    let shifted = None;
    let observer = Connection::open(database).unwrap();
    contract(&writer, &reader, FixtureDb::Sqlite(observer), shifted.as_ref()).await;
}

#[cfg(feature = "database-contract-tests")]
mod databases {
    use std::{
        env,
        num::NonZeroU32,
        time::{Duration, SystemTime, UNIX_EPOCH},
    };

    use anywhere_engine_store::providers::{mysql::MysqlProvider, postgres::PostgresProvider};
    use sqlx_core::connection::Connection;
    use sqlx_mysql::MySqlConnectOptions;
    use sqlx_postgres::PgConnectOptions;

    use super::{FixtureDb, MySqlConnection, PgConnection, contract, query};

    const BUDGET: Duration = Duration::from_secs(10);

    fn namespace() -> String {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        format!("dispatch_authority_{}_{nonce}", std::process::id())
    }

    #[tokio::test]
    async fn postgres_dispatch_uses_both_current_authorities() {
        let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
            .expect("isolated PostgreSQL fixture")
            .parse()
            .unwrap();
        let mut admin = PgConnection::connect_with(&options).await.unwrap();
        let schema = namespace();

        let options = crate::pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
        let result = tokio::spawn(async move {
            let writer = PostgresProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
                .await
                .unwrap();
            writer.initialize_schema().await.unwrap();
            let reader = PostgresProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
                .await
                .unwrap();
            let observer = PgConnection::connect_with(&options).await.unwrap();
            let shifted = PostgresProvider::connect_with_test_clock_offset(
                options, NonZeroU32::MIN, BUDGET, 60.0,
            ).await.unwrap();
            contract(&writer, &reader, FixtureDb::Postgres(observer), Some(&shifted)).await;
        })
        .await;
    crate::pg_statement_counts::drop_database(&mut admin, &schema, true).await;
        result.unwrap();
    }

    #[tokio::test]
    async fn mysql_dispatch_uses_both_current_authorities() {
        let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
            .expect("isolated MySQL fixture")
            .parse()
            .unwrap();
        let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
        let database = namespace();
        query(&format!("CREATE DATABASE {database}"))
            .execute(&mut admin)
            .await
            .unwrap();
        let options = options.database(&database);
        let result = tokio::spawn(async move {
            let writer = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
                .await
                .unwrap();
            writer.initialize_schema().await.unwrap();
            let reader = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
                .await
                .unwrap();
            let observer = MySqlConnection::connect_with(&options).await.unwrap();
            let shifted = MysqlProvider::connect_with_test_clock_offset(
                options, NonZeroU32::MIN, BUDGET, 60.0,
            ).await.unwrap();
            contract(&writer, &reader, FixtureDb::Mysql(observer), Some(&shifted)).await;
        })
        .await;
        query(&format!("DROP DATABASE {database}"))
            .execute(&mut admin)
            .await
            .unwrap();
        result.unwrap();
    }
}
