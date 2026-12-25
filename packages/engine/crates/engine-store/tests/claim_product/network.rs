use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::providers::{mysql::MysqlProvider, postgres::PostgresProvider};
use anywhere_engine_store::store::{LeaseClaim, LeaseToken, RunClaimStore, RunIntakeStore, StoreError};
use sqlx_core::{connection::Connection, executor::Executor, query_as::query_as, raw_sql::raw_sql};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
use sqlx_postgres::{PgConnectOptions, PgConnection};

use super::{
    AGENT, Fixture, LeaseRow, LeaseState, OTHER, OWNER, SESSION, archived_contract, contract, now,
    products_sql, purge_sql,
};

const BUDGET: Duration = Duration::from_secs(10);

fn namespace() -> String {
    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("claim_{}_{time}", std::process::id())
}

/// Shared SQL for both network providers; their schemas accept this syntax
/// through the per-provider upsert clause passed in `product_upsert` and
/// `agent_upsert`.
fn state_sql(state: LeaseState, product_upsert: &str, agent_upsert: &str) -> String {
    let mut sql = format!(
        "INSERT INTO products (id, name, public_key_pem, created_at)
         VALUES ('{OWNER}', 'fixture', 'synthetic', '2026-01-01T00:00:00Z') {product_upsert};
         INSERT INTO view_agent (session_id, agent_id, product_id, creation_state,
            status, folded_through, rev, agent_rev, inbox_rev)
         VALUES ('{SESSION}', '{AGENT}', '{OWNER}', 'created', 'idle', 0, 1, 1, 0) {agent_upsert};
         DELETE FROM lease WHERE product_id = '{OWNER}' AND session_id = '{SESSION}' AND agent_id = '{AGENT}';",
    );
    if let Some(expires_at) = state.expires_at() {
        sql.push_str(&format!(
            "INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at)
             VALUES ('{OWNER}', '{SESSION}', '{AGENT}', 'seeded-token', 'seeded-holder', {expires_at});",
        ));
    }
    sql
}

const _: () = {
    // Both constants are referenced so a future edit cannot drop one silently.
    let _ = (OTHER, now);
};

const _: () = {
    // `OTHER` and `now` are used by `state_sql`'s callers; keep them in scope.
    let _ = (OTHER, now);
};

struct PostgresFixture {
    connection: PgConnection,
}

impl Fixture for PostgresFixture {
    async fn reset(&mut self, state: LeaseState) {
        self.connection
            .execute(
                state_sql(
                    state,
                    "ON CONFLICT (id) DO NOTHING",
                    "ON CONFLICT (product_id, session_id, agent_id) DO UPDATE SET status = 'idle'",
                )
                .as_str(),
            )
            .await
            .unwrap();
    }

    async fn lease_row(&mut self) -> Option<LeaseRow> {
        let row = query_as::<_, (String, String, f64)>(
            "SELECT token, holder, expires_at FROM lease WHERE session_id = $1 AND agent_id = $2",
        )
        .bind(SESSION)
        .bind(AGENT)
        .fetch_optional(&mut self.connection)
        .await
        .expect("read the lease row");
        row.map(|(token, holder, expires_at)| LeaseRow {
            token,
            holder,
            expires_at,
        })
    }

    async fn install_products(&mut self) {
        self.connection
            .execute(products_sql("ON CONFLICT (id) DO NOTHING").as_str())
            .await
            .unwrap();
    }

    async fn lease_count(&mut self) -> i64 {
        sqlx_core::query_scalar::query_scalar::<_, i64>("SELECT count(*) FROM lease")
            .fetch_one(&mut self.connection)
            .await
            .expect("count leases")
    }

    async fn lease_row_for(&mut self, session: &str) -> Option<LeaseRow> {
        query_as::<_, (String, String, f64)>(
            "SELECT token, holder, expires_at FROM lease WHERE session_id = $1 AND agent_id = $2",
        )
        .bind(session)
        .bind(AGENT)
        .fetch_optional(&mut self.connection)
        .await
        .expect("read the lease row")
        .map(|(token, holder, expires_at)| LeaseRow {
            token,
            holder,
            expires_at,
        })
    }

    async fn purge(&mut self) {
        self.connection.execute(purge_sql().as_str()).await.unwrap();
    }
}

#[tokio::test]
async fn postgres_claim_refuses_a_wrong_product_without_touching_the_lease() {
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .expect("invalid PostgreSQL test connection configuration");
    let schema = namespace();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();

    let scoped = crate::pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let result = tokio::spawn(async move {
        let store = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        store.initialize_schema().await.unwrap();
        let mut fixture = PostgresFixture {
            connection: PgConnection::connect_with(&scoped).await.unwrap(),
        };
        contract(&store, &mut fixture).await;
        // Same isolated schema: the archive precedence contract runs after
        // the lease-state contract has left its session behind.
        archived_contract(&store, &mut fixture).await;
    })
    .await;
    crate::pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

struct MysqlFixture {
    connection: MySqlConnection,
}

impl Fixture for MysqlFixture {
    async fn reset(&mut self, state: LeaseState) {
        self.connection
            .execute(raw_sql(&state_sql(
                state,
                "ON DUPLICATE KEY UPDATE id = id",
                "ON DUPLICATE KEY UPDATE status = 'idle'",
            )))
            .await
            .unwrap();
    }

    async fn lease_row(&mut self) -> Option<LeaseRow> {
        // `lease.token/holder` are utf8mb4_0900_bin; name the collation sqlx
        // decodes `String` from, as every other MySQL fixture does. A decode
        // failure must surface, never read as "no row".
        let row = query_as::<_, (String, String, f64)>(
            "SELECT token COLLATE utf8mb4_0900_ai_ci, holder COLLATE utf8mb4_0900_ai_ci, expires_at
             FROM lease WHERE session_id = ? AND agent_id = ?",
        )
        .bind(SESSION)
        .bind(AGENT)
        .fetch_optional(&mut self.connection)
        .await
        .expect("read the lease row");
        row.map(|(token, holder, expires_at)| LeaseRow {
            token,
            holder,
            expires_at,
        })
    }

    async fn install_products(&mut self) {
        self.connection
            .execute(raw_sql(&products_sql("ON DUPLICATE KEY UPDATE id = id")))
            .await
            .unwrap();
    }

    async fn lease_count(&mut self) -> i64 {
        sqlx_core::query_scalar::query_scalar::<_, i64>("SELECT count(*) FROM lease")
            .fetch_one(&mut self.connection)
            .await
            .expect("count leases")
    }

    async fn lease_row_for(&mut self, session: &str) -> Option<LeaseRow> {
        query_as::<_, (String, String, f64)>(
            "SELECT token COLLATE utf8mb4_0900_ai_ci, holder COLLATE utf8mb4_0900_ai_ci, expires_at
             FROM lease WHERE session_id = ? AND agent_id = ?",
        )
        .bind(session)
        .bind(AGENT)
        .fetch_optional(&mut self.connection)
        .await
        .expect("read the lease row")
        .map(|(token, holder, expires_at)| LeaseRow {
            token,
            holder,
            expires_at,
        })
    }

    async fn purge(&mut self) {
        self.connection
            .execute(raw_sql(&purge_sql()))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn mysql_claim_refuses_a_wrong_product_without_touching_the_lease() {
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("database contract tests require an isolated ANYWHERE_TEST_MYSQL_URL")
        .parse()
        .expect("invalid MySQL test connection configuration");
    let database = namespace();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    admin
        .execute(raw_sql(&format!("CREATE DATABASE {database}")))
        .await
        .unwrap();
    let scoped = options.database(&database);
    let result = tokio::spawn(async move {
        let store = MysqlProvider::connect(scoped.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        store.initialize_schema().await.unwrap();
        let mut fixture = MysqlFixture {
            connection: MySqlConnection::connect_with(&scoped).await.unwrap(),
        };
        contract(&store, &mut fixture).await;
        // Same isolated database: the archive precedence contract runs after
        // the lease-state contract has left its session behind.
        archived_contract(&store, &mut fixture).await;
        mysql_open_uses_only_the_matched_leases_archive(&store, &mut fixture).await;
    })
    .await;
    admin
        .execute(raw_sql(&format!("DROP DATABASE {database}")))
        .await
        .unwrap();
    result.unwrap();
}

async fn mysql_open_uses_only_the_matched_leases_archive(store: &MysqlProvider, fixture: &mut MysqlFixture) {
    fixture.reset(LeaseState::Absent).await;
    fixture.connection.execute(raw_sql(&format!(
        "UPDATE view_agent SET folded_through = 1, journal_head = 1
           WHERE product_id = '{OWNER}' AND session_id = '{SESSION}' AND agent_id = '{AGENT}';
         INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
           VALUES ('{OTHER}', '{SESSION}', '{AGENT}', 1);",
    ))).await.unwrap();

    let LeaseClaim::Granted(owner) = store.claim_lease(OWNER, SESSION, AGENT, "node").await.unwrap() else {
        panic!("the foreign archive must leave the owner's agent claimable");
    };
    let unrecognized = LeaseToken::from_test_database("unrecognized-token".into());
    assert!(matches!(
        store.open_run(SESSION, AGENT, "new-run", &unrecognized).await,
        Err(StoreError::LeaseDenied)
    ));
    assert!(store.open_run(SESSION, AGENT, "new-run", &owner.token).await.unwrap().is_none());

    let LeaseClaim::Granted(owner) = store.claim_lease(OWNER, SESSION, AGENT, "node").await.unwrap() else {
        panic!("opening an idle agent with no input must release its lease");
    };
    fixture.connection.execute(raw_sql(&format!(
        "INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
           VALUES ('{OWNER}', '{SESSION}', '{AGENT}', 1);",
    ))).await.unwrap();
    assert!(matches!(
        store.open_run(SESSION, AGENT, "new-run", &owner.token).await,
        Err(StoreError::SessionArchived)
    ));
}
