//! The same SV-10 contract on PostgreSQL and MySQL. Each needs its fixture URL in
//! the environment and runs in a namespace of its own.

#[path = "pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::providers::{mysql::MysqlProvider, postgres::PostgresProvider};
use sqlx_core::connection::Connection;
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const BUDGET: Duration = Duration::from_secs(10);

fn namespace() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_NAMESPACE: AtomicU64 = AtomicU64::new(0);
    let serial = NEXT_NAMESPACE.fetch_add(1, Ordering::Relaxed);
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("subagent_revision_{:x}_{nonce:x}_{serial:x}", std::process::id())
}

async fn isolated_postgres<F>(test: impl FnOnce(PostgresProvider, PgConnectOptions) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("isolated PostgreSQL fixture")
        .parse()
        .unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let schema = namespace();
    let options = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let result = tokio::spawn(async move {
        let store = PostgresProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        store.initialize_schema().await.unwrap();
        test(store, options).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

#[tokio::test]
// @scenario subagent-pending-in-main-chat@34923d617c0ed27f
async fn postgres_subagent_commits_raise_the_main_agent_revision_once_per_transaction() {
    isolated_postgres(|store, _| async move { Box::pin(super::contract(&store.with_output_mask_factory(super::test_output_mask()))).await }).await;
}

#[tokio::test]
// @scenario subagent-pending-in-main-chat@34923d617c0ed27f
async fn postgres_stopped_child_removes_pending_from_main_subscription() {
    for queued in [false, true] {
        isolated_postgres(move |store, _| async move {
            Box::pin(super::stopping_child_clears_main_pending(&store, "stopped-child", queued)).await;
        }).await;
    }
}

// @scenario session-journal-shared-sequence@55d2f331de11f4fd
#[tokio::test]
async fn postgres_main_and_child_share_a_sequence_without_moving_each_others_position() {
    isolated_postgres(|store, options| async move {
        let (session, last_seq) = super::shared_session_sequence(&store).await;
        let mut reader = PgConnection::connect_with(&options).await.unwrap();
        let positions: Vec<i64> = sqlx_core::query_scalar::query_scalar(
            "SELECT seq FROM journal WHERE session_id = $1 ORDER BY seq",
        )
        .bind(&session)
        .fetch_all(&mut reader)
        .await
        .unwrap();
        let expected = (1..=i64::try_from(last_seq).unwrap()).collect::<Vec<_>>();
        assert_eq!(positions, expected);
        let head: i64 = sqlx_core::query_scalar::query_scalar(
            "SELECT journal_head FROM view_agent
             WHERE session_id = $1 AND parent_agent_id IS NULL AND creation_state = 'created'",
        )
        .bind(&session)
        .fetch_one(&mut reader)
        .await
        .unwrap();
        assert_eq!(
            head, i64::try_from(last_seq).unwrap(),
            "after alternating intake and commits the main row's journal_head is the last issued seq"
        );
    }).await;
}

async fn isolated_mysql<F>(test: impl FnOnce(MysqlProvider) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("isolated MySQL fixture")
        .parse()
        .unwrap();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let database = namespace();
    sqlx_core::query::query(&format!("CREATE DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let options = options.database(&database);
    let result = tokio::spawn(async move {
        let store = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await
            .unwrap();
        store.initialize_schema().await.unwrap();
        test(store).await;
    })
    .await;
    sqlx_core::query::query(&format!("DROP DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    result.unwrap();
}

#[tokio::test]
// @scenario subagent-pending-in-main-chat@34923d617c0ed27f
async fn mysql_subagent_commits_raise_the_main_agent_revision_once_per_transaction() {
    isolated_mysql(|store| async move { Box::pin(super::contract(&store.with_output_mask_factory(super::test_output_mask()))).await }).await;
}

#[tokio::test]
// @scenario subagent-pending-in-main-chat@34923d617c0ed27f
async fn mysql_stopped_child_removes_pending_from_main_subscription() {
    for queued in [false, true] {
        isolated_mysql(move |store| async move {
            Box::pin(super::stopping_child_clears_main_pending(&store, "stopped-child", queued)).await;
        }).await;
    }
}

#[tokio::test]
async fn mysql_claim_rolls_back_the_parent_raise_on_final_lease_failure() {
    use anywhere_engine_store::store::{
        ClaimedRun, CrossAgentDeliveryStore, DeliveryEffect, LeaseStore, OpenedRunKind, RunClaimStore,
        RunWriteGuard, StoreError,
    };
    use sqlx_core::{query::query, query_as::query_as, query_scalar::query_scalar, raw_sql::raw_sql};

    const DETAIL_INSERTS: &str = "SELECT CAST(COALESCE(SUM(p.COUNT_EXECUTE), 0) AS SIGNED)
        FROM performance_schema.prepared_statements_instances AS p
        JOIN performance_schema.threads AS t ON t.THREAD_ID = p.OWNER_THREAD_ID
        WHERE t.PROCESSLIST_DB = DATABASE() AND t.THREAD_ID <> PS_CURRENT_THREAD_ID()
          AND p.SQL_TEXT LIKE 'INSERT INTO view_subagent_detail_source%'";

    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("isolated MySQL fixture")
        .parse()
        .unwrap();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let database = namespace();
    query(&format!("CREATE DATABASE {database}")).execute(&mut admin).await.unwrap();
    let options = options.database(&database);
    // Keep raw trigger DDL on the local task while capturing panics for cleanup.
    let result = tokio::task::LocalSet::new()
        .run_until(async move {
            tokio::task::spawn_local(async move {
                let store = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
                    .await
                    .unwrap();
                store.initialize_schema().await.unwrap();
                let session = super::session(&store, "create", Some("Reader")).await;
                let (lease, version) =
                    super::open(&store, &session, super::MAIN, super::MAIN_RUN, "main-node").await;
                super::dispatch(&store, &session, &lease, version).await;
                let boundary = store.delivery_scan_boundary().await.unwrap();
                let due = store.due_deliveries(boundary, None, 2).await.unwrap();
                let [pending] = due.as_slice() else { panic!("one real child delivery") };
                let claim = store.claim_delivery(&pending.delivery_id).await.unwrap().unwrap();
                let effect = store.apply_delivery(&claim, "delivery-node").await.unwrap();
                let DeliveryEffect::Applied { agent_id: child, .. } = effect else {
                    panic!("the delivery creates the child")
                };
                let parent_before = super::revision(&store, &session, super::MAIN).await;
                let child_before = super::revision(&store, &session, &child).await;

                // The parent UPDATE expires the child's lease inside the same transaction.
                // Its final lease check must then roll back both revisions and the claim.
                let mut fixture = MySqlConnection::connect_with(&options).await.unwrap();
                raw_sql("CREATE TRIGGER expire_child_lease AFTER UPDATE ON view_agent FOR EACH ROW
                         UPDATE lease SET expires_at = 0 WHERE session_id = NEW.session_id
                           AND holder = 'child-node' AND NEW.parent_agent_id IS NULL AND NEW.rev > OLD.rev")
                    .execute(&mut fixture).await.unwrap();
                let start = || store.claim_run_with_boundary(
                    super::PRODUCT.product_id, &session, &child, super::CHILD_RUN, "child-node", false, RunWriteGuard::unrestricted(),
                );
                let refused = start().await;
                assert!(matches!(refused, Err(StoreError::LeaseDenied)), "{refused:?}");
                assert_eq!(super::revision(&store, &session, super::MAIN).await, parent_before);
                assert_eq!(super::revision(&store, &session, &child).await, child_before);
                let rolled_back_details: i64 = query_scalar("SELECT COUNT(*) FROM view_subagent_detail_source")
                    .fetch_one(&mut fixture).await.unwrap();
                assert_eq!(rolled_back_details, 0);

                raw_sql("DROP TRIGGER expire_child_lease").execute(&mut fixture).await.unwrap();
                let before: i64 = query_scalar(DETAIL_INSERTS).fetch_one(&mut fixture).await.unwrap();
                let ClaimedRun::Opened { grant, run } = start().await.unwrap() else {
                    panic!("retry starts the child")
                };
                assert_eq!(run.kind, OpenedRunKind::Started);
                assert_eq!(super::revision(&store, &session, super::MAIN).await, parent_before + 1);
                let after: i64 = query_scalar(DETAIL_INSERTS).fetch_one(&mut fixture).await.unwrap();
                assert_eq!(after - before, 1, "child start must write both detail rows in one statement");
                let details: Vec<(String, i64, bool)> = query_as(
                    "SELECT d.type COLLATE utf8mb4_0900_ai_ci, d.seq, d.occurred_at = j.occurred_at
                     FROM view_subagent_detail_source AS d JOIN journal AS j USING (product_id, session_id, agent_id, seq)
                     WHERE d.session_id = ? AND d.agent_id = ? AND d.run_id = ? ORDER BY d.seq",
                ).bind(&session).bind(&child).bind(super::CHILD_RUN).fetch_all(&mut fixture).await.unwrap();
                let end = i64::try_from(run.snapshot.version.journal_seq).unwrap();
                assert_eq!(details, vec![("run.started".into(), end - 1, true), ("input.received".into(), end, true)]);

                assert!(store.release_lease(&session, &child, &grant.token).await.unwrap());
                let ClaimedRun::Opened { run: resumed, .. } = store.claim_run_with_boundary(
                    super::PRODUCT.product_id, &session, &child, "unused-run", "next-node", false, RunWriteGuard::unrestricted(),
                ).await.unwrap() else { panic!("next node resumes the child") };
                assert_eq!(resumed.kind, OpenedRunKind::Resumed);
                assert_eq!(resumed.run_id, run.run_id);
                assert_eq!(resumed.snapshot.version, run.snapshot.version);
                assert_eq!(query_scalar::<_, i64>(DETAIL_INSERTS).fetch_one(&mut fixture).await.unwrap(), after);
            }).await
        })
        .await;
    query(&format!("DROP DATABASE {database}")).execute(&mut admin).await.unwrap();
    result.unwrap();
}

// @scenario session-journal-shared-sequence@55d2f331de11f4fd
#[tokio::test]
async fn mysql_main_and_child_share_a_sequence_without_moving_each_others_position() {
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("isolated MySQL fixture")
        .parse()
        .unwrap();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let database = namespace();
    sqlx_core::query::query(&format!("CREATE DATABASE {database}"))
        .execute(&mut admin).await.unwrap();
    let options = options.database(&database);
    let result = tokio::spawn(async move {
        let store = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, BUDGET)
            .await.unwrap();
        store.initialize_schema().await.unwrap();
        let (session, last_seq) = super::shared_session_sequence(&store).await;
        let mut reader = MySqlConnection::connect_with(&options).await.unwrap();
        let actual: Vec<i64> = sqlx_core::query_scalar::query_scalar(
            "SELECT seq FROM journal WHERE session_id = ? ORDER BY seq",
        )
        .bind(session).fetch_all(&mut reader).await.unwrap();
        assert_eq!(actual, (1..=i64::try_from(last_seq).unwrap()).collect::<Vec<_>>());
    }).await;
    sqlx_core::query::query(&format!("DROP DATABASE {database}"))
        .execute(&mut admin).await.unwrap();
    result.unwrap();
}

#[tokio::test]
async fn postgres_parent_config_updates_directory_labels() {
    isolated_postgres(|store, _| async move { Box::pin(super::rename_definition(&store)).await }).await;
}

#[tokio::test]
async fn mysql_parent_config_updates_directory_labels() {
    isolated_mysql(|store| async move { Box::pin(super::rename_definition(&store)).await }).await;
}
