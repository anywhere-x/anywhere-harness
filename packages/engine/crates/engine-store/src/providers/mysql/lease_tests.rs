use std::{env, num::NonZeroU32, time::Duration};

use sqlx_core::connection::{ConnectOptions, Connection};
use sqlx_mysql::MySqlConnectOptions;

use super::*;
use crate::store::RunClaimStore;

#[tokio::test]
async fn same_local_ids_have_independent_mysql_leases() {
    let options = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("requires an isolated MySQL fixture")
        .parse::<MySqlConnectOptions>()
        .unwrap()
        .disable_statement_logging();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let database = format!("lease_isolation_{suffix}");
    query(&format!("CREATE DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let result = tokio::spawn(check_isolation(options.database(&database))).await;
    query(&format!("DROP DATABASE {database}"))
        .execute(&mut admin)
        .await
        .unwrap();
    result.unwrap();
}

async fn check_isolation(options: MySqlConnectOptions) {
    let provider =
        MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await
            .unwrap();
    provider.initialize_schema().await.unwrap();
    let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
    query(
        "INSERT INTO view_agent (product_id, session_id, agent_id, creation_state, status,
                                 folded_through, journal_head, rev, agent_rev, inbox_rev)
         VALUES ('one', 'session', 'agent', 'created', 'idle', 1, 1, 1, 1, 0),
                ('two', 'session', 'agent', 'created', 'idle', 1, 1, 1, 1, 0)",
    )
    .execute(&mut inspect)
    .await
    .unwrap();

    assert!(matches!(
        provider.acquire_lease("session", "agent", "legacy").await,
        Err(StoreError::InvalidIdentity)
    ));
    assert!(matches!(
        provider
            .claim_lease("foreign", "session", "agent", "node")
            .await
            .unwrap(),
        LeaseClaim::ProductMismatch
    ));
    let LeaseClaim::Granted(one) = provider
        .claim_lease("one", "session", "agent", "node")
        .await
        .unwrap()
    else {
        panic!("first product must acquire its own lease");
    };
    let LeaseClaim::Granted(two) = provider
        .claim_lease("two", "session", "agent", "node")
        .await
        .unwrap()
    else {
        panic!("second product must acquire its own lease");
    };
    assert_ne!(one.token, two.token);
    assert_eq!(
        current_lease_product(&mut inspect, "session", "agent", &one.token)
            .await
            .unwrap(),
        "one"
    );
    assert!(matches!(
        require_product_current(&mut inspect, "two", "session", "agent", &one.token).await,
        Err(StoreError::LeaseDenied)
    ));
    assert!(
        provider
            .release_lease("session", "agent", &one.token)
            .await
            .unwrap()
    );
    assert_eq!(
        provider
            .lease_status("session", "agent", &one.token)
            .await
            .unwrap(),
        LeaseStatus::Lost
    );
    query(
        "INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
         VALUES ('one', 'session', 'agent', 1)",
    )
    .execute(&mut inspect)
    .await
    .unwrap();
    assert!(matches!(
        provider
            .claim_lease("one", "session", "agent", "node")
            .await,
        Err(StoreError::SessionArchived)
    ));
    assert!(matches!(
        provider
            .renew_lease("session", "agent", &two.token)
            .await
            .unwrap(),
        LeaseStatus::Held { .. }
    ));
}
