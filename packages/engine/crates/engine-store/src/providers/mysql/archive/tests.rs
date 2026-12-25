use std::{env, num::NonZeroU32, time::Duration};

use sqlx_core::{
    connection::{ConnectOptions, Connection},
    executor::Executor,
    query::query,
    query_as::query_as,
    query_scalar::query_scalar,
    raw_sql::raw_sql,
};
use sqlx_mysql::{MySqlConnectOptions, MySqlConnection};

use crate::store::{
    ArchiveError, ArchiveSession, ArchiveStore, ArchiveTarget, CreateSessionWithBackground,
    CreationBackground, NewSession, ProductSource, SessionAdmission, StoreError,
};

use super::{MysqlProvider, database_time};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "archive-clock",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const FROZEN_TIME: f64 = 1_800_000_000.0;

// @scenario archive-purge-current-identity@ca7e3cf606162e15
#[tokio::test]
async fn mysql_archive_cycles_use_journal_sequences_with_one_database_time() {
    let options: MySqlConnectOptions = env::var("ANYWHERE_TEST_MYSQL_URL")
        .expect("isolated MySQL test connection required")
        .parse()
        .expect("invalid MySQL test connection configuration");
    let options = options.disable_statement_logging();
    let mut admin = MySqlConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT HEX(RANDOM_BYTES(12))")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    assert!(suffix.len() == 24 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("archive_clock_{}", suffix.to_ascii_lowercase());
    query(&format!("CREATE DATABASE {schema}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let outcome = tokio::spawn(exercise_cycles(options.database(&schema))).await;
    query(&format!("DROP DATABASE {schema}"))
        .execute(&mut admin)
        .await
        .unwrap();
    outcome.unwrap();
}

async fn exercise_cycles(options: MySqlConnectOptions) {
    let store = MysqlProvider::connect(options.clone(), NonZeroU32::MIN, Duration::from_secs(10))
        .await
        .unwrap();
    store.initialize_schema().await.unwrap();
    let mut inspect = MySqlConnection::connect_with(&options).await.unwrap();
    inspect
        .execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
         VALUES ('archive-clock', 'fixture', 'fixture', '2026-01-01T00:00:00Z')",
        )
        .await
        .unwrap();
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "archive-clock",
                main_agent_id: "main",
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("fixture must create a session");
    };
    let target = ArchiveTarget {
        product: PRODUCT,
        session_id: &session,
    };
    let request = ArchiveSession {
        target,
        close_active: false,
        retention_seconds: 3600.0,
        holder: "archive-clock",
    };
    // The single-connection pool reuses this database session after each operation.
    // MySQL's session timestamp controls UTC_TIMESTAMP without changing other sessions.
    let mut connection = store.begin_locked(&session).await.unwrap();
    query("SET SESSION timestamp = ?")
        .bind(FROZEN_TIME)
        .execute(&mut *connection)
        .await
        .unwrap();
    assert_eq!(database_time(&mut connection).await.unwrap(), FROZEN_TIME);
    connection.commit().await.unwrap();

    inspect
        .execute(
            "CREATE TRIGGER pack_fault BEFORE INSERT ON archive_block FOR EACH ROW
         SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture pack fault'",
        )
        .await
        .unwrap();
    assert!(matches!(
        store.archive_current(request, "archive-2").await,
        Err(ArchiveError::Store(StoreError::Backend(_)))
    ));
    assert!(lifecycle(&mut inspect).await.is_empty());
    inspect.execute("DROP TRIGGER pack_fault").await.unwrap();

    let mut expected = Vec::new();
    for archived_seq in [2_i64, 4, 6] {
        let archive_id = format!("archive-{archived_seq}");
        let restore_id = format!("restore-{archived_seq}");
        let packed = store.archive_current(request, &archive_id).await.unwrap();
        assert_eq!(packed.retention_until, Some(FROZEN_TIME + 3600.0));
        assert_eq!(packed.rows_packed, usize::try_from(archived_seq).unwrap());
        assert_eq!(store.archive_current(request, &archive_id).await.unwrap().rows_packed, 0);

        if archived_seq == 2 {
            inspect
                .execute(raw_sql(
                    "CREATE TRIGGER unpack_fault BEFORE INSERT ON journal FOR EACH ROW
                 BEGIN
                    IF NEW.type = 'session.restored' THEN
                       SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture unpack fault';
                    END IF;
                 END",
                ))
                .await
                .unwrap();
            assert!(matches!(
                store.restore_current(target, &restore_id).await,
                Err(ArchiveError::Store(StoreError::Backend(_)))
            ));
            assert!(lifecycle(&mut inspect).await.is_empty());
            let unchanged = store.archive_current(request, &archive_id).await.unwrap();
            assert_eq!(
                (unchanged.rows_packed, unchanged.retention_until),
                (0, packed.retention_until)
            );
            inspect.execute("DROP TRIGGER unpack_fault").await.unwrap();
        }

        assert_eq!(store.restore_current(target, &restore_id).await.unwrap(), ["main"]);
        assert_eq!(store.restore_current(target, &restore_id).await.unwrap(), ["main"]);
        let unarchived_seq = archived_seq + 1;
        expected.push((
            archived_seq,
            "session.archived".into(),
            format!("archive:{archived_seq}"),
            FROZEN_TIME,
        ));
        expected.push((
            unarchived_seq,
            "session.restored".into(),
            format!("unarchive:{unarchived_seq}"),
            FROZEN_TIME,
        ));
        assert_eq!(lifecycle(&mut inspect).await, expected);
    }
}

async fn lifecycle(inspect: &mut MySqlConnection) -> Vec<(i64, String, String, f64)> {
    query_as(
        "SELECT seq, type COLLATE utf8mb4_0900_ai_ci, source_key COLLATE utf8mb4_0900_ai_ci, occurred_at
         FROM journal WHERE type IN ('session.archived', 'session.restored') ORDER BY seq",
    ).fetch_all(inspect).await.unwrap()
}
