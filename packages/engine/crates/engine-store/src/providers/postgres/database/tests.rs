use std::{
    collections::BTreeSet,
    env, io,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use sqlx_core::query_scalar::query_scalar;
use sqlx_postgres::PgSslMode;
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpListener, sync::Notify, time::timeout};

use super::*;

async fn test_provider() -> PostgresProvider {
    PostgresProvider::connect_dsn(
        &env::var("ANYWHERE_TEST_POSTGRES_URL").expect("isolated PostgreSQL test DSN required"),
        "",
        NonZeroU32::MIN,
        Duration::from_secs(8),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn postgres_deployment_uses_the_declared_business_budget() {
    let configured = env::var("ANYWHERE_TEST_POSTGRES_URL").expect("isolated PostgreSQL test DSN required");
    let base: sqlx_core::Url = configured.parse().unwrap();
    let parameters: Vec<_> = base.query_pairs().into_owned()
        .filter(|(name, _)| name != "connect_timeout")
        .collect();
    for (timeout, expected) in [(Some("3"), 3_000), (Some("8"), 8_000), (Some("20"), 10_000), (None, 10_000)] {
        let mut dsn = base.clone();
        dsn.query_pairs_mut().clear().extend_pairs(&parameters);
        if let Some(timeout) = timeout {
            dsn.query_pairs_mut().append_pair("connect_timeout", timeout);
        }
        let provider = PostgresProvider::connect_deployment(dsn.as_str(), "", NonZeroU32::MIN, DEFAULT_STATEMENT_CACHE_SIZE).await.unwrap();
        let statement_timeout: f64 = provider.read(|connection| Box::pin(async move {
            query_scalar("SELECT EXTRACT(EPOCH FROM pg_catalog.current_setting('statement_timeout')::interval)::double precision")
                .fetch_one(connection).await.map_err(StoreError::backend)
        })).await.unwrap();
        assert_eq!(statement_timeout * 1_000.0, f64::from(expected), "connect_timeout={timeout:?}");
    }
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_multi_host_falls_back_for_startup_pool_warmup_and_probe() {
    let observer = test_provider().await;
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let unavailable = listener.local_addr().unwrap().port();
    let rejected = tokio::spawn(async move {
        for _ in 0..3 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let size = socket.read_u32().await.unwrap() as usize;
            assert!((5..4096).contains(&size));
            socket.read_exact(&mut vec![0; size - 4]).await.unwrap();
        }
    });
    let dsn = env::var("ANYWHERE_TEST_POSTGRES_URL").unwrap();
    let (configured, suffix) = dsn.split_once("/postgres").unwrap();
    let (user, endpoint) = configured.rsplit_once('@').unwrap();
    let dsn = format!("{user}@127.0.0.1:{unavailable},{endpoint}/postgres{suffix}");
    let provider = PostgresProvider::connect_deployment(&dsn, "", NonZeroU32::new(2).unwrap(), DEFAULT_STATEMENT_CACHE_SIZE)
        .await.unwrap();
    provider.warm_pool(2).await.unwrap();
    assert_eq!(idle_count(&provider), 2);
    assert!(provider.probe().await);
    timeout(Duration::from_secs(5), rejected).await.unwrap().unwrap();
    assert_eq!(current_schema(&provider).await, current_schema(&observer).await);
    provider.close().await.unwrap();
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_multi_host_stops_after_the_shared_connection_deadline() {
    let first = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let second = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let dsn = format!(
        "host=127.0.0.1,127.0.0.1 port={},{} dbname=fixture user=fixture sslmode=disable connect_timeout=2",
        first.local_addr().unwrap().port(),
        second.local_addr().unwrap().port(),
    );
    let connecting = tokio::spawn(async move {
        PostgresProvider::connect_deployment(&dsn, "", NonZeroU32::MIN, DEFAULT_STATEMENT_CACHE_SIZE).await
    });
    let (mut stalled, _) = timeout(Duration::from_secs(5), first.accept())
        .await.expect("the first endpoint was contacted").unwrap();
    assert!((5..4096).contains(&stalled.read_u32().await.unwrap()));
    let result = timeout(Duration::from_secs(5), connecting)
        .await.expect("startup must finish within the configured budget").unwrap();
    assert!(matches!(result, Err(StoreError::Backend(error)) if error.is::<tokio::time::error::Elapsed>()));
    assert!(timeout(Duration::from_millis(100), second.accept()).await.is_err());
    timeout(Duration::from_secs(5), stalled.read_to_end(&mut Vec::new()))
        .await.expect("the stalled socket closes after timeout").unwrap();
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_bounded_lookup_preserves_verify_full_on_startup_checkout_and_probe() {
    let (options, _) = dsn::parse(
        &env::var("ANYWHERE_TEST_POSTGRES_URL").expect("isolated PostgreSQL test DSN required"),
    ).unwrap();
    let certificate = env::var_os("ANYWHERE_TEST_POSTGRES_CA").expect("fixture TLS certificate required");
    let options = options.ssl_mode(PgSslMode::VerifyFull).ssl_root_cert(std::path::PathBuf::from(certificate));
    let budget = Duration::from_secs(8);
    let provider = PostgresProvider::connect(options.clone().host("localhost"), NonZeroU32::new(2).unwrap(), budget)
        .await.unwrap();
    assert!(provider.probe().await);
    let first = provider.pool.checkout(Instant::now() + budget).await.unwrap();
    let second = provider.pool.checkout(Instant::now() + budget).await.unwrap();
    assert_eq!(provider.pool.capacity.available_permits(), 0);
    provider.pool.put_back(first);
    provider.pool.put_back(second);

    let result = PostgresProvider::connect(options.host("127.0.0.1"), NonZeroU32::MIN, budget).await;
    let Err(StoreError::Backend(error)) = result else {
        panic!("verify-full must reject a host absent from the certificate");
    };
    let driver = error.downcast_ref::<sqlx_core::Error>().expect("SQLx handshake error");
    let sqlx_core::Error::Io(handshake) = driver else {
        panic!("expected certificate validation to fail during the handshake: {driver:?}");
    };
    assert_eq!(handshake.kind(), io::ErrorKind::InvalidData);
    assert!(format!("{handshake:?}").contains("NotValidForName"), "{handshake:?}");
}

// @scenario postgres-pool-warm-minimum@7daa8b3b08a2c3e8
// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_dsn_pins_explicit_schema_and_defaults_to_public() {
    let provider = test_provider().await;
    let mut admin = provider.pool.checkout(Instant::now() + provider.pool.budget).await.unwrap();
    let (scope, database): (String, String) = query_as(
        "SELECT replace(pg_catalog.gen_random_uuid()::text, '-', ''), pg_catalog.current_database()::text",
    ).fetch_one(&mut admin.connection).await.unwrap();
    assert!(scope.len() == 32 && scope.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("Mixed_{scope}");
    query(&format!("CREATE SCHEMA \"{schema}\""))
        .execute(&mut admin.connection)
        .await
        .unwrap();
    let dsn = env::var("ANYWHERE_TEST_POSTGRES_URL").unwrap();
    let mut dsn: sqlx_core::Url = dsn.parse().expect("test fixture uses a PostgreSQL URL");
    dsn.query_pairs_mut()
        .append_pair("options", &format!("-c search_path=\"{schema}\""));
    let result = tokio::spawn({
        let schema = schema.clone();
        let namespace = provider.message_bus_namespace();
        let mut dsn = dsn.clone();
        async move {
            let budget = Duration::from_secs(8);
            let default = PostgresProvider::connect_dsn(dsn.as_str(), "", NonZeroU32::MIN, budget)
                .await
                .unwrap();
            assert_eq!(current_schema(&default).await, "public");
            assert_eq!(default.pool.database, database);
            assert_eq!(default.message_bus_namespace(), namespace);
            dsn.query_pairs_mut()
                .append_pair("options", "-c search_path=pg_catalog");
            let scoped = PostgresProvider::connect_dsn(
                dsn.as_str(),
                &schema,
                NonZeroU32::new(3).unwrap(),
                budget,
            )
            .await
            .unwrap();
            assert_eq!(current_schema(&scoped).await, schema);
            assert_ne!(scoped.message_bus_namespace(), namespace);
            dsn.query_pairs_mut()
                .append_pair("application_name", "another-fixture-node");
            let replica = PostgresProvider::connect_dsn(
                dsn.as_str(),
                &schema,
                NonZeroU32::new(2).unwrap(),
                budget,
            )
            .await
            .unwrap();
            assert_eq!(
                replica.message_bus_namespace(),
                scoped.message_bus_namespace()
            );
            check_warm_pool(&scoped, &database, &schema).await;
            replica
        }
    })
    .await;
    query(&format!("DROP SCHEMA \"{schema}\""))
        .execute(&mut admin.connection)
        .await
        .unwrap();
    let scoped = result.unwrap();
    assert!(matches!(
        scoped.warm_pool(2).await,
        Err(StoreError::UnsupportedDatabase)
    ));
    assert_eq!(scoped.pool.capacity.available_permits(), 2);
    assert_eq!(idle_count(&scoped), 1);
    assert!(!scoped.probe().await);
    assert!(matches!(
        PostgresProvider::connect_dsn(
            dsn.as_str(),
            &schema,
            NonZeroU32::MIN,
            Duration::from_secs(8)
        )
        .await,
        Err(StoreError::UnsupportedDatabase)
    ));
}

fn idle_count(provider: &PostgresProvider) -> usize {
    provider.pool.idle.lock().unwrap().len()
}

async fn check_warm_pool(provider: &PostgresProvider, database: &str, schema: &str) {
    let mut initial = provider.pool.checkout(Instant::now() + provider.pool.budget).await.unwrap();
    let initial_pid: i32 = query_scalar("SELECT pg_catalog.pg_backend_pid()")
        .fetch_one(&mut initial.connection)
        .await
        .unwrap();
    provider.pool.put_back(initial);
    for (minimum, present) in [(0, 1), (1, 1), (2, 2), (3, 3), (2, 3)] {
        provider.warm_pool(minimum).await.unwrap();
        assert_eq!(idle_count(provider), present);
    }
    assert!(provider.warm_pool(4).await.is_err());
    assert_eq!(idle_count(provider), 3);

    let mut checkouts = Vec::new();
    let mut pids = BTreeSet::new();
    for _ in 0..3 {
        let mut checkout = provider.pool.checkout(Instant::now() + provider.pool.budget).await.unwrap();
        let (pid, effective_database, effective_schema): (i32, String, String) = query_as(
            "SELECT pg_catalog.pg_backend_pid(), pg_catalog.current_database()::text,
                    pg_catalog.current_schema()::text",
        )
        .fetch_one(&mut checkout.connection)
        .await
        .unwrap();
        assert_eq!(effective_database, database);
        assert_eq!(effective_schema, schema);
        assert!(pids.insert(pid));
        checkouts.push(checkout);
    }
    assert!(pids.contains(&initial_pid));
    assert!(provider.probe().await);
    for checkout in checkouts {
        provider.pool.put_back(checkout);
    }
}

// @scenario postgres-pool-warm-minimum@7daa8b3b08a2c3e8
#[tokio::test]
async fn postgres_warm_pool_releases_capacity_when_its_deadline_expires() {
    let budget = Duration::from_secs(8);
    let mut provider = PostgresProvider::connect_dsn(
        &env::var("ANYWHERE_TEST_POSTGRES_URL").expect("isolated PostgreSQL test DSN required"),
        "",
        NonZeroU32::new(2).unwrap(),
        budget,
    )
    .await
    .unwrap();
    Arc::get_mut(&mut provider.pool).unwrap().budget = Duration::from_millis(100);
    let initial = provider.pool.checkout(Instant::now() + provider.pool.budget).await.unwrap();
    let failure = timeout(Duration::from_secs(3), provider.warm_pool(2))
        .await
        .unwrap();
    assert!(matches!(failure, Err(StoreError::Retryable(_))));
    assert_eq!(provider.pool.capacity.available_permits(), 1);
    provider.pool.put_back(initial);
    assert_eq!(idle_count(&provider), 1);
    Arc::get_mut(&mut provider.pool).unwrap().budget = budget;
    provider.warm_pool(2).await.unwrap();
    assert_eq!(idle_count(&provider), 2);
}

async fn current_schema(provider: &PostgresProvider) -> String {
    current_schema_result(provider).await.unwrap()
}

async fn current_schema_result(provider: &PostgresProvider) -> Result<String, StoreError> {
    provider
        .read(|connection| {
            Box::pin(async move {
                query_scalar("SELECT pg_catalog.current_schema()::text")
                    .fetch_one(connection)
                    .await
                    .map_err(StoreError::backend)
            })
        })
        .await
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_probe_timeout_closes_its_socket_and_rejects_a_second_in_flight_probe() {
    let mut provider = test_provider().await;
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let pool = Arc::get_mut(&mut provider.pool).expect("fixture provider is not cloned");
    let original = pool.options.clone();
    pool.options = PgConnectOptions::new_without_pgpass()
        .host("127.0.0.1")
        .port(port)
        .ssl_mode(PgSslMode::Disable);
    let started = Instant::now();
    let worker = provider.clone();
    let pending = tokio::spawn(async move { worker.probe().await });
    let (mut socket, _) = timeout(PROBE_BUDGET, listener.accept())
        .await
        .unwrap()
        .unwrap();
    assert!(!provider.probe().await);
    assert!(!pending.await.unwrap());
    assert!(started.elapsed() < Duration::from_secs(5));
    let mut handshake = Vec::new();
    let ended = timeout(Duration::from_secs(2), socket.read_to_end(&mut handshake))
        .await
        .unwrap();
    match ended {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
        Err(error) => panic!("probe socket did not close: {error}"),
    }
    Arc::get_mut(&mut provider.pool).unwrap().options = original;
    assert!(provider.probe().await);
}

struct ReplyGate {
    cut: AtomicBool,
    withheld: Notify,
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_business_lock_wait_uses_the_transaction_deadline() {
    let observer = test_provider().await;
    let options = observer.pool.options.clone().application_name("fixture-business-lock");
    let mut writer = PostgresProvider::connect(options, NonZeroU32::MIN, Duration::from_secs(8))
        .await
        .unwrap();
    Arc::get_mut(&mut writer.pool).unwrap().budget = Duration::from_secs(2);

    let mut locker = PgConnection::connect_with(&observer.pool.options).await.unwrap();
    let mut lock = locker.begin().await.unwrap();
    query("SELECT pg_catalog.pg_advisory_xact_lock($1, pg_catalog.hashtext($2))")
        .bind(SESSION_LOCK_NAMESPACE)
        .bind("public:fixture-business-lock")
        .execute(&mut *lock)
        .await
        .unwrap();
    let pending = tokio::spawn({
        let writer = writer.clone();
        async move {
            writer.write(Some("fixture-business-lock"), |_| {
                Box::pin(async { panic!("business operation started before acquiring the lock") })
            }).await
        }
    });
    timeout(Duration::from_secs(5), async {
        loop {
            let blocked: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
                 WHERE application_name = 'fixture-business-lock' AND wait_event_type = 'Lock')",
            ).fetch_one(&mut *lock).await.unwrap();
            if blocked {
                break;
            }
            query("SELECT pg_catalog.pg_stat_clear_snapshot()").execute(&mut *lock).await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("the transaction waited on the advisory lock");

    let result: Result<(), StoreError> = pending.await.unwrap();
    assert!(matches!(result, Err(StoreError::Retryable(cause))
        if cause.is::<tokio::time::error::Elapsed>()));
    assert_eq!(writer.pool.capacity.available_permits(), 1);
    assert_eq!(idle_count(&writer), 0);
    lock.rollback().await.unwrap();
    writer.write(Some("fixture-business-lock"), |_| Box::pin(async { Ok(()) })).await.unwrap();
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_transaction_deadline_cancels_a_stalled_body_and_releases_its_lock() {
    let observer = test_provider().await;
    let mut writer = test_provider().await;
    Arc::get_mut(&mut writer.pool).unwrap().budget = Duration::from_secs(2);
    let (entered, in_transaction) = tokio::sync::oneshot::channel();
    let writing = tokio::spawn(async move {
        let result = writer.write(Some("fixture-stalled-body"), |_| Box::pin(async move {
            entered.send(()).unwrap();
            std::future::pending::<Result<(), StoreError>>().await
        })).await;
        (writer, result)
    });
    timeout(Duration::from_secs(5), in_transaction).await.unwrap().unwrap();
    let (writer, result) = timeout(Duration::from_secs(5), writing).await.unwrap().unwrap();
    assert!(matches!(result, Err(StoreError::Retryable(cause))
        if cause.is::<tokio::time::error::Elapsed>()));
    assert_eq!(writer.pool.capacity.available_permits(), 1);
    assert_eq!(idle_count(&writer), 0);
    observer.write(Some("fixture-stalled-body"), |_| Box::pin(async { Ok(()) })).await.unwrap();
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_nested_transaction_and_long_query_share_the_outer_deadline() {
    let mut writer = test_provider().await;
    Arc::get_mut(&mut writer.pool).unwrap().budget = Duration::from_secs(2);
    let result = writer.write(Some("fixture-nested-deadline"), |connection| Box::pin(async move {
        let mut nested = connection.begin().await.map_err(StoreError::backend)?;
        query("SELECT pg_catalog.pg_sleep(6)")
            .execute(&mut *nested)
            .await
            .map_err(StoreError::backend)?;
        nested.commit().await.map_err(StoreError::backend)
    })).await;
    assert!(matches!(result, Err(StoreError::Retryable(cause))
        if cause.is::<tokio::time::error::Elapsed>()));
    assert_eq!(writer.pool.capacity.available_permits(), 1);
    assert_eq!(idle_count(&writer), 0);
    assert_eq!(current_schema(&writer).await, "public");
}

async fn provider_with_reply_gate(
    options: PgConnectOptions,
) -> (PostgresProvider, Arc<ReplyGate>, tokio::task::JoinHandle<()>) {
    let upstream = (options.get_host().to_owned(), options.get_port());
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let proxy_port = listener.local_addr().unwrap().port();
    let gate = Arc::new(ReplyGate { cut: AtomicBool::new(false), withheld: Notify::new() });
    let proxy = tokio::spawn({
        let gate = gate.clone();
        async move {
            let (client, _) = listener.accept().await.unwrap();
            let server = TcpStream::connect((upstream.0.as_str(), upstream.1)).await.unwrap();
            let (mut client_read, mut client_write) = client.into_split();
            let (mut server_read, mut server_write) = server.into_split();
            let request = async { tokio::io::copy(&mut client_read, &mut server_write).await };
            let response = async {
                let mut buffer = [0; 8192];
                loop {
                    let size = server_read.read(&mut buffer).await?;
                    if size == 0 {
                        return Ok::<(), io::Error>(());
                    }
                    if gate.cut.load(Ordering::Acquire) {
                        gate.withheld.notify_one();
                    } else {
                        client_write.write_all(&buffer[..size]).await?;
                    }
                }
            };
            tokio::select! {
                result = request => { result.unwrap(); }
                result = response => result.unwrap(),
            }
        }
    });
    let mut writer = PostgresProvider::connect(
        options.host("127.0.0.1").port(proxy_port).ssl_mode(PgSslMode::Disable),
        NonZeroU32::MIN,
        Duration::from_secs(8),
    ).await.unwrap();
    // Startup and TLS are outside this fault. Only shorten the client's
    // business budget once the warm connection has been established.
    Arc::get_mut(&mut writer.pool).unwrap().budget = Duration::from_secs(2);
    (writer, gate, proxy)
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_business_read_times_out_and_discards_its_connection() {
    let observer = test_provider().await;
    let (mut writer, gate, proxy) = provider_with_reply_gate(observer.pool.options.clone()).await;
    gate.cut.store(true, Ordering::Release);
    let result: Result<i32, _> = writer.read(|connection| Box::pin(async move {
        query_scalar("SELECT 1").fetch_one(connection).await.map_err(StoreError::backend)
    })).await;
    assert!(matches!(result, Err(StoreError::Backend(error)) if error.is::<tokio::time::error::Elapsed>()));
    timeout(Duration::from_secs(5), proxy).await.expect("the client closed its socket").unwrap();
    assert_eq!(writer.pool.capacity.available_permits(), 1);
    assert_eq!(idle_count(&writer), 0);

    Arc::get_mut(&mut writer.pool).unwrap().options = observer.pool.options.clone();
    let value: i32 = writer.read(|connection| Box::pin(async move {
        query_scalar("SELECT 1").fetch_one(connection).await.map_err(StoreError::backend)
    })).await.unwrap();
    assert_eq!(value, 1);
    assert_eq!(idle_count(&writer), 1);
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_preserves_the_business_error_when_rollback_reply_is_lost() {
    let observer = test_provider().await;
    let (writer, gate, proxy) = provider_with_reply_gate(observer.pool.options.clone()).await;
    let result: Result<(), StoreError> = writer.write(None, |connection| Box::pin(async move {
        query("CREATE TABLE fixture_lost_rollback_reply (id integer PRIMARY KEY)")
            .execute(connection).await.map_err(StoreError::backend)?;
        gate.cut.store(true, Ordering::Release);
        Err(StoreError::RequestConflict)
    })).await;
    assert!(matches!(result, Err(StoreError::RequestConflict)));
    timeout(Duration::from_secs(5), proxy).await.expect("the client closed its socket").unwrap();
    assert_eq!(writer.pool.capacity.available_permits(), 1);
    assert_eq!(idle_count(&writer), 0);

    let present: bool = observer.read(|connection| Box::pin(async move {
        query_scalar("SELECT pg_catalog.to_regclass('public.fixture_lost_rollback_reply') IS NOT NULL")
            .fetch_one(connection).await.map_err(StoreError::backend)
    })).await.unwrap();
    assert!(!present);
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_committed_write_with_a_lost_reply_is_unknown_and_its_socket_is_discarded() {
    let observer = test_provider().await;
    let (writer, gate, proxy) = provider_with_reply_gate(observer.pool.options.clone()).await;
    let result = writer.write(None, |connection| Box::pin(async move {
        query("CREATE TABLE fixture_lost_commit_reply (id integer PRIMARY KEY)")
            .execute(&mut *connection).await.map_err(StoreError::backend)?;
        query("INSERT INTO fixture_lost_commit_reply VALUES (1)")
            .execute(connection).await.map_err(StoreError::backend)?;
        // Everything before COMMIT has been acknowledged. Keep forwarding
        // requests to PostgreSQL while withholding all later replies.
        gate.cut.store(true, Ordering::Release);
        Ok(())
    })).await;
    assert!(matches!(result, Err(StoreError::CommitUnknown(_))));
    timeout(Duration::from_secs(5), proxy).await.expect("the client closed its socket").unwrap();
    assert_eq!(writer.pool.capacity.available_permits(), 1);
    assert_eq!(idle_count(&writer), 0);

    let count: i64 = observer.read(|connection| Box::pin(async move {
        query_scalar("SELECT count(*) FROM fixture_lost_commit_reply WHERE id = 1")
            .fetch_one(connection).await.map_err(StoreError::backend)
    })).await.unwrap();
    assert_eq!(count, 1);
    observer.write(None, |connection| Box::pin(async move {
        query("DROP TABLE fixture_lost_commit_reply")
            .execute(connection).await.map_err(StoreError::backend)?;
        Ok(())
    })).await.unwrap();
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_close_interrupts_borrowed_connections_and_only_closes_its_own_pool() {
    let observer = test_provider().await;
    let (mut writer, gate, proxy) = provider_with_reply_gate(observer.pool.options.clone()).await;
    Arc::get_mut(&mut writer.pool).unwrap().budget = Duration::from_secs(10);
    gate.cut.store(true, Ordering::Release);
    let pending = tokio::spawn({
        let writer = writer.clone();
        async move { current_schema_result(&writer).await }
    });
    timeout(Duration::from_secs(5), gate.withheld.notified()).await
        .expect("the database responded on the borrowed connection");

    writer.close().await.unwrap();
    assert!(matches!(pending.await.unwrap(), Err(StoreError::ConnectionLost)));
    timeout(Duration::from_secs(5), proxy).await.expect("pool close released the socket").unwrap();
    assert_eq!(idle_count(&writer), 0);
    assert!(matches!(current_schema_result(&writer).await, Err(StoreError::ConnectionLost)));
    assert!(!writer.probe().await);
    writer.close().await.unwrap();
    assert_eq!(current_schema(&observer).await, "public");
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_close_reclaims_idle_and_connecting_sockets_during_pool_warmup() {
    let observer = test_provider().await;
    let mut provider = PostgresProvider::connect(
        observer.pool.options.clone(),
        NonZeroU32::new(2).unwrap(),
        Duration::from_secs(8),
    ).await.unwrap();
    assert_eq!(idle_count(&provider), 1);

    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let pool = Arc::get_mut(&mut provider.pool).unwrap();
    pool.options = pool.options.clone()
        .port(listener.local_addr().unwrap().port())
        .ssl_mode(PgSslMode::Disable);
    let warming = tokio::spawn({
        let provider = provider.clone();
        async move { provider.warm_pool(2).await }
    });
    let (mut socket, _) = timeout(Duration::from_secs(5), listener.accept())
        .await.expect("the second pool connection starts").unwrap();
    let mut prefix = [0; 4];
    timeout(Duration::from_secs(5), socket.read_exact(&mut prefix))
        .await.expect("the connection sent its PostgreSQL startup frame").unwrap();
    assert!(u32::from_be_bytes(prefix) > 4);

    provider.close().await.unwrap();
    assert!(matches!(warming.await.unwrap(), Err(StoreError::ConnectionLost)));
    assert_eq!(provider.pool.capacity.available_permits(), 2);
    assert_eq!(idle_count(&provider), 0);
    timeout(Duration::from_secs(5), socket.read_to_end(&mut Vec::new()))
        .await.expect("the interrupted handshake socket closes").unwrap();
    assert_eq!(current_schema(&observer).await, "public");
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
// A product rotation serializes on its own product row (`FOR UPDATE`), not on
// the schema-wide advisory lock that table creation takes. While another
// session holds that DDL lock, rotations of other products still complete; if
// the rotation still took the DDL lock, every one of them would queue behind
// the holder until its transaction deadline expired.
#[tokio::test]
async fn postgres_product_rotation_does_not_wait_on_the_schema_ddl_lock() {
    use crate::store::{ProductSource, ProductStore, RotateExpected, RotateOutcome};

    const KEY: &str = "-----BEGIN PUBLIC KEY-----\nZmlyc3Q=\n-----END PUBLIC KEY-----\n";
    const NEXT: &str = "-----BEGIN PUBLIC KEY-----\nbmV4dA==\n-----END PUBLIC KEY-----\n";
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let schema = format!("rotation_ddl_{}_{nonce}", std::process::id());
    // One name for every backend this test opens, so a lock wait owned by
    // another contract test on the shared server is not this rotation's wait.
    let application = format!("rotation-ddl-{}-{nonce}", std::process::id());
    let observer = test_provider().await;
    let schema_for_task = schema.clone();
    let application_for_task = application.clone();
    let result = tokio::spawn(async move {
        observer.write(None, |connection| {
            Box::pin(async move {
                query(&format!("CREATE SCHEMA {schema_for_task}"))
                    .execute(connection)
                    .await
                    .map_err(StoreError::backend)
            })
        })
        .await
        .unwrap();
        let options = observer.pool.options.clone()
            .application_name(&application_for_task)
            .options([("search_path", schema.as_str())]);
        let provider = PostgresProvider::connect(options, NonZeroU32::new(2).unwrap(), Duration::from_secs(8))
            .await
            .unwrap();
        provider.initialize_schema().await.unwrap();
        for product in ["rotation-left", "rotation-right"] {
            provider.product_put(product, "Fixture", KEY).await.unwrap();
        }
        (provider, schema)
    })
    .await
    .unwrap();
    let (provider, schema) = result;
    let mut admin = PgConnection::connect_with(&provider.pool.options).await.unwrap();

    // Another session holds the schema-wide DDL lock for the whole probe, the
    // way an initializer of this schema would.
    let mut holder = PgConnection::connect_with(&provider.pool.options).await.unwrap();
    let mut held = holder.begin().await.unwrap();
    query("SELECT pg_catalog.pg_advisory_xact_lock($1, pg_catalog.hashtext($2))")
        .bind(DDL_LOCK_NAMESPACE)
        .bind(schema.as_str())
        .execute(&mut *held)
        .await
        .unwrap();

    let principal = |product: &'static str| ProductSource {
        product_id: product,
        product_auth_version: 1,
        product_key_version: 1,
        expires_at: f64::MAX,
    };
    let expected = RotateExpected { auth_version: 1, key_version: 1, revision: 1 };
    // Two different products rotate concurrently while the DDL lock is held.
    let (left, right) = tokio::join!(
        provider.product_rotate_cas(principal("rotation-left"), expected, "left", NEXT),
        provider.product_rotate_cas(principal("rotation-right"), expected, "right", NEXT),
    );
    for (product, outcome) in [("rotation-left", left), ("rotation-right", right)] {
        assert!(
            matches!(outcome, Ok(RotateOutcome::Executed { key_version: 2, revision: 2, .. })),
            "{product} must rotate without waiting for the DDL lock: {outcome:?}"
        );
    }
    // Positive evidence that nothing waited on a lock, rather than only that
    // nothing timed out: no backend of this rotation is parked on a lock.
    // The name excludes lock waits that belong to other tests on this server.
    let waiting: bool = query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
         WHERE application_name = $1 AND wait_event_type = 'Lock')",
    )
    .bind(&application)
    .fetch_one(&mut *held)
    .await
    .unwrap();
    assert!(!waiting, "no rotation may be waiting on a lock while the DDL lock is held");
    for product in ["rotation-left", "rotation-right"] {
        let stored = provider.product_get(product).await.unwrap().unwrap();
        assert_eq!((stored.product_key_version, stored.product_revision), (2, 2));
        assert_eq!(stored.public_key_pem, NEXT);
    }
    // The DDL lock is still exclusive to table creation: its holder is the only
    // writer an initializer waits for.
    let initializing = tokio::spawn({
        let provider = provider.clone();
        async move { provider.initialize_schema().await }
    });
    timeout(Duration::from_secs(5), async {
        loop {
            let blocked: bool = query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
                 WHERE application_name = $1 AND wait_event_type = 'Lock')",
            )
            .bind(&application)
            .fetch_one(&mut *held)
            .await
            .unwrap();
            if blocked {
                break;
            }
            query("SELECT pg_catalog.pg_stat_clear_snapshot()").execute(&mut *held).await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the initializer queues on the DDL lock its schema still holds");
    assert!(!initializing.is_finished(), "the initializer is still waiting");
    held.rollback().await.unwrap();
    initializing.await.unwrap().unwrap();

    // The row lock still serializes writers of one product: of two concurrent
    // rotations of the same product, exactly one executes and the other conflicts.
    // The principal carries the product's current key version (2 after the
    // first rotation), as a verified credential would.
    let current = ProductSource { product_key_version: 2, ..principal("rotation-left") };
    let again = RotateExpected { auth_version: 1, key_version: 2, revision: 2 };
    let (left, right) = tokio::join!(
        provider.product_rotate_cas(current, again, "again-left", KEY),
        provider.product_rotate_cas(current, again, "again-right", NEXT),
    );
    let outcomes = [left.unwrap(), right.unwrap()];
    assert_eq!(
        outcomes.iter().filter(|outcome| matches!(outcome, RotateOutcome::Executed { key_version: 3, revision: 3, .. })).count(),
        1,
        "exactly one concurrent rotation of one product executes: {outcomes:?}"
    );
    assert!(outcomes.iter().any(|outcome| matches!(outcome, RotateOutcome::Conflict)));
    let stored = provider.product_get("rotation-left").await.unwrap().unwrap();
    assert_eq!((stored.product_key_version, stored.product_revision), (3, 3));

    provider.close().await.unwrap();
    query(&format!("DROP SCHEMA {schema} CASCADE")).execute(&mut admin).await.unwrap();
}

// @scenario postgres-business-resource-deadlines@4bb7bf9fa1bc8fda
#[tokio::test]
async fn postgres_watermarks_share_capacity_without_waiting_for_the_whole_burst() {
    use std::{future::poll_fn, task::Poll};
    let provider = test_provider().await;
    let pool = &provider.pool;
    let deadline = Instant::now() + pool.budget;
    let held = pool.checkout(deadline).await.unwrap();
    let mut first = Box::pin(pool.checkout(deadline));
    let mut next = Box::pin(pool.checkout(deadline));
    let mut check = Box::pin(pool.checkout_in(deadline, Queue::Watermarks));
    poll_fn(|cx| {
        assert!(first.as_mut().poll(cx).is_pending());
        assert!(next.as_mut().poll(cx).is_pending());
        assert!(check.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    }).await;
    pool.put_back(held);
    // The first ordinary checkout keeps its FIFO position. After that, the
    // watermark gets the very same slot before the rest of the burst.
    pool.put_back(timeout_at(deadline, first).await.unwrap().unwrap());
    poll_fn(|cx| {
        assert!(next.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    }).await;
    pool.put_back(timeout_at(deadline, check).await.unwrap().unwrap());
    pool.put_back(timeout_at(deadline, next).await.unwrap().unwrap());
    assert_eq!(idle_count(&provider), 1);
    provider.close().await.unwrap();
}
