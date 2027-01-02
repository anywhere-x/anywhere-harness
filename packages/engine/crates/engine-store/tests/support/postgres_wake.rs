// @proves W-02 W-06 IB-07 IB-08 SK-04
use anywhere_engine_store::{
    providers::postgres::contract::wake_statement,
    store::{
        LeaseStatus, LeaseStore, ProductSource, ReceiptVersions, RunIntakeStore, ScheduledAdmissionStore,
        StoreError, WakeStore, WakeTarget, WithdrawPendingInput, WithdrawPendingOutcome, WithdrawStore,
    },
};
use serde_json::json;
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::PgConnection;
use std::sync::LazyLock;

use super::{AGENT, PRODUCT, RUN, count, input, isolated};

// The two wake templates carry the provider's idle-wake predicate as a
// placeholder; the production statement is the rendered text, so the test
// explains and executes exactly that (`contract::wake_statement`).
const WAKE_POINT: LazyLock<String> =
    LazyLock::new(|| wake_statement(include_str!("../../src/providers/postgres/wake_point.sql")));
const WAKE_PATROL: LazyLock<String> =
    LazyLock::new(|| wake_statement(include_str!("../../src/providers/postgres/wake_patrol.sql")));

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_patrol_caps_ordered_candidates_and_uses_partial_indexes() {
    isolated(|mut fixture| async move {
        fixture.inspect.execute(
            "INSERT INTO view_agent (session_id, agent_id, parent_agent_id, product_id,
                                     creation_state, status, folded_through, rev, agent_rev, inbox_rev)
             SELECT 's' || lpad((n / 2)::text, 3, '0'), 'a' || (n % 2), 'parent', 'fixture',
                    'created', CASE n % 2 WHEN 0 THEN 'running' ELSE 'idle' END, 1, 1, 1, 0
             FROM generate_series(1, 120) AS n;
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                     folded_through, rev, agent_rev, inbox_rev)
             SELECT 'z' || n, 'main', 'fixture', 'created', 'idle', 1, 1, 1, 0
             FROM generate_series(1, 4000) AS n;
             INSERT INTO view_agent (session_id, agent_id, product_id, creation_state, status,
                                     folded_through, rev, agent_rev, inbox_rev) VALUES
             ('e-archive', 'main', 'fixture', 'created', 'running', 1, 1, 1, 0),
             ('e-live', 'main', 'fixture', 'created', 'idle', 1, 1, 1, 0),
             ('e-pending', 'main', 'fixture', 'pending', 'running', 1, 1, 1, 0),
             ('e-paused', 'main', 'fixture', 'created', 'paused', 1, 1, 1, 0),
             ('e-no-wake', 'main', 'fixture', 'created', 'idle', 1, 1, 1, 0);
             INSERT INTO inbox (session_id, agent_id, source_key, kind, wake, title, body,
                                config, request_id, source_principal, product_id)
             SELECT session_id, agent_id, 'copy-' || n, 'user_message', true, '', '', '{}', n::text, '{}', product_id
             FROM view_agent CROSS JOIN generate_series(1, 4) AS n
             WHERE agent_id = 'a1' OR session_id IN ('e-live', 'e-paused');
             INSERT INTO inbox (session_id, agent_id, source_key, kind, wake, title, body,
                                config, request_id, source_principal, product_id)
             SELECT session_id, agent_id, 'no-wake', 'user_message', false, '', '', '{}', 'no-wake', '{}', product_id
             FROM view_agent WHERE session_id LIKE 'z%' OR session_id = 'e-no-wake';
             INSERT INTO inbox (session_id, agent_id, source_key, kind, wake, title, body,
                                config, request_id, source_principal, product_id) VALUES
             ('e-no-wake', 'main', 'unsupported', 'system_notice', true, '', '', '{}', 'unsupported', '{}', 'fixture');
             INSERT INTO lease (session_id, agent_id, token, holder, expires_at, product_id) VALUES
             ('e-live', 'main', 'live', 'fixture', EXTRACT(EPOCH FROM clock_timestamp()) + 600, 'fixture'),
             ('s001', 'a0', 'expired-run', 'fixture', EXTRACT(EPOCH FROM clock_timestamp()) - 1, 'fixture'),
             ('s002', 'a1', 'expired-idle', 'fixture', EXTRACT(EPOCH FROM clock_timestamp()) - 1, 'fixture');
             INSERT INTO archive_block (session_id, agent_id, packed_at, product_id)
             VALUES ('e-archive', 'another-agent', EXTRACT(EPOCH FROM clock_timestamp()), 'fixture');
             ANALYZE view_agent; ANALYZE inbox; ANALYZE lease; ANALYZE archive_block;",
        ).await.unwrap();
        let targets: Vec<_> = (1..=100).map(|n| WakeTarget {
            session_id: format!("s{:03}", n / 2),
            agent_id: format!("a{}", n % 2),
            product_id: "fixture".to_owned(),
        }).collect();
        assert_eq!(fixture.worker.runnable_agents(usize::MAX).await.unwrap(), targets);
        assert_eq!(fixture.peer.runnable_agents(2).await.unwrap(), targets[..2]);
        assert!(fixture.peer.runnable_agents(0).await.unwrap().is_empty());
        for candidate in &targets[..5] {
            assert_eq!(fixture.worker.wake_target(&candidate.session_id, &candidate.agent_id).await.unwrap().as_ref(), Some(candidate));
        }
        for session in ["e-archive", "e-live", "e-pending", "e-paused", "e-no-wake", "missing"] {
            assert!(fixture.peer.wake_target(session, AGENT).await.unwrap().is_none());
        }
        assert_eq!(count(&mut fixture.inspect, "SELECT count(*) FROM lease").await, 3);

        let point_plan = explain_point(&mut fixture.inspect).await;
        assert!(point_plan.contains("inbox_wake_user"), "{point_plan}");
        let patrol_sql = format!("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) {}", WAKE_PATROL.as_str());
        let patrol_plan: Vec<String> = query_scalar(&patrol_sql).bind(100_i64)
            .fetch_all(&mut fixture.inspect).await.unwrap();
        let patrol_plan = patrol_plan.join("\n");
        for index in ["view_agent_wake_running", "inbox_wake_user"] {
            assert!(patrol_plan.contains(index), "{patrol_plan}");
        }
        assert_queries_need_only_scheduling_columns(&mut fixture.inspect).await;
    }).await;
}

async fn explain_point(connection: &mut PgConnection) -> String {
    let sql = format!("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) {}", WAKE_POINT.as_str());
    let plan: Vec<String> = query_scalar(&sql)
        .bind("s000")
        .bind("a1")
        .bind("fixture")
        .fetch_all(connection)
        .await
        .unwrap();
    plan.join("\n")
}

async fn assert_queries_need_only_scheduling_columns(connection: &mut PgConnection) {
    let mut transaction = connection.begin().await.unwrap();
    // Parse both production statements with a search path containing only the
    // scheduling columns. PostgreSQL can list full physical tuples in VERBOSE
    // scan nodes even when a statement does not reference the other columns.
    transaction
        .execute(
            "CREATE TEMP VIEW view_agent AS
             SELECT session_id, agent_id, product_id, creation_state, status, blocks, last_outcome FROM view_agent;
         CREATE TEMP VIEW inbox AS SELECT session_id, agent_id, product_id, kind, wake FROM inbox;
         CREATE TEMP VIEW lease AS SELECT session_id, agent_id, product_id, expires_at FROM lease;
         CREATE TEMP VIEW archive_block AS SELECT session_id, product_id FROM archive_block;
         SET LOCAL search_path = pg_temp;",
        )
        .await
        .unwrap();
    type Identity = (String, String, String);
    let point: Identity = query_as(WAKE_POINT.as_str())
        .persistent(false)
        .bind("s000")
        .bind("a1")
        .bind("fixture")
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
    let patrol: Vec<Identity> = query_as(WAKE_PATROL.as_str())
        .persistent(false)
        .bind(2_i64)
        .fetch_all(&mut *transaction)
        .await
        .unwrap();
    assert_eq!(point, ("s000".into(), "a1".into(), "fixture".into()));
    assert_eq!(
        patrol.as_slice(),
        &[point, ("s001".into(), "a0".into(), "fixture".into())]
    );
    transaction.rollback().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_withdraw_and_intake_have_one_winner_across_connections() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        let config = withdrawal_config();
        let withdraw = |input_request_id| WithdrawPendingInput {
            product: PRODUCT,
            session_id: session,
            input_request_id,
            expected_arrival: None,
        };
        fixture
            .peer
            .submit_pending_message(input(session, "withdraw-before-start", &config))
            .await
            .unwrap();
        let first = fixture
            .worker
            .acquire_lease(session, AGENT, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        assert_eq!(
            fixture
                .peer
                .withdraw_pending_input(withdraw("withdraw-before-start"))
                .await
                .unwrap(),
            WithdrawPendingOutcome::Withdrawn {
                agent_id: AGENT.into(),
                versions: ReceiptVersions { previous: 2, committed: 3 },
            }
        );
        assert!(
            fixture
                .worker
                .open_run(session, AGENT, RUN, &first)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            fixture
                .peer
                .lease_status(session, AGENT, &first)
                .await
                .unwrap(),
            LeaseStatus::Lost
        );
        assert_eq!(
            fixture
                .peer
                .withdraw_pending_input(withdraw("withdraw-before-start"))
                .await
                .unwrap(),
            WithdrawPendingOutcome::NotFound
        );

        fixture
            .peer
            .submit_pending_message(input(session, "start", &config))
            .await
            .unwrap();
        let lease = fixture
            .worker
            .acquire_lease(session, AGENT, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        fixture
            .worker
            .open_run(session, AGENT, RUN, &lease)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            fixture
                .peer
                .withdraw_pending_input(withdraw("start"))
                .await
                .unwrap(),
            WithdrawPendingOutcome::NotFound
        );
        fixture
            .peer
            .submit_pending_message(input(session, "racing", &config))
            .await
            .unwrap();
        let before: (i64, i64) = query_as("SELECT rev, folded_through FROM view_agent")
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();

        let source_key: String = query_scalar("SELECT source_key FROM inbox WHERE request_id = 'racing'")
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
        let (withdrawn, consumed) = tokio::join!(
            fixture.peer.withdraw_pending_input(withdraw("racing")),
            fixture.worker.intake_step(session, AGENT, RUN, &lease),
        );
        let consumed = consumed.unwrap();
        let durable: i64 = query_scalar("SELECT count(*) FROM journal WHERE source_key = $1")
            .bind(source_key)
            .fetch_one(&mut fixture.inspect)
            .await
            .unwrap();
        match withdrawn.unwrap() {
            WithdrawPendingOutcome::Withdrawn { agent_id, versions } => {
                assert_eq!(agent_id, AGENT);
                assert_eq!(
                    versions,
                    ReceiptVersions { previous: before.0, committed: before.0 + 1 }
                );
                assert!(consumed.messages.is_empty());
                assert_eq!(durable, 0);
            }
            WithdrawPendingOutcome::NotFound => {
                assert_eq!(consumed.messages.len(), 1);
                assert_eq!(consumed.messages[0]["content"], "racing");
                assert_eq!(durable, 1);
            }
        }
        assert_eq!(
            fixture.peer.withdraw_pending_input(withdraw("racing")).await.unwrap(),
            WithdrawPendingOutcome::NotFound
        );
        let after: (i64, i64, i64, i64) =
            query_as("SELECT rev, agent_rev, inbox_rev, folded_through FROM view_agent")
                .fetch_one(&mut fixture.inspect)
                .await
                .unwrap();
        assert_eq!(
            after,
            (before.0 + 1, before.0 + 1, before.0 + 1, before.1 + durable)
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM inbox").await,
            0
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM inbox_receipt").await,
            0
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_withdraw_checks_authority_and_rolls_back_on_revision_failure() {
    isolated(|mut fixture| async move {
        let session = &fixture.session;
        fixture
            .peer
            .submit_pending_message(input(session, "pending", &withdrawal_config()))
            .await
            .unwrap();
        let request = WithdrawPendingInput {
            product: PRODUCT,
            session_id: session,
            input_request_id: "pending",
            expected_arrival: None,
        };
        let expired =
            query_scalar("SELECT EXTRACT(EPOCH FROM clock_timestamp())::double precision")
                .fetch_one(&mut fixture.inspect)
                .await
                .unwrap();
        assert!(matches!(
            fixture
                .worker
                .withdraw_pending_input(WithdrawPendingInput {
                    product: ProductSource {
                        expires_at: expired,
                        ..PRODUCT
                    },
                    ..request
                })
                .await,
            Err(StoreError::UnverifiedProduct)
        ));
        fixture
            .inspect
            .execute(
                "INSERT INTO products (id, name, public_key_pem, created_at)
            VALUES ('other', 'fixture', 'fixture', 'fixture')",
            )
            .await
            .unwrap();
        assert!(matches!(
            fixture
                .worker
                .withdraw_pending_input(WithdrawPendingInput {
                    product: ProductSource {
                        product_id: "other",
                        ..PRODUCT
                    },
                    ..request
                })
                .await,
            Err(StoreError::AgentNotFound)
        ));
        query(
            "INSERT INTO archive_block (session_id, agent_id, packed_at, product_id, payload)
            VALUES ($1, 'other', EXTRACT(EPOCH FROM clock_timestamp()), $2, decode('00', 'hex'))",
        )
        .bind(session)
        .bind(PRODUCT.product_id)
        .execute(&mut fixture.inspect)
        .await
        .unwrap();
        assert!(matches!(
            fixture.worker.withdraw_pending_input(request).await,
            Err(StoreError::SessionArchived)
        ));
        fixture
            .inspect
            .execute("DELETE FROM archive_block; UPDATE inbox SET kind = 'system_notice'")
            .await
            .unwrap();
        assert_eq!(
            fixture.worker.withdraw_pending_input(request).await.unwrap(),
            WithdrawPendingOutcome::NotFound
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM inbox WHERE kind = 'system_notice'").await,
            1
        );
        fixture
            .inspect
            .execute(
                "UPDATE inbox SET kind = 'user_message';
             CREATE FUNCTION fail_revision() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN RAISE EXCEPTION 'withdraw fixture revision fault'; END $$;
             CREATE TRIGGER failed_revision BEFORE UPDATE OF inbox_rev ON view_agent
             FOR EACH ROW EXECUTE FUNCTION fail_revision();",
            )
            .await
            .unwrap();
        assert!(matches!(
            fixture.worker.withdraw_pending_input(request).await,
            Err(StoreError::Backend(_))
        ));
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM inbox_receipt").await,
            1
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM inbox").await,
            1
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT rev FROM view_agent").await,
            2
        );
        fixture
            .inspect
            .execute("DROP TRIGGER failed_revision ON view_agent")
            .await
            .unwrap();
        assert_eq!(
            fixture.worker.withdraw_pending_input(request).await.unwrap(),
            WithdrawPendingOutcome::Withdrawn {
                agent_id: AGENT.into(),
                versions: ReceiptVersions { previous: 2, committed: 3 },
            }
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT rev FROM view_agent").await,
            3
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM journal").await,
            1
        );
        assert_eq!(
            count(&mut fixture.inspect, "SELECT count(*) FROM inbox_receipt").await,
            0
        );
    })
    .await;
}

fn withdrawal_config() -> serde_json::Value {
    json!({
        "agent": {"model_policy": {"model_id": "fixture"}},
        "models": [{"id": "fixture", "name": "fixture", "provider": "openai-responses",
            "base_url": "https://model.example.com/v1", "context_window_tokens": 64000,
            "api_key": {"$secret": {"kid": "fixture", "nonce": "fixture", "ct": "opaque"}}}],
        "permission": {"preset": "readonly"},
    })
}
