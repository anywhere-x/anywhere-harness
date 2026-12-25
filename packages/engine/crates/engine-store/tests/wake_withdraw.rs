// @proves W-02 W-06 IB-07 IB-08 SK-04
// @scenario startup-history-bounded@d0c0dcb94e54ffcb
use std::{num::NonZeroU16, path::PathBuf};

use anywhere_engine_store::{
    providers::sqlite::{SqliteProvider, SqliteStore},
    store::{
        CreateSessionWithBackground, CreationBackground, InboxReceipt, LeaseStore, MessageAdmission,
        NewSession, PreparedUserMessage, ProductSource,
        ReceiptVersions, RunIntakeStore, ScheduledAdmissionStore, SessionAdmission, StoreError,
        WakeStore, WakeTarget, WithdrawPendingInput,
        WithdrawPendingOutcome, WithdrawStore,
    },
};
use rusqlite::Connection;
use serde_json::json;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "product-1",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";

struct Fixture {
    _directory: tempfile::TempDir,
    path: PathBuf,
    session: String,
}

impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("engine.db");
        let provider = SqliteProvider::open(&path, NonZeroU16::MIN).await.unwrap();
        Connection::open(&path)
            .unwrap()
            .execute_batch(
                "INSERT INTO products (id, name, public_key_pem, created_at) VALUES
                   ('product-1', 'fixture', 'fixture', 'fixture'),
                   ('product-2', 'fixture', 'fixture', 'fixture');",
            )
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
            panic!("expected a new session");
        };
        Self {
            _directory: directory,
            path,
            session,
        }
    }

    fn inspect(&self) -> Connection {
        Connection::open(&self.path).unwrap()
    }

    async fn connect(&self) -> SqliteProvider {
        SqliteProvider::open(&self.path, NonZeroU16::MIN)
            .await
            .unwrap()
    }

    async fn admit(&self, provider: &SqliteProvider, request_id: &str, body: &str) -> InboxReceipt {
        let config = json!({
            "agent": {"model_policy": {"model_id": "fixture"}},
            "models": [{"id": "fixture", "name": "fixture", "provider": "openai-responses",
                "base_url": "https://model.example.com/v1", "context_window_tokens": 64000,
                "api_key": {"$secret": {"kid": "fixture", "nonce": "fixture", "ct": "opaque"}}}],
            "permission": {"preset": "readonly"},
        });
        let (agent, receipt) = provider
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id,
                body,
                title: None,
                config: config.as_object().unwrap(),
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(agent, AGENT);
        let MessageAdmission::Delivered(receipt) = receipt.admission else {
            panic!("fixture should admit a new input");
        };
        receipt
    }

    fn withdraw<'a>(&'a self, input_request_id: &'a str) -> WithdrawPendingInput<'a> {
        WithdrawPendingInput {
            product: PRODUCT,
            session_id: &self.session,
            input_request_id,
            expected_arrival: None,
        }
    }

    fn revisions(&self, observer: &Connection) -> (i64, i64, i64, i64) {
        observer
            .query_row(
                "SELECT rev, agent_rev, inbox_rev, folded_through FROM view_agent
                 WHERE session_id = ?1 AND agent_id = ?2",
                [&self.session, AGENT],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap()
    }
}

fn count(observer: &Connection, query: &str) -> i64 {
    observer.query_row(query, [], |row| row.get(0)).unwrap()
}

fn target(session_id: &str, agent_id: &str, product_id: &str) -> WakeTarget {
    WakeTarget {
        session_id: session_id.to_owned(),
        agent_id: agent_id.to_owned(),
        product_id: product_id.to_owned(),
    }
}

// @scenario wake-inbox-selection@163866c55e0052b9
// @scenario wake-decision@2a4965780c91cf3f
#[tokio::test]
// @scenario inbox-read-wake@6dc0685d219beeca
async fn wake_point_and_patrol_agree_on_the_current_lease_and_view() {
    // W-02, W-06. The expired lease times come from the database clock.
    let fixture = Fixture::new().await;
    let observer = fixture.inspect();
    observer
        .execute_batch(
            "WITH agents(session_id, agent_id, parent, product, creation, status) AS (VALUES
                ('s01', 'main',  NULL,   'product-1', 'created', 'idle'),
                ('s01', 'child', 'main', 'product-1', 'created', 'running'),
                ('s02', 'main',  NULL,   'product-2', 'created', 'idle'),
                ('s03', 'main',  NULL,   'product-1', 'created', 'running'),
                ('s04', 'main',  NULL,   'product-1', 'created', 'idle'),
                ('s05', 'main',  NULL,   'product-1', 'created', 'running'),
                ('s06', 'main',  NULL,   'product-1', 'pending', 'running'),
                ('s07', 'main',  NULL,   'product-1', 'created', 'idle'),
                ('s08', 'main',  NULL,   'product-1', 'created', 'paused'),
                ('s09', 'main',  NULL,   'product-1', 'created', 'idle'))
             INSERT INTO view_agent (session_id, agent_id, parent_agent_id, product_id,
                                     creation_state, status, folded_through, rev, agent_rev, inbox_rev)
             SELECT session_id, agent_id, parent, product, creation, status, 1, 1, 1, 0 FROM agents;
             WITH inputs(session_id, source_key, kind, wake) AS (VALUES
                ('s01', 'rq-a', 'user_message', 1), ('s02', 'rq-a', 'user_message', 1),
                ('s02', 'rq-b', 'user_message', 1), ('s04', 'rq-a', 'user_message', 0),
                ('s04', 'rq-b', 'system_notice', 1), ('s07', 'rq-a', 'user_message', 1),
                ('s08', 'rq-a', 'user_message', 1), ('s09', 'rq-a', 'user_message', 1))
             INSERT INTO inbox (session_id, agent_id, source_key, kind, wake, title, body,
                                config, request_id, source_principal, product_id)
             SELECT i.session_id, a.agent_id, i.source_key, i.kind, i.wake, '', '', '{}', i.source_key, '{}', a.product_id
             FROM inputs i JOIN view_agent a ON a.session_id = i.session_id AND a.agent_id = 'main';
             INSERT INTO lease (product_id, session_id, agent_id, token, holder, expires_at) VALUES
                ('product-1', 's01', 'main', 'live-idle', 'fixture', unixepoch('subsec') + 600),
                ('product-1', 's03', 'main', 'dead-running', 'fixture', unixepoch('subsec') - 1),
                ('product-1', 's05', 'main', 'live-running', 'fixture', unixepoch('subsec') + 600),
                ('product-1', 's09', 'main', 'dead-idle', 'fixture', unixepoch('subsec') - 1);
             INSERT INTO archive_block (product_id, session_id, agent_id, packed_at)
             VALUES ('product-1', 's07', 'other-agent', unixepoch('subsec'));",
        )
        .unwrap();
    let provider = SqliteProvider::open(&fixture.path, NonZeroU16::MIN)
        .await
        .unwrap();
    let expected = [
        target("s01", "child", "product-1"),
        target("s02", AGENT, "product-2"),
        target("s03", AGENT, "product-1"),
        target("s09", AGENT, "product-1"),
    ];
    assert_eq!(provider.runnable_agents(50).await.unwrap(), expected);
    assert_eq!(provider.runnable_agents(2).await.unwrap(), expected[..2]);
    assert!(provider.runnable_agents(0).await.unwrap().is_empty());
    for candidate in expected {
        assert_eq!(
            provider
                .wake_target(&candidate.session_id, &candidate.agent_id)
                .await
                .unwrap(),
            Some(candidate)
        );
    }
    for session_id in [
        "s01",
        "s04",
        "s05",
        "s06",
        "s07",
        "s08",
        "missing",
        &fixture.session,
    ] {
        assert_eq!(provider.wake_target(session_id, AGENT).await.unwrap(), None);
    }
    assert_eq!(count(&observer, "SELECT count(*) FROM lease"), 4);
}

// @scenario wake-decision@2a4965780c91cf3f
#[tokio::test]
async fn patrol_caps_combined_results_and_orders_them_by_both_ids() {
    let fixture = Fixture::new().await;
    let store = SqliteStore::open(&fixture.path).unwrap();
    fixture
        .inspect()
        .execute_batch(
            "WITH RECURSIVE numbers(n) AS (VALUES(110) UNION ALL SELECT n - 1 FROM numbers WHERE n > 1)
             INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
                                     creation_state, status, folded_through, rev, agent_rev, inbox_rev)
             SELECT printf('s%03d', n / 2), printf('a%d', n % 2), 'product-1',
                    'parent', 'created', CASE n % 2 WHEN 0 THEN 'running' ELSE 'idle' END, 1, 1, 1, 0
             FROM numbers;
             INSERT INTO inbox (session_id, agent_id, source_key, kind, wake, title, body,
                                config, request_id, source_principal, product_id)
             SELECT session_id, agent_id, 'rq-a', 'user_message', 1, '', '', '{}', 'a', '{}', product_id
             FROM view_agent WHERE agent_id = 'a1';",
        )
        .unwrap();
    let expected: Vec<_> = (1..=100)
        .map(|n| {
            target(
                &format!("s{:03}", n / 2),
                &format!("a{}", n % 2),
                "product-1",
            )
        })
        .collect();
    assert_eq!(store.runnable_agents(usize::MAX).unwrap(), expected);
    assert_eq!(store.runnable_agents(usize::MAX).unwrap(), expected);
    assert_eq!(store.runnable_agents(1).unwrap(), expected[..1]);
}

#[tokio::test]
// @scenario config-withdrawn-delta-chain@94672137ae64163d
// @scenario inbox-races@5ccb20926e283116
async fn successful_withdrawal_removes_only_its_receipt_and_advances_both_revisions() {
    // IB-07, SK-04. There is no persistent tombstone for the withdrawn request.
    let fixture = Fixture::new().await;
    let store = fixture.connect().await;
    fixture.admit(&store, "withdraw", "withdraw").await;
    let kept = fixture.admit(&store, "keep", "keep").await;
    let observer = fixture.inspect();
    let request = fixture.withdraw("withdraw");
    assert_eq!(fixture.revisions(&observer), (3, 3, 3, 1));
    assert_eq!(
        store.withdraw_pending_input(request).await.unwrap(),
        WithdrawPendingOutcome::Withdrawn { agent_id: AGENT.into(), versions: ReceiptVersions { previous: 3, committed: 4 } }
    );
    for key in ["withdraw", "unknown"] {
        assert_eq!(
            store
                .withdraw_pending_input(fixture.withdraw(key))
                .await
                .unwrap(),
            WithdrawPendingOutcome::NotFound
        );
    }
    assert_eq!(fixture.revisions(&observer), (4, 4, 4, 1));
    assert_eq!(count(&observer, "SELECT count(*) FROM journal"), 1);
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 1);
    // The kept row still carries its own original receipt time; only the
    // withdrawn one is gone.
    let survivor: (String, i64, Option<f64>) = observer
        .query_row(
            "SELECT request_id, arrival, received_at FROM inbox",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        survivor,
        ("keep".to_owned(), kept.arrival, Some(kept.received_at))
    );
    fixture.admit(&store, "withdraw", "withdraw").await;
}

#[tokio::test]
async fn withdrawal_requires_current_credentials_and_a_main_agent_in_product_scope() {
    let fixture = Fixture::new().await;
    let store = fixture.connect().await;
    fixture.admit(&store, "pending", "pending").await;
    let observer = fixture.inspect();
    let request = fixture.withdraw("pending");
    observer
        .execute(
            "UPDATE products SET product_auth_version = 2, product_key_version = 3 WHERE id = ?1",
            [PRODUCT.product_id],
        )
        .unwrap();
    let current = ProductSource {
        product_auth_version: 2,
        product_key_version: 3,
        ..PRODUCT
    };
    let expired = observer
        .query_row("SELECT unixepoch('subsec')", [], |row| row.get(0))
        .unwrap();
    for product in [
        ProductSource {
            product_auth_version: 1,
            ..current
        },
        ProductSource {
            product_key_version: 1,
            ..current
        },
        ProductSource {
            expires_at: expired,
            ..current
        },
    ] {
        assert!(matches!(
            store.withdraw_pending_input(WithdrawPendingInput { product, ..request }).await,
            Err(StoreError::UnverifiedProduct)
        ));
    }
    assert!(matches!(
        store.withdraw_pending_input(WithdrawPendingInput {
            product: ProductSource {
                product_id: "product-2",
                ..PRODUCT
            },
            ..request
        }).await,
        Err(StoreError::AgentNotFound)
    ));
    let request = WithdrawPendingInput {
        product: current,
        ..request
    };
    let missing = WithdrawPendingInput {
        session_id: "missing",
        ..request
    };
    assert!(matches!(
        store.withdraw_pending_input(missing).await,
        Err(StoreError::AgentNotFound)
    ));
    observer
        .execute(
            "INSERT INTO view_agent (session_id, agent_id, parent_agent_id, product_id, creation_state,
                                     status, folded_through, rev, agent_rev, inbox_rev)
             VALUES (?1, 'child', 'main', 'product-1', 'created', 'idle', 1, 1, 1, 0)",
            [&fixture.session],
        )
        .unwrap();
    observer
        .execute("UPDATE inbox SET agent_id = 'child'", [])
        .unwrap();
    assert_eq!(
        store.withdraw_pending_input(request).await.unwrap(),
        WithdrawPendingOutcome::NotFound,
    );
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox WHERE agent_id = 'child'"), 1);
    observer.execute("UPDATE inbox SET agent_id = 'main'", []).unwrap();
    observer
        .execute(
            "UPDATE products SET status = 'disabled' WHERE id = ?1",
            [PRODUCT.product_id],
        )
        .unwrap();
    assert!(matches!(
        store.withdraw_pending_input(request).await,
        Err(StoreError::UnverifiedProduct)
    ));
    observer
        .execute(
            "UPDATE products SET status = 'enabled' WHERE id = ?1",
            [PRODUCT.product_id],
        )
        .unwrap();
    observer
        .execute(
            "INSERT INTO archive_block (product_id, session_id, agent_id, packed_at, payload)
             VALUES (?1, ?2, 'child', unixepoch('subsec'), x'00')",
            rusqlite::params![PRODUCT.product_id, fixture.session],
        )
        .unwrap();
    assert!(matches!(
        store.withdraw_pending_input(request).await,
        Err(StoreError::SessionArchived)
    ));
    assert_eq!(fixture.revisions(&observer), (2, 2, 2, 1));
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 1);
    assert_eq!(
        count(
            &observer,
            "SELECT count(*) FROM inbox WHERE received_at IS NOT NULL"
        ),
        1
    );
    observer.execute("DELETE FROM archive_block", []).unwrap();
    assert_eq!(
        store.withdraw_pending_input(request).await.unwrap(),
        WithdrawPendingOutcome::Withdrawn { agent_id: AGENT.into(), versions: ReceiptVersions { previous: 2, committed: 3 } }
    );
}

#[tokio::test]
async fn withdrawal_leaves_machine_rows_and_rolls_back_on_projection_failure() {
    let fixture = Fixture::new().await;
    let store = fixture.connect().await;
    fixture.admit(&store, "pending", "pending").await;
    let observer = fixture.inspect();
    let request = fixture.withdraw("pending");
    observer
        .execute("UPDATE inbox SET kind = 'system_notice'", [])
        .unwrap();
    assert_eq!(
        store.withdraw_pending_input(request).await.unwrap(),
        WithdrawPendingOutcome::NotFound,
    );
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox WHERE kind = 'system_notice'"), 1);
    observer
        .execute_batch(
            "UPDATE inbox SET kind = 'user_message';
             CREATE TRIGGER fail_revision BEFORE UPDATE OF inbox_rev ON view_agent BEGIN
                 SELECT RAISE(ABORT, 'fixture failure');
             END;",
        )
        .unwrap();
    assert!(matches!(
        store.withdraw_pending_input(request).await,
        Err(StoreError::Backend(_))
    ));
    assert_eq!(fixture.revisions(&observer), (2, 2, 2, 1));
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 1);
    assert_eq!(
        count(
            &observer,
            "SELECT count(*) FROM inbox WHERE received_at IS NOT NULL"
        ),
        1
    );
    assert_eq!(count(&observer, "SELECT count(*) FROM journal"), 1);
    observer
        .execute_batch("DROP TRIGGER fail_revision;")
        .unwrap();
    assert_eq!(
        store.withdraw_pending_input(request).await.unwrap(),
        WithdrawPendingOutcome::Withdrawn { agent_id: AGENT.into(), versions: ReceiptVersions { previous: 2, committed: 3 } }
    );
}

#[tokio::test]
async fn pending_withdrawal_and_initial_read_in_have_one_winner() {
    let fixture = Fixture::new().await;
    let submitter = fixture.connect().await;
    let consumer = fixture.connect().await;
    fixture.admit(&submitter, "request ", "racing input").await;
    let lease = consumer.acquire_lease(&fixture.session, AGENT, "fixture-worker").await.unwrap().unwrap();
    let request = fixture.withdraw("request ");
    assert_eq!(
        submitter.withdraw_pending_input(WithdrawPendingInput { input_request_id: "request", ..request }).await.unwrap(),
        WithdrawPendingOutcome::NotFound,
    );
    let observer = fixture.inspect();
    assert_eq!(fixture.revisions(&observer), (2, 2, 2, 1));
    let (withdrawal, opening) = tokio::join!(
        submitter.withdraw_pending_input(request),
        consumer.open_run(&fixture.session, AGENT, "run", &lease.token),
    );
    let received = count(&observer, "SELECT count(*) FROM journal WHERE type = 'input.received'");
    let started = count(&observer, "SELECT count(*) FROM journal WHERE type = 'run.started'");
    match (withdrawal.unwrap(), opening.unwrap()) {
        (WithdrawPendingOutcome::Withdrawn { agent_id, versions }, None) => {
            assert_eq!(agent_id, AGENT);
            assert_eq!(versions, ReceiptVersions { previous: 2, committed: 3 });
            assert_eq!(fixture.revisions(&observer), (3, 3, 3, 1));
            assert_eq!((received, started), (0, 0));
        }
        (WithdrawPendingOutcome::NotFound, Some(_)) => assert_eq!((received, started), (1, 1)),
        (withdrawal, opening) => panic!("expected one winner: {withdrawal:?}, {opening:?}"),
    }
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 0);
    let final_revisions = fixture.revisions(&observer);
    assert_eq!(submitter.withdraw_pending_input(request).await.unwrap(), WithdrawPendingOutcome::NotFound);
    assert_eq!(fixture.revisions(&observer), final_revisions);
}

// @scenario archive-intake-lock-order@6954a2fda586e089
#[tokio::test]
async fn real_intake_and_withdrawal_on_independent_connections_agree_on_a_single_winner() {
    // IB-07 and IB-08. Start the two write transactions from separate connections.
    let fixture = Fixture::new().await;
    let withdrawals = fixture.connect().await;
    let intake = fixture.connect().await;
    fixture.admit(&withdrawals, "start", "start").await;
    let lease = intake
        .acquire_lease(&fixture.session, AGENT, "fixture-worker")
        .await
        .unwrap()
        .unwrap();
    intake
        .open_run(&fixture.session, AGENT, "run", &lease.token)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        withdrawals
            .withdraw_pending_input(fixture.withdraw("start"))
            .await
            .unwrap(),
        WithdrawPendingOutcome::NotFound
    );
    fixture.admit(&withdrawals, "racing", "racing").await;
    let observer = fixture.inspect();
    let (rev, _, _, folded) = fixture.revisions(&observer);
    let source_key: String = observer
        .query_row("SELECT source_key FROM inbox WHERE request_id = 'racing'", [], |row| row.get(0))
        .unwrap();
    let request = fixture.withdraw("racing");
    let (withdrawn, consumed) = tokio::join!(
        withdrawals.withdraw_pending_input(request),
        intake.intake_step(&fixture.session, AGENT, "run", &lease.token),
    );
    let consumed = consumed.unwrap();
    let matching_facts: i64 = observer
        .query_row("SELECT count(*) FROM journal WHERE source_key = ?1", [&source_key], |row| row.get(0))
        .unwrap();
    match withdrawn.unwrap() {
        WithdrawPendingOutcome::Withdrawn { agent_id, versions } => {
            assert_eq!(agent_id, AGENT);
            assert_eq!(versions, ReceiptVersions { previous: rev, committed: rev + 1 });
            assert!(consumed.messages.is_empty());
            assert_eq!(matching_facts, 0);
        }
        WithdrawPendingOutcome::NotFound => {
            assert_eq!(consumed.messages.len(), 1);
            assert_eq!(consumed.messages[0]["content"], "racing");
            assert_eq!(matching_facts, 1);
        }
    }
    assert_eq!(
        withdrawals.withdraw_pending_input(request).await.unwrap(),
        WithdrawPendingOutcome::NotFound
    );
    assert_eq!(
        fixture.revisions(&observer),
        (rev + 1, rev + 1, rev + 1, folded + matching_facts)
    );
    assert_eq!(count(&observer, "SELECT count(*) FROM inbox"), 0);
}
