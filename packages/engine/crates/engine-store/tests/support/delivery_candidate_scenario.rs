#![allow(dead_code)]
// The candidate-selection scenario for delivery-fair-scan, shared by the
// SQLite, PostgreSQL and MySQL contract files. Each of those files mounts this
// module and runs `scenario`, `claim_scenario` and `requeue_scenario` against
// its own provider. Keep this module free of database-specific setup: the
// `Inspector` enum is the only place that knows which database it talks to.
//
// `#![allow(dead_code)]`: one mount uses the Sqlite variant and never the
// Postgres/Mysql ones, so without it each file would warn about the others.
// delivery-fair-scan, the candidate side: which deliveries a scan may offer,
// and in what order. The same contract runs on SQLite, PostgreSQL and MySQL.
//
// Observed through `delivery_page`, the port the pump reads: on PostgreSQL and
// MySQL the page read also claims the rows it returns; on SQLite the rows come
// back unclaimed. Either way the *candidate set and its order* are the facts:
//
// - earliest due time first, then production order (`next_attempt_at, recorded_seq`);
// - a delivery that is not yet due is not a candidate;
// - a delivery held by a valid claim is not a candidate;
// - a delivery recorded after the scan's watermark is not a candidate, so new
//   traffic never extends a scan that has already started;
// - two readers claiming the same delivery: exactly one gets it.

use std::time::Duration;

use anywhere_engine_store::store::{
    CreateSessionWithBackground, CreationBackground, CrossAgentDeliveryStore, DeliveryCursor,
    DeliveryEffect, NewSession, ProductSource, SessionAdmission,
};
use serde_json::json;
// `Executor` is needed only by the PostgreSQL and MySQL arms. The SQLite mount
// never compiles those arms' uses, so it would otherwise warn; this module is a
// fixture shared by three targets, like `support/pg_statement_counts.rs`.
#[allow(unused_imports)]
use sqlx_core::executor::Executor;
use sqlx_core::{query::query, query_scalar::query_scalar, raw_sql::raw_sql};

pub const BUDGET: Duration = Duration::from_secs(10);
pub const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "fair-scan-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
pub const SESSION: &str = "s-fair";
pub const MAIN: &str = "m";

/// The ports one database offers to the scenario: the Store under test and a
/// second, independent connection to the same data, standing in for a second node.
/// Two independent Store connections to the same data, standing in for two
/// nodes, plus a raw connection for seeding and reading durable rows.
/// `CrossAgentDeliveryStore` has associated constants, so the nodes are
/// generic over the provider instead of trait objects.
pub struct Nodes<S: CrossAgentDeliveryStore> {
    pub first: S,
    pub second: S,
    pub inspector: Inspector,
    /// The session of the main agent, as the admission path named it.
    session: String,
}

impl<S: CrossAgentDeliveryStore> Nodes<S> {
    pub fn new(first: S, second: S, inspector: Inspector, session: String) -> Self {
        Self { first, second, inspector, session }
    }
}

/// Create the fixture's main agent through the real admission path, so the
/// target of a `return_result` delivery exists exactly as production creates it.
/// The Engine chooses the session id; the fixture only carries it.
pub async fn create_main_agent<S: CrossAgentDeliveryStore + CreateSessionWithBackground>(store: &S) -> String {
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession { product: PRODUCT, request_id: "create", main_agent_id: MAIN, metadata: None },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("the fixture session must be new");
    };
    session
}

pub enum Inspector {
    Sqlite(rusqlite::Connection),
    Postgres(sqlx_postgres::PgConnection),
    Mysql(sqlx_mysql::MySqlConnection),
}

impl Inspector {
    async fn execute(&mut self, sql: &str) {
        match self {
            Self::Sqlite(conn) => conn.execute_batch(sql).unwrap(),
            Self::Postgres(conn) => {
                query(sql).execute(&mut *conn).await.unwrap();
            }
            Self::Mysql(conn) => {
                raw_sql(sql).execute(&mut *conn).await.unwrap();
            }
        }
    }

    /// Seed one outbox row. Callers insert in production order so that the
    /// databases which assign `recorded_seq` themselves (PostgreSQL
    /// `GENERATED ALWAYS AS IDENTITY`, SQLite `AUTOINCREMENT`) number the rows
    /// in that order; MySQL has a plain primary key, so it is given the number.
    async fn seed(
        &mut self,
        session: &str,
        delivery_id: &str,
        next_attempt_at: f64,
        claim: Option<(&str, f64)>,
    ) {
        // Both claim columns are NULL together, as the schema requires; the
        // bound Option keeps them a real NULL rather than the string 'NULL'.
        let content = json!({"kind":"return_result","data":{"title":delivery_id,"body":"fixture","wake":false}});
        match self {
            Self::Sqlite(conn) => {
                conn.execute(
                    "INSERT INTO delivery_outbox (delivery_id, session_id, source_agent, target_agent, kind, content,
                         recorded_at, next_attempt_at, claim_token, claim_until, product_id)
                     VALUES (?1, ?2, 'c-x', ?3, 'return_result', ?4, ?5, ?6, ?7, ?8, ?9)",
                    rusqlite::params![
                        delivery_id, session, MAIN, content.to_string(),
                        next_attempt_at - 600.0, next_attempt_at,
                        claim.map(|(t, _)| t), claim.map(|(_, u)| u), PRODUCT.product_id,
                    ],
                ).unwrap();
            }
            Self::Postgres(conn) => {
                query(
                    "INSERT INTO delivery_outbox (delivery_id, session_id, source_agent, target_agent, kind, content,
                         recorded_at, next_attempt_at, claim_token, claim_until, product_id)
                     VALUES ($1, $2, 'c-x', $3, 'return_result', $4, $5, $6, $7, $8, $9)",
                )
                .bind(delivery_id).bind(session).bind(MAIN).bind(content.to_string())
                .bind(next_attempt_at - 600.0).bind(next_attempt_at)
                .bind(claim.map(|(t, _)| t)).bind(claim.map(|(_, u)| u))
                .bind(PRODUCT.product_id)
                .execute(&mut *conn).await.unwrap();
            }
            // MySQL has no identity on the outbox: the Store allocates a
            // production position from one of 32 `delivery_order` counters
            // (`IF(recorded_through = 0, id, recorded_through + 32)`), and the
            // scan's watermark is the highest position across all counters. A
            // row inserted without that allocation sits outside the watermark
            // and is never a candidate, so the fixture allocates the same way.
            // It always uses counter 1: positions 1, 33, 65, ... keep insertion
            // order, which is all the scenario relies on.
            Self::Mysql(conn) => {
                let updated = query(
                    "UPDATE delivery_order SET recorded_through =
                        IF(recorded_through = 0, id, recorded_through + 32) WHERE id = 1",
                )
                .execute(&mut *conn)
                .await
                .unwrap();
                assert_eq!(updated.rows_affected(), 1, "delivery_order counter 1 exists");
                let position: i64 = query_scalar("SELECT recorded_through FROM delivery_order WHERE id = 1")
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap();
                query(
                    "INSERT INTO delivery_outbox (recorded_seq, delivery_id, session_id, source_agent, target_agent, kind, content,
                         recorded_at, next_attempt_at, claim_token, claim_until, product_id)
                     VALUES (?, ?, ?, 'c-x', ?, 'return_result', ?, ?, ?, ?, ?, ?)",
                )
                .bind(position).bind(delivery_id).bind(session).bind(MAIN).bind(content.to_string())
                .bind(next_attempt_at - 600.0).bind(next_attempt_at)
                .bind(claim.map(|(t, _)| t)).bind(claim.map(|(_, u)| u))
                .bind(PRODUCT.product_id)
                .execute(&mut *conn).await.unwrap();
            }
        }
    }

    /// (target rows written by this delivery, outbox rows for this delivery).
    /// A `return_result` delivery writes its inbox row under its own id as the
    /// source key (O-03), so the first count is keyed on the delivery, not on
    /// the agent: it stays exact no matter what earlier scenarios left behind.
    /// The pair is what "no half-written effect" means: either both moved
    /// together (the target row exists and the delivery is gone) or neither did.
    async fn effect(&mut self, session: &str, agent: &str, delivery_id: &str) -> (i64, i64) {
        // Keyed on the delivery alone; the target is named at each call site
        // so the assertion reads as "this delivery's effect on that agent".
        let _ = (session, agent);
        match self {
            Self::Sqlite(conn) => (
                conn.query_row(
                    "SELECT count(*) FROM inbox WHERE request_id=?1",
                    [delivery_id], |r| r.get(0)).unwrap(),
                conn.query_row(
                    "SELECT count(*) FROM delivery_outbox WHERE delivery_id=?1",
                    [delivery_id], |r| r.get(0)).unwrap(),
            ),
            Self::Postgres(conn) => {
                let inbox: i64 = query_scalar("SELECT count(*) FROM inbox WHERE request_id=$1")
                    .bind(delivery_id).fetch_one(&mut *conn).await.unwrap();
                let outbox: i64 = query_scalar("SELECT count(*) FROM delivery_outbox WHERE delivery_id=$1")
                    .bind(delivery_id).fetch_one(&mut *conn).await.unwrap();
                (inbox, outbox)
            }
            Self::Mysql(conn) => {
                let inbox: i64 = query_scalar("SELECT count(*) FROM inbox WHERE request_id=?")
                    .bind(delivery_id).fetch_one(&mut *conn).await.unwrap();
                let outbox: i64 = query_scalar("SELECT count(*) FROM delivery_outbox WHERE delivery_id=?")
                    .bind(delivery_id).fetch_one(&mut *conn).await.unwrap();
                (inbox, outbox)
            }
        }
    }

    /// Remove every outbox and inbox row of the fixture session, so the next
    /// scenario starts from an empty queue (used between scenarios only).
    async fn clear_queue(&mut self) {
        match self {
            Self::Sqlite(conn) => conn.execute_batch("DELETE FROM delivery_outbox;").unwrap(),
            Self::Postgres(conn) => {
                query("DELETE FROM delivery_outbox").execute(&mut *conn).await.unwrap();
            }
            Self::Mysql(conn) => {
                query("DELETE FROM delivery_outbox").execute(&mut *conn).await.unwrap();
            }
        }
    }

    /// Age one delivery's claim so it is no longer valid.
    async fn expire_claim(&mut self, delivery_id: &str) {
        match self {
            Self::Sqlite(conn) => {
                conn.execute(
                    "UPDATE delivery_outbox SET claim_until = unixepoch('subsec') - 0.001 WHERE delivery_id=?1",
                    [delivery_id]).unwrap();
            }
            Self::Postgres(conn) => {
                query("UPDATE delivery_outbox SET claim_until = extract(epoch FROM clock_timestamp()) - 0.001::double precision WHERE delivery_id=$1")
                    .bind(delivery_id).execute(&mut *conn).await.unwrap();
            }
            Self::Mysql(conn) => {
                query("UPDATE delivery_outbox SET claim_until = UNIX_TIMESTAMP(UTC_TIMESTAMP(6)) + 0E0 - 0.001 WHERE delivery_id=?")
                    .bind(delivery_id).execute(&mut *conn).await.unwrap();
            }
        }
    }

    /// The database's own clock, read on a fresh connection.
    async fn now(&mut self) -> f64 {
        match self {
            Self::Sqlite(conn) => {
                conn.query_row("SELECT unixepoch('subsec')", [], |r| r.get(0)).unwrap()
            }
            // The same clock expression the Store uses, on the same axis as the
            // rows it writes, cast to a double so the driver decodes an f64.
            Self::Postgres(conn) => {
                query_scalar::<_, f64>("SELECT extract(epoch FROM clock_timestamp())::double precision")
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap()
            }
            Self::Mysql(conn) => {
                query_scalar::<_, f64>("SELECT UNIX_TIMESTAMP(UTC_TIMESTAMP(6)) + 0E0")
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap()
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Seeded {
    id: &'static str,
    /// Relative to the scan's "now": negative = already due.
    due_in: f64,
}

/// Nine deliveries of the same group, produced in this order but due at
/// scrambled times. A scan must offer them by due time, and among equal due
/// times by production order.
pub const GROUP: [Seeded; 6] = [
    Seeded { id: "due-late", due_in: 60.0 },
    Seeded { id: "due-early-b", due_in: -30.0 },
    Seeded { id: "due-early-a", due_in: -30.0 },
    Seeded { id: "due-mid", due_in: -10.0 },
    Seeded { id: "held-by-claim", due_in: -40.0 },
    Seeded { id: "due-oldest", due_in: -50.0 },
];

/// What the scenario expects of a fresh scan, in order.
fn expected_order() -> Vec<&'static str> {
    vec!["due-oldest", "due-early-b", "due-early-a", "due-mid"]
}

pub async fn scenario<S: CrossAgentDeliveryStore>(nodes: &mut Nodes<S>) {
    let boundary = nodes.first.delivery_scan_boundary().await.unwrap();
    assert_eq!(boundary.recorded_through, 0, "a fresh database has recorded nothing");
    assert!(nodes.first.begin_delivery_scan().await.unwrap().is_none());

    // O-05. A watermark survives a drain. A future-only queue must not open
    // a speculative reservation either. A new wake always samples afresh.
    let now = nodes.inspector.now().await;
    nodes.inspector.seed(&nodes.session, "future-only", now + 3600.0, None).await;
    assert!(nodes.first.delivery_scan_boundary().await.unwrap().recorded_through > 0);
    assert!(nodes.first.begin_delivery_scan().await.unwrap().is_none(), "backoff");
    nodes.inspector.clear_queue().await;
    assert!(nodes.first.delivery_scan_boundary().await.unwrap().recorded_through > 0);
    assert!(nodes.first.begin_delivery_scan().await.unwrap().is_none(), "drained");
    nodes.inspector.seed(&nodes.session, "held-first", now - 80.0, Some(("other-node", now + 3600.0))).await;
    nodes.inspector.seed(&nodes.session, "due-behind", now - 60.0, None).await;
    let scan = nodes.second.begin_delivery_scan().await.unwrap().expect("held head cannot hide due work");
    let page = nodes.second.delivery_page(scan, None, 1).await.unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].0.delivery_id, "due-behind");
    nodes.inspector.clear_queue().await;
    let now = nodes.inspector.now().await;

    // Seed the group in production order. `recorded_seq` follows insertion
    // order on PostgreSQL and SQLite and is passed explicitly on MySQL.
    for row in GROUP.iter() {
        let claim = (row.id == "held-by-claim").then_some(("live-node", now + 25.0));
        nodes.inspector.seed(&nodes.session, row.id, now + row.due_in, claim).await;
    }

    let boundary = nodes.first.delivery_scan_boundary().await.unwrap();
    assert!(
        boundary.recorded_through >= GROUP.len() as i64,
        "the watermark covers every seeded row: {}",
        boundary.recorded_through
    );

    // A delivery recorded *after* the scan's watermark, and already overdue:
    // it must not extend the scan that has just started.
    nodes
        .inspector
        .seed(&nodes.session, "after-watermark", now - 100.0, None)
        .await;

    let page = nodes.first.delivery_page(boundary, None, 32).await.unwrap();
    let ids: Vec<&str> = page.iter().map(|(c, _)| c.delivery_id.as_str()).collect();
    assert_eq!(
        ids,
        expected_order(),
        "earliest due first, then production order; not-yet-due, held and after-watermark rows are not candidates"
    );

    // Continue the same scan past the first page: still nothing new.
    if let Some((last, _)) = page.last() {
        let after = Some(DeliveryCursor { next_attempt_at: last.cursor.next_attempt_at, recorded_seq: last.cursor.recorded_seq });
        let next = nodes.first.delivery_page(boundary, after, 32).await.unwrap();
        assert!(next.is_empty(), "the scan is exhausted under its watermark: {:?}", next.iter().map(|(c, _)| &c.delivery_id).collect::<Vec<_>>());
    }

    // A second node reads with the same watermark. On PostgreSQL and MySQL the
    // page read claims the rows it returns, so the rows node A took are no
    // longer candidates and node B gets none of them: the two pages never
    // overlap. On SQLite the page read does not claim, so node B is offered
    // the same set and the claim step below is what keeps them apart. Either
    // way, no delivery is handed to both nodes.
    let taken: std::collections::BTreeSet<String> =
        page.iter().map(|(c, claim)| (c.delivery_id.clone(), claim.is_some())).filter(|(_, claimed)| *claimed)
            .map(|(id, _)| id).collect();
    let other = nodes.second.delivery_page(boundary, None, 32).await.unwrap();
    let offered: std::collections::BTreeSet<String> =
        other.iter().map(|(c, _)| c.delivery_id.clone()).collect();
    assert!(
        offered.is_disjoint(&taken),
        "a delivery claimed by node A is never offered to node B: A={taken:?} B={offered:?}"
    );
    assert!(
        offered.iter().all(|id| expected_order().contains(&id.as_str())),
        "node B is only offered candidates under the same rules: {offered:?}"
    );

    // Two nodes ask for the same row at once: exactly one claims it. The row
    // is seeded after the page reads so no node holds a claim on it yet, which
    // keeps the race real on every database.
    let target = "due-raced";
    let now = nodes.inspector.now().await;
    nodes.inspector.seed(&nodes.session, target, now - 1.0, None).await;
    let (a, b) = tokio::join!(
        nodes.first.claim_delivery(target),
        nodes.second.claim_delivery(target)
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_ne!(a.is_some(), b.is_some(), "exactly one node claims a delivery (O-06)");
    assert!(
        a.is_some() || b.is_some(),
        "the race has a winner: the row was due and unclaimed"
    );
}

/// The claim side of the scenario, on public state only: what a delivery left
/// behind by one node does when another node meets it.
///
/// W15 moved "this claim is no longer mine" from a read before the
/// transaction into the lock inside it. The outward contract is unchanged and
/// is what this test pins: a delivery held by a valid claim takes no effect
/// and leaves no half-written rows; once that claim expires another node
/// claims it and the effect lands exactly once; a node whose claim was
/// superseded gets `NotClaimed` and the row is still there to be claimed again.
pub async fn claim_scenario<S: CrossAgentDeliveryStore>(nodes: &mut Nodes<S>) {
    let session = nodes.session.clone();
    nodes.inspector.clear_queue().await;
    let delivery = "d-claim-return_result";
    let now = nodes.inspector.now().await;
    nodes.inspector.seed(&session, delivery, now - 1.0, None).await;

    // Node A claims the delivery. While its claim is valid, node B can neither
    // claim it nor apply it, and nothing is written.
    let a = nodes.first.claim_delivery(delivery).await.unwrap().expect("node A claims");
    assert_eq!(a.delivery_id, delivery);
    assert!(
        nodes.second.claim_delivery(delivery).await.unwrap().is_none(),
        "a valid claim keeps another node out (O-06)"
    );
    assert_eq!(
        (nodes.inspector.effect(&session, MAIN, delivery).await),
        (0, 1),
        "no effect while the claim is valid: no target row, delivery still pending"
    );

    // The claim window passes. Node B now claims it and applies it once.
    nodes.inspector.expire_claim(delivery).await;
    let b = nodes.second.claim_delivery(delivery).await.unwrap().expect("node B claims after expiry");
    assert_ne!(b.token, a.token, "the new claim is a different token");
    match nodes.second.apply_delivery(&b, "node-b").await.unwrap() {
        DeliveryEffect::Applied { inbox: Some(_), .. } => {}
        other => panic!("node B's fresh claim must apply the delivery: {other:?}"),
    }
    assert_eq!(
        nodes.inspector.effect(&session, MAIN, delivery).await,
        (1, 0),
        "exactly one target row and the delivery is gone, together (O-03)"
    );

    // Node A arrives late with its superseded claim: it is told the claim is
    // no longer its own, writes nothing, and nothing is duplicated.
    assert_eq!(
        nodes.first.apply_delivery(&a, "node-a").await.unwrap(),
        DeliveryEffect::NotClaimed,
        "a superseded claim is refused"
    );
    assert_eq!(
        nodes.inspector.effect(&session, MAIN, delivery).await,
        (1, 0),
        "the refused late claim changed nothing: still exactly one target row"
    );
    assert!(
        nodes.second.claim_delivery(delivery).await.unwrap().is_none(),
        "an applied delivery cannot be claimed again"
    );
}

/// A delivery whose claim expired before it was ever applied is still in the
/// outbox, intact, and a fresh claim applies it exactly once. This is the
/// "NotClaimed leaves the row claimable again" half.
pub async fn requeue_scenario<S: CrossAgentDeliveryStore>(nodes: &mut Nodes<S>) {
    let session = nodes.session.clone();
    nodes.inspector.clear_queue().await;
    let delivery = "d-requeue-return_result";
    let now = nodes.inspector.now().await;
    nodes.inspector.seed(&session, delivery, now - 1.0, None).await;
    let a = nodes.first.claim_delivery(delivery).await.unwrap().expect("claimed");
    // The claim ages out while the holder is still "working".
    nodes.inspector.expire_claim(delivery).await;
    assert_eq!(
        nodes.first.apply_delivery(&a, "node-a").await.unwrap(),
        DeliveryEffect::NotClaimed,
        "the holder's own expired claim no longer applies"
    );
    assert_eq!(
        nodes.inspector.effect(&session, MAIN, delivery).await,
        (0, 1),
        "an expired claim applied nothing and left the delivery in place"
    );
    // Another node picks the intact row up and applies it once.
    let b = nodes.second.claim_delivery(delivery).await.unwrap().expect("claimable again");
    assert!(matches!(
        nodes.second.apply_delivery(&b, "node-b").await.unwrap(),
        DeliveryEffect::Applied { inbox: Some(_), .. }
    ));
    assert_eq!(nodes.inspector.effect(&session, MAIN, delivery).await, (1, 0));
}
