//! W18: the per-fact intake projection and the batched one store the same
//! rows, column by column, on PostgreSQL.
//!
//! An intake (a Run's start, the inputs it read, a refusal) used to write each
//! of its projections with a statement of its own; it now collects them and
//! writes each table once. Both shapes build their rows with the shared
//! projection rules. Every fact shape an intake can carry is written twice
//! into one isolated database — once per shape, each in a transaction that is
//! rolled back — and the full ordered rows both left in `view_timeline`,
//! `view_review_input` and `view_subagent_detail_source` are compared.
//!
//! The two shapes are the provider's own (`providers::postgres::contract`),
//! not copies made for this test, so what is compared is what production
//! writes on each path.

#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::postgres::{PostgresProvider, contract, contract::Fact},
    store::{
        CreateSessionWithBackground, CreationBackground, NewSession, ProductSource, SessionAdmission,
        StoreError,
    },
};
use serde_json::{Value, json};
use sqlx_core::{
    connection::Connection,
    query::query,
    query_as::query_as,
    query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "intake-projection",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const MAIN: &str = "main";
const CHILD: &str = "child";
const RUN: &str = "run-a";
const CHILD_RUN: &str = "child-run";
const AT: f64 = 1_760_000_000.25;

/// One fact of an intake: `(kind, run_id, step, content)`.
type Source = (&'static str, Option<&'static str>, Option<u64>, String);

/// One intake: the facts `write_intake` hands the projector, in order.
struct Case {
    name: &'static str,
    /// The agent the facts belong to; a child's facts are the ones a detail
    /// row is stored for.
    agent: &'static str,
    facts: Vec<Source>,
}

/// A Run's start at `start_seq`. `write_intake` gives the start the position
/// before its first input (`first_input - 1`), and the projection requires the
/// waking input's `trigger_input_seq` to be greater than the start's own
/// sequence: the waking input is the fact that follows it.
fn started(start_seq: u64, title: &str, request_id: &str) -> String {
    json!({
        "title": title, "purpose": "normal", "trigger_input_seq": start_seq + 1,
        "trigger": {"kind": "user_message", "request_id": request_id},
    })
    .to_string()
}

/// A `user_message` input, as the journal records it.
fn user_message(request_id: &str, body: &str) -> String {
    json!({
        "kind": "user_message", "source": "inbox", "request_id": request_id,
        "title": format!("title-{request_id}"),
        "messages": [{"role": "user", "origin": "user", "content": body, "timestamp": AT}],
    })
    .to_string()
}

/// A refusal: a config the resolver could not apply.
fn refused() -> String {
    json!({
        "kind": "config_update", "source": "inbox", "request_id": "req-bad", "received_at": AT,
        "error": {"code": "INVALID_CONFIG", "message": "the configuration names no model"},
    })
    .to_string()
}

/// A `subagent_result` input: the child's answer read back into the parent.
fn subagent_result() -> String {
    json!({
        "kind": "subagent_result", "source": "subagent", "request_id": "result-1",
        "title": "Review the draft",
        "messages": [{"role": "user", "content": "the review, in full"}],
    })
    .to_string()
}

/// Every fact shape an intake writes.
fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "run.started then one input.received (a first start)",
            agent: MAIN,
            facts: vec![
                ("run.started", Some(RUN), None, started(10, "First", "req-1")),
                ("input.received", Some(RUN), Some(0), user_message("req-1", "write the draft")),
            ],
        },
        Case {
            name: "run.started then three input.received",
            agent: MAIN,
            facts: vec![
                ("run.started", Some(RUN), None, started(10, "Batch", "req-1")),
                ("input.received", Some(RUN), Some(0), user_message("req-1", "first")),
                ("input.received", Some(RUN), Some(0), user_message("req-2", "second")),
                ("input.received", Some(RUN), Some(0), user_message("req-3", "third")),
            ],
        },
        Case {
            name: "two input.received read into a Run at its step",
            agent: MAIN,
            facts: vec![
                ("input.received", Some(RUN), Some(2), user_message("req-2", "then read it")),
                ("input.received", Some(RUN), Some(2), user_message("req-3", "and report")),
            ],
        },
        Case {
            name: "a refusal beside a Run's input: the refusal belongs to no Run",
            agent: MAIN,
            facts: vec![
                ("input.received", Some(RUN), Some(1), user_message("req-2", "a valid input")),
                ("input.rejected", None, None, refused()),
            ],
        },
        Case {
            name: "the parent reads a subagent's result",
            agent: MAIN,
            facts: vec![("input.received", Some(RUN), Some(3), subagent_result())],
        },
        Case {
            name: "a subagent's run.started then input.received",
            agent: CHILD,
            facts: vec![
                ("run.started", Some(CHILD_RUN), None, started(10, "Child", "req-1")),
                ("input.received", Some(CHILD_RUN), Some(0), user_message("req-1", "read the draft")),
            ],
        },
        Case {
            name: "a subagent's input.received read into its Run",
            agent: CHILD,
            facts: vec![("input.received", Some(CHILD_RUN), Some(1), user_message("req-3", "again"))],
        },
    ]
}

fn fact<'a>(session: &'a str, agent: &'a str, seq: u64, rev: u64, source: &'a Source) -> Fact<'a> {
    let (kind, run, step, content) = source;
    Fact {
        session_id: session,
        agent_id: agent,
        seq,
        rev,
        run_id: *run,
        step: *step,
        kind,
        content,
        occurred_at: AT,
    }
}

type TimelineRow = (
    i64,
    i64,
    String,
    i64,
    i64,
    Option<String>,
    Option<i64>,
    String,
    Option<String>,
    String,
    Option<f64>,
    bool,
);
type ReviewRow = (String, i64, String, String);
type DetailRow = (i64, String, Option<String>, Option<i64>, i64, String, String, f64);

/// The stored projections, every column, in primary-key order.
async fn rows(
    conn: &mut PgConnection,
    session: &str,
    agent: &str,
) -> (Vec<TimelineRow>, Vec<ReviewRow>, Vec<DetailRow>) {
    let timeline = query_as::<_, TimelineRow>(
        "SELECT seq, idx, entry_key, last_seq, rev, run_id, step, kind, request_id, payload, ended_at, completed
         FROM view_timeline WHERE product_id = $1 AND session_id = $2 AND agent_id = $3
         ORDER BY seq, idx",
    )
    .bind(PRODUCT.product_id)
    .bind(session)
    .bind(agent)
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let reviews = query_as::<_, ReviewRow>(
        "SELECT run_id, seq, content, content_digest FROM view_review_input
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 ORDER BY run_id, seq",
    )
    .bind(PRODUCT.product_id)
    .bind(session)
    .bind(agent)
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let details = query_as::<_, DetailRow>(
        "SELECT seq, run_id, call_id, step, format_version, content, content_digest, occurred_at
         FROM view_subagent_detail_source
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 ORDER BY seq",
    )
    .bind(PRODUCT.product_id)
    .bind(session)
    .bind(agent)
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    (timeline, reviews, details)
}

/// One fact through the per-fact shape: this is what the single-session
/// intake wrote before it collected its projections.
async fn per_fact(
    conn: &mut PgConnection,
    session: &str,
    agent: &str,
    sources: &[Source],
    seq: u64,
    rev: u64,
    declared_main: bool,
) -> Result<(), StoreError> {
    for (index, source) in sources.iter().enumerate() {
        contract::per_fact(conn, PRODUCT.product_id, fact(session, agent, seq + index as u64, rev, source), declared_main)
            .await?;
    }
    Ok(())
}

/// The same facts through the batched shape: collected, then one statement
/// per table.
async fn batched(
    conn: &mut PgConnection,
    session: &str,
    agent: &str,
    sources: &[Source],
    seq: u64,
    rev: u64,
    declared_main: bool,
) -> Result<(), StoreError> {
    let mut projection = contract::Batched::default();
    for (index, source) in sources.iter().enumerate() {
        contract::collect(
            &mut projection,
            conn,
            PRODUCT.product_id,
            fact(session, agent, seq + index as u64, rev, source),
            declared_main,
        )
        .await?;
    }
    contract::write(projection, conn, PRODUCT.product_id).await
}

/// Write one intake through both shapes, each in a transaction that is rolled
/// back, and return what each left behind.
async fn both_shapes(
    conn: &mut PgConnection,
    session: &str,
    agent: &str,
    sources: &[Source],
    seq: u64,
    rev: u64,
) -> (
    (Vec<TimelineRow>, Vec<ReviewRow>, Vec<DetailRow>),
    (Vec<TimelineRow>, Vec<ReviewRow>, Vec<DetailRow>),
) {
    let declared_main = agent == MAIN;
    let mut tx = conn.begin().await.unwrap();
    per_fact(&mut tx, session, agent, sources, seq, rev, declared_main).await.unwrap();
    let one_by_one = rows(&mut tx, session, agent).await;
    tx.rollback().await.unwrap();

    let mut tx = conn.begin().await.unwrap();
    batched(&mut tx, session, agent, sources, seq, rev, declared_main).await.unwrap();
    let all_at_once = rows(&mut tx, session, agent).await;
    tx.rollback().await.unwrap();
    (one_by_one, all_at_once)
}

/// What a test body gets: the database the fixture created, and the session
/// with a main agent and one child in it.
struct Fixture {
    conn: PgConnection,
    session: String,
}

async fn isolated(test: impl AsyncFnOnce(Fixture)) {
    let url = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("the intake projection equivalence contract requires ANYWHERE_TEST_POSTGRES_URL");
    let options: PgConnectOptions = url.parse().unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let suffix: String = query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    let database = format!("intake_projection_{suffix}");
    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &database).await;
    let _cleanup = pg_statement_counts::StatementDatabaseGuard::new(url, database);
    let provider = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, Duration::from_secs(10))
        .await
        .unwrap();
    provider.initialize_schema().await.unwrap();
    let mut setup = PgConnection::connect_with(&scoped).await.unwrap();
    query(
        "INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', '2026-01-01T00:00:00Z')",
    )
    .bind(PRODUCT.product_id)
    .execute(&mut setup)
    .await
    .unwrap();
    let SessionAdmission::Created(session) = provider
        .create_session_current(
            NewSession { product: PRODUCT, request_id: "create", main_agent_id: MAIN, metadata: None },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("the fixture must create the main agent")
    };
    // A child row: the detail-source writer stores a fact only when its agent
    // has a parent, exactly as a dispatched child does in production.
    query(
        "INSERT INTO view_agent (product_id, session_id, agent_id, parent_agent_id, creation_state, status,
                                 folded_through, rev, agent_rev, inbox_rev)
         VALUES ($1, $2, $3, $4, 'created', 'idle', 1, 1, 1, 0)",
    )
    .bind(PRODUCT.product_id)
    .bind(&session)
    .bind(CHILD)
    .bind(MAIN)
    .execute(&mut setup)
    .await
    .unwrap();
    let conn = PgConnection::connect_with(&scoped).await.unwrap();
    test(Fixture { conn, session }).await;
}

/// Every intake shape: both shapes leave the same rows, in all three tables.
#[tokio::test]
async fn per_fact_and_batched_intake_projection_store_identical_rows() {
    isolated(|Fixture { mut conn, session }| async move {
        for case in cases() {
            let (one_by_one, all_at_once) = both_shapes(&mut conn, &session, case.agent, &case.facts, 10, 7).await;
            assert!(
                !one_by_one.0.is_empty(),
                "{}: the case must project at least one card",
                case.name
            );
            assert_eq!(one_by_one.0, all_at_once.0, "{}: view_timeline differs", case.name);
            assert_eq!(one_by_one.1, all_at_once.1, "{}: view_review_input differs", case.name);
            assert_eq!(
                one_by_one.2, all_at_once.2,
                "{}: view_subagent_detail_source differs",
                case.name
            );
        }
    })
    .await;
}

/// The shapes reach every table an intake writes, and each fact lands where it
/// should. Without this, a shape that projected nothing on both paths would
/// compare equal for the wrong reason.
#[tokio::test]
async fn the_equivalence_shapes_reach_every_intake_table() {
    isolated(|Fixture { mut conn, session }| async move {
        let mut seen = [false; 4];
        for case in cases() {
            let (_, stored) = both_shapes(&mut conn, &session, case.agent, &case.facts, 10, 7).await;
            seen[0] |= stored.0.iter().any(|row| row.7 == "run");
            seen[1] |= stored.0.iter().any(|row| row.7 == "input.received");
            seen[2] |= !stored.1.is_empty();
            seen[3] |= !stored.2.is_empty();
        }
        assert_eq!(
            seen,
            [true; 4],
            "a Run card, an input card, a review input and a detail source must all be reached"
        );
    })
    .await;
}

/// A child's facts store detail rows on both shapes; a main agent's store none.
#[tokio::test]
async fn only_a_childs_facts_store_detail_sources_on_both_shapes() {
    isolated(|Fixture { mut conn, session }| async move {
        let sources = vec![
            ("run.started", Some(RUN), None, started(10, "Who", "req-1")),
            ("input.received", Some(RUN), Some(0), user_message("req-1", "who is watched")),
        ];
        let (_, main) = both_shapes(&mut conn, &session, MAIN, &sources, 10, 7).await;
        assert!(main.2.is_empty(), "a main agent has no parent to observe it");
        let (_, child) = both_shapes(&mut conn, &session, CHILD, &sources, 10, 7).await;
        assert_eq!(child.2.len(), 2, "the start and the input are both detail sources of a child");
        assert_eq!(child.2.iter().map(|row| row.1.as_str()).collect::<Vec<_>>(), [RUN, RUN]);
    })
    .await;
}

/// A later revision lands the same way on both shapes: each card carries the
/// revision and `last_seq` of its own fact, and the review and detail rows the
/// later revision's coordinates.
#[tokio::test]
async fn a_later_revision_is_stored_the_same_by_both_shapes() {
    isolated(|Fixture { mut conn, session }| async move {
        let sources = vec![
            ("input.received", Some(RUN), Some(3), user_message("req-7", "at a later revision")),
            ("input.received", Some(RUN), Some(3), user_message("req-8", "and one more")),
        ];
        let (one_by_one, all_at_once) = both_shapes(&mut conn, &session, MAIN, &sources, 30, 11).await;
        assert_eq!(one_by_one, all_at_once);
        let coordinates: Vec<_> = one_by_one.0.iter().map(|row| (row.0, row.3, row.4, row.6)).collect();
        assert_eq!(coordinates, vec![(30, 30, 11, Some(3)), (31, 31, 11, Some(3))]);
        assert_eq!(one_by_one.1.iter().map(|row| row.1).collect::<Vec<_>>(), [30, 31]);
    })
    .await;
}

/// An intake's cards are not model output: both shapes store the recorded
/// text unchanged, whether or not the deployment declares terms to mask.
#[tokio::test]
async fn intake_cards_keep_the_recorded_text_on_both_shapes() {
    isolated(|Fixture { mut conn, session }| async move {
        let sources = vec![
            ("run.started", Some(RUN), None, started(10, "Masked", "req-mask")),
            ("input.received", Some(RUN), Some(0), user_message("req-mask", "fixture-hidden stays")),
        ];
        let (one_by_one, all_at_once) = both_shapes(&mut conn, &session, MAIN, &sources, 10, 7).await;
        assert_eq!(one_by_one, all_at_once);
        let card: Value = serde_json::from_str(&one_by_one.0[1].9).unwrap();
        // A user input's text travels on its message list; the card has no
        // top-level `content` (only a child's result or a process notice has).
        assert_eq!(
            card["messages"][0]["content"], "fixture-hidden stays",
            "an input is not model output and is never masked"
        );
        assert!(card.get("content").is_none(), "a user input card carries no top-level content");
        let review: Value = serde_json::from_str(&one_by_one.1[0].2).unwrap();
        assert_eq!(review["messages"][0]["content"], "fixture-hidden stays");
        assert_eq!(one_by_one.0[0].7, "run");
        assert_eq!(one_by_one.0[1].7, "input.received");
    })
    .await;
}

/// A refusal is one card that belongs to no Run and no step, and the same one
/// on both shapes.
#[tokio::test]
async fn a_refusal_is_the_same_run_less_card_on_both_shapes() {
    isolated(|Fixture { mut conn, session }| async move {
        let sources = vec![
            ("input.received", Some(RUN), Some(1), user_message("req-2", "a valid input")),
            ("input.rejected", None, None, refused()),
        ];
        let (one_by_one, all_at_once) = both_shapes(&mut conn, &session, MAIN, &sources, 10, 7).await;
        assert_eq!(one_by_one, all_at_once);
        let refusal = &one_by_one.0[1];
        assert_eq!((refusal.5.as_deref(), refusal.6, refusal.7.as_str()), (None, None, "input.rejected"));
        let card: Value = serde_json::from_str(&refusal.9).unwrap();
        assert_eq!(card["error"]["code"], "INVALID_CONFIG");
        assert_eq!(card["error"]["message"], "the configuration names no model");
        assert_eq!(one_by_one.0[0].5.as_deref(), Some(RUN), "the valid input stays the Run's");
    })
    .await;
}

/// A notice-like input (`system_notice`, `config_update`) projects no card on
/// either shape: the equivalence must hold for "nothing" too.
#[tokio::test]
async fn an_input_that_projects_no_card_projects_none_on_both_shapes() {
    isolated(|Fixture { mut conn, session }| async move {
        let notice = json!({
            "kind": "system_notice", "source": "inbox", "request_id": "notice-1",
            "messages": [{"role": "system-reminder", "content": "workspace changed"}],
        })
        .to_string();
        let sources = vec![
            ("run.started", Some(RUN), None, started(10, "Notice", "req-1")),
            ("input.received", Some(RUN), Some(0), notice),
        ];
        let (one_by_one, all_at_once) = both_shapes(&mut conn, &session, MAIN, &sources, 10, 7).await;
        assert_eq!(one_by_one, all_at_once);
        assert_eq!(one_by_one.0.len(), 1, "only the Run card");
        assert!(one_by_one.1.is_empty(), "a notice is no review input");
    })
    .await;
}
