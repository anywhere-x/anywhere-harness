#![cfg(feature = "database-contract-tests")]

//! PostgreSQL numbers every journal row of a session from one allocation
//! position, `journal_head` on the main agent's row, instead of from each
//! subject's own `folded_through` (S-05 shared session sequence). The
//! subject's `folded_through` stays its own committed upper bound and keeps
//! serving the Runtime's version checks. These tests pin the allocation on
//! the real engine through its supported entries.
#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;


use std::{env, num::NonZeroU32, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        CreateSessionWithBackground, CreationBackground, LeaseStore, LeaseToken, MessageAdmission,
        NewSession, OpenedRunKind, PreparedUserMessage,
        ProductSource, RunCommit, RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore,
        RunRowKind, RunSnapshot, RunVersion, ScheduledAdmissionStore, SessionAdmission,
    },
};
use serde_json::{Value, json};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_scalar::query_scalar,
};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "journal-head-fixture",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const CHILD: &str = "child";
const RUN: &str = "journal-head-run";

struct Fixture {
    worker: PostgresProvider,
    peer: PostgresProvider,
    inspect: PgConnection,
    session: String,
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require a dedicated PostgreSQL endpoint")
        .parse()
        .expect("invalid PostgreSQL test connection configuration");
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert!(random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let schema = format!("journal_head_contract_{random}");

    let scoped = pg_statement_counts::isolate_database(&mut admin, &options, &schema).await;
    let result = tokio::spawn(async move {
        let budget = Duration::from_secs(10);
        let worker = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, budget)
            .await
            .unwrap();
        worker.initialize_schema().await.unwrap();
        let peer = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, budget)
            .await
            .unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        query(
            "INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version, product_key_version)
               VALUES ($1, $1, 'fixture', '2026-01-01T00:00:00Z', 1, 1)",
        )
        .bind(PRODUCT.product_id)
        .execute(&mut inspect)
        .await
        .unwrap();
        // The session is created the way `POST /sessions/create` does: through
        // the current entry, with a fresh ID the store allocates.
        let SessionAdmission::Created(session) = worker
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
            panic!("fixture must create a main agent");
        };
        test(Fixture { worker, peer, inspect, session }).await;
    })
    .await;
    pg_statement_counts::drop_database(&mut admin, &schema, true).await;
    result.unwrap();
}

impl Fixture {
    /// The session's allocation position, as the Store keeps it.
    async fn head(&mut self) -> i64 {
        query_scalar(
            "SELECT journal_head FROM view_agent
             WHERE session_id = $1 AND parent_agent_id IS NULL AND creation_state = 'created'",
        )
        .bind(&self.session)
        .fetch_one(&mut self.inspect)
        .await
        .expect("read the main row's journal_head")
    }

    /// The highest journal position any subject of the session occupies.
    async fn max_seq(&mut self) -> i64 {
        query_scalar("SELECT COALESCE(max(seq), 0) FROM journal WHERE session_id = $1")
            .bind(&self.session)
            .fetch_one(&mut self.inspect)
            .await
            .expect("read the session's max seq")
    }

    /// `(session_id, seq)` must stay unique across subjects: that is the
    /// designed unique index and what session-wide numbering protects.
    async fn assert_session_seq_unique(&mut self) {
        let duplicates: i64 = query_scalar(
            "SELECT count(*) FROM (
                 SELECT seq FROM journal WHERE session_id = $1 GROUP BY seq HAVING count(*) > 1
             ) AS duplicates",
        )
        .bind(&self.session)
        .fetch_one(&mut self.inspect)
        .await
        .expect("count duplicate session positions");
        assert_eq!(duplicates, 0, "two subjects of the session occupy one position");
    }

    /// The allocation position equals the highest occupied position: no
    /// number was skipped by every writer and none was handed out twice.
    async fn assert_head_is_max(&mut self) {
        let head = self.head().await;
        let max = self.max_seq().await;
        assert_eq!(head, max, "the main row's journal_head must equal the session's max seq");
        self.assert_session_seq_unique().await;
    }

    async fn start(&self) -> (LeaseToken, RunSnapshot) {
        // One input through the current entry. The public entry addresses the
        // session: the main agent is located inside the write transaction.
        let (agent_id, scheduled) = self
            .worker
            .submit_pending_message(PreparedUserMessage {
                product: PRODUCT,
                session_id: &self.session,
                agent_id: "",
                request_id: "prompt",
                title: None,
                body: "hello\0context",
                config: &declaration(),
                metadata: None,
            })
            .await
            .unwrap();
        assert_eq!(agent_id, AGENT);
        assert!(matches!(scheduled.admission, MessageAdmission::Delivered(_)));
        let lease = self
            .worker
            .acquire_lease(&self.session, AGENT, "worker")
            .await
            .unwrap()
            .unwrap()
            .token;
        let opened = self
            .worker
            .open_run(&self.session, AGENT, RUN, &lease)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(opened.kind, OpenedRunKind::Started);
        (lease, opened.snapshot)
    }

    async fn step(
        &self,
        lease: &LeaseToken,
        expected: RunVersion,
        rows: &[RunCommitRow],
    ) -> (RunVersion, u64) {
        let RunCommitOutcome::Committed { version, delta, .. } = self
            .worker
            .commit_run(RunCommit {
                product_id: PRODUCT.product_id,
                session_id: &self.session,
                agent_id: AGENT,
                run_id: RUN,
                lease,
                expected,
                rows,
            })
            .await
            .unwrap()
        else {
            panic!("fixture must append a fresh commit");
        };
        (version, delta.first_seq.get())
    }

}

/// A complete next-generation declaration: the policy names the one catalogue
/// entry. A session's first product input is the one that declares its
/// configuration.
fn declaration() -> serde_json::Map<String, serde_json::Value> {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read"],
        },
        "permission": {"preset": "readonly"},
    })
    .as_object()
    .unwrap()
    .clone()
}

fn row(kind: RunRowKind, source_key: &str, content: Value) -> RunCommitRow {
    RunCommitRow {
        kind,
        source_key: source_key.into(),
        content: content.as_object().unwrap().clone(),
    }
}

fn model_call(key: &str) -> RunCommitRow {
    row(
        RunRowKind::ModelCall,
        key,
        json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "usage":{"prompt_tokens":80,"completion_tokens":20},
            "message":{"role":"assistant","tool_calls":[],"content":"answer"},
        }),
    )
}

fn batch(prefix: &str) -> [RunCommitRow; 3] {
    [
        row(RunRowKind::StepStarted, &format!("{prefix}-start"), json!({})),
        model_call(&format!("{prefix}-model")),
        row(RunRowKind::StepEnded, &format!("{prefix}-end"), json!({"outcome": "completed"})),
    ]
}

// @proves L-01
#[tokio::test]
async fn postgres_creation_starts_the_session_head_at_one() {
    isolated(|mut fixture: Fixture| async move {
        // `session.created` is position 1 of the session, on the main row.
        assert_eq!(fixture.head().await, 1);
        assert_eq!(fixture.max_seq().await, 1);
        fixture.assert_head_is_max().await;
    })
    .await;
}

// @proves L-01
#[tokio::test]
async fn postgres_a_commit_is_numbered_from_the_session_head_and_moves_it() {
    isolated(|mut fixture: Fixture| async move {
        let (lease, opened) = fixture.start().await;
        // Opening the run wrote `run.started` and the input: the head moved.
        let after_open = fixture.head().await;
        assert!(after_open > 1, "opening a run allocates positions");
        fixture.assert_head_is_max().await;
        assert_eq!(
            opened.version.journal_seq, after_open as u64,
            "the main subject's own bound follows its rows while nothing else allocated"
        );

        // A commit with its real preceding version: numbered above the head.
        let (first, first_seq) = fixture
            .step(
                &lease,
                opened.version,
                &batch("first"),
            )
            .await;
        assert_eq!(first_seq, after_open as u64 + 1, "the batch starts right above the head");
        assert_eq!(first.journal_seq, after_open as u64 + 3, "three rows");
        fixture.assert_head_is_max().await;
        assert_eq!(fixture.head().await as u64, first.journal_seq, "the head moved to the batch end");

        // A second step continues from there, with the preceding version. Each
        // step opens with its own `StepStarted`, as every real batch does.
        let (second, second_seq) = fixture
            .step(
                &lease,
                first,
                &batch("second"),
            )
            .await;
        assert_eq!(second_seq, first.journal_seq + 1);
        assert_eq!(second.journal_seq, first.journal_seq + 3);
        fixture.assert_head_is_max().await;
    })
    .await;
}

// @proves L-01
#[tokio::test]
async fn postgres_a_commit_after_another_subject_allocated_skips_its_positions() {
    isolated(|mut fixture: Fixture| async move {
        let (lease, opened) = fixture.start().await;
        let head_after_open = fixture.head().await;

        // Another subject of this session takes the next position: a child
        // agent is created and writes its own first fact above the head. The
        // child's row does not own the head; only the main row does.
        {
            let child_fact = json!({"product_id": PRODUCT.product_id, "parent_agent_id": AGENT});
            let mut write = fixture.inspect.begin().await.unwrap();
            query(
                "INSERT INTO view_agent (session_id, agent_id, product_id, parent_agent_id,
                     creation_state, status, folded_through, journal_head, rev, agent_rev, inbox_rev)
                 VALUES ($1, $2, $3, $4, 'created', 'idle', 0, 0, 0, 0, 0)",
            )
            .bind(&fixture.session)
            .bind(CHILD)
            .bind(PRODUCT.product_id)
            .bind(AGENT)
            .execute(&mut *write)
            .await
            .unwrap();
            let taken: i64 = query_scalar(
                "UPDATE view_agent SET journal_head = journal_head + 1
                 WHERE session_id = $1 AND parent_agent_id IS NULL AND creation_state = 'created'
                 RETURNING journal_head",
            )
            .bind(&fixture.session)
            .fetch_one(&mut *write)
            .await
            .unwrap();
            assert_eq!(taken, head_after_open + 1, "the child took the position above the head");
            query(
                "INSERT INTO journal (session_id, agent_id, seq, type, source_key, occurred_at,
                     format_version, content, content_digest, product_id)
                 VALUES ($1, $2, $3, 'session.created', 'child-created',
                         EXTRACT(EPOCH FROM pg_catalog.clock_timestamp())::double precision, 1, $4, $5, $6)",
            )
            .bind(&fixture.session)
            .bind(CHILD)
            .bind(taken)
            .bind(child_fact.to_string())
            .bind("digest")
            .bind(PRODUCT.product_id)
            .execute(&mut *write)
            .await
            .unwrap();
            write.commit().await.unwrap();
        }
        fixture.assert_head_is_max().await;
        assert_eq!(fixture.max_seq().await, head_after_open + 1);

        // The main agent commits with the version it last saw, which did not
        // move when the child allocated. The batch must be numbered above
        // the child's position, never onto it.
        let (version, first_seq) = fixture
            .step(&lease, opened.version, &batch("after-child"))
            .await;
        assert_eq!(opened.version.journal_seq, head_after_open as u64, "the main subject's bound is unchanged by the child");
        assert_eq!(
            first_seq,
            head_after_open as u64 + 2,
            "the batch starts above the position the child took"
        );
        assert_eq!(version.journal_seq, head_after_open as u64 + 4);
        fixture.assert_head_is_max().await;
        assert_eq!(fixture.head().await as u64, version.journal_seq);

        // The receipt is valid for the Runtime: the batch range starts above
        // the preceding version and ends at the committed version, with the
        // child's position forming the allowed gap.
        let child_position = head_after_open as u64 + 1;
        assert!(child_position < first_seq, "the child's position lies in the gap before the batch");
        let _ = (child_position, model_call("unused"));
    })
    .await;
}
