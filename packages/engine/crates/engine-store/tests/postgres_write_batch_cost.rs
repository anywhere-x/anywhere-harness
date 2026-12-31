//! W12a. The server-side cost of the PostgreSQL journal batch statement, as
//! the number of independent sessions in one commit grows.
//!
//! A diagnostic probe, not a behaviour contract. It commits N sessions through
//! the real provider path, reads back what that path wrote, then replays the
//! same statement with equal parameters under `EXPLAIN (ANALYZE, BUFFERS)` in
//! a transaction that is always rolled back. A replay that is committed instead
//! is compared table by table with what the real path wrote, so a parameter
//! the probe derives wrongly fails the test rather than the numbers.
//!
//! The trigger and index ablations run only in this test's private database;
//! the schema is compared with its baseline before the fixture is dropped.
//! Aggregate figures are printed under the `W12A` prefix. Nothing here prints
//! a credential, a connection string or a message body.
// The statement is private to the provider. The probe keeps a verbatim copy;
// a later test compares it with the assembled statement used by the provider.
#![cfg(feature = "database-contract-tests")]

const WRITE_BATCH: &str = include_str!("support/write_batch_statement.sql");

use std::{env, num::NonZeroU32, sync::atomic::{AtomicUsize, Ordering}, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        CreationBackground, CreateSessionWithBackground, LeaseStore, LeaseToken, NewSession,
        PreparedUserMessage, ProductSource, RunCommit, RunCommitOutcome, RunCommitRow,
        RunCommitStore, RunIntakeStore, RunRowKind, RunVersion, ScheduledAdmissionStore,
        SessionAdmission,
    },
};
use serde_json::{Value, json};
use sqlx_core::{
    connection::Connection, executor::Executor, query::query, query_as::query_as,
    query_scalar::query_scalar, row::Row,
};
use sqlx_postgres::{PgConnectOptions, PgConnection, Postgres};

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "write-batch-cost",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "round-run";
const CALL: &str = "shared-call";
/// Replays per figure; each figure is the median. One warm-up is discarded.
const SAMPLES: usize = 9;
const MEMBER_COUNTS: [usize; 5] = [1, 4, 8, 12, 16];
const ABLATION_MEMBERS: usize = 16;
/// Journal indexes whose maintenance is measured by dropping and recreating
/// them with the definition `schema.sql` gives.
///
/// `journal_source_key` is not among them: the statement's `ON CONFLICT`
/// arbitrates replay on that partial unique index, so the statement cannot
/// run without it and its maintenance cost cannot be separated by dropping.
const INDEXES: [(&str, &str); 4] = [
    ("journal_session_sequence",
     "CREATE UNIQUE INDEX journal_session_sequence ON journal (product_id, session_id, seq)"),
    ("journal_run_boundaries",
     "CREATE INDEX journal_run_boundaries ON journal (product_id, session_id, agent_id, run_id, type)
        WHERE type IN ('run.started', 'run.ended')"),
    ("journal_run_model_step",
     "CREATE INDEX journal_run_model_step ON journal (product_id, session_id, agent_id, run_id, step)
        WHERE type = 'model.call'"),
    ("journal_tool_result",
     "CREATE UNIQUE INDEX journal_tool_result ON journal (product_id, session_id, agent_id, call_id)
        WHERE type = 'tool.ended'"),
];
const TRIGGER: &str = "journal_record_run_source_identity";
const JOURNAL_FORMAT_VERSION: i64 = 3;
/// The token the provider leaves in a context parameter for the statement to
/// replace by the batch clock.
const TOKEN: &str = "[\t]";

fn declaration() -> Value {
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
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: key.to_owned(), content: content.as_object().unwrap().clone() }
}

/// A step opened by one metered model sample that dispatches one tool: the
/// shape the engine's workflow load commits at idx4.
fn dispatch(_: &str) -> Vec<RunCommitRow> {
    vec![
        row(RunRowKind::StepStarted, "step", json!({})),
        row(RunRowKind::ModelCall, "model", json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "usage": {"prompt_tokens": 4200, "completion_tokens": 180},
            "message": {"role": "assistant", "content": "opening the fixture file",
                        "tool_calls": [{"id": CALL, "name": "Read", "arguments": {"file_path": "README.md"}}]},
        })),
        row(RunRowKind::ToolDispatched, "dispatch", json!({
            "call_id": CALL, "arguments": {"file_path": "README.md"}, "allow_basis": {},
        })),
    ]
}

/// The device's answer and the step end: the idx5 shape.
fn close(_: &str) -> Vec<RunCommitRow> {
    vec![
        row(RunRowKind::ToolEnded, "result", json!({
            "call_id": CALL, "outcome": "completed",
            "message": {"role": "tool", "tool_call_id": CALL, "content": "ok"},
        })),
        row(RunRowKind::StepEnded, "end", json!({"outcome": "completed"})),
    ]
}

struct Fixture {
    worker: PostgresProvider,
    inspect: PgConnection,
}

/// A checkpoint shape the probe measures.
#[derive(Clone, Copy)]
struct Shape {
    name: &'static str,
    rows: fn(&str) -> Vec<RunCommitRow>,
    /// Checkpoints a session commits through the real path before it is in
    /// the state the measured checkpoint starts from.
    before: &'static [fn(&str) -> Vec<RunCommitRow>],
}

const DISPATCH: Shape = Shape { name: "dispatch", rows: dispatch, before: &[] };
/// A tool result answers an open dispatch: the session dispatches first.
const CLOSE: Shape = Shape { name: "close", rows: close, before: &[dispatch] };
const SHAPES: [Shape; 2] = [DISPATCH, CLOSE];

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String =
        query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
            .fetch_one(&mut admin)
            .await
            .unwrap();
    // A private database: the ablations change this database's schema.
    let database = format!("write_batch_cost_{random}");
    admin.execute(format!("CREATE DATABASE {database}").as_str()).await.unwrap();
    let scoped = options.database(&database).options([("search_path", "public")]);
    let result = tokio::spawn(async move {
        let mut setup = PgConnection::connect_with(&scoped).await.unwrap();
        setup.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements").await.unwrap();
        pg_statement_counts::require_statement_capacity(&mut setup).await;
        let worker = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await
            .unwrap();
        worker.initialize_schema().await.unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', '2026-01-01T00:00:00Z')")
            .bind(PRODUCT.product_id).execute(&mut inspect).await.unwrap();
        test(Fixture { worker, inspect }).await;
    }).await;
    pg_statement_counts::drop_database(&mut admin, &database, true).await;
    result.unwrap();
}

// ---------------------------------------------------------------- fixture --

struct Session {
    id: String,
    token: LeaseToken,
    version: RunVersion,
}

/// Numbers the probe's sessions, so no two creation requests share a number.
static SESSIONS: AtomicUsize = AtomicUsize::new(0);

/// One session with a declared configuration and an open Run, as the
/// workflow load leaves it before its first checkpoint.
async fn opened_session(worker: &PostgresProvider, shape: Shape) -> Session {
    let request_id = format!("cost-{}", SESSIONS.fetch_add(1, Ordering::Relaxed));
    let SessionAdmission::Created(session) = worker.create_session_current(
        NewSession { product: PRODUCT, request_id: &request_id, main_agent_id: AGENT, metadata: None },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("fixture must create an agent") };
    let declared = declaration();
    worker.submit_pending_message(PreparedUserMessage {
        agent_id: "", config: declared.as_object().unwrap(), product: PRODUCT,
        session_id: &session, request_id: "start", body: "start", title: None, metadata: None,
    }).await.unwrap();
    let token = worker.acquire_lease(&session, AGENT, "worker").await.unwrap().unwrap().token;
    let run = worker.open_run(&session, AGENT, RUN, &token).await.unwrap().unwrap();
    let mut opened = Session { id: session, token, version: run.snapshot.version };
    for checkpoint in shape.before {
        real_commit(worker, &mut opened, &checkpoint(CALL)).await;
    }
    opened
}

fn request<'a>(session: &'a Session, rows: &'a [RunCommitRow]) -> RunCommit<'a> {
    RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session.id,
        agent_id: AGENT,
        run_id: RUN,
        lease: &session.token,
        expected: session.version,
        rows,
    }
}

async fn real_commit(worker: &PostgresProvider, session: &mut Session, rows: &[RunCommitRow]) {
    let RunCommitOutcome::Committed { version, .. } =
        worker.commit_run(request(session, rows)).await.unwrap()
    else {
        panic!("the real path must commit")
    };
    session.version = version;
}

// -------------------------------------------------------- the agent head --

/// The agent row as one JSON object. The probe reads it before and after the
/// real commit; the statement's `revised` CTE writes exactly the after values.
///
/// No `Debug`: a failed assertion must not print a configuration.
#[derive(Clone)]
struct AgentHead(Value);

/// `run_source_identity` columns the lease seal fills in after the journal
/// statement. The replayed statement inserts the row without them.
const SEALED_LATER: [&str; 4] = ["first_seq", "revision", "preceding_seq", "batch_digest"];

/// Columns that name a session or sample a clock. Two sessions in the same
/// state differ in them and they say nothing about that state, so no
/// comparison of two sessions reads them.
const NOT_COMPARED: [&str; 9] = [
    "session_id", "run_id", "started_at", "last_input_at", "config_occurred_at", "config_request_id",
    "creation_request_id", "occurred_at", "consumed_at",
];

impl AgentHead {
    async fn read(inspect: &mut PgConnection, session: &str) -> Self {
        let text: String = query_scalar(
            "SELECT row_to_json(a)::text FROM view_agent a
             WHERE product_id = $1 AND session_id = $2 AND agent_id = $3",
        )
        .bind(PRODUCT.product_id)
        .bind(session)
        .bind(AGENT)
        .fetch_one(inspect)
        .await
        .unwrap();
        Self(serde_json::from_str(&text).unwrap())
    }

    fn text(&self, name: &str) -> Option<String> {
        self.0[name].as_str().map(str::to_owned)
    }

    fn number(&self, name: &str) -> Option<i64> {
        self.0[name].as_i64()
    }

    /// Names of the columns in which two heads differ, session columns aside.
    fn differing_columns(&self, other: &AgentHead) -> Vec<String> {
        let (Some(left), Some(right)) = (self.0.as_object(), other.0.as_object()) else {
            return vec!["<not an object>".into()];
        };
        let mut names: Vec<String> = left
            .keys()
            .chain(right.keys())
            .filter(|name| !NOT_COMPARED.contains(&name.as_str()))
            .filter(|name| left.get(*name) != right.get(*name))
            .cloned()
            .collect();
        names.sort();
        names.dedup();
        names
    }
}

// ---------------------------------------------------------- the members ---

/// A journal row as the real path stored it.
#[derive(Clone)]
struct StoredRow {
    seq: i64,
    step: Option<i64>,
    kind: String,
    source_key: String,
    content: String,
    digest: String,
    call_id: Option<String>,
}

/// One member of the measured batch, derived from a session the real path
/// committed.
#[derive(Clone)]
struct Member {
    session: String,
    first_seq: i64,
    last_seq: i64,
    before: AgentHead,
    after: AgentHead,
    /// Journal rows of the checkpoint, in sequence order.
    rows: Vec<StoredRow>,
    /// Which of them the recovery snapshot keeps (`view_run_step`).
    retained: Vec<i64>,
    /// The context message of the checkpoint with the clock put back as the
    /// token, as the provider bound it.
    context: Option<String>,
}

async fn committed_member(
    inspect: &mut PgConnection,
    worker: &PostgresProvider,
    session: &mut Session,
    rows: &[RunCommitRow],
) -> Member {
    let before = AgentHead::read(inspect, &session.id).await;
    let first_seq = before.number("journal_head").unwrap() + 1;
    let rows_of_checkpoint = rows.len();
    real_commit(worker, session, rows).await;
    let after = AgentHead::read(inspect, &session.id).await;
    let last_seq = i64::try_from(session.version.journal_seq).unwrap();
    let stored = query_as::<Postgres, (i64, Option<i64>, String, String, String, String, Option<String>)>(
        "SELECT seq, step, type, source_key, content, content_digest, call_id FROM journal
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND seq BETWEEN $4 AND $5
         ORDER BY seq",
    )
    .bind(PRODUCT.product_id)
    .bind(&session.id)
    .bind(AGENT)
    .bind(first_seq)
    .bind(last_seq)
    .fetch_all(&mut *inspect)
    .await
    .unwrap();
    let rows: Vec<StoredRow> = stored
        .into_iter()
        .map(|(seq, step, kind, source_key, content, digest, call_id)| StoredRow {
            seq, step, kind, source_key, content, digest, call_id,
        })
        .collect();
    assert_eq!(rows.len(), rows_of_checkpoint, "every row of the checkpoint is in the journal");
    let retained: Vec<i64> = query_scalar(
        "SELECT seq FROM view_run_step WHERE product_id = $1 AND session_id = $2 AND agent_id = $3
           AND seq BETWEEN $4 AND $5 ORDER BY seq",
    )
    .bind(PRODUCT.product_id)
    .bind(&session.id)
    .bind(AGENT)
    .bind(first_seq)
    .bind(last_seq)
    .fetch_all(&mut *inspect)
    .await
    .unwrap();
    let context: Option<String> = query_scalar(
        "SELECT message FROM view_context
         WHERE product_id = $1 AND session_id = $2 AND agent_id = $3 AND seq BETWEEN $4 AND $5
         ORDER BY seq, idx LIMIT 1",
    )
    .bind(PRODUCT.product_id)
    .bind(&session.id)
    .bind(AGENT)
    .bind(first_seq)
    .bind(last_seq)
    .fetch_optional(&mut *inspect)
    .await
    .unwrap();
    Member {
        session: session.id.clone(),
        first_seq,
        last_seq,
        before,
        after,
        rows,
        retained,
        context: context.map(|message| restore_token(&message)),
    }
}

/// Put the token back where the statement wrote the batch clock. The provider
/// stamps the projected copy of a new message, every role it stamps.
fn restore_token(message: &str) -> String {
    let value: Value = serde_json::from_str(message).expect("a stored context message");
    anywhere_engine_store::providers::postgres::contract::context_clock_template(&value).unwrap()
}

// ------------------------------------------------------------- parameters --

/// The element type of one array parameter. The statement casts every
/// parameter to a fixed type; keeping the type with the value means a wrong
/// element cannot slip through a cast.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Text,
    Bigint,
    Double,
    Boolean,
}

enum Bound {
    Text(Option<String>),
    Bigint(i64),
    List(Kind, Vec<Value>),
}

#[derive(Default)]
struct Parameters {
    bound: Vec<Bound>,
}

impl Parameters {
    fn text(&mut self, value: impl Into<String>) {
        self.bound.push(Bound::Text(Some(value.into())));
    }
    fn list(&mut self, kind: Kind, values: impl IntoIterator<Item = Value>) {
        self.bound.push(Bound::List(kind, values.into_iter().collect()));
    }
    /// `$1`..`$60`, in statement order.
    fn bind<'q>(
        &self,
        statement: sqlx_core::query::Query<'q, Postgres, sqlx_postgres::PgArguments>,
    ) -> sqlx_core::query::Query<'q, Postgres, sqlx_postgres::PgArguments> {
        let mut statement = statement;
        for bound in &self.bound {
            statement = match bound {
                Bound::Text(value) => statement.bind(value.clone()),
                Bound::Bigint(value) => statement.bind(*value),
                Bound::List(Kind::Text, values) => {
                    statement.bind(values.iter().map(nullable_text).collect::<Vec<_>>())
                }
                Bound::List(Kind::Bigint, values) => {
                    statement.bind(values.iter().map(|v| v.as_i64()).collect::<Vec<_>>())
                }
                Bound::List(Kind::Double, values) => {
                    statement.bind(values.iter().map(|v| v.as_f64()).collect::<Vec<_>>())
                }
                Bound::List(Kind::Boolean, values) => {
                    statement.bind(values.iter().map(|v| v.as_bool()).collect::<Vec<_>>())
                }
            };
        }
        statement
    }
}

fn nullable_text(value: &Value) -> Option<String> {
    value.as_str().map(str::to_owned)
}

/// The NULL list a parameter takes when the checkpoint sets nothing of it.
fn nulls(members: usize) -> impl Iterator<Item = Value> {
    std::iter::repeat_n(Value::Null, members)
}

fn each<'a>(members: &'a [Member], pick: impl Fn(&'a Member) -> Value + 'a) -> impl Iterator<Item = Value> + 'a {
    members.iter().map(pick)
}

impl Member {
    /// A terminal outcome ends the Run; neither measured checkpoint has one.
    fn terminal_outcome(&self) -> Value {
        Value::Null
    }

    /// `recovery.retire_previous`: the step's recovery rows are replaced and
    /// there was a snapshot to replace.
    fn retire(&self) -> Value {
        let replaced = self.before.number("last_step_end_seq") != self.after.number("last_step_end_seq");
        let had_snapshot = self.before.number("open_model_seq").is_some()
            || self.before.number("last_step_end_seq").is_some();
        json!(replaced && had_snapshot)
    }

    /// The plan's context archive coordinate: present once the checkpoint
    /// carries a metered model sample, `0` without a compaction.
    fn archive_seq(&self) -> Value {
        let metered = self.rows.iter().any(|row| row.kind == "model.call");
        if metered { json!(self.after.number("context_archive_seq")) } else { Value::Null }
    }

    /// The value of a set-when-changed column: the after value when the real
    /// commit changed it, NULL when it left it alone.
    fn changed(&self, name: &str) -> Value {
        (self.before.0[name] != self.after.0[name])
            .then(|| self.after.0[name].clone())
            .unwrap_or(Value::Null)
    }

    fn flag(&self, name: &str) -> Value {
        json!(self.before.0[name] != self.after.0[name])
    }
}

/// Derive the statement's 60 parameters from what the real path committed.
///
/// The per-member head is the difference between the agent row before and
/// after the real commit: the statement's `revised` CTE writes exactly the
/// after values. The journal and context rows are what the real path stored.
fn derive(members: &[Member]) -> Parameters {
    let count = members.len();
    let mut p = Parameters::default();
    p.text(PRODUCT.product_id);
    p.bound.push(Bound::Bigint(JOURNAL_FORMAT_VERSION));
    p.list(Kind::Text, each(members, |m| json!(m.session)));
    p.list(Kind::Text, each(members, |_| json!(AGENT)));
    p.list(Kind::Text, each(members, |_| json!(RUN)));
    p.list(Kind::Bigint, each(members, |m| json!(m.first_seq)));
    p.list(Kind::Bigint, each(members, |m| json!(m.last_seq)));
    p.list(Kind::Bigint, each(members, |m| json!(m.after.number("rev"))));
    p.list(Kind::Bigint, each(members, |m| json!(m.after.number("step"))));
    p.list(Kind::Bigint, each(members, |m| json!(m.after.number("open_model_seq"))));
    p.list(Kind::Text, each(members, |m| json!(m.after.text("open_model_outcome"))));
    p.list(Kind::Text, each(members, |m| json!(m.after.text("open_tools"))));
    p.list(Kind::Bigint, each(members, |m| json!(m.after.number("last_step_end_seq"))));
    p.list(Kind::Boolean, each(members, |m| m.flag("rev")));
    p.list(Kind::Text, each(members, Member::terminal_outcome));
    p.list(Kind::Text, nulls(count));
    p.list(Kind::Boolean, each(members, |m| m.flag("last_model_transport")));
    p.list(Kind::Text, each(members, |m| m.changed("last_model_transport")));
    p.list(Kind::Bigint, each(members, |m| json!(m.after.number("context_used"))));
    p.list(Kind::Boolean, each(members, |m| m.flag("blocks")));
    p.list(Kind::Text, each(members, |m| m.changed("blocks")));
    p.list(Kind::Double, nulls(count));
    p.list(Kind::Boolean, nulls(count));
    p.list(Kind::Bigint, each(members, |m| m.changed("reactive_overflow_step")));
    p.list(Kind::Text, nulls(count));
    p.list(Kind::Text, nulls(count));
    p.list(Kind::Boolean, each(members, |m| m.flag("processes_rev")));
    p.list(Kind::Text, each(members, |m| m.changed("tool_sources")));
    p.list(Kind::Bigint, each(members, |m| json!(m.after.number("environment_notice_step"))));
    p.list(Kind::Boolean, each(members, Member::retire));
    p.list(Kind::Bigint, each(members, |m| json!(m.before.number("journal_head"))));
    p.list(Kind::Boolean, each(members, |_| json!(true)));
    p.list(Kind::Bigint, each(members, Member::archive_seq));
    // $34..$44: every member's journal rows, in member then sequence order.
    let rows: Vec<(i64, &StoredRow)> = members
        .iter()
        .enumerate()
        .flat_map(|(index, member)| member.rows.iter().map(move |row| (index as i64 + 1, row)))
        .collect();
    let row = |pick: fn(&StoredRow) -> Value| rows.iter().map(move |(_, row)| pick(row));
    p.list(Kind::Bigint, rows.iter().map(|(slot, _)| json!(slot)));
    p.list(Kind::Bigint, row(|r| json!(r.seq)));
    p.list(Kind::Bigint, row(|r| json!(r.step)));
    p.list(Kind::Text, row(|r| json!(r.kind)));
    p.list(Kind::Text, row(|r| json!(r.source_key)));
    p.list(Kind::Text, row(|r| json!(r.content)));
    p.list(Kind::Text, row(|r| json!(r.digest)));
    p.list(Kind::Text, row(|r| json!(r.call_id)));
    p.list(Kind::Boolean, rows.iter().map(|(index, r)| {
        json!(members[usize::try_from(index - 1).unwrap()].retained.contains(&r.seq))
    }));
    p.list(Kind::Text, nulls(rows.len()));
    p.list(Kind::Text, nulls(rows.len()));
    // $45..$49: every member's context messages. Each measured checkpoint
    // writes one, the model sample's reply.
    let contexts: Vec<(i64, &Member)> = members
        .iter()
        .enumerate()
        .filter(|(_, member)| member.context.is_some())
        .map(|(index, member)| (index as i64 + 1, member))
        .collect();
    let context_seq = |member: &Member| member.rows.iter().find(|r| r.kind == "model.call").map_or(0, |r| r.seq);
    p.list(Kind::Bigint, contexts.iter().map(|(slot, _)| json!(slot)));
    p.list(Kind::Bigint, contexts.iter().map(|(_, m)| json!(context_seq(m))));
    p.list(Kind::Bigint, contexts.iter().map(|_| json!(0)));
    p.list(Kind::Text, contexts.iter().map(|(_, m)| json!(format!("ctx:{}", context_seq(m)))));
    p.list(Kind::Text, contexts.iter().map(|(_, m)| json!(m.context.clone().unwrap())));
    // $50..$55: tool-state puts. Neither measured checkpoint puts one.
    for kind in [Kind::Text, Kind::Text, Kind::Text, Kind::Text, Kind::Text, Kind::Bigint] {
        p.list(kind, []);
    }
    p.list(Kind::Text, nulls(count));
    p.list(Kind::Boolean, each(members, |_| json!(false)));
    p.list(Kind::Text, nulls(count));
    p.list(Kind::Bigint, nulls(count));
    p.list(Kind::Text, each(members, |m| json!(m.after.text("model_metrics"))));
    assert_eq!(p.bound.len(), 60, "the statement has 60 parameters");
    p
}

// ---------------------------------------------------------------- explain --

/// One node of `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`.
#[derive(Clone, Debug, Default)]
struct Node {
    node_type: String,
    relation: Option<String>,
    /// The CTE a scan reads, when it reads one.
    cte: Option<String>,
    /// This node's own time per loop, in milliseconds: its total time less
    /// its startup time and the inclusive time of its children.
    own_ms: f64,
    total_ms: f64,
    loops: f64,
    hit: f64,
    read: f64,
    dirtied: f64,
    children: Vec<Node>,
}

impl Node {
    fn parse(value: &Value) -> Self {
        let number = |name: &str| value[name].as_f64().unwrap_or(0.0);
        let children: Vec<Node> = value["Plans"]
            .as_array()
            .map(|plans| plans.iter().map(Self::parse).collect())
            .unwrap_or_default();
        let total_ms = number("Actual Total Time");
        let startup_ms = number("Actual Startup Time");
        // A node's own time is what is left after whatever ran before its
        // first row and after its children, whichever is larger: a parent's
        // startup time already contains its children's time, so subtracting
        // both would count the children twice and can zero the parent.
        let child_ms: f64 = children.iter().map(|child| child.total_ms).sum::<f64>()
            / children.first().map_or(1.0, |child| child.loops).max(1.0);
        let own_ms = (total_ms - startup_ms.max(child_ms)).max(0.0);
        Self {
            node_type: value["Node Type"].as_str().unwrap_or_default().to_owned(),
            relation: value["Relation Name"].as_str().map(str::to_owned),
            cte: value["CTE Name"].as_str().map(str::to_owned),
            own_ms,
            total_ms,
            loops: number("Actual Loops"),
            hit: number("Shared Hit Blocks"),
            read: number("Shared Read Blocks"),
            dirtied: number("Shared Dirtied Blocks"),
            children,
        }
    }

    /// One line per node: type, relation, CTE and own time, indented by
    /// depth. Plan shape only; no parameter or row content.
    fn outline(&self, depth: usize, out: &mut String) {
        out.push_str(&" ".repeat(depth * 2));
        out.push_str(&format!(
            "{} rel={:?} cte={:?} own={:.3}ms total={:.3}ms loops={}\n",
            self.node_type, self.relation, self.cte, self.own_ms, self.total_ms, self.loops
        ));
        for child in &self.children {
            child.outline(depth + 1, out);
        }
    }
}

/// One statement's cost in the buckets the diagnosis names.
#[derive(Clone, Copy, Debug, Default)]
struct Breakdown {
    /// Server time of the statement without per-node instrumentation.
    total_ms: f64,
    /// The `journal` INSERT with its statement-level AFTER trigger;
    journal_insert_ms: f64,
    /// The two `view_agent` UPDATEs (`session_head`, `revised`).
    agent_update_ms: f64,
    /// `retire_steps` and `recovery` on `view_run_step`.
    run_step_ms: f64,
    /// `context_written`.
    context_ms: f64,
    /// The final SELECT over `heads` and its correlated counts.
    tail_ms: f64,
    /// The head and draft CTEs, the tool-state upsert and every sort.
    other_ms: f64,
    hit: f64,
    read: f64,
    dirtied: f64,
}

const PARTS: [(&str, fn(&Breakdown) -> f64); 6] = [
    ("journal_insert", |b| b.journal_insert_ms),
    ("agent_update", |b| b.agent_update_ms),
    ("run_step", |b| b.run_step_ms),
    ("context", |b| b.context_ms),
    ("tail", |b| b.tail_ms),
    ("other", |b| b.other_ms),
];

/// Fill the buckets from a plan tree by the relation each node writes.
///
/// PostgreSQL 16 does not report a statement-level `AFTER ... FOR EACH
/// STATEMENT` trigger as a plan node or as trigger time on the INSERT, so
/// the `journal` bucket holds the INSERT together with its trigger. The
/// trigger's own share is measured by disabling it (see `ablations`).
fn sum_ms(node: &Node) -> f64 {
    node.own_ms * node.loops + node.children.iter().map(sum_ms).sum::<f64>()
}

fn sum(node: &Node, pick: fn(&Node) -> f64) -> f64 {
    pick(node) + node.children.iter().map(|child| sum(child, pick)).sum::<f64>()
}

/// Fill the buckets from the plan tree's shape.
///
/// The statement is a `Sort` over one child per data-modifying CTE followed
/// by the final SELECT. The final SELECT is the sibling after the last
/// `ModifyTable`; a write's own time is its `ModifyTable` node; the scans,
/// joins and sorts that feed a write are "other".
fn from_plan(root: &Node, total_ms: f64) -> Breakdown {
    let last_write = root
        .children
        .iter()
        .rposition(|child| child.node_type == "ModifyTable")
        .unwrap_or(root.children.len());
    let (mut journal, mut agent, mut step, mut context, mut tail, mut other) =
        (0.0, 0.0, 0.0, 0.0, 0.0, 0.0);
    let (mut hit, mut read, mut dirtied) = (0.0, 0.0, 0.0);
    for (index, child) in root.children.iter().enumerate() {
        hit += sum(child, |n| n.hit);
        read += sum(child, |n| n.read);
        dirtied += sum(child, |n| n.dirtied);
        // The last write is still a write; the final SELECT is what follows it.
        if index > last_write {
            tail += sum_ms(child);
            continue;
        }
        let own = child.own_ms * child.loops;
        let fed = child.children.iter().map(sum_ms).sum::<f64>();
        match child.relation.as_deref() {
            Some("journal") => {
                journal += own;
                other += fed;
            }
            Some("view_agent") => {
                agent += own;
                other += fed;
            }
            Some("view_run_step") => {
                step += own;
                other += fed;
            }
            Some("view_context") => {
                context += own;
                other += fed;
            }
            _ => other += own + fed,
        }
    }
    other += root.own_ms;
    Breakdown {
        total_ms,
        journal_insert_ms: journal,
        agent_update_ms: agent,
        run_step_ms: step,
        context_ms: context,
        tail_ms: tail,
        other_ms: other,
        hit,
        read,
        dirtied,
        ..Default::default()
    }
}

async fn explain(
    inspect: &mut PgConnection,
    parameters: &Parameters,
    timing: bool,
) -> (Value, Node) {
    // The timing-off prefix is also the key pg_stat_statements is read by.
    let prefix = if timing {
        "EXPLAIN (ANALYZE, BUFFERS, TIMING, FORMAT JSON) "
    } else {
        TIMING_OFF_PREFIX
    };
    // EXPLAIN returns one column of SQL type json: the array of plans.
    let plans: Value = parameters
        .bind(query(&format!("{prefix}{WRITE_BATCH}")))
        .fetch_one(&mut *inspect)
        .await
        .unwrap_or_else(|error| panic!("the replay failed: {error}"))
        .try_get(0)
        .unwrap();
    let mut root = Node::parse(&plans[0]["Plan"]);
    // With timing off no node carries a time; the statement's execution time
    // is, and is free of the overhead per-node timing adds.
    root.total_ms = plans[0]["Execution Time"].as_f64().unwrap_or(root.total_ms);
    (plans, root)
}

const TIMING_OFF_PREFIX: &str = "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) ";

/// Run the statement on sessions in the state the real path left them and
/// roll back, so the same parameters can be replayed.
async fn replay(inspect: &mut PgConnection, parameters: &Parameters, timing: bool) -> (Value, Node) {
    inspect
        .execute("BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE")
        .await
        .unwrap();
    let result = explain(inspect, parameters, timing).await;
    inspect.execute("ROLLBACK").await.unwrap();
    result
}

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(|a, b| a.total_cmp(b));
    values[values.len() / 2]
}

/// Median of `SAMPLES` replays after one discarded warm-up. The total comes
/// from runs without per-node instrumentation, which would add overhead.
async fn measure(inspect: &mut PgConnection, parameters: &Parameters) -> Breakdown {
    let _ = replay(inspect, parameters, true).await;
    let mut totals = Vec::new();
    let mut parts = Vec::new();
    for _ in 0..SAMPLES {
        let (_, root) = replay(inspect, parameters, false).await;
        totals.push(root.total_ms);
        let (_, root) = replay(inspect, parameters, true).await;
        parts.push(from_plan(&root, root.total_ms));
    }
    let column = |pick: fn(&Breakdown) -> f64| {
        let mut values: Vec<f64> = parts.iter().map(pick).collect();
        median(&mut values)
    };
    Breakdown {
        total_ms: median(&mut totals),
        journal_insert_ms: column(PARTS[0].1),
        agent_update_ms: column(PARTS[1].1),
        run_step_ms: column(PARTS[2].1),
        context_ms: column(PARTS[3].1),
        tail_ms: column(PARTS[4].1),
        other_ms: column(PARTS[5].1),
        hit: column(|b| b.hit),
        read: column(|b| b.read),
        dirtied: column(|b| b.dirtied),
        ..Default::default()
    }
}

// ------------------------------------------------------- statement stats --

/// `pg_stat_statements` figures of one replay, as the mean over its calls.
#[derive(Clone, Copy, Debug, Default)]
struct StatementStats {
    calls: f64,
    per_call_ms: f64,
    hit: f64,
    read: f64,
    dirtied: f64,
    wal_bytes: f64,
    wal_records: f64,
    wal_fpi: f64,
}

async fn reset_statements(inspect: &mut PgConnection) {
    // This database only; other contract tests share the server.
    query(
        "SELECT public.pg_stat_statements_reset(
            0, (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()), 0)",
    )
    .execute(&mut *inspect)
    .await
    .unwrap();
}

/// `prefix` selects the statement: the instrumented replay or the plain one.
async fn statement_stats(inspect: &mut PgConnection, prefix: &str) -> StatementStats {
    let row = query(
        "SELECT coalesce(sum(calls), 0)::float8,
                coalesce(sum(total_exec_time) / nullif(sum(calls), 0), 0)::float8,
                coalesce(sum(shared_blks_hit), 0)::float8 / nullif(sum(calls), 0),
                coalesce(sum(shared_blks_read), 0)::float8 / nullif(sum(calls), 0),
                coalesce(sum(shared_blks_dirtied), 0)::float8 / nullif(sum(calls), 0),
                coalesce(sum(wal_bytes), 0)::float8 / nullif(sum(calls), 0),
                coalesce(sum(wal_records), 0)::float8 / nullif(sum(calls), 0),
                coalesce(sum(wal_fpi), 0)::float8 / nullif(sum(calls), 0)
         FROM public.pg_stat_statements
         WHERE dbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
           AND query LIKE $1 || '%'",
    )
    .bind(prefix)
    .fetch_one(inspect)
    .await
    .unwrap();
    let column = |index: usize| row.try_get::<f64, _>(index).unwrap_or(0.0);
    StatementStats {
        calls: column(0),
        per_call_ms: column(1),
        hit: column(2),
        read: column(3),
        dirtied: column(4),
        wal_bytes: column(5),
        wal_records: column(6),
        wal_fpi: column(7),
    }
}

/// Mean per call over `SAMPLES` replays, after resetting this database's
/// statement figures.
async fn statement_mean(inspect: &mut PgConnection, parameters: &Parameters) -> StatementStats {
    reset_statements(inspect).await;
    for _ in 0..SAMPLES {
        let _ = replay(inspect, parameters, false).await;
    }
    let stats = statement_stats(inspect, TIMING_OFF_PREFIX).await;
    assert_eq!(stats.calls, SAMPLES as f64, "every replay is one recorded statement");
    stats
}

/// The statement as the provider sends it: the text pg_stat_statements
/// records it under.
const PLAIN_PREFIX: &str = "WITH clock AS MATERIALIZED (";

// -------------------------------------------------------------- sessions --

/// A measured batch: `count` sessions that each committed `shape` through
/// the real path (the templates), and as many fresh sessions left in the state
/// the templates started from (the targets the replay runs on).
struct Batch {
    parameters: Parameters,
    targets: Vec<Session>,
    templates: Vec<Member>,
}

async fn batch(
    inspect: &mut PgConnection,
    worker: &PostgresProvider,
    count: usize,
    shape: Shape,
) -> Batch {
    let mut templates = Vec::new();
    for _ in 0..count {
        let mut session = opened_session(worker, shape).await;
        let member = committed_member(inspect, worker, &mut session, &(shape.rows)(CALL)).await;
        templates.push(member);
    }
    let mut targets = Vec::new();
    let mut members = Vec::new();
    for template in &templates {
        let target = opened_session(worker, shape).await;
        let before = AgentHead::read(inspect, &target.id).await;
        // Names only: a head carries the agent's configuration.
        assert!(
            before.differing_columns(&template.before).is_empty(),
            "a target must start from the head its template started from; differing columns: {:?}",
            before.differing_columns(&template.before)
        );
        let id = target.id.clone();
        targets.push(target);
        members.push(Member { session: id, ..template.clone() });
    }
    Batch { parameters: derive(&members), targets, templates }
}

// ---------------------------------------------------------- equivalence ---


/// Compare two sessions' durable state row by row, without identities and
/// clocks. Returns the number of rows that differ.
/// Compare two sessions' durable state column by column, without the
/// session's own identity and clocks. Prints `table.column -> rows` for every
/// column that differs, never a value. Returns the number of such columns.
async fn differences(inspect: &mut PgConnection, left: &str, right: &str) -> usize {
    let mut total = 0;
    for table in [
        "journal", "view_run_step", "view_context", "view_tool_state", "run_source_identity",
        "hook_boundary_position", "tool_result_identity", "view_agent",
    ] {
        let columns: Vec<String> = query_scalar(
            "SELECT attname FROM pg_attribute
             WHERE attrelid = $1::regclass AND attnum > 0 AND attisdropped = false ORDER BY attnum",
        )
        .bind(table)
        .fetch_all(&mut *inspect)
        .await
        .unwrap();
        // `session_id` names the session; `product_id` is the same on both.
        // The identity's seal columns are written by the lease statement that
        // follows the journal statement, not by the journal statement itself.
        let compared: Vec<&str> = columns
            .iter()
            .map(String::as_str)
            .filter(|column| {
                !NOT_COMPARED.contains(column)
                    && *column != "product_id"
                    && !(table == "run_source_identity" && SEALED_LATER.contains(column))
            })
            .collect();
        // The column a row is known by. A source key is a row's identity
        // across sessions; a sequence or a call id only when there is none.
        let key = ["source_key", "call_id", "seq", "entry_key", "agent_id"]
            .into_iter()
            .find(|candidate| compared.contains(&candidate))
            .unwrap_or("agent_id");
        for column in &compared {
            if *column == key || (table == "view_context" && *column == "message") {
                continue;
            }
            let sql = format!(
                "SELECT count(*)::bigint FROM {table} l JOIN {table} r
                   ON r.product_id = l.product_id AND r.{key} = l.{key}
                 WHERE l.product_id = $1 AND l.session_id = $2 AND r.session_id = $3
                   AND l.{column}::text IS DISTINCT FROM r.{column}::text"
            );
            let differing: i64 = query_scalar(sql.as_str())
                .bind(PRODUCT.product_id)
                .bind(left)
                .bind(right)
                .fetch_one(&mut *inspect)
                .await
                .unwrap();
            if differing != 0 {
                println!("W12A equivalence {table}.{column}: {differing} rows differ");
                total += 1;
            }
        }
        // A context message carries the clock the statement sampled. Compare
        // the two sessions' messages with every clock removed, and say whether
        // the one the replay wrote still carries the token it should have
        // replaced. Counts only.
        if table == "view_context" {
            let (left_messages, right_messages): (Vec<String>, Vec<String>) = query_as(
                "SELECT (SELECT array_agg(message::text ORDER BY seq, idx) FROM view_context
                         WHERE product_id = $1 AND session_id = $2),
                        (SELECT array_agg(message::text ORDER BY seq, idx) FROM view_context
                         WHERE product_id = $1 AND session_id = $3)",
            )
            .bind(PRODUCT.product_id)
            .bind(left)
            .bind(right)
            .fetch_one(&mut *inspect)
            .await
            .map(|(l, r): (Vec<Option<String>>, Vec<Option<String>>)| {
                (l.into_iter().flatten().collect(), r.into_iter().flatten().collect())
            })
            .unwrap();
            let strip = |text: &str| -> String {
                fn without(value: &mut Value, key: &str) {
                    match value {
                        Value::Object(map) => {
                            map.remove(key);
                            map.values_mut().for_each(|v| without(v, key));
                        }
                        Value::Array(items) => items.iter_mut().for_each(|v| without(v, key)),
                        _ => {}
                    }
                }
                let mut value: Value = serde_json::from_str(text).unwrap_or(Value::Null);
                without(&mut value, "timestamp");
                value.to_string()
            };
            // The same messages, whatever order the aggregate returned them in.
            let mut left_stripped: Vec<String> = left_messages.iter().map(|m| strip(m)).collect();
            let mut right_stripped: Vec<String> = right_messages.iter().map(|m| strip(m)).collect();
            left_stripped.sort();
            right_stripped.sort();
            let same_without_clock = left_stripped == right_stripped;
            let tokens = right_messages.iter().map(|m| m.matches(TOKEN).count()).sum::<usize>();
            println!(
                "W12A equivalence view_context.message without_clock_equal {same_without_clock} token_left_in_replay {tokens}"
            );
            if !same_without_clock {
                total += 1;
            }
        }
        // A row present on one side only.
        let present: i64 = query_scalar(
            &format!(
                "SELECT (SELECT count(*) FROM {table} WHERE product_id = $1 AND session_id = $2)
                     - (SELECT count(*) FROM {table} WHERE product_id = $1 AND session_id = $3)"
            ),
        )
        .bind(PRODUCT.product_id)
        .bind(left)
        .bind(right)
        .fetch_one(&mut *inspect)
        .await
        .unwrap();
        if present != 0 {
            println!("W12A equivalence {table}: row count differs by {present}");
            total += 1;
        }
    }
    total
}

/// Run the statement on one target and commit. The target then holds what the
/// probe's parameters wrote, to compare with what the real path wrote.
async fn commit_replay(inspect: &mut PgConnection, parameters: &Parameters) {
    inspect
        .execute("BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE")
        .await
        .unwrap();
    let rows = parameters
        .bind(query(WRITE_BATCH))
        .fetch_all(&mut *inspect)
        .await
        .unwrap_or_else(|error| panic!("the committed replay failed: {error}"));
    inspect.execute("COMMIT").await.unwrap();
    println!("W12A equivalence replay returned {} row(s)", rows.len());
}

/// Prove the derived parameters equal the provider's: replay on a fresh
/// target, commit, and find no durable difference from what the real path
/// wrote on the template. One member is enough; every member of a batch is
/// derived by the same code.
async fn assert_equivalent(
    inspect: &mut PgConnection,
    worker: &PostgresProvider,
    shape: Shape,
) {
    let one = batch(inspect, worker, 1, shape).await;
    commit_replay(inspect, &one.parameters).await;
    let template = &one.templates[0].session;
    let target = &one.targets[0].id;
    let differing = differences(inspect, template, target).await;
    assert_eq!(differing, 0, "the replay must write what the real path wrote");
}


// --------------------------------------------------------------- schema ---
//
// Every ablation changes this test's private database and must leave the
// baseline behind. The baseline is the trigger's state and the definition of
// every index on the four tables the statement writes.

async fn schema_baseline(inspect: &mut PgConnection) -> Vec<(String, String)> {
    query_as(
        "SELECT 'index:' || indexname, indexdef FROM pg_indexes
         WHERE schemaname = current_schema()
           AND tablename IN ('journal', 'view_agent', 'view_run_step', 'view_context')
         UNION ALL
         SELECT 'trigger:' || tgname, tgenabled::text FROM pg_trigger
         WHERE tgrelid = 'journal'::regclass AND NOT tgisinternal
         ORDER BY 1",
    )
    .fetch_all(inspect)
    .await
    .unwrap()
}

async fn assert_baseline(inspect: &mut PgConnection, baseline: &[(String, String)]) {
    let now = schema_baseline(inspect).await;
    assert_eq!(now, baseline, "an ablation must leave the schema as it found it");
    let version: i32 = query_scalar("SELECT version FROM engine_schema WHERE singleton = 1")
        .fetch_one(inspect)
        .await
        .unwrap();
    assert_eq!(version, 5, "the probe never migrates");
}

async fn set_trigger(inspect: &mut PgConnection, enabled: bool) {
    let sql = if enabled { "ENABLE" } else { "DISABLE" };
    inspect
        .execute(format!("ALTER TABLE journal {sql} TRIGGER {TRIGGER}").as_str())
        .await
        .unwrap();
}

async fn drop_index(inspect: &mut PgConnection, name: &str) {
    inspect.execute(format!("DROP INDEX {name}").as_str()).await.unwrap();
}

async fn restore_index(inspect: &mut PgConnection, definition: &str) {
    inspect.execute(definition).await.unwrap();
}

// ------------------------------------------------------- table and index ---
//
// Figures that do not depend on the statement's shape: how often the agent
// row's updates could stay in place, and which journal indexes a reader used.

/// HOT updates: an update that fits on the page and touches no indexed
/// column. The denominator is every update of the table since the reset.
async fn hot_share(inspect: &mut PgConnection, table: &str) -> (f64, f64) {
    query_as(
        "SELECT n_tup_upd::float8, n_tup_hot_upd::float8 FROM pg_stat_user_tables
         WHERE schemaname = current_schema() AND relname = $1",
    )
    .bind(table)
    .fetch_one(inspect)
    .await
    .unwrap()
}

/// Index scans since the previous call, as `name -> scans`.
async fn index_scans(inspect: &mut PgConnection, table: &str) -> Vec<(String, f64)> {
    query_as(
        "SELECT indexrelname::text, idx_scan::float8 FROM pg_stat_user_indexes
         WHERE schemaname = current_schema() AND relname = $1
         ORDER BY indexrelname",
    )
    .bind(table)
    .fetch_all(inspect)
    .await
    .unwrap()
}

fn difference(after: &[(String, f64)], before: &[(String, f64)]) -> Vec<(String, f64)> {
    after
        .iter()
        .map(|(name, scans)| {
            let was = before.iter().find(|(n, _)| n == name).map_or(0.0, |(_, v)| *v);
            (name.clone(), scans - was)
        })
        .collect()
}

// ------------------------------------------------------------- ablations ---
//
// Each ablation removes one thing from the statement's work at a fixed member
// count, measures, and restores. The difference from the intact statement is
// that thing's share. Every measurement runs on the same derived parameters.

/// The median total and the statement figures of one configuration.
async fn configuration(inspect: &mut PgConnection, parameters: &Parameters) -> (f64, StatementStats) {
    let measured = measure(inspect, parameters).await;
    let stats = statement_mean(inspect, parameters).await;
    (measured.total_ms, stats)
}

async fn ablations(
    inspect: &mut PgConnection,
    worker: &PostgresProvider,
    shape: Shape,
    baseline: &[(String, String)],
) {
    let intact = batch(inspect, worker, ABLATION_MEMBERS, shape).await;
    let (intact_ms, intact_stats) = configuration(inspect, &intact.parameters).await;
    println!(
        "W12A ablation members {ABLATION_MEMBERS} intact_ms {intact_ms:.3} wal_bytes {:.0}",
        intact_stats.wal_bytes
    );

    // The trigger.
    set_trigger(inspect, false).await;
    let (without_trigger, stats) = configuration(inspect, &intact.parameters).await;
    set_trigger(inspect, true).await;
    assert_baseline(inspect, baseline).await;
    println!(
        "W12A ablation without_trigger_ms {without_trigger:.3} trigger_ms {:.3} wal_without {:.0} wal_trigger {:.0}",
        intact_ms - without_trigger,
        stats.wal_bytes,
        intact_stats.wal_bytes - stats.wal_bytes
    );

    // One index at a time.
    for (name, definition) in INDEXES {
        drop_index(inspect, name).await;
        let (without, stats) = configuration(inspect, &intact.parameters).await;
        restore_index(inspect, definition).await;
        assert_baseline(inspect, baseline).await;
        println!(
            "W12A ablation without_index {name} ms {without:.3} index_ms {:.3} wal_index {:.0}",
            intact_ms - without,
            intact_stats.wal_bytes - stats.wal_bytes
        );
    }
}

// ------------------------------------------------------------- regression --

fn slope(points: &[(f64, f64)]) -> f64 {
    let n = points.len() as f64;
    let mean_x = points.iter().map(|(x, _)| x).sum::<f64>() / n;
    let mean_y = points.iter().map(|(_, y)| y).sum::<f64>() / n;
    let variance: f64 = points.iter().map(|(x, _)| (x - mean_x).powi(2)).sum();
    points.iter().map(|(x, y)| (x - mean_x) * (y - mean_y)).sum::<f64>() / variance
}

fn series(label: &str, xs: &[f64], values: &[f64], unit: &str) {
    assert_eq!(xs.len(), values.len());
    let values_text = values.iter().map(|v| format!("{v:.3}")).collect::<Vec<_>>().join(" ");
    let points: Vec<_> = xs.iter().zip(values).map(|(x, y)| (*x, *y)).collect();
    println!("W12A {label} {values_text} slope {:.4} {unit}/member", slope(&points));
}

/// Measure one checkpoint shape at every member count and print the table.
async fn table(inspect: &mut PgConnection, worker: &PostgresProvider, shape: Shape) {
    let xs: Vec<f64> = MEMBER_COUNTS.iter().map(|n| *n as f64).collect();
    let mut rows = Vec::new();
    for count in MEMBER_COUNTS {
        let one = batch(inspect, worker, count, shape).await;
        let measured = measure(inspect, &one.parameters).await;
        let stats = statement_mean(inspect, &one.parameters).await;
        rows.push((measured, stats));
    }
    type Row = (Breakdown, StatementStats);
    let column = |select: &dyn Fn(&Row) -> f64| rows.iter().map(select).collect::<Vec<_>>();
    println!("W12A members {}", xs.iter().map(|x| format!("{x:.0}")).collect::<Vec<_>>().join(" "));
    series("total_ms", &xs, &column(&|r: &Row| r.0.total_ms), "ms");
    for (name, select) in PARTS {
        series(&format!("{name}_ms"), &xs, &column(&|r: &Row| select(&r.0)), "ms");
    }
    series(
        "instrumented_total_ms",
        &xs,
        &column(&|r: &Row| PARTS.iter().map(|(_, select)| select(&r.0)).sum()),
        "ms",
    );
    series("pgss_exec_ms", &xs, &column(&|r: &Row| r.1.per_call_ms), "ms");
    series("shared_blks_hit", &xs, &column(&|r: &Row| r.1.hit), "blocks");
    series("shared_blks_read", &xs, &column(&|r: &Row| r.1.read), "blocks");
    series("shared_blks_dirtied", &xs, &column(&|r: &Row| r.1.dirtied), "blocks");
    series("wal_bytes", &xs, &column(&|r: &Row| r.1.wal_bytes), "bytes");
    series("wal_records", &xs, &column(&|r: &Row| r.1.wal_records), "records");
    series("wal_fpi", &xs, &column(&|r: &Row| r.1.wal_fpi), "pages");
}

/// Print the plan of one replay, once per shape, so the buckets can be
/// checked against the tree PostgreSQL actually built.
async fn plan_shape(inspect: &mut PgConnection, worker: &PostgresProvider, shape: Shape) {
    let one = batch(inspect, worker, 2, shape).await;
    let (_, root) = replay(inspect, &one.parameters, true).await;
    let mut outline = String::new();
    root.outline(0, &mut outline);
    print!("W12A plan\n{outline}");
}

// ----------------------------------------------------------------- tests --

/// Step 1: the statement's cost by member count for the two checkpoint shapes
/// the workflow load commits, with the plan the parts come from.
#[tokio::test]
async fn write_batch_server_cost_by_member_count() {
    isolated(|mut fixture| async move {
        let baseline = schema_baseline(&mut fixture.inspect).await;
        for shape in SHAPES {
            assert_equivalent(&mut fixture.inspect, &fixture.worker, shape).await;
            plan_shape(&mut fixture.inspect, &fixture.worker, shape).await;
            table(&mut fixture.inspect, &fixture.worker, shape).await;
        }
        assert_baseline(&mut fixture.inspect, &baseline).await;
    })
    .await;
}

/// Step 2: the trigger's and each journal index's share, at 16 members.
#[tokio::test]
async fn write_batch_trigger_and_index_shares() {
    isolated(|mut fixture| async move {
        let baseline = schema_baseline(&mut fixture.inspect).await;
        for shape in SHAPES {
            assert_equivalent(&mut fixture.inspect, &fixture.worker, shape).await;
            ablations(&mut fixture.inspect, &fixture.worker, shape, &baseline).await;
        }
        assert_baseline(&mut fixture.inspect, &baseline).await;
    })
    .await;
}

// ------------------------------------------------- updates and index use --

/// Settle every future before any of them can finish, so one commit group
/// collects them all. The same technique as the commit round-trip contracts.
async fn settle_all<F: std::future::Future>(futures: Vec<F>) -> Vec<F::Output> {
    use std::{future::poll_fn, task::Poll};
    let mut slots: Vec<Option<std::pin::Pin<Box<F>>>> =
        futures.into_iter().map(|f| Some(Box::pin(f))).collect();
    let count = slots.len();
    let mut done: Vec<Option<F::Output>> = (0..count).map(|_| None).collect();
    poll_fn(move |cx| {
        for (slot, out) in slots.iter_mut().zip(&mut done) {
            if let Some(f) = slot.as_mut()
                && let Poll::Ready(v) = f.as_mut().poll(cx)
            {
                *out = Some(v);
                *slot = None;
            }
        }
        if done.iter().all(Option::is_some) {
            Poll::Ready(std::mem::take(&mut done).into_iter().map(Option::unwrap).collect())
        } else {
            Poll::Pending
        }
    })
    .await
}

/// `count` fresh sessions of one shape, before the measured checkpoint.
async fn fresh(worker: &PostgresProvider, shape: Shape, count: usize) -> Vec<Session> {
    let mut sessions = Vec::new();
    for _ in 0..count {
        sessions.push(opened_session(worker, shape).await);
    }
    sessions
}

/// Commit one checkpoint on every session together, through the real path,
/// so the provider groups them. Returns how many statements the group took.
async fn commit_together(worker: &PostgresProvider, sessions: &mut [Session], shape: Shape) {
    let rows = (shape.rows)(CALL);
    let futures: Vec<_> = sessions
        .iter()
        .map(|session| worker.commit_run(request(session, &rows)))
        .collect();
    let outcomes = settle_all(futures).await;
    assert_eq!(outcomes.len(), sessions.len());
    for (session, outcome) in sessions.iter_mut().zip(outcomes) {
        let RunCommitOutcome::Committed { version, .. } = outcome.unwrap() else {
            panic!("the real path must commit")
        };
        session.version = version;
    }
}

/// Whether the table statistics this probe wants exist in a freshly created
/// database. The cluster fixture's private database did not report them:
/// `track_counts` is on, rows are written and committed, and `n_tup_ins` of a
/// table filled with hundreds of rows stays at zero.
async fn table_statistics_live(inspect: &mut PgConnection) -> bool {
    query("CREATE TABLE IF NOT EXISTS probe_stat_ping (n bigint)").execute(&mut *inspect).await.unwrap();
    let mut live = false;
    for _ in 0..150 {
        query("INSERT INTO probe_stat_ping SELECT $1::bigint WHERE NOT EXISTS (SELECT 1 FROM probe_stat_ping)")
            .bind(1_i64).execute(&mut *inspect).await.unwrap();
        query("SELECT pg_stat_clear_snapshot()").execute(&mut *inspect).await.unwrap();
        let ping: f64 = query_scalar(
            "SELECT n_tup_ins::float8 FROM pg_stat_user_tables WHERE relname = 'probe_stat_ping'",
        )
        .fetch_one(&mut *inspect)
        .await
        .unwrap();
        if ping > 0.0 {
            live = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    query("DROP TABLE probe_stat_ping").execute(&mut *inspect).await.unwrap();
    live
}

/// HOT updates of `view_agent` over one real commit group, and which journal
/// indexes the write path and the run-snapshot read used. Counts only.
///
/// The figures come from the cumulative statistics system. Where that system
/// does not report in the fixture's database the test proves the writes
/// happened, says the figures are unavailable, and asserts nothing about them.
async fn update_and_index_use(inspect: &mut PgConnection, worker: &PostgresProvider, shape: Shape) {
    let mut sessions = fresh(worker, shape, ABLATION_MEMBERS).await;
    for session in &sessions {
        worker.read_run_snapshot(&session.id, AGENT, RUN, &session.token).await.unwrap();
    }
    // Every figure is a difference against a reading taken before the group;
    // a reset would clear the shared table while each backend keeps the
    // counters it has not sent yet.
    let journal_before = index_scans(inspect, "journal").await;
    let agent_before = index_scans(inspect, "view_agent").await;
    let (updates_before, hot_before) = hot_share(inspect, "view_agent").await;

    commit_together(worker, &mut sessions, shape).await;
    for session in &sessions {
        worker.read_run_snapshot(&session.id, AGENT, RUN, &session.token).await.unwrap();
    }
    // The fact the statistics are supposed to describe: every member revised.
    let advanced: i64 = query_scalar(
        "SELECT count(*) FROM view_agent WHERE product_id = $1 AND agent_id = $2
           AND session_id = ANY($3) AND rev >= 4",
    )
    .bind(PRODUCT.product_id)
    .bind(AGENT)
    .bind(sessions.iter().map(|s| s.id.clone()).collect::<Vec<_>>())
    .fetch_one(&mut *inspect)
    .await
    .unwrap();
    assert_eq!(usize::try_from(advanced).unwrap(), ABLATION_MEMBERS, "the real path must revise every member");

    // A backend sends its counters when it next goes idle, at most once per
    // flush interval. The provider's connection is idle in its pool now; a
    // read through it makes that backend finish another transaction and
    // report. Wait for the shared view to show the group's updates by
    // polling that counter.
    let (mut updates, mut hot) = (0.0, 0.0);
    for attempt in 0..150 {
        if attempt % 10 == 0 {
            let _ = worker.read_run_snapshot(&sessions[0].id, AGENT, RUN, &sessions[0].token).await;
        }
        query("SELECT pg_stat_clear_snapshot()").execute(&mut *inspect).await.unwrap();
        let row = hot_share(inspect, "view_agent").await;
        updates = row.0 - updates_before;
        hot = row.1 - hot_before;
        if updates >= ABLATION_MEMBERS as f64 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let journal = difference(&index_scans(inspect, "journal").await, &journal_before);
    let agent = difference(&index_scans(inspect, "view_agent").await, &agent_before);
    let named = |list: &[(String, f64)], used: bool| -> String {
        list.iter()
            .filter(|(_, scans)| (*scans > 0.0) == used)
            .map(|(name, scans)| if used { format!("{name}={scans:.0}") } else { name.clone() })
            .collect::<Vec<_>>()
            .join(",")
    };
    if !table_statistics_live(inspect).await {
        println!(
            "W12A statistics_unavailable shape {} reason table-statistics-do-not-report members_revised {advanced} figures UNRELIABLE view_agent_updates {updates:.0} view_agent_hot {hot:.0}",
            shape.name
        );
        return;
    }
    assert!(updates >= ABLATION_MEMBERS as f64, "the statistics must show the group's updates: {updates}");
    println!(
        "W12A updates shape {} members_revised {advanced} view_agent_updates {updates:.0} view_agent_hot {hot:.0} hot_share {:.3}",
        shape.name,
        hot / updates
    );
    println!("W12A index_use shape {} journal_used [{}] journal_unused [{}]", shape.name, named(&journal, true), named(&journal, false));
    println!("W12A index_use shape {} view_agent_used [{}] view_agent_unused [{}]", shape.name, named(&agent, true), named(&agent, false));
}


/// How many `view_agent` updates stayed in place, and which journal indexes
/// the write path and the run-snapshot read used, when the fixture's database
/// reports table statistics; otherwise records that it does not. The read
/// path measured is `read_run_snapshot` only.
#[tokio::test]
async fn write_batch_hot_updates_and_index_use() {
    isolated(|mut fixture| async move {
        let baseline = schema_baseline(&mut fixture.inspect).await;
        for shape in SHAPES {
            update_and_index_use(&mut fixture.inspect, &fixture.worker, shape).await;
        }
        assert_baseline(&mut fixture.inspect, &baseline).await;
    })
    .await;
}

// ------------------------------------------------ client against server --
//
// What the engine's `journal_batch` span measures is the client's wait on
// `fetch_all`. This splits that wait at one member count into the server's
// own execution time and everything else: encoding the message, the network
// round trips, and decoding the reply.

/// One round of the plain statement, rolled back: the client's wait on
/// `fetch_all` and, from pg_stat_statements, the server's execution time.
async fn client_against_server(
    inspect: &mut PgConnection,
    parameters: &Parameters,
    encode_only: &mut Vec<f64>,
) -> (f64, f64) {
    reset_statements(inspect).await;
    let mut waits = Vec::new();
    let mut encodes = Vec::new();
    for _ in 0..SAMPLES {
        inspect
            .execute("BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE")
            .await
            .unwrap();
        // Binding encodes every argument into the wire buffer at once.
        let encode_start = std::time::Instant::now();
        let statement = parameters.bind(query(WRITE_BATCH));
        encodes.push(encode_start.elapsed().as_secs_f64() * 1000.0);
        let wait_start = std::time::Instant::now();
        let rows = statement
            .fetch_all(&mut *inspect)
            .await
            .unwrap_or_else(|error| panic!("the plain replay failed: {error}"));
        waits.push(wait_start.elapsed().as_secs_f64() * 1000.0);
        inspect.execute("ROLLBACK").await.unwrap();
        assert_eq!(rows.len(), parameters.members(), "one row per member");
    }
    encode_only.extend(encodes);
    let stats = statement_stats(inspect, PLAIN_PREFIX).await;
    assert_eq!(stats.calls, SAMPLES as f64, "every plain replay is one recorded statement");
    (median(&mut waits), stats.per_call_ms)
}

impl Parameters {
    fn members(&self) -> usize {
        match &self.bound[2] {
            Bound::List(_, values) => values.len(),
            _ => unreachable!("the third parameter is the member list"),
        }
    }
}

/// The split at every member count. The provider's span covers `fetch_all`
/// alone (commit.rs, `measure(Phase::JournalBatch, …)`); the 60 `bind` calls
/// that collect and encode the arrays run before it.
async fn split(inspect: &mut PgConnection, worker: &PostgresProvider) {
    let xs: Vec<f64> = MEMBER_COUNTS.iter().map(|n| *n as f64).collect();
    let (mut waits, mut servers, mut encodes) = (Vec::new(), Vec::new(), Vec::new());
    for count in MEMBER_COUNTS {
        let one = batch(inspect, worker, count, DISPATCH).await;
        let _ = replay(inspect, &one.parameters, true).await;
        let mut encode = Vec::new();
        let (wait, server) = client_against_server(inspect, &one.parameters, &mut encode).await;
        waits.push(wait);
        servers.push(server);
        encodes.push(median(&mut encode));
    }
    series("client_fetch_all_ms", &xs, &waits, "ms");
    series("server_exec_ms", &xs, &servers, "ms");
    let beyond: Vec<f64> = waits.iter().zip(&servers).map(|(w, s)| w - s).collect();
    series("client_beyond_server_ms", &xs, &beyond, "ms");
    series("bind_encode_ms", &xs, &encodes, "ms");
    println!(
        "W12A note bind_encode_ms is sqlx encoding of already-collected arrays; the provider's collect runs in the same expressions and is not in this figure"
    );
}

/// The provider's source, so the replayed copy can be held to it.
/// The replayed statement is the provider's, byte for byte. If the provider
/// changes its statement and the copy does not follow, the probe would
/// measure a statement the engine no longer sends.
#[test]
fn the_replayed_statement_is_the_providers_statement() {
    let expected = anywhere_engine_store::providers::postgres::contract::journal_batch_statement();
    assert_eq!(
        WRITE_BATCH.trim_end(),
        expected,
        "support/write_batch_statement.sql drifted from the provider's WRITE_BATCH"
    );
    // Every parameter the probe binds is one the statement names, and no other.
    for parameter in 1..=60 {
        assert!(WRITE_BATCH.contains(&format!("${parameter}")), "missing ${parameter}");
    }
    assert!(!WRITE_BATCH.contains("$61"), "the probe binds 60 parameters");
    // Negative control: one changed byte is a drift this check reports.
    assert_ne!(
        WRITE_BATCH.trim_end(),
        format!("{expected} "),
        "the comparison must tell the statement from a copy with one more byte"
    );
}

/// The most important check: what the engine's `journal_batch` span holds.
#[tokio::test]
async fn write_batch_client_wait_against_server_time() {
    isolated(|mut fixture| async move {
        let baseline = schema_baseline(&mut fixture.inspect).await;
        split(&mut fixture.inspect, &fixture.worker).await;
        assert_baseline(&mut fixture.inspect, &baseline).await;
    })
    .await;
}
