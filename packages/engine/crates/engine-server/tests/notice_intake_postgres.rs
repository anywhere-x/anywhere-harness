//! W55: an ordinary empty step boundary of a main Agent reads the Store once.
//!
//! A real Run on a real PostgreSQL: `before_model` needs the proof that the
//! boundary is empty and the accepted product source the environment producer
//! needs before it may publish Device facts. Before this change those were two
//! statements; the merged read answers both in one statement snapshot and hands
//! the source only to the synchronous environment producer.
//!
//! Each boundary's statements are taken from `pg_stat_statements` of the test's
//! private database. The tool port counts how often the Runtime asked it for
//! Device facts synchronously (merged path) and how often it fell back.

#![cfg(feature = "database-contract-tests")]

#[path = "../../engine-store/tests/support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::num::NonZeroU32;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anywhere_engine_core::{AssistantMessage, Message, PortError, PortFuture, ToolCall, ToolMessage, ToolStatus};
use anywhere_engine_runtime::execution::{
    AdvanceOutcome, AdvanceTarget, ModelExchange, RunModel, RunTools, Terminal, ToolAuthorization, ToolCompletion,
    WorkspaceDeviceInfo, advance,
};
use anywhere_engine_runtime::run_state::{EffectiveConfig, RunIdentity};
use anywhere_engine_store::providers::postgres::PostgresProvider;
use anywhere_engine_store::store::{
    ConfigProvenance, CreateSessionWithBackground, CreationBackground, NewSession, PreparedUserMessage, ProductSource,
    ScheduledAdmissionStore, SessionAdmission,
};
use serde_json::{Map, Value, json};
use sqlx_core::{connection::Connection, executor::Executor, query::query, query_as::query_as};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "notice-intake-run",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const LIMIT: Duration = Duration::from_secs(60);

/// One workspace Device, so the environment producer really needs Device facts
/// (and therefore the product source) before it may publish anything.
fn declaration() -> Value {
    json!({
        "model": {"name": "fixture"},
        "tools": ["FixtureEffect"],
        "permission": {"preset": "readonly"},
        "workspaces": {"active": "w", "list": [{"id": "w", "path": ".", "device": "d"}]},
        "devices": {"list": [{"id": "d", "type": "local", "root": "."}]},
    })
}

fn pending_config(settings: &Map<String, Value>) -> Map<String, Value> {
    let mut declaration = settings.clone();
    let mut agent = declaration.remove("agent").and_then(|value| value.as_object().cloned()).unwrap_or_default();
    for field in ["context", "system_prompt", "tools", "skills", "budget"] {
        if let Some(value) = declaration.remove(field) {
            agent.insert(field.into(), value);
        }
    }
    if !agent.contains_key("model_policy") {
        let mut model = declaration.remove("model").map(|m| m.as_object().expect("model").clone()).unwrap_or_default();
        let id = model.entry("id").or_insert_with(|| json!("fixture-model")).clone();
        model.entry("name").or_insert_with(|| json!("fixture-model"));
        model.entry("base_url").or_insert_with(|| json!("http://fixture.invalid"));
        declaration.insert("models".into(), json!([model]));
        agent.insert("model_policy".into(), json!({"model_id": id}));
    }
    declaration.insert("agent".into(), Value::Object(agent));
    declaration
}

/// Turn 0 asks for one tool; every later turn answers with text, so the Run
/// has one tool step and then closes. Each `before_model` after the first is
/// an ordinary empty boundary.
struct RunModelPort(AtomicUsize);

impl RunModel for RunModelPort {
    type Forwarding = ();
    fn call<'a>(&'a self, _: &'a RunIdentity, _: &'a EffectiveConfig, context: &'a [Message], _: Option<()>) -> PortFuture<'a, ModelExchange<()>> {
        Box::pin(async move {
            let turn = self.0.fetch_add(1, Ordering::SeqCst);
            let mut reply = AssistantMessage { finished_reason: "stop".into(), ..AssistantMessage::default() };
            if turn == 0 {
                reply.finished_reason = "tool_calls".into();
                reply.tool_calls.push(ToolCall { id: "effect-1".into(), name: "FixtureEffect".into(), ..ToolCall::default() });
            } else {
                reply.content = "done".into();
            }
            ModelExchange { outcome: Ok(reply), retries: Vec::new(), forwarding: None, timing: None, transport: None }
        })
    }
}

#[derive(Default)]
struct CountingTools {
    sync_reads: AtomicUsize,
    async_reads: AtomicUsize,
    /// When set, the synchronous read refuses: a routed Device or anything
    /// that needs an `await`. The Runtime must then fall back.
    sync_refuses: bool,
    /// When set, a tool source may still need discovering at this boundary, so
    /// resolving the sources could `await` a Device. The Runtime must then
    /// take the original order and never merge its read.
    sources_pending: bool,
    /// How many times the Runtime resolved the tool sources.
    resolutions: AtomicUsize,
    sources: std::sync::Mutex<Vec<ConfigProvenance>>,
}

impl RunTools for CountingTools {
    fn tool_sources_settled(&self, _: &EffectiveConfig, _: &anywhere_engine_store::store::ToolCatalogue) -> bool {
        !self.sources_pending
    }
    fn prepare<'a>(&'a self, _: &'a EffectiveConfig, _: &'a ToolCall) -> PortFuture<'a, Result<ToolAuthorization, PortError>> {
        Box::pin(async { Ok(ToolAuthorization::Allow { basis: Map::from_iter([("source".into(), json!("fixture_policy"))]) }) })
    }
    fn execute<'a>(&'a self, _: &'a EffectiveConfig, call: &'a ToolCall) -> PortFuture<'a, ToolCompletion> {
        Box::pin(async move { ToolCompletion::Result(ToolMessage::new(call, "effect done", ToolStatus::Completed)) })
    }
    fn workspace_device_info<'a>(&'a self, config: &'a EffectiveConfig) -> PortFuture<'a, std::collections::BTreeMap<String, WorkspaceDeviceInfo>> {
        self.async_reads.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(std::collections::BTreeMap::new()))
    }
    fn workspace_device_info_sync(
        &self, _config: &EffectiveConfig, source: &ConfigProvenance,
    ) -> Option<std::collections::BTreeMap<String, WorkspaceDeviceInfo>> {
        self.sync_reads.fetch_add(1, Ordering::SeqCst);
        self.sources.lock().unwrap().push(source.clone());
        (!self.sync_refuses).then(|| std::collections::BTreeMap::from([("d".to_owned(), WorkspaceDeviceInfo {
            os: "merged-os".to_owned(), shell: "/bin/merged".to_owned(), shell_syntax: "posix".to_owned(),
        })]))
    }
}

struct Fixture {
    worker: PostgresProvider,
    inspect: PgConnection,
}

async fn snapshot(inspect: &mut PgConnection) -> Vec<(String, i64)> {
    query_as::<_, (String, i64)>(
        "SELECT query, calls::bigint FROM public.pg_stat_statements
         WHERE dbid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
           AND toplevel AND strpos(query, 'pg_stat_statements') = 0
         ORDER BY query",
    )
    .fetch_all(&mut *inspect).await.unwrap()
}

/// The statements a call sent, by normalized text.
#[derive(Default)]
struct Account(Vec<(i64, String)>);

impl Account {
    fn count(&self, needle: &str) -> i64 {
        self.0.iter().filter(|(_, sql)| sql.contains(needle)).map(|(n, _)| *n).sum()
    }
}

async fn measured<'a, T: Send + 'a>(
    inspect: &'a mut PgConnection, call: impl std::future::Future<Output = T> + Send + 'a,
) -> (T, Account) {
    let before: std::collections::HashMap<String, i64> = snapshot(inspect).await.into_iter().collect();
    let result = Box::pin(call).await;
    let mut out = Account::default();
    for (sql, calls) in snapshot(inspect).await {
        let previous = before.get(&sql).copied().unwrap_or(0);
        if calls > previous {
            out.0.push((calls - previous, sql));
        }
    }
    (result, out)
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = std::env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require ANYWHERE_TEST_POSTGRES_URL").parse().unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String = sqlx_core::query_scalar::query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
        .fetch_one(&mut admin).await.unwrap();
    let database = format!("notice_run_{random}");
    admin.execute(format!("CREATE DATABASE {database}").as_str()).await.unwrap();
    let scoped = options.database(&database).options([("search_path", "public")]);
    // A debug build stacks every nested SQL future of a Run on a PostgreSQL
    // provider. The audit fixtures box each call; a whole Run instead gets a
    // thread with a stack like the engine's worker threads, and the test body
    // (an `advance` future) must be `'static` for it.
    let result = std::thread::Builder::new()
        .stack_size(64 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
                .block_on(async move {
        let mut setup = PgConnection::connect_with(&scoped).await.unwrap();
        setup.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements").await.unwrap();
        pg_statement_counts::require_statement_capacity(&mut setup).await;
        let worker = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, Duration::from_secs(10)).await.unwrap();
        worker.initialize_schema().await.unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', '2026-01-01T00:00:00Z')")
            .bind(PRODUCT.product_id).execute(&mut inspect).await.unwrap();
        test(Fixture { worker, inspect }).await;
                })
        })
        .unwrap()
        .join();
    pg_statement_counts::drop_database(&mut admin, &database, true).await;
    result.unwrap();
}

async fn start(worker: &PostgresProvider) -> String {
    let SessionAdmission::Created(session) = worker.create_session_current(
        NewSession { product: PRODUCT, request_id: "create", main_agent_id: "m", metadata: None },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("expected a new session") };
    let declared = declaration();
    worker.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: &session, agent_id: "m", request_id: "start", body: "begin", title: None,
        config: &pending_config(declared.as_object().unwrap()), metadata: None,
    }).await.unwrap();
    session
}

async fn drive(worker: &PostgresProvider, session: &str, model: &RunModelPort, tools: &CountingTools) -> AdvanceOutcome {
    tokio::time::timeout(LIMIT, advance(worker, AdvanceTarget {
        product_id: PRODUCT.product_id, session_id: session, agent_id: "m", proposed_run_id: "notice-run", holder: "node",
    }, model, tools, std::future::pending())).await.unwrap().unwrap()
}

/// The main account, on a real Run: every empty boundary costs one merged
/// statement and no separate provenance statement, the synchronous read is
/// asked once per boundary, the asynchronous read never, and the synchronous
/// read only ever receives this Run's own accepted source.
#[tokio::test]
async fn an_ordinary_empty_boundary_of_a_main_agent_reads_the_store_once() {
    isolated(|fixture| async move {
        let Fixture { worker, mut inspect } = fixture;
        let session = start(&worker).await;
        let model = RunModelPort(AtomicUsize::new(0));
        let tools = CountingTools::default();
        let (outcome, account) = measured(&mut inspect, drive(&worker, &session, &model, &tools)).await;
        assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }), "{outcome:?}");
        let turns = model.0.load(Ordering::SeqCst);
        assert_eq!(turns, 2, "one tool step then one text step");
        // The merged probe is the ordinary probe's statement, now also reading
        // the product row: one per boundary.
        let merged = account.count("LEFT JOIN products p ON p.id = a.product_id AND p.status = ");
        let probes = account.count("AS wanted(sid, aid, run, credential, slot)");
        let provenance = account.count("SELECT a.source_principal, p.product_auth_version, p.product_key_version FROM view_agent a JOIN products p");
        eprintln!("W55 run turns={turns} merged={merged} provenance={provenance} probes={probes} \
                   sync_reads={} async_reads={}", tools.sync_reads.load(Ordering::SeqCst), tools.async_reads.load(Ordering::SeqCst));

        assert_eq!(tools.async_reads.load(Ordering::SeqCst), 0, "no boundary falls back to the asynchronous read");
        assert_eq!(tools.sync_reads.load(Ordering::SeqCst), turns as usize, "each boundary reads Device facts synchronously once");
        assert_eq!(merged, turns as i64, "each boundary's probe is one merged statement");
        assert_eq!(probes, turns as i64, "each boundary pays exactly one probe, the merged one");
        assert_eq!(provenance, 0, "no boundary pays a separate provenance statement");
        let sources = tools.sources.lock().unwrap();
        assert!(sources.iter().all(|s| s == &ConfigProvenance {
            product_id: PRODUCT.product_id.into(), product_auth_version: 1, product_key_version: 1,
        }), "only this Run's accepted source reaches the synchronous read: {sources:?}");
        assert_eq!(sources.len(), turns as usize);
    }).await;
}

/// Negative control 2: when the synchronous read refuses (a routed Device or
/// anything that needs an `await`), every boundary takes the ordinary
/// asynchronous read, which reads the authority itself. The merged source is
/// never handed to it — it has no source parameter.
#[tokio::test]
async fn a_refusing_synchronous_read_falls_back_and_never_sees_the_merged_source() {
    isolated(|fixture| async move {
        let Fixture { worker, mut inspect } = fixture;
        let session = start(&worker).await;
        let model = RunModelPort(AtomicUsize::new(0));
        let tools = CountingTools { sync_refuses: true, ..CountingTools::default() };
        let (outcome, account) = measured(&mut inspect, drive(&worker, &session, &model, &tools)).await;
        assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }), "{outcome:?}");
        let turns = model.0.load(Ordering::SeqCst);
        assert_eq!(tools.async_reads.load(Ordering::SeqCst), turns as usize, "every boundary falls back to the asynchronous read");
        // The merged read still answered the boundary; only the facts came the ordinary way.
        assert!(account.count("LEFT JOIN products p ON p.id = a.product_id AND p.status = ") >= 1);
        let sources = tools.sources.lock().unwrap();
        assert!(sources.iter().all(|s| s.product_id == PRODUCT.product_id), "the merged source is only ever this Run's: {sources:?}");
    }).await;
}

/// Negative control 2b: a boundary whose tool sources may still need
/// discovering cannot merge its read — resolving them could `await` a Device,
/// and nothing may run between the merged read and the notice it answers.
/// Every boundary then takes the original order: the asynchronous Device
/// read, and exactly one probe per boundary (no merged probe on top).
#[tokio::test]
async fn a_boundary_that_may_discover_a_tool_source_takes_the_original_order() {
    isolated(|fixture| async move {
        let Fixture { worker, mut inspect } = fixture;
        let session = start(&worker).await;
        let model = RunModelPort(AtomicUsize::new(0));
        let tools = CountingTools { sources_pending: true, ..CountingTools::default() };
        let (outcome, account) = measured(&mut inspect, drive(&worker, &session, &model, &tools)).await;
        assert!(matches!(outcome, AdvanceOutcome::Finished { terminal: Terminal::ModelCompleted, .. }), "{outcome:?}");
        let turns = model.0.load(Ordering::SeqCst);
        assert_eq!(tools.async_reads.load(Ordering::SeqCst), turns as usize, "every boundary takes the asynchronous read");
        assert_eq!(tools.sync_reads.load(Ordering::SeqCst), 0, "no boundary offers the merged source");
        // The original order probes once per boundary and its probe reads no
        // product row for a caller that did not ask.
        let probes = account.count("AS wanted(sid, aid, run, credential, slot)");
        assert_eq!(probes, turns as i64, "exactly one probe per boundary: {probes}");
        assert!(tools.sources.lock().unwrap().is_empty(), "the merged source is never handed out");
    }).await;
}
