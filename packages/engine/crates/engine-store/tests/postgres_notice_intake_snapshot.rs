//! W55: the two reads an ordinary empty main-agent step issues before it may
//! render an environment notice — the empty-step proof and the configuration
//! provenance — and whether one statement snapshot can answer both.
//!
//! The audit replays exactly the calls the Runtime issues at one boundary:
//! `intake_step` (empty) then `config_provenance` for the same configuration.
//! Each is bracketed by `pg_stat_statements` snapshots of a private database,
//! so the difference is exactly what that call sent.

#![cfg(feature = "database-contract-tests")]

#[path = "support/pg_statement_counts.rs"]
mod pg_statement_counts;

use std::{env, num::{NonZeroU32, NonZeroU64}, time::Duration};

use anywhere_engine_store::{
    providers::postgres::PostgresProvider,
    store::{
        ConfigProvenanceScope, ConfigProvenanceStore, CreateSessionWithBackground, CreationBackground, ClaimedRun,
        LeaseToken, MessageAdmission, NewSession, PreparedUserMessage, ProductSource, RunClaimStore,
        RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunVersion, RunWriteGuard, ScheduledAdmissionStore,
        SessionAdmission, environment_source_key,
    },
};
use serde_json::{Value, json};
use sqlx_core::{connection::Connection, executor::Executor, query::query, query_as::query_as};
use sqlx_postgres::{PgConnectOptions, PgConnection};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "notice-intake-snapshot",
    product_auth_version: 1,
    product_key_version: 1,
    expires_at: f64::MAX,
};
const AGENT: &str = "main";
const RUN: &str = "parent-run";

/// One measured Store call: the statements it sent.
#[derive(Default)]
struct Call {
    total: i64,
    statements: Vec<(i64, String)>,
}

impl Call {
    /// Whether this call sent a statement whose normalized text contains `needle`.
    fn has(&self, needle: &str) -> bool {
        self.statements.iter().any(|(_, sql)| sql.contains(needle))
    }

    fn count_of(&self, needle: &str) -> i64 {
        self.statements.iter().filter(|(_, sql)| sql.contains(needle)).map(|(n, _)| *n).sum()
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
    .fetch_all(&mut *inspect)
    .await
    .unwrap()
}

async fn measured<'a, T: Send + 'a>(
    inspect: &'a mut PgConnection,
    call: impl std::future::Future<Output = T> + Send + 'a,
) -> (T, Call) {
    let before: std::collections::HashMap<String, i64> =
        snapshot(inspect).await.into_iter().collect();
    let result = Box::pin(call).await;
    let mut out = Call::default();
    for (sql, calls) in snapshot(inspect).await {
        let previous = before.get(&sql).copied().unwrap_or(0);
        if calls > previous {
            out.statements.push((calls - previous, sql));
            out.total += calls - previous;
        }
    }
    (result, out)
}

async fn isolated<F>(test: impl FnOnce(Fixture) -> F + Send + 'static)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let options: PgConnectOptions = env::var("ANYWHERE_TEST_POSTGRES_URL")
        .expect("database contract tests require ANYWHERE_TEST_POSTGRES_URL")
        .parse()
        .unwrap();
    let mut admin = PgConnection::connect_with(&options).await.unwrap();
    let random: String = query_scalar("SELECT replace(pg_catalog.gen_random_uuid()::text, '-', '')")
        .fetch_one(&mut admin).await.unwrap();
    let database = format!("notice_intake_{random}");
    admin.execute(format!("CREATE DATABASE {database}").as_str()).await.unwrap();
    let scoped = options.database(&database).options([("search_path", "public")]);
    let result = tokio::spawn(async move {
        let mut setup = PgConnection::connect_with(&scoped).await.unwrap();
        setup.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements").await.unwrap();
        pg_statement_counts::require_statement_capacity(&mut setup).await;
        let worker = PostgresProvider::connect(scoped.clone(), NonZeroU32::MIN, Duration::from_secs(10))
            .await.unwrap();
        worker.initialize_schema().await.unwrap();
        let mut inspect = PgConnection::connect_with(&scoped).await.unwrap();
        query("INSERT INTO products (id, name, public_key_pem, created_at) VALUES ($1, $1, 'fixture', '2026-01-01T00:00:00Z')")
            .bind(PRODUCT.product_id).execute(&mut inspect).await.unwrap();
        test(Fixture { worker, inspect }).await;
    }).await;
    pg_statement_counts::drop_database(&mut admin, &database, true).await;
    result.unwrap();
}

use sqlx_core::query_scalar::query_scalar;

fn declaration() -> Value {
    json!({
        "models": [{
            "id": "fixture", "name": "fixture-model", "provider": "openai-responses",
            "base_url": "http://127.0.0.1:9/v1",
        }],
        "agent": {
            "name": "assistant", "label": "Fixture",
            "model_policy": {"model_id": "fixture"}, "tools": ["Read", "Write"],
        },
        "permission": {"preset": "readonly"},
    })
}

/// One main agent with a claimed Run whose first boundary was already committed
/// (the step-0 tools and environment notice), standing at an ordinary empty
/// step boundary — exactly where the Runtime asks for both reads.
struct Subject {
    session: String,
    token: LeaseToken,
    version: RunVersion,
    config_seq: u64,
}

async fn subject(worker: &PostgresProvider) -> Subject {
    subject_at(worker).await
}

async fn subject_at(worker: &PostgresProvider) -> Subject {
    let request_id = format!("create-{}", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos());
    let SessionAdmission::Created(session) = worker.create_session_current(
        NewSession { product: PRODUCT, request_id: &request_id, main_agent_id: AGENT, metadata: None },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("fixture must create an agent") };
    let declared = declaration();
    let scheduled = worker.submit_pending_message(PreparedUserMessage {
        agent_id: "", config: declared.as_object().unwrap(), product: PRODUCT,
        session_id: &session, request_id: "start", body: "begin", title: None, metadata: None,
    }).await.unwrap();
    assert!(matches!(scheduled.1.admission, MessageAdmission::Delivered(_)));
    let ClaimedRun::Opened { grant, run } = worker.claim_run_with_boundary(
        PRODUCT.product_id, &session, AGENT, RUN, "node", true, RunWriteGuard::unrestricted(),
    ).await.unwrap() else { panic!("the Run must open") };
    let (token, mut version) = (grant.token, run.snapshot.version);
    // Boundary 0: the initial tools and the environment notice share one commit.
    let boundary = [
        RunCommitRow { kind: RunRowKind::ToolsResolved, source_key: "initial-tools".into(),
            content: json!({"mode":"initial","sources":[]}).as_object().unwrap().clone() },
        RunCommitRow { kind: RunRowKind::BoundaryNotice, source_key: environment_source_key(RUN, 0),
            content: json!({
                "kind":"system_notice", "source":"environment", "title":"Environment Notice",
                "messages":[{"role":"system-reminder", "kind":"workspace_init", "title":"Current Workspace", "content":"w"}],
                "tool_state_update":{"environment":{"version":1,"workspaces":{},"ordinal":0}}
            }).as_object().unwrap().clone() },
    ];
    let outcome = worker.commit_run(anywhere_engine_store::store::RunCommit {
        product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: RUN,
        lease: &token, expected: version, rows: &boundary,
    }).await.unwrap();
    version = version_of(outcome);
    // Step 1: an ordinary text-only step (a model reply with no tool call).
    // The Run then stands at an empty step boundary, exactly where the Runtime
    // asks for the step proof and the notice provenance.
    let step = [
        RunCommitRow { kind: RunRowKind::StepStarted, source_key: "step-1".into(), content: Default::default() },
        RunCommitRow { kind: RunRowKind::ModelCall, source_key: "model-1".into(), content: json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": {"role": "assistant", "content": "working on it", "tool_calls": []},
        }).as_object().unwrap().clone() },
        RunCommitRow { kind: RunRowKind::StepEnded, source_key: "step-end-1".into(),
            content: json!({"outcome": "completed"}).as_object().unwrap().clone() },
    ];
    let outcome = worker.commit_run(anywhere_engine_store::store::RunCommit {
        product_id: PRODUCT.product_id, session_id: &session, agent_id: AGENT, run_id: RUN,
        lease: &token, expected: version, rows: &step,
    }).await.unwrap();
    let anywhere_engine_store::store::RunCommitOutcome::Committed { version: next, .. } = outcome else {
        panic!("step 0 and step 1 must commit")
    };
    version = next;
    // The Runtime hands the provenance read the configuration sequence its
    // committed configuration carries; the empty step receipt reports the same.
    let receipt = worker.intake_step(&session, AGENT, RUN, &token).await.unwrap();
    assert_eq!(receipt.version, version, "the boundary is empty");
    let config_seq = receipt.config_seq;
    Subject { session, token, version, config_seq }
}

fn version_of(outcome: anywhere_engine_store::store::RunCommitOutcome) -> RunVersion {
    let anywhere_engine_store::store::RunCommitOutcome::Committed { version, .. } = outcome else {
        panic!("the batch must commit: {outcome:?}")
    };
    version
}

fn scope<'a>(subject: &'a Subject) -> ConfigProvenanceScope<'a> {
    ConfigProvenanceScope {
        session_id: &subject.session, agent_id: AGENT, product_id: PRODUCT.product_id,
        config_seq: NonZeroU64::new(subject.config_seq).unwrap(),
    }
}

/// The baseline account: the ordinary step read and the provenance read are
/// still two separate Store calls of one statement each. A caller that asks
/// for both gets one statement (see below); this pins the two-call account.
#[tokio::test]
async fn an_empty_step_and_its_notice_provenance_are_two_statements_today() {
    isolated(|mut fixture| async move {
        let subject = subject(&fixture.worker).await;

        let (intake, intake_call) = measured(&mut fixture.inspect, fixture.worker.intake_step(
            &subject.session, AGENT, RUN, &subject.token,
        )).await;
        let intake = intake.unwrap();
        assert_eq!(intake.version, subject.version, "an empty boundary changes nothing");
        assert!(intake.messages.is_empty() && intake.config.is_none());

        let (provenance, provenance_call) = measured(&mut fixture.inspect, fixture.worker.config_provenance(scope(&subject))).await;
        let provenance = provenance.unwrap().expect("the main agent's configuration has a source");

        eprintln!("W55 intake_step:empty total={} statements={:#?}", intake_call.total, intake_call.statements);
        eprintln!("W55 config_provenance total={} statements={:#?}", provenance_call.total, provenance_call.statements);

        assert_eq!(intake_call.total, 1, "the empty step proof is one statement");
        assert_eq!(provenance_call.total, 1, "the provenance read is one statement");
        // The empty-step proof reads the lease and the agent, never the product row.
        assert!(intake_call.has("JOIN lease l"), "the proof joins the exact lease credential");
        assert!(intake_call.has("JOIN view_agent a"), "the proof reads the agent");
        assert!(intake_call.has("archive_block b"), "the proof keeps the archive fence");
        // Since the merge, the ordinary probe also reads the product row in
        // the same statement; an ordinary caller simply does not use the source.
        assert!(intake_call.has("LEFT JOIN products p"), "the probe reads the product in the same statement: {:#?}", intake_call.statements);
        // The provenance read reads the product and the agent, never the lease.
        assert!(provenance_call.has("JOIN products p"), "the provenance joins the product");
        assert!(provenance_call.has("a.source_principal"), "the provenance reads the accepted source");
        assert!(!provenance_call.has("JOIN lease l"), "the provenance read carries no lease today");

        assert_eq!(provenance, anywhere_engine_store::store::ConfigProvenance {
            product_id: PRODUCT.product_id.into(),
            product_auth_version: 1,
            product_key_version: 1,
        });
    }).await;
}

/// A security recovery between the two reads must be seen by the provenance
/// read: it is a fresh read, not an echo of anything the step proof saw.
#[tokio::test]
async fn a_recovery_between_the_two_reads_is_seen_by_the_provenance_read() {
    isolated(|mut fixture| async move {
        let subject = subject(&fixture.worker).await;
        let intake = fixture.worker.intake_step(&subject.session, AGENT, RUN, &subject.token).await.unwrap();
        assert_eq!(intake.version, subject.version);

        // Auth + key + revision in one statement: the AM-04 security recovery shape.
        query("UPDATE products SET product_auth_version = product_auth_version + 1,
            product_key_version = product_key_version + 1, product_revision = product_revision + 1
            WHERE id = $1")
            .bind(PRODUCT.product_id).execute(&mut fixture.inspect).await.unwrap();

        let after = fixture.worker.config_provenance(scope(&subject)).await.unwrap();
        assert!(after.is_none(), "a recovered product revokes the old accepted source: {after:?}");
        // The empty-step proof itself is unaffected: it is not an authority.
        let again = fixture.worker.intake_step(&subject.session, AGENT, RUN, &subject.token).await.unwrap();
        assert_eq!(again.version, subject.version);
    }).await;
}

/// The merged read is the ordinary probe itself: one statement, one snapshot,
/// both answers. The same normalized text carries the lease join that proves
/// the boundary empty and the product join that answers the source, so
/// neither can be stale relative to the other.
#[tokio::test]
async fn the_merged_boundary_read_is_one_statement_answering_both() {
    isolated(|mut fixture| async move {
        let subject = subject_at(&fixture.worker).await;

        let (merged, call) = measured(&mut fixture.inspect, fixture.worker.intake_step_for_notice(
            &subject.session, AGENT, RUN, &subject.token, PRODUCT.product_id, subject.config_seq,
        )).await;
        let merged = merged.unwrap();
        eprintln!("W55 intake_step_for_notice total={} statements={:#?}", call.total, call.statements);

        assert_eq!(call.total, 1, "the merged read is one statement: {:#?}", call.statements);
        let sql = &call.statements[0].1;
        assert!(sql.contains("AS wanted(sid, aid, run, credential, slot)"), "it is the ordinary probe: {sql}");
        assert!(sql.contains("JOIN lease l"), "the same statement proves the lease: {sql}");
        assert!(sql.contains("l.token=wanted.credential"), "the exact credential is a predicate of the same statement: {sql}");
        assert!(sql.contains("p.status = "), "only an enabled product can answer a source: {sql}");
        assert!(sql.contains("LEFT JOIN products p"), "the same statement answers the source: {sql}");
        assert!(sql.contains("archive_block b"), "the same statement keeps the archive fence: {sql}");
        assert!(sql.contains("a.source_principal"), "the same statement reads the accepted source: {sql}");

        assert_eq!(merged.0.version, subject.version, "an empty boundary changes nothing");
        assert!(merged.0.messages.is_empty() && merged.0.config.is_none());
        assert_eq!(merged.1, Some(anywhere_engine_store::store::ConfigProvenance {
            product_id: PRODUCT.product_id.into(),
            product_auth_version: 1,
            product_key_version: 1,
        }));

        let (again, call) = measured(&mut fixture.inspect, fixture.worker.intake_step_for_notice(
            &subject.session, AGENT, RUN, &subject.token, PRODUCT.product_id, subject.config_seq,
        )).await;
        assert_eq!(call.total, 1);
        assert_eq!(again.unwrap(), merged, "each boundary reads afresh and answers identically");
    }).await;
}

/// The account a boundary pays today versus with the merged read.
#[tokio::test]
async fn the_merged_read_replaces_the_pair_of_statements_of_an_empty_boundary() {
    isolated(|mut fixture| async move {
        let subject = subject_at(&fixture.worker).await;

        let (_, intake) = measured(&mut fixture.inspect, fixture.worker.intake_step(&subject.session, AGENT, RUN, &subject.token)).await;
        let (_, provenance) = measured(&mut fixture.inspect, fixture.worker.config_provenance(scope(&subject))).await;
        let (_, merged) = measured(&mut fixture.inspect, fixture.worker.intake_step_for_notice(
            &subject.session, AGENT, RUN, &subject.token, PRODUCT.product_id, subject.config_seq,
        )).await;

        eprintln!("W55 account today={} merged={}", intake.total + provenance.total, merged.total);
        assert_eq!(intake.total + provenance.total, 2, "today: one statement for the proof, one for the source");
        assert_eq!(merged.total, 1, "merged: one statement for both");
    }).await;
}

/// Negative control 1: a security recovery after one merged read is seen by
/// the next. The empty-step proof stays valid (it is not an authority); the
/// source is `None`, so the notice cannot publish the previous generation's
/// facts. The two answers are independent in one snapshot.
#[tokio::test]
async fn a_recovery_between_merged_reads_leaves_the_proof_valid_and_the_source_none() {
    isolated(|mut fixture| async move {
        let subject = subject(&fixture.worker).await;
        let before = fixture.worker.intake_step_for_notice(
            &subject.session, AGENT, RUN, &subject.token, PRODUCT.product_id, subject.config_seq,
        ).await.unwrap();
        assert!(before.1.is_some());

        // Auth + key + revision in one statement: the AM-04 security recovery shape.
        query("UPDATE products SET product_auth_version = product_auth_version + 1,
            product_key_version = product_key_version + 1, product_revision = product_revision + 1
            WHERE id = $1")
            .bind(PRODUCT.product_id).execute(&mut fixture.inspect).await.unwrap();

        let (after, call) = measured(&mut fixture.inspect, fixture.worker.intake_step_for_notice(
            &subject.session, AGENT, RUN, &subject.token, PRODUCT.product_id, subject.config_seq,
        )).await;
        let after = after.unwrap();
        assert_eq!(call.total, 1, "still one statement");
        assert!(after.1.is_none(), "a recovered product answers no source: {:?}", after.1);
        assert_eq!(after.0.version, subject.version, "the empty-step proof is unaffected by the recovery");

        // Disabling the product answers the same way.
        query("UPDATE products SET product_auth_version = 1, product_key_version = 1, status = 'disabled' WHERE id = $1")
            .bind(PRODUCT.product_id).execute(&mut fixture.inspect).await.unwrap();
        let disabled = fixture.worker.intake_step_for_notice(
            &subject.session, AGENT, RUN, &subject.token, PRODUCT.product_id, subject.config_seq,
        ).await.unwrap();
        assert!(disabled.1.is_none(), "a disabled product answers no source");
    }).await;
}

/// Negative control 3: a boundary that is not empty never answers a source,
/// and costs exactly the ordinary read — statement for statement. The merged
/// entry reuses the one probe it already made instead of probing again.
#[tokio::test]
async fn a_boundary_with_new_input_answers_no_source_and_costs_the_ordinary_read() {
    isolated(|mut fixture| async move {
        let subject = subject_at(&fixture.worker).await;
        let other = subject_at(&fixture.worker).await;
        let declared = declaration();
        for (target, request) in [(&subject, "second"), (&other, "second")] {
            fixture.worker.submit_pending_message(PreparedUserMessage {
                agent_id: "", config: &pending_config(declared.as_object().unwrap()), product: PRODUCT,
                session_id: &target.session, request_id: request, body: "more", title: None, metadata: None,
            }).await.unwrap();
        }

        // Two identical non-empty boundaries: the ordinary read and the merged
        // entry, each measured on its own subject so the costs are comparable.
        let (ordinary, ordinary_call) = measured(&mut fixture.inspect, fixture.worker.intake_step(
            &other.session, AGENT, RUN, &other.token,
        )).await;
        let ordinary = ordinary.unwrap();
        let (merged, call) = measured(&mut fixture.inspect, fixture.worker.intake_step_for_notice(
            &subject.session, AGENT, RUN, &subject.token, PRODUCT.product_id, subject.config_seq,
        )).await;
        let merged = merged.unwrap();
        eprintln!("W55 non-empty ordinary intake_step total={}\nW55 non-empty intake_step_for_notice total={}", ordinary_call.total, call.total);
        for (n, sql) in &ordinary_call.statements { eprintln!("W55 ordinary x{n}: {}", &sql.split_whitespace().collect::<Vec<_>>().join(" ")[..90.min(sql.len())]); }
        for (n, sql) in &call.statements { eprintln!("W55 merged   x{n}: {}", &sql.split_whitespace().collect::<Vec<_>>().join(" ")[..90.min(sql.len())]); }

        assert!(merged.1.is_none(), "a non-empty boundary answers no source: {:?}", merged.1);
        assert_eq!(merged.0.messages.len(), ordinary.messages.len(), "both read the new input");
        assert_eq!(merged.0.version.journal_seq, ordinary.version.journal_seq, "both land on the same version");
        assert_eq!(call.total, ordinary_call.total, "a non-empty boundary costs exactly the ordinary read");
        // Statement for statement: the same normalized texts, each as often.
        let mut a = ordinary_call.statements.clone(); a.sort();
        let mut b = call.statements.clone(); b.sort();
        assert_eq!(a, b, "the same statements, each the same number of times");
    }).await;
}

fn pending_config(settings: &serde_json::Map<String, Value>) -> serde_json::Map<String, Value> {
    let mut declaration = settings.clone();
    let mut agent = declaration.remove("agent").and_then(|value| value.as_object().cloned()).unwrap_or_default();
    for field in ["context", "system_prompt", "tools", "skills", "budget"] {
        if let Some(value) = declaration.remove(field) {
            agent.insert(field.into(), value);
        }
    }
    if !agent.contains_key("model_policy") {
        let mut model = declaration.remove("model").map(|model| model.as_object().expect("fixture model settings").clone()).unwrap_or_default();
        let id = model.entry("id").or_insert_with(|| serde_json::json!("fixture-model")).clone();
        model.entry("name").or_insert_with(|| serde_json::json!("fixture-model"));
        model.entry("base_url").or_insert_with(|| serde_json::json!("http://fixture.invalid"));
        declaration.insert("models".into(), serde_json::json!([model]));
        agent.insert("model_policy".into(), serde_json::json!({"model_id": id}));
    }
    declaration.insert("agent".into(), Value::Object(agent));
    declaration
}
