//! The model observation Store contract on independently provisioned SQL providers.

use std::{num::{NonZeroU32, NonZeroU64}, time::Duration};

use anywhere_engine_store::{
    providers::{mysql::MysqlProvider, postgres::PostgresProvider},
    store::{
        CreateSessionWithBackground, CreationBackground,
        ChildDispatch, ChildPermission, ConfigProvenanceScope, CrossAgentDeliveryStore,
        ScheduledAdmissionStore,
        DeliveryEffect, LeaseStore, NewSession, PreparedUserMessage, ProductSource, RunCommit,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunWriteGuard,
        SessionAdmission, StoreError, ToolDelivery, ToolDeliveryAction, child_agent_id_for,
        subagent_status::{StatusAccess, StatusData, StatusError, StatusQuery, StatusRead, SubagentStatusStore},
    },
};
use serde_json::{Map, Value, json};

use super::{db::{Database, Kind}, public_key};

const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "status-store-fixture", product_auth_version: 1, product_key_version: 1, expires_at: f64::MAX,
};
const PARENT: &str = "main";
const PARENT_RUN: &str = "parent-run";
const CHILD_RUN: &str = "old-child-run";
const CALL: &str = "create-reader";

#[tokio::test]
async fn postgres_reads_committed_status() { provision(Kind::Postgres).await; }

#[tokio::test]
async fn mysql_reads_committed_status() { provision(Kind::Mysql).await; }

async fn provision(kind: Kind) {
    let database = Database::provision(kind).await;
    let scoped = database.scoped.clone();
    let result = tokio::spawn(async move {
        let private = rsa::RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
        scoped.seed_product(PRODUCT.product_id, &public_key(&private)).await;
        let timeout = Duration::from_secs(10);
        match kind {
            Kind::Postgres => {
                let config = scoped.config();
                let schema = config["config"]["schema"].as_str().unwrap();
                let store = PostgresProvider::connect_dsn(&scoped.dsn, schema, NonZeroU32::MIN, timeout).await.unwrap();
                contract(&store).await;
            }
            Kind::Mysql => {
                let store = MysqlProvider::connect_dsn(&scoped.dsn, NonZeroU32::MIN, timeout).await.unwrap();
                contract(&store).await;
            }
        }
    }).await;
    database.clean().await;
    result.unwrap();
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: key.into(), content: content.as_object().unwrap().clone() }
}

async fn contract<S>(store: &S)
where S: CreateSessionWithBackground + ScheduledAdmissionStore + CrossAgentDeliveryStore + LeaseStore + RunCommitStore + RunIntakeStore + SubagentStatusStore {
    let SessionAdmission::Created(session) = store.create_session_current(
        NewSession {
            product: PRODUCT, request_id: "create", main_agent_id: PARENT, metadata: None,
        },
        CreationBackground::default(),
    ).await.unwrap() else { panic!("fresh observation fixture") };
    let config = json!({"subagents":[{"name":"reader","description":"Read committed work"}]});
    store.submit_pending_message(PreparedUserMessage {
        product: PRODUCT, session_id: &session, agent_id: PARENT, request_id: "parent-input",
        title: None, body: "dispatch", config: &pending_config(config.as_object().unwrap()), metadata: None,
    }).await.unwrap();
    let parent = store.acquire_lease(&session, PARENT, "parent-node").await.unwrap().unwrap().token;
    let opened = store.open_run(&session, PARENT, PARENT_RUN, &parent).await.unwrap().unwrap();
    let rows = [
        row(RunRowKind::StepStarted, "parent-step", json!({})),
        row(RunRowKind::ModelCall, "parent-model", json!({"outcome":"completed","attempts":1,"retries":[],
            "message":{"role":"assistant","content":"","tool_calls":[{"id":CALL,"name":"DispatchSubagent","arguments":{}}]}})),
        row(RunRowKind::ToolDispatched, "parent-dispatch", json!({"call_id":CALL,"arguments":{},"allow_basis":{}})),
    ];
    let spawn = ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "reader".into(), agent_name: None, title: Some("Original work".into()), task: "Read committed work".into(),
        config: Map::new(), permission: ChildPermission::Inherit, background: Vec::new(), workspaces: None,
    });
    let receipt = store.commit_run_with_delivery(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: PARENT, run_id: PARENT_RUN, lease: &parent,
        expected: opened.snapshot.version, rows: &rows,
    }, ToolDelivery { dispatch_source_key: "parent-dispatch", action: &spawn }, RunWriteGuard::unrestricted()).await.unwrap();
    assert!(matches!(receipt, RunCommitOutcome::Committed { .. }));
    let scope = ConfigProvenanceScope { session_id: &session, agent_id: PARENT, product_id: PRODUCT.product_id,
        config_seq: NonZeroU64::new(opened.snapshot.config_seq).unwrap() };
    let child = child_agent_id_for(&session, CALL).unwrap();
    let access = |query| StatusAccess::Dispatch { lease: parent.clone(), query };
    assert!(matches!(store.subagent_status(scope, &child, StatusAccess::Check).await.unwrap(), StatusRead::Checked));
    let StatusRead::Page(dispatched) = store.subagent_status(scope, &child, access(StatusQuery::Summary { run: None })).await.unwrap()
        else { panic!("dispatched summary") };
    assert_eq!(dispatched.agent.state, "dispatched");
    assert!(matches!(dispatched.data, StatusData::Summary { run: None, .. }));
    assert!(matches!(store.subagent_status(scope, "unrelated", StatusAccess::Check).await, Err(StatusError::Store(StoreError::AgentNotFound))));

    let deliveries = store.due_deliveries(store.delivery_scan_boundary().await.unwrap(), None, 2).await.unwrap();
    let [delivery] = deliveries.as_slice() else { panic!("one child dispatch") };
    let claim = store.claim_delivery(&delivery.delivery_id).await.unwrap().unwrap();
    assert!(matches!(store.apply_delivery(&claim, "pump").await.unwrap(), DeliveryEffect::Applied { .. }));
    let lease = store.acquire_lease(&session, &child, "child-node").await.unwrap().unwrap().token;
    let opened = store.open_run(&session, &child, CHILD_RUN, &lease).await.unwrap().unwrap();
    let long = "持久工作正文\n".repeat(1100);
    let args = json!({"description":long,"intent":"Read committed work"});
    let result = json!({"role":"tool","tool_call_id":"work","tool_name":"Read","content":long,
        "system_reminders":[{"role":"system-reminder","kind":"file_read_range","payload":{"offset":0,"next_offset":10,"size":10,"eof":false}}]});
    let rows = [
        row(RunRowKind::StepStarted, "work-step", json!({})),
        row(RunRowKind::ModelCall, "work-model", json!({"outcome":"completed","attempts":1,"retries":[],
            "message":{"role":"assistant","content":"Public report","reasoning":"private thinking",
                       "tool_calls":[{"id":"work","name":"Read","arguments":args}]}})),
        row(RunRowKind::ToolDispatched, "work-dispatch", json!({"call_id":"work","arguments":args,"allow_basis":{}})),
        row(RunRowKind::ToolEnded, "work-result", json!({"call_id":"work","outcome":"completed","message":result})),
    ];
    assert!(matches!(store.commit_run(RunCommit {
        product_id: PRODUCT.product_id,
        session_id: &session, agent_id: &child, run_id: CHILD_RUN, lease: &lease,
        expected: opened.snapshot.version, rows: &rows,
    }).await.unwrap(), RunCommitOutcome::Committed { .. }));
    let StatusRead::Page(summary) = store.subagent_status(scope, &child, access(StatusQuery::Summary { run: None })).await.unwrap()
        else { panic!("running summary") };
    assert_eq!(summary.agent.state, "running");
    let StatusData::Summary { recent, report, .. } = summary.data else { panic!("summary") };
    assert_eq!(report.unwrap().fields["content"], "Public report");
    assert_eq!(recent.len(), 2);
    let StatusRead::Page(item) = store.subagent_status(scope, &child, access(StatusQuery::Item { run: None, key: "tool:work".into() })).await.unwrap()
        else { panic!("item") };
    let StatusData::Item(item) = item.data else { panic!("item") };
    assert_eq!(item.run, CHILD_RUN);
    assert!(item.last_seq > item.coordinate.seq);
    assert_eq!(item.fields["message"]["content"], long);
    assert_eq!(item.fields["arguments"], args);
    assert_eq!(item.fields["message"]["system_reminders"][0]["payload"]["next_offset"], 10);
    assert!(item.fields.get("result_seq").is_none());
    let StatusRead::Page(history) = store.subagent_status(scope, &child, access(StatusQuery::History { run: None, window: None })).await.unwrap()
        else { panic!("history") };
    let StatusData::History { records, .. } = history.data else { panic!("history") };
    assert!(records.windows(2).all(|pair| pair[0].coordinate < pair[1].coordinate));
    assert!(records.iter().any(|row| row.key == "tool:work" && row.fields["outcome"] == "completed"));
    assert!(store.release_lease(&session, PARENT, &parent).await.unwrap());
    assert!(matches!(store.subagent_status(scope, &child, access(StatusQuery::Summary { run: None })).await,
        Err(StatusError::Store(StoreError::Forbidden))));
}

use pending_fixture_config::pending_config;

#[path = "../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
