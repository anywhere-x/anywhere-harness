#![cfg(feature = "database-contract-tests")]
// @proves SV-15
// @scenario tool-assembly-manifest@3b2e6046e0f0b9e4
// @scenario long-session-reads-committed-views@df889659c0422ed0

//! SV-15 normal-path takeover on real PostgreSQL/MySQL and Redis. Node A commits
//! `tools.resolved` and parks on a human approval, node B takes the approval over
//! and parks on an external Wait, a third node takes the answer over. The Run is
//! never replaced, the approved action is dispatched once, `tools/list` runs once
//! across all three processes and the resumed model request carries exactly the
//! `tools` the first one did, in order and with the same parameter schemas.
//!
//! The taking-over node also reads the committed batch back through the ordinary
//! `/v1/journal`: the `tools.resolved` row carries the complete discovered
//! declarations (`sources[].tools[].input_schema`) inline, addressed by its own
//! `seq` window, with no manifest-specific endpoint and no re-discovery.
//!
//! Wake hints are broadcast to every online node and each then races for the
//! lease, so every stage runs with only its own target node online. That makes
//! the takeover a property of the committed state rather than of a race.

#[path = "cluster_support/db.rs"]
mod db;
#[path = "cluster_support/http.rs"]
mod http;
#[path = "cluster_support/manifest_fixture.rs"]
mod manifest_fixture;
#[path = "cluster_support/process.rs"]
mod process;
#[path = "cluster_support/redis.rs"]
mod redis;
#[path = "engine_fixture_support/session_events.rs"]
mod session_events;

use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime},
};

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use anywhere_engine_store::store::{
    LeaseStore, PreparedUserMessage, ProductSource, ReplayReceipt, RunCommit, RunCommitOutcome,
    RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, RunWriteGuard, ScheduledAdmissionStore,
    background_process::{
        BackgroundProcessIdentity, BackgroundProcessKey, BackgroundProcessObservation,
        BackgroundProcessSettlement, BackgroundProcessStore, BackgroundProcessTerminal,
        BackgroundSettlementOutcome,
    },
    observe::ObserveAuthorization,
    process_reads::ProcessReadStore,
};
use rand::rngs::OsRng;
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding},
    signature::{SignatureEncoding, Signer},
};
use serde_json::{Value, json};
use sha2::Sha256;

use db::{Database, Fact, Kind, Observer, Scoped};
use manifest_fixture::{ANSWER, CALL, CHILD_CALL, CHILD_MODEL, CHILD_RESULT, CHILD_WAIT, MODEL_TOOL, TOOL, UPDATED_CALL};
use process::Node;
use redis::Redis;

const PRODUCT: &str = "cluster-tool-manifest-fixture";
const POLL: Duration = Duration::from_millis(100);
const BUDGET: Duration = Duration::from_secs(15);
const CONTEXT: &str = "/v1/sessions/context";
const JOURNAL: &str = "/v1/journal";
const EARLIER_RUN: &str = "manifest-history-run";
const EARLIER_ANSWER: &str = "Previously committed answer";
const DIRECTORY: &str = "/v1/sessions/processes/directory";
const DIRECTORY_UPDATES: &str = "/v1/sessions/processes/directory/updates";
const SUBAGENTS: &str = "/sessions/subagents/read";
const PROCESS: &str = "manifest-history-process";
const PROCESS_EXECUTION: &str = "manifest-history-execution";
const PROCESS_RESTART: &str = "manifest-restart-execution";
const RESTART_RUN: &str = "manifest-restart-run";
const PROCESS_LOG: &str = "/fixture/history.log";
const RESTART_LOG: &str = "/fixture/restart.log";
const HISTORY_END: i32 = 1136;

struct HistorySample {
    process_page_reads: [u64; 2],
    child_page_reads: u64,
    process_bytes: usize,
    child_bytes: usize,
}

#[derive(Clone, Copy)]
enum Catalogue {
    Discovered,
    Declared,
    Updated,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reclaims_its_logical_database_before_the_next_round() {
    // Slots 0..=7 belong to the takeover cases. This round uses the next
    // logical database so it can run beside them and still collide with itself.
    const OFFSET: i64 = 8;
    let first = Redis::empty(OFFSET).await;
    first.leave_key().await;
    assert!(first.key_count().await > 0);
    drop(first);
    let second = Redis::empty(OFFSET).await;
    assert_eq!(second.key_count().await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_redis_takeover_reuses_the_committed_tool_manifest() {
    run(Kind::Postgres, Catalogue::Discovered).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_redis_takeover_reuses_the_committed_tool_manifest() {
    run(Kind::Mysql, Catalogue::Discovered).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_redis_takeover_resolves_the_declared_tool_reference() {
    run(Kind::Postgres, Catalogue::Declared).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_redis_takeover_resolves_the_declared_tool_reference() {
    run(Kind::Mysql, Catalogue::Declared).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_redis_takeover_reuses_the_updated_tool_manifest() {
    run(Kind::Postgres, Catalogue::Updated).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_redis_takeover_reuses_the_updated_tool_manifest() {
    run(Kind::Mysql, Catalogue::Updated).await;
}

async fn run(kind: Kind, catalogue: Catalogue) {
    assert!(
        cfg!(target_os = "macos"),
        "cluster process contract requires macOS sandbox-exec"
    );
    if matches!(catalogue, Catalogue::Discovered) {
        let short = run_sample(kind, catalogue, 1001, 0).await.unwrap();
        let long = run_sample(kind, catalogue, 1, 6).await.unwrap();
        let read_allowance = match kind {
            Kind::Postgres => 8, // Another B-tree level can add buffer accesses.
            Kind::Mysql => 0,
        };
        for (short, long) in short.process_page_reads.into_iter().zip(long.process_page_reads)
            .chain([(short.child_page_reads, long.child_page_reads)])
        {
            assert!(short > 0 && long > 0);
            assert!(long <= short + read_allowance,
                "{} page read work grew with cold history: {short} -> {long}", kind.name());
        }
        // Independently generated sessions and timestamps can vary in encoded length.
        assert!(short.process_bytes.abs_diff(long.process_bytes) <= 16);
        assert!(short.child_bytes.abs_diff(long.child_bytes) <= 16);
    } else {
        assert!(run_sample(kind, catalogue, 0, 0).await.is_none());
    }
}

async fn run_sample(
    kind: Kind,
    catalogue: Catalogue,
    first_cold_row: i32,
    extra_redis_offset: i64,
) -> Option<HistorySample> {
    let root = tempfile::tempdir().unwrap();
    process::red_probe(root.path());
    // Each backend and catalogue mode owns a logical DB for the test lifetime.
    let database_index = match kind {
        Kind::Postgres => 0,
        Kind::Mysql => 1,
    };
    let redis = Redis::empty(2 * catalogue as i64 + database_index + extra_redis_offset).await;
    let database = match catalogue {
        Catalogue::Discovered => Database::provision_measured(kind).await,
        Catalogue::Declared | Catalogue::Updated => Database::provision(kind).await,
    };
    let scoped = database.scoped.clone();
    // Cleanup is outside the spawned task so an assertion still drops the owned
    // SQL namespace after the children and the scoped observer have all exited.
    // The owned path is moved in: a spawned future cannot borrow the TempDir.
    let root_path = root.path().to_path_buf();
    let result = tokio::spawn(async move {
        contract(kind, scoped, redis, &root_path, catalogue, first_cold_row).await
    })
    .await;
    database.clean().await;
    result.unwrap()
}

/// Everything a node needs to start against this test's isolated services.
struct Launcher {
    root: PathBuf,
    backend: &'static str,
    config: Value,
    dsn: String,
    redis_password: String,
    master: String,
    transport_pem: zeroize::Zeroizing<String>,
}

impl Launcher {
    fn launch(&self) -> Node {
        let mut node = Node::start(
            &self.root,
            &self.config,
            &[
                ("CLUSTER_FIXTURE_TRANSPORT_KEY", self.transport_pem.as_str()),
                ("CLUSTER_FIXTURE_MASTER_KEY", self.master.as_str()),
                ("CLUSTER_FIXTURE_SQL_DSN", self.dsn.as_str()),
                ("CLUSTER_FIXTURE_REDIS_PASSWORD", self.redis_password.as_str()),
            ],
        );
        node.ready(self.backend);
        node
    }
}

async fn contract(
    kind: Kind, scoped: Scoped, redis: Redis, root: &Path,
    catalogue: Catalogue, first_cold_row: i32,
) -> Option<HistorySample> {
    let declared = !matches!(catalogue, Catalogue::Discovered);
    let updated = matches!(catalogue, Catalogue::Updated);
    let product = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    scoped.seed_product(PRODUCT, &public_key(&product)).await;
    let mut sql = if declared { scoped.observe().await } else { scoped.observe_metrics().await };
    let transport = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let launcher = Launcher {
        root: root.to_path_buf(),
        backend: kind.name(),
        config: json!({
            "server": {
                "deployment_mode": "cluster", "host": "127.0.0.1", "port": 0,
                "local_devices": "deny", "transport_key": "${CLUSTER_FIXTURE_TRANSPORT_KEY}",
                "master_keys": {"active": "fixture", "keys": [
                    {"kid": "fixture", "key": "${CLUSTER_FIXTURE_MASTER_KEY}"}
                ]},
            },
            "auth": {"allow_product_registration": false},
            "components": {"store": scoped.config(), "message_bus": redis.config()},
        }),
        dsn: scoped.dsn.clone(),
        redis_password: redis.password().to_owned(),
        master: STANDARD.encode(rand::random::<[u8; 32]>()),
        transport_pem: transport.to_pkcs8_pem(LineEnding::LF).unwrap(),
    };
    let fixture = manifest_fixture::Fixture::start(updated, !declared).await;
    let signer = SigningKey::<Sha256>::new(product);
    let token = jwt(&signer, PRODUCT, 1);

    // ---- Stage 1: node A commits tools.resolved and parks on a human approval.
    let mut node_a = launcher.launch();
    let session = post(
        &node_a,
        "/sessions/create",
        &token,
        &json!({"request_id": "create-manifest-run"}),
        200,
    );
    assert_eq!(session["status"], "created");
    assert_eq!(session["main_agent_id"], "m");
    let session = session["session_id"]
        .as_str()
        .expect("created session ID")
        .to_owned();
    let directory_request = json!({"session_id": session});
    let (initial_directory, cold_history_head) = if !declared {
        let head = sql.seed_completed_catalogues(PRODUCT, &session, "m", first_cold_row, HISTORY_END).await;
        let opening = post(&node_a, DIRECTORY, &token, &directory_request, 200);
        assert_eq!(opening["registered"]["entries"], json!([]));
        assert_cold_process_page(&opening["history"], HISTORY_END);
        (opening, head)
    } else {
        (Value::Null, 0)
    };
    let history_end = if declared {
        0
    } else {
        node_a.stop();
        let history_end = match kind {
            Kind::Postgres => {
                let config = scoped.config();
                let schema = config["config"]["schema"].as_str().unwrap();
                let store = anywhere_engine_store::providers::postgres::PostgresProvider::connect_dsn(
                    &scoped.dsn, schema, std::num::NonZeroU32::MIN, BUDGET,
                ).await.unwrap();
                commit_earlier_run(&store, &session, &fixture.model_url()).await
            }
            Kind::Mysql => {
                let store = anywhere_engine_store::providers::mysql::MysqlProvider::connect_dsn(
                    &scoped.dsn, std::num::NonZeroU32::MIN, BUDGET,
                ).await.unwrap();
                commit_earlier_run(&store, &session, &fixture.model_url()).await
            }
        };
        node_a = launcher.launch();
        history_end
    };
    // Measure this page before the main workflow starts, then compare it with
    // the page after takeover. The earlier Run's process can already be polled.
    let isolated_page = if declared {
        None
    } else {
        let opening = post(&node_a, "/sessions/timeline/read", &token,
            &json!({"session_id": session, "agent_id": "m", "limit": 1}), 200);
        assert_cold_child_page(opening["snapshot"]["subagents"].as_array().unwrap(), first_cold_row);
        let after = opening["subagents_after"].as_str().unwrap();
        let start = sql.child_page_metrics().await;
        let page = post(&node_a, SUBAGENTS, &token, &json!({"session_id": session, "after": after}), 200);
        let end = sql.child_page_metrics().await;
        assert_eq!(start.journal_reads, end.journal_reads);
        assert_cold_child_page(page["items"].as_array().unwrap(), first_cold_row + 64);
        assert!(page["after"].is_string());
        Some((page, end.agent_directory_reads - start.agent_directory_reads))
    };
    let target = json!({"session_id": session, "agent_id": "m"});
    let mut submission = message(&session, &fixture, &public_key(&transport), declared);
    if declared {
        if updated {
            let sources = submission["config_patch"]["mcps"].as_array_mut().unwrap();
            let mut removed = sources[0].clone();
            removed["name"] = json!("removed");
            sources.push(removed);
        }
        let configured = post(
            &node_a,
            "/sessions/inputs/submit",
            &token,
            &json!({
                "session_id": session, "request_id": "declare-manifest",
                "input": {"kind": "config_update"},
                "config_patch": submission["config_patch"],
            }),
            200,
        );
        assert_eq!(configured, json!({"request_id": "declare-manifest", "status": "accepted"}));
        submission["config_patch"] = json!({"agent": {"system_prompt": "Updated fixture prompt"}});
    }
    let admitted = post(
        &node_a,
        "/sessions/inputs/submit",
        &token,
        &submission,
        200,
    );
    assert_eq!(admitted, json!({"request_id": "manifest-run", "status": "accepted"}));
    let parked = parked_after(&mut sql, &session, "approval.started", history_end).await;
    let approval = once(&parked, "approval.started");
    let original_run = approval.run_id.clone().expect("durable Run ID");
    let approval_id = approval.content["block_id"]
        .as_str()
        .expect("approval block ID")
        .to_owned();
    assert_eq!(approval.content["reviewer"], "user");
    assert_eq!(approval.content["action"]["name"], "fixture.choose_fixture_value");
    assert_eq!(approval.content["action"]["title"], "Fixture selection");
    assert_eq!(
        approval.content["action"]["arguments"],
        json!({"subject":"alpha"})
    );
    assert!(
        !parked.iter().any(|fact| fact.seq > history_end && fact.kind == "tool.dispatched"),
        "the action must not be dispatched before approval"
    );
    let resolved = once(&parked, "tools.resolved");
    assert_eq!(resolved.run_id.as_deref(), Some(original_run.as_str()));
    let source = &resolved.content["sources"][0];
    if declared {
        let declaration = parked.iter().find(|fact| fact.kind == "input.received"
            && fact.content["request_id"] == "declare-manifest").unwrap();
        let unrelated_update = parked.iter().find(|fact| fact.kind == "input.received"
            && fact.content["request_id"] == "manifest-run").unwrap();
        assert!(declaration.seq < unrelated_update.seq);
        assert!(unrelated_update.content["config_patch"].get("mcps").is_none());
        assert_eq!(source["config_seq"], declaration.seq);
        assert!(source.get("tools").is_none());
    } else {
        assert_eq!(source["detail"]["protocol"], "anywhere-v2");
    }
    let initial = fixture.model_request(1).await;
    if updated {
        assert_eq!(tools(&initial), ["ListSubagents", MODEL_TOOL, "removed__choose_fixture_value"]);
    } else if declared {
        assert_eq!(tools(&initial), ["ListSubagents", MODEL_TOOL]);
    } else {
        assert_eq!(tools(&initial), ["WaitMailbox", "DispatchSubagent", "ListSubagents", MODEL_TOOL]);
    }
    let mcp_tool = initial["tools"].as_array().unwrap().iter()
        .find(|tool| tool["name"] == MODEL_TOOL).expect("the declared external tool");
    assert_eq!(mcp_tool["parameters"], manifest_fixture::schema());
    let context = post(&node_a, CONTEXT, &token, &target, 200);
    assert_eq!(context["projection_status"], "available");
    assert_eq!(context["wire"]["request"]["tools"], initial["tools"]);
    let timeline = post(
        &node_a,
        "/sessions/timeline/read",
        &token,
        &json!({"session_id": session}),
        200,
    );
    assert_eq!(timeline["snapshot"]["agents"][0]["run_id"], original_run);
    assert_eq!(fixture.discoveries(), usize::from(!declared));
    let node_a_pid = node_a.pid();
    node_a.ready(kind.name());
    node_a.stop();

    // ---- Stage 2: node B takes the parked approval over and approves it.
    let mut node_b = launcher.launch();
    assert_ne!(node_b.pid(), node_a_pid, "node B is a different process");
    // Read the original Run's committed approval card on the taking-over node.
    let timeline = post(
        &node_b,
        "/sessions/timeline/read",
        &token,
        &json!({"session_id": session, "run_id": original_run}),
        200,
    );
    assert_eq!(timeline["run"]["run_id"], original_run);
    let approval_card = timeline["items"]
        .as_array()
        .expect("the original Run has timeline items")
        .iter()
        .find(|item| item["approval_request"]["block_id"] == approval_id)
        .expect("the parked approval is visible on the taking-over node");
    assert_eq!(approval_card["run_id"], original_run);
    assert_eq!(approval_card["approval_request"]["reviewer"], "user");
    if updated {
        let mut replacement = message(&session, &fixture, &public_key(&transport), true)
            ["config_patch"]["mcps"][0].clone();
        replacement["tools"][0]["description"] = json!("Updated fixture declaration");
        replacement["tools"][0]["inputSchema"] = manifest_fixture::updated_schema();
        let admitted = post(&node_b, "/sessions/inputs/submit", &token, &json!({
            "session_id": session,
            "request_id": "update-manifest",
            "input": {"kind": "config_update"},
            "config_patch": {"mcps": [replacement]},
        }), 200);
        assert_eq!(admitted, json!({"request_id": "update-manifest", "status": "accepted"}));
        reject(&node_b, &token, &session, &approval_id);
        let second = fixture.model_request(2).await;
        assert_eq!(tools(&second), ["ListSubagents", MODEL_TOOL]);
        let description = second["tools"][1]["description"].as_str().unwrap();
        assert_eq!(
            description.strip_suffix("[HTTP MCP]").map(str::trim_end),
            Some("Updated fixture declaration"),
        );
        assert_eq!(second["tools"][1]["parameters"], manifest_fixture::updated_schema());
        fixture.release_turn();

        let parked = parked_after(&mut sql, &session, "approval.started", approval.seq).await;
        let next_approval = parked.iter().find(|fact| {
            fact.kind == "approval.started" && fact.content["call_id"] == UPDATED_CALL
        }).expect("the updated tool is awaiting approval");
        let next_block = next_approval.content["block_id"].as_str().unwrap();
        assert_eq!(next_approval.run_id.as_deref(), Some(original_run.as_str()));
        assert_ne!(next_block, approval_id);
        let mut deltas = parked.iter()
            .filter(|fact| fact.kind == "tools.resolved" && fact.seq > resolved.seq);
        let delta = deltas.next().expect("the catalogue delta is committed");
        assert!(deltas.next().is_none(), "exactly one catalogue delta");
        assert_eq!(delta.run_id.as_deref(), Some(original_run.as_str()));
        assert!(delta.seq < next_approval.seq);
        let node_b_pid = node_b.pid();
        node_b.stop();

        let node_c = launcher.launch();
        assert_ne!(node_c.pid(), node_b_pid);
        let context = post(&node_c, CONTEXT, &token, &target, 200);
        assert_eq!(context["projection_status"], "available");
        assert_eq!(context["wire"]["request"]["tools"], second["tools"]);
        let history = |seq| {
            let page = post(&node_c, JOURNAL, &token, &json!({
                "session_id": session, "agent_id": "m", "before_seq": seq + 1_i64, "limit": 1,
            }), 200);
            assert_eq!(page["items"][0]["seq"], seq);
            assert_eq!(page["items"][0]["run_id"], original_run);
            page["items"][0]["payload"].clone()
        };
        let original = history(resolved.seq);
        assert_eq!(original["mode"], "initial");
        assert_eq!(original["sources"][0]["tools"][0]["input_schema"], manifest_fixture::schema());
        let projected = history(delta.seq);
        assert_eq!(projected["mode"], "delta");
        let sources = projected["sources"].as_array().unwrap();
        assert_eq!(sources.len(), 2);
        let changed = sources.iter().find(|source| source["name"] == "fixture").unwrap();
        assert_eq!(changed["tools"][0]["input_schema"], manifest_fixture::updated_schema());
        assert!(sources.contains(&json!({"kind": "mcp", "name": "removed", "status": "removed"})));

        reject(&node_c, &token, &session, next_block);
        let resumed = fixture.model_request(3).await;
        assert_eq!(resumed["tools"], second["tools"]);
        fixture.release_turn();
        let ended = parked_at(&mut sql, &session, "run.ended").await;
        assert_eq!(once(&ended, "run.started").run_id.as_deref(), Some(original_run.as_str()));
        let terminal = once(&ended, "run.ended");
        assert_eq!(terminal.run_id.as_deref(), Some(original_run.as_str()));
        assert_eq!(terminal.content["outcome"], "completed");
        fixture.with(|observed| assert!(observed.methods.is_empty()));
        node_c.stop();
        return None;
    }
    let before = sql.facts(&session).await.len();
    let approved = post(
        &node_b,
        "/sessions/blocks/respond",
        &token,
        &json!({"session_id": session, "block_id": approval_id, "response":{"kind":"approval","decision":"approved"}}),
        200,
    );
    assert_eq!(approved, json!({"status":"recorded","block_id":approval_id}));
    if declared {
        let resumed = fixture.model_request(2).await;
        assert_eq!(resumed["tools"], initial["tools"]);
        let context = post(&node_b, CONTEXT, &token, &target, 200);
        assert_eq!(context["projection_status"], "available");
        assert_eq!(context["wire"]["request"]["tools"], initial["tools"]);
        let row = post(&node_b, JOURNAL, &token, &json!({
            "session_id":session, "agent_id":"m", "before_seq":resolved.seq + 1, "limit":1,
        }), 200);
        let source = &row["items"][0]["payload"]["sources"][0];
        assert_eq!(source["tools"][0]["input_schema"], manifest_fixture::schema());
        assert!(source.get("config_seq").is_none());
        fixture.with(|observed| {
            assert_eq!(observed.methods, ["initialize", "notifications/initialized", "tools/call"]);
            assert_eq!(observed.tool_params[0]["name"], TOOL);
            assert_eq!(observed.tool_params[0]["arguments"], approval.content["action"]["arguments"]);
        });
        fixture.release_turn();
        let ended = parked_at(&mut sql, &session, "run.ended").await;
        assert_eq!(once(&ended, "run.ended").content["outcome"], "completed");
        assert_eq!(once(&ended, "tool.dispatched").run_id.as_deref(), Some(original_run.as_str()));
        node_b.stop();
        return None;
    }
    let waiting_facts = parked_after(&mut sql, &session, "wait.started", history_end).await;
    let waiting = &waiting_facts[waiting_facts.partition_point(|fact| fact.seq <= history_end)..];
    for fact_kind in ["approval.ended", "tool.dispatched", "wait.started"] {
        assert_eq!(
            once(&waiting, fact_kind).run_id.as_deref(),
            Some(original_run.as_str()),
            "{fact_kind} must belong to the original Run"
        );
    }
    let dispatch = once(&waiting, "tool.dispatched");
    assert_eq!(dispatch.content, json!({"call_id":approval.content["call_id"],"block_id":approval_id}));
    assert_eq!(
        waiting
            .iter()
            .filter(|fact| fact.kind == "tool.dispatched" && fact.content["call_id"] == CALL)
            .count(),
        1,
        "the approved action is dispatched exactly once"
    );
    let wait = once(&waiting, "wait.started");
    assert_eq!(wait.content["awaiting"], "external_result");
    assert_eq!(wait.content["block"], manifest_fixture::block());
    let wait_id = wait.content["block_id"]
        .as_str()
        .expect("external wait block ID")
        .to_owned();
    assert!(
        sql.facts(&session).await.len() > before,
        "the takeover must commit new facts"
    );
    assert_eq!(fixture.discoveries(), 1, "node B must not rediscover the source");
    let node_b_pid = node_b.pid();
    fixture.with(|observed| {
        assert_eq!(observed.tool_params.len(), 1, "one tools/call so far");
        let sent = &observed.tool_params[0];
        assert_eq!(sent["name"], TOOL);
        assert_eq!(sent["arguments"], approval.content["action"]["arguments"]);
        assert_eq!(sent["_meta"]["run_id"], original_run);
        assert_eq!(sent["_meta"]["call_id"], CALL);
    });
    let history_path = "/sessions/timeline/read";
    let history_window = json!({"session_id": session, "agent_id": "m", "limit": 1});
    let baseline = sql.long_session_metrics().await;
    let waiting_page = post(&node_b, history_path, &token, &history_window, 200);
    let opening_children = waiting_page["snapshot"]["subagents"].as_array().unwrap();
    assert_cold_child_page(opening_children, first_cold_row);
    let child_after = waiting_page["subagents_after"].as_str().expect("the next child page");
    let (isolated_page, child_page_reads) = isolated_page.unwrap();
    let children = post(&node_b, SUBAGENTS, &token, &json!({
        "session_id": session, "after": child_after,
    }), 200);
    assert_eq!(children["items"], isolated_page["items"]);
    assert_cold_child_page(children["items"].as_array().unwrap(), first_cold_row + 64);
    assert!(children["after"].is_string());
    let before = waiting_page["before"].as_str().expect("the earlier Run is on the next page");
    let earlier_window = json!({"session_id": session, "agent_id": "m", "limit": 1, "before": before});
    let earlier_page = post(&node_b, history_path, &token, &earlier_window, 200);
    assert_eq!(earlier_page["before"], Value::Null);
    let earlier_items = earlier_page["items"].as_array().unwrap();
    let earlier_runs: Vec<_> = earlier_items.iter().filter(|item| item["kind"] == "run").collect();
    assert_eq!(earlier_runs.len(), 1);
    assert_eq!(earlier_runs[0]["run_id"], EARLIER_RUN);
    assert_eq!(earlier_runs[0]["outcome"], "completed");
    assert!(earlier_items.iter().any(|item| item["kind"] == "assistant_message"
        && item["run_id"] == EARLIER_RUN && item["text"] == EARLIER_ANSWER));
    let run_selection = json!({"session_id": session, "agent_id": "m", "run_id": original_run});
    let waiting_run = post(&node_b, history_path, &token, &run_selection, 200);
    assert_eq!(waiting_run["run"]["run_id"], original_run);
    let waiting_tool = waiting_run["items"].as_array().unwrap().iter()
        .find(|item| item["call_id"] == CALL)
        .expect("the original Run contains the pending tool card");
    assert_eq!(waiting_tool["wait_request"]["block_id"], wait_id);
    assert!(waiting_tool.get("wait_result").is_none());
    let before_process_page = sql.long_session_metrics().await;
    let waiting_directory = post(&node_b, DIRECTORY, &token, &directory_request, 200);
    let after_process_page = sql.long_session_metrics().await;
    let [registered] = waiting_directory["registered"]["entries"].as_array().unwrap().as_slice()
        else { panic!("expected one committed process registration") };
    assert_eq!(registered["process_id"], PROCESS);
    assert_eq!(registered["call_id"], PROCESS_EXECUTION);
    assert_eq!(registered["registered"], true);
    assert_cold_process_page(&waiting_directory["history"], HISTORY_END);
    let older_processes = post(&node_b, DIRECTORY, &token, &json!({
        "session_id": session, "before": waiting_directory["history"]["before"],
    }), 200);
    let after_older_processes = sql.long_session_metrics().await;
    assert_cold_process_page(&older_processes["page"], HISTORY_END - 64);
    node_b.ready(kind.name());
    node_b.stop();

    // ---- Stage 3: a third node takes the external Wait over and answers it.
    let mut node_c = launcher.launch();
    assert_ne!(node_c.pid(), node_a_pid);
    assert_ne!(node_c.pid(), node_b_pid, "node C is a third process");
    let timeline = post(&node_c, history_path, &token, &history_window, 200);
    assert_eq!(timeline, waiting_page);
    assert_eq!(post(&node_c, history_path, &token, &earlier_window, 200), earlier_page);
    assert_eq!(post(&node_c, history_path, &token, &run_selection, 200), waiting_run);
    let pending_block = timeline["snapshot"]["pending_blocks"]
        .as_array()
        .expect("the taking-over node exposes pending blocks")
        .iter()
        .find(|block| block["kind"] == "wait" && block["block_id"] == wait_id)
        .expect("the external wait is visible on the third node");
    assert_eq!(
        pending_block["run_id"], original_run,
        "the taking-over node sees the wait of the original Run"
    );
    assert_eq!(pending_block["call_id"], CALL);
    assert_eq!(timeline["snapshot"]["agents"][0]["run_id"], original_run);
    let client = reqwest::Client::new();
    let mut events = session_events::SessionEvents::subscribe(
        &client, &format!("http://{}", node_c.address), &token, &session,
        &timeline["observation_cursor"], BUDGET,
    ).await;
    assert_eq!(events.until(|event, _| event == "live_snapshot").await,
        (None, json!({"items":[]})));
    let mut process_events = http::Stream::subscribe(node_c.address, DIRECTORY_UPDATES, &token,
        &session, initial_directory["observation_cursor"].as_str().unwrap());
    let (event, registration) = process_events.next_update(Instant::now() + BUDGET,
        "process directory backfill while the original Run awaits an answer");
    assert_eq!(event, "changes");
    assert_eq!(registration["entries"], json!([registered]));
    assert_eq!(registration["observation_cursor"], waiting_directory["observation_cursor"]);
    assert_ne!(registration["observation_cursor"], initial_directory["observation_cursor"]);
    let process_resume = json!({
        "session_id": session, "observation_cursor": registration["observation_cursor"],
    });
    let settled = post(
        &node_c,
        "/sessions/blocks/respond",
        &token,
        &json!({
            "session_id": session, "block_id": wait_id,
            "response":{"kind":"tool_result","outcome":"resolved","content":ANSWER},
        }),
        200,
    );
    assert_eq!(settled, json!({"status":"recorded","block_id":wait_id}));
    let (answer_cursor, answer_update) = events.until(|event, data| {
        event == "update" && data["snapshot"]["pending_blocks"] == json!([])
    }).await;
    let answer_cursor = answer_cursor.expect("answer advances the committed observation cursor");
    assert_ne!(Some(answer_cursor.as_str()), timeline["observation_cursor"].as_str());
    assert_eq!(answer_update["snapshot"]["agents"][0]["run_id"], original_run);
    let expected_directory = json!({"entries": [], "observation_cursor": registration["observation_cursor"]});
    assert_eq!(post(&node_c, DIRECTORY, &token, &process_resume, 200), expected_directory);
    fixture.release_turn();
    let child_id = anywhere_engine_store::store::child_agent_id_for(&session, CHILD_CALL).unwrap();
    let child_open = post(&node_c, history_path, &token, &history_window, 200);
    assert_eq!(child_open["snapshot"]["agents"][0]["run_id"], original_run);
    fixture.model_request(3).await;
    fixture.release_turn();
    tokio::time::timeout(BUDGET, async {
        loop {
            if sql.lease(&session).await.1.is_none() {
                let detail = post(&node_c, history_path, &token, &run_selection, 200);
                assert_eq!(detail["run"]["run_id"], original_run);
                if detail["items"].as_array().unwrap().iter().any(|item| {
                    item["call_id"] == CHILD_WAIT && item["wait_request"]["awaiting"] == "inbox"
                        && item.get("wait_result").is_none()
                }) {
                    break;
                }
            }
            tokio::time::sleep(POLL).await;
        }
    }).await.expect("the original Run parks on the committed inbox wait");
    fixture.release_child();
    let (child_cursor, child_update) = events.until(|event, data| {
        event == "update" && data["subagent_changes"]["upsert"].as_array().is_some_and(|entries| {
            entries.iter().any(|entry| entry["agent_id"] == child_id && entry["result_preview"] == CHILD_RESULT)
        })
    }).await;
    let [child] = child_update["subagent_changes"]["upsert"].as_array().unwrap().as_slice()
        else { panic!("one child completion must produce one directory change") };
    assert_eq!(child["agent_id"], child_id);
    assert_eq!(child["last_outcome"], "completed");
    assert_eq!(child_update["subagent_changes"]["remove"], json!([]));
    let child_bytes = serde_json::to_vec(&child_update["subagent_changes"]).unwrap().len();
    let child_cursor = child_cursor.expect("the child completion advances the parent observation");
    assert_ne!(child_cursor, answer_cursor);
    assert_eq!(post(&node_c, DIRECTORY, &token, &process_resume, 200), expected_directory);
    let final_request = fixture.model_request(4).await;
    assert!(final_request["input"].as_array().unwrap().iter().any(|entry| {
        entry["role"] == "user" && entry["content"].as_str().is_some_and(|content| {
            content.starts_with("<system-reminder kind=\"subagent_result\"") && content.contains(CHILD_RESULT)
        })
    }), "the parent consumes the committed child result in the original Run");

    // Keep the original model turn and both subscriptions open while the
    // Device Runtime's terminal receipt commits without a Redis publication.
    let (directory_revision, original_process) = match kind {
        Kind::Postgres => {
            let config = scoped.config();
            let schema = config["config"]["schema"].as_str().unwrap();
            let store = anywhere_engine_store::providers::postgres::PostgresProvider::connect_dsn(
                &scoped.dsn, schema, std::num::NonZeroU32::MIN, BUDGET,
            ).await.unwrap();
            settle_registered_process(&store, &mut sql, &node_c, &token, &session, &history_window,
                &process_resume).await
        }
        Kind::Mysql => {
            let store = anywhere_engine_store::providers::mysql::MysqlProvider::connect_dsn(
                &scoped.dsn, std::num::NonZeroU32::MIN, BUDGET,
            ).await.unwrap();
            settle_registered_process(&store, &mut sql, &node_c, &token, &session, &history_window,
                &process_resume).await
        }
    };
    drop(process_events);
    let confirmed_process_cursor = registration["observation_cursor"].as_str().unwrap();
    let mut process_events = http::Stream::subscribe(
        node_c.address, DIRECTORY_UPDATES, &token, &session, confirmed_process_cursor,
    );
    let (event, process_update) = process_events.next_update(
        Instant::now() + BUDGET, "process settlement backfill during the original Run",
    );
    assert_eq!(event, "changes");
    let [process] = process_update["entries"].as_array().unwrap().as_slice()
        else { panic!("expected one process settlement") };
    assert_eq!(process["agent_id"], "m");
    assert_eq!(process["process_id"], PROCESS);
    assert_eq!(process["call_id"], PROCESS_EXECUTION);
    assert_eq!(process["registered"], false);
    assert_eq!(process["state"], "lost");
    assert_eq!(process["revision"], directory_revision);
    let directory = post(&node_c, DIRECTORY, &token, &directory_request, 200);
    assert_eq!(directory["registered"]["entries"], json!([]));
    let history = directory["history"]["entries"].as_array().unwrap();
    assert_eq!(history.len(), 64);
    assert_eq!(history.first(), Some(process));
    assert_eq!(history[1..], waiting_directory["history"]["entries"].as_array().unwrap()[..63]);
    assert_eq!(process_update["observation_cursor"], directory["observation_cursor"]);
    assert_ne!(process_update["observation_cursor"], confirmed_process_cursor);
    let process_bytes = serde_json::to_vec(&process_update).unwrap().len();
    let settled_process_resume = json!({
        "session_id": session, "observation_cursor": process_update["observation_cursor"],
    });
    let active = post(&node_c, history_path, &token, &history_window, 200);
    assert_eq!(active["snapshot"]["agents"][0]["run_id"], original_run);
    assert!(active["snapshot"]["queued_inputs"].as_array().unwrap().iter().any(|item| {
        item["kind"] == "background_process" && item["origin"]["call_id"] == PROCESS_EXECUTION
    }));

    fixture.release_turn();
    let (terminal_cursor, terminal_update) = events.until(|event, data| {
        event == "update" && data["snapshot"]["agents"][0]["last_completed"]["run_id"] == original_run
    }).await;
    let terminal_page = post(&node_c, history_path, &token, &history_window, 200);
    assert_eq!(terminal_cursor.as_deref(), terminal_page["observation_cursor"].as_str());
    assert_ne!(terminal_cursor.as_deref(), Some(child_cursor.as_str()));
    assert_ne!(terminal_cursor.as_deref(), active["observation_cursor"].as_str());
    let mut expected_terminal = terminal_page["snapshot"].clone();
    let terminal_children = expected_terminal["subagents"].as_array().unwrap();
    assert_eq!(terminal_children.len(), 64);
    assert_eq!(&terminal_children[0], child);
    assert_eq!(terminal_children[1..], opening_children[..63]);
    expected_terminal["subagents"] = json!([]);
    assert_eq!(terminal_update["snapshot"], expected_terminal);
    assert_eq!(post(&node_c, DIRECTORY, &token, &settled_process_resume, 200),
        json!({"entries": [], "observation_cursor": process_update["observation_cursor"]}));
    assert_eq!(post(&node_c, history_path, &token, &earlier_window, 200), earlier_page);
    let terminal_run = post(&node_c, history_path, &token, &run_selection, 200);
    assert_eq!(terminal_run["run"]["run_id"], original_run);
    assert_eq!(terminal_run["run"]["outcome"], "completed");
    let answered_tool = terminal_run["items"].as_array().unwrap().iter()
        .find(|item| item["item_id"] == waiting_tool["item_id"])
        .expect("the original tool card carries its answer");
    assert_eq!(answered_tool["wait_request"]["block_id"], wait_id);
    assert_eq!(answered_tool["wait_result"]["block_id"], wait_id);
    assert_eq!(answered_tool["wait_result"]["outcome"], "resolved");
    assert_eq!(answered_tool["message"]["content"], ANSWER);
    let context = post(&node_c, CONTEXT, &token, &target, 200);
    assert_eq!(context["projection_status"], "available");
    assert_eq!(context["wire"]["request"]["tools"], fixture.model_request(2).await["tools"]);
    assert!(sql.lease(&session).await.1.is_none(), "the original Run releases its lease");
    match kind {
        Kind::Postgres => {
            let config = scoped.config();
            let schema = config["config"]["schema"].as_str().unwrap();
            let store = anywhere_engine_store::providers::postgres::PostgresProvider::connect_dsn(
                &scoped.dsn, schema, std::num::NonZeroU32::MIN, BUDGET,
            ).await.unwrap();
            restart_process(&store, &session, &fixture.model_url(), original_process, &node_c,
                &token, &settled_process_resume).await;
        }
        Kind::Mysql => {
            let store = anywhere_engine_store::providers::mysql::MysqlProvider::connect_dsn(
                &scoped.dsn, std::num::NonZeroU32::MIN, BUDGET,
            ).await.unwrap();
            restart_process(&store, &session, &fixture.model_url(), original_process, &node_c,
                &token, &settled_process_resume).await;
        }
    }
    drop(process_events);
    drop(events);
    let measured = sql.long_session_metrics().await;
    assert_eq!(measured.journal_reads, baseline.journal_reads,
        "the same-session observation and execution window must not read the journal");
    assert_eq!(measured.process_directory_writes - baseline.process_directory_writes, 2,
        "only the successful settlement and replacement registration change the directory");
    assert!(measured.process_directory_reads > baseline.process_directory_reads);
    assert!(measured.agent_directory_reads > baseline.agent_directory_reads);
    assert!(measured.agent_directory_writes > baseline.agent_directory_writes);
    let sample = HistorySample {
        process_page_reads: [
            after_process_page.process_directory_reads - before_process_page.process_directory_reads,
            after_older_processes.process_directory_reads - after_process_page.process_directory_reads,
        ],
        child_page_reads,
        process_bytes,
        child_bytes,
    };
    eprintln!("{} same-session business window, {} cold rows per directory: process page reads={:?}, child page reads={}, process reads={}, process writes=2, agent reads={}, agent writes={}, child change bytes={}, process change bytes={}",
        kind.name(), HISTORY_END - first_cold_row + 1, sample.process_page_reads, sample.child_page_reads,
        measured.process_directory_reads - baseline.process_directory_reads,
        measured.agent_directory_reads - baseline.agent_directory_reads,
        measured.agent_directory_writes - baseline.agent_directory_writes, child_bytes, process_bytes);
    let debug = post(&node_c, JOURNAL, &token, &json!({
        "session_id": session, "agent_id": "m", "limit": 1,
    }), 200);
    assert_eq!(debug["items"].as_array().unwrap().len(), 1);
    assert!(sql.long_session_metrics().await.journal_reads > measured.journal_reads,
        "the same counter detects the dedicated Debug read");
    let facts = parked_after(&mut sql, &session, "run.ended", history_end).await;
    let restart_start = facts.iter().find(|fact| {
        fact.kind == "run.started" && fact.run_id.as_deref() == Some(RESTART_RUN)
    }).expect("the explicit process restart opens a new Run").seq;
    let ended = &facts[facts.partition_point(|fact| fact.seq <= history_end)
        ..facts.partition_point(|fact| fact.seq < restart_start)];
    let inbox_block = ended.iter().find(|fact| {
        fact.kind == "wait.started" && fact.content["call_id"] == CHILD_WAIT
    }).expect("the original Run recorded the inbox wait");
    assert_eq!(inbox_block.run_id.as_deref(), Some(original_run.as_str()));
    assert_eq!(inbox_block.content["awaiting"], "inbox");
    let external_fact = |kind| {
        let mut records = ended.iter().filter(|fact| fact.kind == kind && fact.content["call_id"] == CALL);
        let first = records.next().expect("the original external tool fact");
        assert!(records.next().is_none(), "duplicate external tool fact {kind}");
        first
    };
    for fact in [
        once(&ended, "run.started"),
        once(&ended, "approval.ended"),
        external_fact("tool.dispatched"),
        external_fact("wait.started"),
        external_fact("wait.ended"),
        external_fact("tool.ended"),
        once(&ended, "run.ended"),
    ] {
        assert_eq!(
            fact.run_id.as_deref(),
            Some(original_run.as_str()),
            "{} must stay in the original Run",
            fact.kind
        );
    }
    let terminal = once(&ended, "run.ended");
    assert_eq!(terminal.content["outcome"], "completed");
    assert_eq!(external_fact("wait.ended").content["outcome"], "resolved");
    assert_eq!(
        external_fact("tool.ended").content["message"]["content"],
        ANSWER,
        "the external answer reaches the tool result unchanged"
    );
    assert_eq!(
        ended
            .iter()
            .filter(|fact| fact.kind == "run.started")
            .count(),
        1,
        "the Run is never replaced"
    );
    let child_facts = sql.agent_facts(&session, &child_id).await;
    assert_eq!(once(&child_facts, "run.ended").content["outcome"], "completed");
    let mut session_positions: Vec<_> = facts.iter().chain(&child_facts).map(|fact| fact.seq).collect();
    session_positions.sort_unstable();
    let last = cold_history_head + i64::try_from(session_positions.len() - 1).unwrap();
    assert!(session_positions.iter().copied().eq(
        std::iter::once(1).chain(cold_history_head + 1..=last),
    ), "the creation occupies position 1 and the real Runs write dense positions after the seeded history");
    assert!(sql.lease(&session).await.1.is_none(), "lease released at end");

    // The resumed request must carry the identical committed catalogue.
    let resumed = fixture.model_request(2).await;
    assert_eq!(
        resumed["tools"], initial["tools"],
        "ordered tool declarations and parameter schemas come from the committed manifest"
    );
    assert!(
        resumed["input"]
            .as_array()
            .expect("model input")
            .iter()
            .any(|entry| entry["type"] == "function_call_output"
                && entry["call_id"] == CALL
                && entry["output"].as_str().unwrap().split_once('>').unwrap().1 == format!("{ANSWER}</tool-result>")),
        "the tool result of the original call reaches the model"
    );
    // The committed batch is read back through the ordinary journal on the node
    // that never discovered the source. `before_seq` is an exclusive upper bound,
    // so `seq + 1` with `limit: 1` addresses exactly the committed row.
    let page = post(&node_c, JOURNAL, &token, &target, 200);
    assert_eq!(page["session_id"], session);
    assert_eq!(page["agent_id"], "m");
    let resolved_row = page["items"]
        .as_array()
        .expect("journal items")
        .iter()
        .find(|row| row["type"] == "tools.resolved")
        .expect("public tools.resolved row");
    let resolved_seq = resolved_row["seq"].as_i64().expect("tools.resolved seq");
    assert_eq!(resolved_row["run_id"], original_run);
    let single = post(
        &node_c,
        JOURNAL,
        &token,
        &json!({"session_id": session, "agent_id": "m", "before_seq": resolved_seq + 1, "limit": 1}),
        200,
    );
    assert_eq!(single["session_id"], session);
    assert_eq!(single["agent_id"], "m");
    let items = single["items"].as_array().expect("narrow journal window");
    assert_eq!(items.len(), 1, "limit: 1 window holds exactly the addressed row");
    assert_eq!(items[0]["seq"], resolved_seq);
    assert_eq!(items[0]["type"], "tools.resolved");
    assert_eq!(items[0]["run_id"], original_run);
    assert_eq!(
        items[0]["payload"],
        json!({
            "mode": "initial",
            "sources": [{
                "name": "fixture",
                "kind": "mcp",
                "status": "ok",
                "tools": [{
                    "name": "fixture.choose_fixture_value",
                    "title": "Fixture selection",
                    "description": "Get a fixture selection",
                    "read_only": true,
                    "input_schema": manifest_fixture::schema(),
                }],
            }],
        }),
        "the journal row carries the complete discovered declaration and nothing adapter-private"
    );
    // A window strictly below the row does not include it: `seq` is the address,
    // and paging is the only way a caller reaches a committed row.
    let below = post(
        &node_c,
        JOURNAL,
        &token,
        &json!({"session_id": session, "agent_id": "m", "before_seq": resolved_seq, "limit": 1}),
        200,
    );
    let below_items = below["items"].as_array().expect("journal items");
    assert_eq!(below_items.len(), 1, "tools.resolved is not the first journal row");
    assert_eq!(below_items[0]["seq"].as_i64().unwrap() + 1, resolved_seq);
    assert_ne!(below_items[0]["type"], "tools.resolved");
    let tail = post(
        &node_c,
        JOURNAL,
        &token,
        &json!({"session_id": session, "agent_id": "m", "before_seq": 1, "limit": 1}),
        200,
    );
    assert_eq!(tail["items"], json!([]));
    assert_eq!(tail["page"], json!({"has_more": false, "next_before_seq": null}));

    fixture.with(|observed| {
        assert_eq!(
            observed
                .methods
                .iter()
                .filter(|method| method.as_str() == "tools/list")
                .count(),
            2,
            "tools/list runs once for the parent Run and once for the child's inherited source"
        );
        assert_eq!(observed.tool_params.len(), 1, "tools/call runs exactly once");
        assert_eq!(observed.models.len(), 4);
        assert_eq!(observed.children.len(), 1);
    });
    assert!(redis.key_count().await > 0, "nodes used the isolated Redis DB");
    node_c.ready(kind.name());
    node_c.stop();
    Some(sample)
}

fn assert_cold_child_page(items: &[Value], first: i32) {
    assert_eq!(items.len(), 64);
    for (item, id) in items.iter().zip(first..) {
        assert_eq!(item["agent_id"], format!("seed-child-{id:04}"));
        assert_eq!(item["last_outcome"], "completed");
    }
}

fn assert_cold_process_page(page: &Value, newest: i32) {
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 64);
    assert!(page["before"].is_string());
    for (entry, id) in entries.iter().zip((newest - 63..=newest).rev()) {
        assert_eq!(entry["call_id"], format!("history-{id:04}"));
        assert_eq!(entry["registered"], false);
        assert_eq!(entry["state"], "completed");
    }
}

async fn settle_registered_process(
    store: &impl BackgroundProcessStore,
    sql: &mut Observer,
    observer: &Node,
    token: &str,
    session: &str,
    history_window: &Value,
    resume: &Value,
) -> (i64, BackgroundProcessIdentity) {
    let key = BackgroundProcessKey {
        product_id: PRODUCT.into(), session_id: session.into(), agent_id: "m".into(),
        process_id: PROCESS.into(),
    };
    let identity = store.background_process(&key).await.unwrap().unwrap().identity;
    assert_eq!(identity.call_id, PROCESS_EXECUTION);
    let directory_request = json!({"session_id": session});
    let timeline = post(observer, "/sessions/timeline/read", token, history_window, 200);
    let directory = post(observer, DIRECTORY, token, &directory_request, 200);
    assert_eq!(directory["observation_cursor"], resume["observation_cursor"]);
    sql.reject_process_directory_updates(true).await;
    let rejected = store
        .settle_background_process(original_process_receipt(&identity), RunWriteGuard::unrestricted())
        .await;
    sql.reject_process_directory_updates(false).await;
    assert!(rejected.is_err(), "the directory's last write fails inside the settlement transaction");
    assert_eq!(post(observer, "/sessions/timeline/read", token, history_window, 200), timeline);
    assert_eq!(post(observer, DIRECTORY, token, &directory_request, 200), directory);
    assert_eq!(post(observer, DIRECTORY, token, resume, 200), json!({
        "entries": [], "observation_cursor": resume["observation_cursor"],
    }));

    let BackgroundSettlementOutcome::Settled { directory_revision, wake: None, .. } = store
        .settle_background_process(original_process_receipt(&identity), RunWriteGuard::unrestricted())
        .await.unwrap()
        else { panic!("expected a committed Runtime retirement without waking a new Run") };
    (directory_revision, identity)
}

fn original_process_receipt(identity: &BackgroundProcessIdentity) -> BackgroundProcessSettlement {
    let observation = BackgroundProcessObservation {
        process_id: identity.key.process_id.clone(),
        stable_device_id: identity.stable_device_id.clone().expect("the registered Device"),
        runtime_instance_id: identity.runtime_instance_id.clone().expect("the registered Runtime"),
    };
    BackgroundProcessSettlement {
        expected: identity.clone(),
        terminal: BackgroundProcessTerminal::RuntimeEnded(observation),
        body: "The original Device Runtime has ended".into(),
    }
}

async fn restart_process<S>(
    store: &S,
    session: &str,
    model_url: &str,
    original: BackgroundProcessIdentity,
    observer: &Node,
    token: &str,
    settled: &Value,
)
where
    S: ScheduledAdmissionStore + LeaseStore + RunIntakeStore + RunCommitStore
        + BackgroundProcessStore + ProcessReadStore,
{
    // Claim first so the live observer's scheduler cannot take the fixture input.
    let lease = store.acquire_lease(session, "m", "manifest-restart-fixture")
        .await.unwrap().unwrap().token;
    admit_fixture_input(store, session, model_url, RESTART_RUN, "Restart the background process").await;
    let opened = store.open_run(session, "m", RESTART_RUN, &lease).await.unwrap().unwrap();
    assert_eq!(opened.run_id, RESTART_RUN);
    let rows = launch_rows("restart-process", PROCESS_RESTART, RESTART_LOG, "Restarted background process");
    let batch = RunCommit {
        product_id: PRODUCT, session_id: session, agent_id: "m", run_id: RESTART_RUN,
        lease: &lease, expected: opened.snapshot.version, rows: &rows,
    };
    let RunCommitOutcome::Committed { previous, version, delta, .. } = store.commit_run(batch).await.unwrap()
        else { panic!("the replacement registration must commit") };
    finish_fixture_run(store, batch, version, "Restarted the background process").await;
    let update = post(observer, DIRECTORY, token, settled, 200);
    let [replacement] = update["entries"].as_array().unwrap().as_slice()
        else { panic!("expected one replacement process registration") };
    assert_eq!(replacement["agent_id"], "m");
    assert_eq!(replacement["process_id"], PROCESS);
    assert_eq!(replacement["call_id"], PROCESS_RESTART);
    assert_eq!(replacement["registered"], true);
    assert_eq!(replacement["revision"].as_i64(), delta.process_directory_revision);
    assert_ne!(update["observation_cursor"], settled["observation_cursor"]);

    // Discard the first submission outcome as a client would after a lost reply.
    // The old credential has already been released by the terminal commit.
    let RunCommitOutcome::AlreadyCommitted { receipt } = store.commit_run(batch).await.unwrap()
        else { panic!("replaying the original registration must confirm it") };
    assert_eq!(receipt, ReplayReceipt {
        version,
        first_seq: delta.first_seq,
        preceding: std::num::NonZeroU64::new(previous.journal_seq),
    });
    let auth = ObserveAuthorization::Request(fixture_product());
    let log = store.process_log_source(auth, &original.key, Some(PROCESS_EXECUTION))
        .await.unwrap().expect("the original launch retains a log source");
    assert_eq!(log.identity, original);
    assert_eq!(log.log_path.as_deref(), Some(PROCESS_LOG));
    assert!(log.handle_replaced);
    let new_log = store.process_log_source(auth, &original.key, Some(PROCESS_RESTART))
        .await.unwrap().expect("the replacement launch has its own log source");
    assert_eq!(new_log.identity.call_id, PROCESS_RESTART);
    assert_eq!(new_log.log_path.as_deref(), Some(RESTART_LOG));
    assert!(!new_log.handle_replaced);
    assert_eq!(store.settle_background_process(original_process_receipt(&original),
        RunWriteGuard::unrestricted()).await.unwrap(), BackgroundSettlementOutcome::Ignored);
    let cursor = &update["observation_cursor"];
    assert_eq!(post(observer, DIRECTORY, token, &json!({
        "session_id": session, "observation_cursor": cursor,
    }), 200), json!({"entries": [], "observation_cursor": cursor}));
    let reopened = post(observer, DIRECTORY, token, &json!({"session_id": session}), 200);
    assert_eq!(reopened["registered"]["entries"], json!([replacement]));
    assert_eq!(reopened["history"]["entries"][0]["call_id"], PROCESS_EXECUTION);
}

fn fixture_product() -> ProductSource<'static> {
    ProductSource {
        product_id: PRODUCT, product_auth_version: 1, product_key_version: 1, expires_at: f64::MAX,
    }
}

async fn admit_fixture_input(
    store: &impl ScheduledAdmissionStore,
    session: &str,
    model_url: &str,
    request_id: &str,
    body: &str,
) {
    let config = json!({
        "agent": {"model_policy": {"model_id": "fixture"}, "tools": []},
        "models": [{"id": "fixture", "name": "fixture", "provider": "openai-responses",
                    "base_url": model_url}],
        "permission": {"preset": "readonly"},
    });
    store.submit_pending_message(PreparedUserMessage {
        product: fixture_product(),
        session_id: session, agent_id: "m", request_id,
        title: None, body, config: config.as_object().unwrap(), metadata: None,
    }).await.unwrap();
}

async fn commit_earlier_run<S>(store: &S, session: &str, model_url: &str) -> i64
where
    S: ScheduledAdmissionStore + LeaseStore + RunIntakeStore + RunCommitStore,
{
    admit_fixture_input(store, session, model_url, "manifest-history-input", "Earlier history").await;
    let lease = store.acquire_lease(session, "m", "manifest-history-fixture")
        .await.unwrap().unwrap().token;
    let opened = store.open_run(session, "m", EARLIER_RUN, &lease).await.unwrap().unwrap();
    let rows = launch_rows("history-process", PROCESS_EXECUTION, PROCESS_LOG, "Background process from the earlier Run");
    let original = RunCommit {
        product_id: PRODUCT, session_id: session, agent_id: "m", run_id: EARLIER_RUN,
        lease: &lease, expected: opened.snapshot.version, rows: &rows,
    };
    let RunCommitOutcome::Committed { version, .. } = store.commit_run(original).await.unwrap()
        else { panic!("expected a committed process registration") };
    finish_fixture_run(store, original, version, EARLIER_ANSWER).await.journal_seq.try_into().unwrap()
}

fn launch_rows(prefix: &str, execution: &str, log_path: &str, note: &str) -> [RunCommitRow; 5] {
    use anywhere_engine_core::{AssistantMessage, Message, ToolCall, ToolMessage, ToolStatus};
    use anywhere_engine_runtime::message_codec::encode_message;

    let call = ToolCall { id: format!("{prefix}-start"), name: "Bash".into(), ..ToolCall::default() };
    let dispatch = encode_message(&Message::Assistant(AssistantMessage {
        tool_calls: vec![call.clone()],
        ..AssistantMessage::default()
    })).unwrap();
    let result = encode_message(&Message::Tool(ToolMessage::new(
        &call, "Background process started", ToolStatus::Completed,
    ))).unwrap();
    [
        (RunRowKind::StepStarted, "step", json!({})),
        (RunRowKind::ModelCall, "model", json!({
            "outcome": "completed", "attempts": 1, "retries": [], "message": dispatch,
        })),
        (RunRowKind::ToolDispatched, "dispatch", json!({
            "call_id": call.id, "arguments": {}, "allow_basis": {"kind": "fixture"},
        })),
        (RunRowKind::ToolEnded, "result", json!({
            "call_id": call.id, "outcome": "completed", "message": result,
            "background_process": {
                "process_id": PROCESS, "execution_call_id": execution,
                "workspace": "history-workspace", "device_id": "history-device",
                "stable_device_id": "history-device-stable", "runtime_instance_id": "history-device-runtime",
                "note": note, "reason": "inbox", "log_path": log_path,
            },
        })),
        (RunRowKind::StepEnded, "step-end", json!({"outcome": "completed"})),
    ].map(|(kind, source_key, content)| RunCommitRow {
        kind, source_key: format!("{prefix}-{source_key}"), content: content.as_object().unwrap().clone(),
    })
}

async fn finish_fixture_run(
    store: &impl RunCommitStore,
    launch: RunCommit<'_>,
    version: anywhere_engine_store::store::RunVersion,
    answer: &str,
) -> anywhere_engine_store::store::RunVersion {
    use anywhere_engine_core::{AssistantMessage, Message};
    use anywhere_engine_runtime::message_codec::encode_message;

    let answer = encode_message(&Message::Assistant(AssistantMessage {
        content: answer.into(), ..AssistantMessage::default()
    })).unwrap();
    let rows = [
        (RunRowKind::StepStarted, "step", json!({})),
        (RunRowKind::ModelCall, "model", json!({
            "outcome": "completed", "attempts": 1, "retries": [],
            "message": answer,
        })),
        (RunRowKind::StepEnded, "step-end", json!({"outcome": "completed"})),
        (RunRowKind::RunEnded, "end", json!({
            "outcome": "completed",
            "stop_reason": {"kind": "model_completed", "text": "Fixture completed"},
        })),
    ].map(|(kind, source_key, content)| RunCommitRow {
        kind, source_key: format!("{}-{source_key}", launch.run_id),
        content: content.as_object().unwrap().clone(),
    });
    let RunCommitOutcome::Committed { version, .. } = store.commit_run(RunCommit {
        expected: version, rows: &rows, ..launch
    }).await.unwrap() else { panic!("expected a committed history Run") };
    version
}

fn message(session: &str, fixture: &manifest_fixture::Fixture, transport_key: &str, declared: bool) -> Value {
    let mut message = json!({
        "session_id": session, "request_id": "manifest-run",
        "input": {"kind": "message", "text": "Select a fixture value."},
        "config": {
            "agent": {
                "model_policy": {"model_id": "fixture"},
                "tools": ["ListSubagents"],
            },
            "models": [{
                "id": "fixture", "provider": "openai-responses", "name": "fixture",
                "base_url": fixture.model_url(), "max_retries": 0,
                "context_window_tokens": 32768, "max_tokens": 1024,
                "input_types": ["text/plain"],
            }],
            "permission": {"preset": "full_ask", "rules": [
                {"tools": "fixture.choose_fixture_value", "decision": "ask", "reason": "Fixture approval"}
            ]},
            "mcps": [{
                "name": "fixture", "transport": "http", "url": fixture.mcp_url(),
                "headers": {"Authorization": fixture.sealed_authorization(transport_key)},
            }],
        },
    });
    if declared {
        let mut config = message.as_object_mut().unwrap().remove("config").unwrap();
        config["permission"]["description"] = json!("Fixture permission for approval");
        config["permission"]["presence"] = json!("attended");
        config["permission"]["attitude"] = json!("cautious");
        config["permission"]["paths"] = json!({"write":{"allow":[],"deny":[]},"read":{"deny":[]}});
        config["mcps"][0]["tools"] = json!([{
            "name":TOOL, "title":"Fixture selection", "description":"Get a fixture selection",
            "inputSchema":manifest_fixture::schema(), "annotations":{"readOnlyHint":true},
        }]);
        message["config_patch"] = config;
    } else {
        message["config"]["agent"]["tools"] = json!(["WaitMailbox", "DispatchSubagent", "ListSubagents"]);
        message["config"]["models"].as_array_mut().unwrap().push(json!({
            "id": CHILD_MODEL, "provider": "openai-responses", "name": CHILD_MODEL,
            "base_url": fixture.model_url(), "max_retries": 0, "context_window_tokens": 32768,
        }));
        message["config"]["subagents"] = json!([{
            "name": "review", "description": "Review the completed selection",
            "model_policy": {"model_id": CHILD_MODEL},
        }]);
    }
    message
}

/// Wait until `kind` is committed for this session and the node has released
/// its lease. The parked state is the durable fact; a still-held lease means the
/// node has not finished suspending yet.
async fn parked_at(sql: &mut Observer, session: &str, kind: &str) -> Vec<Fact> {
    parked_after(sql, session, kind, 0).await
}

async fn parked_after(sql: &mut Observer, session: &str, kind: &str, after: i64) -> Vec<Fact> {
    let deadline = Instant::now() + BUDGET;
    loop {
        let rows = sql.facts(session).await;
        let seen = rows.iter().any(|row| row.kind == kind && row.seq > after);
        let (_, lease) = sql.lease(session).await;
        if seen && lease.is_none() {
            return rows;
        }
        assert!(
            kind == "run.ended" || !rows.iter().any(|row| row.kind == "run.ended" && row.seq > after),
            "the Run ended before {kind}"
        );
        if Instant::now() >= deadline {
            let committed: Vec<_> = rows.iter().filter(|row| row.seq > after)
                .map(|row| (row.seq, row.kind.as_str(), row.run_id.as_deref())).collect();
            panic!("deadline waiting for committed {kind} and lease release: lease={}, facts={committed:?}",
                lease.is_some());
        }
        tokio::time::sleep(POLL).await;
    }
}

fn reject(node: &Node, token: &str, session: &str, block: &str) {
    let receipt = post(node, "/sessions/blocks/respond", token, &json!({
        "session_id": session,
        "block_id": block,
        "response": {"kind": "approval", "decision": "rejected"},
    }), 200);
    assert_eq!(receipt, json!({"status": "recorded", "block_id": block}));
}

fn wait<T>(label: &str, budget: Duration, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + budget;
    loop {
        if let Some(value) = probe() {
            return value;
        }
        assert!(Instant::now() < deadline, "deadline waiting for {label}");
        std::thread::park_timeout(POLL);
    }
}

fn once<'a>(rows: &'a [Fact], kind: &str) -> &'a Fact {
    let mut matching = rows.iter().filter(|fact| fact.kind == kind);
    let first = matching.next().unwrap_or_else(|| panic!("no committed {kind}"));
    assert!(matching.next().is_none(), "duplicate committed {kind}");
    first
}

fn tools(request: &Value) -> Vec<&str> {
    request["tools"]
        .as_array()
        .expect("model request tools")
        .iter()
        .map(|entry| entry["name"].as_str().expect("tool name"))
        .collect()
}

fn post(node: &Node, path: &str, jwt: &str, body: &Value, status: u16) -> Value {
    http::request(node.address, "POST", path, Some(jwt), Some(body), status)
}

fn public_key(private: &RsaPrivateKey) -> String {
    private
        .to_public_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap()
}

fn jwt(signer: &SigningKey<Sha256>, product: &str, key_version: u8) -> String {
    let issued = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs() - 1;
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims = URL_SAFE_NO_PAD.encode(
        json!({
            "iss": product, "aud": "anywhere-engine", "iat": issued, "exp": issued + 240,
            "product_auth_version": "1", "product_key_version": key_version.to_string(),
        })
        .to_string(),
    );
    let data = format!("{header}.{claims}");
    format!(
        "{data}.{}",
        URL_SAFE_NO_PAD.encode(signer.sign(data.as_bytes()).to_bytes())
    )
}
