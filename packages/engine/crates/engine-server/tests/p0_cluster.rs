//! Exact terminal fault cuts on both cloud backends, using the same-generation
//! HTTP endpoints and a private SQL namespace and Redis logical database per case.
//!
//! Before commit, an independent SQL reader verifies that the closing batch is
//! invisible. An independent node serves the same public timeline and cursor
//! during the cut and after the writer exits. It then waits for the database
//! clock to reach lease expiry and resumes the original Run.
//!
//! After commit and before publication, the SQL reader sees the durable ending.
//! A different node serves that ending when the client reconnects with its saved
//! cursor. The fixture checks that the model was called once.
//!
//! The before-commit scenario additionally requires a stale-credential rerun.
//! The after-commit scenario also requires a surviving subscription and an exact
//! Store replay. Those steps are outside these cases.

#![cfg(feature = "database-contract-tests")]
#![cfg(feature = "exact-fault-hooks")]

#[path = "cluster_support/db.rs"]
mod db;
#[path = "cluster_support/http.rs"]
mod http;
#[path = "cluster_support/process.rs"]
mod process;
#[path = "cluster_support/redis.rs"]
mod redis;
#[path = "engine_fixture_support/session_events.rs"]
mod session_events;
#[path = "p0_cluster_support/mod.rs"]
mod support;

use std::{
    io::{BufRead, Write},
    net::SocketAddr,
    os::unix::fs::OpenOptionsExt,
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rand::rngs::OsRng;
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM};
use rsa::{Oaep, RsaPrivateKey, RsaPublicKey};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use db::{Database, Kind};
use redis::Redis;
use support::{Cut, FaultGate, Launcher, PRODUCT};

const POLL: Duration = Duration::from_millis(100);
const BUDGET: Duration = Duration::from_secs(15);
/// The Mock holds the terminal frame; the hook park is bounded by
/// `support::HOOK_WAIT_SECS`, so give arrival slack beyond one lease term.
const ARRIVAL_BUDGET: Duration = Duration::from_secs(40);
/// Scenario step 3's bound: catch-up needs two consecutive watermark polls
/// (`WATERMARK_INTERVAL` = 15s each in `realtime/stream.rs`) behind, plus slack.
const RECONCILE_BUDGET: Duration = Duration::from_secs(45);
const MODEL_TEXT: &str = "Hello, how can I help you?";
const NEXT_CREATE: &str = "/sessions/create";
const NEXT_SUBMIT: &str = "/sessions/inputs/submit";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_kill_after_commit_before_publish_keeps_the_one_official_result() {
    run(Kind::Postgres, Case::BeforePublish).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_kill_after_commit_before_publish_keeps_the_one_official_result() {
    run(Kind::Mysql, Case::BeforePublish).await;
}

/// Scenario step 3 of `p0-terminal-after-commit-notification-loss` on the
/// cluster, as a separate run: the SSE connection stays alive across the kill
/// of the writer, the client has confirmed the `update` just before the close,
/// only the closing notification is lost, and afterwards nothing updates the
/// session. The live stream's bounded watermark reconciliation must deliver
/// the closing `update` from the committed view without a notification, and
/// never move backwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_live_stream_makes_up_the_lost_closing_notification() {
    run(Kind::Postgres, Case::BeforePublishAlive).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_live_stream_makes_up_the_lost_closing_notification() {
    run(Kind::Mysql, Case::BeforePublishAlive).await;
}

/// Independent experiment, **not** bound to
/// `p0-terminal-before-commit-takeover`: that scenario also requires a
/// controlled replay with expired and rotated credentials, which this does not
/// do. What this proves on the cluster is the cut itself and the cloud
/// takeover timeline: the engine parks after the final write and lease
/// re-check and before `COMMIT`; nothing of the close is visible outside the
/// open transaction; SIGKILL discards the batch; the committed lease outlives
/// the crash and the cluster takes over only once the database clock passes
/// its expiry (L-11); the takeover resumes the *same* Run, re-asks the model
/// once, and that reply becomes the one official result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_kill_before_commit_takeover_resumes_the_same_run_after_expiry() {
    run(Kind::Postgres, Case::BeforeCommit).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_kill_before_commit_takeover_resumes_the_same_run_after_expiry() {
    run(Kind::Mysql, Case::BeforeCommit).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_kill_before_combined_dispatch_reasks_and_runs_the_tool_once() {
    run(Kind::Postgres, Case::CombinedBefore).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_kill_before_combined_dispatch_reasks_and_runs_the_tool_once() {
    run(Kind::Mysql, Case::CombinedBefore).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_kill_after_combined_dispatch_does_not_resend_the_tool() {
    run(Kind::Postgres, Case::CombinedAfter).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_kill_after_combined_dispatch_does_not_resend_the_tool() {
    run(Kind::Mysql, Case::CombinedAfter).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_kill_before_release_reasks_once_and_suspends_once() {
    run(Kind::Postgres, Case::ReleaseBefore).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_kill_before_release_reasks_once_and_suspends_once() {
    run(Kind::Mysql, Case::ReleaseBefore).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_kill_after_release_wakes_without_reasking_the_step() {
    run(Kind::Postgres, Case::ReleaseAfter).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_kill_after_release_wakes_without_reasking_the_step() {
    run(Kind::Mysql, Case::ReleaseAfter).await;
}

async fn run(kind: Kind, case: Case) {
    assert!(
        cfg!(target_os = "macos"),
        "cluster process contract requires macOS sandbox-exec"
    );
    // ---- S0: the fixture's own preconditions.
    let root = tempfile::tempdir().unwrap();
    process::red_probe(root.path());
    // The exact-fault runner bases its logical databases at 11 on a private
    // instance sized for the whole suite: 11-14 for the first kill families,
    // 15-16 for the live-stream pair, and 17-24 for the combined-dispatch and
    // release families. Each case needs its own because a killed writer can
    // leave keys behind.
    let redis = Redis::empty(redis_slot(kind, case)).await;
    let database = Database::provision(kind).await;
    let scoped = database.scoped.clone();
    // Cleanup is outside the spawned task so an assertion still drops the owned SQL
    // namespace after the children and the scoped observer have all exited.
    let root_path = root.path().to_path_buf();
    let result = tokio::spawn(async move {
        match case {
            Case::BeforePublish => before_publish(kind, scoped, redis, &root_path).await,
            Case::BeforePublishAlive => before_publish_alive(kind, scoped, redis, &root_path).await,
            Case::BeforeCommit => before_commit(kind, scoped, redis, &root_path).await,
            Case::CombinedBefore => {
                dispatch_cut(kind, scoped, redis, &root_path, Cut::BeforeCombinedCommit).await
            }
            Case::CombinedAfter => {
                dispatch_cut(kind, scoped, redis, &root_path, Cut::BeforeCombinedPublish).await
            }
            Case::ReleaseBefore => {
                release_cut(kind, scoped, redis, &root_path, Cut::BeforeReleaseCommit).await
            }
            Case::ReleaseAfter => {
                release_cut(kind, scoped, redis, &root_path, Cut::BeforeReleasePublish).await
            }
        }
    })
    .await;
    database.clean().await;
    result.unwrap();
}

async fn before_publish(kind: Kind, scoped: db::Scoped, redis: Redis, root: &Path) {
    let mut sql = scoped.observe().await;
    let product = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    scoped
        .seed_product(PRODUCT, &support::public_key(&product))
        .await;
    let transport = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let launcher = Launcher::new(root, kind.name(), &scoped, &redis, &transport);
    let token = support::jwt(&support::signer(&product), PRODUCT);
    let mock = Mock::start(root);
    let client = reqwest::Client::builder().pool_max_idle_per_host(0).build().unwrap();

    // ---- S1: real next-generation creation. One node creates the session and
    // is then stopped, so the gated writer is a fresh process whose `target`
    // can name the session before it starts.
    let mut creator = launcher.launch();
    let created = support::post(
        &creator,
        NEXT_CREATE,
        &token,
        &json!({"request_id": "p0-next-create"}),
        200,
    );
    assert_eq!(created["status"], "created");
    assert_eq!(created["main_agent_id"], "m");
    let session = created["session_id"]
        .as_str()
        .expect("created session ID")
        .to_owned();
    creator.ready(kind.name());
    creator.stop();

    // ---- S2: the gated writer is the only node online while the Run is open.
    // An online replica's patrol races the writer for the lease and can close
    // the Run on a path that carries no hook (proved on this fixture: 8/8 runs
    // reach the cut with the observer offline, intermittently not with it
    // online). The observer is started only after the kill.
    let gate = FaultGate::arm(&session, Cut::BeforePublish);
    let mut writer = launcher.launch_gated(&gate);
    writer.ready(kind.name());
    // Independent read connection: the session's own creation facts, no Run.
    let created_facts = sql.facts(&session).await;
    assert!(support::only(&created_facts, "run.started").is_err());
    assert!(sql.lease(&session).await.1.is_none());

    // ---- S3: first message through the next-generation entry, model = Mock.
    // ---- S3b (scenario precondition): the product opens the observation
    // stream from the page it reads *before* sending, then sends, and applies
    // the first `update` from before the close -- the live Run card -- and
    // records its cursor. (Subscribing after the send would start past that
    // update: on the cluster the running update is published with the send.)
    let opening = support::timeline(&writer, &token, &session);
    let mut stream = session_events::SessionEvents::subscribe(
        &client,
        &format!("http://{}", writer.address),
        &token,
        &session,
        &opening["observation_cursor"],
        ARRIVAL_BUDGET,
    )
    .await;
    let sent = support::post(
        &writer,
        NEXT_SUBMIT,
        &token,
        &json!({
            "session_id": session, "request_id": "p0-next-submit",
            "input": {"kind":"message", "text":"p0 fixture input"},
            "config": {
                "agent": {"name":"assistant", "model_policy":{"model_id":"p0-catalog"}, "tools":[]},
                "models": [{"id":"p0-catalog", "provider":"openai-responses", "name": "complete",
                    "base_url": format!("http://{}/v1", mock.address),
                    "context_window_tokens":32768, "max_tokens":1024, "max_retries": 0,
                    "timeout_s": 120, "output_idle_timeout_s": 120,
                    "input_types":["text/plain"],
                    "extra_headers": {"x-mock-scenario": "one-run-basic"}}],
                "permission": {"preset":"readonly"}
            }
        }),
        200,
    );
    assert_eq!(
        sent,
        json!({"request_id": "p0-next-submit", "status": "accepted"})
    );
    let (running_cursor, running) = stream
        .until(|event, data| event == "update" && data["snapshot"]["activity"] == "running")
        .await;
    let running_cursor = json!(running_cursor.expect("the running update carries a cursor"));
    // The Run ID as the product sees it, cross-checked against the durable start.
    let run_id = running["snapshot"]["agents"][0]["run_id"]
        .as_str()
        .expect("the running update names the Run")
        .to_owned();
    let running_card = run_item(&running["upsert_items"], &run_id);

    let call = mock.wait_state("complete", &["held"]);
    let facts = sql.facts(&session).await;
    assert_eq!(
        support::started_run(&facts),
        run_id,
        "the durable start is the Run the product saw"
    );
    assert!(
        support::only(&facts, "run.ended").is_err(),
        "the Run is still open"
    );
    let (now, lease) = sql.lease(&session).await;
    let lease = lease.expect("a parked model call must have a real lease");
    assert!(
        lease.expires_at > now + support::HOOK_WAIT,
        "the writer's lease must outlive the park: expires_at={} now={}",
        lease.expires_at,
        now
    );

    // ---- S4: the Mock releases the reply; the engine commits and reports --
    // from inside, through the loopback channel -- that it is parked after
    // COMMIT and before any notification for it.
    mock.send_delta(call);
    mock.wait_state("complete", &["delta_held"]);
    mock.release(call);
    mock.wait_state("complete", &["released"]);
    let parked = gate.wait_arrived(ARRIVAL_BUDGET);
    let (official_run, ending_content) = {
        let facts = sql.facts(&session).await;
        let ending =
            support::only(&facts, "run.ended").expect("the terminal fact is durable at the cut");
        let model =
            support::only(&facts, "model.call").expect("the committed reply is durable at the cut");
        assert_eq!(model.run_id, ending.run_id);
        assert_eq!(model.content["outcome"], "completed");
        assert_eq!(model.content["message"]["content"], MODEL_TEXT);
        assert_eq!(ending.content["outcome"], "completed");
        assert!(
            sql.lease(&session).await.1.is_none(),
            "the lease was released in the committed transaction"
        );
        (ending.run_id.clone().unwrap(), ending.content.clone())
    };
    assert_eq!(official_run, run_id);
    assert_eq!(
        mock.states("complete"),
        ["released"],
        "the model was asked exactly once"
    );
    let committed = support::timeline(&writer, &token, &session);
    assert_completed(&committed, &run_id, running_card);

    // ---- S5: kill exactly there. The channel is closed without a RELEASE so
    // nothing could have let the writer continue; the notification was in
    // memory only.
    FaultGate::park_for_kill(parked);
    drop(stream);
    writer.crash();

    // ---- S6 (scenario step 2): a second, independent node starts now. The
    // product reconnects with the cursor it last confirmed -- the one from
    // before the close -- and must get the closing `update` made up from the
    // committed view (or a `reset` it can rebuild from; either way the result
    // is the same single official ending). Nothing re-runs.
    let mut observer = launcher.launch();
    let mut stream = session_events::SessionEvents::subscribe(
        &client,
        &format!("http://{}", observer.address),
        &token,
        &session,
        &running_cursor,
        ARRIVAL_BUDGET,
    )
    .await;
    let (end_cursor, update) = stream
        .until(|event, data| event == "update" && data["snapshot"]["activity"] == "idle")
        .await;
    let timeline = support::timeline(&observer, &token, &session);
    assert_eq!(
        timeline, committed,
        "the rebuilt first page equals the page read at the cut"
    );
    assert_eq!(
        timeline["observation_cursor"],
        json!(end_cursor.expect("the closing update carries a cursor"))
    );
    assert_eq!(timeline["snapshot"], update["snapshot"]);
    assert_completed(
        &json!({"snapshot": update["snapshot"], "items": update["upsert_items"]}),
        &run_id,
        running_card,
    );
    assert_eq!(timeline["complete_run_ids"], json!([run_id]));
    let rebuilt = timeline["items"].as_array().unwrap();
    for item in update["upsert_items"].as_array().unwrap() {
        assert!(rebuilt.contains(item), "missing catch-up item in rebuilt page: {item}");
    }
    drop(stream);
    assert_eq!(
        mock.states("complete"),
        ["released"],
        "a committed ending is never re-executed"
    );
    {
        let facts = sql.facts(&session).await;
        assert_eq!(
            support::only(&facts, "run.ended")
                .expect("still exactly one ending")
                .content,
            ending_content
        );
        assert_eq!(
            support::only(&facts, "run.started")
                .expect("still exactly one start")
                .run_id
                .as_deref(),
            Some(run_id.as_str())
        );
        assert!(
            sql.lease(&session).await.1.is_none(),
            "the lease stays released"
        );
    }
    for _ in 0..3 {
        assert_eq!(support::timeline(&observer, &token, &session), timeline);
    }
    let status = support::status(&observer, &token, &session);
    assert_eq!(status["activity"], "idle");
    observer.ready(kind.name());
    observer.stop();
}

fn kind_count(facts: &[db::Fact], kind: &str) -> usize {
    facts.iter().filter(|fact| fact.kind == kind).count()
}

fn bash_asks(facts: &[db::Fact]) -> usize {
    facts.iter().filter(|fact| {
        fact.kind == "model.call" && fact.content.to_string().contains("\"Bash\"")
    }).count()
}

fn marker_bytes(path: &Path) -> usize {
    std::fs::read(path).map(|bytes| bytes.len()).unwrap_or(0)
}

fn tool_config(mock: &Mock, name: &str, tools: &[&str], device: Option<(&str, &Value, &Path)>) -> Value {
    let mut config = json!({
        "agent": {"name":"assistant", "model_policy":{"model_id":"p0-catalog"}, "tools": tools},
        "models": [{
            "id":"p0-catalog", "provider":"openai-responses", "name": name,
            "base_url": format!("http://{}/v1", mock.address),
            "context_window_tokens":32768, "max_tokens":1024, "max_retries": 0,
            "timeout_s": 120, "output_idle_timeout_s": 120,
            "input_types":["text/plain"],
            "extra_headers": {"x-mock-scenario": "one-run-basic"},
        }],
        "permission": {"preset": if device.is_some() { "full_access_auto" } else { "readonly" }},
    });
    if let Some((base_url, token, root)) = device {
        config["devices"] = json!({"list":[{
            "id":"workspace-device", "device_id":"p0-crash-device", "type":"http",
            "root": root, "base_url": base_url, "token": token,
        }]});
        config["workspaces"] = json!({"active":"fixtures","list":[{
            "id":"fixtures","path": root,"device":"workspace-device",
        }]});
    }
    config
}

/// Cluster mode refuses a local device, so Bash runs on a separate Device process.
fn start_shell_device(root: &Path, transport: &RsaPublicKey) -> (std::process::Child, String, Value) {
    const CREDENTIAL: &str = "p0-crash-device-bearer";
    let home = root.join("device-home");
    std::fs::create_dir_all(&home).unwrap();
    let digest = home.join("credential.sha256");
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&digest)
        .unwrap()
        .write_all(format!("{:x}\n", Sha256::digest(CREDENTIAL.as_bytes())).as_bytes())
        .unwrap();
    let profile = home.join("run.profile");
    let cwd = home.canonicalize().unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&profile)
        .unwrap()
        .write_all(
            json!({"allow_unsandboxed": true, "stdio_cwd": cwd})
                .to_string()
                .as_bytes(),
        )
        .unwrap();
    let binary = std::env::var("ANYWHERE_TEST_DEVICE_BIN")
        .expect("ANYWHERE_TEST_DEVICE_BIN names the anywhere-device build under test");
    let mut child = Command::new(binary)
        .args(["http", "--listen", "127.0.0.1:0", "--device-id", "p0-crash-device"])
        .arg("--credential-sha256-file")
        .arg(&digest)
        .arg("--run-profile-file")
        .arg(&profile)
        .env_clear()
        .current_dir(&home)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("the Device process starts");
    let mut line = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .expect("the Device announces its listener");
    let announced: Value = serde_json::from_str(line.trim_end()).expect("device listening JSON");
    assert_eq!(announced["type"], "listening", "{announced}");
    let base_url = format!("http://{}", announced["address"].as_str().unwrap());
    (child, base_url, seal_device_token(transport, CREDENTIAL))
}

fn seal_device_token(transport: &RsaPublicKey, credential: &str) -> Value {
    const MAGIC: &[u8] = b"AH2\0";
    let session_key = Zeroizing::new(rand::random::<[u8; 32]>());
    let nonce = rand::random::<[u8; 12]>();
    let wrapped = transport
        .encrypt(&mut OsRng, Oaep::new::<Sha256>(), session_key.as_slice())
        .unwrap();
    let aes = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, session_key.as_slice()).unwrap());
    let mut ciphertext = Zeroizing::new(credential.as_bytes().to_vec());
    aes.seal_in_place_append_tag(
        Nonce::assume_unique_for_key(nonce),
        Aad::from(MAGIC),
        &mut *ciphertext,
    )
    .unwrap();
    let mut wire = MAGIC.to_vec();
    wire.extend(wrapped);
    wire.extend(nonce);
    wire.extend(ciphertext.iter());
    json!({"$enc": URL_SAFE_NO_PAD.encode(wire)})
}

async fn open_session(
    kind: Kind,
    scoped: &db::Scoped,
    redis: &Redis,
    root: &Path,
) -> (Launcher, String, String, rsa::RsaPublicKey) {
    let product = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    scoped.seed_product(PRODUCT, &support::public_key(&product)).await;
    let transport = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let transport_public = transport.to_public_key();
    let launcher = Launcher::new(root, kind.name(), scoped, redis, &transport);
    let token = support::jwt(&support::signer(&product), PRODUCT);
    let mut creator = launcher.launch();
    let created = support::post(&creator, NEXT_CREATE, &token, &json!({"request_id": "p0-next-create"}), 200);
    assert_eq!(created["status"], "created");
    let session = created["session_id"].as_str().expect("created session ID").to_owned();
    creator.ready(kind.name());
    creator.stop();
    (launcher, session, token, transport_public)
}

async fn dispatch_cut(kind: Kind, scoped: db::Scoped, redis: Redis, root: &Path, cut: Cut) {
    let mut sql = scoped.observe().await;
    let (launcher, session, token, transport) = open_session(kind, &scoped, &redis, root).await;
    let (mut device, base_url, sealed) = start_shell_device(root, &transport);
    let marker = root.join("device-home").join("ran-marker");
    let mock = Mock::start(root);
    let gate = FaultGate::arm(&session, cut);
    let mut writer = launcher.launch_gated(&gate);
    writer.ready(kind.name());
    let sent = support::post(
        &writer,
        NEXT_SUBMIT,
        &token,
        &json!({
            "session_id": session, "request_id": "p0-dispatch",
            "input": {"kind":"message", "text":"mark the workspace"},
            "config": tool_config(&mock, "dispatch-mark", &["Bash"], Some((&base_url, &sealed, &root.join("device-home")))),
        }),
        200,
    );
    assert_eq!(sent["status"], "accepted");
    let call = mock.wait_state("dispatch-mark", &["held"]);
    mock.release(call);
    mock.wait_state("dispatch-mark", &["released"]);
    let parked = gate.wait_arrived(ARRIVAL_BUDGET);
    let before = cut == Cut::BeforeCombinedCommit;
    {
        let facts = sql.facts(&session).await;
        if before {
            assert_eq!(kind_count(&facts, "model.call"), 0, "the uncommitted answer is invisible");
            assert_eq!(kind_count(&facts, "tool.dispatched"), 0);
            assert_eq!(kind_count(&facts, "step.started"), 0);
        } else {
            assert_eq!(kind_count(&facts, "model.call"), 1, "the dispatch batch is durable");
            assert_eq!(kind_count(&facts, "tool.dispatched"), 1);
            assert_eq!(kind_count(&facts, "tool.ended"), 0, "the executor has not answered");
        }
        assert_eq!(marker_bytes(&marker), 0, "the command has not run");
    }
    let (_, lease) = sql.lease(&session).await;
    let expiry = lease.expect("the dispatch commit does not delete the lease").expires_at;
    FaultGate::park_for_kill(parked);
    writer.crash();
    let mut successor = launcher.launch();
    successor.ready(kind.name());
    if before {
        let facts = sql.facts(&session).await;
        assert_eq!(kind_count(&facts, "step.started"), 0);
        assert_eq!(kind_count(&facts, "model.call"), 0);
        assert_eq!(kind_count(&facts, "tool.dispatched"), 0);
    }
    hold_until_expiry(&mut sql, &session, expiry).await;
    if before {
        let again = mock.wait_state("dispatch-mark", &["released", "held"]);
        assert_ne!(again, call);
        mock.release(again);
        let third = mock.wait_state("dispatch-mark", &["released", "released", "held"]);
        assert_eq!(marker_bytes(&marker), 1, "the tool runs once, on the re-asked call");
        mock.release(third);
        let done = wait_until(&mut sql, &session, "run.ended", Duration::from_secs(20)).await;
        assert_eq!(kind_count(&done, "tool.dispatched"), 1);
        assert_eq!(mock.states("dispatch-mark").len(), 3, "the lost ask is one extra model call");
        assert_eq!(marker_bytes(&marker), 1);
    } else {
        let settled = wait_until(&mut sql, &session, "tool.ended", Duration::from_secs(40)).await;
        let ended = settled.iter().find(|fact| fact.kind == "tool.ended").unwrap();
        assert_eq!(ended.content["outcome"], "interrupted");
        assert_eq!(ended.content["interruption"], "unknown");
        assert_eq!(ended.content["error"]["code"], "RESULT_UNKNOWN");
        assert_eq!(ended.content["error"]["dispatch_stage"], "sent");
        assert_eq!(ended.content["error"]["result_certainty"], "unknown");
        assert_eq!(kind_count(&settled, "tool.dispatched"), 1);
        assert_eq!(bash_asks(&settled), 1, "the committed ask is not repeated");
        assert_eq!(marker_bytes(&marker), 0, "the command is not sent again");
        // The takeover may ask once more, carrying the unknown result. That ask
        // is the next step, and it must not dispatch the command again.
        let continuation = Instant::now() + Duration::from_secs(5);
        while Instant::now() < continuation {
            let calls = mock.calls();
            let matching: Vec<_> = calls.iter().filter(|call| call.name == "dispatch-mark").collect();
            if matching.len() > 1 {
                assert!(
                    matching.iter().skip(1).all(|call| call.follow_up),
                    "a later ask must carry the unknown result",
                );
                if let Some(index) = calls.iter().position(|call| call.name == "dispatch-mark" && call.state == "held") {
                    mock.release(index);
                }
                break;
            }
            thread_park(POLL);
        }
        let facts = sql.facts(&session).await;
        assert_eq!(kind_count(&facts, "tool.dispatched"), 1);
        assert_eq!(bash_asks(&facts), 1);
        assert_eq!(marker_bytes(&marker), 0);
    }
    successor.ready(kind.name());
    successor.stop();
    let _ = device.kill();
}

async fn release_cut(kind: Kind, scoped: db::Scoped, redis: Redis, root: &Path, cut: Cut) {
    let mut sql = scoped.observe().await;
    let (launcher, session, token, _) = open_session(kind, &scoped, &redis, root).await;
    let mock = Mock::start(root);
    let gate = FaultGate::arm(&session, cut);
    let mut writer = launcher.launch_gated(&gate);
    writer.ready(kind.name());
    let sent = support::post(
        &writer,
        NEXT_SUBMIT,
        &token,
        &json!({
            "session_id": session, "request_id": "p0-wait",
            "input": {"kind":"message", "text":"wait for the next message"},
            "config": tool_config(&mock, "wait-inbox", &["WaitMailbox"], None),
        }),
        200,
    );
    assert_eq!(sent["status"], "accepted");
    let call = mock.wait_state("wait-inbox", &["held"]);
    // WaitMailbox parks only when a durable source exists (A-07). A background
    // process is that source, so this step is the suspend batch rather than a skip.
    sql.mark_waitable_source(PRODUCT, &session).await;
    mock.release(call);
    mock.wait_state("wait-inbox", &["released"]);
    let parked = gate.wait_arrived(ARRIVAL_BUDGET);
    let before = cut == Cut::BeforeReleaseCommit;
    let expiry = {
        let facts = sql.facts(&session).await;
        let (_, lease) = sql.lease(&session).await;
        if before {
            assert_eq!(kind_count(&facts, "wait.started"), 0);
            assert_eq!(kind_count(&facts, "tool.dispatched"), 0);
            lease.expect("the uncommitted release keeps the lease").expires_at
        } else {
            assert_eq!(kind_count(&facts, "wait.started"), 1);
            assert_eq!(kind_count(&facts, "tool.dispatched"), 1);
            assert!(lease.is_none(), "the suspending commit deletes the lease");
            0.0
        }
    };
    FaultGate::park_for_kill(parked);
    writer.crash();
    let mut successor = launcher.launch();
    successor.ready(kind.name());
    if before {
        hold_until_expiry(&mut sql, &session, expiry).await;
        let again = mock.wait_state("wait-inbox", &["released", "held"]);
        assert_ne!(again, call);
        mock.release(again);
        let suspended = wait_until(&mut sql, &session, "wait.started", Duration::from_secs(20)).await;
        assert_eq!(kind_count(&suspended, "wait.started"), 1);
        assert_eq!(kind_count(&suspended, "tool.dispatched"), 1);
        assert_eq!(mock.states("wait-inbox").len(), 2);
        let (_, lease) = sql.lease(&session).await;
        assert!(lease.is_none(), "the successful suspend deletes the lease");
    } else {
        let facts = sql.facts(&session).await;
        assert_eq!(kind_count(&facts, "model.call"), 1);
        let sent = support::post(
            &successor,
            NEXT_SUBMIT,
            &token,
            &json!({
                "session_id": session, "request_id": "p0-wake",
                "input": {"kind":"message", "text":"continue"},
                "config": tool_config(&mock, "wait-inbox", &["WaitMailbox"], None),
            }),
            200,
        );
        assert_eq!(sent["status"], "accepted");
        let continued = mock.wait_state("wait-inbox", &["released", "held"]);
        mock.release(continued);
        let done = wait_until(&mut sql, &session, "run.ended", Duration::from_secs(20)).await;
        let waits = done.iter().filter(|fact| {
            fact.kind == "model.call" && fact.content["message"]["tool_calls"].to_string().contains("WaitMailbox")
        }).count();
        assert_eq!(waits, 1, "the committed wait step is not asked again");
    }
    successor.ready(kind.name());
    successor.stop();
}

async fn hold_until_expiry(sql: &mut db::Observer, session: &str, expiry: f64) {
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        assert!(Instant::now() < deadline, "the database clock did not reach the lease expiry");
        let (now, _) = sql.lease(session).await;
        if now >= expiry {
            return;
        }
        tokio::time::sleep(POLL).await;
    }
}

/// One of the three test families on this target.
#[derive(Clone, Copy, Debug)]
enum Case {
    /// Scenario steps 1-2: kill the writer at the cut, reconnect with the
    /// stale cursor on a fresh node.
    BeforePublish,
    /// Scenario step 3: the SSE connection stays alive across the kill.
    BeforePublishAlive,
    /// The independent `before-commit` experiment.
    BeforeCommit,
    CombinedBefore,
    CombinedAfter,
    ReleaseBefore,
    ReleaseAfter,
}

/// Which of the runner's reserved Redis logical DBs this test uses, as an
/// offset from the base the runner hands out (11 in the exact-fault mode).
/// The runner reserves 11-14 for the two kill families (PG 11/13, MySQL
/// 12/14), 15-16 for the live-stream family (PG 15, MySQL 16), and 17-24 for
/// the combined-dispatch and release families, and starts its private Redis
/// with enough logical databases for all of them to exist. Each case needs
/// its own because a killed writer can leave keys behind.
fn redis_slot(kind: Kind, case: Case) -> i64 {
    let backend = match kind {
        Kind::Postgres => 0,
        Kind::Mysql => 1,
    };
    let family = match case {
        Case::BeforePublish => 0,
        Case::BeforeCommit => 2,
        Case::BeforePublishAlive => 4,
        Case::CombinedBefore => 6,
        Case::CombinedAfter => 8,
        Case::ReleaseBefore => 10,
        Case::ReleaseAfter => 12,
    };
    backend + family
}

/// Scenario step 3: the same-generation before-publish cut, with the SSE
/// connection kept alive across the kill of the writer.
///
/// The stream lives on a second node (the "listener"), started before the
/// send: a stream on the writer would die with the process. The listener's
/// patrol races the writer for the lease, but arrival at the cut is itself the
/// proof that the writer was not preempted -- only the gated writer can reach
/// `before-publish`, so a preempted Run fails the arrival wait instead of
/// passing on the un-hooked path.
async fn before_publish_alive(kind: Kind, scoped: db::Scoped, redis: Redis, root: &Path) {
    let mut sql = scoped.observe().await;
    let product = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    scoped
        .seed_product(PRODUCT, &support::public_key(&product))
        .await;
    let transport = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let launcher = Launcher::new(root, kind.name(), &scoped, &redis, &transport);
    let token = support::jwt(&support::signer(&product), PRODUCT);
    let mock = Mock::start(root);
    let client = reqwest::Client::new();

    // ---- S1: real next-generation creation by a node that is then stopped.
    let mut creator = launcher.launch();
    let created = support::post(
        &creator,
        NEXT_CREATE,
        &token,
        &json!({"request_id": "p0-next-create"}),
        200,
    );
    assert_eq!(created["status"], "created");
    let session = created["session_id"]
        .as_str()
        .expect("created session ID")
        .to_owned();
    creator.ready(kind.name());
    creator.stop();

    // ---- S2: the gated writer is the only node online for the send. The send
    // broadcasts a wake hint to every online node and each then races for the
    // lease, so a listener online at this moment can win the Run -- and, being
    // ungated, close it on the path that carries no hook (proved intermittent
    // on MySQL). The writer therefore sends alone; the listener starts only
    // once the writer is known to hold the lease.
    let gate = FaultGate::arm(&session, Cut::BeforePublish);
    let mut writer = launcher.launch_gated(&gate);
    writer.ready(kind.name());
    let opening = support::timeline(&writer, &token, &session);
    let sent = support::post(
        &writer,
        NEXT_SUBMIT,
        &token,
        &json!({
            "session_id": session, "request_id": "p0-next-submit",
            "input": {"kind":"message", "text":"p0 fixture input"},
            "config": {
                "agent": {"name":"assistant", "model_policy":{"model_id":"p0-catalog"}, "tools":[]},
                "models": [{"id":"p0-catalog", "provider":"openai-responses", "name": "complete",
                    "base_url": format!("http://{}/v1", mock.address),
                    "context_window_tokens":32768, "max_tokens":1024, "max_retries": 0,
                    "timeout_s": 120, "output_idle_timeout_s": 120,
                    "input_types":["text/plain"],
                    "extra_headers": {"x-mock-scenario": "one-run-basic"}}],
                "permission": {"preset":"readonly"}
            }
        }),
        200,
    );
    assert_eq!(
        sent,
        json!({"request_id": "p0-next-submit", "status": "accepted"})
    );
    // The writer holds the lease: the model call is parked and the lease is
    // the writer's own claim. Only now is it safe to bring the listener up.
    let call = mock.wait_state("complete", &["held"]);
    let facts = sql.facts(&session).await;
    let run_id = support::started_run(&facts);
    let mut listener = launcher.launch();
    listener.ready(kind.name());

    // ---- S3b: the stream opens on the listener from the cursor read before
    // the send. Being behind the committed watermark it catches up at open and
    // delivers the `running` update from the committed view; the client confirms
    // it and records its cursor -- the last thing it will be told.
    let mut stream = session_events::SessionEvents::subscribe(
        &client,
        &format!("http://{}", listener.address),
        &token,
        &session,
        &opening["observation_cursor"],
        RECONCILE_BUDGET,
    )
    .await;
    let (running_cursor, running) = stream
        .until(|event, data| event == "update" && data["snapshot"]["activity"] == "running")
        .await;
    let running_cursor = running_cursor.expect("the running update carries a cursor");
    assert_eq!(
        running["snapshot"]["agents"][0]["run_id"].as_str(),
        Some(run_id.as_str())
    );
    let running_card = run_item(&running["upsert_items"], &run_id);
    let (now, lease) = sql.lease(&session).await;
    let lease = lease.expect("a parked model call must have a real lease");
    assert!(
        lease.expires_at > now + support::HOOK_WAIT,
        "the writer's lease must outlive the park: expires_at={} now={}",
        lease.expires_at,
        now
    );

    // ---- S4: the writer commits and parks before publishing. The closing
    // notification is never published; the stream on the listener is untouched.
    mock.send_delta(call);
    mock.wait_state("complete", &["delta_held"]);
    mock.release(call);
    mock.wait_state("complete", &["released"]);
    let parked = gate.wait_arrived(ARRIVAL_BUDGET);
    let ending_content = {
        let facts = sql.facts(&session).await;
        let ending = support::only(&facts, "run.ended").expect("durable at the cut");
        assert_eq!(ending.run_id.as_deref(), Some(run_id.as_str()));
        assert!(sql.lease(&session).await.1.is_none());
        ending.content.clone()
    };
    let committed = support::timeline(&writer, &token, &session);
    assert_completed(&committed, &run_id, running_card);

    // ---- S5: kill the writer exactly there. The listener and its stream stay
    // up. From here on nothing updates the session.
    FaultGate::park_for_kill(parked);
    writer.crash();
    assert!(
        listener.ready(kind.name()) == (),
        "the listener (and so the live stream) survived the writer's kill"
    );

    // ---- S6 (scenario step 3): with no notification, the live stream's
    // bounded watermark reconciliation delivers the closing `update` from the
    // committed view. Catch-up needs two consecutive polls behind
    // (`WATERMARK_INTERVAL` each), so the bound is two intervals plus slack.
    let (end_cursor, update) = stream
        .until(|event, data| event == "update" && data["snapshot"]["activity"] == "idle")
        .await;
    let end_cursor = end_cursor.expect("the closing update carries a cursor");
    // Not backwards: the made-up update sits strictly after the one the client
    // confirmed, by the revision the updates themselves carry, and the cursor
    // moved forward from the one recorded before the close.
    assert_ne!(
        end_cursor, running_cursor,
        "the closing update must move the cursor forward"
    );
    assert!(
        run_rev(&update, &run_id) > run_rev(&running, &run_id),
        "the Run card's revision went backwards across the kill: running={} closing={}",
        run_rev(&running, &run_id),
        run_rev(&update, &run_id)
    );
    let timeline = support::timeline(&listener, &token, &session);
    assert_eq!(
        timeline, committed,
        "the rebuilt first page equals the page read at the cut"
    );
    assert_eq!(timeline["observation_cursor"], json!(end_cursor));
    assert_eq!(timeline["snapshot"], update["snapshot"]);
    assert_completed(
        &json!({"snapshot": update["snapshot"], "items": update["upsert_items"]}),
        &run_id,
        running_card,
    );
    // The stream is still open: the next frame is a heartbeat comment, not an
    // EOF or a reset, and a late frame cannot show the result twice.
    assert_stream_quiet_after(&mut stream).await;
    drop(stream);
    assert_eq!(
        mock.states("complete"),
        ["released"],
        "a committed ending is never re-executed"
    );
    {
        let facts = sql.facts(&session).await;
        assert_eq!(
            support::only(&facts, "run.ended")
                .expect("still exactly one ending")
                .content,
            ending_content
        );
        assert!(sql.lease(&session).await.1.is_none());
    }
    for _ in 0..3 {
        assert_eq!(support::timeline(&listener, &token, &session), timeline);
    }
    assert_eq!(
        support::status(&listener, &token, &session)["activity"],
        "idle"
    );
    listener.ready(kind.name());
    listener.stop();
}

/// The revision of the Run card inside an `update`, the same revision
/// `assert_completed` compares across the close: the made-up closing update
/// must carry the Run card at a strictly higher `rev` than the `running` one
/// the client confirmed before the kill.
fn run_rev(update: &Value, run_id: &str) -> u64 {
    run_item(&update["upsert_items"], run_id)["rev"]
        .as_u64()
        .expect("the Run card carries a revision")
}

/// The live stream is still open after the made-up update and stays quiet:
/// a bounded read yields no second `update` (heartbeats are comments and are
/// skipped), so a late frame cannot show the result twice. `until` panics on a
/// `reset`, so a reset here would be a failure, not a pass.
async fn assert_stream_quiet_after(stream: &mut session_events::SessionEvents) {
    let quiet = tokio::time::timeout(
        Duration::from_secs(4),
        stream.until(|event, _| event == "update"),
    )
    .await;
    assert!(
        quiet.is_err(),
        "after the made-up closing update the stream must not deliver another update"
    );
}

/// The `before-commit` experiment. S1–S3b are the same as `before_publish`;
/// from the cut on, the timeline is the cluster one.
async fn before_commit(kind: Kind, scoped: db::Scoped, redis: Redis, root: &Path) {
    let mut sql = scoped.observe().await;
    let product = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    scoped
        .seed_product(PRODUCT, &support::public_key(&product))
        .await;
    let transport = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let launcher = Launcher::new(root, kind.name(), &scoped, &redis, &transport);
    let token = support::jwt(&support::signer(&product), PRODUCT);
    let mock = Mock::start(root);

    let mut creator = launcher.launch();
    let created = support::post(
        &creator,
        NEXT_CREATE,
        &token,
        &json!({"request_id": "p0-next-create"}),
        200,
    );
    assert_eq!(created["status"], "created");
    let session = created["session_id"]
        .as_str()
        .expect("created session ID")
        .to_owned();
    creator.ready(kind.name());
    creator.stop();

    let gate = FaultGate::arm(&session, Cut::BeforeCommit);
    let mut writer = launcher.launch_gated(&gate);
    writer.ready(kind.name());
    let sent = support::post(
        &writer,
        NEXT_SUBMIT,
        &token,
        &json!({
            "session_id": session, "request_id": "p0-next-submit",
            "input": {"kind":"message", "text":"p0 fixture input"},
            "config": {
                "agent": {"name":"assistant", "model_policy":{"model_id":"p0-catalog"}, "tools":[]},
                "models": [{"id":"p0-catalog", "provider":"openai-responses", "name": "complete",
                    "base_url": format!("http://{}/v1", mock.address),
                    "context_window_tokens":32768, "max_tokens":1024, "max_retries": 0,
                    "timeout_s": 120, "output_idle_timeout_s": 120,
                    "input_types":["text/plain"],
                    "extra_headers": {"x-mock-scenario": "one-run-basic"}}],
                "permission": {"preset":"readonly"}
            }
        }),
        200,
    );
    assert_eq!(
        sent,
        json!({"request_id": "p0-next-submit", "status": "accepted"})
    );
    let call = mock.wait_state("complete", &["held"]);
    let facts = sql.facts(&session).await;
    let run_id = support::started_run(&facts);
    // The held model request proves the writer already claimed this Run.
    let mut replacement = launcher.launch();
    let confirmed = support::timeline(&replacement, &token, &session);
    assert_eq!(confirmed["snapshot"]["activity"], "running");
    assert_eq!(confirmed["snapshot"]["agents"][0]["run_id"], run_id);
    assert!(run_item(&confirmed["items"], &run_id).get("outcome").is_none());
    assert!(confirmed["observation_cursor"].as_str().is_some_and(|cursor| !cursor.is_empty()));
    let (_, lease) = sql.lease(&session).await;
    let lease = lease.expect("a parked model call must have a real lease");

    // ---- C4: the writer parks before COMMIT. From the independent connection
    // nothing of the close is visible and the writer still holds its lease:
    // the parked writer holds a *valid* lease, so what follows is a recovery
    // after expiry, not an expiry race.
    mock.send_delta(call);
    mock.wait_state("complete", &["delta_held"]);
    mock.release(call);
    mock.wait_state("complete", &["released"]);
    let parked = gate.wait_arrived(ARRIVAL_BUDGET);
    assert_eq!(support::timeline(&replacement, &token, &session), confirmed,
        "the uncommitted close leaves the confirmed timeline and observation cursor unchanged");
    let (frozen_holder, frozen_token, frozen_expiry) = {
        let facts = sql.facts(&session).await;
        assert!(
            support::only(&facts, "run.ended").is_err(),
            "an uncommitted terminal row is invisible outside the transaction"
        );
        assert!(
            support::only(&facts, "model.call").is_err(),
            "an uncommitted reply is invisible outside the transaction"
        );
        let (now, current) = sql.lease(&session).await;
        let current = current.expect("the lease is released inside the transaction only");
        assert!(current.same_owner(&lease) && current.expires_at == lease.expires_at);
        assert!(
            current.expires_at > now + support::HOOK_WAIT,
            "the writer's lease must outlive the park: expires_at={} now={}",
            current.expires_at,
            now
        );
        (
            current.holder.clone(),
            current.token.clone(),
            current.expires_at,
        )
    };
    assert_eq!(
        mock.states("complete"),
        ["released"],
        "the model was asked exactly once"
    );

    // ---- C5: kill exactly there. The open transaction never commits; the
    // committed lease row keeps the dead node's credential.
    FaultGate::park_for_kill(parked);
    writer.crash();
    {
        assert_eq!(support::timeline(&replacement, &token, &session), confirmed,
            "the rolled-back close leaves the confirmed timeline and observation cursor unchanged");
        let facts = sql.facts(&session).await;
        assert!(
            support::only(&facts, "run.ended").is_err(),
            "the uncommitted close did not survive"
        );
        assert!(
            support::only(&facts, "model.call").is_err(),
            "the uncommitted reply did not survive"
        );
        assert_eq!(
            support::only(&facts, "run.started")
                .expect("still exactly one start")
                .run_id
                .as_deref(),
            Some(run_id.as_str())
        );
        let (now, frozen) = sql.lease(&session).await;
        let frozen = frozen.expect("the lease row outlives the crash");
        assert!(frozen.same_owner(&lease) && frozen.expires_at >= lease.expires_at);
        assert!(frozen.expires_at > now);
    }

    // ---- C6: the observer stays online while the old lease is still valid.
    // L-11 allows takeover only after the database clock passes that expiry.
    check_until_expiry(&mut sql, &mock, &session, &run_id, frozen_expiry).await;

    // ---- C7: after expiry the replacement resumes the same Run: one more
    // model exchange (the second), the same `run_id`, one start, and the
    // takeover's reply is the one official result.
    let resumed_call = mock.wait_state("complete", &["released", "held"]);
    assert_ne!(resumed_call, call, "the takeover is a new model exchange");

    // Read from the successor while its model reply is still held.
    let (now, successor) = sql.lease(&session).await;
    let successor = successor.expect("the successor holds the Run lease");
    assert!(successor.expires_at > now && !successor.same_owner(&lease));
    let resumed = support::timeline(&replacement, &token, &session);
    assert_eq!(resumed["snapshot"]["activity"], "running");
    assert_eq!(resumed["snapshot"]["agents"][0]["run_id"], run_id);
    assert_eq!(resumed["snapshot"]["queued_inputs"], json!([]));
    let items = resumed["items"].as_array().expect("timeline items");
    assert_eq!(items.iter().filter(|item| item["kind"] == "input" && item["run_id"] == run_id).count(), 1);
    assert!(items.iter().all(|item| item["kind"] != "assistant_message"));
    assert!(run_item(&resumed["items"], &run_id).get("outcome").is_none());
    let facts = sql.facts(&session).await;
    assert!(facts.iter().all(|fact| !matches!(fact.kind.as_str(), "run.ended" | "model.call")));

    mock.send_delta(resumed_call);
    mock.wait_state("complete", &["released", "delta_held"]);
    mock.release(resumed_call);
    let ended = wait_until(&mut sql, &session, "run.ended", BUDGET).await;
    let ending = support::only(&ended, "run.ended").expect("exactly one official ending");
    assert_eq!(ending.run_id.as_deref(), Some(run_id.as_str()));
    assert_eq!(ending.content["outcome"], "completed");
    let model = support::only(&ended, "model.call").expect("the takeover's reply became official");
    assert_eq!(model.run_id.as_deref(), Some(run_id.as_str()));
    assert_eq!(model.content["message"]["content"], MODEL_TEXT);
    assert_eq!(
        ended
            .iter()
            .filter(|fact| fact.kind == "run.started")
            .count(),
        1,
        "the Run is never replaced"
    );
    let (_, lease_now) = sql.lease(&session).await;
    assert!(lease_now.is_none(), "the lease is released with the ending");
    {
        let (now, _) = sql.lease(&session).await;
        assert!(
            now >= frozen_expiry,
            "takeover happened only after the database clock passed the old expiry"
        );
    }
    let _ = (frozen_holder, frozen_token);
    assert_eq!(mock.states("complete"), ["released", "released"]);
    let timeline = support::timeline(&replacement, &token, &session);
    assert_eq!(timeline["snapshot"]["activity"], "idle");
    assert_ne!(timeline["observation_cursor"], confirmed["observation_cursor"]);
    assert_eq!(
        run_item(&timeline["items"], &run_id)["outcome"],
        "completed"
    );
    replacement.ready(kind.name());
    replacement.stop();
}

/// Poll until the database clock passes `expiry`, asserting all the while that
/// the contender neither stole nor altered the unexpired lease and did not
/// re-ask the model. Reads model state and journal before sampling the clock,
/// so a sample already past the deadline is not mistaken for a steal.
async fn check_until_expiry(
    sql: &mut db::Observer,
    mock: &Mock,
    session: &str,
    run_id: &str,
    expiry: f64,
) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut observed = 0;
    loop {
        assert!(
            Instant::now() < deadline,
            "the database clock did not reach the frozen lease expiry"
        );
        let calls = mock.states("complete");
        let facts = sql.facts(session).await;
        let (now, lease) = sql.lease(session).await;
        if now >= expiry {
            break;
        }
        let current = lease.expect("contender removed an unexpired lease");
        assert!(
            current.expires_at == expiry,
            "contender changed the old deadline"
        );
        assert_eq!(
            calls,
            ["released"],
            "contender dispatched a model before expiry"
        );
        assert_eq!(
            support::only(&facts, "run.started")
                .expect("exactly one start")
                .run_id
                .as_deref(),
            Some(run_id)
        );
        assert!(support::only(&facts, "run.ended").is_err());
        observed += 1;
        tokio::time::sleep(POLL).await;
    }
    assert!(
        observed > 0,
        "replacement did not become ready while the old lease was valid"
    );
}

async fn wait_until(
    sql: &mut db::Observer,
    session: &str,
    kind: &str,
    budget: Duration,
) -> Vec<db::Fact> {
    let deadline = Instant::now() + budget;
    loop {
        let facts = sql.facts(session).await;
        if facts.iter().any(|fact| fact.kind == kind) {
            return facts;
        }
        assert!(
            Instant::now() < deadline,
            "deadline waiting for committed {kind}"
        );
        tokio::time::sleep(POLL).await;
    }
}

fn run_item<'a>(items: &'a Value, run_id: &str) -> &'a Value {
    let mut runs = items
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["kind"] == "run");
    let item = runs.next().expect("one Run card");
    assert!(runs.next().is_none(), "only one Run card");
    assert_eq!(item["run_id"], run_id);
    item
}

fn assert_completed(page: &Value, run_id: &str, running_card: &Value) {
    assert_eq!(page["snapshot"]["activity"], "idle");
    assert_eq!(page["snapshot"]["queued_inputs"], json!([]));
    assert!(page["snapshot"]["agents"][0].get("run_id").is_none());
    let run = run_item(&page["items"], run_id);
    assert_eq!(run["item_id"], running_card["item_id"]);
    assert!(run["rev"].as_u64().unwrap() > running_card["rev"].as_u64().unwrap());
    assert_eq!(run["outcome"], "completed");
    let replies: Vec<_> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["kind"] == "assistant_message")
        .collect();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0]["run_id"], run_id);
    assert_eq!(replies[0]["text"], MODEL_TEXT);
}

struct Mock {
    _process: process::Process,
    address: SocketAddr,
}

#[derive(Deserialize)]
struct Call {
    name: String,
    state: String,
    #[serde(rename = "followUp", default)]
    follow_up: bool,
}

impl Mock {
    fn start(root: &Path) -> Self {
        let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
        let (process, address) = process::Process::start(
            Command::new("node")
                .arg(manifest.join("tests/cluster_support/mock.mjs"))
                .arg(manifest.join("../../../mock-model/src/server.mjs"))
                .arg("anonymous")
                .current_dir(root)
                .env_remove("NODE_OPTIONS")
                .env_remove("NODE_USE_ENV_PROXY"),
            "Mock model",
            "Mock started: http://",
        );
        Self {
            _process: process,
            address,
        }
    }

    fn calls(&self) -> Vec<Call> {
        serde_json::from_value(http::request(
            self.address,
            "GET",
            "/fixture/calls",
            None,
            None,
            200,
        ))
        .expect("Mock call reports")
    }

    fn states(&self, name: &str) -> Vec<String> {
        self.calls()
            .into_iter()
            .filter(|call| call.name == name)
            .map(|call| call.state)
            .collect()
    }

    fn wait_state(&self, name: &str, expected: &[&str]) -> usize {
        wait(name, BUDGET, || {
            let calls = self.calls();
            let matching = calls
                .iter()
                .enumerate()
                .filter(|(_, call)| call.name == name)
                .collect::<Vec<_>>();
            assert!(
                matching.len() <= expected.len(),
                "unexpected extra Mock call for {name}"
            );
            assert!(
                !matching.iter().any(|(_, call)| call.state == "failed"),
                "real Mock rejected the model request"
            );
            matching
                .iter()
                .map(|(_, call)| call.state.as_str())
                .eq(expected.iter().copied())
                .then(|| matching.last().unwrap().0)
        })
    }

    fn send_delta(&self, call: usize) {
        self.advance("delta", call);
    }

    fn release(&self, call: usize) {
        self.advance("release", call);
    }

    fn advance(&self, action: &str, call: usize) {
        http::request(
            self.address,
            "POST",
            &format!("/fixture/{action}/{call}"),
            None,
            None,
            200,
        );
    }
}

fn wait<T>(label: &str, budget: Duration, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + budget;
    loop {
        if let Some(value) = probe() {
            return value;
        }
        assert!(Instant::now() < deadline, "deadline waiting for {label}");
        thread_park(POLL);
    }
}

fn thread_park(poll: Duration) {
    std::thread::park_timeout(poll);
}
