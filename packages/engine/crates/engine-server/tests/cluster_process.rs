#![cfg(feature = "database-contract-tests")]
// @scenario cluster-process-acceptance@14042cdfe9766608
// @proves CF-13 CF-14 CF-16 SK-03 SK-09 SK-13 N-02 N-12 N-15 MB-06 MB-07 MB-08 R-09 SV-13 L-01 L-05 L-09 L-11 S-05 S-07
// @scenario product-registry@d43ab6b6e07e8114
// @scenario waiter-stop-discovery@10b436fd9df4ebd5
// @scenario cluster-readonly-startup@06b974a06a7e91fb
// @scenario mysql-cluster-admission@3d919714824aa391
// @scenario node-lock-identity@90b5121d1edffddf
// @scenario product-registration-auth-boundaries@a055e9b80a8186ef
// @scenario runtime-deployment-isomorphism@a67d8c9f83ff2cce
// @scenario p1-agent-observation@8418366e218f1bbe
// @scenario store-port-swap@4166a3762ab7b554
// @scenario store-port-swap-mysql@52466af6cb740ab2

//! Opt in on macOS with disposable loopback services. From the repository root,
//! `node packages/engine/crates/engine-server/tests/cluster_support/run.mjs --help`
//! describes the runner that provisions and retires all three services.
//! To provision them separately, set `ANYWHERE_TEST_POSTGRES_URL` and
//! `ANYWHERE_TEST_MYSQL_URL` to test servers where the fixture can create and drop
//! a schema/database respectively. PostgreSQL must load `pg_stat_statements`
//! (`shared_preload_libraries`) with `pg_stat_statements.max` at least 3000.
//! One engine-store contract run peaks at 1306 entries once each fixture resets
//! its own database; 3000 is twice that peak, rounded up. `ANYWHERE_TEST_REDIS_URL`
//! supplies a password and the first of two empty nonzero logical DBs (PG, then MySQL).
//! Each round reclaims only the logical database it owned.

#[path = "cluster_support/db.rs"]
mod db;
#[path = "cluster_support/redis.rs"]
mod redis;
#[cfg(unix)]
#[path = "cluster_support/background_device.rs"]
mod background_device;
#[path = "engine_fixture_support/dispatch_responses.rs"]
mod dispatch_responses;
#[path = "cluster_support/http.rs"]
mod http;
#[path = "cluster_support/process.rs"]
mod process;
#[path = "engine_fixture_support/session_events.rs"]
mod session_events;
#[path = "cluster_support/subagent_status.rs"]
mod subagent_status;

use std::{
    net::SocketAddr,
    path::Path,
    process::Command,
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant, SystemTime},
};

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use rand::rngs::OsRng;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use rsa::{
    Oaep, RsaPrivateKey, RsaPublicKey,
    pkcs1v15::SigningKey,
    pkcs8::{DecodePublicKey, EncodePrivateKey, EncodePublicKey, LineEnding},
    signature::{SignatureEncoding, Signer},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::Sha256;
use zeroize::Zeroizing;

use db::{Database, Fact, Kind, Lease, Observer, Scoped};
use process::{Node, Process};
use redis::Redis;

const PRODUCT: &str = "cluster-process-fixture";
const OTHER_OBSERVATION_PRODUCT: &str = "cluster-observation-other";
const POLL: Duration = Duration::from_millis(100);
const BUDGET: Duration = Duration::from_secs(15);
// L-08 defines the lease term. The fixture never updates an expiry or a clock.
const LEASE_SECONDS: f64 = 30.0;
const MODEL_PREFIX: &str = "Hello";
const MODEL_TEXT: &str = "Hello, how can I help you?";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_redis_readonly_process_contract() {
    run(Kind::Postgres).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_redis_readonly_process_contract() {
    run(Kind::Mysql).await;
}

async fn run(kind: Kind) {
    assert!(
        cfg!(target_os = "macos"),
        "cluster process contract requires macOS sandbox-exec"
    );
    let root = tempfile::tempdir().unwrap();
    process::red_probe(root.path());
    let redis = Redis::empty(match kind {
        Kind::Postgres => 0,
        Kind::Mysql => 1,
    })
    .await;
    let database = Database::provision_measured(kind).await;
    let scoped = database.scoped.clone();
    // Cleanup is outside the spawned task so an assertion still drops the owned SQL namespace,
    // after the children and the scoped observer have all exited.
    let result = tokio::spawn(async move {
        contract(kind, scoped, redis, root.path()).await;
    })
    .await;
    database.clean().await;
    result.unwrap();
}

async fn contract(kind: Kind, scoped: Scoped, redis: Redis, root: &Path) {
    let product = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    scoped.seed_product(PRODUCT, &public_key(&product)).await;
    let mut sql = scoped.observe().await;
    let transport = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let transport_pem = transport.to_pkcs8_pem(LineEnding::LF).unwrap();
    let transport_public = public_key(&transport);
    let master_key = Zeroizing::new(rand::random::<[u8; 32]>());
    let master = Zeroizing::new(STANDARD.encode(master_key.as_slice()));
    let config = json!({
        "server": {
            "deployment_mode": "cluster", "host": "127.0.0.1", "port": 0,
            "local_devices": "deny", "transport_key": "${CLUSTER_FIXTURE_TRANSPORT_KEY}",
            "master_keys": {"active": "fixture", "keys": [
                {"kid": "fixture", "key": "${CLUSTER_FIXTURE_MASTER_KEY}"}
            ]},
        },
        "auth": {"allow_product_registration": false},
        "components": {"store": scoped.config(), "message_bus": redis.config()},
    });
    let launch = || {
        let mut node = Node::start(
            root,
            &config,
            &[
                ("CLUSTER_FIXTURE_TRANSPORT_KEY", transport_pem.as_str()),
                ("CLUSTER_FIXTURE_MASTER_KEY", &master),
                ("CLUSTER_FIXTURE_SQL_DSN", &scoped.dsn),
                ("CLUSTER_FIXTURE_REDIS_PASSWORD", redis.password()),
            ],
        );
        node.ready(kind.name());
        node
    };
    // The Mock holds the next fragment until the observer sees all of "Hello".
    // A random key beginning with its suffix would make the stream redactor
    // hold that suffix until the next fragment, leaving both sides waiting.
    let mut model_key = zeroize::Zeroizing::new(String::from("fixture-"));
    URL_SAFE_NO_PAD.encode_string(rand::random::<[u8; 32]>(), &mut model_key);
    let mock = Mock::start(root, &model_key);
    let mut first = launch();
    let signer = SigningKey::<Sha256>::new(product);
    let token = jwt(&signer, 1);
    let stale = jwt(&signer, 2);
    let denied = json!({"request_id": "unauthorized"});
    for auth in [None, Some(stale.as_str())] {
        assert_eq!(
            http::request(
                first.address,
                "POST",
                "/sessions/create",
                auth,
                Some(&denied),
                401
            )["error"]["code"],
            "UNAUTHORIZED"
        );
    }

    // Start the Stop target with only the first engine PID online, so its
    // original model request and SQL lease are unambiguously owned by that PID.
    let stopping = Run::start(&first, &mock, &mut sql, &token, "stop").await;
    #[cfg(unix)]
    let shutting_down = Run::start(&first, &mock, &mut sql, &token, "shutdown").await;
    let mut second = launch();
    assert_ne!(first.pid(), second.pid());
    assert_ne!(first.address, second.address);
    first.ready(kind.name());
    for node in [&first, &second] {
        let registration = json!({"product_id": PRODUCT, "name": "registration must be closed"});
        assert_eq!(
            post(node, "/v1/products", &token, &registration, 404)["error"],
            "NOT_FOUND"
        );
        let key = http::request(node.address, "GET", "/v1/transport-key", None, None, 200);
        assert!(
            key["public_key_pem"] == transport_public,
            "replica did not return the injected transport public key"
        );
    }

    let creation = json!({"request_id": "shared-create"});
    let (first_receipt, second_receipt) = thread::scope(|scope| {
        let pending = scope.spawn(|| post(&first, "/sessions/create", &token, &creation, 200));
        let second_receipt = post(&second, "/sessions/create", &token, &creation, 200);
        (pending.join().unwrap(), second_receipt)
    });
    let session = first_receipt["session_id"].as_str().expect("created session ID");
    assert_eq!(first_receipt, json!({
        "request_id": "shared-create", "session_id": session, "main_agent_id": "m", "status": "created",
    }));
    assert_eq!(second_receipt, first_receipt);
    let facts = sql.facts(session).await;
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].kind, "session.created");
    for node in [&first, &second] {
        let status = post(node, "/sessions/status/read", &token, &json!({"session_ids": [session]}), 200);
        assert_eq!(status["items"], json!([{
            "session_id": session, "result": "ok", "lifecycle": "active",
            "activity": "idle", "main_agent_id": "m", "pending_block_count": 0,
            "summary": {
                "rev": 1, "working": false, "agent_rev": 1, "last_completed": null,
                "last_outcome": null, "last_activity_at": null, "attention": [],
            },
        }]));
    }

    let completing = match kind {
        Kind::Postgres => {
            let config = scoped.config();
            let schema = config["config"]["schema"].as_str().unwrap();
            let store = anywhere_engine_store::providers::postgres::PostgresProvider::connect_dsn(
                &scoped.dsn, schema, std::num::NonZeroU32::MIN, BUDGET,
            ).await.unwrap();
            receive_encrypted_input(&store, [&first, &second], &mock, &mut sql, &token, session, &model_key).await
        }
        Kind::Mysql => {
            let store = anywhere_engine_store::providers::mysql::MysqlProvider::connect_dsn(
                &scoped.dsn, std::num::NonZeroU32::MIN, BUDGET,
            ).await.unwrap();
            receive_encrypted_input(&store, [&first, &second], &mock, &mut sql, &token, session, &model_key).await
        }
    };
    // The Stop Run's lease identifies the first replica. Observe from the node
    // that did not acquire the completing Run's lease.
    let observer = if completing.lease.holder == stopping.lease.holder {
        &second
    } else {
        &first
    };
    let peer = if observer.pid() == first.pid() { &second } else { &first };
    let (mut stream, initial, preview) = completing.observe(observer, &token);
    assert!(
        redis.key_count().await > 0,
        "observation must use its configured Redis logical DB"
    );
    // Recover a lost receipt by reading the original input on the other node.
    let receipt_view = post(
        &second,
        "/sessions/timeline/read",
        &token,
        &json!({"session_id": completing.session}),
        200,
    );
    let input = receipt_view["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "input" && item["request_id"] == completing.request_id)
        .expect("the original submission is visible across nodes");
    assert_eq!(input["run_id"], completing.id);
    assert_eq!(
        input["input"],
        json!({"kind": "message", "text": "Hi there", "attachments": []})
    );
    let client = reqwest::Client::builder().no_proxy().pool_max_idle_per_host(0).build().unwrap();
    let mut product_stream = session_events::SessionEvents::subscribe(
        &client, &format!("http://{}", observer.address), &token, &completing.session,
        &initial["observation_cursor"], BUDGET,
    ).await;
    let (cursor, _) = product_stream.until(|event, _| {
        assert_eq!(event, "live_snapshot");
        true
    }).await;
    assert!(cursor.is_none());
    let text = completing
        .observe_held_text(&mock, &mut sql, &mut stream, &initial["snapshot"], &preview, "complete")
        .await;
    let mut live = Value::Null;
    let (cursor, _) = product_stream.until(|event, data| {
        held_text_complete(&mut live, event, data)
    }).await;
    assert!(cursor.is_none());
    assert_eq!(live["item_id"], text.key);
    assert_eq!(live["text"], MODEL_PREFIX);
    drop(product_stream);
    assert_cross_node_resume(&client, observer, peer, &token, &completing, &initial, &live).await;
    mock.release(completing.call);
    let terminal = text.until_retired(
        &mut stream,
        "committed model answer and live text retirement",
        |docs| {
            has_update_item(docs, |entry| {
                entry["kind"] == "assistant_message"
                    && entry["run_id"] == completing.id
                    && entry["text"] == MODEL_TEXT
                    && text.is_replaced_by(entry)
            })
        },
        |docs| has_run_ending(docs, &completing, "completed"),
    );
    assert_idle(&terminal["snapshot"]);
    assert_eq!(terminal["snapshot"]["agents"][0]["last_completed"]["run_id"], completing.id);
    assert!(terminal["snapshot"]["agents"][0]["rev"].as_u64().unwrap()
        > initial["snapshot"]["agents"][0]["rev"].as_u64().unwrap());
    drop(stream);
    text.assert_gone(observer, &token, &completing);
    assert_completed(&mut sql, &completing).await;
    let timeline = completing.timeline(&second, &token);
    assert_eq!(timeline["snapshot"]["agents"][0]["last_completed"]["run_id"], completing.id);
    assert_eq!(timeline, completing.timeline(&first, &token));
    assert_public_ending(&second, &token, &completing, "completed");
    assert_eq!(mock.states("complete"), ["released"]);
    assert_new_input_after_read([&first, &second], &mock, &mut sql, &token, &completing).await;

    let (mut stop_stream, opening, preview) = stopping.observe(&second, &token);
    let running = &opening["snapshot"];
    let text = stopping
        .observe_held_text(&mock, &mut sql, &mut stop_stream, running, &preview, "stop")
        .await;
    let (now, lease) = sql.lease(&stopping.session).await;
    let lease = lease.expect("original Stop target still holds a lease");
    assert!(lease.same_owner(&stopping.lease) && lease.expires_at > now);
    let response = post(
        &second,
        "/sessions/stop",
        &token,
        &json!({"session_id": stopping.session, "run_id": running["agents"][0]["run_id"]}),
        200,
    );
    assert_eq!(
        response,
        json!({"status": "accepted", "run_id": stopping.id})
    );
    assert!(sql.lease(&stopping.session).await.1.is_none());
    // The fixture never releases this reply. `cancelled` requires the original
    // engine connection to close after the prefix but before the reply ends.
    mock.wait_state("stop", &["cancelled"]);
    let stopped = sql.facts(&stopping.session).await;
    let model = only(&stopped, "model.call");
    let ending = only(&stopped, "run.ended");
    assert_eq!(model.run_id.as_deref(), Some(stopping.id.as_str()));
    assert_eq!(model.content["outcome"], "interrupted");
    assert_eq!(model.content["stopped_by"], "user");
    assert_eq!(model.content["message"]["content"], MODEL_PREFIX);
    assert_eq!(ending.run_id, model.run_id);
    assert_eq!(ending.content["outcome"], "interrupted");
    assert_eq!(ending.content["stop_reason"]["kind"], "user_stopped");
    assert!(
        ending.occurred_at < lease.expires_at,
        "Stop did not revoke the still-valid lease"
    );
    let started = only(&stopped, "run.started");
    assert_eq!(started.run_id, ending.run_id);
    assert!(started.seq < model.seq && model.seq < ending.seq);
    let interrupted = text.until_retired(
        &mut stop_stream,
        "committed Stop and live text retirement",
        |docs| {
            has_update_item(docs, |entry| {
                entry["kind"] == "assistant_message"
                    && entry["run_id"] == stopping.id
                    && entry["text"] == MODEL_PREFIX
                    && entry["stopped_by"] == "user"
                    && text.is_replaced_by(entry)
            })
        },
        |docs| has_update_item(docs, |entry| {
            entry["kind"] == "run"
                && entry["run_id"] == stopping.id
                && entry["outcome"] == "interrupted"
                && entry["stop_reason"]["kind"] == "user_stopped"
        }),
    );
    assert_idle(&interrupted["snapshot"]);
    assert!(interrupted["snapshot"]["agents"][0]["rev"].as_u64().unwrap()
        > running["agents"][0]["rev"].as_u64().unwrap());
    drop(stop_stream);
    text.assert_gone(&second, &token, &stopping);
    assert_public_ending(&first, &token, &stopping, "interrupted");
    first.ready(kind.name());
    second.ready(kind.name());

    #[cfg(unix)]
    {
        let original_pid = first.pid();
        assert_sigterm_handoff(first, &mut second, &shutting_down, &mock, &mut sql, &token, kind)
            .await;
        first = launch();
        assert_ne!(first.pid(), original_pid);
        assert_ne!(first.pid(), second.pid());
        round_robin_smoke(root, [&first, &second], &mock, &mut sql, &token, kind, &shutting_down)
            .await;
    }
    #[cfg(not(unix))]
    round_robin_smoke(root, [&first, &second], &mock, &mut sql, &token, kind, &completing).await;
    second.stop();

    // The original PID acquires this lease before the second process starts.
    // The second process is already serving when the original crashes.
    let crashed = Run::start(&first, &mock, &mut sql, &token, "crash").await;
    let mut survivor = launch();
    assert_ne!(survivor.pid(), first.pid());
    let (now, current) = sql.lease(&crashed.session).await;
    let current = current.expect("the original node still holds the crashed target's lease");
    assert!(current.same_owner(&crashed.lease) && current.expires_at > now);
    let recovery_started = Instant::now();
    first.crash();
    let (now, frozen) = sql.lease(&crashed.session).await;
    let frozen = frozen.expect("a process crash must leave the committed lease in SQL");
    assert!(frozen.same_owner(&crashed.lease) && frozen.expires_at >= crashed.lease.expires_at);
    assert!(frozen.expires_at > now);
    mock.wait_state("crash", &["cancelled"]);
    check_until_expiry(&mut sql, &mock, &crashed, &frozen).await;

    let resumed_call = mock.wait_state("crash", &["cancelled", "held"]);
    eprintln!("{} crash to resumed model: {:.3}s", kind.name(), recovery_started.elapsed().as_secs_f64());
    assert_ne!(resumed_call, crashed.call);
    let (now, new) = sql.lease(&crashed.session).await;
    let new = new.expect("resumed model call must have a real lease");
    assert!(now >= frozen.expires_at && new.expires_at > now);
    assert!(new.holder != frozen.holder && new.token != frozen.token);
    // Check the original deadline against the new lease term even if takeover
    // occurred between the final two pre-expiry polls.
    assert!(
        new.expires_at >= frozen.expires_at + LEASE_SECONDS,
        "new lease was granted before old expiry"
    );
    let facts = sql.facts(&crashed.session).await;
    assert_eq!(
        only(&facts, "run.started").run_id.as_deref(),
        Some(crashed.id.as_str())
    );
    assert!(!facts.iter().any(|fact| fact.kind == "run.ended"));

    let token = jwt(&signer, 1);
    match kind {
        Kind::Postgres => {
            let config = scoped.config();
            let schema = config["config"]["schema"].as_str().unwrap();
            let store = anywhere_engine_store::providers::postgres::PostgresProvider::connect_dsn(
                &scoped.dsn, schema, std::num::NonZeroU32::MIN, BUDGET,
            ).await.unwrap();
            assert_stale_commit_denied(&store, &mut sql, &survivor, &token, &crashed, &frozen, &new)
                .await;
        }
        Kind::Mysql => {
            let store = anywhere_engine_store::providers::mysql::MysqlProvider::connect_dsn(
                &scoped.dsn, std::num::NonZeroU32::MIN, BUDGET,
            ).await.unwrap();
            assert_stale_commit_denied(&store, &mut sql, &survivor, &token, &crashed, &frozen, &new)
                .await;
        }
    }
    assert_eq!(mock.states("crash"), ["cancelled", "held"]);
    let (mut resumed_stream, running, _) = crashed.observe(&survivor, &token);
    assert_eq!(running["snapshot"]["agents"][0]["run_id"], crashed.id);
    mock.release(resumed_call);
    let ended =
        resumed_stream.until_committed(|update| has_run_ending(update, &crashed, "completed"));
    assert_idle(&ended["snapshot"]);
    assert_eq!(ended["snapshot"]["agents"][0]["last_completed"]["run_id"], crashed.id);
    drop(resumed_stream);
    let ended_at = assert_completed(&mut sql, &crashed).await;
    assert!(ended_at >= frozen.expires_at);
    assert_public_ending(&survivor, &token, &crashed, "completed");
    assert_eq!(mock.states("crash"), ["cancelled", "released"]);
    assert_eq!(mock.states("stop"), ["cancelled"]);
    assert_eq!(
        only(&sql.facts(&stopping.session).await, "run.ended").content["outcome"],
        "interrupted"
    );
    survivor.ready(kind.name());
    survivor.stop();

    catalogue_child_takeover(&launch, &signer, &mut sql, kind, &scoped).await;

    let mut sql = scoped.observe_metrics().await;
    let token = jwt(&signer, 1);
    match kind {
        Kind::Postgres => {
            let config = scoped.config();
            let schema = config["config"]["schema"].as_str().unwrap();
            let store = anywhere_engine_store::providers::postgres::PostgresProvider::connect_dsn(
                &scoped.dsn, schema, std::num::NonZeroU32::MIN, BUDGET,
            ).await.unwrap();
            check_process_directory_resume(kind, &store, &mut sql, &launch, &token, &master_key).await;
            #[cfg(unix)]
            background_device::surviving_node_settles(&store, &mut sql, &launch, root,
                &token, &transport_public, &mock, kind).await;
        }
        Kind::Mysql => {
            let store = anywhere_engine_store::providers::mysql::MysqlProvider::connect_dsn(
                &scoped.dsn, std::num::NonZeroU32::MIN, BUDGET,
            ).await.unwrap();
            check_process_directory_resume(kind, &store, &mut sql, &launch, &token, &master_key).await;
            #[cfg(unix)]
            background_device::surviving_node_settles(&store, &mut sql, &launch, root,
                &token, &transport_public, &mock, kind).await;
        }
    }
}

async fn receive_encrypted_input(
    store: &impl anywhere_engine_store::store::LeaseStore,
    [key_node, writer]: [&Node; 2],
    mock: &Mock,
    sql: &mut Observer,
    jwt: &str,
    session: &str,
    model_key: &str,
) -> Run {
    let key = http::request(key_node.address, "GET", "/v1/transport-key", None, None, 200);
    let transport_key = key["public_key_pem"].as_str().unwrap();
    let request_id = "send-complete";
    let mut message = model_input(session, request_id, mock.address, "complete");
    message["config"]["models"][0]["api_key"] = seal(transport_key, model_key);
    let lease = store.acquire_lease(session, "m", "fixture-pending-input")
        .await.unwrap().expect("fixture holds the idle session while replaying its input");
    let accepted = json!({"request_id":request_id,"status":"accepted"});
    assert_eq!(post(writer, "/sessions/inputs/submit", jwt, &message, 200), accepted);
    assert_eq!(post(key_node, "/sessions/inputs/submit", jwt, &message, 200), accepted);
    let mut changed = message.clone();
    changed["input"]["text"] = json!("This pending retry must not replace the first message");
    assert_eq!(post(key_node, "/sessions/inputs/submit", jwt, &changed, 200), accepted);
    let receipt = json!({"session_id":session,"request_id":request_id});
    for node in [key_node, writer] {
        assert_eq!(post(node, "/sessions/inputs/read", jwt, &receipt, 200),
            json!({"request_id":request_id,"status":"queued"}));
        let timeline = post(node, "/sessions/timeline/read", jwt, &json!({"session_id":session}), 200);
        let queued = timeline["snapshot"]["queued_inputs"].as_array().unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0]["request_id"], request_id);
    }
    assert!(store.release_lease(session, "m", &lease.token).await.unwrap());
    let run = Run::wait_held(mock, sql, session.into(), request_id.into(), "complete").await;
    let facts = sql.facts(session).await;
    let mut inputs = facts.iter().filter(|fact| {
        fact.kind == "input.received" && fact.content["kind"] == "user_message"
    });
    let input = inputs.next().expect("the original user input was read");
    assert_eq!(input.content["request_id"], request_id);
    assert!(inputs.next().is_none(), "cross-node replay duplicated the user input");
    let secret = &input.content["config"]["models"][0]["api_key"]["$secret"];
    assert!(secret.get("ct").and_then(Value::as_str).is_some());
    assert!(!input.content.to_string().contains(model_key));
    assert!(!input.content.to_string().contains("$enc"));
    for node in [key_node, writer] {
        assert_eq!(post(node, "/sessions/inputs/read", jwt, &receipt, 200),
            json!({"request_id":request_id,"status":"read"}));
    }
    run
}

async fn assert_new_input_after_read(
    [writer, reader]: [&Node; 2],
    mock: &Mock,
    sql: &mut Observer,
    jwt: &str,
    original: &Run,
) {
    let target = json!({"session_id":original.session,"request_id":original.request_id});
    let read = json!({"request_id":original.request_id,"status":"read"});
    assert_eq!(post(reader, "/sessions/inputs/read", jwt, &target, 200), read);

    let text = "A new message using the original request ID";
    let mut message = target.clone();
    message["input"] = json!({"kind":"message","text":text});
    assert_eq!(
        post(writer, "/sessions/inputs/submit", jwt, &message, 200),
        json!({"request_id":original.request_id,"status":"accepted"}),
    );
    let call = mock.wait_state("complete", &["released", "held"]);
    mock.send_delta(call);
    mock.release(call);

    let facts = tokio::time::timeout(BUDGET, async {
        loop {
            let facts = sql.facts(&original.session).await;
            if facts.iter().filter(|fact| fact.kind == "run.ended").count() >= 2 {
                return facts;
            }
            tokio::time::sleep(POLL).await;
        }
    }).await.expect("same-number submission must reach its own terminal commit");
    let inputs: Vec<_> = facts.iter().filter(|fact| {
        fact.kind == "input.received" && fact.content["kind"] == "user_message"
    }).collect();
    assert_eq!(inputs.len(), 2);
    for input in &inputs {
        assert_eq!(input.content["request_id"], original.request_id);
    }
    assert_eq!(inputs[0].run_id.as_deref(), Some(original.id.as_str()));
    let new_run = inputs[1].run_id.as_deref().expect("the second input belongs to a Run");
    assert_ne!(new_run, original.id);
    let endings: Vec<_> = facts.iter().filter(|fact| fact.kind == "run.ended").collect();
    assert_eq!(endings.len(), 2);
    assert_eq!(endings[1].run_id.as_deref(), Some(new_run));
    assert_eq!(endings[1].content["outcome"], "completed");

    let timeline = original.timeline(reader, jwt);
    let input = timeline["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "input" && item["run_id"] == new_run)
        .expect("the second input is visible on the other node");
    assert_eq!(input["request_id"], original.request_id);
    assert_eq!(input["input"]["text"], text);
    assert_eq!(post(reader, "/sessions/inputs/read", jwt, &target, 200), read);
}

async fn assert_cross_node_resume(
    client: &reqwest::Client,
    observer: &Node,
    peer: &Node,
    jwt: &str,
    run: &Run,
    initial: &Value,
    live: &Value,
) {
    let request_id = "input-while-disconnected";
    let request = json!({"session_id":run.session,"request_id":request_id,
        "input":{"kind":"message","text":"Queued while disconnected"}});
    assert_eq!(post(observer, "/sessions/inputs/submit", jwt, &request, 200),
        json!({"request_id":request_id,"status":"accepted"}));
    let queued = run.timeline(peer, jwt);
    assert_ne!(queued["observation_cursor"], initial["observation_cursor"]);
    let mut resumed = session_events::SessionEvents::subscribe(
        client, &format!("http://{}", peer.address), jwt, &run.session,
        &initial["observation_cursor"], BUDGET,
    ).await;
    let (cursor, opening) = resumed.until(|event, _| {
        assert_eq!(event, "live_snapshot");
        true
    }).await;
    assert!(cursor.is_none());
    assert!(opening["items"].as_array().unwrap().contains(live));
    let (cursor, update) = resumed.until(|event, _| {
        if event == "live" || event == "live_remove" { return false; }
        assert_eq!(event, "update");
        true
    }).await;
    assert_eq!(cursor.as_deref(), queued["observation_cursor"].as_str());
    assert_eq!(update["snapshot"]["queued_inputs"], queued["snapshot"]["queued_inputs"]);
    assert_eq!(update["snapshot"]["queued_inputs"][0]["request_id"], request_id);
    assert!(!has_update_item(&update, |item| item["request_id"] == run.request_id));
    assert_eq!(update["snapshot"]["agents"][0]["run_id"], run.id);

    let arrival = queued["snapshot"]["queued_inputs"][0]["arrival"].as_i64().unwrap();
    let withdrawal = json!({
        "session_id":run.session, "input_request_id":request_id, "expected_arrival":arrival,
    });
    let mut delayed = withdrawal.clone();
    delayed["expected_arrival"] = json!(arrival + 1);
    assert_eq!(post(observer, "/sessions/inputs/withdraw", jwt, &delayed, 400)["error"]["code"], "INPUT_NOT_FOUND");
    assert_eq!(run.timeline(peer, jwt)["snapshot"]["queued_inputs"], queued["snapshot"]["queued_inputs"]);

    assert_eq!(post(observer, "/sessions/inputs/withdraw", jwt, &withdrawal, 200),
        json!({"input_request_id":request_id,"status":"withdrawn"}));
    let (next_cursor, withdrawn) = resumed.until(|event, update| {
        event == "update" && update["snapshot"]["queued_inputs"] == json!([])
    }).await;
    assert_ne!(cursor, next_cursor);
    assert_eq!(next_cursor.as_deref(), run.timeline(peer, jwt)["observation_cursor"].as_str());
    assert_eq!(withdrawn["snapshot"]["agents"][0]["run_id"], run.id);
}

async fn assert_stale_commit_denied(
    store: &(impl anywhere_engine_store::store::RunCommitStore
          + anywhere_engine_store::store::RunIntakeStore),
    sql: &mut Observer,
    survivor: &Node,
    jwt: &str,
    run: &Run,
    old: &Lease,
    new: &Lease,
) {
    use anywhere_engine_store::store::{LeaseToken, RunCommit, StoreError};

    let old_token = LeaseToken::from_test_database(old.token.clone());
    let new_token = LeaseToken::from_test_database(new.token.clone());
    let active = store
        .read_run_snapshot(&run.session, "m", &run.id, &new_token)
        .await
        .expect("the successor's credential can read the active Run");
    let before = sql.facts(&run.session).await;
    let timeline = run.timeline(survivor, jwt);
    assert_eq!(timeline["snapshot"]["agents"][0]["run_id"], run.id);
    assert!(before.iter().all(|fact| fact.kind != "run.ended"));
    let rows = observation_completed_run("stale-lease-fixture");
    let candidate = RunCommit {
        product_id: PRODUCT,
        session_id: &run.session,
        agent_id: "m",
        run_id: &run.id,
        lease: &old_token,
        expected: active.version,
        rows: &rows,
    };
    assert_eq!(store.confirm_run_commit(candidate).await.unwrap(), None);
    assert!(matches!(
        store.commit_run(candidate).await,
        Err(StoreError::LeaseDenied)
    ));
    assert_eq!(store.confirm_run_commit(candidate).await.unwrap(), None);
    let after = sql.facts(&run.session).await;
    assert_eq!(after.len(), before.len());
    assert!(
        after.iter().zip(&before).all(|(actual, previous)| {
            actual.seq == previous.seq
                && actual.kind == previous.kind
                && actual.run_id == previous.run_id
                && actual.occurred_at == previous.occurred_at
                && actual.content == previous.content
        }),
        "a denied commit changed durable facts"
    );
    assert!(
        run.timeline(survivor, jwt) == timeline,
        "a denied commit changed the public projection"
    );
    let (_, lease) = sql.lease(&run.session).await;
    assert!(lease.is_some_and(|lease| lease.same_owner(new)));
}

#[cfg(unix)]
async fn assert_sigterm_handoff(
    original: Node,
    survivor: &mut Node,
    run: &Run,
    mock: &Mock,
    sql: &mut Observer,
    token: &str,
    kind: Kind,
) {
    let (now, lease) = sql.lease(&run.session).await;
    let lease = lease.expect("the original node still holds the active Run");
    assert!(lease.same_owner(&run.lease) && lease.expires_at > now);
    assert_eq!(mock.states("shutdown"), ["held"]);
    let started = Instant::now();
    original.terminate();

    let resumed = mock.wait_state("shutdown", &["cancelled", "held"]);
    eprintln!(
        "{} SIGTERM to resumed model: {:.3}s",
        kind.name(),
        started.elapsed().as_secs_f64()
    );
    assert_ne!(resumed, run.call);
    let (now, lease) = sql.lease(&run.session).await;
    let lease = lease.expect("the survivor holds the resumed Run");
    assert_ne!(lease.holder, run.lease.holder);
    assert_ne!(lease.token, run.lease.token);
    assert!(lease.expires_at > now);
    let facts = sql.facts(&run.session).await;
    assert_eq!(
        only(&facts, "run.started").run_id.as_deref(),
        Some(run.id.as_str())
    );
    assert!(facts.iter().all(|fact| fact.kind != "run.ended"));

    let (mut stream, opening, _) = run.observe(survivor, token);
    assert_eq!(opening["snapshot"]["agents"][0]["run_id"], run.id);
    mock.release(resumed);
    let ended = stream.until_committed(|update| has_run_ending(update, run, "completed"));
    assert_idle(&ended["snapshot"]);
    assert_eq!(
        ended["snapshot"]["agents"][0]["last_completed"]["run_id"],
        run.id
    );
    drop(stream);
    assert_completed(sql, run).await;
    assert_public_ending(survivor, token, run, "completed");
    assert_eq!(mock.states("shutdown"), ["cancelled", "released"]);
    survivor.ready(kind.name());
}

// @proves DO-12
async fn check_process_directory_resume<S>(
    kind: Kind,
    store: &S,
    sql: &mut Observer,
    launch: &impl Fn() -> Node,
    token: &str,
    master_key: &[u8; 32],
)
where
    S: anywhere_engine_store::store::CreateSessionWithBackground
        + anywhere_engine_store::store::ScheduledAdmissionStore
        + anywhere_engine_store::store::LeaseStore
        + anywhere_engine_store::store::RunIntakeStore
        + anywhere_engine_store::store::RunCommitStore
        + anywhere_engine_store::store::process_reads::ProcessReadStore
        + anywhere_engine_store::store::background_process::BackgroundProcessStore,
{
    use anywhere_engine_store::store::{
        BackgroundProcessTiming, CreationBackground, NewSession, PreparedUserMessage, ProductSource,
        RunCommit, RunCommitOutcome, RunRowKind, RunWriteGuard, SessionAdmission,
        background_process::{BackgroundProcessKey, BackgroundProcessObservation,
            BackgroundProcessSettlement, BackgroundProcessTerminal, BackgroundSettlementOutcome},
        observe::ObserveAuthorization,
    };

    const AGENT: &str = "m";
    const RUN: &str = "process-directory-run";
    const PROCESS: &str = "fixture-process";
    const CALL: &str = "fixture-start-call";
    const EXECUTION_CALL: &str = "fixture-device-execution";
    const RESTART_CALL: &str = "fixture-restart-call";
    const RESTART_EXECUTION_CALL: &str = "fixture-device-restart-execution";
    const DIRECTORY: &str = "/v1/sessions/processes/directory";
    const UPDATES: &str = "/v1/sessions/processes/directory/updates";
    const LAST: i32 = 1136;
    let product = ProductSource {
        product_id: PRODUCT, product_auth_version: 1, product_key_version: 1, expires_at: f64::MAX,
    };
    // This fixture submits directly to the Store, which receives the sealed form (CF-17).
    let nonce = rand::random::<[u8; 12]>();
    let mut ciphertext = Zeroizing::new(serde_json::to_vec(&rand::random::<u128>().to_string()).unwrap());
    LessSafeKey::new(UnboundKey::new(&AES_256_GCM, master_key).unwrap())
        .seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(b"fixture"), &mut *ciphertext)
        .unwrap();
    let device_token = json!({"$secret":{
        "kid":"fixture", "nonce":URL_SAFE_NO_PAD.encode(nonce), "ct":URL_SAFE_NO_PAD.encode(ciphertext.as_slice()),
    }});
    let config = json!({
        "devices":{"list":[{"id":"fixture-device","type":"http","device_id":"device-stable",
            "root":"/fixture","base_url":"http://127.0.0.1:9","token":device_token}]},
        "workspaces":{"active":"fixture-workspace","list":[{
            "id":"fixture-workspace","device":"fixture-device","path":"/fixture",
        }]},
        "agent":{"name":AGENT,"model_policy":{"model_id":"fixture-model"}},
        "models":[{"id":"fixture-model","name":"fixture-model","provider":"openai-responses",
            "base_url":"http://127.0.0.1:9/v1"}],
    });
    let mut payload_sizes = Vec::new();
    let mut page_reads = Vec::new();
    let mut process_reads = Vec::new();
    for history_first in [1001, 1] {
        let history_count = LAST - history_first + 1;
        let request_id = format!("process-directory-source-{history_count}");
        let SessionAdmission::Created(session) = store.create_session_current(NewSession {
            product, request_id: &request_id, main_agent_id: AGENT, metadata: None,
        }, CreationBackground::default()).await.unwrap() else { panic!("expected fresh session") };
        store.submit_pending_message(PreparedUserMessage {
            product, session_id: &session, agent_id: AGENT, request_id: "process-directory-input",
            title: None, body: "Start a background process", config: config.as_object().unwrap(), metadata: None,
        }).await.unwrap();
        let lease = store.acquire_lease(&session, AGENT, "process-directory-fixture")
            .await.unwrap().unwrap().token;
        let opened = store.open_run(&session, AGENT, RUN, &lease).await.unwrap().unwrap();
        let rows = [
            observation_row(RunRowKind::StepStarted, "process-step", json!({})),
            observation_row(RunRowKind::ModelCall, "process-model", json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "message":{"role":"assistant","content":"","tool_calls":[{
                    "id":CALL,"name":"Bash","arguments":{},
                },{
                    "id":RESTART_CALL,"name":"Bash","arguments":{},
                }]},
            })),
            observation_row(RunRowKind::ToolDispatched, CALL, json!({
                "call_id":CALL,"arguments":{},"allow_basis":{"kind":"fixture"},
            })),
            observation_row(RunRowKind::ToolEnded, "process-started", json!({
                "call_id":CALL,"outcome":"completed",
                "message":{"role":"tool","tool_call_id":CALL,"content":"Process started"},
                "background_process":{
                    "process_id":PROCESS,"execution_call_id":EXECUTION_CALL,"workspace":"fixture-workspace",
                    "device_id":"fixture-device","stable_device_id":"device-stable",
                    "runtime_instance_id":"fixture-runtime","note":"Fixture process",
                    "reason":"inbox","log_path":"/fixture/process.log",
                },
            })),
        ];
        let registration = RunCommit {
            product_id: PRODUCT, session_id: &session, agent_id: AGENT, run_id: RUN,
            lease: &lease, expected: opened.snapshot.version, rows: &rows,
        };
        sql.seed_cold_process_history(PRODUCT, &session, AGENT, history_first, LAST).await;
        let baseline = sql.long_session_metrics().await;
        let RunCommitOutcome::Committed { version: registered_version, .. } =
            store.commit_run(registration).await.unwrap()
        else { panic!("expected original registration to commit") };
        let after_registration = sql.long_session_metrics().await;
        let key = BackgroundProcessKey {
            product_id: PRODUCT.into(), session_id: session.clone(), agent_id: AGENT.into(), process_id: PROCESS.into(),
        };
        let original = store.background_process(&key).await.unwrap().unwrap().identity;
        let first = launch();
        let second = launch();
        let before_open = sql.long_session_metrics().await;
        let started = Instant::now();
        let opening = post(&first, DIRECTORY, token, &json!({"session_id":session}), 200);
        let open_elapsed = started.elapsed();
        let after_open = sql.long_session_metrics().await;
        let [registered] = opening["registered"]["entries"].as_array().unwrap().as_slice()
            else { panic!("expected one registered process") };
        assert_eq!(registered["call_id"], EXECUTION_CALL);
        assert_eq!(registered["registered"], true);
        assert_process_page(&opening["history"], LAST);
        let started = Instant::now();
        let history = post(&first, DIRECTORY, token, &json!({
            "session_id":session, "before":opening["history"]["before"],
        }), 200);
        let page_elapsed = started.elapsed();
        let after_page = sql.long_session_metrics().await;
        let page_work = [
            after_open.process_directory_reads - before_open.process_directory_reads,
            after_page.process_directory_reads - after_open.process_directory_reads,
        ];
        assert!(page_work.into_iter().all(|count| count > 0));
        page_reads.push(page_work);
        assert_process_page(&history["page"], LAST - 64);
        let cursor = opening["observation_cursor"].as_str().unwrap();
        let before_replay = sql.long_session_metrics().await;
        let RunCommitOutcome::AlreadyCommitted { receipt } = store.commit_run(registration).await.unwrap()
        else { panic!("expected the original commit receipt") };
        let after_replay = sql.long_session_metrics().await;
        assert_eq!(receipt.version, registered_version);
        assert_eq!(post(&second, DIRECTORY, token, &json!({
            "session_id":session,"observation_cursor":cursor,
        }), 200), json!({"entries":[],"observation_cursor":cursor}));
        let after_replay_read = sql.long_session_metrics().await;

        // Commit through the same Store port as the Device waiter, without the server's Redis publication.
        let settlement = || BackgroundProcessSettlement {
            expected: original.clone(),
            body: "Completed".into(),
            terminal: BackgroundProcessTerminal::Exited {
                observation: BackgroundProcessObservation {
                    process_id: PROCESS.into(), stable_device_id: "device-stable".into(),
                    runtime_instance_id: "fixture-runtime".into(),
                },
                exit_code: Some(0), terminated: false,
                timing: BackgroundProcessTiming { started_at: None, finished_at: None, duration_ms: None },
            },
        };
        let timeline_request = json!({"session_id":session});
        let timeline = post(&second, "/sessions/timeline/read", token, &timeline_request, 200);
        sql.reject_process_directory_updates(true).await;
        let rejected = store.settle_background_process(settlement(), RunWriteGuard::unrestricted()).await;
        let after_rejected_settlement = sql.long_session_metrics().await;
        sql.reject_process_directory_updates(false).await;
        assert!(rejected.is_err(), "the fixture rejects the final directory write");
        assert_eq!(post(&second, "/sessions/timeline/read", token, &timeline_request, 200), timeline);
        assert_eq!(post(&second, DIRECTORY, token, &timeline_request, 200), opening);
        assert_eq!(post(&second, DIRECTORY, token, &json!({
            "session_id":session, "observation_cursor":cursor,
        }), 200), json!({"entries":[], "observation_cursor":cursor}));

        let before_settlement = sql.long_session_metrics().await;
        let started = Instant::now();
        let BackgroundSettlementOutcome::Settled { directory_revision, .. } = store
            .settle_background_process(settlement(), RunWriteGuard::unrestricted()).await.unwrap()
            else { panic!("expected a committed process settlement") };
        let after_settlement = sql.long_session_metrics().await;
        let mut resumed = http::Stream::subscribe(second.address, UPDATES, token, &session, cursor);
        let (event, changes) = resumed.next_update(Instant::now() + BUDGET, "committed process settlement");
        let update_elapsed = started.elapsed();
        let after_backfill = sql.long_session_metrics().await;
        assert_eq!(event, "changes");
        let [entry] = changes["entries"].as_array().unwrap().as_slice()
            else { panic!("expected one process change: {changes}") };
        assert_eq!(entry["agent_id"], AGENT);
        assert_eq!(entry["process_id"], PROCESS);
        assert_eq!(entry["call_id"], EXECUTION_CALL);
        assert_eq!(entry["registered"], false);
        assert_eq!(entry["state"], "completed");
        assert_eq!(entry["revision"], directory_revision);
        let next = changes["observation_cursor"].as_str().unwrap();
        assert_ne!(next, cursor);
        let frame_len = format!("event: {event}\ndata: {changes}\n\n").len();
        let sizes = [opening.to_string().len(), history.to_string().len(), frame_len];
        payload_sizes.push(sizes);
        eprintln!(
            "process directory ({history_count} cold rows) open={} B/{:.2} ms, page={} B/{:.2} ms, settlement to decoded SSE={frame_len} B/{:.2} ms",
            sizes[0], open_elapsed.as_secs_f64() * 1000.0,
            sizes[1], page_elapsed.as_secs_f64() * 1000.0,
            update_elapsed.as_secs_f64() * 1000.0,
        );
        assert_eq!(post(&second, DIRECTORY, token, &json!({
            "session_id":session,"observation_cursor":next,
        }), 200), json!({"entries":[],"observation_cursor":next}));
        let before_restart = sql.long_session_metrics().await;
        let restart_rows = [
            observation_row(RunRowKind::ToolDispatched, RESTART_CALL, json!({
                "call_id":RESTART_CALL,"arguments":{},"allow_basis":{"kind":"fixture"},
            })),
            observation_row(RunRowKind::ToolEnded, "process-restarted", json!({
                "call_id":RESTART_CALL,"outcome":"completed",
                "message":{"role":"tool","tool_call_id":RESTART_CALL,"content":"Process restarted"},
                "background_process":{
                    "process_id":PROCESS,"execution_call_id":RESTART_EXECUTION_CALL,"workspace":"fixture-workspace",
                    "device_id":"fixture-device","stable_device_id":"device-stable",
                    "runtime_instance_id":"fixture-runtime","note":"Restarted process",
                    "reason":"inbox","log_path":"/fixture/restart.log",
                },
            })),
        ];
        assert!(matches!(store.commit_run(RunCommit {
            rows: &restart_rows, expected: registered_version, ..registration
        }).await.unwrap(), RunCommitOutcome::Committed { .. }));
        let after_restart = sql.long_session_metrics().await;
        let restart = post(&second, DIRECTORY, token, &json!({
            "session_id":session,"observation_cursor":next,
        }), 200);
        let [replacement] = restart["entries"].as_array().unwrap().as_slice()
            else { panic!("expected one replacement registration") };
        assert_eq!(replacement["process_id"], PROCESS);
        assert_eq!(replacement["call_id"], RESTART_EXECUTION_CALL);
        assert_eq!(replacement["registered"], true);
        let after_restart_read = sql.long_session_metrics().await;
        let old_log = store.process_log_source(ObserveAuthorization::Request(product), &key, Some(EXECUTION_CALL))
            .await.unwrap().expect("the first launch retains its own log");
        assert_eq!(old_log.identity, original);
        assert_eq!(old_log.log_path.as_deref(), Some("/fixture/process.log"));
        assert!(old_log.handle_replaced);
        let after_log_read = sql.long_session_metrics().await;
        process_reads.push([
            after_settlement.process_directory_reads - before_settlement.process_directory_reads,
            after_restart.process_directory_reads - before_restart.process_directory_reads,
            after_log_read.process_directory_reads - after_restart_read.process_directory_reads,
        ]);
        assert_eq!(store.settle_background_process(settlement(), RunWriteGuard::unrestricted()).await.unwrap(),
            BackgroundSettlementOutcome::Ignored);
        assert_eq!(post(&second, DIRECTORY, token, &json!({
            "session_id":session,"observation_cursor":restart["observation_cursor"],
        }), 200), json!({"entries":[],"observation_cursor":restart["observation_cursor"]}));
        let measured = sql.long_session_metrics().await;
        let stages = [
            ("replay read", &after_replay, &after_replay_read),
            ("rejected settlement", &after_replay_read, &after_rejected_settlement),
            ("rollback reads", &after_rejected_settlement, &before_settlement),
            ("settlement", &before_settlement, &after_settlement),
            ("backfill", &after_settlement, &after_backfill),
            ("empty backfill", &after_backfill, &before_restart),
            ("restart", &before_restart, &after_restart),
            ("restart read", &after_restart, &after_restart_read),
            ("log lookup", &after_restart_read, &after_log_read),
            ("late settlement and read", &after_log_read, &measured),
        ];
        for (stage, before, after) in stages {
            eprintln!("{} {history_count} cold rows {stage}: {} directory reads",
                kind.name(), after.process_directory_reads - before.process_directory_reads);
        }
        assert_eq!(measured.journal_reads, baseline.journal_reads,
            "the normal process-directory window never reads journal");
        assert_eq!([
            after_registration.process_directory_writes - baseline.process_directory_writes,
            after_replay.process_directory_writes - before_replay.process_directory_writes,
            after_settlement.process_directory_writes - before_settlement.process_directory_writes,
            measured.process_directory_writes - after_settlement.process_directory_writes,
        ], [1, 0, 1, 1], "only registration, settlement, and restart write a directory row");
        let reads = [
            measured.process_directory_reads - baseline.process_directory_reads,
            measured.agent_directory_reads - baseline.agent_directory_reads,
        ];
        assert!(reads.into_iter().all(|count| count > 0), "directory reads must be observed");
        eprintln!(
            "process directory ({history_count} cold rows) page reads={page_work:?}; total reads (process directory, agent view)={reads:?}; agent view writes={}",
            measured.agent_directory_writes - baseline.agent_directory_writes,
        );
        let journal = post(&second, "/v1/journal", token, &json!({
            "session_id":session, "agent_id":AGENT, "limit":1,
        }), 200);
        assert_eq!(journal["items"].as_array().unwrap().len(), 1);
        assert!(sql.long_session_metrics().await.journal_reads > measured.journal_reads,
            "the same counter must detect the Debug journal page");
        drop(resumed);
        second.stop();
        first.stop();
        assert!(store.release_lease(&session, AGENT, &lease).await.unwrap());
    }
    let [short, long] = payload_sizes.as_slice() else { panic!("two history samples") };
    let [short_reads, long_reads] = page_reads.as_slice() else { panic!("two read samples") };
    eprintln!("process directory reads for the two requested pages: {short_reads:?} -> {long_reads:?}");
    // Match the Store contract's allowance for additional PostgreSQL buffers
    // when the same index range is read from a larger relation.
    let extra_reads = match kind {
        Kind::Postgres => 8,
        Kind::Mysql => 0,
    };
    for (&short, &long) in short_reads.iter().zip(long_reads) {
        assert!(long <= short + extra_reads,
            "the {} directory page grew with cold history: {short_reads:?} -> {long_reads:?}", kind.name());
    }
    if matches!(kind, Kind::Mysql) {
        let [short, long] = process_reads.as_slice() else { panic!("two process samples") };
        assert_eq!(long, short, "unrelated history must not add reads to settlement, restart, or old-log lookup");
    }
    assert_eq!(short[1], long[1], "the cold history page encodes the same window");
    // The world-clock registration timestamp can use a different number of JSON digits.
    assert!(short[0].abs_diff(long[0]) <= 16, "opening payload sizes: {short:?} and {long:?}");
    assert!(short[2].abs_diff(long[2]) <= 16, "settlement frame sizes: {short:?} and {long:?}");
}

fn assert_process_page(page: &Value, newest: i32) {
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 64);
    assert!(page["before"].is_string());
    for (entry, seq) in entries.iter().zip((newest - 63..=newest).rev()) {
        assert_eq!(entry["call_id"], format!("history-{seq:04}"));
        assert_eq!(entry["registered"], false);
        assert_eq!(entry["state"], "completed");
    }
}

async fn catalogue_child_takeover(
    launch: &(impl Fn() -> Node + Sync),
    signer: &SigningKey<Sha256>,
    sql: &mut Observer,
    kind: Kind,
    scoped: &Scoped,
) {
    use anywhere_engine_store::store::child_agent_id_for;
    use dispatch_responses::Responses;

    const CALL: &str = "select-child";
    const SIBLING_CALL: &str = "observation-register-sibling";
    const TASK: &str = "Finish the delegated takeover task";
    const RESULT: &str = "The delegated takeover task is complete";
    let mut model = Responses::start().await;
    let first = launch();
    let token = jwt(signer, 1);
    let metadata = json!({"label":"Independent observation fixture"});
    let created = post(&first, "/sessions/create", &token, &json!({
        "request_id":"catalogue-takeover", "main_agent_id":"m", "metadata":metadata,
    }), 200);
    let session = created["session_id"].as_str().unwrap();
    let parent_model = model.model("primary", "parent-wire-model");
    let mut child_model = model.model("selected", "child-wire-model");
    child_model["thinking_levels"] = json!([
        {"id":"high", "extra_body":{"reasoning":{"effort":"high"}}}
    ]);
    let config = |child: &Value| json!({
        "agent":{"model_policy":{"model_id":"primary"}, "tools":["DispatchSubagent"]},
        "models":[parent_model, child],
        "permission":{"preset":"readonly"},
        "subagents":[{"name":"explore","description":"Run an independent fixture task",
                      "model_policy":"automatic"}]
    });
    let accepted = post(&first, "/sessions/inputs/submit", &token, &json!({
        "session_id":session, "request_id":"catalogue-initial",
        "input":{"kind":"message", "text":"Delegate the fixture task"},
        "config":config(&child_model)
    }), 200);
    assert_eq!(accepted["status"], "accepted");
    let parent = model.next().await;
    assert_eq!(parent.request["model"], "parent-wire-model");
    parent.dispatch(CALL, &json!({
        "template":"explore", "task":TASK, "model":"selected:high"
    }));
    let first_turn = model.next().await;
    let second_turn = model.next().await;
    let (parent, child) = if first_turn.request["model"] == "parent-wire-model" {
        (first_turn, second_turn)
    } else {
        (second_turn, first_turn)
    };
    assert_eq!(parent.request["model"], "parent-wire-model");
    let initial_wire = child.request.clone();
    assert_eq!(initial_wire["model"], "child-wire-model");
    assert_eq!(initial_wire["reasoning"]["effort"], "high");
    let child_id = child_agent_id_for(session, CALL).unwrap();
    let started = sql.agent_facts(session, &child_id).await;
    let run = only(&started, "run.started").run_id.clone().unwrap();
    let (_, lease) = sql.agent_lease(session, &child_id).await;
    let lease = lease.unwrap();

    let parent_facts = sql.facts(session).await;
    let parent_run = only(&parent_facts, "run.started").run_id.as_ref().unwrap();
    let stopped = post(&first, "/sessions/stop", &token,
        &json!({"session_id":session,"run_id":parent_run}), 200);
    assert_eq!(stopped["status"], "accepted");
    tokio::time::timeout(BUDGET, parent.reply.closed()).await.unwrap();
    let replacement_model = model.model("replacement", "unselected-wire-model");
    let updated = post(&first, "/sessions/inputs/submit", &token, &json!({
        "session_id":session, "request_id":"catalogue-update",
        "input":{"kind":"config_update"}, "config":config(&replacement_model)
    }), 200);
    assert_eq!(updated["status"], "accepted");
    tokio::time::timeout(BUDGET, async {
        loop {
            if sql.facts(session).await.iter().any(|fact| {
                fact.kind == "input.received" && fact.content["request_id"] == "catalogue-update"
            }) {
                break;
            }
            tokio::time::sleep(POLL).await;
        }
    }).await.expect("parent catalogue update was committed");

    let timeline = "/sessions/timeline/read";
    let updates = "/sessions/updates/subscribe";
    let main = post(&first, timeline, &token, &json!({"session_id":session}), 200);
    let explicit_main = post(&first, timeline, &token, &json!({"session_id":session,"agent_id":"m"}), 200);
    assert_eq!(main, explicit_main);
    assert_eq!(main["snapshot"]["activity"], "idle");
    let child_open = post(
        &first, timeline, &token, &json!({"session_id":session,"agent_id":child_id}), 200,
    );
    assert_eq!(child_open["snapshot"]["main_agent_id"], "m");
    assert_eq!(child_open["snapshot"]["agent_id"], child_id);
    assert_eq!(child_open["snapshot"]["activity"], "running");
    assert_eq!(child_open["snapshot"]["agents"][0]["run_id"], run);
    let status = post(
        &first, "/sessions/status/read", &token, &json!({"session_ids":[session]}), 200,
    );
    assert_eq!(status["items"][0]["activity"], "running");
    let bad_cursor = post(&first, "/sessions/updates/subscribe", &token, &json!({
        "session_id": session, "agent_id":child_id, "observation_cursor":main["observation_cursor"],
    }), 400);
    assert_eq!(bad_cursor["error"], "INVALID_ARGUMENT");
    let bad_run = post(&first, timeline, &token, &json!({"session_id":session,"agent_id":"m","run_id":run}), 400);
    assert_eq!(bad_run["error"], "RUN_NOT_FOUND");
    let unknown = json!({"session_id":session,"agent_id":"unknown-observation-agent"});
    assert_eq!(post(&first, timeline, &token, &unknown, 400)["error"], "AGENT_NOT_FOUND");
    assert_eq!(post(&first, updates, &token, &json!({
        "session_id":session, "agent_id":unknown["agent_id"],
        "observation_cursor":main["observation_cursor"],
    }), 400)["error"], "AGENT_NOT_FOUND");

    let old_pid = first.pid();
    first.crash();
    tokio::time::timeout(BUDGET, child.reply.closed()).await.unwrap();
    let (now, frozen) = sql.agent_lease(session, &child_id).await;
    let frozen = frozen.unwrap();
    assert!(frozen.same_owner(&lease) && now < frozen.expires_at);
    let second = launch();
    assert_ne!(second.pid(), old_pid);
    let child = model.next_with_timeout(Duration::from_secs(45)).await;
    assert_eq!(child.request["model"], initial_wire["model"]);
    assert_eq!(child.request["reasoning"], initial_wire["reasoning"]);
    assert!(child.request["input"].to_string().contains(TASK));
    let (now, successor) = sql.agent_lease(session, &child_id).await;
    let successor = successor.unwrap();
    assert!(now >= frozen.expires_at && successor.expires_at > now);
    assert_ne!(successor.holder, frozen.holder);
    assert_ne!(successor.token, frozen.token);
    let observer = reqwest::Client::builder().pool_max_idle_per_host(0).build().unwrap();
    let base_url = format!("http://{}", second.address);
    let parent_open = post(&second, timeline, &token, &json!({"session_id":session}), 200);
    let mut parent_updates = session_events::SessionEvents::subscribe(
        &observer, &base_url, &token, session, &parent_open["observation_cursor"], BUDGET,
    ).await;
    parent_updates.until(|event, _| event == "live_snapshot").await;
    let mut resumed = session_events::SessionEvents::subscribe_request(
        &observer, &base_url, &token, json!({
            "session_id":session, "agent_id":child_id, "observation_cursor":child_open["observation_cursor"],
        }), BUDGET,
    ).await;
    let (live_cursor, live) = resumed.until(|event, _| event == "live_snapshot").await;
    assert!(live_cursor.is_none());
    for item in live["items"].as_array().unwrap() {
        assert_eq!(item["agent_id"], child_id);
        assert_eq!(item["run_id"], run);
    }
    child.text_prefix(RESULT);
    let (preview_cursor, preview) = resumed.until(|event, item| {
        event == "live"
            && item["op"]["put"]["item"]["kind"] == "assistant_text"
            && item["op"]["put"]["item"]["text"] == RESULT
    }).await;
    assert!(preview_cursor.is_none());
    assert_eq!(preview["op"]["put"]["item"]["agent_id"], child_id);
    assert_eq!(preview["op"]["put"]["item"]["run_id"], run);
    child.respond(String::new());
    let (end_cursor, ended_update) = resumed.until(|event, update| {
        event == "update" && update["snapshot"]["agents"][0]["last_outcome"] == "completed"
    }).await;
    assert_eq!(ended_update["snapshot"]["agent_id"], child_id);
    let child_ended = post(&second, timeline, &token, &json!({
        "session_id":session,"agent_id":child_id,
    }), 200);
    assert_eq!(child_ended["snapshot"], ended_update["snapshot"]);
    assert_eq!(end_cursor.as_deref(), child_ended["observation_cursor"].as_str());

    tokio::time::timeout(BUDGET, async {
        loop {
            let facts = sql.agent_facts(session, &child_id).await;
            if facts.iter().any(|fact| fact.kind == "run.ended") {
                assert_eq!(only(&facts, "run.started").run_id.as_deref(), Some(run.as_str()));
                let ended = only(&facts, "run.ended");
                assert_eq!(ended.run_id.as_deref(), Some(run.as_str()));
                assert_eq!(ended.content["outcome"], "completed");
                break;
            }
            tokio::time::sleep(POLL).await;
        }
    }).await.expect("takeover completed the original child Run");

    let queued = wait("child result in the stopped parent's inbox", BUDGET, || {
        let page = post(&second, "/sessions/timeline/read", &token,
            &json!({"session_id":session}), 200);
        page["snapshot"]["queued_inputs"].as_array()?.iter()
            .any(|item| item["kind"] == "subagent_result" && item["origin"]["agent_id"] == child_id)
            .then_some(page)
    });
    assert_eq!(queued["snapshot"]["activity"], "idle");
    let (cursor, update) = parent_updates.until(|event, update| {
        event == "update" && update["subagent_changes"]["upsert"].as_array().is_some_and(|changes| {
            changes.iter().any(|child| child["agent_id"] == child_id && child["result_preview"] == RESULT)
        })
    }).await;
    let [changed] = update["subagent_changes"]["upsert"].as_array().unwrap().as_slice()
        else { panic!("one child conclusion produces one directory change") };
    assert_eq!(changed["agent_id"], child_id);
    assert_eq!(update["subagent_changes"]["remove"], json!([]));
    assert_eq!(update["snapshot"]["subagents"], json!([]));
    assert_ne!(cursor.as_deref(), parent_open["observation_cursor"].as_str());
    assert!(queued["snapshot"]["subagents"].as_array().unwrap().contains(changed));
    drop(parent_updates);
    assert_eq!(only(&sql.facts(session).await, "run.ended").content["outcome"], "interrupted");
    drop(resumed);

    // Prepare another committed Run for each agent using the real Store ports.
    // The fixture owns the leases before the observing node reconnects.
    second.stop();
    let sibling = child_agent_id_for(session, SIBLING_CALL).unwrap();
    let observe_pending = |agent: &str| {
        let reader = launch();
        let main = post(&reader, timeline, &token, &json!({"session_id":session}), 200);
        let entry = main["snapshot"]["subagents"].as_array().unwrap().iter()
            .find(|entry| entry["agent_id"] == agent)
            .expect("the committed dispatch is visible in the parent directory");
        assert_eq!(entry["status"], "dispatched");
        assert_eq!(entry["parent_call_id"], SIBLING_CALL);
        let open = json!({"session_id":session, "agent_id":agent});
        assert_eq!(post(&reader, timeline, &token, &open, 400)["error"], "AGENT_NOT_FOUND");
        let subscribe = json!({
            "session_id":session, "agent_id":agent, "observation_cursor":main["observation_cursor"],
        });
        assert_eq!(post(&reader, updates, &token, &subscribe, 400)["error"], "AGENT_NOT_FOUND");
        reader.stop();
    };
    let read_before_commit = || {
        let reader = launch();
        let read = |agent: &str| post(&reader, timeline, &token, &json!({
            "session_id":session, "agent_id":agent, "limit":1,
        }), 200);
        let before = (read(&child_id), read(&sibling));
        reader.stop();
        before
    };
    let (child_before, sibling_before) = match kind {
        Kind::Postgres => {
            let config = scoped.config();
            let schema = config["config"]["schema"].as_str().unwrap();
            let store = anywhere_engine_store::providers::postgres::PostgresProvider::connect_dsn(
                &scoped.dsn, schema, std::num::NonZeroU32::MIN, BUDGET,
            ).await.unwrap();
            seed_observation_history(&store, session, &child_id, (&sibling, SIBLING_CALL),
                &observe_pending, &read_before_commit).await
        }
        Kind::Mysql => {
            let store = anywhere_engine_store::providers::mysql::MysqlProvider::connect_dsn(
                &scoped.dsn, std::num::NonZeroU32::MIN, BUDGET,
            ).await.unwrap();
            seed_observation_history(&store, session, &child_id, (&sibling, SIBLING_CALL),
                &observe_pending, &read_before_commit).await
        }
    };
    for (agent, expected) in [
        ("m", &[parent_run.as_str(), "observation-parent", "observation-rewind"][..]),
        (child_id.as_str(), &[run.as_str(), "observation-child"][..]),
        (sibling.as_str(), &["observation-sibling-original", "observation-sibling"][..]),
    ] {
        let facts = sql.agent_facts(session, agent).await;
        let starts: Vec<_> = facts.iter()
            .filter(|fact| fact.kind == "run.started")
            .map(|fact| fact.run_id.as_deref().unwrap())
            .collect();
        let ends: Vec<_> = facts.iter()
            .filter(|fact| fact.kind == "run.ended")
            .map(|fact| fact.run_id.as_deref().unwrap())
            .collect();
        assert_eq!(starts, expected, "Run starts for {agent}");
        assert_eq!(ends, starts, "Run terminals for {agent}");
    }
    let other_key = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    scoped.seed_product(OTHER_OBSERVATION_PRODUCT, &public_key(&other_key)).await;
    sql.seed_read_only_observation_scope(PRODUCT, OTHER_OBSERVATION_PRODUCT, session, &child_id).await;
    let other_token = product_jwt(&SigningKey::new(other_key), OTHER_OBSERVATION_PRODUCT, 1);
    let second = launch();
    let base_url = format!("http://{}", second.address);
    let history = |agent: &str, before: &Value| post(&second, timeline, &token, &json!({
        "session_id":session, "agent_id":agent, "limit":1, "before":before,
    }), 200);
    let opening = |agent: &str| post(&second, timeline, &token, &json!({
        "session_id":session, "agent_id":agent, "limit":1,
    }), 200);
    let parent_page = opening("m");
    let child_page = opening(&child_id);
    let sibling_page = opening(&sibling);
    let other_page = post(&second, timeline, &other_token, &json!({
        "session_id":session, "agent_id":child_id, "limit":1,
    }), 200);
    assert_eq!(other_page["snapshot"]["agent_id"], child_id);
    assert_eq!(other_page["snapshot"]["main_agent_id"], "m");
    assert_eq!(other_page["snapshot"]["metadata"], json!({"label":"Other product history"}));
    assert_run_page(&other_page, &child_id, "observation-child", "completed");
    assert!(other_page["before"].is_string());
    let other_history = post(&second, timeline, &other_token, &json!({
        "session_id":session, "agent_id":child_id, "limit":1, "before":other_page["before"],
    }), 200);
    assert_run_page(&other_history, &child_id, &run, "completed");
    assert!(other_history["before"].is_null());
    let mut other_stream = session_events::SessionEvents::subscribe_request(
        &observer, &base_url, &other_token, json!({
            "session_id":session, "agent_id":child_id,
            "observation_cursor":other_page["observation_cursor"],
        }), BUDGET,
    ).await;
    assert_eq!(
        other_stream.until(|event, _| event == "live_snapshot").await,
        (None, json!({"items":[]})),
    );
    drop(other_stream);
    for (caller, foreign_page) in [(&other_token, &child_page), (&token, &other_page)] {
        for (path, cursor_key) in [(timeline, "before"), ("/sessions/updates/subscribe", "observation_cursor")] {
            let mut request = json!({"session_id":session, "agent_id":child_id});
            request[cursor_key] = foreign_page[cursor_key].clone();
            let rejected = post(&second, path, caller, &request, 400);
            assert_eq!(rejected["error"], "INVALID_ARGUMENT", "cross-product {cursor_key}");
        }
    }
    let children = [
        (child_id.as_str(), &child_page, "observation-child", run.as_str(), "completed"),
        (sibling.as_str(), &sibling_page, "observation-sibling", "observation-sibling-original", "completed"),
    ];
    assert_run_page(&parent_page, "m", "observation-rewind", "completed");
    let older_parent = history("m", &parent_page["before"]);
    assert_run_page(&older_parent, "m", "observation-parent", "completed");
    assert_run_page(&history("m", &older_parent["before"]), "m", parent_run, "interrupted");
    for (agent, page, latest_run, original_run, original_outcome) in children {
        assert_run_page(page, agent, latest_run, "completed");
        assert!(page["before"].is_string(), "{agent} must have an older Run");
        let older = history(agent, &page["before"]);
        assert_run_page(&older, agent, original_run, original_outcome);
        assert!(older["before"].is_null(), "{agent} should have exactly two Runs");
    }
    let subscribe = |agent: &str, page: &Value| {
        session_events::SessionEvents::subscribe_request(
            &observer, &base_url, &token, json!({
                "session_id":session, "agent_id":agent, "observation_cursor":page["observation_cursor"],
            }), BUDGET,
        )
    };
    assert_run_page(&sibling_before, &sibling, "observation-sibling-original", "completed");
    assert_eq!(child_before, child_page);
    let mut child_resume = subscribe(&child_id, &child_before).await;
    assert_eq!(child_resume.until(|event, _| event == "live_snapshot").await,
        (None, json!({"items":[]})));
    let mut sibling_resume = subscribe(&sibling, &sibling_before).await;
    let (cursor, backfill) = sibling_resume.until(|event, _| event == "update").await;
    assert_eq!(backfill["snapshot"], sibling_page["snapshot"]);
    assert_eq!(cursor.as_deref(), sibling_page["observation_cursor"].as_str());
    assert_ne!(cursor.as_deref(), sibling_before["observation_cursor"].as_str());
    let changes = backfill["upsert_items"].as_array().unwrap();
    for item in sibling_page["items"].as_array().unwrap() {
        if item["run_id"] == "observation-sibling" {
            assert!(changes.contains(item), "backfill contains the current first-page item");
        }
    }
    assert!(changes.iter().all(|item| item["agent_id"] == sibling));
    assert!(changes.iter().any(|item| item["kind"] == "assistant_message"
        && item["run_id"] == "observation-sibling" && item["text"] == "Observation confirmed"));
    drop(sibling_resume);
    drop(child_resume);

    for (agent, run_id) in [("m", "observation-rewind"),
        (child_id.as_str(), "observation-child"), (sibling.as_str(), "observation-sibling")]
    {
        let detail = post(&second, timeline, &token, &json!({
            "session_id":session, "agent_id":agent, "run_id":run_id,
        }), 200);
        assert_eq!(detail["run"]["agent_id"], agent);
        assert_eq!(detail["run"]["run_id"], run_id);
        assert_eq!(detail["run"]["outcome"], "completed");
        let items = detail["items"].as_array().unwrap();
        assert!(items.iter().any(|item| item["kind"] == "assistant_message"
            && item["text"] == "Observation confirmed"));
        assert!(items.iter().all(|item| item["run_id"] == run_id && item["agent_id"] == agent));
    }
    let pages = [("m", &parent_page), (child_id.as_str(), &child_page), (sibling.as_str(), &sibling_page)];
    for (agent, page) in pages {
        assert_eq!(page["snapshot"]["agent_id"], agent);
        assert_eq!(page["snapshot"]["main_agent_id"], "m");
        assert_eq!(page["snapshot"]["metadata"], metadata);
        for (path, key, wrong_cursor) in [
            (timeline, "before", &page["observation_cursor"]),
            (updates, "observation_cursor", &page["before"]),
        ] {
            assert!(wrong_cursor.is_string(), "fixture has both cursors for {agent}");
            let mut request = json!({"session_id":session, "agent_id":agent});
            request[key] = wrong_cursor.clone();
            assert_eq!(post(&second, path, &token, &request, 400)["error"], "INVALID_ARGUMENT");
        }
        for (owner, foreign_page) in pages {
            if agent == owner {
                continue;
            }
            for (path, cursor_key, cursor) in [
                (timeline, "before", &foreign_page["before"]),
                ("/sessions/updates/subscribe", "observation_cursor", &foreign_page["observation_cursor"]),
            ] {
                let mut request = json!({"session_id":session, "agent_id":agent});
                request[cursor_key] = cursor.clone();
                let rejected = post(&second, path, &token, &request, 400);
                assert_eq!(rejected["error"], "INVALID_ARGUMENT", "{owner} cursor on {agent}");
            }
        }
    }

    let checkpoint = parent_page["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "run" && item["run_id"] == "observation-rewind")
        .and_then(|item| item["rewind_checkpoint_id"].as_str())
        .expect("the latest main-agent Run declares a rewind checkpoint");
    let rewound = post(&second, "/sessions/rewind", &token, &json!({
        "session_id":session, "request_id":"catalogue-observation-rewind", "checkpoint_id":checkpoint,
    }), 200);
    assert_eq!(rewound["status"], "rewound");
    let reason = json!({"reason":"history_changed"});
    assert_eq!(history("m", &parent_page["before"]), json!({"reset":reason}));
    let mut stale = subscribe("m", &parent_page).await;
    assert_eq!(stale.until(|event, _| event == "reset").await, (None, reason));
    assert!(tokio::time::timeout(BUDGET, stale.response.chunk()).await.unwrap().unwrap().is_none());
    for (agent, page, latest_run, original_run, original_outcome) in children {
        assert_run_page(&opening(agent), agent, latest_run, "completed");
        let older = history(agent, &page["before"]);
        assert_run_page(&older, agent, original_run, original_outcome);
        assert!(older["before"].is_null());
        let mut stream = subscribe(agent, page).await;
        let (cursor, snapshot) = stream.until(|event, _| event == "live_snapshot").await;
        assert!(cursor.is_none());
        assert_eq!(snapshot["items"], json!([]));
    }
    let rewound_page = opening("m");
    assert_run_page(&rewound_page, "m", "observation-parent", "completed");
    let targets = [
        ("m", &rewound_page, "observation-parent", parent_run.as_str(), "interrupted"),
        children[0],
        children[1],
    ];

    let fork_checkpoint = rewound_page["items"].as_array().unwrap().iter()
        .find(|item| item["kind"] == "run" && item["run_id"] == "observation-parent")
        .and_then(|item| item["fork_checkpoint_id"].as_str())
        .expect("the retained main-agent Run declares a fork checkpoint");
    let fork = post(&second, "/sessions/fork", &token, &json!({
        "session_id":session, "request_id":"catalogue-observation-fork", "checkpoint_id":fork_checkpoint,
    }), 200);
    assert_eq!(fork["status"], "created");
    let fork_session = fork["session_id"].as_str().unwrap();
    assert_ne!(fork_session, session);
    let read_fork = || post(&second, timeline, &token, &json!({"session_id":fork_session}), 200);
    let fork_opening = read_fork();
    assert_eq!(fork_opening["snapshot"]["agent_id"], "m");
    for (path, key) in [(timeline, "before"), (updates, "observation_cursor")] {
        assert!(rewound_page[key].is_string());
        let mut request = json!({"session_id":fork_session, "agent_id":"m"});
        request[key] = rewound_page[key].clone();
        assert_eq!(post(&second, path, &token, &request, 400)["error"], "INVALID_ARGUMENT");
    }
    let inherited = &fork_opening["snapshot"]["agents"][0]["inherited_subagents"];
    let reference = inherited.as_array().unwrap().iter()
        .find(|item| item["agent_id"] == child_id)
        .expect("the fork preserves the original dispatch reference");
    let source_session = reference["source_session_id"].as_str().unwrap();
    let source_agent = reference["agent_id"].as_str().unwrap();
    assert_eq!(source_session, session);
    let source_request = json!({"session_id":source_session, "agent_id":source_agent});
    let detail_request = json!({
        "session_id":source_session, "agent_id":source_agent, "run_id":run,
    });
    let source_detail = post(&second, timeline, &token, &detail_request, 200);
    assert_eq!(source_detail["run"]["agent_id"], source_agent);
    assert_eq!(source_detail["run"]["run_id"], run);
    assert!(source_detail["items"].as_array().unwrap().iter().any(|item| {
        item["kind"] == "assistant_message" && item["text"] == RESULT
    }));
    let rejected = post(&second, timeline, &token, &json!({
        "session_id":fork_session, "agent_id":source_agent, "run_id":run,
    }), 400);
    assert_eq!(rejected["error"], "AGENT_NOT_FOUND");
    let source_opening = post(&second, timeline, &token, &source_request, 200);
    let source_subscription = json!({
        "session_id":source_session, "agent_id":source_agent,
        "observation_cursor":source_opening["observation_cursor"],
    });
    let mut source_events = session_events::SessionEvents::subscribe_request(
        &observer, &base_url, &token, source_subscription.clone(), BUDGET,
    ).await;
    assert_eq!(source_events.until(|event, _| event == "live_snapshot").await,
        (None, json!({"items":[]})));

    let archive = post(&second, "/sessions/archive", &token, &json!({
        "session_id":session, "request_id":"catalogue-archive", "close_active":true,
    }), 200);
    assert_eq!(archive["status"], "archived");
    assert_eq!(source_events.until(|event, _| event == "closed").await,
        (None, json!({"reason":"access_revoked"})));
    assert!(tokio::time::timeout(BUDGET, source_events.response.chunk()).await.unwrap().unwrap().is_none());
    for (path, request) in [
        (timeline, detail_request),
        ("/sessions/updates/subscribe", source_subscription),
    ] {
        assert_eq!(post(&second, path, &token, &request, 400)["error"], "AGENT_NOT_FOUND");
    }
    assert_eq!(&read_fork()["snapshot"]["agents"][0]["inherited_subagents"], inherited);
    for (agent, ..) in targets {
        let unavailable = post(&second, timeline, &token, &json!({
            "session_id":session, "agent_id":agent,
        }), 400);
        assert_eq!(unavailable["error"], "AGENT_NOT_FOUND");
    }
    let restore = post(&second, "/sessions/restore", &token, &json!({
        "session_id":session, "request_id":"catalogue-restore",
    }), 200);
    assert_eq!(restore["status"], "restored");
    for (agent, previous, latest_run, original_run, original_outcome) in targets {
        assert_eq!(
            history(agent, &previous["before"]),
            json!({"reset":{"reason":"history_changed"}}),
        );
        let mut stale = subscribe(agent, previous).await;
        let (cursor, reset) = stale.until(|event, _| event == "reset").await;
        assert!(cursor.is_none());
        assert_eq!(reset, json!({"reason":"history_changed"}));
        assert!(tokio::time::timeout(BUDGET, stale.response.chunk()).await.unwrap().unwrap().is_none());
        let reopened = opening(agent);
        assert_eq!(reopened["snapshot"]["agent_id"], agent);
        assert_run_page(&reopened, agent, latest_run, "completed");
        assert_ne!(reopened["observation_cursor"], previous["observation_cursor"]);
        assert!(reopened["before"].is_string());
        assert_ne!(reopened["before"], previous["before"]);
        let older = history(agent, &reopened["before"]);
        assert_run_page(&older, agent, original_run, original_outcome);
        assert!(older["before"].is_null(), "{agent} should have exactly two restored Runs");
        let mut current = subscribe(agent, &reopened).await;
        let (cursor, snapshot) = current.until(|event, _| event == "live_snapshot").await;
        assert!(cursor.is_none());
        assert_eq!(snapshot["items"], json!([]));
    }
    second.stop();
}

fn assert_run_page(page: &Value, agent: &str, run: &str, outcome: &str) {
    let runs: Vec<_> = page["items"].as_array().unwrap().iter()
        .filter(|item| item["kind"] == "run")
        .map(|item| (item["agent_id"].as_str(), item["run_id"].as_str(), item["outcome"].as_str()))
        .collect();
    assert_eq!(runs, [(Some(agent), Some(run), Some(outcome))], "Run page for {agent}");
}

async fn seed_observation_history<S>(
    store: &S,
    session: &str,
    child: &str,
    sibling: (&str, &str),
    observe_pending: &(impl Fn(&str) + Sync),
    read_before_commit: &(impl Fn() -> (Value, Value) + Sync),
) -> (Value, Value)
where
    S: anywhere_engine_store::store::ScheduledAdmissionStore
        + anywhere_engine_store::store::CrossAgentDeliveryStore
        + anywhere_engine_store::store::LeaseStore
        + anywhere_engine_store::store::RunIntakeStore
        + anywhere_engine_store::store::RunCommitStore,
{
    use anywhere_engine_store::store::{
        ChildConfigUpdate, ChildDispatch, ChildPermission, ChildResume,
        PreparedUserMessage, ProductSource, RunCommit, RunCommitOutcome, RunRowKind, ToolDeliveryAction,
    };

    const HOLDER: &str = "observation-fixture";
    let empty_config = serde_json::Map::new();
    let submit = |request_id| PreparedUserMessage {
        product: ProductSource {
            product_id: PRODUCT, product_auth_version: 1, product_key_version: 1, expires_at: f64::MAX,
        },
        session_id: session,
        agent_id: "m",
        request_id,
        title: Some("Observation history"),
        body: "Run observation fixture",
        config: &empty_config,
        metadata: None,
    };
    store.submit_pending_inherited_config(submit("observation-history")).await.unwrap();
    let lease = store.acquire_lease(session, "m", HOLDER).await.unwrap().unwrap().token;
    let parent_run = "observation-parent";
    let opened = store.open_run(session, "m", parent_run, &lease).await.unwrap().unwrap();
    let mut parent = RunCommit {
        product_id: PRODUCT, session_id: session, agent_id: "m", run_id: parent_run,
        lease: &lease, expected: opened.snapshot.version, rows: &[],
    };
    let resume = |agent: &str| ToolDeliveryAction::Resume(ChildResume {
        child_agent_id: agent.into(),
        title: "Follow-up".into(),
        body: "Check the original result".into(),
        update: ChildConfigUpdate { changed: serde_json::Map::new(), removed: vec![], workspace_fallback: None },
        permission: ChildPermission::Inherit,
    });
    let create = ToolDeliveryAction::CreateSubagent(ChildDispatch {
        definition_name: "explore".into(),
        agent_name: None,
        title: Some("Sibling observation".into()),
        task: "Create independent history".into(),
        config: serde_json::Map::new(),
        permission: ChildPermission::Inherit,
        background: vec![],
        workspaces: None,
    });
    let mut before_commit = None;
    for (agent, run, call, action) in [
        (child, "observation-child", "observation-followup", resume(child)),
        (sibling.0, "observation-sibling-original", sibling.1, create),
        (sibling.0, "observation-sibling", "observation-sibling-followup", resume(sibling.0)),
    ] {
        if run == "observation-sibling" {
            before_commit = Some(read_before_commit());
        }
        let before_registration = (call == sibling.1).then_some(observe_pending);
        parent.expected = commit_observation_delivery(store, parent, call, &action, agent, before_registration).await;
        let lease = store.acquire_lease(session, agent, HOLDER).await.unwrap().unwrap().token;
        let opened = store.open_run(session, agent, run, &lease).await.unwrap().unwrap();
        let rows = observation_completed_run(run);
        let RunCommitOutcome::Committed { version, delta, .. } = store.commit_run(RunCommit {
            product_id: PRODUCT, session_id: session, agent_id: agent, run_id: run,
            lease: &lease, expected: opened.snapshot.version, rows: &rows,
        }).await.unwrap() else { panic!("fresh child terminal") };
        assert!(delta.result_delivery_queued);
        apply_observation_delivery(
            store, session, agent, version.journal_seq,
            anywhere_engine_store::store::DeliveryKind::ReturnResult, "m", || {},
        ).await;
        parent.expected = store.intake_step(session, "m", parent_run, parent.lease).await.unwrap().version;
    }

    let ending = [observation_row(RunRowKind::RunEnded, "observation-parent-end", observation_terminal())];
    assert!(matches!(store.commit_run(RunCommit { rows: &ending, ..parent }).await.unwrap(),
        RunCommitOutcome::Committed { .. }));

    store.submit_pending_inherited_config(submit("observation-rewind-input")).await.unwrap();
    let lease = store.acquire_lease(session, "m", HOLDER).await.unwrap().unwrap().token;
    let run = "observation-rewind";
    let opened = store.open_run(session, "m", run, &lease).await.unwrap().unwrap();
    let rows = observation_completed_run(run);
    assert!(matches!(store.commit_run(RunCommit {
        product_id: PRODUCT, session_id: session, agent_id: "m", run_id: run,
        lease: &lease, expected: opened.snapshot.version, rows: &rows,
    }).await.unwrap(), RunCommitOutcome::Committed { .. }));
    before_commit.expect("captured both child cursors before the silent commit")
}

fn observation_row(
    kind: anywhere_engine_store::store::RunRowKind,
    key: &str,
    content: Value,
) -> anywhere_engine_store::store::RunCommitRow {
    anywhere_engine_store::store::RunCommitRow {
        kind, source_key: key.into(), content: content.as_object().unwrap().clone(),
    }
}

fn observation_terminal() -> Value {
    json!({"outcome":"completed", "stop_reason":{"kind":"model_completed", "text":"Fixture completed"}})
}

fn observation_completed_run(run: &str) -> [anywhere_engine_store::store::RunCommitRow; 4] {
    use anywhere_engine_store::store::RunRowKind;
    [
        observation_row(RunRowKind::StepStarted, &format!("{run}-step"), json!({})),
        observation_row(RunRowKind::ModelCall, &format!("{run}-model"), json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"Observation confirmed", "tool_calls":[]},
        })),
        observation_row(RunRowKind::StepEnded, &format!("{run}-step-end"), json!({"outcome":"completed"})),
        observation_row(RunRowKind::RunEnded, &format!("{run}-terminal"), observation_terminal()),
    ]
}

async fn commit_observation_delivery(
    store: &(impl anywhere_engine_store::store::RunCommitStore
        + anywhere_engine_store::store::CrossAgentDeliveryStore),
    parent: anywhere_engine_store::store::RunCommit<'_>,
    call: &str,
    action: &anywhere_engine_store::store::ToolDeliveryAction,
    agent: &str,
    before_registration: Option<&(impl Fn(&str) + Sync)>,
) -> anywhere_engine_store::store::RunVersion {
    use anywhere_engine_store::store::{
        DeliveryKind, RunCommit, RunCommitOutcome, RunRowKind, RunWriteGuard, ToolDelivery, ToolDeliveryAction,
    };
    let (tool, kind) = match action {
        ToolDeliveryAction::CreateSubagent(_) => ("DispatchSubagent", DeliveryKind::CreateSubagent),
        ToolDeliveryAction::Resume(_) => ("SendSubagentMessage", DeliveryKind::Resume),
        _ => unreachable!("observation fixture uses dispatch and resume"),
    };
    let dispatch = [
        observation_row(RunRowKind::StepStarted, &format!("{call}-step"), json!({})),
        observation_row(RunRowKind::ModelCall, &format!("{call}-model"), json!({
            "outcome":"completed", "attempts":1, "retries":[],
            "message":{"role":"assistant", "content":"", "tool_calls":[{"id":call,"name":tool}]},
        })),
        observation_row(RunRowKind::ToolDispatched, call, json!({
            "call_id":call, "arguments":{}, "allow_basis":{},
        })),
    ];
    let RunCommitOutcome::Committed { version, .. } = store.commit_run_with_delivery(
        RunCommit { rows: &dispatch, ..parent },
        ToolDelivery { dispatch_source_key: &dispatch[2].source_key, action },
        RunWriteGuard::unrestricted(),
    ).await.unwrap() else { panic!("fresh fixture dispatch") };
    apply_observation_delivery(store, parent.session_id, parent.agent_id, version.journal_seq, kind, agent, || {
        if let Some(observe_pending) = before_registration {
            observe_pending(agent);
        }
    }).await;
    let step_end = [
        observation_row(RunRowKind::ToolEnded, &format!("{call}-result"), json!({
            "call_id":call, "outcome":"completed",
            "message":{"role":"tool", "tool_call_id":call, "content":"sent"},
        })),
        observation_row(RunRowKind::StepEnded, &format!("{call}-step-end"), json!({"outcome":"completed"})),
    ];
    let RunCommitOutcome::Committed { version, .. } = store.commit_run(RunCommit {
        expected: version, rows: &step_end, ..parent
    }).await.unwrap() else { panic!("fresh observation step end") };
    version
}

async fn apply_observation_delivery(
    store: &impl anywhere_engine_store::store::CrossAgentDeliveryStore,
    session: &str,
    source: &str,
    seq: u64,
    kind: anywhere_engine_store::store::DeliveryKind,
    target: &str,
    before_apply: impl FnOnce() + Send,
) {
    use anywhere_engine_store::store::{DeliveryEffect, delivery_id_for};
    let id = delivery_id_for(session, source, seq, kind);
    let claim = store.claim_delivery(&id).await.unwrap().unwrap();
    before_apply();
    assert!(matches!(store.apply_delivery(&claim, "observation-fixture").await.unwrap(),
        DeliveryEffect::Applied { agent_id, inbox: Some(_), .. } if agent_id == target));
}

async fn round_robin_smoke(
    root: &Path,
    nodes: [&Node; 2],
    mock: &Mock,
    sql: &mut Observer,
    token: &str,
    kind: Kind,
    completed: &Run,
) {
    const SESSIONS: usize = 20;
    const WORKERS: usize = 8;
    const TIMELINE: &str = "/sessions/timeline/read";
    const SUBMIT: &str = "/sessions/inputs/submit";
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/cluster_support/round_robin.mjs");
    let (_proxy, address) = Process::start(
        Command::new("node")
            .arg(fixture)
            .args(nodes.map(|node| node.address.to_string()))
            .current_dir(root)
            .env_remove("NODE_OPTIONS")
            .env_remove("NODE_USE_ENV_PROXY"),
        "round-robin proxy",
        "Proxy started: http://",
    );
    let post = |path, body: &Value| http::request(address, "POST", path, Some(token), Some(body), 200);
    let counts = || http::request(address, "GET", "/fixture/counts", None, None, 200);
    let target = json!({"session_id": completed.session});
    let opening = post(TIMELINE, &target);
    assert_eq!(counts()[TIMELINE], json!([1, 0]));
    assert_eq!(post(TIMELINE, &target), opening);
    assert_eq!(counts()[TIMELINE], json!([1, 1]), "the same session reaches both replicas");

    let started = Instant::now();
    let next = AtomicUsize::new(0);
    let samples = thread::scope(|scope| {
        let workers = (0..WORKERS).map(|_| scope.spawn(|| {
            let mut finished = Vec::new();
            loop {
                let index = next.fetch_add(1, Ordering::Relaxed);
                if index >= SESSIONS {
                    return finished;
                }
                let submitted = Instant::now();
                let created = post("/sessions/create", &json!({"request_id": format!("round-robin-create-{index}")}));
                assert_eq!(created["status"], "created");
                let session = created["session_id"].as_str().expect("created session").to_owned();
                let request_id = format!("round-robin-send-{index}");
                assert_eq!(post(SUBMIT, &model_input(&session, &request_id, mock.address, "quick")),
                    json!({"status": "accepted", "request_id": request_id}));
                let target = json!({"session_id": session});
                let run = wait("round-robin session completion", BUDGET, || {
                    let timeline = post(TIMELINE, &target);
                    let terminal = &timeline["snapshot"]["agents"][0]["last_completed"];
                    terminal["run_id"].as_str().map(|run| {
                        assert_idle(&timeline["snapshot"]);
                        run.to_owned()
                    })
                });
                let detail = post(TIMELINE, &json!({"session_id": session, "run_id": run}));
                assert_eq!(detail["run"]["outcome"], "completed");
                assert!(detail["items"].as_array().unwrap().iter().any(|item| {
                    item["kind"] == "assistant_message" && item["text"] == MODEL_TEXT
                }), "the terminal Run has the expected assistant reply");
                finished.push((session, run, request_id, submitted.elapsed()));
            }
        })).collect::<Vec<_>>();
        workers.into_iter().flat_map(|worker| worker.join().unwrap()).collect::<Vec<_>>()
    });
    let elapsed = started.elapsed();
    assert_eq!(samples.len(), SESSIONS);
    assert_eq!(samples.iter().map(|(session, ..)| session).collect::<std::collections::HashSet<_>>().len(), SESSIONS);
    assert_eq!(mock.states("quick"), ["released"; SESSIONS]);
    for (session, run, request_id, _) in &samples {
        assert_run_completed(sql, session, run, request_id).await;
    }
    let routed = counts();
    let submissions = routed[SUBMIT].as_array().unwrap();
    assert_eq!(submissions.iter().map(|count| count.as_u64().unwrap()).sum::<u64>(), SESSIONS as u64);
    assert!(submissions.iter().all(|count| count.as_u64().unwrap() > 0));
    assert!(routed[TIMELINE].as_array().unwrap().iter().all(|count| count.as_u64().unwrap() > 1));
    let total: Duration = samples.iter().map(|(_, _, _, duration)| *duration).sum();
    let maximum = samples.iter().map(|(_, _, _, duration)| duration).max().unwrap();
    eprintln!(
        "{} round robin: {SESSIONS}/{SESSIONS} completed with {WORKERS} workers in {:.3}s, mean {:.3}s, max {:.3}s, submits {submissions:?}",
        kind.name(), elapsed.as_secs_f64(), total.as_secs_f64() / SESSIONS as f64, maximum.as_secs_f64(),
    );
}

async fn check_until_expiry(sql: &mut Observer, mock: &Mock, run: &Run, original: &Lease) {
    let deadline = Instant::now() + Duration::from_secs(45);
    let mut observed = 0;
    loop {
        assert!(
            Instant::now() < deadline,
            "the fixture database clock did not reach lease expiry"
        );
        // Read model requests and journal before sampling the database clock. If a
        // sample is already past the deadline, takeover can legitimately have begun.
        let calls = mock.states("crash");
        let facts = sql.facts(&run.session).await;
        let (now, lease) = sql.lease(&run.session).await;
        if now >= original.expires_at {
            break;
        }
        let current = lease.expect("contender removed an unexpired lease");
        assert!(
            current.same_owner(original),
            "contender stole an unexpired lease"
        );
        assert_eq!(
            current.expires_at, original.expires_at,
            "contender changed the old deadline"
        );
        assert_eq!(
            calls,
            ["cancelled"],
            "contender dispatched a model before expiry"
        );
        assert_eq!(
            only(&facts, "run.started").run_id.as_deref(),
            Some(run.id.as_str())
        );
        assert!(!facts.iter().any(|fact| fact.kind == "run.ended"));
        observed += 1;
        tokio::time::sleep(POLL).await;
    }
    assert!(
        observed > 0,
        "the live contender did not observe the old lease before its deadline"
    );
}

struct Run {
    session: String,
    id: String,
    lease: Lease,
    request_id: String,
    call: usize,
}

impl Run {
    async fn start(node: &Node, mock: &Mock, sql: &mut Observer, jwt: &str, name: &str) -> Self {
        let create = post(
            node,
            "/sessions/create",
            jwt,
            &json!({"request_id": format!("create-{name}")}),
            200,
        );
        assert_eq!(create["status"], "created");
        assert_eq!(create["request_id"], format!("create-{name}"));
        assert_eq!(create["main_agent_id"], "m");
        let session = create["session_id"]
            .as_str()
            .expect("created session ID")
            .to_owned();
        let request_id = format!("send-{name}");
        let message = model_input(&session, &request_id, mock.address, name);
        let sent = post(node, "/sessions/inputs/submit", jwt, &message, 200);
        assert_eq!(sent, json!({"request_id": request_id, "status": "accepted"}));
        Self::wait_held(mock, sql, session, request_id, name).await
    }

    async fn wait_held(
        mock: &Mock,
        sql: &mut Observer,
        session: String,
        request_id: String,
        name: &str,
    ) -> Self {
        let call = mock.wait_state(name, &["held"]);
        let facts = sql.facts(&session).await;
        let id = only(&facts, "run.started")
            .run_id
            .clone()
            .expect("durable Run ID");
        assert!(!facts.iter().any(|fact| fact.kind == "run.ended"));
        let (now, lease) = sql.lease(&session).await;
        let lease = lease.expect("a blocked model request must have a real lease");
        assert!(lease.expires_at > now);
        Self {
            session,
            id,
            lease,
            request_id,
            call,
        }
    }

    fn target(&self) -> Value {
        json!({"session_id": self.session, "agent_id": "m"})
    }

    fn timeline(&self, node: &Node, jwt: &str) -> Value {
        post(node, "/sessions/timeline/read", jwt, &json!({"session_id": self.session}), 200)
    }

    fn observe(&self, node: &Node, jwt: &str) -> (http::Stream, Value, Value) {
        let opening = self.timeline(node, jwt);
        let cursor = opening["observation_cursor"].as_str().expect("observation cursor");
        let (stream, preview) = http::Stream::open(node.address, jwt, &self.session, cursor);
        (stream, opening, preview)
    }

    async fn observe_held_text(
        &self,
        mock: &Mock,
        sql: &mut Observer,
        stream: &mut http::Stream,
        opening: &Value,
        preview: &Value,
        name: &str,
    ) -> LiveText {
        assert_eq!(opening["activity"], "running");
        assert_eq!(opening["agents"][0]["status"], "running");
        assert_eq!(opening["agents"][0]["run_id"], self.id);
        assert!(opening["agents"][0]["last_completed"].is_null());
        assert!(
            preview["items"]
                .as_array()
                .unwrap()
                .iter()
                .all(|item| item["kind"] != "assistant_text"),
            "live text appeared before the Mock sent any text"
        );
        assert_eq!(mock.states(name), ["held"]);
        mock.send_delta(self.call);
        let mut item = Value::Null;
        stream.until_update(&format!("the remote model text delta ({name})"), |kind, data| {
            if kind == "update" && let Some(snapshot) = data.get("snapshot") {
                assert_eq!(snapshot["activity"], "running");
                assert!(snapshot["agents"][0]["last_completed"].is_null());
            }
            held_text_complete(&mut item, kind, data)
        });
        assert_eq!(item["agent_id"], "m");
        assert_eq!(item["run_id"], self.id);
        assert_eq!(item["step"], 1);
        assert_eq!(item["attempt"], 1);
        assert_eq!(item["text"], MODEL_PREFIX);
        let key = item["item_id"]
            .as_str()
            .filter(|key| !key.is_empty())
            .expect("live text key");
        assert_eq!(mock.states(name), ["delta_held"]);
        let facts = sql.facts(&self.session).await;
        assert_eq!(
            only(&facts, "run.started").run_id.as_deref(),
            Some(self.id.as_str())
        );
        assert!(
            facts
                .iter()
                .all(|fact| !matches!(fact.kind.as_str(), "model.call" | "run.ended")),
            "a model result or terminal fact committed while the Mock still held its reply"
        );
        LiveText {
            key: key.to_owned(),
        }
    }
}

// A model delta can be delivered in several live frames. Both subscribers
// reconstruct the same public item before the Mock may release the next delta.
fn held_text_complete(item: &mut Value, kind: &str, data: &Value) -> bool {
    if kind != "live" { return false; }
    let op = &data["op"];
    if op["put"]["item"]["kind"] == "assistant_text" {
        assert!(item.is_null(), "duplicate assistant text put");
        *item = op["put"]["item"].clone();
    } else if let Some(append) = op.get("append") {
        if item.is_null() || append["key"] != item["item_id"] { return false; }
        assert_eq!(append["field"], "text");
        let mut text = item["text"].as_str().unwrap().to_owned();
        assert_eq!(append["offset"].as_u64(), Some(text.chars().count() as u64));
        text.push_str(append["text"].as_str().unwrap());
        item["text"] = Value::String(text);
    } else {
        return false;
    }
    let text = item["text"].as_str().unwrap();
    assert!(MODEL_PREFIX.starts_with(text), "unexpected live model prefix");
    text == MODEL_PREFIX
}

#[test]
fn held_model_prefix_reconstructs_ordered_appends() {
    let mut item = Value::Null;
    let put = json!({"op":{"put":{"item":{"kind":"assistant_text","item_id":"line","text":"Hell"}}}});
    let append = json!({"op":{"append":{"key":"line","field":"text","offset":4,"text":"o"}}});
    assert!(!held_text_complete(&mut item, "live", &put));
    assert!(held_text_complete(&mut item, "live", &append));
    assert_eq!(item["text"], MODEL_PREFIX);
}

struct LiveText {
    key: String,
}

impl LiveText {
    fn is_replaced_by(&self, entry: &Value) -> bool {
        entry["replaces"]
            .as_array()
            .is_some_and(|keys| keys.iter().any(|key| key == &self.key))
    }

    fn until_retired(
        &self,
        stream: &mut http::Stream,
        stage: &str,
        committed_update: impl Fn(&Value) -> bool,
        terminal_update: impl Fn(&Value) -> bool,
    ) -> Value {
        let mut committed = false;
        let mut retired = false;
        let mut terminal = None;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let progress = format!(
                "{stage} (committed text={committed}, terminal Run={}, live retired={retired})",
                terminal.is_some()
            );
            let (kind, data) = stream.next_update(deadline, &progress);
            if kind == "update" {
                committed |= committed_update(&data);
                if terminal_update(&data) {
                    assert!(committed, "terminal Run appeared before its committed text");
                    terminal = Some(data.clone());
                }
            }
            let removed = match kind.as_str() {
                "live_remove" => data["item_ids"]
                    .as_array()
                    .expect("removed preview IDs")
                    .iter()
                    .any(|key| key == &self.key),
                "live_snapshot" => data["items"]
                    .as_array()
                    .expect("replacement preview items")
                    .iter()
                    .all(|item| item["item_id"] != self.key),
                _ => false,
            };
            if removed {
                assert!(committed, "live text retired before its committed update");
                retired = true;
            }
            if retired && let Some(terminal) = terminal {
                return terminal;
            }
        }
    }

    fn assert_gone(&self, node: &Node, jwt: &str, run: &Run) {
        let (_, _, preview) = run.observe(node, jwt);
        assert!(
            preview["items"]
                .as_array()
                .unwrap()
                .iter()
                .all(|item| item["run_id"] != run.id && item["item_id"] != self.key),
            "terminal Run is still present in the fresh live snapshot"
        );
    }
}

fn has_update_item(update: &Value, matches: impl FnMut(&Value) -> bool) -> bool {
    update["upsert_items"]
        .as_array()
        .is_some_and(|entries| entries.iter().any(matches))
}

fn has_run_ending(update: &Value, run: &Run, outcome: &str) -> bool {
    has_update_item(update, |entry| {
        entry["kind"] == "run" && entry["run_id"] == run.id && entry["outcome"] == outcome
    })
}

fn assert_idle(snapshot: &Value) {
    assert_eq!(snapshot["activity"], "idle");
    assert_eq!(snapshot["agents"][0]["status"], "idle");
    assert!(snapshot["agents"][0].get("run_id").is_none());
}

async fn assert_completed(sql: &mut Observer, run: &Run) -> f64 {
    assert_run_completed(sql, &run.session, &run.id, &run.request_id).await
}

async fn assert_run_completed(sql: &mut Observer, session: &str, run_id: &str, request_id: &str) -> f64 {
    let facts = sql.facts(session).await;
    let ending = only(&facts, "run.ended");
    assert_eq!(ending.content["outcome"], "completed");
    for fact in [
        only(&facts, "run.started"),
        only(&facts, "model.call"),
        ending,
    ] {
        assert_eq!(fact.run_id.as_deref(), Some(run_id));
    }
    let model = only(&facts, "model.call");
    assert_eq!(model.content["outcome"], "completed");
    assert_eq!(model.content["message"]["content"], MODEL_TEXT);
    let mut business_inputs = facts
        .iter()
        .filter(|fact| fact.kind == "input.received" && fact.content["kind"] == "user_message");
    let input = business_inputs.next().expect("one durable user message");
    assert_eq!(input.content["request_id"], request_id);
    assert!(
        business_inputs.next().is_none(),
        "replay duplicated the user message"
    );
    assert!(
        facts
            .iter()
            .enumerate()
            .all(|(index, fact)| fact.seq == index as i64 + 1)
    );
    assert!(sql.lease(session).await.1.is_none());
    ending.occurred_at
}

fn assert_public_ending(node: &Node, jwt: &str, run: &Run, outcome: &str) {
    let detail = post(
        node,
        "/sessions/timeline/read",
        jwt,
        &json!({"session_id": run.session, "run_id": run.id}),
        200,
    );
    assert_eq!(detail["run"]["kind"], "run");
    assert_eq!(detail["run"]["run_id"], run.id);
    assert_eq!(detail["run"]["outcome"], outcome);
    let journal = post(node, "/v1/journal", jwt, &run.target(), 200);
    assert_eq!(journal["session_id"], run.session);
    let items = journal["items"].as_array().expect("HTTP journal items");
    let mut endings = items.iter().filter(|item| item["type"] == "run.ended");
    let ending = endings.next().expect("public Run ending");
    assert_eq!(ending["run_id"], run.id);
    assert_eq!(ending["payload"]["outcome"], outcome);
    assert!(endings.next().is_none());
}

fn only<'a>(facts: &'a [Fact], kind: &str) -> &'a Fact {
    let mut matching = facts.iter().filter(|fact| fact.kind == kind);
    let fact = matching
        .next()
        .unwrap_or_else(|| panic!("no SQL {kind} fact"));
    assert!(
        matching.next().is_none(),
        "SQL has more than one {kind} fact"
    );
    fact
}

fn post(node: &Node, path: &str, jwt: &str, body: &Value, status: u16) -> Value {
    http::request(node.address, "POST", path, Some(jwt), Some(body), status)
}

fn model_input(session: &str, request_id: &str, address: SocketAddr, name: &str) -> Value {
    json!({
        "session_id": session,
        "request_id": request_id,
        "input": {"kind": "message", "text": "Hi there"},
        "config": {
            "agent": {"model_policy": {"model_id": "mock"}, "tools": []},
            "models": [{
                "id": "mock", "provider": "openai-responses", "name": name,
                "base_url": format!("http://{address}/v1"),
                "context_window_tokens": 32768, "max_tokens": 1024,
                "input_types": ["text/plain"],
                "timeout_s": 120, "output_idle_timeout_s": 120, "max_retries": 0,
                "extra_headers": {"x-mock-scenario": "one-run-basic"},
            }],
            "permission": {"preset": "readonly"},
        },
    })
}

fn seal(public_key: &str, clear: &str) -> Value {
    const MAGIC: &[u8] = b"AH2\0";
    let public_key = RsaPublicKey::from_public_key_pem(public_key).unwrap();
    let key = Zeroizing::new(rand::random::<[u8; 32]>());
    let nonce = rand::random::<[u8; 12]>();
    let wrapped = public_key
        .encrypt(&mut OsRng, Oaep::new::<Sha256>(), key.as_slice())
        .unwrap();
    let aead = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key.as_slice()).unwrap());
    let mut ciphertext = Zeroizing::new(clear.as_bytes().to_vec());
    aead.seal_in_place_append_tag(
        Nonce::assume_unique_for_key(nonce),
        Aad::from(MAGIC),
        &mut *ciphertext,
    )
    .unwrap();
    json!({"$enc":URL_SAFE_NO_PAD.encode([MAGIC, &wrapped, &nonce, &ciphertext].concat())})
}

fn public_key(private: &RsaPrivateKey) -> String {
    private
        .to_public_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap()
}

fn jwt(signer: &SigningKey<Sha256>, key_version: u8) -> String {
    product_jwt(signer, PRODUCT, key_version)
}

fn product_jwt(signer: &SigningKey<Sha256>, product: &str, key_version: u8) -> String {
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

struct Mock {
    _process: Process,
    address: SocketAddr,
}

#[derive(Deserialize)]
struct Call {
    name: String,
    state: String,
}

impl Mock {
    fn start(root: &Path, complete_key: &str) -> Self {
        let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
        let (process, address) = Process::start(
            Command::new("node")
                .arg(manifest.join("tests/cluster_support/mock.mjs"))
                .arg(manifest.join("../../../mock-model/src/server.mjs"))
                .arg("bearer")
                .current_dir(root)
                .env("CLUSTER_FIXTURE_MODEL_KEY", complete_key)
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
        thread::park_timeout(POLL);
    }
}
