//! Exercise the production broker and authority with real Node Device traffic
//! over two listeners and two independent provider pools.

// @proves DE-01 DE-02 DE-03 DE-04 DE-05 DE-06

#[allow(dead_code)]
#[path = "../../tests/cluster_support/db.rs"]
mod db;

use std::{
    convert::Infallible,
    num::{NonZeroU16, NonZeroU32, NonZeroU64},
    path::Path,
    process::Stdio,
    time::Duration,
};

use anywhere_engine_core::{Attachment, PortFuture, ToolCall, ToolStatus, Value as Arg};
use anywhere_engine_runtime::{
    execution::{RunTools, ToolAuthorization, ToolCompletion},
    model_http::ModelAttachmentReader,
    run_state::{EffectiveConfig, RunIdentity},
};
use anywhere_engine_store::{
    providers::{mysql::MysqlProvider, postgres::PostgresProvider, sqlite::SqliteProvider},
    store::ProductStatus,
};
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use http_body_util::Full;
use hyper::{Response, StatusCode, body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use rand::rngs::OsRng;
use rsa::{
    RsaPrivateKey, RsaPublicKey,
    pkcs1::DecodeRsaPublicKey,
    pkcs8::{EncodePublicKey, LineEnding},
};
use serde_json::{Map, Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::Command,
    task::JoinSet,
};

use super::*;
use crate::{
    device_endpoint::{CONNECT, Certainty, DISPATCH, DispatchStage, Path as DevicePath, SendDeadline},
    device_tools::{
        BoundDeviceTools, DeviceAuthority, DevicePrincipal, DeviceTools, MediaAdmission,
    },
    secrets::MasterKeyring,
};

const WAIT: Duration = Duration::from_secs(20);
const PRODUCT: &str = "device-endpoint-fixture";
const SESSION: &str = "runtime-session";
const AGENT: &str = "runtime-agent";
const POOL_SIZE: NonZeroU32 = NonZeroU32::new(2).unwrap();

#[tokio::test]
// @scenario device-endpoint-unknown-copy@6d4d64b0e29e93e4
async fn sqlite_two_brokers_route_real_node_device() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("fixture.db");
    let connections = NonZeroU16::new(2).unwrap();
    let store_a = SqliteProvider::open(&database, connections).await.unwrap();
    let store_b = SqliteProvider::open(&database, connections).await.unwrap();
    contract(store_a, store_b).await;
}

#[tokio::test]
async fn postgres_two_brokers_route_real_node_device() {
    network(db::Kind::Postgres).await;
}

#[tokio::test]
async fn mysql_two_brokers_route_real_node_device() {
    network(db::Kind::Mysql).await;
}

async fn network(kind: db::Kind) {
    let database = db::Database::provision(kind).await;
    let scoped = database.scoped.clone();
    let outcome = tokio::spawn(async move {
        match kind {
            db::Kind::Postgres => {
                let config = scoped.config();
                let schema = config["config"]["schema"].as_str().unwrap();
                let a = PostgresProvider::connect_dsn(&scoped.dsn, schema, POOL_SIZE, WAIT)
                    .await
                    .unwrap();
                a.initialize_schema().await.unwrap();
                let b = PostgresProvider::connect_dsn(&scoped.dsn, schema, POOL_SIZE, WAIT)
                    .await
                    .unwrap();
                contract(a, b).await;
            }
            db::Kind::Mysql => {
                let a = MysqlProvider::connect_dsn(&scoped.dsn, POOL_SIZE, WAIT)
                    .await
                    .unwrap();
                a.initialize_schema().await.unwrap();
                let b = MysqlProvider::connect_dsn(&scoped.dsn, POOL_SIZE, WAIT)
                    .await
                    .unwrap();
                contract(a, b).await;
            }
        }
    })
    .await;
    database.clean().await;
    outcome.unwrap();
}

async fn contract<S: DeviceEndpointStore + ProductStore + Clone + 'static>(store_a: S, store_b: S) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_addr = a.local_addr().unwrap();
    let b_addr = b.local_addr().unwrap();
    let mut peer = Command::new("node")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/device_endpoint_peer.mjs"))
        .args([a_addr.to_string(), b_addr.to_string()])
        .arg(&root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = peer.stdin.take().unwrap();
    let mut output = BufReader::new(peer.stdout.take().unwrap()).lines();
    macro_rules! event {
        () => {{
            let line = timeout(WAIT, output.next_line())
                .await
                .unwrap()
                .unwrap()
                .expect("Node Device fixture exited early");
            serde_json::from_str::<Value>(&line).expect("Node Device fixture returned invalid JSON")
        }};
    }
    let public = STANDARD
        .decode(event!()["public_key"].as_str().unwrap())
        .unwrap();
    let public_pem = RsaPublicKey::from_pkcs1_der(&public)
        .unwrap()
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    let product = store_a
        .product_put(PRODUCT, "Reverse Device fixture", &public_pem)
        .await
        .unwrap();
    let (auth_version, key_version) = (product.product_auth_version, product.product_key_version);
    assert_eq!((auth_version, key_version), (1, 1));
    let product = ProductGeneration {
        id: product.id,
        auth_version,
        key_version,
    };

    let transport = tokio::task::spawn_blocking(|| RsaPrivateKey::new(&mut OsRng, 2048).unwrap())
        .await
        .unwrap();
    let transport_public = RsaPublicKey::from(&transport)
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    let master = Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>()));
    let keyring = MasterKeyring::from_base64([("fixture", master.as_str())], "fixture").unwrap();
    let secrets = Arc::new(SecretCodec::new(Arc::new(transport), Some(keyring)).unwrap());
    let (stop, shutdown) = watch::channel(false);
    let origin_a = format!("http://{a_addr}");
    let origin_b = format!("http://{b_addr}");
    let node_a = start(
        store_a.clone(),
        secrets.clone(),
        DeploymentMode::Cluster,
        "fixture-a".into(),
        a_addr,
        Some(&origin_a),
        shutdown.clone(),
    )
    .unwrap()
    .unwrap();
    let node_b = start(
        store_b.clone(),
        secrets.clone(),
        DeploymentMode::Cluster,
        "fixture-b".into(),
        b_addr,
        Some(&origin_b),
        shutdown,
    )
    .unwrap()
    .unwrap();
    let mut listeners = JoinSet::new();
    listeners.spawn(serve(a, node_a.clone()));
    listeners.spawn(serve(b, node_b.clone()));

    let bearer = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
    control(&mut input, "begin", json!(bearer.as_str())).await;
    let first = event!();
    let endpoint = first["endpoint"].as_str().unwrap();
    control(&mut input, "seal-tool-token", json!(transport_public)).await;
    let config = runtime_config(endpoint, &root, &secrets, event!());
    let authority = ToolProduct {
        store: &store_b,
        generation: &product,
    };
    let device_tools = DeviceTools::new().unwrap().with_reverse(node_b.clone());
    let tools = device_tools.bind(PRODUCT, SESSION, AGENT, &secrets, &authority);
    tools.agent_role().set(true).unwrap();
    verify_runtime_files(&tools, &config, &root).await;
    let source = ProductSource {
        product_id: PRODUCT,
        product_auth_version: product.auth_version,
        product_key_version: product.key_version,
        expires_at: store_b
            .product_auth_snapshot(PRODUCT)
            .await
            .unwrap()
            .unwrap()
            .now
            + 120.0,
    };
    let media = b"reverse media bytes";
    let blob = device_tools
        .publish_user_image(
            &config.value,
            MediaAdmission {
                product: source,
                session_id: SESSION,
                agent_id: AGENT,
                request_id: "fixture-image",
            },
            "image/png",
            media,
            &secrets,
            || async { authority.authorize(&config).await.is_some() },
        )
        .await
        .unwrap();
    assert_eq!(std::fs::read(&blob.path).unwrap(), media);
    let attachment = Attachment {
        uri: None,
        device_id: blob.device_id,
        path: blob.path,
        mime_type: "image/png".into(),
        filename: "fixture.png".into(),
        size: media.len() as u64,
        ..Attachment::default()
    };
    let run = RunIdentity {
        product_id: PRODUCT.to_owned(),
        session_id: SESSION.into(),
        agent_id: AGENT.into(),
        run_id: "runtime-fixture".into(),
    };
    assert_eq!(
        tools
            .read_attachment(&run, &config, &attachment, media.len())
            .await
            .as_deref(),
        Some(media.as_slice())
    );
    let stale_write = tool_call(
        "stale-write",
        "Write",
        "stale.txt",
        Some("must stay unsent"),
    );
    prepared(&tools, &config, &stale_write).await;
    let discovery = node_b
        .call(&product, endpoint, DevicePath::Identity, None, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        discovery.body["runtime_instance_id"],
        first["runtimeInstanceId"]
    );
    let route = store_b
        .endpoint_current(endpoint, PRODUCT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(route.rpc_url, origin_a);
    assert_eq!(route.owner_node_id, "fixture-a");
    assert_eq!(route.connection_id, first["connectionId"]);
    let routing_bearer = secrets
        .open_endpoint_credential(route.rpc_credential.as_value())
        .unwrap();
    assert!(routing_bearer.as_str() != bearer.as_str());
    control(&mut input, "bad-rpc-bearers", json!(a_addr.to_string())).await;
    assert_eq!(event!()["statuses"], json!([401, 401, 401]));

    control(&mut input, "replace", Value::Null).await;
    let second = event!();
    assert_eq!(second["endpoint"], endpoint);
    assert_ne!(second["connectionId"], first["connectionId"]);
    assert_ne!(second["runtimeInstanceId"], first["runtimeInstanceId"]);
    control(&mut input, "disconnect-old", Value::Null).await;
    assert_eq!(event!()["detached"], true);
    let route = store_a
        .endpoint_current(endpoint, PRODUCT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(route.rpc_url, origin_b);
    assert_eq!(route.connection_id, second["connectionId"]);
    let stale = node_a
        .call(
            &product,
            endpoint,
            DevicePath::Identity,
            None,
            Some(&discovery.generation),
            None,
            None,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(stale.dispatch_stage, DispatchStage::NotSent);
    assert_eq!(stale.code, "RUNTIME_INSTANCE_MISMATCH");
    let ToolCompletion::Result(stale) = tools.execute(&config, &stale_write).await else {
        panic!("a replaced connection must refuse before sending bytes");
    };
    assert_eq!(stale.outcome, ToolStatus::Failed);
    assert!(stale.content.contains("RUNTIME_INSTANCE_MISMATCH"));
    assert!(!root.join("stale.txt").exists());

    let authorization = json!({"stage":"device_dispatch","transport":"ws",
        "auth_context":{"kind":"direct_device","authorization_context_id":"fixture-operation","product_id":PRODUCT,"product_auth_version":"1","product_key_version":"1"},
        "device_auth":{"scheme":"bearer","credential":bearer.as_str()}});
    let capabilities = map(
        json!({"protocol_version":crate::device_contract::PROTOCOL_VERSION,"device_id":"isolated-device","request_id":"facts","operation":"capabilities","authorization":authorization,"params":{}}),
    );
    let connected = node_a
        .call(&product, endpoint, DevicePath::Identity, None, None, None, None)
        .await
        .unwrap();
    assert!(connected.owner_clock.is_some());
    assert_eq!(connected.body["runtime_instance_id"], second["runtimeInstanceId"]);
    let facts = node_a
        .call(
            &product,
            endpoint,
            DevicePath::Operation,
            Some(capabilities),
            Some(&connected.generation),
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(facts.body["state"], "completed");
    control(
        &mut input,
        "admission",
        facts.body["result"]["admission_clock"].clone(),
    )
    .await;
    let mut write = map(
        json!({"protocol_version":crate::device_contract::PROTOCOL_VERSION,"device_id":"isolated-device","runtime_instance_id":second["runtimeInstanceId"],"request_id":"lose-receipt","operation":"file.write","authorization":authorization,"params":{"root":root,"path":"exclusive.txt","data_b64":STANDARD.encode(b"published once"),"create_new":true}}),
    );
    write.extend(map(event!()));
    let lost = node_a
        .call(
            &product,
            endpoint,
            DevicePath::Operation,
            Some(write),
            Some(&connected.generation),
            Some(SendDeadline {
                at: tokio::time::Instant::now() + Duration::from_secs(3),
                owner_clock: connected.owner_clock.as_ref(),
            }),
            None,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(lost.dispatch_stage, DispatchStage::Sent);
    assert_eq!(lost.result_certainty, Certainty::Unknown);
    assert_eq!(
        std::fs::read(root.join("exclusive.txt")).unwrap(),
        b"published once"
    );
    control(&mut input, "replace", Value::Null).await;
    assert_eq!(event!()["endpoint"], endpoint);
    let dropped = tool_call(
        "lost-write",
        "Write",
        "runtime-lost.txt",
        Some("runtime write once"),
    );
    prepared(&tools, &config, &dropped).await;
    assert!(matches!(
        tools.execute(&config, &dropped).await,
        ToolCompletion::Unknown
    ));
    assert_eq!(
        std::fs::read(root.join("runtime-lost.txt")).unwrap(),
        b"runtime write once"
    );
    control(&mut input, "counts", Value::Null).await;
    assert_eq!(event!()["lostReceipts"], 2);

    stop.send_replace(true);
    timeout(WAIT, async {
        tokio::join!(node_a.drain(), node_b.drain());
    })
    .await
    .unwrap();
    assert!(
        store_a
            .endpoint_current(endpoint, PRODUCT)
            .await
            .unwrap()
            .is_none()
    );
    control(&mut input, "end", Value::Null).await;
    drop(input);
    assert!(timeout(WAIT, peer.wait()).await.unwrap().unwrap().success());
    listeners.shutdown().await;
}

struct ToolProduct<'a, S> {
    store: &'a S,
    generation: &'a ProductGeneration,
}

impl<S: ProductStore> DeviceAuthority for ToolProduct<'_, S> {
    fn authorize<'a>(
        &'a self,
        config: &'a EffectiveConfig,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        Box::pin(async move {
            if config.source_seq.get() != 7 {
                return None;
            }
            let current = self
                .store
                .product_auth_snapshot(PRODUCT)
                .await
                .ok()??
                .product;
            if current.status != ProductStatus::Enabled
                || current.id != self.generation.id
                || current.product_auth_version != self.generation.auth_version
                || current.product_key_version != self.generation.key_version
            {
                return None;
            }
            Some(DevicePrincipal {
                product_id: current.id,
                product_auth_version: current.product_auth_version,
                product_key_version: current.product_key_version,
            })
        })
    }
}

fn runtime_config(
    endpoint: &str,
    root: &Path,
    secrets: &SecretCodec,
    token: Value,
) -> EffectiveConfig {
    let value = secrets.receive_config(&json!({
        "devices":{"list":[{"id":"remote-ref","type":"ws","endpoint":endpoint,"token":token,"root":root}]},
        "workspaces":{"active":"main","list":[{"id":"main","device":"remote-ref","path":root}]},
        "tools":["Read","Write"],
        "permission":{"presence":"unattended","attitude":"cautious","description":"fixture",
            "paths":{"write":{"allow":["{workspace}"]}}},
    })).unwrap();
    EffectiveConfig {
        source_seq: NonZeroU64::new(7).unwrap(),
        value: Arc::new(map(value)),
    }
}

fn tool_call(id: &str, name: &str, path: &str, body: Option<&str>) -> ToolCall {
    let mut arguments = [("path".into(), Arg::String(path.into()))]
        .into_iter()
        .collect::<anywhere_engine_core::Fields>();
    if let Some(body) = body {
        arguments.insert("content".into(), Arg::String(body.into()));
    }
    ToolCall {
        id: id.into(),
        name: name.into(),
        arguments,
        side_effect: body.is_some(),
        ..ToolCall::default()
    }
}

async fn prepared(tools: &BoundDeviceTools<'_>, config: &EffectiveConfig, call: &ToolCall) {
    match tools.prepare(config, call).await.unwrap() {
        ToolAuthorization::Allow { .. } => (),
        ToolAuthorization::Deny { reason, basis } => {
            panic!("WS fixture tool was denied: {reason} ({basis:?})")
        }
        ToolAuthorization::Ask { .. } | ToolAuthorization::Delivery { .. } => {
            panic!("WS fixture tool required an unexpected dispatch route")
        }
        ToolAuthorization::InvalidParams { .. } => {
            panic!("WS fixture supplied invalid tool parameters")
        }
    }
}

async fn verify_runtime_files(tools: &BoundDeviceTools<'_>, config: &EffectiveConfig, root: &Path) {
    std::fs::write(root.join("hello.txt"), b"from the reverse Device").unwrap();
    let read = tool_call("fixture-read", "Read", "hello.txt", None);
    prepared(tools, config, &read).await;
    let ToolCompletion::Result(read) = tools.execute(config, &read).await else {
        panic!("reverse Device did not return a Read result");
    };
    assert_eq!(read.outcome, ToolStatus::Completed);
    assert_eq!(read.content, "from the reverse Device");

    let write = tool_call("fixture-write", "Write", "normal.txt", Some("written once"));
    prepared(tools, config, &write).await;
    let ToolCompletion::WithFileChange { result, file_change } = tools.execute(config, &write).await
    else {
        panic!("reverse Device did not return a trustworthy Write result with a file change");
    };
    assert_eq!(result.outcome, ToolStatus::Completed);
    assert_eq!(file_change["change"], "created");
    assert_eq!(
        std::fs::read(root.join("normal.txt")).unwrap(),
        b"written once"
    );

    let bad = tool_call(
        "receipt-integrity",
        "Write",
        "wrong-receipt.txt",
        Some("actual bytes"),
    );
    prepared(tools, config, &bad).await;
    assert!(matches!(
        tools.execute(config, &bad).await,
        ToolCompletion::Unknown
    ));
    assert_eq!(
        std::fs::read(root.join("wrong-receipt.txt")).unwrap(),
        b"actual bytes"
    );

    let archive_key = "b".repeat(64);
    let bytes = b"# Compaction archive\n\n## User\n\nfixture\n";
    let archive = tools
        .archive_compaction(config, &archive_key, bytes)
        .await
        .unwrap();
    let path = root.join(format!("sessions/{SESSION}/compaction/{archive_key}.md"));
    assert_eq!(archive.device_id, "remote-ref");
    assert_eq!(Path::new(&archive.path), path);
    assert_eq!(std::fs::read(path).unwrap(), bytes);
}

async fn control(input: &mut (impl tokio::io::AsyncWrite + Unpin), command: &str, value: Value) {
    let mut message = serde_json::to_vec(&json!({"command":command,"value":value})).unwrap();
    message.push(b'\n');
    input.write_all(&message).await.unwrap();
}

fn map(value: Value) -> Map<String, Value> {
    value.as_object().unwrap().clone()
}

async fn serve<S: DeviceEndpointStore + ProductStore + 'static>(
    listener: TcpListener,
    broker: EngineBroker<S>,
) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            _ = connections.join_next(), if !connections.is_empty() => (),
            socket = listener.accept() => {
                let (socket, _) = socket.unwrap();
                let broker = broker.clone();
                connections.spawn(async move {
                    let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                        let broker = broker.clone();
                        async move {
                            let response = match request.uri().path() {
                                CONNECT => broker.connect(request),
                                DISPATCH => broker.dispatch(request).await,
                                _ => Response::builder().status(StatusCode::NOT_FOUND).body(Full::new(Bytes::new())).unwrap(),
                            };
                            Ok::<_, Infallible>(response)
                        }
                    });
                    let _ = http1::Builder::new().writev(true).serve_connection(TokioIo::new(socket), service).with_upgrades().await;
                });
            }
        }
    }
}
