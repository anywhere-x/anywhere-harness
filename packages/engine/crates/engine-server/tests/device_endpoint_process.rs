#![cfg(feature = "database-contract-tests")]
// @proves DE-01 DE-03 DE-05 DE-06

#[path = "engine_fixture_support/environment.rs"]
mod fixture_environment;
#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;

use std::{fs, net::SocketAddr, num::NonZeroU16, process::Stdio, time::Duration};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{ProductStore, device_endpoint::DeviceEndpointStore},
};
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use reqwest::{Client, StatusCode};
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use rsa::{
    RsaPublicKey,
    pkcs1::DecodeRsaPublicKey,
    pkcs8::{EncodePublicKey, LineEnding},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{ChildStdout, Command},
    time::timeout,
};
use zeroize::Zeroizing;

const WAIT: Duration = Duration::from_secs(30);
const CONNECT: &str = "/v1/device-endpoints/connect";
const DISPATCH: &str = "/v1/device-endpoints/dispatch";
const PRODUCT: &str = "device-endpoint-fixture";

#[tokio::test]
async fn device_endpoint_real_process_routes_and_drains_socket() {
    let directory = tempfile::tempdir().unwrap();
    let root = fixture_environment::fixture_root(directory.path());
    let device_root = root.join("device");
    fs::create_dir(&device_root).unwrap();
    let db = root.join("device-fixture.db");
    let config = root.join("device-fixture.json");
    let master = Zeroizing::new(rand::random::<[u8; 32]>());
    fs::write(&config, json!({
        "server":{"deployment_mode":"single","host":"127.0.0.1","port":0,"local_devices":"deny",
            "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
            "master_keys":{"active":"fixture","keys":[{"kid":"fixture","key":"${DEVICE_ENDPOINT_FIXTURE_MASTER}"}]}},
        "auth":{"allow_product_registration":false},
        "components":{"store":{"type":"sqlite","config":{"path":db}},"message_bus":{"type":"in_process"}}
    }).to_string()).unwrap();
    let mut engine = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"))
        .env_clear()
        .envs(fixture_environment::system_environment())
        .env(
            "DEVICE_ENDPOINT_FIXTURE_MASTER",
            Zeroizing::new(STANDARD.encode(*master)).as_str(),
        )
        .current_dir(&root)
        .arg("--config")
        .arg(&config)
        .arg("--parent-control")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut engine_stdout = BufReader::new(engine.stdout.take().unwrap()).lines();
    let announcement = line(&mut engine_stdout).await;
    let address: SocketAddr = announcement
        .strip_prefix("Engine started: http://")
        .unwrap()
        .parse()
        .unwrap();
    assert!(address.ip().is_loopback() && address.port() != 0);
    let origin = format!("http://{address}");
    let http = Client::builder()
        .no_proxy()
        .pool_max_idle_per_host(0)
        .http1_only()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(WAIT)
        .build()
        .unwrap();
    let response = http
        .get(format!("{origin}{CONNECT}?fixture=1"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let mut peer = Command::new("node")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/device_endpoint_peer.mjs"
        ))
        .args([address.to_string(), address.to_string()])
        .arg(&device_root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = peer.stdin.take().unwrap();
    let mut output = BufReader::new(peer.stdout.take().unwrap()).lines();
    let key = event(&mut output).await;
    let key = STANDARD
        .decode(key["public_key"].as_str().unwrap())
        .unwrap();
    let pem = RsaPublicKey::from_pkcs1_der(&key)
        .unwrap()
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    let store = SqliteProvider::open(&db, NonZeroU16::MIN).await.unwrap();
    store
        .product_put(PRODUCT, "Isolated Device endpoint", &pem)
        .await
        .unwrap();
    let bearer = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
    control(&mut input, "begin", json!(bearer.as_str())).await;
    let connected = event(&mut output).await;
    let endpoint = connected["endpoint"].as_str().unwrap();
    let connection = connected["connectionId"].as_str().unwrap();
    let runtime = connected["runtimeInstanceId"].as_str().unwrap();
    let route = store
        .endpoint_current(endpoint, PRODUCT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(route.rpc_url, origin);
    assert_eq!(route.connection_id, connection);
    assert_eq!(route.runtime_instance_id, runtime);
    let credential = routing_bearer(&master, route.rpc_credential.as_value());
    control(&mut input, "bad-rpc-bearers", json!(address.to_string())).await;
    assert_eq!(event(&mut output).await["statuses"], json!([401, 401, 401]));
    let url = format!("{origin}{DISPATCH}");
    let response = http
        .post(format!("{url}?fixture=1"))
        .bearer_auth(credential.as_str())
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let dispatch = |id: &str, path: &str, body: Option<Value>| {
        let mut frame = json!({"type":"request","id":id,"method":if body.is_some() {"POST"} else {"GET"},"path":path});
        if let Some(body) = body {
            frame["body"] = body;
        }
        http.post(&url)
            .bearer_auth(credential.as_str())
            .header("connection", "close")
            .json(&json!({"endpoint":endpoint,"connection_id":connection,
                "caller":{"id":PRODUCT,"auth_version":1,"key_version":1},"frame":frame}))
    };
    let identity = rpc(dispatch("identity", "/v1/device/identity", None)).await;
    let manifest: Value = serde_json::from_str(include_str!(
        "../../../../device-protocol/contracts/manifest.json"
    ))
    .unwrap();
    assert_eq!(identity["id"], "identity");
    assert_eq!(
        identity["body"],
        json!({"protocol_version":manifest["protocol_version"],"device_id":"isolated-device",
        "runtime_instance_id":runtime})
    );

    let authorization = json!({"stage":"device_dispatch","transport":"ws",
        "auth_context":{"kind":"direct_device","authorization_context_id":"fixture-operation","product_id":PRODUCT,"product_auth_version":"1","product_key_version":"1"},
        "device_auth":{"scheme":"bearer","credential":bearer.as_str()}});
    let capabilities = rpc(dispatch("caps", "/v1/device", Some(json!({"protocol_version":manifest["protocol_version"],"device_id":"isolated-device",
        "request_id":"caps-req","operation":"capabilities","authorization":authorization,"params":{}})))).await;
    assert_eq!(capabilities["body"]["state"], "completed");
    // Pairing is by the protocol version (DV-26): the facts state it and name no contract digest.
    assert_eq!(capabilities["body"]["result"]["protocol_version"], manifest["protocol_version"]);
    assert!(capabilities["body"]["result"].get("contract_digest").is_none());
    control(
        &mut input,
        "admission",
        capabilities["body"]["result"]["admission_clock"].clone(),
    )
    .await;
    let fields = event(&mut output).await;
    fs::write(device_root.join("file.txt"), b"actual Device bytes").unwrap();
    let mut read = json!({"protocol_version":manifest["protocol_version"],"device_id":"isolated-device","runtime_instance_id":runtime,
        "request_id":"file-read-req","operation":"file.read","authorization":authorization,
        "params":{"root":device_root,"path":"file.txt","offset":0,"length":64}});
    read.as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    let reply = rpc(dispatch("read", "/v1/device", Some(read))).await;
    assert_eq!(reply["id"], "read");
    assert_eq!(reply["body"]["request_id"], "file-read-req");
    assert_eq!(reply["body"]["state"], "completed");
    let bytes = STANDARD
        .decode(reply["body"]["result"]["data_b64"].as_str().unwrap())
        .unwrap();
    assert_eq!(bytes, b"actual Device bytes");

    engine
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"shutdown\n")
        .await
        .unwrap();
    assert!(
        timeout(WAIT, engine.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert!(
        store
            .endpoint_current(endpoint, PRODUCT)
            .await
            .unwrap()
            .is_none()
    );
    let read_only =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let counts: (i64, i64) = read_only.query_row(
        "SELECT (SELECT count(*) FROM device_endpoint_bindings), (SELECT count(*) FROM device_endpoint_connections)",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_eq!(counts, (1, 0));
    control(&mut input, "end", Value::Null).await;
    drop(input);
    assert!(timeout(WAIT, peer.wait()).await.unwrap().unwrap().success());
}

async fn rpc(request: reqwest::RequestBuilder) -> Value {
    let reply = request.send().await.unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    let body: Value = reply.json().await.unwrap();
    assert_eq!(body["type"], "response");
    body
}

fn routing_bearer(master: &[u8; 32], envelope: &Value) -> Zeroizing<String> {
    let fields = &envelope["$secret"];
    let nonce = URL_SAFE_NO_PAD
        .decode(fields["nonce"].as_str().unwrap())
        .unwrap();
    let nonce = Nonce::assume_unique_for_key(nonce.try_into().unwrap());
    let mut cipher = Zeroizing::new(
        URL_SAFE_NO_PAD
            .decode(fields["ct"].as_str().unwrap())
            .unwrap(),
    );
    let key = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, master).unwrap());
    let plain = key
        .open_in_place(
            nonce,
            Aad::from(fields["kid"].as_str().unwrap().as_bytes()),
            &mut cipher,
        )
        .unwrap();
    Zeroizing::new(serde_json::from_slice(plain).unwrap())
}

async fn line(output: &mut Lines<BufReader<ChildStdout>>) -> String {
    timeout(WAIT, output.next_line())
        .await
        .unwrap()
        .unwrap()
        .expect("fixture process exited early")
}

async fn event(output: &mut Lines<BufReader<ChildStdout>>) -> Value {
    serde_json::from_str(&line(output).await).expect("invalid Node fixture event")
}

async fn control(input: &mut (impl tokio::io::AsyncWrite + Unpin), command: &str, value: Value) {
    let message = format!("{}\n", json!({"command":command,"value":value}));
    input.write_all(message.as_bytes()).await.unwrap();
}
