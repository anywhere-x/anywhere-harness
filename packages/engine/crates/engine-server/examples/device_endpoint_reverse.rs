//! Isolated DE-01..DE-06 wire fixture. From packages/engine run
//! `cargo run --locked --offline -j1 -p anywhere-engine-server --example device_endpoint_reverse`
//! with the existing Node Device runtime, protocol and SDK dist artifacts built.

#[path = "../src/device_endpoint/mod.rs"]
mod device_endpoint;
// The endpoint validates receipts against the device contract, which this isolated fixture
// therefore needs beside it: the same file the Engine compiles with, so the contract is stated once.
#[path = "../src/device_contract.rs"]
mod device_contract;

use std::{
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use device_endpoint::{
    Admission, AdmissionError, Authority, Broker, CONNECT, Certainty, DISPATCH, DispatchStage,
    Path, ProductGeneration, Route, RpcOrigin, VerifiedProduct,
};
use http_body_util::Full;
use hyper::{Response, StatusCode, body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use ring::{
    aead::{self, Aad, LessSafeKey, Nonce, UnboundKey},
    rand::{SecureRandom, SystemRandom},
    signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey},
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    net::TcpListener,
    process::{ChildStdout, Command},
    sync::{oneshot, watch},
    time::{Instant, timeout},
};
use zeroize::Zeroizing;

const PRODUCT: &str = "device-endpoint-fixture";
const WAIT: Duration = Duration::from_secs(20);

fn product() -> ProductGeneration {
    ProductGeneration {
        id: PRODUCT.into(),
        auth_version: 1,
        key_version: 1,
    }
}

/// Test-only implementation of the Store contract with one stable binding.
/// The production Store, database time, and deployment keyring are separate checks.
#[derive(Clone)]
struct FixtureAuthority(Arc<State>);

struct State {
    key: LessSafeKey,
    rows: Mutex<Rows>,
}

#[derive(Default)]
struct Rows {
    signing_key: Vec<u8>,
    enabled: bool,
    binding: Option<(String, String)>,
    route: Option<(Route, Instant)>,
    pause_at_send: Option<PausedRead>,
}

struct PausedRead {
    preceding_reads: u8,
    entered: oneshot::Sender<()>,
    cancelled: oneshot::Sender<()>,
}

struct OnReadDrop(Option<oneshot::Sender<()>>);

impl Drop for OnReadDrop {
    fn drop(&mut self) {
        if let Some(cancelled) = self.0.take() {
            let _ = cancelled.send(());
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Claims {
    aud: String,
    iss: String,
    iat: u64,
    exp: u64,
    product_auth_version: String,
    product_key_version: String,
}

impl Authority for FixtureAuthority {
    fn has_keyring(&self) -> bool {
        true
    }

    fn seal_route(&self, value: &str) -> Result<Value, AdmissionError> {
        let mut nonce = [0; 12];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| AdmissionError::Unavailable)?;
        let mut ciphertext = value.as_bytes().to_vec();
        self.0
            .key
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(b"fixture"),
                &mut ciphertext,
            )
            .map_err(|_| AdmissionError::Unavailable)?;
        Ok(
            json!({"$secret":{"kid":"fixture", "nonce":URL_SAFE_NO_PAD.encode(nonce), "ct":URL_SAFE_NO_PAD.encode(ciphertext)}}),
        )
    }

    fn open_route(&self, value: &Value) -> Result<Zeroizing<String>, AdmissionError> {
        let secret = &value["$secret"];
        let decode = |key| {
            URL_SAFE_NO_PAD
                .decode(secret[key].as_str().ok_or(AdmissionError::Unavailable)?)
                .map_err(|_| AdmissionError::Unavailable)
        };
        let nonce: [u8; 12] = decode("nonce")?
            .try_into()
            .map_err(|_| AdmissionError::Unavailable)?;
        let mut ciphertext = Zeroizing::new(decode("ct")?);
        let plain = self
            .0
            .key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(b"fixture"),
                &mut ciphertext,
            )
            .map_err(|_| AdmissionError::Unavailable)?;
        Ok(Zeroizing::new(
            std::str::from_utf8(plain)
                .map_err(|_| AdmissionError::Unavailable)?
                .to_owned(),
        ))
    }

    async fn authenticate(&self, jwt: &str) -> Result<VerifiedProduct, AdmissionError> {
        let rejected = AdmissionError::Rejected;
        let (signed, sig) = jwt.rsplit_once('.').ok_or(rejected)?;
        let (header, payload) = signed.split_once('.').ok_or(rejected)?;
        let decode = |value| URL_SAFE_NO_PAD.decode(value).map_err(|_| rejected);
        let header: Value = serde_json::from_slice(&decode(header)?).map_err(|_| rejected)?;
        let claims: Claims = serde_json::from_slice(&decode(payload)?).map_err(|_| rejected)?;
        let rows = self
            .0
            .rows
            .lock()
            .map_err(|_| AdmissionError::Unavailable)?;
        UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, &rows.signing_key)
            .verify(signed.as_bytes(), &decode(sig)?)
            .map_err(|_| rejected)?;
        if !rows.enabled
            || header["alg"] != "RS256"
            || claims.aud != "anywhere-engine"
            || claims.iss != PRODUCT
            || claims.product_auth_version != "1"
            || claims.product_key_version != "1"
            || claims.iat > now()
            || claims.exp <= now()
            || claims.exp.saturating_sub(claims.iat) > 300
        {
            return Err(rejected);
        }
        Ok(VerifiedProduct {
            generation: product(),
            expires_at: claims.exp as f64,
        })
    }

    async fn admit(&self, request: Admission) -> Result<Route, AdmissionError> {
        let device_endpoint::Registration::Product(registrant) = request.registration else {
            return Err(AdmissionError::Rejected);
        };
        let mut rows = self
            .0
            .rows
            .lock()
            .map_err(|_| AdmissionError::Unavailable)?;
        if !rows.enabled
            || registrant.generation != product()
            || registrant.expires_at <= now() as f64
        {
            return Err(AdmissionError::Rejected);
        }
        let endpoint = match (&rows.binding, &request.existing_endpoint) {
            (Some((endpoint, device)), existing)
                if device == &request.device_id
                    && existing.as_ref().is_none_or(|id| id == endpoint) =>
            {
                endpoint.clone()
            }
            (None, None) => {
                rows.binding = Some((request.proposed_endpoint.clone(), request.device_id.clone()));
                request.proposed_endpoint
            }
            _ => return Err(AdmissionError::Rejected),
        };
        let route = Route {
            endpoint,
            connection_id: request.connection_id,
            device_id: request.device_id,
            runtime_instance_id: request.runtime_instance_id,
            owner_node_id: request.owner_node_id,
            rpc_origin: request.rpc_origin,
            sealed_credential: request.sealed_credential,
            product: Some(registrant.generation),
        };
        rows.route = Some((route.clone(), Instant::now() + Duration::from_secs(10)));
        Ok(route)
    }

    async fn current(
        &self,
        endpoint: &str,
        caller: &ProductGeneration,
    ) -> Result<Option<Route>, AdmissionError> {
        let pause = {
            let mut rows = self
                .0
                .rows
                .lock()
                .map_err(|_| AdmissionError::Unavailable)?;
            match rows.pause_at_send.as_mut() {
                Some(pause) if pause.preceding_reads == 0 => rows.pause_at_send.take(),
                Some(pause) => {
                    pause.preceding_reads -= 1;
                    None
                }
                None => None,
            }
        };
        if let Some(pause) = pause {
            let _dropped = OnReadDrop(Some(pause.cancelled));
            let _ = pause.entered.send(());
            std::future::pending::<()>().await;
        }
        let rows = self
            .0
            .rows
            .lock()
            .map_err(|_| AdmissionError::Unavailable)?;
        Ok(rows
            .route
            .as_ref()
            .filter(|(route, expires)| {
                rows.enabled
                    && *expires > Instant::now()
                    && route.endpoint == endpoint
                    && route.product.as_ref() == Some(caller)
            })
            .map(|(route, _)| route.clone()))
    }

    async fn renew(&self, requested: &Route) -> Result<bool, AdmissionError> {
        let mut rows = self
            .0
            .rows
            .lock()
            .map_err(|_| AdmissionError::Unavailable)?;
        if !rows.enabled {
            return Ok(false);
        }
        let Some((route, expires)) = rows.route.as_mut() else {
            return Ok(false);
        };
        if route.endpoint != requested.endpoint
            || route.connection_id != requested.connection_id
            || *expires <= Instant::now()
        {
            return Ok(false);
        }
        *expires = Instant::now() + Duration::from_secs(10);
        Ok(true)
    }

    async fn release(&self, endpoint: &str, connection_id: &str) {
        let mut rows = self.0.rows.lock().unwrap();
        if rows.route.as_ref().is_some_and(|(route, _)| {
            route.endpoint == endpoint && route.connection_id == connection_id
        }) {
            rows.route = None;
        }
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

async fn listen(
    listener: TcpListener,
    broker: Arc<Broker<FixtureAuthority>>,
    rpc_count: Arc<AtomicUsize>,
) {
    while let Ok((socket, _)) = listener.accept().await {
        let broker = broker.clone();
        let count = rpc_count.clone();
        tokio::spawn(async move {
            let service = service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                let broker = broker.clone();
                let count = count.clone();
                async move {
                    let response = match request.uri().path() {
                        CONNECT => broker.connect(request),
                        DISPATCH => {
                            count.fetch_add(1, Ordering::Relaxed);
                            broker.dispatch(request).await
                        }
                        _ => Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Full::new(Bytes::new()))
                            .unwrap(),
                    };
                    Ok::<_, Infallible>(response)
                }
            });
            let _ = http1::Builder::new()
                .writev(true)
                .serve_connection(TokioIo::new(socket), service)
                .with_upgrades()
                .await;
        });
    }
}

async fn receive(lines: &mut Lines<BufReader<ChildStdout>>) -> Value {
    let line = timeout(WAIT, lines.next_line())
        .await
        .expect("Node fixture event timed out")
        .expect("Node fixture stream failed")
        .expect("Node fixture exited early");
    serde_json::from_str(&line).expect("Node fixture emitted invalid control output")
}

async fn control(input: &mut (impl tokio::io::AsyncWrite + Unpin), command: &str, value: Value) {
    let mut message = serde_json::to_vec(&json!({"command":command,"value":value})).unwrap();
    message.push(b'\n');
    input
        .write_all(&message)
        .await
        .expect("Node fixture control pipe closed");
}

fn object(value: Value) -> Map<String, Value> {
    value.as_object().unwrap().clone()
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    std::fs::write(root.join("work.txt"), b"real Node Device\n").unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_addr = a.local_addr().unwrap();
    let b_addr = b.local_addr().unwrap();
    let mut key = [0; 32];
    SystemRandom::new().fill(&mut key).unwrap();
    let authority = FixtureAuthority(Arc::new(State {
        key: LessSafeKey::new(UnboundKey::new(&aead::AES_256_GCM, &key).unwrap()),
        rows: Mutex::new(Rows::default()),
    }));
    let (stop, shutdown) = watch::channel(false);
    let node_a = Broker::new(
        authority.clone(),
        "node-a".into(),
        RpcOrigin::single_listener(a_addr).unwrap(),
        shutdown.clone(),
    )
    .unwrap();
    let node_b = Broker::new(
        authority.clone(),
        "node-b".into(),
        RpcOrigin::declared(&format!("http://{b_addr}")).unwrap(),
        shutdown,
    )
    .unwrap();
    let a_count = Arc::new(AtomicUsize::new(0));
    let b_count = Arc::new(AtomicUsize::new(0));
    let accept_a = tokio::spawn(listen(a, node_a.clone(), a_count.clone()));
    let accept_b = tokio::spawn(listen(b, node_b.clone(), b_count.clone()));
    let mut child = Command::new("node")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/device_endpoint_peer.mjs"
        ))
        .args([a_addr.to_string(), b_addr.to_string()])
        .arg(&root)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    let signing_key = receive(&mut output).await;
    {
        let mut rows = authority.0.rows.lock().unwrap();
        rows.signing_key = STANDARD
            .decode(signing_key["public_key"].as_str().unwrap())
            .unwrap();
        rows.enabled = true;
    }
    let mut credential = [0; 32];
    SystemRandom::new().fill(&mut credential).unwrap();
    let credential = Zeroizing::new(URL_SAFE_NO_PAD.encode(credential));
    control(&mut input, "begin", json!(credential.as_str())).await;
    let first = receive(&mut output).await;
    let endpoint = first["endpoint"].as_str().unwrap();
    let read_identity = |broker: Arc<Broker<FixtureAuthority>>, endpoint: String| async move {
        broker
            .call(&product(), &endpoint, Path::Identity, None, None, None, None)
            .await
            .unwrap()
    };
    let initial = read_identity(node_b.clone(), endpoint.into()).await;
    assert_eq!(initial.body["device_id"], "isolated-device");
    assert_eq!(
        initial.body["runtime_instance_id"],
        first["runtimeInstanceId"]
    );
    assert_eq!(a_count.load(Ordering::Relaxed), 1);

    let different_product = ProductGeneration {
        id: "unrelated-product".into(),
        ..product()
    };
    let denied = node_b
        .call(
            &different_product,
            endpoint,
            Path::Identity,
            None,
            None,
            None,
            None,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(denied.dispatch_stage, DispatchStage::NotSent);
    assert_eq!(a_count.load(Ordering::Relaxed), 1);
    control(&mut input, "bad-rpc-bearers", json!(a_addr.to_string())).await;
    assert_eq!(
        receive(&mut output).await["statuses"],
        json!([401, 401, 401])
    );

    let authorization = json!({"stage":"device_dispatch","transport":"ws",
        "auth_context":{"kind":"direct_device","authorization_context_id":"fixture-operation","product_id":PRODUCT,"product_auth_version":"1","product_key_version":"1"},
        "device_auth":{"scheme":"bearer","credential":credential.as_str()}});
    let capabilities = object(
        json!({"protocol_version":device_contract::PROTOCOL_VERSION,"device_id":"isolated-device","request_id":"facts","operation":"capabilities","authorization":authorization,"params":{}}),
    );
    let facts = node_b
        .call(
            &product(),
            endpoint,
            Path::Operation,
            Some(capabilities.clone()),
            None,
            None,
                None,
        )
        .await
        .unwrap();
    assert_eq!(
        facts.body["state"],
        "completed",
        "Device capabilities rejected: {:?}",
        facts.body["error"]["code"].as_str()
    );
    control(
        &mut input,
        "admission",
        facts.body["result"]["admission_clock"].clone(),
    )
    .await;
    let mut read = object(
        json!({"protocol_version":device_contract::PROTOCOL_VERSION,"device_id":"isolated-device","runtime_instance_id":first["runtimeInstanceId"],"request_id":"read","operation":"file.read","authorization":authorization,"params":{"root":root,"path":"work.txt","offset":0,"length":32}}),
    );
    read.extend(object(receive(&mut output).await));
    let answer = node_b
        .call(
            &product(),
            endpoint,
            Path::Operation,
            Some(read.clone()),
            None,
            None,
                None,
        )
        .await
        .unwrap();
    assert_eq!(answer.body["state"], "completed");
    assert_eq!(
        STANDARD
            .decode(answer.body["result"]["data_b64"].as_str().unwrap())
            .unwrap(),
        b"real Node Device\n"
    );

    control(&mut input, "replace", Value::Null).await;
    let second = receive(&mut output).await;
    assert_eq!(second["endpoint"], endpoint);
    assert_ne!(second["connectionId"], first["connectionId"]);
    assert_ne!(second["runtimeInstanceId"], first["runtimeInstanceId"]);
    control(&mut input, "disconnect-old", Value::Null).await;
    assert_eq!(receive(&mut output).await["detached"], true);
    let current = read_identity(node_a.clone(), endpoint.into()).await;
    assert_eq!(
        current.body["runtime_instance_id"],
        second["runtimeInstanceId"]
    );
    let stale = node_a
        .call(
            &product(),
            endpoint,
            Path::Operation,
            Some(read.clone()),
            Some(&initial.generation),
            None,
                None,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(stale.code, "RUNTIME_INSTANCE_MISMATCH");
    assert_eq!(stale.result_certainty, Certainty::NotExecuted);
    assert_eq!(b_count.load(Ordering::Relaxed), 1);
    let denied = node_a
        .call(
            &product(),
            endpoint,
            Path::Next,
            Some(object(
                json!({"stream_id":"old-observation","authorization":authorization,"wait_ms":0}),
            )),
            Some(&initial.generation),
            None,
                None,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(denied.dispatch_stage, DispatchStage::NotSent);
    assert_eq!(b_count.load(Ordering::Relaxed), 1);

    // Cancel on node A after the owning broker reached its final DB check.
    // The owner must stop waiting for that check and retain the usable socket.
    let (entered, owner_entered) = oneshot::channel();
    let (cancelled, owner_cancelled) = oneshot::channel();
    authority.0.rows.lock().unwrap().pause_at_send = Some(PausedRead {
        preceding_reads: 2,
        entered,
        cancelled,
    });
    let cancelled_request = tokio::spawn(read_identity(node_a.clone(), endpoint.into()));
    timeout(WAIT, owner_entered).await.unwrap().unwrap();
    cancelled_request.abort();
    assert!(matches!(cancelled_request.await, Err(error) if error.is_cancelled()));
    timeout(WAIT, owner_cancelled).await.unwrap().unwrap();
    let still_connected = read_identity(node_a.clone(), endpoint.into()).await;
    assert_eq!(still_connected.generation, current.generation);
    assert_eq!(b_count.load(Ordering::Relaxed), 3);

    let facts = node_a
        .call(
            &product(),
            endpoint,
            Path::Operation,
            Some(capabilities),
            None,
            None,
                None,
        )
        .await
        .unwrap();
    control(
        &mut input,
        "admission",
        facts.body["result"]["admission_clock"].clone(),
    )
    .await;
    read.extend(object(receive(&mut output).await));
    read.insert(
        "runtime_instance_id".into(),
        second["runtimeInstanceId"].clone(),
    );
    read.insert("request_id".into(), json!("lose-receipt"));
    read.insert("operation".into(), json!("file.write"));
    read.insert("params".into(), json!({"root":root,"path":"exclusive.txt","data_b64":STANDARD.encode(b"one publication"),"create_new":true}));
    let lost = node_a
        .call(
            &product(),
            endpoint,
            Path::Operation,
            Some(read),
            None,
            None,
                None,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(lost.dispatch_stage, DispatchStage::Sent);
    assert_eq!(lost.result_certainty, Certainty::Unknown);
    assert_eq!(b_count.load(Ordering::Relaxed), 5);
    control(&mut input, "counts", Value::Null).await;
    assert_eq!(receive(&mut output).await["lostReceipts"], 1);
    assert_eq!(
        std::fs::read(root.join("exclusive.txt")).unwrap(),
        b"one publication"
    );

    control(&mut input, "replace", Value::Null).await;
    let last = receive(&mut output).await;
    assert_eq!(last["endpoint"], endpoint);
    let last = read_identity(node_a.clone(), endpoint.into()).await;
    assert_ne!(last.generation, current.generation);
    authority.0.rows.lock().unwrap().enabled = false;
    let denied = node_a
        .call(&product(), endpoint, Path::Identity, None, None, None, None)
        .await
        .err()
        .unwrap();
    assert_eq!(denied.dispatch_stage, DispatchStage::NotSent);
    assert_eq!(b_count.load(Ordering::Relaxed), 6);

    stop.send_replace(true);
    timeout(WAIT, async {
        tokio::join!(node_a.drain(), node_b.drain());
    })
    .await
    .unwrap();
    assert!(authority.0.rows.lock().unwrap().route.is_none());
    control(&mut input, "end", Value::Null).await;
    drop(input);
    assert!(
        timeout(WAIT, child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    accept_a.abort();
    accept_b.abort();
    println!("DE-05 isolated Rust broker and Node Device fixture passed");
}
