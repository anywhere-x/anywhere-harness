//! DE-05/DE-06 regression over loopback using a synthetic Device transport refusal.

use std::{
    convert::Infallible,
    io,
    pin::Pin,
    sync::{Mutex, atomic::{AtomicUsize, Ordering}},
    task::{Context, Poll},
};

use hyper::{server::conn::http1, service::service_fn};
use serde_json::json;
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinSet,
};
use tokio_tungstenite::client_async;

use super::*;
use crate::device_endpoint::{Certainty, DispatchStage, Path, RpcOrigin, SendDeadline, VerifiedProduct, clock};

const BUDGET: Duration = Duration::from_secs(20);
const TEST_TOKEN: &str = "fixture-hello";
const SEALED_HANDLE: &str = "fixture-routing-secret-handle";

#[derive(Clone, Default)]
struct FixtureAuthority {
    shared: Arc<std::sync::Mutex<FixtureState>>,
    hide_route: Arc<std::sync::atomic::AtomicBool>,
    hold_lookup: Arc<std::sync::Mutex<Option<LookupGate>>>,
}

struct LookupGate {
    skip: usize,
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

#[derive(Default)]
struct FixtureState {
    route: Option<Route>,
    extra_caller: Option<ProductGeneration>,
    routing_credential: Option<Zeroizing<String>>,
}

fn product() -> ProductGeneration {
    ProductGeneration {
        id: "fixture-product".into(),
        auth_version: 1,
        key_version: 1,
    }
}

impl Authority for FixtureAuthority {
    fn has_keyring(&self) -> bool {
        true
    }

    fn seal_route(&self, value: &str) -> Result<Value, AdmissionError> {
        self.shared.lock().unwrap().routing_credential = Some(Zeroizing::new(value.to_owned()));
        Ok(json!(SEALED_HANDLE))
    }

    fn open_route(&self, value: &Value) -> Result<Zeroizing<String>, AdmissionError> {
        if value != SEALED_HANDLE {
            return Err(AdmissionError::Unavailable);
        }
        self.shared
            .lock()
            .unwrap()
            .routing_credential
            .clone()
            .ok_or(AdmissionError::Unavailable)
    }

    async fn authenticate(&self, jwt: &str) -> Result<VerifiedProduct, AdmissionError> {
        if jwt != TEST_TOKEN {
            return Err(AdmissionError::Rejected);
        }
        Ok(VerifiedProduct {
            generation: product(),
            expires_at: f64::MAX,
        })
    }

    async fn admit(&self, admission: Admission) -> Result<Route, AdmissionError> {
        let route = Route {
            endpoint: admission.proposed_endpoint,
            connection_id: admission.connection_id,
            device_id: admission.device_id,
            runtime_instance_id: admission.runtime_instance_id,
            owner_node_id: admission.owner_node_id,
            rpc_origin: admission.rpc_origin,
            sealed_credential: admission.sealed_credential,
            product: match admission.registration {
                crate::device_endpoint::Registration::Product(p) => Some(p.generation),
                crate::device_endpoint::Registration::Independent(_) => None,
            },
        };
        self.shared.lock().unwrap().route = Some(route.clone());
        Ok(route)
    }

    async fn current(
        &self,
        endpoint: &str,
        caller: &ProductGeneration,
    ) -> Result<Option<Route>, AdmissionError> {
        let gate = {
            let mut armed = self.hold_lookup.lock().unwrap();
            match armed.as_mut() {
                Some(gate) if gate.skip > 0 => {
                    gate.skip -= 1;
                    None
                }
                _ => armed.take(),
            }
        };
        if let Some(gate) = gate {
            gate.reached.send(()).unwrap();
            let _ = gate.release.await;
        }
        if self.hide_route.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let state = self.shared.lock().unwrap();
        Ok(state.route.as_ref().filter(|route| {
            route.endpoint == endpoint && (route.product.as_ref() == Some(caller) || state.extra_caller.as_ref() == Some(caller))
        }).cloned())
    }

    async fn renew(&self, _: &Route) -> Result<bool, AdmissionError> {
        Ok(true)
    }

    async fn release(&self, _: &str, _: &str) {
        self.shared.lock().unwrap().route = None;
    }
}

// @proves DE-05
#[tokio::test]
async fn rpc_applies_size_and_authorization_per_request() {
    use tokio::io::AsyncWriteExt;

    timeout(BUDGET, async {
        let fixture = RpcFixture::start().await;

        // Concurrent bodies are admitted independently, even when one body
        // declares the maximum frame size and has yet to arrive.
        let mut held = fixture.expect_upload(wire::FRAME_BYTES).await;
        assert_eq!(http_status(&mut held).await, 100);
        let mut small = fixture.expect_upload(1).await;
        assert_eq!(http_status(&mut small).await, 100);
        small.get_mut().write_all(b"[").await.unwrap();
        assert_eq!(http_status(&mut small).await, 400);
        let mut oversized = fixture.expect_upload(wire::FRAME_BYTES + 1).await;
        assert_eq!(http_status(&mut oversized).await, 400);
        let mut unauthenticated = TcpStream::connect(fixture.address).await.unwrap();
        let head = fixture.headers(1, true).replace(fixture.credential.as_str(), &"x".repeat(43));
        unauthenticated.write_all(head.as_bytes()).await.unwrap();
        assert_eq!(http_status(&mut tokio::io::BufReader::new(unauthenticated)).await, 401);
        drop(held);
        fixture.owner.rpc_activity.wait().await;

        let mut shutting_down = fixture.expect_upload(wire::FRAME_BYTES).await;
        assert_eq!(http_status(&mut shutting_down).await, 100);
        fixture.stop.send_replace(true);
        assert_eq!(http_status(&mut shutting_down).await, 503);
        fixture.owner.drain().await;
    }).await.expect("loopback fixture deadline");
}

// @proves DE-01 DE-05 DE-06
#[tokio::test]
async fn device_endpoint_drain_matches_the_http_and_websocket_contract() {
    use tokio::io::AsyncReadExt;

    let contract: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../semantic/specs/05-sdk/contracts/openapi.json"
    ))).unwrap();
    let upgrade = &contract["paths"][wire::CONNECT]["get"]["x-drain"];
    let dispatch = &contract["paths"][wire::DISPATCH]["post"]["x-drain"];
    timeout(BUDGET, async {
        let mut fixture = RpcFixture::start().await;
        let mut upload = fixture.expect_upload(wire::FRAME_BYTES).await;
        assert_eq!(http_status(&mut upload).await, 100);
        fixture.stop.send_replace(true);

        let status = http_status(&mut upload).await;
        let mut body = String::new();
        upload.read_to_string(&mut body).await.unwrap();
        let body: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(json!(status), dispatch["http_status"]);
        assert_eq!(body, json!({"error": dispatch["error"]}));
        assert_eq!(body["error"], "DEVICE_UNAVAILABLE");

        let response = reqwest::Client::new()
            .get(format!("http://{}{}", fixture.address, wire::CONNECT))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
            .send().await.unwrap();
        assert_eq!(json!(response.status().as_u16()), upgrade["http_status"]);
        let body: Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
        assert_eq!(body, json!({"error": upgrade["error"]}));
        assert_eq!(body["error"], "DEVICE_UNAVAILABLE");

        loop {
            match fixture.socket.next().await.unwrap().unwrap() {
                Message::Close(Some(frame)) => {
                    assert_eq!(frame.code, CloseCode::Away);
                    assert_eq!(json!(u16::from(frame.code)), upgrade["established_close_code"]);
                    break;
                }
                Message::Ping(_) => continue,
                other => panic!("unexpected frame during drain: {other:?}"),
            }
        }
        fixture.owner.drain().await;
    }).await.expect("loopback drain deadline");
}

// @proves DE-05 DE-06
#[tokio::test]
async fn rpc_shutdown_waits_for_reply_write_or_discard() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, duplex};

    timeout(BUDGET, async {
        let mut fixture = RpcFixture::start().await;
        let reply = fixture.identity_reply("held");

        for discard in [false, true] {
            let (mut client, writer) = duplex(4096);
            let (attempted, writing) = oneshot::channel();
            let gate = Arc::new(Mutex::new(OutputGate {
                attempted: Some(attempted), waker: None, open: false, first_byte: false,
                jump_after_continuation: false,
            }));
            let io = BlockedOutput { writer, gate: gate.clone() };
            let owner = fixture.owner.clone();
            let server = tokio::spawn(async move {
                let service = service_fn(move |request| {
                    let owner = owner.clone();
                    async move { Ok::<_, Infallible>(owner.dispatch(request).await) }
                });
                http1::Builder::new().writev(true).serve_connection(TokioIo::new(io), service).await
            });
            let upload = fixture.dispatch_body("held", None);
            client.write_all(fixture.headers(upload.len(), false).as_bytes()).await.unwrap();
            client.write_all(&upload).await.unwrap();
            assert_eq!(next_request(&mut fixture.socket).await["id"], "held");
            fixture.socket.send(Message::Text(reply.clone().into())).await.unwrap();
            writing.await.unwrap();

            let mut overflow = fixture.expect_upload(upload.len()).await;
            assert_eq!(http_status(&mut overflow).await, 100);
            overflow.get_mut().write_all(&upload).await.unwrap();
            assert_eq!(next_request(&mut fixture.socket).await["id"], "held");
            fixture.socket.send(Message::Text(reply.clone().into())).await.unwrap();
            let completed = rpc_response(&mut overflow).await;
            assert_eq!(completed.id, "held");
            assert!(completed.result().is_ok());

            if discard {
                fixture.stop.send_replace(true);
                // Draining waits for the write queue, even after the WS actor stops.
                let socket_slots = fixture.owner.connections.acquire_many(wire::CONNECTIONS as u32).await.unwrap();
                drop(socket_slots);
                let drain = fixture.owner.drain();
                tokio::pin!(drain);
                poll_fn(|cx| {
                    assert!(drain.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                }).await;
                server.abort();
                assert!(server.await.unwrap_err().is_cancelled());
                drain.await;
            } else {
                let waker = {
                    let mut gate = gate.lock().unwrap();
                    gate.open = true;
                    gate.waker.take().unwrap()
                };
                waker.wake();
                let mut output = BufReader::new(client);
                assert_eq!(http_status(&mut output).await, 200);
                let mut actual = String::new();
                output.read_to_string(&mut actual).await.unwrap();
                assert_eq!(actual, reply);
                server.await.unwrap().unwrap();
            }
            fixture.owner.rpc_activity.wait().await;
        }
    }).await.expect("loopback fixture deadline");
}

// @proves DE-05 DE-06
#[tokio::test]
async fn rpc_cancel_after_send_and_replacement_during_upload_reclaim_admission() {
    use tokio::io::AsyncWriteExt;

    timeout(BUDGET, async {
        let mut fixture = RpcFixture::start().await;
        let upload = fixture.dispatch_body("cancelled", None);
        let mut client = fixture.expect_upload(upload.len()).await;
        assert_eq!(http_status(&mut client).await, 100);
        client.get_mut().write_all(&upload).await.unwrap();
        assert_eq!(next_request(&mut fixture.socket).await["id"], "cancelled");
        drop(client);
        fixture.owner.rpc_activity.wait().await;
        // A late device reply has no HTTP receiver to charge.
        let reply = fixture.identity_reply("cancelled");
        fixture.socket.send(Message::Text(reply.into())).await.unwrap();

        let upload = fixture.dispatch_body("old", Some(60_000));
        let mut client = fixture.expect_upload(upload.len()).await;
        assert_eq!(http_status(&mut client).await, 100);
        fixture.authority.shared.lock().unwrap().route.as_mut().unwrap().connection_id =
            format!("dcn_{}", "c".repeat(32));
        client.get_mut().write_all(&upload).await.unwrap();
        let refused = rpc_response(&mut client).await;
        assert_eq!(refused.id, "old");
        assert_eq!(refused.result().unwrap_err(), unavailable());
        fixture.owner.rpc_activity.wait().await;
        fixture.stop.send_replace(true);
        fixture.owner.drain().await;
    }).await.expect("loopback fixture deadline");
}

struct RpcFixture {
    address: std::net::SocketAddr,
    authority: FixtureAuthority,
    owner: Arc<Broker<FixtureAuthority>>,
    stop: watch::Sender<bool>,
    socket: WebSocketStream<TcpStream>,
    route: Route,
    credential: Zeroizing<String>,
    _server: JoinSet<()>,
}

impl RpcFixture {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, shutdown) = watch::channel(false);
        let authority = FixtureAuthority::default();
        let owner = Broker::new(
            authority.clone(), "fixture-owner".into(), RpcOrigin::single_listener(address).unwrap(), shutdown,
        ).unwrap();
        let mut server = JoinSet::new();
        server.spawn(serve(listener, owner.clone(), Arc::new(AtomicUsize::new(0))));
        let (mut socket, _) = client_async(
            format!("ws://{address}{}", wire::CONNECT),
            TcpStream::connect(address).await.unwrap(),
        ).await.unwrap();
        socket.send(Message::Text(json!({
            "type":"hello", "token":TEST_TOKEN,
            "device_id":"fixture-device", "runtime_instance_id":"fixture-runtime"
        }).to_string().into())).await.unwrap();
        let connected = socket.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(serde_json::from_str::<Value>(&connected).unwrap()["type"], "connected");
        let route = authority.shared.lock().unwrap().route.clone().unwrap();
        let credential = authority.open_route(&json!(SEALED_HANDLE)).ok().unwrap();
        Self { address, authority, owner, stop, socket, route, credential, _server: server }
    }

    fn headers(&self, length: usize, expect: bool) -> String {
        let continue_header = if expect { "Expect: 100-continue\r\n" } else { "" };
        format!(
            "POST {} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\n\
             Content-Type: application/json\r\nContent-Length: {length}\r\n\
             {continue_header}Connection: close\r\n\r\n",
            wire::DISPATCH, self.address, self.credential.as_str(),
        )
    }

    async fn expect_upload(&self, length: usize) -> tokio::io::BufReader<TcpStream> {
        use tokio::io::AsyncWriteExt;

        let mut stream = TcpStream::connect(self.address).await.unwrap();
        stream.write_all(self.headers(length, true).as_bytes()).await.unwrap();
        tokio::io::BufReader::new(stream)
    }

    fn dispatch_body(&self, id: &str, send_before_ms: Option<u64>) -> Vec<u8> {
        let frame = wire::Request::new(id.into(), Path::Identity, None).unwrap();
        serde_json::to_vec(&wire::Dispatch {
            caller: product(),
            endpoint: self.route.endpoint.clone(), connection_id: self.route.connection_id.clone(), frame, send_before_ms,
        }).unwrap()
    }

    fn identity_reply(&self, id: &str) -> String {
        // An allowed spelling different from a fresh serialization of the response.
        format!(" {}", json!({"type":"response", "id":id, "body":{
            "protocol_version":crate::device_contract::PROTOCOL_VERSION,
            "device_id":self.route.device_id, "runtime_instance_id":self.route.runtime_instance_id,
        }}))
    }


}

// @proves DE-05 DE-06
#[tokio::test]
async fn a_second_caller_crosses_nodes_but_cannot_borrow_the_registrants_context() {
    timeout(BUDGET, async {
        let mut fixture = RpcFixture::start().await;
        let forwarder = Broker::new(
            fixture.authority.clone(), "fixture-peer".into(),
            RpcOrigin::single_listener(fixture.address).unwrap(), fixture.stop.subscribe(),
        ).unwrap();
        let caller = ProductGeneration { id: "another-product".into(), auth_version: 2, key_version: 3 };
        fixture.authority.shared.lock().unwrap().extra_caller = Some(caller.clone());
        let endpoint = &fixture.route.endpoint;
        let forged = forwarder.call(&caller, endpoint, Path::Operation, Some(write_body("wrong-context")),
            None, None, None).await.err().unwrap();
        assert_eq!(forged, Failure::refused("PERMISSION_DENIED"));
        let mut body = write_body("right-context");
        let auth = &mut body["authorization"]["auth_context"];
        auth["product_id"] = json!(caller.id);
        auth["product_auth_version"] = json!("2");
        auth["product_key_version"] = json!("3");
        let (result, ()) = tokio::join!(
            forwarder.call(&caller, endpoint, Path::Operation, Some(body.clone()), None, None, None),
            async {
                let frame = next_request(&mut fixture.socket).await;
                assert_eq!(frame["body"], Value::Object(body));
                let reply = json!({"type":"response", "id":frame["id"], "error":{
                    "code":"RESULT_UNKNOWN", "detail":"fixture", "dispatch_stage":"sent", "result_certainty":"unknown"
                }});
                fixture.socket.send(Message::Text(reply.to_string().into())).await.unwrap();
            },
        );
        assert_eq!(result.err().unwrap().dispatch_stage, DispatchStage::Sent);
        fixture.stop.send_replace(true);
        fixture.owner.drain().await;
    }).await.expect("shared endpoint dispatch deadline");
}

// @proves DE-05 DE-06
#[tokio::test]
async fn local_and_forwarded_sends_can_receive_a_reply_after_the_send_cutoff() {
    timeout(BUDGET, async {
        let mut fixture = RpcFixture::start().await;
        let forwarder = Broker::new(
            fixture.authority.clone(),
            "fixture-peer".into(),
            RpcOrigin::single_listener(fixture.address).unwrap(),
            fixture.stop.subscribe(),
        ).unwrap();
        let product = product();
        let endpoint = &fixture.route.endpoint;
        let (identity, ()) = tokio::join!(
            forwarder.call(&product, endpoint, Path::Identity, None, None, None, None),
            async {
                let frame = next_request(&mut fixture.socket).await;
                assert_eq!(frame["path"], "/v1/device/identity");
                let reply = json!({"type":"response", "id":frame["id"], "body":{
                    "device_id":fixture.route.device_id, "runtime_instance_id":fixture.route.runtime_instance_id,
                    "protocol_version":crate::device_contract::PROTOCOL_VERSION,
                }});
                fixture.socket.send(Message::Text(reply.to_string().into())).await.unwrap();
            },
        );
        let identity = identity.unwrap();
        assert!(identity.owner_clock.is_some());

        for (caller, id) in [(&*fixture.owner, "local"), (&forwarder, "forwarded")] {
            let at = Instant::now() + Duration::from_secs(2);
            let (reply, ()) = tokio::join!(
                caller.call(&product, endpoint, Path::Operation, Some(write_body(id)),
                    Some(&identity.generation), Some(SendDeadline { at, owner_clock: identity.owner_clock.as_ref() }), None),
                async {
                    let frame = next_request(&mut fixture.socket).await;
                    assert_eq!(frame["body"], Value::Object(write_body(id)));
                    assert!(Instant::now() < at);
                    tokio::time::sleep_until(at + Duration::from_millis(50)).await;
                    let reply = json!({"type":"response", "id":frame["id"], "body":{
                        "device_id":fixture.route.device_id, "runtime_instance_id":fixture.route.runtime_instance_id,
                        "request_id":id, "operation":"file.write", "request_fingerprint":"a".repeat(64),
                        "state":"completed", "result_certainty":"known", "result":{"ok":true},
                    }});
                    fixture.socket.send(Message::Text(reply.to_string().into())).await.unwrap();
                },
            );
            assert_eq!(reply.unwrap().body["result_certainty"], "known", "{id}");
        }
        fixture.stop.send_replace(true);
        fixture.owner.drain().await;
    }).await.expect("loopback fixture deadline");
}

async fn next_request(socket: &mut WebSocketStream<TcpStream>) -> Value {
    loop {
        match socket.next().await.unwrap().unwrap() {
            Message::Text(text) => return serde_json::from_str(&text).unwrap(),
            Message::Ping(_) => socket.flush().await.unwrap(),
            _ => panic!("unexpected broker frame"),
        }
    }
}

async fn rpc_response(stream: &mut tokio::io::BufReader<TcpStream>) -> wire::Response {
    use tokio::io::AsyncReadExt;

    assert_eq!(http_status(stream).await, 200);
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).await.unwrap();
    wire::Response::decode(&bytes).unwrap()
}

async fn http_status(stream: &mut (impl tokio::io::AsyncBufRead + Unpin)) -> u16 {
    use tokio::io::AsyncBufReadExt;

    let mut line = String::new();
    stream.read_line(&mut line).await.unwrap();
    let status = line.split_ascii_whitespace().nth(1).unwrap().parse().unwrap();
    loop {
        line.clear();
        assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            return status;
        }
    }
}

// @scenario device-endpoint-dispatch-deadline@246e7e9b9b16a47a
#[tokio::test]
async fn websocket_transport_refusal_cannot_turn_a_dispatch_into_not_sent() {
    timeout(BUDGET, check_transport_refusal())
        .await
        .expect("loopback fixture deadline");
}

async fn check_transport_refusal() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let origin = RpcOrigin::single_listener(address).unwrap();
    let (stop, shutdown) = watch::channel(false);
    let owner_authority = FixtureAuthority::default();
    let forwarding_authority = FixtureAuthority {
        shared: owner_authority.shared.clone(),
        ..FixtureAuthority::default()
    };
    let owner = Broker::new(
        owner_authority.clone(),
        "fixture-owner".into(),
        origin.clone(),
        shutdown.clone(),
    )
    .unwrap();
    let forwarder = Broker::new(
        forwarding_authority,
        "fixture-peer".into(),
        origin,
        shutdown,
    )
    .unwrap();
    let rpc_count = Arc::new(AtomicUsize::new(0));
    let http = tokio::spawn(serve(listener, owner.clone(), rpc_count.clone()));

    let stream = TcpStream::connect(address).await.unwrap();
    let (mut socket, _) = client_async(format!("ws://{address}{}", wire::CONNECT), stream)
        .await
        .unwrap();
    socket
        .send(Message::Text(
            json!({"type":"hello", "token":TEST_TOKEN,
        "device_id":"fixture-device", "runtime_instance_id":"fixture-runtime"})
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let connected = socket.next().await.unwrap().unwrap().into_text().unwrap();
    let connected: Value = serde_json::from_str(&connected).unwrap();
    assert_eq!(connected["type"], "connected");
    let endpoint = connected["endpoint"].as_str().unwrap();
    let provider = tokio::spawn(async move {
        let mut requests = Vec::new();
        while let Some(message) = socket.next().await {
            match message.unwrap() {
                Message::Text(text) => {
                    let frame: Value = serde_json::from_str(&text).unwrap();
                    assert_eq!(frame["type"], "request");
                    let response = match frame["path"].as_str() {
                        Some("/v1/device/identity") => json!({
                            "type":"response", "id":frame["id"], "body":{
                                "protocol_version":crate::device_contract::PROTOCOL_VERSION,
                                "device_id":"fixture-device", "runtime_instance_id":"fixture-runtime"
                            }
                        }),
                        Some("/v1/device") => {
                            let id = frame["body"]["request_id"].as_str().unwrap();
                            assert_eq!(frame["body"], Value::Object(write_body(id)));
                            assert!(frame.get("send_before_ms").is_none());
                            requests.push(id.to_owned());
                            // A WS error without a protocol receipt cannot establish certainty.
                            json!({"type":"response", "id":frame["id"], "error":{
                                "code":"RESOURCE_EXHAUSTED", "detail":"fixture transport refusal",
                                "dispatch_stage":"not_sent", "result_certainty":"not_executed"
                            }})
                        }
                        _ => panic!("unexpected operation path"),
                    };
                    socket
                        .send(Message::Text(response.to_string().into()))
                        .await
                        .unwrap();
                }
                Message::Ping(_) => socket.flush().await.unwrap(),
                Message::Close(_) => break,
                _ => panic!("unexpected broker frame"),
            }
        }
        requests
    });

    let identity = forwarder.call(&product(), endpoint, Path::Identity, None, None, None, None)
        .await.unwrap();
    assert!(identity.owner_clock.is_some());
    let at = Instant::now() + Duration::from_secs(3);
    let without_clock = forwarder.call(
        &product(), endpoint, Path::Operation, Some(write_body("unproven-window")),
        Some(&identity.generation), Some(SendDeadline { at, owner_clock: None }), None,
    ).await.err().unwrap();
    assert_eq!(without_clock, clock::unverifiable());
    let forwarded = forwarder.call(
        &product(), endpoint, Path::Operation, Some(write_body("forwarded-refusal")),
        Some(&identity.generation), Some(SendDeadline { at, owner_clock: identity.owner_clock.as_ref() }), None,
    ).await.err().unwrap();
    let local = write_v11(&owner, endpoint, "local-refusal").await;
    let credential = owner_authority.open_route(&json!(SEALED_HANDLE)).ok().unwrap();
    let connection_id = identity.generation.connection_id.as_str();
    let dispatch_url = format!("http://{address}{}", wire::DISPATCH);
    let refusal = |request, send_before_ms| {
        expired_dispatch(&forwarder.rpc, &dispatch_url, &credential, endpoint, connection_id,
            request, send_before_ms)
    };
    refusal("expired-window", 0).await;

    // The first owner lookup succeeds. Hold the final send-boundary lookup
    // while the owner cutoff expires and the forwarding HTTP client stays alive.
    let (reached, checking) = oneshot::channel();
    let (_release_lookup, release) = oneshot::channel();
    *owner_authority.hold_lookup.lock().unwrap() = Some(LookupGate { skip: 1, reached, release });
    let connected_at = owner.peer(connection_id).unwrap().connected_at;
    let send_before_ms = clock::tick(connected_at, Instant::now()).unwrap() + 1_000;
    tokio::join!(refusal("queued-window", send_before_ms), async { checking.await.unwrap() });
    let after_expiry = write_v11(&owner, endpoint, "after-expiry").await;

    // The forwarder still sees a route. The owning broker denies dispatch
    // from its own current-route check before it can queue a socket write.
    owner_authority.hide_route.store(true, Ordering::Relaxed);
    let owner_refusal = write_v11(&forwarder, endpoint, "owner-refusal").await;

    stop.send_replace(true);
    owner.drain().await;
    let requests = provider.await.unwrap();
    http.abort();
    let _ = http.await;

    assert_eq!(rpc_count.load(Ordering::Relaxed), 5);
    assert_eq!(requests, ["forwarded-refusal", "local-refusal", "after-expiry"]);
    for outcome in [local, forwarded, after_expiry] {
        assert_eq!(outcome.code, "RESULT_UNKNOWN");
        assert_eq!(outcome.dispatch_stage, DispatchStage::Sent);
        assert_eq!(outcome.result_certainty, Certainty::Unknown);
    }
    assert_eq!(owner_refusal.code, "DEVICE_UNREACHABLE");
    assert_eq!(owner_refusal.dispatch_stage, DispatchStage::NotSent);
    assert_eq!(owner_refusal.result_certainty, Certainty::NotExecuted);
}

async fn expired_dispatch(
    client: &reqwest::Client,
    url: &str,
    credential: &str,
    endpoint: &str,
    connection_id: &str,
    id: &str,
    send_before_ms: u64,
) {
    let reply = client.post(url).bearer_auth(credential).json(&json!({
        "endpoint": endpoint,
        "connection_id": connection_id,
        "caller": product(),
        "send_before_ms": send_before_ms,
        "frame": {"type":"request", "id":id, "method":"POST",
            "path":"/v1/device", "body":write_body(id)}
    })).send().await.unwrap();
    assert_eq!(reply.status(), StatusCode::OK, "the owner must give a paired refusal");
    let reply = wire::Response::decode(&reply.bytes().await.unwrap()).unwrap();
    assert_eq!(reply.id, id);
    assert_eq!(reply.result().unwrap_err(), expired());
}

// @scenario device-endpoint-first-write@fd3c3cec592ae813
// The cutoff is the nearest timer: the heartbeat, write and staleness budgets all start later.
#[tokio::test(start_paused = true)]
async fn a_request_blocked_before_the_first_socket_byte_expires_unsent() {
    let (received, failure) = timeout(BUDGET, run_blocked_socket(FirstByteCase::Expires))
        .await
        .unwrap();
    assert_eq!(failure, expired());
    assert!(received.is_empty());
}

// @scenario device-endpoint-first-write@fd3c3cec592ae813
#[tokio::test]
async fn a_woken_first_write_requires_current_authorization_and_generation() {
    for case in [FirstByteCase::Revoked, FirstByteCase::Replaced] {
        let (received, failure) = timeout(BUDGET, run_blocked_socket(case)).await.unwrap();
        assert_eq!(failure, unavailable());
        assert!(received.is_empty());
    }
}

// @scenario device-endpoint-first-write@fd3c3cec592ae813
// The cutoff is the nearest timer: the heartbeat, write and staleness budgets all start later.
#[tokio::test(start_paused = true)]
async fn a_partial_frame_before_the_deadline_is_sent_and_unknown() {
    let (received, failure) = timeout(BUDGET, run_blocked_socket(FirstByteCase::Partial))
        .await
        .unwrap();
    assert_eq!(failure, Failure::unknown("RESULT_UNKNOWN"));
    assert_eq!(received, [0x81], "the transport accepted just the start of the text frame");
}

// @proves DE-05 DE-06 L-06 L-09
// @scenario lease-takeover@997c7f877f32769d
// @scenario device-endpoint-dispatch-deadline@246e7e9b9b16a47a
#[tokio::test]
async fn a_queued_frame_reverifies_run_authority_before_the_first_socket_byte() {
    for case in [GateCase::LostBeforeTheHead, GateCase::LostWhileTheFirstWriteWasBlocked] {
        let (received, failure) = timeout(BUDGET, run_gated_socket(case))
            .await
            .unwrap();
        assert_eq!(failure, Failure::refused("AUTHORIZATION_REVOKED"), "{case:?}");
        assert_eq!(failure.dispatch_stage, DispatchStage::NotSent, "{case:?}");
        assert_eq!(failure.result_certainty, Certainty::NotExecuted, "{case:?}");
        assert!(received.is_empty(), "a refused verdict must not write bytes: {case:?}");
    }
}

#[derive(Clone, Copy, Debug)]
enum GateCase {
    LostBeforeTheHead,
    LostWhileTheFirstWriteWasBlocked,
}

async fn run_gated_socket(case: GateCase) -> (Vec<u8>, Failure) {
    use tokio::io::{AsyncReadExt, duplex};

    let authority = FixtureAuthority::default();
    let origin = RpcOrigin::declared("http://127.0.0.1:1").unwrap();
    let (stop, mut shutdown) = watch::channel(false);
    let broker = Broker::new(authority.clone(), "socket-owner".into(), origin.clone(), shutdown.clone()).unwrap();
    let route = Route {
        endpoint: format!("dep_{}", "a".repeat(32)),
        connection_id: format!("dcn_{}", "b".repeat(32)),
        device_id: "fixture-device".into(),
        runtime_instance_id: "fixture-runtime".into(),
        owner_node_id: "socket-owner".into(),
        rpc_origin: origin,
        sealed_credential: Value::Null,
        product: Some(product()),
    };
    authority.shared.lock().unwrap().route = Some(route.clone());
    let allowed = Arc::new(AtomicUsize::new(1));
    let (writer, mut reader) = duplex(16 * 1024);
    let (attempted, attempt) = oneshot::channel();
    let gate = Arc::new(Mutex::new(OutputGate {
        attempted: Some(attempted),
        waker: None,
        open: matches!(case, GateCase::LostBeforeTheHead),
        first_byte: false,
        jump_after_continuation: false,
    }));
    let writer = BlockedOutput { writer, gate: gate.clone() };
    let mut socket = WebSocketStream::from_raw_socket(writer, Role::Server, Some(config(wire::FRAME_BYTES))).await;
    let (queue, inbox) = mpsc::unbounded_channel();
    let (control_sender, controls) = mpsc::unbounded_channel();
    let peer = Peer::fixture(&route.endpoint, route.product.clone(), queue, control_sender);
    let actor = tokio::spawn(async move {
        broker.active(&mut socket, &route, inbox, controls, &mut shutdown).await
    });
    let frame = wire::Request::new("gated-request".into(), Path::Operation, Some(write_body("gated"))).unwrap();
    let now = Instant::now();
    let deadlines = Deadlines::new(now + BUDGET, Some(now + Duration::from_secs(5)));
    let send_gate = {
        let allowed = Arc::clone(&allowed);
        move || -> anywhere_engine_core::PortFuture<'_, Result<(), Failure>> {
            let allowed = Arc::clone(&allowed);
            Box::pin(async move {
                if allowed.load(Ordering::Relaxed) == 0 {
                    Err(Failure::refused("AUTHORIZATION_REVOKED"))
                } else {
                    Ok(())
                }
            })
        }
    };
    if matches!(case, GateCase::LostBeforeTheHead) {
        allowed.store(0, Ordering::Relaxed);
    }
    let client = call(peer, product(), frame.lane(), frame.id.clone(), wire::encode(&frame).unwrap(), deadlines, frame.response_limit(), Some(&send_gate));
    let (outcome, ()) = tokio::join!(client, async {
        if matches!(case, GateCase::LostBeforeTheHead) {
            return;
        }
        attempt.await.unwrap();
        // The first write poll blocked after a passing verdict. The Run
        // credential is replaced while the frame still has zero bytes out.
        allowed.store(0, Ordering::Relaxed);
        let waker = {
            let mut gate = gate.lock().unwrap();
            gate.open = true;
            gate.waker.take().unwrap()
        };
        waker.wake();
    });
    stop.send_replace(true);
    actor.await.unwrap();
    let mut received = Vec::new();
    reader.read_to_end(&mut received).await.unwrap();
    (received, outcome.unwrap_err())
}

// @proves DE-05 DE-06
#[tokio::test(start_paused = true)]
async fn a_ready_partial_write_cannot_continue_past_the_dispatch_cutoff() {
    let (received, failure) = timeout(BUDGET, run_blocked_socket(FirstByteCase::CutoffDuringContinuation))
        .await
        .unwrap();
    assert_eq!(failure, Failure::unknown("RESULT_UNKNOWN"));
    assert_eq!(received.len(), 2, "no more bytes may be written after the cutoff");
    assert_eq!(received[0], 0x81, "the partial text frame is not followed by a close frame");
}

#[derive(Clone, Copy)]
enum FirstByteCase {
    Expires,
    Revoked,
    Replaced,
    Partial,
    CutoffDuringContinuation,
}

async fn run_blocked_socket(case: FirstByteCase) -> (Vec<u8>, Failure) {
    use tokio::io::{AsyncReadExt, duplex};

    let authority = FixtureAuthority::default();
    let origin = RpcOrigin::declared("http://127.0.0.1:1").unwrap();
    let (stop, mut shutdown) = watch::channel(false);
    let broker = Broker::new(authority.clone(), "socket-owner".into(), origin.clone(), shutdown.clone()).unwrap();
    let route = Route {
        endpoint: format!("dep_{}", "a".repeat(32)),
        connection_id: format!("dcn_{}", "b".repeat(32)),
        device_id: "fixture-device".into(),
        runtime_instance_id: "fixture-runtime".into(),
        owner_node_id: "socket-owner".into(),
        rpc_origin: origin,
        sealed_credential: Value::Null,
        product: Some(product()),
    };
    authority.shared.lock().unwrap().route = Some(route.clone());
    let (writer, mut reader) = duplex(16 * 1024);
    let (attempted, attempt) = oneshot::channel();
    let gate = Arc::new(Mutex::new(OutputGate {
        attempted: Some(attempted),
        waker: None,
        open: false,
        first_byte: matches!(case, FirstByteCase::Partial | FirstByteCase::CutoffDuringContinuation),
        jump_after_continuation: matches!(case, FirstByteCase::CutoffDuringContinuation),
    }));
    let writer = BlockedOutput { writer, gate: gate.clone() };
    let mut socket = WebSocketStream::from_raw_socket(writer, Role::Server, Some(config(wire::FRAME_BYTES))).await;
    let (queue, inbox) = mpsc::unbounded_channel();
    let (control_sender, controls) = mpsc::unbounded_channel();
    let peer = Peer::fixture(&route.endpoint, route.product.clone(), queue, control_sender);
    let actor = tokio::spawn(async move {
        broker.active(&mut socket, &route, inbox, controls, &mut shutdown).await
    });
    let frame = wire::Request::new("request-id".into(), Path::Operation, Some(write_body("blocked"))).unwrap();
    let budget = match case {
        FirstByteCase::Expires | FirstByteCase::Partial | FirstByteCase::CutoffDuringContinuation => {
            Duration::from_secs(1)
        }
        FirstByteCase::Revoked | FirstByteCase::Replaced => Duration::from_secs(5),
    };
    let now = Instant::now();
    let reply_budget = if matches!(case, FirstByteCase::CutoffDuringContinuation) {
        Duration::from_secs(8)
    } else {
        BUDGET
    };
    let deadlines = Deadlines::new(now + reply_budget, Some(now + budget));
    let client = call(peer, product(), frame.lane(), frame.id.clone(), wire::encode(&frame).unwrap(), deadlines, frame.response_limit(), None);
    let (outcome, ()) = tokio::join!(client, async {
        attempt.await.unwrap();
        match case {
            FirstByteCase::Expires | FirstByteCase::Partial | FirstByteCase::CutoffDuringContinuation => return,
            FirstByteCase::Revoked => authority.hide_route.store(true, Ordering::Relaxed),
            FirstByteCase::Replaced => {
                let mut state = authority.shared.lock().unwrap();
                state.route.as_mut().unwrap().connection_id = format!("dcn_{}", "c".repeat(32));
            }
        }
        let waker = {
            let mut gate = gate.lock().unwrap();
            gate.open = true;
            gate.waker.take().unwrap()
        };
        waker.wake();
    });
    stop.send_replace(true);
    actor.await.unwrap();
    let mut received = Vec::new();
    reader.read_to_end(&mut received).await.unwrap();
    (received, outcome.unwrap_err())
}

struct OutputGate {
    attempted: Option<oneshot::Sender<()>>,
    waker: Option<std::task::Waker>,
    open: bool,
    first_byte: bool,
    jump_after_continuation: bool,
}

struct BlockedOutput {
    writer: tokio::io::DuplexStream,
    gate: Arc<Mutex<OutputGate>>,
}

impl AsyncRead for BlockedOutput {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, data: &mut tokio::io::ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_read(cx, data)
    }
}

impl AsyncWrite for BlockedOutput {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        let (data, jump) = {
            let mut gate = self.gate.lock().unwrap();
            if std::mem::take(&mut gate.first_byte) {
                (&data[..data.len().min(1)], None)
            } else if std::mem::take(&mut gate.jump_after_continuation) {
                gate.open = true;
                (&data[..data.len().min(1)], gate.attempted.take())
            } else if gate.open {
                (data, None)
            } else {
                if let Some(attempted) = gate.attempted.take() {
                    let _ = attempted.send(());
                }
                gate.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
        };
        let result = Pin::new(&mut self.writer).poll_write(cx, data);
        if let Some(attempted) = jump {
            assert!(matches!(result, Poll::Ready(Ok(1))));
            // Time advances inside this ready write, before the next poll of the
            // outer deadline timer. The following byte must still be refused.
            let mut advance = std::pin::pin!(tokio::time::advance(Duration::from_secs(2)));
            let _ = advance.as_mut().poll(cx);
            assert!(attempted.send(()).is_ok());
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_shutdown(cx)
    }
}

fn write_body(request_id: &str) -> Map<String, Value> {
    json!({
        "protocol_version":crate::device_contract::PROTOCOL_VERSION, "device_id":"fixture-device", "runtime_instance_id":"fixture-runtime",
        "request_id":request_id, "operation":"file.write",
        "authorization":{"stage":"device_dispatch", "transport":"ws", "auth_context":{
            "kind":"direct_device", "authorization_context_id":"fixture-context", "product_id":"fixture-product",
            "product_auth_version":"1", "product_key_version":"1"
        }, "device_auth":{"scheme":"bearer", "credential":"fixture-device-credential"}},
        "params":{"root":"/fixture", "path":"file.txt", "data_b64":"Zml4dHVyZQ=="},
        "admission_clock_id":"fixture-clock", "admission_sample_id":"fixture-sample",
        "admission_deadline_at":"2030-01-01T00:00:30Z"
    }).as_object().unwrap().clone()
}

async fn write_v11(broker: &Broker<FixtureAuthority>, endpoint: &str, request_id: &str) -> Failure {
    broker
        .call(&product(), endpoint, Path::Operation, Some(write_body(request_id)), None, None, None)
        .await
        .err()
        .expect("fixture must return a transport failure")
}

async fn serve(
    listener: TcpListener,
    broker: Arc<Broker<FixtureAuthority>>,
    rpc_count: Arc<AtomicUsize>,
) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            result = connections.join_next(), if !connections.is_empty() => { result.unwrap().unwrap(); }
            incoming = listener.accept() => {
                let (stream, _) = incoming.unwrap();
                let broker = broker.clone();
                let rpc_count = rpc_count.clone();
                connections.spawn(async move {
                    let service = service_fn(move |request: Request<Incoming>| {
                        let broker = broker.clone();
                        let rpc_count = rpc_count.clone();
                        async move {
                            let reply = match request.uri().path() {
                                wire::CONNECT => broker.connect(request),
                                wire::DISPATCH => {
                                    rpc_count.fetch_add(1, Ordering::Relaxed);
                                    broker.dispatch(request).await
                                }
                                _ => panic!("unexpected fixture HTTP route"),
                            };
                            Ok::<_, Infallible>(reply)
                        }
                    });
                    let _ = http1::Builder::new().writev(true).serve_connection(TokioIo::new(stream), service).with_upgrades().await;
                });
            }
        }
    }
}

// ---------------------------------------------------------------------------
// DV-32 / EW-04: control admission is independent of work.
// ---------------------------------------------------------------------------

fn yield_body(original: &str) -> Map<String, Value> {
    json!({
        "protocol_version":crate::device_contract::PROTOCOL_VERSION, "device_id":"fixture-device", "runtime_instance_id":"fixture-runtime",
        "request_id":format!("yield-{original}"), "operation":"exec.yield",
        "authorization":{"stage":"device_dispatch", "transport":"ws", "auth_context":{
            "kind":"direct_device", "authorization_context_id":"fixture-context",
            "product_id":"fixture-product", "product_auth_version":"1", "product_key_version":"1"
        }, "device_auth":{"scheme":"bearer", "credential":"fixture-device-credential"}},
        "params":{"original_request_id":original, "request_fingerprint":"a".repeat(64), "yield_grace_ms":5000},
        "admission_clock_id":"fixture-clock", "admission_sample_id":"fixture-sample",
        "admission_deadline_at":"2030-01-01T00:00:30Z"
    }).as_object().unwrap().clone()
}

// @proves DE-05 DE-06 DV-32
#[tokio::test]
async fn forwarded_control_requires_a_paired_receipt_to_establish_certainty() {
    timeout(BUDGET, async {
        let mut fixture = RpcFixture::start().await;
        let forwarder = Broker::new(
            fixture.authority.clone(),
            "fixture-peer".into(),
            RpcOrigin::single_listener(fixture.address).unwrap(),
            fixture.stop.subscribe(),
        ).unwrap();
        let product = product();
        let endpoint = &fixture.route.endpoint;
        let request = forwarder.call(&product, endpoint, Path::Operation,
            Some(yield_body("lost")), None, None, None);
        let (lost, ()) = tokio::join!(request, async {
            let frame = next_request(&mut fixture.socket).await;
            assert_eq!(frame["body"]["request_id"], "yield-lost");
            fixture.socket.close(None).await.unwrap();
        });
        assert_eq!(lost.err().unwrap(), Failure::unknown("RESULT_UNKNOWN"));
        fixture.owner.rpc_activity.wait().await;
        fixture.stop.send_replace(true);
        fixture.owner.drain().await;
    }).await.expect("loopback fixture deadline");
}

// @proves DV-32 EW-04
// The frame's producer declares the lane; no later hop re-derives it.
#[test]
fn only_exec_yield_declares_the_control_lane() {
    let control =
        wire::Request::new("y".into(), Path::Operation, Some(yield_body("exec-1"))).unwrap();
    assert!(control.lane() == wire::Lane::Control);
    let work =
        wire::Request::new("w".into(), Path::Operation, Some(write_body("exec-1"))).unwrap();
    assert!(work.lane() == wire::Lane::Work);
    let identity = wire::Request::new("i".into(), Path::Identity, None).unwrap();
    assert!(identity.lane() == wire::Lane::Work);
}

// @proves DV-32 EW-04
#[tokio::test]
async fn work_and_control_queue_without_waiting_for_other_receipts() {
    let (queue, mut work) = mpsc::unbounded_channel();
    let (control, mut controls) = mpsc::unbounded_channel();
    let peer = Peer::fixture("endpoint", Some(product()), queue, control);
    let deadline = Instant::now() + BUDGET;
    let mut waiting = tokio::task::JoinSet::new();
    for index in 0..70 {
        let id = format!("work-{index}");
        waiting.spawn(call(peer.clone(), product(), wire::Lane::Work, id, "{}".into(),
            Deadlines::new(deadline, None), wire::FRAME_BYTES, None));
    }
    waiting.spawn(call(peer, product(), wire::Lane::Control, "yield".into(), "{}".into(),
        Deadlines::new(deadline, None), wire::FRAME_BYTES, None));
    timeout(BUDGET, async {
        let mut pending = Vec::new();
        for _ in 0..70 {
            pending.push(work.recv().await.unwrap());
        }
        pending.push(controls.recv().await.unwrap());
        for command in pending.into_iter().rev() {
            command.pending.refuse(unavailable());
        }
        while let Some(result) = waiting.join_next().await {
            assert_eq!(result.unwrap().unwrap_err(), unavailable());
        }
    }).await.unwrap();
}
