//! The remote binding's inbox control lane on top of `prepare_exec` /
//! `execute_prepared`: while a long execution outlives its admission sample,
//! `exec_yield` brings its own freshly verified clock and still names the
//! original exec by its exact DV-29 digest.
//!
//! The Device is a synthetic in-process `ReverseDeviceClient` (the same entry
//! point the broker uses), so no socket, contract build or Node runtime is
//! involved. Coordination is fenced by events, never by a fixed sleep: the
//! fixture stops the exec at its send head and holds it there until the control
//! lane has settled. The bind clock is expired through the test-only
//! `Clock::expire_for_test`, so "the exec was sent, then its clock expired" is a
//! deterministic step rather than a measurement of elapsed wall time.

use std::{
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};

use anywhere_engine_core::PortFuture;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;
use zeroize::Zeroizing;

use super::super::{DevicePrincipal, config::WsConfig, reverse::ReverseDeviceClient};
use super::{Connected, DeviceError, HttpClient, Scope, fingerprint};
use crate::device_endpoint::{
    self as endpoint, DispatchStage, Failure, Generation, ProductGeneration, Reply, SendDeadline,
};

const DEVICE: &str = "fixture-yield-device";
const RUNTIME: &str = "fixture-yield-runtime";
const ROOT: &str = "/fixture-data";
const ENDPOINT: &str = "fixture-yield-endpoint";
const TOKEN: &str = "fixture-only-bearer";
const EXEC_ID: &str = "exec-long";
/// The exec's observation key. It is part of the DV-29 digest, so a control
/// that quoted a pre-mutation copy would name a different execution.
const OBSERVATION: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const SENT_AT: &str = "2030-01-01T00:00:00.000Z";
const SAMPLE_EXPIRY: &str = "2030-01-01T00:05:30.000Z";

fn contract_digest() -> Value {
    let manifest: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../device-protocol/contracts/manifest.json"
    )))
    .expect("the embedded Device contract parses");
    manifest["contract_digest"].clone()
}

/// One verified admission sample. `probe` is the request id of the frame that
/// asked for it; the fixture names each sample after its own sequence number so
/// a refresh is visibly a different sample.
fn sample_json(probe: &str, clock_id: &str, sample_id: &str) -> Value {
    json!({
        "domain": "device_runtime_monotonic",
        "clock_id": clock_id,
        "sample_id": sample_id,
        "runtime_instance_id": RUNTIME,
        "probe_request_id": probe,
        "device_sent_at": SENT_AT,
        "sample_expires_at": SAMPLE_EXPIRY,
        "precision_ms": 1,
        "max_rate_error_ppm": 1000,
        "default_admission_horizon_ms": 30000,
        "max_admission_horizon_ms": 300000,
    })
}

fn exec_params() -> Value {
    json!({
        "root": ROOT,
        "cwd": ROOT,
        "command": "sleep 30",
        "timeout_ms": 30_000,
        "max_output_bytes": 1_048_576,
        "background_on_budget": true,
        "policy": {"apply_sandbox": false, "outside_sandbox": false},
        "output_observation_key": OBSERVATION,
    })
}

fn operations(frames: &[Value]) -> Vec<String> {
    frames
        .iter()
        .map(|frame| {
            frame["operation"]
                .as_str()
                .expect("a recorded frame has an operation")
                .to_owned()
        })
        .collect()
}

/// A synthetic Device: an identity, per-call capabilities samples, an exec that
/// can be held open at its send head, and the control lane.
struct Fixture {
    exec_reached: mpsc::Sender<()>,
    release: Arc<Mutex<Option<mpsc::Receiver<()>>>>,
    hold_exec: bool,
    samples: Mutex<u32>,
    frames: Mutex<Vec<Value>>,
}

impl Fixture {
    fn new(
        exec_reached: mpsc::Sender<()>,
        release: Arc<Mutex<Option<mpsc::Receiver<()>>>>,
        hold_exec: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            exec_reached,
            release,
            hold_exec,
            samples: Mutex::default(),
            frames: Mutex::default(),
        })
    }

    fn identity(&self) -> Value {
        json!({
            "protocol_version": 11,
            "device_id": DEVICE,
            "runtime_instance_id": RUNTIME,
            "contract_digest": contract_digest(),
        })
    }

    fn capabilities(&self, probe: &str) -> Value {
        let index = {
            let mut samples = self.samples.lock().unwrap();
            *samples += 1;
            *samples
        };
        let clock = sample_json(probe, &format!("clock-{index}"), &format!("sample-{index}"));
        let mut facts = self.identity();
        facts.as_object_mut().unwrap().extend(
            json!({
                "os": "posix",
                "directories": {},
                "directory_status": {
                    "home":"missing", "tmp":"missing", "desktop":"missing", "downloads":"missing",
                    "documents":"missing", "pictures":"missing", "music":"missing", "movies":"missing",
                },
                "scan_no_follow_symlinks": true,
                "request_dedupe": false,
                "admission_clock": clock,
            })
            .as_object()
            .unwrap()
            .clone(),
        );
        facts
    }

    /// The receipt for one authenticated frame. The fingerprint is the digest
    /// of the frame as received, so the client's own DV-29 check runs for real.
    fn response(&self, wire: &Value) -> Value {
        let operation = wire["operation"].as_str().unwrap();
        let mut reply = json!({
            "device_id": DEVICE,
            "runtime_instance_id": RUNTIME,
            "request_id": wire["request_id"],
            "operation": operation,
            "request_fingerprint": fingerprint(wire).expect("a recorded frame has a digest"),
            "state": "completed",
            "result_certainty": "known",
        });
        reply["result"] = match operation {
            "capabilities" => self.capabilities(wire["request_id"].as_str().unwrap()),
            "exec" => json!({"status": "completed", "exit_code": 0}),
            "exec.yield" => json!({
                "original_request_id": wire["params"]["original_request_id"],
                "requested_reason": "inbox",
                "status": "yield_requested",
            }),
            other => panic!("unexpected fixture operation {other}"),
        };
        reply
    }
}

impl ReverseDeviceClient for Fixture {
    fn call<'a>(
        &'a self,
        product: &'a ProductGeneration,
        endpoint_id: &'a str,
        path: endpoint::Path,
        body: Option<Map<String, Value>>,
        pinned: Option<&'a Generation>,
        _deadline: Option<SendDeadline<'a>>,
        gate: Option<endpoint::SendGate<'a>>,
    ) -> PortFuture<'a, Result<Reply, Failure>> {
        Box::pin(async move {
            let generation = Generation {
                connection_id: "fixture-connection".into(),
                runtime_instance_id: RUNTIME.into(),
            };
            assert_eq!(
                (
                    product.id.as_str(),
                    product.auth_version,
                    product.key_version
                ),
                ("fixture-product", 7, 3)
            );
            assert_eq!(endpoint_id, ENDPOINT);
            let body = match path {
                endpoint::Path::Identity => {
                    assert!(body.is_none() && pinned.is_none());
                    return Ok(Reply {
                        body: self.identity().as_object().unwrap().clone(),
                        generation: generation.clone(),
                        owner_clock: None,
                    });
                }
                endpoint::Path::Operation => {
                    assert_eq!(pinned, Some(&generation));
                    body.unwrap()
                }
                _ => panic!("unexpected reverse Device path"),
            };
            // The transport re-verifies the caller's authority at the send head,
            // before the frame's first byte. A refusal therefore records
            // nothing: the Device never saw this request.
            if let Some(gate) = gate {
                gate().await?;
            }
            let wire = Value::Object(body);
            // The frame is on the wire from here on: record it at the send head,
            // before any hold, so the recorded order is the dispatch order.
            self.frames.lock().unwrap().push(wire.clone());
            if wire["operation"].as_str() == Some("exec") {
                let _ = self.exec_reached.send(()).await;
                if self.hold_exec {
                    // The execution stays open until the control lane settled.
                    let release = self.release.lock().unwrap().take();
                    if let Some(mut release) = release {
                        let _ = release.recv().await;
                    }
                }
            }
            Ok(Reply {
                body: self.response(&wire).as_object().unwrap().clone(),
                generation,
                owner_clock: None,
            })
        })
    }
}

fn fixture_principal() -> DevicePrincipal {
    DevicePrincipal {
        product_id: "fixture-product".into(),
        product_auth_version: 7,
        product_key_version: 3,
    }
}

async fn connect(fixture: Arc<Fixture>, scope: &Scope<'_>) -> Connected {
    let client = HttpClient::new().expect("a client for the reverse fixture");
    let config = WsConfig {
        id: "fixture".into(),
        root: ROOT.into(),
        endpoint: ENDPOINT.into(),
        token: Value::Null,
        device_id: Some(DEVICE.into()),
    };
    client
        .connect_reverse(fixture, &config, scope, "probe-bind", None, || {
            Some(Zeroizing::new(TOKEN.to_owned()))
        })
        .await
        .unwrap_or_else(|error| panic!("reverse fixture binding failed: {}", error.reason))
}

fn fixture_scope(principal: &DevicePrincipal) -> Scope<'_> {
    Scope {
        principal,
        session_id: "fixture-session",
        agent_id: "fixture-agent",
    }
}

#[tokio::test]
async fn direct_read_refuses_in_authority_deadline_clock_order_without_sending() {
    let (reached, _) = mpsc::channel(1);
    let fixture = Fixture::new(reached, Arc::default(), false);
    let principal = fixture_principal();
    let scope = fixture_scope(&principal);
    let mut device = connect(fixture, &scope).await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    device.wire = super::Wire::Http {
        endpoint: super::Url::parse(&format!("http://{}/v1/device", listener.local_addr().unwrap())).unwrap(),
        client: super::client(None).unwrap(),
        authorization: super::HeaderValue::from_static("Bearer fixture"),
    };
    device.clock.expire_for_test();
    let now = tokio::time::Instant::now();
    for (allowed, deadline, expected) in [
        (false, now, "AUTHORIZATION_REVOKED"),
        (true, now, "REQUEST_EXPIRED"),
        (true, now + Duration::from_secs(10), "ADMISSION_TIME_UNCERTAIN"),
    ] {
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let reply = device.read_direct(&scope, "read", "/fixture/file", json!({"offset":0,"length":1}),
            deadline, || {
                calls.fetch_add(1, Ordering::Relaxed);
                std::future::ready(allowed)
            }).await;
        assert_eq!(reply.err(), Some(DeviceError::before_send(expected)));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }
    assert_eq!(listener.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
}

/// The control lane of a long execution: the exec was admitted with the bind
/// clock and reached its send head; that clock has since left its horizon, so
/// `exec_yield` refreshes capabilities and dispatches the control with the
/// *new* sample -- while the exec it names keeps the digest it was prepared
/// and sent with, observation key and all three bind clocks included.
#[tokio::test]
async fn a_control_carries_the_refreshed_clock_and_the_exact_original_exec_digest() {
    let (exec_reached_tx, mut exec_reached) = mpsc::channel(1);
    let (released_tx, released_rx) = mpsc::channel(1);
    let release = Arc::new(Mutex::new(Some(released_rx)));
    let fixture = Fixture::new(exec_reached_tx, release, true);
    let principal = fixture_principal();
    let scope = fixture_scope(&principal);
    let device = connect(fixture.clone(), &scope).await;
    assert!(device.clock.admissible(), "a fresh bind is admissible");

    let (body, target) = device
        .prepare_exec(&scope, EXEC_ID, exec_params())
        .expect("a well-formed exec request");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let authorize = || std::future::ready(Ok::<(), DeviceError>(()));

    // Drive the exec to its send head and stop it there: the frame is on the
    // wire (its digest is fixed) while the execution is still open.
    let mut execution =
        Box::pin(device.execute_prepared(&scope, body, &target, deadline, authorize));
    tokio::select! {
        _ = execution.as_mut() => panic!("the held exec cannot finish before its release"),
        reached = exec_reached.recv() => reached.expect("the exec reaches its send head"),
    }
    assert!(
        target.at_send_head.load(Ordering::Acquire),
        "the exec frame was sent before the clock expired"
    );

    // The long execution now outlives its admission sample: the state a real
    // 30 s exec reaches on its own, moved to deterministically.
    device.clock.expire_for_test();
    assert!(
        !device.clock.admissible(),
        "the bind clock has left its horizon"
    );

    // The control is dispatched under its own refreshed sample.
    let controlled = device.exec_yield(&scope, &target, authorize).await;

    // Let the held execution finish and collect its receipt.
    let _ = released_tx.send(()).await;
    let executed = execution.as_mut().await;

    assert_eq!(
        executed.expect("the exec receipt arrives")["status"],
        "completed"
    );
    assert_eq!(
        controlled.expect("the control receipt arrives")["status"],
        "yield_requested"
    );

    let frames = fixture.frames.lock().unwrap().clone();
    assert_eq!(
        operations(&frames),
        ["capabilities", "exec", "capabilities", "exec.yield"],
        "one bind, the exec, one refresh, the control"
    );
    let exec_frame = &frames[1];
    let control_frame = &frames[3];

    // What went on the wire is exactly what prepare_exec committed to.
    assert_eq!(exec_frame["request_id"], EXEC_ID);
    assert_eq!(
        fingerprint(exec_frame).as_deref(),
        Some(target.fingerprint.as_str()),
        "the prepared digest is the digest of the frame that was sent"
    );
    assert_eq!(exec_frame["params"]["output_observation_key"], OBSERVATION);
    assert_eq!(exec_frame["admission_clock_id"], "clock-1");
    assert_eq!(exec_frame["admission_sample_id"], "sample-1");

    // The control names the original exec by that exact digest, and only by it.
    assert_eq!(control_frame["params"]["original_request_id"], EXEC_ID);
    assert_eq!(
        control_frame["params"]["request_fingerprint"].as_str(),
        Some(target.fingerprint.as_str())
    );
    assert_eq!(
        control_frame["params"]["yield_grace_ms"].as_u64(),
        Some(5000),
        "the control asks for the ordinary inbox grace"
    );
    assert_eq!(
        control_frame["params"].as_object().unwrap().len(),
        3,
        "the control references the exec; it never re-sends its params"
    );

    // Its own send window carries the freshly verified sample, not the expired one.
    assert_eq!(control_frame["admission_clock_id"], "clock-2");
    assert_eq!(control_frame["admission_sample_id"], "sample-2");
    assert_ne!(
        control_frame["admission_clock_id"],
        exec_frame["admission_clock_id"]
    );

    // And the quoted digest really is the DV-29 projection of the exec frame:
    // the observation key and all three admission clocks take part in it.
    let base = target.fingerprint.clone();
    let mut mutated = exec_frame.clone();
    mutated["params"]["output_observation_key"] = json!("f".repeat(64));
    assert_ne!(fingerprint(&mutated), Some(base.clone()));
    for key in [
        "admission_clock_id",
        "admission_sample_id",
        "admission_deadline_at",
    ] {
        let mut mutated = exec_frame.clone();
        mutated[key] = json!("other");
        assert_ne!(
            fingerprint(&mutated),
            Some(base.clone()),
            "{key} is part of the exec identity a yield relies on"
        );
    }
}

/// A control whose authorization fails at its own send head writes nothing.
/// The exec already reached the send head, so the refusal comes from the
/// authority callback itself and not from the `REQUEST_CONFLICT` guard.
#[tokio::test]
async fn a_control_refused_before_its_first_byte_is_never_sent() {
    let (exec_reached_tx, _exec_reached) = mpsc::channel(1);
    let (_released_tx, released_rx) = mpsc::channel(1);
    let fixture = Fixture::new(
        exec_reached_tx,
        Arc::new(Mutex::new(Some(released_rx))),
        false,
    );
    let principal = fixture_principal();
    let scope = fixture_scope(&principal);
    let device = connect(fixture.clone(), &scope).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let authorize = || std::future::ready(Ok::<(), DeviceError>(()));

    // The exec is dispatched and completes; its target stays marked as sent.
    let (body, target) = device
        .prepare_exec(&scope, EXEC_ID, exec_params())
        .expect("a well-formed exec request");
    device
        .execute_prepared(&scope, body, &target, deadline, authorize)
        .await
        .expect("the exec receipt arrives");
    assert!(target.at_send_head.load(Ordering::Acquire));

    // A target whose exec never reached the send head is refused by the guard,
    // not by the authority -- the distinction the assertion below depends on.
    let (_, unsent) = device
        .prepare_exec(&scope, "exec-never", exec_params())
        .expect("a well-formed exec request");
    let conflict = device
        .exec_yield(&scope, &unsent, authorize)
        .await
        .unwrap_err();
    assert_eq!(conflict.code, "REQUEST_CONFLICT");
    assert_eq!(conflict.dispatch_stage, DispatchStage::NotSent);

    // The authority now refuses at the control's send head.
    let gate =
        || async { Err::<(), DeviceError>(DeviceError::before_send("AUTHORIZATION_REVOKED")) };

    let refused = device.exec_yield(&scope, &target, gate).await.unwrap_err();
    assert_eq!(refused.code, "AUTHORIZATION_REVOKED");
    assert_eq!(refused.dispatch_stage, DispatchStage::NotSent);
    assert!(!refused.receipt_verified);
    assert!(!refused.uncertain(), "a refused control executed nothing");

    // Nothing reached the Device's control lane: the bind capabilities and the
    // exec, and no `exec.yield` frame at all.
    let frames = fixture.frames.lock().unwrap().clone();
    assert_eq!(operations(&frames), ["capabilities", "exec"]);
}
