//! A chunked-append copy over a remote binding outlives the admission window
//! of the clock sample its binding was opened with (DV-36, DV-31). Every
//! chunk is an independent device request under a recently verified sample,
//! so once the binding's own sample has left its horizon the engine obtains a
//! fresh one from the same verified Device and the copy goes on to `commit`;
//! no chunk is refused for the age of its clock.
//!
//! The Device is a synthetic in-process `ReverseDeviceClient` (the same entry
//! point the broker uses), so no socket, contract build or Node runtime is
//! involved. Coordination is fenced by events, never by a fixed sleep: the
//! fixture holds the copy after a chosen append until the test has expired the
//! bind clock through the test-only `Clock::expire_for_test`, so "the copy ran
//! past its admission window" is a deterministic step rather than a
//! measurement of elapsed wall time.
//!
//! @scenario copy-file-transfer-bounds@7d9f8cacebefedaa
//! @proves DV-36 DV-31 EX-04

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use anywhere_engine_core::{PortFuture, ToolCall, ToolMessage, ToolStatus, Value as Arg};
use anywhere_engine_runtime::execution::ToolCompletion;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, oneshot};
use zeroize::Zeroizing;

use super::super::{
    DevicePrincipal,
    config::WsConfig,
    copy::{CopyClock, CopyEnd, CopyIds, COPY_CHUNK_BYTES, copy_between},
    reverse::ReverseDeviceClient,
};
use super::{Connected, TransferClock, fingerprint};
use crate::device_endpoint::{
    self as endpoint, Failure, Generation, ProductGeneration, Reply, SendDeadline,
};

const DEVICE: &str = "fixture-copy-clock-device";
const RUNTIME: &str = "fixture-copy-clock-runtime";
const ROOT: &str = "/fixture-data";
const ENDPOINT: &str = "fixture-copy-clock-endpoint";
const TOKEN: &str = "fixture-only-bearer";
const SOURCE: &str = "/fixture-data/source.bin";
const TARGET: &str = "/fixture-data/target.bin";
const MODIFIED: &str = "2030-01-01T00:00:00.000Z";
const SENT_AT: &str = "2030-01-01T00:00:00.000Z";
const SAMPLE_EXPIRY: &str = "2030-01-01T00:05:30.000Z";
const APPEND_ID: &str = "fixture-append-01";
const BUDGET: Duration = Duration::from_secs(30);
const CHUNKS: usize = 3;

/// A body of `CHUNKS` whole chunks with no run of equal bytes, so a misplaced
/// chunk cannot pass unnoticed.
fn body() -> Vec<u8> {
    (0..CHUNKS * COPY_CHUNK_BYTES as usize)
        .map(|index| (index % 251) as u8)
        .collect()
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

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

/// A synthetic Device: an identity, per-call capabilities samples, and a
/// faithful little chunked-append target. After the `hold_after`th append has
/// been served it stops serving until the test says the bind clock has
/// expired, so the next request leaves under an aged clock.
struct Fixture {
    source: Vec<u8>,
    target: Mutex<Vec<u8>>,
    staging: Mutex<Option<Vec<u8>>>,
    samples: Mutex<u32>,
    frames: Mutex<Vec<Value>>,
    /// The number of served appends after which the fixture holds.
    hold_after: usize,
    held: mpsc::Sender<()>,
    resume: Mutex<Option<oneshot::Receiver<()>>>,
    aborts: std::sync::atomic::AtomicUsize,
    /// When set, every capabilities reply but the first names another runtime
    /// instance: the Device at the far end is no longer the one that was
    /// verified (DV-26).
    another_runtime_on_refresh: std::sync::atomic::AtomicBool,
    /// When set, the Device's own clock runs ahead of the engine's estimate:
    /// an append that still carries the bind sample is refused as expired from
    /// the `refuse_from`th append on, the way a real Device refuses a request
    /// that reached it just past the sample's deadline.
    refuse_bind_sample_from: std::sync::atomic::AtomicUsize,
}

impl Fixture {
    fn new(source: Vec<u8>, hold_after: usize) -> (Arc<Self>, mpsc::Receiver<()>, oneshot::Sender<()>) {
        let (held, held_rx) = mpsc::channel(1);
        let (resume_tx, resume_rx) = oneshot::channel();
        (
            Arc::new(Self {
                source,
                target: Mutex::new(Vec::new()),
                staging: Mutex::new(None),
                samples: Mutex::new(0),
                frames: Mutex::new(Vec::new()),
                hold_after,
                held,
                resume: Mutex::new(Some(resume_rx)),
                aborts: std::sync::atomic::AtomicUsize::new(0),
                another_runtime_on_refresh: std::sync::atomic::AtomicBool::new(false),
                refuse_bind_sample_from: std::sync::atomic::AtomicUsize::new(usize::MAX),
            }),
            held_rx,
            resume_tx,
        )
    }

    fn identity(&self) -> Value {
        json!({
            "protocol_version": crate::device_contract::PROTOCOL_VERSION,
            "device_id": DEVICE,
            "runtime_instance_id": RUNTIME,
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
        if index > 1
            && self
                .another_runtime_on_refresh
                .load(std::sync::atomic::Ordering::Acquire)
        {
            facts["runtime_instance_id"] = json!("another-runtime-instance");
        }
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
                "file_append": true,
                "admission_clock": clock,
            })
            .as_object()
            .unwrap()
            .clone(),
        );
        facts
    }

    fn stat(&self, path: &str) -> Value {
        let size = if path == SOURCE {
            self.source.len()
        } else {
            self.target.lock().unwrap().len()
        };
        json!({
            "exists": true, "resolved_path": path, "type": "file",
            "size": size, "modified_at": MODIFIED,
        })
    }

    /// Answer one `file.*` operation faithfully: `begin` opens a private
    /// temporary buffer, `append` extends it, `commit` checks the whole and
    /// renames it onto the target, `abort` discards it.
    async fn answer(&self, wire: &Value) -> Value {
        let operation = wire["operation"].as_str().unwrap();
        let params = &wire["params"];
        match operation {
            "capabilities" => self.capabilities(wire["request_id"].as_str().unwrap()),
            "file.stat" => {
                assert_eq!(params["root"], ROOT, "every file primitive is bound to the data root");
                self.stat(params["path"].as_str().unwrap())
            }
            "file.read" => {
                assert_eq!(params["root"], ROOT, "every file primitive is bound to the data root");
                let path = params["path"].as_str().unwrap();
                let offset = params["offset"].as_u64().unwrap();
                let length = params["length"].as_u64().unwrap();
                let source = if path == SOURCE {
                    &self.source
                } else {
                    // The target's previous content (TL-16), an empty creation.
                    return json!({
                        "delivery": "inline", "size": 0, "byte_length": 0,
                        "offset": 0, "next_offset": 0, "eof": true, "data_b64": "",
                    });
                };
                let body = &source[offset as usize..(offset + length).min(source.len() as u64) as usize];
                json!({
                    "delivery": "inline", "size": source.len(), "byte_length": body.len(),
                    "offset": offset, "next_offset": offset + body.len() as u64,
                    "eof": offset + body.len() as u64 >= source.len() as u64,
                    "data_b64": STANDARD.encode(body),
                })
            }
            "file.write" => {
                assert_eq!(params["root"], ROOT, "every file primitive is bound to the data root");
                assert_eq!(params["path"], TARGET);
                match params["mode"].as_str().unwrap() {
                    "begin" => {
                        let mut staging = self.staging.lock().unwrap();
                        assert!(staging.is_none(), "one append at a time in this fixture");
                        *staging = Some(Vec::new());
                        json!({"append_id": APPEND_ID})
                    }
                    "append" => {
                        assert_eq!(params["append_id"], APPEND_ID);
                        let bytes = STANDARD.decode(params["data_b64"].as_str().unwrap()).unwrap();
                        let mut staging = self.staging.lock().unwrap();
                        let held = staging.as_mut().expect("append without begin");
                        // The Device's clock, not the engine's, decides whether
                        // a sample has expired. One that the engine still
                        // counts as admissible may already be past its
                        // deadline here.
                        let refused_from = self
                            .refuse_bind_sample_from
                            .load(std::sync::atomic::Ordering::Acquire);
                        if wire["admission_sample_id"] == "sample-1"
                            && (held.len() as u64 / COPY_CHUNK_BYTES) as usize + 1 >= refused_from
                        {
                            return json!({
                                "__refused": "REQUEST_EXPIRED",
                            });
                        }
                        held.extend_from_slice(&bytes);
                        json!({"append_id": APPEND_ID, "size": held.len()})
                    }
                    "commit" => {
                        assert_eq!(params["append_id"], APPEND_ID);
                        let staging = self.staging.lock().unwrap().clone().expect("commit without begin");
                        assert_eq!(staging.len() as u64, params["size"].as_u64().unwrap());
                        assert_eq!(digest(&staging), params["content_hash"].as_str().unwrap());
                        *self.target.lock().unwrap() = staging.clone();
                        *self.staging.lock().unwrap() = None;
                        json!({
                            "ok": true, "size": staging.len(),
                            "content_hash": digest(&staging), "modified_at": MODIFIED,
                        })
                    }
                    "abort" => {
                        assert_eq!(params["append_id"], APPEND_ID);
                        self.aborts.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        *self.staging.lock().unwrap() = None;
                        json!({"aborted": true})
                    }
                    other => panic!("unexpected file.write mode {other}"),
                }
            }
            other => panic!("unexpected fixture operation {other}"),
        }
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
                (product.id.as_str(), product.auth_version, product.key_version),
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
            if let Some(gate) = gate {
                gate().await?;
            }
            let wire = Value::Object(body);
            // The frame is on the wire from here on: record it at the send
            // head, together with the sample it was admitted under.
            self.frames.lock().unwrap().push(wire.clone());
            let result = self.answer(&wire).await;
            // A scripted refusal is answered the way a faithful Device answers
            // one: the request was rejected before anything was executed.
            if result.get("__refused").is_some() {
                let code = result["__refused"].as_str().unwrap();
                let mut reply = json!({
                    "device_id": DEVICE,
                    "runtime_instance_id": RUNTIME,
                    "request_id": wire["request_id"],
                    "operation": wire["operation"],
                    "request_fingerprint": fingerprint(&wire).expect("a recorded frame has a digest"),
                    "state": "rejected",
                    "result_certainty": "not_executed",
                    "error": {"code": code, "detail": "scripted refusal"},
                });
                return Ok(Reply {
                    body: reply.as_object().unwrap().clone(),
                    generation,
                    owner_clock: None,
                });
            }
            let is_append = wire["operation"] == "file.write"
                && wire["params"]["mode"] == "append";
            if is_append {
                let served = self
                    .frames
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|frame| frame["operation"] == "file.write" && frame["params"]["mode"] == "append")
                    .count();
                if served == self.hold_after {
                    // Tell the test the copy has got this far, and wait until
                    // it has aged the bind clock before answering.
                    let _ = self.held.send(()).await;
                    let resume = self.resume.lock().unwrap().take();
                    if let Some(resume) = resume {
                        let _ = resume.await;
                    }
                }
            }
            let mut reply = json!({
                "device_id": DEVICE,
                "runtime_instance_id": RUNTIME,
                "request_id": wire["request_id"],
                "operation": wire["operation"],
                "request_fingerprint": fingerprint(&wire).expect("a recorded frame has a digest"),
                "state": "completed",
                "result_certainty": "known",
            });
            reply["result"] = result;
            Ok(Reply {
                body: reply.as_object().unwrap().clone(),
                generation,
                owner_clock: None,
            })
        })
    }
}

fn principal() -> DevicePrincipal {
    DevicePrincipal {
        product_id: "fixture-product".into(),
        product_auth_version: 7,
        product_key_version: 3,
    }
}

async fn connect(fixture: Arc<Fixture>, scope: &super::Scope<'_>) -> Connected {
    let client = super::HttpClient::new().expect("a client for the reverse fixture");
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

fn scope<'a>(principal: &'a DevicePrincipal) -> super::Scope<'a> {
    super::Scope {
        principal,
        session_id: "fixture-session",
        agent_id: "fixture-agent",
    }
}

fn call(id: &str) -> ToolCall {
    let mut call = ToolCall {
        id: id.into(),
        name: "CopyFile".into(),
        side_effect: true,
        ..Default::default()
    };
    for (field, value) in [("source_path", "source.bin"), ("target_path", "target.bin")] {
        call.arguments
            .insert(field.into(), Arg::String(value.into()));
    }
    call
}

/// Run one CopyFile through the production `copy_between` against the
/// fixture over the reverse binding, both ends the same `Connected`. Once the
/// fixture has served `hold_after` appends the copy is held while the test
/// ages the bind clock past its horizon, then let go.
async fn copy_with_an_aged_clock(hold_after: usize) -> (ToolCompletion, Arc<Fixture>) {
    let source = body();
    let (fixture, mut held, resume) = Fixture::new(source, hold_after);
    let principal = principal();
    let scope = scope(&principal);
    let device = connect(Arc::clone(&fixture), &scope).await;
    assert!(device.clock.admissible(), "a fresh bind is admissible");

    let copy_clock = CopyClock::default();
    let copy = async {
        let end = CopyEnd::Http {
            device: &device,
            scope: &scope,
            gate: None,
            clock: &copy_clock,
        };
        let call = call("copy");
        copy_between(
            &call,
            TARGET,
            DEVICE,
            &end,
            SOURCE,
            &end,
            None,
            &CopyIds {
                source_stat: "copy-source-stat",
                source_read: "copy-source-read",
                source_verify: "copy-source-verify",
                prior_stat: "prior-stat",
                prior_read: "prior-read",
                write: "copy-write",
            },
        )
        .await
    };
    tokio::pin!(copy);
    tokio::select! {
        completion = &mut copy => panic!("the held copy cannot finish before its release: {}", describe(&completion)),
        _ = held.recv() => (),
    }
    // The copy has now run past the admission window of the sample it was
    // opened with: the state a real copy of more than 30 s reaches on its own,
    // moved to deterministically.
    device.clock.expire_for_test();
    assert!(!device.clock.admissible(), "the bind clock has left its horizon");
    let _ = resume.send(());
    let completion = tokio::time::timeout(BUDGET, copy)
        .await
        .expect("the copy settles inside its budget once released");
    (completion, fixture)
}

/// The outcome of a completion, as the assertions name it.
fn describe(completion: &ToolCompletion) -> String {
    match completion {
        ToolCompletion::Result(message) | ToolCompletion::WithFileChange { result: message, .. } => {
            format!("{:?}: {}", message.outcome, message.content)
        }
        ToolCompletion::Unknown => "result unknown".to_owned(),
        other => format!("another completion shape ({:?})", std::mem::discriminant(other)),
    }
}

fn message_of(completion: ToolCompletion) -> ToolMessage {
    match completion {
        ToolCompletion::Result(message) | ToolCompletion::WithFileChange { result: message, .. } => {
            message
        }
        ToolCompletion::Unknown => ToolMessage::new(&call("copy"), "RESULT_UNKNOWN", ToolStatus::Failed),
        other => panic!("the copy ended in another shape ({:?})", std::mem::discriminant(&other)),
    }
}

fn operations(frames: &[Value]) -> Vec<String> {
    frames
        .iter()
        .map(|frame| {
            let operation = frame["operation"].as_str().expect("a recorded frame has an operation");
            match frame["params"]["mode"].as_str() {
                Some(mode) => format!("{operation}:{mode}"),
                None => operation.to_owned(),
            }
        })
        .collect()
}

/// The copy outlives its bind clock: once the sample has left its horizon the
/// engine takes a fresh one from the same verified Device, and every later
/// chunk is sent under it, through to `commit`. The target holds exactly the
/// source bytes, nothing is aborted, and the copy is reported completed.
#[tokio::test]
async fn a_copy_that_outlives_its_bind_clock_takes_a_fresh_sample_and_completes() {
    let (completion, fixture) = copy_with_an_aged_clock(2).await;
    let message = message_of(completion);
    assert_eq!(
        message.outcome,
        ToolStatus::Completed,
        "{message:?}"
    );
    assert_eq!(message.content, format!("copied {} bytes", body().len()));

    let frames = fixture.frames.lock().unwrap().clone();
    let source = body();
    assert_eq!(*fixture.target.lock().unwrap(), source, "the target holds exactly the source bytes");
    assert_eq!(fixture.aborts.load(std::sync::atomic::Ordering::Acquire), 0, "a completed copy never aborts");
    assert!(fixture.staging.lock().unwrap().is_none(), "commit released the temporary file");

    // One bind, the two fixing stats and the previous content, `begin`, then
    // the chunks as (read, append); the clock is refreshed exactly once, after
    // the second append and before the third chunk is asked for, and the
    // remaining steps follow under the new sample.
    assert_eq!(
        operations(&frames),
        [
            "capabilities",
            "file.stat",
            "file.stat",
            "file.read",
            "file.write:begin",
            "file.read", "file.write:append",
            "file.read", "file.write:append",
            "capabilities",
            "file.read", "file.stat", "file.write:append",
            "file.write:commit",
        ],
        "the sequence reads as the story does"
    );

    // Every frame before the refresh was admitted under the bind sample, and
    // every frame after it under the refreshed one: no frame carries a sample
    // the Device had already seen go stale.
    let sample_of = |frame: &Value| frame["admission_sample_id"].as_str().unwrap().to_owned();
    let steps = operations(&frames);
    let refresh = (1..steps.len())
        .find(|index| steps[*index] == "capabilities")
        .expect("the clock is refreshed once mid-copy");
    assert_eq!(
        steps.iter().filter(|step| *step == "capabilities").count(),
        2,
        "one bind and exactly one refresh: {steps:?}"
    );
    for (index, frame) in frames.iter().enumerate() {
        let expected = if index < refresh { "sample-1" } else { "sample-2" };
        if frame["operation"] == "capabilities" {
            assert!(frame.get("admission_sample_id").is_none(), "a probe carries no sample");
            continue;
        }
        assert_eq!(sample_of(frame), expected, "frame {index}: {}", operations(&frames)[index]);
    }
    assert_ne!(sample_of(&frames[refresh - 1]), sample_of(&frames[refresh + 1]));
}

/// The refresh is against the same verified Device: a capabilities reply that
/// names another runtime instance is not a sample of the Device the copy was
/// started with. The copy fails there with an explicit refusal, not as an
/// unknown outcome -- the chunk that needed the sample never left the engine
/// -- and nothing more is appended, committed or published after it. The
/// append it had opened is released by the Device's own idle rule (DV-52),
/// since no frame may go to a Device that is no longer the verified one.
#[tokio::test]
async fn a_refresh_that_names_another_device_fails_the_copy_without_publishing() {
    let source = body();
    let (fixture, mut held, resume) = Fixture::new(source, 2);
    fixture
        .another_runtime_on_refresh
        .store(true, std::sync::atomic::Ordering::Release);
    let principal = principal();
    let scope = scope(&principal);
    let device = connect(Arc::clone(&fixture), &scope).await;
    let copy_clock = CopyClock::default();
    let copy = async {
        let end = CopyEnd::Http {
            device: &device,
            scope: &scope,
            gate: None,
            clock: &copy_clock,
        };
        let call = call("copy");
        copy_between(
            &call,
            TARGET,
            DEVICE,
            &end,
            SOURCE,
            &end,
            None,
            &CopyIds {
                source_stat: "copy-source-stat",
                source_read: "copy-source-read",
                source_verify: "copy-source-verify",
                prior_stat: "prior-stat",
                prior_read: "prior-read",
                write: "copy-write",
            },
        )
        .await
    };
    tokio::pin!(copy);
    tokio::select! {
        completion = &mut copy => panic!("the held copy cannot finish before its release: {}", describe(&completion)),
        _ = held.recv() => (),
    }
    device.clock.expire_for_test();
    let _ = resume.send(());
    let completion = tokio::time::timeout(BUDGET, copy)
        .await
        .expect("the copy settles inside its budget once released");
    // An explicit failure, not a result-unknown: the refused refresh kept the
    // next chunk from being sent at all, so there is nothing uncertain.
    assert!(
        !matches!(completion, ToolCompletion::Unknown),
        "a refused refresh is not an unknown outcome"
    );
    let message = message_of(completion);
    assert_eq!(message.outcome, ToolStatus::Failed, "{message:?}");
    assert_eq!(
        message.metadata.get("code"),
        Some(&Arg::String("DEVICE_PROTOCOL_VIOLATION".into())),
        "the refusal is the probe's own code: {message:?}"
    );
    assert!(fixture.target.lock().unwrap().is_empty(), "nothing was published");

    let frames = fixture.frames.lock().unwrap().clone();
    let steps = operations(&frames);
    // The refused probe is the last frame the Device ever saw: no chunk, no
    // commit and no abort follows a Device that is no longer the verified one.
    assert_eq!(
        steps.last().map(String::as_str),
        Some("capabilities"),
        "{steps:?}"
    );
    assert_eq!(
        steps.iter().filter(|step| *step == "file.write:append").count(),
        2,
        "the two chunks served before the clock aged, and no more: {steps:?}"
    );
    assert!(
        !steps.iter().any(|step| *step == "file.write:commit"),
        "no commit follows a refused refresh: {steps:?}"
    );
}

/// Run one CopyFile against the fixture without holding it, with the Device
/// refusing appends that carry the bind sample from the `refuse_from`th on.
async fn copy_with_a_device_clock_ahead(refuse_from: usize) -> (ToolCompletion, Arc<Fixture>) {
    let source = body();
    let (fixture, _held, _resume) = Fixture::new(source, usize::MAX);
    fixture
        .refuse_bind_sample_from
        .store(refuse_from, std::sync::atomic::Ordering::Release);
    let principal = principal();
    let scope = scope(&principal);
    let device = connect(Arc::clone(&fixture), &scope).await;
    let copy_clock = CopyClock::default();
    let end = CopyEnd::Http {
        device: &device,
        scope: &scope,
        gate: None,
        clock: &copy_clock,
    };
    let call = call("copy");
    let completion = tokio::time::timeout(
        BUDGET,
        copy_between(
            &call,
            TARGET,
            DEVICE,
            &end,
            SOURCE,
            &end,
            None,
            &CopyIds {
                source_stat: "copy-source-stat",
                source_read: "copy-source-read",
                source_verify: "copy-source-verify",
                prior_stat: "prior-stat",
                prior_read: "prior-read",
                write: "copy-write",
            },
        ),
    )
    .await
    .expect("the copy settles inside its budget");
    (completion, fixture)
}

/// The Device's clock decides when a sample has expired, and it can run ahead
/// of the engine's own estimate by more than the margin that estimate keeps:
/// a chunk sent while the engine still counted the sample as admissible
/// reaches the Device just past its deadline. The Device refuses that chunk
/// as not executed. The engine does not give the copy up there: it takes a
/// fresh sample and sends the same chunk again under it -- the same request
/// id, since the refused one executed nothing -- and the copy completes
/// byte-for-byte (DV-31, EX-04).
#[tokio::test]
async fn a_chunk_refused_as_expired_is_sent_again_under_a_fresh_sample() {
    let (completion, fixture) = copy_with_a_device_clock_ahead(CHUNKS).await;
    let message = message_of(completion);
    assert_eq!(message.outcome, ToolStatus::Completed, "{message:?}");
    assert_eq!(message.content, format!("copied {} bytes", body().len()));
    assert_eq!(
        *fixture.target.lock().unwrap(),
        body(),
        "the target holds exactly the source bytes"
    );
    assert_eq!(fixture.aborts.load(std::sync::atomic::Ordering::Acquire), 0, "a completed copy never aborts");

    let frames = fixture.frames.lock().unwrap().clone();
    let steps = operations(&frames);
    let appends: Vec<&Value> = frames
        .iter()
        .filter(|frame| frame["params"]["mode"] == "append")
        .collect();
    assert_eq!(
        appends.len(),
        CHUNKS + 1,
        "the refused chunk is sent once more, and only it: {steps:?}"
    );
    let last_chunk_id = appends[CHUNKS - 1]["request_id"].as_str().unwrap().to_owned();
    assert_eq!(
        appends[CHUNKS]["request_id"], last_chunk_id,
        "the chunk keeps its request id: the refused one executed nothing"
    );
    assert_eq!(appends[CHUNKS - 1]["admission_sample_id"], "sample-1", "{steps:?}");
    assert_eq!(
        appends[CHUNKS]["admission_sample_id"], "sample-2",
        "the chunk is sent again under a fresh sample: {steps:?}"
    );
    let refused = frames[CHUNKS..]
        .iter()
        .position(|frame| frame["params"]["mode"] == "append" && frame["admission_sample_id"] == "sample-1")
        .map(|index| index + CHUNKS);
    let refresh = steps
        .iter()
        .enumerate()
        .find(|(index, step)| *index > 0 && *step == "capabilities")
        .map(|(index, _)| index)
        .expect("the clock is refreshed");
    assert!(
        refused.is_some_and(|refused| refused < refresh),
        "the refresh follows the refusal: {steps:?}"
    );
    assert_eq!(steps.last().map(String::as_str), Some("file.write:commit"));
}

/// The transfer does not use a sample to its last millisecond. While the
/// engine's own estimate would still let one more request through, a sample
/// with less than `TRANSFER_SAMPLE_MARGIN` of its horizon left is already set
/// aside, and the request goes out under a fresh one: a chunk sent at the
/// edge of a sample reaches the Device past its deadline. A sample with more
/// than the margin left is used as it is, so a copy that fits comfortably in
/// one sample takes no extra probe at all.
#[tokio::test]
async fn a_transfer_sets_a_sample_aside_before_its_last_moment() {
    // One millisecond short of the full horizon: still admissible for a
    // single request, no longer so for a transfer.
    let (fresh, _held, _resume) = Fixture::new(body(), usize::MAX);
    let principal = principal();
    let scope = scope(&principal);
    let device = connect(Arc::clone(&fresh), &scope).await;
    assert!(device.clock.admissible(), "a fresh bind is admissible");
    assert!(
        device.clock.admissible_for_transfer(),
        "a fresh bind leaves more than the margin of its horizon"
    );

    // Age the bind sample into the last stretch of its horizon: past the
    // line where a transfer sets it aside, short of the line where a single
    // request must too. Both lines move with the real time the test takes,
    // so the age leaves room on either side: roughly the middle of the
    // margin-wide band between them.
    let near_edge = copy_clock_tests_horizon_ms() - copy_clock_tests_margin_ms() / 2.0;
    device.clock.age_for_test((near_edge / 1.002) as u64);
    assert!(
        device.clock.admissible(),
        "a single request may still be sent on it"
    );
    assert!(
        !device.clock.admissible_for_transfer(),
        "a transfer sets it aside with less than the margin left"
    );

    // A copy that starts here refreshes first and completes whole.
    let copy_clock = CopyClock::default();
    let end = CopyEnd::Http {
        device: &device,
        scope: &scope,
        gate: None,
        clock: &copy_clock,
    };
    let call = call("copy");
    let completion = tokio::time::timeout(
        BUDGET,
        copy_between(
            &call,
            TARGET,
            DEVICE,
            &end,
            SOURCE,
            &end,
            None,
            &CopyIds {
                source_stat: "copy-source-stat",
                source_read: "copy-source-read",
                source_verify: "copy-source-verify",
                prior_stat: "prior-stat",
                prior_read: "prior-read",
                write: "copy-write",
            },
        ),
    )
    .await
    .expect("the copy settles inside its budget");
    let message = message_of(completion);
    assert_eq!(message.outcome, ToolStatus::Completed, "{message:?}");
    let frames = fresh.frames.lock().unwrap().clone();
    let steps = operations(&frames);
    assert_eq!(steps[0], "capabilities", "the bind");
    assert_eq!(steps[1], "capabilities", "the sample is refreshed before the first request: {steps:?}");
    assert!(
        steps[2..].iter().all(|step| *step != "capabilities"),
        "the refreshed sample carries the whole copy: {steps:?}"
    );
    assert_eq!(*fresh.target.lock().unwrap(), body());
    // Every request that carries a sample at all (a probe carries none) goes
    // out under the refreshed one.
    assert!(
        frames[2..]
            .iter()
            .filter(|frame| frame.get("admission_sample_id").is_some())
            .all(|frame| frame["admission_sample_id"] == "sample-2"),
        "every request of the copy goes out under the refreshed sample"
    );
}

/// The margin as whole milliseconds, for ageing a sample to its edge.
fn copy_clock_tests_margin_ms() -> f64 {
    use super::super::clock::TRANSFER_SAMPLE_MARGIN;
    TRANSFER_SAMPLE_MARGIN.as_secs_f64() * 1_000.0
}

/// The sample horizon the fixture's Device declares (`default_admission_horizon_ms`).
fn copy_clock_tests_horizon_ms() -> f64 {
    30_000.0
}
