//! The control lane (`exec.yield`) as transport: its own place, its own
//! budget, the writer lock, the first-byte authorization, and cancellation
//! safety. No Device work is scripted beyond writing reply bytes.

use tokio::io::{duplex, split};

use super::*;

fn control(id: &str, after: Duration) -> (ControlRequest, CommandReceipt) {
    let (done, receipt) = oneshot::channel();
    (
        ControlRequest {
            id: id.into(),
            expected: Expected {
                runtime_instance_id: Arc::from("fixture-runtime"),
                operation: "exec.yield",
                response_limit: RESPONSE_LIMIT,
            },
            body: serde_json::to_vec(&json!({
                "request_id": id,
                "operation": "exec.yield",
                "params": {
                    "original_request_id": "exec",
                    "request_fingerprint": "a".repeat(64),
                    "yield_grace_ms": 0
                },
            }))
            .unwrap(),
            deadline: Instant::now() + after,
            done,
        },
        receipt,
    )
}

fn reply(id: &str, outcome: Value) -> Value {
    let mut reply = json!({
        "runtime_instance_id":"fixture-runtime",
        "request_id":id, "operation":"exec.yield",
    });
    reply
        .as_object_mut()
        .unwrap()
        .extend(outcome.as_object().unwrap().clone());
    reply
}

async fn send_reply(peer: &mut (impl AsyncWrite + Unpin), reply: Value) {
    let bytes = serde_json::to_vec(&reply).unwrap();
    send_frame(peer, &(bytes.len() as u32).to_be_bytes(), &bytes)
        .await
        .unwrap();
}

fn completed_yield(id: &str) -> Value {
    reply(
        id,
        json!({
            "state":"completed", "result_certainty":"known",
            "result":{"original_request_id":"exec","requested_reason":"inbox","status":"yield_requested"},
        }),
    )
}

/// Control reaches the Device while the command slot and every observation
/// place are held: it takes neither capacity.
#[tokio::test]
async fn control_is_delivered_and_correlated() {
    timeout(Duration::from_secs(10), async {
        let (pipe, mut peer) = duplex(4096);
        let (reader, writer) = split(pipe);
        let input = Mutex::new(writer);
        let routes = Router::default();

        let reads = read_replies(reader, RESPONSE_LIMIT, &routes);
        let (_stop, mut stop) = watch::channel(false);
        let scenario = async {
            let (request, receipt) = control("yield-a", Duration::from_secs(5));
            write_control(&input, &routes, request, &mut stop, || async {
                Ok::<(), DeviceError>(())
            })
            .await;
            let frame: Value = serde_json::from_slice(&read_frame(&mut peer, RESPONSE_LIMIT).await.unwrap()).unwrap();
            assert_eq!(frame["operation"], "exec.yield");
            assert_eq!(frame["request_id"], "yield-a");
            send_reply(&mut peer, completed_yield("yield-a")).await;
            assert!(receipt.await.unwrap().is_ok());
            drop(peer);
        };
        tokio::join!(reads, scenario);
    })
    .await
    .unwrap();
}

/// The authorization callback is asked before the first byte; a refusal means
/// nothing was written, the place comes back, and the caller is told so.
#[tokio::test]
async fn a_refused_authorization_writes_nothing_and_returns_the_place() {
    timeout(Duration::from_secs(10), async {
        let (pipe, mut peer) = duplex(4096);
        let (_reader, writer) = split(pipe);
        let input = Mutex::new(writer);
        let routes = Router::default();
        let (_stop, mut stop) = watch::channel(false);
        let (request, receipt) = control("yield-denied", Duration::from_secs(5));
        write_control(&input, &routes, request, &mut stop, || async {
            Err::<(), DeviceError>(known("AUTHORIZATION_REVOKED"))
        })
        .await;
        let error = receipt.await.unwrap().err().unwrap();
        assert_eq!(error.code, "AUTHORIZATION_REVOKED");
        assert_ne!(error.dispatch_stage, crate::device_endpoint::DispatchStage::Sent);
        // Nothing reached the Device.
        assert!(
            timeout(Duration::from_millis(200), read_frame(&mut peer, RESPONSE_LIMIT))
                .await
                .is_err()
        );
    })
    .await
    .unwrap();
}

/// Cancelling before the first byte withdraws the route and returns the place.
#[tokio::test]
async fn cancelling_before_the_first_byte_returns_the_place() {
    timeout(Duration::from_secs(10), async {
        let (pipe, _peer) = duplex(64);
        let (_reader, writer) = split(pipe);
        let input = Mutex::new(writer);
        let routes = Router::default();
        let (_stop, mut stop) = watch::channel(false);
        let (request, receipt) = control("yield-cancel", Duration::from_secs(5));
        let (entered, waiting) = oneshot::channel();
        let mut entered = Some(entered);
        let mut pending = Box::pin(write_control(&input, &routes, request, &mut stop, || {
            entered.take().unwrap().send(()).unwrap();
            std::future::pending::<Result<(), DeviceError>>()
        }));
        tokio::select! {
            _ = &mut pending => panic!("control should still be waiting"),
            result = waiting => result.unwrap(),
        }
        drop(pending);
        // The place is back and the route is gone.
        assert!(routes.check("yield-cancel").is_ok());
        let error = receipt.await.unwrap().err().unwrap();
        assert_ne!(error.dispatch_stage, crate::device_endpoint::DispatchStage::Sent);
    })
    .await
    .unwrap();
}

/// A duplicate id is a conflict found under the writer lock, before any byte.
#[tokio::test]
async fn a_duplicate_control_id_is_a_conflict_before_any_byte() {
    timeout(Duration::from_secs(10), async {
        let (pipe, mut peer) = duplex(4096);
        let (_reader, writer) = split(pipe);
        let input = Mutex::new(writer);
        let routes = Router::default();
        // An outstanding route already holds this id.
        let (_, held_receipt) = control("dup", Duration::from_secs(5));
        routes.control(
            "dup".into(),
            Expected {
                runtime_instance_id: Arc::from("fixture-runtime"),
                operation: "exec.yield",
                response_limit: RESPONSE_LIMIT,
            },
            oneshot::channel().0,
        );
        let (_stop, mut stop) = watch::channel(false);
        let (request, receipt) = control("dup", Duration::from_secs(5));
        write_control(&input, &routes, request, &mut stop, || async {
            Ok::<(), DeviceError>(())
        })
        .await;
        assert_eq!(receipt.await.unwrap().err().unwrap().code, "REQUEST_CONFLICT");
        assert!(
            timeout(Duration::from_millis(200), read_frame(&mut peer, RESPONSE_LIMIT))
                .await
                .is_err()
        );
        drop(held_receipt);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_a_partial_control_fails_the_channel_and_wakes_the_original_exec() {
    timeout(Duration::from_secs(10), async {
        // The writer can send exactly one byte until the peer starts reading.
        let (pipe, mut peer) = duplex(1);
        let (_reader, writer) = split(pipe);
        let input = Mutex::new(writer);
        let routes = Router::default();
        let (done, _caller_receipt) = oneshot::channel();
        let request = Request {
            runtime_instance_id: Arc::from("fixture-runtime"),
            id: "exec-running".into(),
            operation: "exec",
            body: Vec::new(),
            response_limit: RESPONSE_LIMIT,
            deadline: Instant::now() + Duration::from_secs(5),
            authorization: None,
            done,
        };
        let original_receipt = routes.command(&request).unwrap();
        let (_stop, mut stop) = watch::channel(false);
        let (control, control_receipt) = control("yield-partial", Duration::from_secs(5));
        let mut pending = Box::pin(write_control(&input, &routes, control, &mut stop, || async {
            Ok::<(), DeviceError>(())
        }));
        tokio::select! {
            biased;
            () = &mut pending => panic!("a complete frame cannot fit in the pipe"),
            first = peer.read_u8() => assert_eq!(first.unwrap(), 0),
        }
        drop(pending);
        assert!(original_receipt.await.is_err());
        assert_eq!(routes.check("next-request").unwrap_err().code, "RESULT_UNKNOWN");
        routes.transport_closed();
        assert!(control_receipt.await.is_err());
    })
    .await
    .unwrap();
}