// @scenario private-ipc-capacity-recovery@25651b9e55fe8d4b
use tokio::io::{duplex, split};

use super::*;
use tokio::sync::Semaphore;

const CALLS: usize = 20;

fn observation(
    slots: &Arc<Semaphore>,
    id: &str,
    operation: &'static str,
) -> (
    ObservationRequest,
    CommandReceipt,
    oneshot::Receiver<oneshot::Sender<bool>>,
) {
    let (ready, head) = oneshot::channel();
    let (done, receipt) = oneshot::channel();
    (
        ObservationRequest {
            id: id.into(),
            expected: Expected {
                runtime_instance_id: Arc::from("fixture-runtime"),
                operation,
                response_limit: RESPONSE_LIMIT,
            },
            body: serde_json::to_vec(&json!({"request_id":id, "operation":operation})).unwrap(),
            deadline: Instant::now() + Duration::from_secs(10),
            ready: Some(ready),
            done,
            _slot: Some(RpcSlot::fixture(slots.clone().try_acquire_owned().unwrap())),
        },
        receipt,
        head,
    )
}

async fn frame(peer: &mut (impl AsyncRead + Unpin)) -> Value {
    serde_json::from_slice(&read_frame(peer, RESPONSE_LIMIT).await.unwrap()).unwrap()
}

fn reply(id: &str, operation: &str, outcome: Value) -> Value {
    let mut reply = json!({
        "runtime_instance_id":"fixture-runtime",
        "request_id":id, "operation":operation,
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

fn completed(id: &str, operation: &str) -> Value {
    reply(
        id,
        operation,
        json!({"state":"completed", "result_certainty":"known", "result":{"ok":true}}),
    )
}

#[tokio::test]
async fn cancelled_observations_allow_independent_work_and_drain_correlated_replies() {
    timeout(Duration::from_secs(10), async {
        let (pipe, mut peer) = duplex(4096);
        let (reader, writer) = split(pipe);
        let input = Mutex::new(writer);
        let routes = Router::default();
        let slots = Arc::new(Semaphore::new(CALLS));
        let (tx, rx) = mpsc::unbounded_channel();
        let (_stop, stopping) = watch::channel(false);
        let (_close, closing) = watch::channel(false);
        let mut command_stop = closing.clone();
        let writes = write_observations(&input, rx, stopping, closing, &routes);
        let reads = read_replies(reader, RESPONSE_LIMIT, &routes);
        let scenario = async {
            // Saturate the read queue while all Device replies are withheld.
            for index in 0..CALLS {
                let id = format!("log-{index}");
                let (request, caller, head) = observation(&slots, &id, "process.log");
                tx.send(request).unwrap();
                head.await.unwrap().send(true).unwrap();
                assert_eq!(frame(&mut peer).await["request_id"], id);
                drop(caller);
            }
            assert!(slots.clone().try_acquire_owned().is_err());
            let (done, receipt) = oneshot::channel();
            let request = Request {
                runtime_instance_id: Arc::from("fixture-runtime"),
                id: "ordinary".into(),
                operation: "file.stat",
                body: serde_json::to_vec(
                    &json!({"request_id":"ordinary", "operation":"file.stat"}),
                )
                .unwrap(),
                response_limit: RESPONSE_LIMIT,
                deadline: Instant::now() + Duration::from_secs(5),
                authorization: None,
                done,
            };
            let receive_command = async {
                assert_eq!(frame(&mut peer).await["operation"], "file.stat");
                send_reply(&mut peer, completed("ordinary", "file.stat")).await;
                assert!(receipt.await.unwrap().is_ok());
            };
            let (healthy, ()) = tokio::join!(
                serve_request(&input, &routes, request, &mut command_stop),
                receive_command
            );
            assert!(healthy);
            assert_eq!(slots.available_permits(), 0);
            let (mut product, product_reply, head) =
                observation(&Arc::new(Semaphore::new(1)), "product-ready", "process.log");
            product._slot = None;
            tx.send(product).unwrap();
            head.await.unwrap().send(true).unwrap();
            assert_eq!(frame(&mut peer).await["request_id"], "product-ready");
            send_reply(&mut peer, completed("product-ready", "process.log")).await;
            assert!(product_reply.await.unwrap().is_ok());
            for index in (0..CALLS).rev() {
                send_reply(&mut peer, completed(&format!("log-{index}"), "process.log")).await;
            }
            let recovered = slots
                .clone()
                .acquire_many_owned(CALLS as u32)
                .await
                .unwrap();
            drop(recovered);
            drop(tx);
            drop(peer);
        };
        tokio::join!(writes, reads, scenario);
        assert_eq!(slots.available_permits(), CALLS);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn observation_rechecks_at_writer_head_and_keeps_verified_absence_distinct() {
    timeout(Duration::from_secs(10), async {
        let (pipe, mut peer) = duplex(4096);
        let (reader, writer) = split(pipe);
        let input = Mutex::new(writer);
        let hold_writer = input.lock().await;
        let routes = Router::default();
        let slots = Arc::new(Semaphore::new(CALLS));
        let (tx, rx) = mpsc::unbounded_channel();
        let (_stop, stopping) = watch::channel(false);
        let (_close, closing) = watch::channel(false);
        let writes = write_observations(&input, rx, stopping, closing, &routes);
        let reads = read_replies(reader, RESPONSE_LIMIT, &routes);
        let scenario = async {
            let (request, rejected, mut head) = observation(&slots, "denied", "process.status");
            tx.send(request).unwrap();
            assert!(matches!(
                head.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            drop(hold_writer);
            head.await.unwrap().send(false).unwrap();
            let error = rejected.await.unwrap().err().unwrap();
            assert_eq!(error.code, "PERMISSION_DENIED");
            assert!(!error.receipt_verified);

            let mut receipts = Vec::new();
            for (id, operation) in [("slow", "process.wait"), ("missing", "process.status")] {
                let (request, receipt, head) = observation(&slots, id, operation);
                tx.send(request).unwrap();
                head.await.unwrap().send(true).unwrap();
                assert_eq!(frame(&mut peer).await["request_id"], id);
                receipts.push(receipt);
            }
            let absent = json!({"state":"rejected", "result_certainty":"not_executed",
                "error":{"code":"PROCESS_NOT_FOUND", "detail":"synthetic"}});
            send_reply(
                &mut peer,
                reply("missing", "process.status", absent.clone()),
            )
            .await;
            let error = receipts.pop().unwrap().await.unwrap().err().unwrap();
            assert_eq!(error.code, "PROCESS_NOT_FOUND");
            assert!(error.receipt_verified);
            // A wrong operation on the remaining request never produces trusted absence.
            send_reply(&mut peer, reply("slow", "process.status", absent)).await;
            routes.failed.notified().await;
            assert!(matches!(
                receipts[0].try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            assert_eq!(slots.available_permits(), CALLS - 1);
            drop(tx);
            drop(peer);
        };
        tokio::join!(writes, reads, scenario);
        // Framing was invalid, so the owning channel keeps the slot until the child ends.
        assert_eq!(slots.available_permits(), CALLS - 1);
        drop(routes);
        assert_eq!(slots.available_permits(), CALLS);
    })
    .await
    .unwrap();
}
