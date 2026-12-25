//! The real channel worker, with an in-memory framed Device peer.

use crate::device_endpoint::{Certainty, DispatchStage};

use tokio::io::{AsyncWrite, DuplexStream, duplex, split};

use super::*;

#[path = "bash_receipt_registration_fixture.rs"]
mod registration;

const TEST_BUDGET: Duration = Duration::from_secs(4);

type Receipt = oneshot::Receiver<Result<Payload, DeviceError>>;

async fn fixture_serve_request(
    input: &mut (impl AsyncWrite + Unpin),
    output: &mut (impl AsyncRead + Unpin),
    request: Request,
    stop: &mut watch::Receiver<bool>,
) -> bool {
    let writer = Mutex::new(input);
    let routes = Router::default();
    let read = process_observation::read_replies(output, RESPONSE_LIMIT, &routes);
    tokio::pin!(read);
    let request = serve_request(&writer, &routes, request, stop);
    tokio::pin!(request);
    tokio::select! {
        served = &mut request => served,
        _ = &mut read => request.await,
    }
}

fn authorization(
    deadline: Instant,
    ready: mpsc::Sender<oneshot::Sender<Result<(), DeviceError>>>,
) -> BashAuthorization {
    BashAuthorization {
        deadline,
        ready,
        started: Arc::new(AtomicBool::new(false)),
        sent: Arc::new(AtomicBool::new(false)),
    }
}

fn fixture_request(
    id: &str,
    operation: &'static str,
    authorization: Option<BashAuthorization>,
) -> (Request, Receipt) {
    let (done, result) = oneshot::channel();
    let request = Request {
        runtime_instance_id: Arc::from("fixture-runtime"),
        id: id.into(),
        operation,
        body: serde_json::to_vec(&json!({"operation":operation, "request_id":id})).unwrap(),
        response_limit: RESPONSE_LIMIT,
        deadline: Instant::now() + TEST_BUDGET,
        authorization,
        done,
    };
    (request, result)
}

async fn frame(peer: &mut DuplexStream) -> Value {
    let bytes = read_frame(peer, RESPONSE_LIMIT).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

async fn receipt(peer: &mut (impl AsyncWrite + Unpin), request: &Value) {
    let bytes = serde_json::to_vec(&json!({"runtime_instance_id":"fixture-runtime","request_id":request["request_id"],
        "operation":request["operation"],"state":"completed","result_certainty":"known",
        "result":{"ok":true}}))
    .unwrap();
    peer.write_u32(bytes.len() as u32).await.unwrap();
    peer.write_all(&bytes).await.unwrap();
}

#[tokio::test]
async fn bash_queue_head_rejects_revocation_and_expiry_without_writing_exec() {
    timeout(TEST_BUDGET, async {
        let (worker, mut peer) = duplex(4096);
        let (mut output, mut input) = split(worker);
        let (_shutdown, mut stop) = watch::channel(false);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let serving = tokio::spawn(async move {
            while let Some(request) = rx.recv().await {
                assert!(fixture_serve_request(&mut input, &mut output, request, &mut stop).await);
            }
        });
        let (ready, mut head) = mpsc::channel(1);
        let deadline = Instant::now() + TEST_BUDGET;
        let (next, denied) = fixture_request(
            "revoked-shell",
            "exec",
            Some(authorization(deadline, ready)),
        );
        tx.send(next).unwrap();
        let permit = head.recv().await.unwrap();
        permit.send(Err(known("AUTHORIZATION_REVOKED"))).unwrap();
        assert_eq!(
            denied.await.unwrap().err(),
            Some(known("AUTHORIZATION_REVOKED"))
        );

        let (ready, mut head) = mpsc::channel(1);
        let deadline = Instant::now() + Duration::from_millis(250);
        let (late, expired) = fixture_request(
            "expired-shell",
            "exec",
            Some(authorization(deadline, ready)),
        );
        tx.send(late).unwrap();
        let late_permit = head.recv().await.unwrap();
        assert_eq!(expired.await.unwrap().err(), Some(known("REQUEST_EXPIRED")));
        assert!(late_permit.send(Ok(())).is_err());

        let (ready, mut head) = mpsc::channel(1);
        let deadline = Instant::now() + TEST_BUDGET;
        let (cancelled, abandoned) = fixture_request(
            "cancelled-shell",
            "exec",
            Some(authorization(deadline, ready)),
        );
        tx.send(cancelled).unwrap();
        let cancelled_permit = head.recv().await.unwrap();
        drop(abandoned);
        let _ = cancelled_permit.send(Ok(()));

        let (last, last_reply) = fixture_request("next-read", "file.read", None);
        tx.send(last).unwrap();
        let next = frame(&mut peer).await;
        assert_eq!(next["operation"], "file.read");
        assert_eq!(next["request_id"], "next-read");
        receipt(&mut peer, &next).await;
        assert!(last_reply.await.unwrap().is_ok());
        drop(tx);
        serving.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn bash_authorized_first_byte_committed_and_budget_ended_reports_unknown() {
    // The frame's first byte is on the pipe and the whole frame follows, so
    // the command is sent. Its paired reply never arrives, and the request's
    // own cumulative budget ends first: the caller must be told the outcome
    // is unknown, never that the request expired unsent, and the channel
    // must end rather than serve the next request.
    let (worker, mut peer) = duplex(4096);
    let (mut output, mut input) = split(worker);
    let (_shutdown, mut stop) = watch::channel(false);
    let (ready, mut head) = mpsc::channel(1);
    let (command, reply) = fixture_request(
        "sent-then-timed-out",
        "exec",
        Some(authorization(Instant::now() + TEST_BUDGET, ready)),
    );
    let deadline = command.deadline;
    let worker = tokio::spawn(async move {
        fixture_serve_request(&mut input, &mut output, command, &mut stop).await
    });
    head.recv().await.unwrap().send(Ok(())).unwrap();
    let request = frame(&mut peer).await;
    assert_eq!(request["request_id"], "sent-then-timed-out");
    assert_eq!(tokio::time::Instant::now(), deadline - TEST_BUDGET, "reading the frame moves no clock");

    // The budget ends with the reply still outstanding.
    tokio::time::advance(TEST_BUDGET).await;
    let error = reply.await.unwrap().err().expect("a sent command without its reply is not a success");
    assert_eq!(
        error,
        uncertain("RESULT_UNKNOWN"),
        "a command whose first byte was written before its budget ended is unknown, not expired unsent"
    );
    assert_eq!(error.dispatch_stage, DispatchStage::Sent);
    assert_eq!(error.result_certainty, Certainty::Unknown);
    assert!(worker.await.unwrap());
}

#[tokio::test]
async fn bash_first_write_pending_is_cancellable_and_bounded_by_dispatch_deadline() {
    for interruption in ["deadline", "caller", "shutdown"] {
        timeout(TEST_BUDGET, async {
            let (mut writer, mut peer) = duplex(4);
            writer.write_all(b"full").await.unwrap();
            let flag_timeout = Duration::from_millis(250);
            let deadline = Instant::now() + flag_timeout;
            let (mut done, returned) = oneshot::channel();
            let (shutdown, mut stop) = watch::channel(false);
            let header = [0, 0, 0, 7];
            let first = write_first(&mut writer, &header, deadline, &mut done, &mut stop);
            tokio::pin!(first);
            assert!(
                std::future::poll_fn(|cx| {
                    std::task::Poll::Ready(first.as_mut().poll(cx).is_pending())
                })
                .await
            );
            let expected = match interruption {
                "caller" => {
                    drop(returned);
                    unavailable()
                }
                "shutdown" => {
                    shutdown.send(true).unwrap();
                    unavailable()
                }
                _ => known("REQUEST_EXPIRED"),
            };
            assert!(matches!(first.await, FirstWrite::Unsent(error) if error == expected));
            let mut retained = [0; 4];
            peer.read_exact(&mut retained).await.unwrap();
            assert_eq!(&retained, b"full");
            assert!(
                std::future::poll_fn(|cx| {
                    let mut bytes = [0; 1];
                    let mut read = tokio::io::ReadBuf::new(&mut bytes);
                    std::task::Poll::Ready(
                        std::pin::Pin::new(&mut peer)
                            .poll_read(cx, &mut read)
                            .is_pending(),
                    )
                })
                .await
            );
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn bash_reauthorizes_after_the_pipe_becomes_writable() {
    use std::{
        pin::Pin,
        task::{Context, Poll},
    };

    struct PendingWrite {
        pipe: DuplexStream,
        pending: Option<oneshot::Sender<()>>,
    }

    impl AsyncWrite for PendingWrite {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let result = Pin::new(&mut self.pipe).poll_write(cx, buf);
            if result.is_pending()
                && let Some(pending) = self.pending.take()
            {
                let _ = pending.send(());
            }
            result
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.pipe).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.pipe).poll_shutdown(cx)
        }
    }

    timeout(TEST_BUDGET, async {
        let (mut pipe, mut peer) = duplex(4);
        pipe.write_all(b"full").await.unwrap();
        let (pending, blocked) = oneshot::channel();
        let mut input = PendingWrite {
            pipe,
            pending: Some(pending),
        };
        let (ready, mut head) = mpsc::channel(1);
        let authorization = authorization(Instant::now() + TEST_BUDGET, ready);
        let (_shutdown, mut stop) = watch::channel(false);
        let (mut done, _receipt) = oneshot::channel();
        let denied = known("AUTHORIZATION_REVOKED");
        let routes = Router::default();
        let fixture = async {
            head.recv().await.unwrap().send(Ok(())).unwrap();
            blocked.await.unwrap();
            let mut original = [0; 4];
            peer.read_exact(&mut original).await.unwrap();
            assert_eq!(&original, b"full");
            head.recv().await.unwrap().send(Err(denied.clone())).unwrap();
        };
        let (write, ()) = tokio::join!(
            write_authorized_first(
                &mut input,
                &[0, 0, 0, 5],
                &authorization,
                &mut done,
                &mut stop,
                &routes
            ),
            fixture,
        );
        assert!(matches!(write, FirstWrite::Unsent(error) if error == denied));
        drop(input);
        assert_eq!(peer.read(&mut [0; 1]).await.unwrap(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn bash_drains_an_already_started_frame_when_shutdown_arrives() {
    timeout(TEST_BUDGET, async {
        let (worker, mut peer) = duplex(1);
        let (mut output, mut input) = split(worker);
        let (shutdown, mut stop) = watch::channel(false);
        let (ready, mut head) = mpsc::channel(1);
        let (command, reply) = fixture_request(
            "partial-frame",
            "exec",
            Some(authorization(Instant::now() + TEST_BUDGET, ready)),
        );
        let worker = tokio::spawn(async move {
            fixture_serve_request(&mut input, &mut output, command, &mut stop).await
        });
        head.recv().await.unwrap().send(Ok(())).unwrap();
        let mut header = [0; 4];
        peer.read_exact(&mut header[..1]).await.unwrap();
        shutdown.send(true).unwrap();
        peer.read_exact(&mut header[1..]).await.unwrap();
        let mut body = vec![0; u32::from_be_bytes(header) as usize];
        peer.read_exact(&mut body).await.unwrap();
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["request_id"], "partial-frame");
        receipt(&mut peer, &request).await;
        assert!(reply.await.unwrap().is_ok());
        assert!(worker.await.unwrap());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn bash_mismatched_or_lost_reply_after_a_written_frame_stays_unknown() {
    for mismatch in [false, true] {
        timeout(TEST_BUDGET, async {
            let (worker, mut peer) = duplex(4096);
            let (mut output, mut input) = split(worker);
            let (_shutdown, mut stop) = watch::channel(false);
            let (ready, mut head) = mpsc::channel(1);
            let deadline = Instant::now() + TEST_BUDGET;
            let (command, reply) = fixture_request(
                "admitted-shell",
                "exec",
                Some(authorization(deadline, ready)),
            );
            let worker = tokio::spawn(async move {
                fixture_serve_request(&mut input, &mut output, command, &mut stop).await
            });
            head.recv().await.unwrap().send(Ok(())).unwrap();
            let mut request = frame(&mut peer).await;
            assert_eq!(request["request_id"], "admitted-shell");
            if mismatch {
                request["request_id"] = json!("different-request");
                receipt(&mut peer, &request).await;
            }
            drop(peer);
            assert!(reply.await.unwrap().err().unwrap().uncertain());
            assert!(worker.await.unwrap());
        })
        .await
        .unwrap();
    }
}
