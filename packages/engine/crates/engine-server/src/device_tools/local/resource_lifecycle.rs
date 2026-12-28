//! Correlation, deadlines and shutdown on the private command channel.
// @scenario private-ipc-capacity-recovery@25651b9e55fe8d4b

use std::{path::PathBuf, sync::Arc};

use tokio::io::split;

use crate::device_endpoint::{Certainty, DispatchStage};

use super::super::{local_scope::HostScope, paths::DeviceOs};
use super::*;

const DEVICE: &str = "fixture-device";
const INSTANCE: &str = "fixture-runtime";
const ROOT: &str = "/fixture-data";
const PATH: &str = "/fixture-data/held.txt";
const MODIFIED: &str = "2030-01-01T00:00:00.000Z";
const FRAME_LIMIT: usize = 32 * 1024 * 1024;
const FILE_LIMIT: usize = 16 * 1024 * 1024;
/// Bounds everything except the close budget itself, which is under test.
const BUDGET: Duration = Duration::from_secs(30);
/// Selects the helper branch of the second test inside the spawned child.
const FIXTURE_CHILD: &str = "ANYWHERE_LOCAL_CHANNEL_FIXTURE_CHILD";

/// The identity this fixture sends as. It stands for the caller that owns the
/// command slot; the production entry never invents one.
fn fixture_identity() -> LocalIdentity {
    super::fixture_identity("fixture-product", "fixture-session", "fixture-agent")
}

/// The ordinary command every test here sends.
fn stat_params() -> Value {
    json!({"root":ROOT,"path":PATH,"with_hash":false})
}

/// The scripted Device's answer to one ordinary `file.stat`.
fn stat_reply(request: &Value) -> Value {
    json!({
        "runtime_instance_id": INSTANCE,
        "request_id": request["request_id"], "operation": "file.stat",
        "state": "completed", "result_certainty": "known",
        "result": {"exists": true, "resolved_path": PATH, "type": "file", "size": 0, "modified_at": MODIFIED},
    })
}

async fn read_request(peer: &mut tokio::io::DuplexStream) -> Value {
    let bytes = timeout(BUDGET, read_frame(peer, FRAME_LIMIT))
        .await
        .expect("the Engine writes its request inside the budget")
        .expect("a well-formed request frame");
    serde_json::from_slice(&bytes).unwrap()
}

async fn write_reply(peer: &mut tokio::io::DuplexStream, reply: &Value) {
    let bytes = serde_json::to_vec(reply).unwrap();
    timeout(BUDGET, async {
        peer.write_u32(bytes.len() as u32).await.unwrap();
        peer.write_all(&bytes).await.unwrap();
        peer.flush().await.unwrap();
    })
    .await
    .expect("the Engine keeps reading replies inside the budget");
}

/// Poll a future once and report whether it is still pending: the evidence
/// that a waiter has not been admitted, without sleeping for a fixed time.
async fn still_pending<F: std::future::Future>(mut future: std::pin::Pin<&mut F>) -> bool {
    std::future::poll_fn(|cx| std::task::Poll::Ready(future.as_mut().poll(cx).is_pending())).await
}

/// Whether the Device peer has received nothing: no byte of any frame is
/// waiting on the Engine's side of the pipe. One read is polled and reports
/// no progress when the pipe is empty; nothing is consumed either way.
fn nothing_received(peer: &mut tokio::io::DuplexStream) -> bool {
    let mut byte = [0; 1];
    let mut read = tokio::io::ReadBuf::new(&mut byte);
    std::pin::Pin::new(peer)
        .poll_read(&mut std::task::Context::from_waker(std::task::Waker::noop()), &mut read)
        .is_pending()
}

#[tokio::test]
async fn an_abandoned_command_does_not_block_later_correlated_replies() {
    timeout(BUDGET, async {
        let mut fixture = Fixture::start().await;
        let abandoned = fixture.submit("first").await;
        let first = read_request(&mut fixture.peer).await;
        assert_eq!(first["request_id"], "first");
        drop(abandoned);
        let next = fixture.submit("second").await;
        let second = read_request(&mut fixture.peer).await;
        assert_eq!(second["request_id"], "second");
        write_reply(&mut fixture.peer, &stat_reply(&second)).await;
        assert!(next.await.unwrap().is_ok());
        write_reply(&mut fixture.peer, &stat_reply(&first)).await;
        let reused = fixture.submit("third").await;
        let third = read_request(&mut fixture.peer).await;
        write_reply(&mut fixture.peer, &stat_reply(&third)).await;
        assert!(reused.await.unwrap().is_ok());
        fixture.stop.send_replace(true);
        fixture.worker.await.unwrap();
    }).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn each_command_keeps_its_original_deadline() {
    let mut fixture = Fixture::start().await;
    fixture.accept_nothing();
    let earlier = fixture.submit("earlier").await;
    fixture.reached_first_byte().await;
    tokio::time::advance(Duration::from_secs(8)).await;
    let later = fixture.submit("later").await;
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(earlier.await.unwrap().err(), Some(known("REQUEST_EXPIRED")));
    fixture.accept_frames();
    let sent = read_request(&mut fixture.peer).await;
    assert_eq!(sent["request_id"], "later");
    tokio::time::advance(Duration::from_secs(8)).await;
    assert_eq!(later.await.unwrap().err(), Some(uncertain("RESULT_UNKNOWN")));
    write_reply(&mut fixture.peer, &stat_reply(&sent)).await;
    fixture.stop.send_replace(true);
    fixture.worker.await.unwrap();
}

/// "关闭前是否已经发出须如实分类" — a request that has written nothing when
/// the channel closes is reported as never sent, and the channel still ends.
///
/// The request under test is taken by the production request loop and stops
/// at its first byte, because the pipe's writing end is told to accept
/// nothing; the close signal arrives only once that point is known to have
/// been reached, so the request is one that has written nothing and is
/// neither still in the queue nor already sent. The verdict is read from the
/// caller's receipt and the channel loop is awaited to the end.
#[tokio::test]
async fn a_request_that_has_written_nothing_when_the_channel_closes_is_reported_never_sent() {
    timeout(BUDGET, async {
        let fixture = Fixture::start().await;
        fixture.accept_nothing();
        let receipt = fixture.submit("closing-unsent").await;
        let mut receipt = Box::pin(receipt);
        fixture.reached_first_byte().await;
        assert!(still_pending(receipt.as_mut()).await, "the request waits at its first byte");

        fixture.stop.send_replace(true);
        let Err(error) = receipt.await.expect("the channel reports the unsent request") else {
            panic!("a request the Device never received has no result");
        };
        assert_eq!(
            error,
            unavailable(),
            "a request that wrote nothing before the close is reported as not sent, not as unknown"
        );
        assert_eq!(error.dispatch_stage, DispatchStage::NotSent);
        assert_eq!(error.result_certainty, Certainty::NotExecuted);
        // Closing ends the channel whatever the request had written.
        fixture.worker.await.unwrap();
    })
    .await
    .expect("the unsent request settles inside the budget");
}

/// "超时、断开或协议失效的通道不得供后续请求复用" and the other half of the
/// sentence above: a command that was already sent when the channel closes is
/// still reported unknown. It guards the close classification against being
/// widened from "nothing written" to "every request".
#[tokio::test]
async fn a_request_that_was_sent_when_the_channel_closes_is_still_reported_unknown() {
    timeout(BUDGET, async {
        let fixture = Fixture::start().await;
        let receipt = fixture.submit("closing-sent").await;
        let mut peer = fixture.peer;
        let request = read_request(&mut peer).await;
        assert_eq!(request["request_id"], "closing-sent", "the command is on its way to the Device");

        fixture.stop.send_replace(true);
        let Err(error) = receipt.await.expect("the channel reports the sent request") else {
            panic!("a sent command without its reply is not a success");
        };
        assert_eq!(error, uncertain("RESULT_UNKNOWN"), "a sent command keeps its unknown verdict on close");
        assert_eq!(error.dispatch_stage, DispatchStage::Sent);
        assert_eq!(error.result_certainty, Certainty::Unknown);
        fixture.worker.await.unwrap();
    })
    .await
    .expect("the sent request settles inside the budget");
}

/// "排队、发送和接收必须共用本次请求的单调累计超时预算" — the budget may
/// end while the request is stopped at its first byte. Nothing has reached
/// the Device, so the request is reported as never sent, the channel stays
/// sound and goes on serving, and no route is left behind under the request's
/// id: the same id can be sent again and answered.
///
/// What separates this from a request that was sent: the first byte. A frame
/// whose first byte has not been written cannot have been received, so no
/// later reply could ever be paired with it; one that has is committed, and
/// the Device may hold the whole frame already.
#[tokio::test(start_paused = true)]
async fn a_budget_that_ends_before_the_first_byte_reports_the_request_as_never_sent() {
    let mut fixture = Fixture::start().await;
    fixture.accept_nothing();
    let receipt = fixture.submit("stopped-stat").await;
    let mut receipt = Box::pin(receipt);
    fixture.reached_first_byte().await;
    assert!(still_pending(receipt.as_mut()).await, "the request waits at its first byte");
    let deadline = tokio::time::Instant::now() + IO_DEADLINE;

    // One tick before its deadline the request is still waiting.
    tokio::time::advance(deadline - tokio::time::Instant::now() - Duration::from_millis(1)).await;
    assert!(
        still_pending(receipt.as_mut()).await,
        "one tick before its deadline the request is still waiting at its first byte"
    );

    // At its deadline the request has written nothing: it is never sent.
    tokio::time::advance(Duration::from_millis(1)).await;
    let Err(error) = receipt.await.expect("the channel reports the expired request") else {
        panic!("a request that never reached the Device has no result");
    };
    assert_eq!(
        error,
        known("REQUEST_EXPIRED"),
        "a request whose budget ended before its first byte is reported as not sent"
    );
    assert_eq!(error.dispatch_stage, DispatchStage::NotSent);
    assert_eq!(error.result_certainty, Certainty::NotExecuted);
    assert!(nothing_received(&mut fixture.peer), "the Device received nothing of the request");

    // The channel is still sound: the same id goes through, is received and
    // is answered. A route left behind would refuse the id as a conflict and
    // end the channel here.
    fixture.accept_frames();
    let again = fixture.submit("stopped-stat").await;
    let mut peer = fixture.peer;
    let request = read_request(&mut peer).await;
    assert_eq!(request["request_id"], "stopped-stat", "the same id is sent again on the sound channel");
    write_reply(&mut peer, &stat_reply(&request)).await;
    assert!(again.await.expect("the channel is still serving").is_ok());
    fixture.stop.send_replace(true);
    fixture.worker.await.unwrap();
}

/// "设备子进程在关闭预算内未退出时明确报告关闭未完成，不伪称已关闭" —
/// the close budget expiring is reported as unconfirmed, and the child is
/// taken back rather than left running.
#[cfg(unix)]
#[tokio::test]
async fn a_close_whose_budget_expires_is_reported_unconfirmed_and_takes_the_child_back() {
    if std::env::var_os(FIXTURE_CHILD).is_some() {
        use std::io::Write;
        std::io::stderr().write_all(b"R").unwrap();
        std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink()).unwrap();
        loop {
            std::thread::park();
        }
    }
    timeout(BUDGET, async {
        let (mut child, input, output) = fixture_child();
        let mut ready = child.stderr.take().unwrap();
        assert_eq!(ready.read_u8().await.unwrap(), b'R');
        let pid = rustix::process::Pid::from_raw(i32::try_from(child.id().unwrap()).unwrap()).unwrap();
        let (_requests, queue) = mpsc::unbounded_channel::<Request>();
        let (_observations, observation_queue) = mpsc::unbounded_channel();
        let (stop, stopping) = watch::channel(false);
        let live = Arc::new(AtomicBool::new(true));
        // Mirror LocalRuntime::close over the production channel and real child.
        stop.send_replace(true);
        let started = tokio::time::Instant::now();
        let input = Arc::new(Mutex::new(DeviceInput(Some(input))));
        let log = Arc::new(ProcessLog::open(None, "fixture").unwrap());
        let result = channel(child, input, output, queue, observation_queue, stopping,
            live.clone(), FRAME_LIMIT, Arc::new(Router::default()), log).await;

        assert!(started.elapsed() >= CLOSE_DEADLINE, "the child stays alive through the close budget");
        assert_eq!(result, Err(CLOSE_FAILED), "a close that outlived its budget is reported unconfirmed");
        assert!(!live.load(Ordering::Acquire), "the channel is no longer live");
        assert_eq!(rustix::process::test_kill_process(pid), Err(rustix::io::Errno::SRCH),
            "the device child was reaped");
    })
    .await
    .expect("the unconfirmed close settles inside its budget");
}

/// The close-budget fixture's child: this test binary's helper branch, over
/// real pipes. Once in the helper branch the child drains stdin to EOF and
/// then ignores it until it is killed, like a Device that no longer answers.
///
/// The child's stdout is not a clean frame stream: the test harness prints
/// its own banner before the helper branch runs. That is deliberate. The
/// channel's reply reader task may therefore fail framing on that banner;
/// the channel loop still leaves on `stop`, which it polls first and which
/// was raised before the task's first poll. Every assertion below reads the
/// channel's own result, the live flag, the gate and the child's liveness,
/// never the reply reader.
#[cfg(unix)]
fn fixture_child() -> (Child, ChildStdin, ChildStdout) {
    let (_, module) = module_path!().split_once("::").unwrap();
    let test = format!("{module}::a_close_whose_budget_expires_is_reported_unconfirmed_and_takes_the_child_back");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &test, "--nocapture", "--test-threads=1"])
        .env(FIXTURE_CHILD, "ignore-eof")
        .env_remove("RUST_TEST_THREADS")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn the fixture child");
    let input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    (child, input, output)
}

/// The Engine's writing end of the in-memory pipe, able to accept nothing for
/// as long as a test needs. While stalled, a write reports no progress and
/// wakes nobody, so a frame stops before its first byte — the shape of a
/// Device pipe that has no room — until the request's own budget or the close
/// signal ends the wait; the waiting write is then dropped by the channel,
/// never resumed. The reply direction is not affected.
struct Stalleable {
    inner: tokio::io::WriteHalf<tokio::io::DuplexStream>,
    stalled: Arc<AtomicBool>,
    /// Set by the first write attempt made while stalled: the evidence that
    /// the request loop has taken a request and reached its first byte.
    reached: Arc<AtomicBool>,
    writer_waker: Arc<std::sync::Mutex<Option<std::task::Waker>>>,
}

impl AsyncWrite for Stalleable {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.stalled.load(Ordering::Acquire) {
            *self.writer_waker.lock().unwrap() = Some(cx.waker().clone());
            self.reached.store(true, Ordering::Release);
            return std::task::Poll::Pending;
        }
        std::pin::Pin::new(&mut self.get_mut().inner).poll_write(cx, bytes)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// The production `LocalRuntime` over an in-memory framed channel. The struct
/// literal is the same synthetic binding the other Local fixtures use; the
/// gate, the request queue and the stop flag are the real ones.
struct Fixture {
    runtime: Arc<LocalRuntime>,
    /// The same stop flag the production `LocalRuntime::close` raises.
    stop: watch::Sender<bool>,
    peer: tokio::io::DuplexStream,
    stalled: Arc<AtomicBool>,
    reached: Arc<AtomicBool>,
    writer_waker: Arc<std::sync::Mutex<Option<std::task::Waker>>>,
    worker: tokio::task::JoinHandle<()>,
}

impl Fixture {
    async fn start() -> Self {
            let settings = crate::config::LocalRuntimeSettings {
                    operations: ["file.stat"].into_iter().map(str::to_owned).collect(),
            profile_dir: PathBuf::from(ROOT),
            // This fixture never starts a Device process, so the host-named executable is never read.
            device_executable: PathBuf::from("/fixture/not-started-by-this-fixture"),

            read_roots: vec![PathBuf::from(ROOT)],
            write_roots: vec![PathBuf::from(ROOT)],
            deny_roots: vec![],
            allow_unsandboxed: false,
        };
        let scope = OnceLock::from(HostScope::new(&settings, DeviceOs::Posix).unwrap());
        let (requests, mut queue) = mpsc::unbounded_channel();
        let (observations, _observation_queue) = mpsc::unbounded_channel();
        let (stop, stopping) = watch::channel(false);
        let runtime = Arc::new(LocalRuntime {
            device_id: Arc::from(DEVICE),
            directories: Default::default(),
            runtime_instance_id: Arc::from(INSTANCE),
            os: DeviceOs::Posix,

            runtime_version: String::new(),
            arch: String::new(),
            sandbox: String::new(),
            sandbox_reason: String::new(),
            shell: None,
            shell_syntax: None,
            allow_unsandboxed: false,
            file_stat_hash: false,
            file_create_new: false,
            file_append: false,
            max_frame_bytes: FRAME_LIMIT,
            max_file_bytes: FILE_LIMIT,
            max_file_write_bytes: FILE_LIMIT,
            scope,
            live: Arc::new(AtomicBool::new(true)),
            requests,
            observations,
            exec_control: super::fixture_exec_control(),
            stop: stop.clone(),
            task: Mutex::new(None),
        });
        let (engine, peer) = tokio::io::duplex(FRAME_LIMIT);
        let (mut engine_output, engine_input) = split(engine);
        let stalled = Arc::new(AtomicBool::new(false));
        let reached = Arc::new(AtomicBool::new(false));
        let writer_waker = Arc::new(std::sync::Mutex::new(None));
        let writer = Mutex::new(Stalleable {
            inner: engine_input,
            stalled: Arc::clone(&stalled),
            reached: Arc::clone(&reached),
            writer_waker: Arc::clone(&writer_waker),
        });
        // The production channel loop, minus the child: request loop, reply
        // reader and the stop signal, with the same `biased` stop priority.
        let worker = tokio::spawn(async move {
            let routes = Router::default();
            let reader =
                process_observation::read_replies(&mut engine_output, FRAME_LIMIT, &routes);
            tokio::pin!(reader);
            let serving = async {
                let mut stopping = stopping;
                let mut receipts = tokio::task::JoinSet::new();
                loop {
                    let request = tokio::select! {
                        biased;
                        _ = stopping.changed() => break,
                        _ = routes.failed.notified() => break,
                        _ = receipts.join_next(), if !receipts.is_empty() => continue,
                        value = queue.recv() => value,
                    };
                    let Some(request) = request else { break };
                    match write_request(&writer, &routes, request, &mut stopping).await {
                        Ok(Some(receipt)) => { receipts.spawn(receipt.deliver(stopping.clone())); }
                        Ok(None) => (),
                        Err(()) => break,
                    }
                }
                routes.transport_closed();
                while receipts.join_next().await.is_some() {}
            };
            tokio::pin!(serving);
            tokio::select! { () = &mut serving => (), _ = &mut reader => serving.await }
        });
        Self {
            runtime,
            stop,
            peer,
            stalled,
            reached,
            writer_waker,
            worker,
        }
    }

    /// The pipe accepts nothing from now on: every frame stops at its first
    /// byte until the channel gives up on it.
    fn accept_nothing(&self) {
        self.stalled.store(true, Ordering::Release);
    }

    /// The pipe accepts frames again. A frame that was already given up on
    /// stays given up on: nothing of it was written, so nothing of it is
    /// resumed.
    fn accept_frames(&self) {
        self.stalled.store(false, Ordering::Release);
        if let Some(waker) = self.writer_waker.lock().unwrap().take() {
            waker.wake();
        }
    }

    /// Wait until the request loop has taken a request and brought it to its
    /// first byte. On this single-threaded runtime one yield lets the loop
    /// run from the queue up to the write it is stalled on, with no await in
    /// between; the bound only turns a loop that never gets there into a
    /// failure instead of a hang.
    async fn reached_first_byte(&self) {
        for _ in 0..1_000 {
            if self.reached.load(Ordering::Acquire) {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("the request loop never brought a request to its first byte");
    }

    /// One ordinary command through the production `reserve` and `submit`:
    /// it waits for the caller's slot the way a real caller does and returns
    /// the reply the caller would await.
    async fn submit(&self, id: &str) -> process_observation::CommandReceipt {
        let slot = self.runtime.reserve().await.expect("the command slot is free");
        self.runtime
            .submit(
                slot,
                &fixture_identity(),
                id,
                "file.stat",
                stat_params(),
                None,
                None,
            )
            .expect("the runtime accepts the request")
    }
}
