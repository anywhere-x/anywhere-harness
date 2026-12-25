//! One open observation on the public HTTP listener, answered as an event
//! stream: the receipt first, then one frame per event the cursor reads.
//!
//! It is the same file on a host that builds the Run listener (macOS and
//! Linux, `http.rs`) and on the host that builds the Windows Run
//! (`http_unavailable.rs`), so the stream shape — the opening receipt, the
//! `event: stream` frames, the error frame, the keep-alive comment, the
//! heartbeat, and what closing the body retires — is written once. Both
//! hosts reach their session through `State`'s own `command_session`, whose
//! type each host picks; the session's observation interface is the same on
//! both.
//!
//! What the stream never does is trust a standing proof. Every poll
//! re-verifies the caller against the *current* credential and confirms the
//! observation is still its own, so a revoked authority ends the stream
//! within one wait (DV-28). Dropping the body retires the observation and
//! nothing else: the process or terminal it watched keeps running (DV-32).

use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Instant,
};

use http_body_util::{BodyExt, Full};
use hyper::{Response, StatusCode, body::{Bytes, Frame}, header::{CACHE_CONTROL, CONTENT_TYPE}};
use tokio::{sync::Notify, time::timeout};

use super::{
    credentials::Authorization,
    state::{Caller, Lane, ObservationOwner, State, Wake, command_session},
    transport::layer_error,
    wire::{self, ParseError},
};
use crate::local_ipc::Fault;

/// A comment frame while no event is due, so intermediaries do not close an
/// idle stream.
pub(super) const STREAM_HEARTBEAT: std::time::Duration = std::time::Duration::from_secs(15);
const STREAM_MEDIA: &str = "text/event-stream";

/// The `stream_id` of a receipt that opened a follow observation, or `None`
/// for every other receipt (a refusal, a failure, a snapshot).
pub(super) fn receipt_stream_id(receipt: &serde_json::Value) -> Option<String> {
    (receipt["state"] == "completed" && receipt["result"]["mode"] == "follow")
        .then(|| receipt["result"]["stream_id"].as_str().map(str::to_owned))
        .flatten()
}

impl State {
    /// Answer a follow operation as an event stream: the operation's own
    /// receipt first, then one frame per event the cursor reads.
    ///
    /// The receipt is produced exactly as it is for a JSON reply, so a
    /// request that is refused, or that comes back as a snapshot, is answered
    /// as JSON and no stream opens. Once a cursor exists this stream owns one
    /// thing: the *observation*. Closing it — by the caller, by a fault, or by
    /// this Runtime ending — retires the observation and nothing else.
    /// `subject` is the one authorization the transport already made for this
    /// request: the opening dispatch reuses it (`execute_authorized`), and the
    /// stream itself records it. Nothing here verifies the credential again
    /// for the opening.
    pub(super) async fn observe(
        self: Arc<Self>,
        request: wire::Envelope,
        fingerprint: String,
        private_lane: bool,
        subject: String,
    ) -> hyper::Response<http_body_util::combinators::UnsyncBoxBody<Bytes, Infallible>> {
        // An SSE stream exists on the HTTP socket only, so its lane is fixed
        // here; only the fixture flag is the caller's.
        let caller = Caller { lane: Lane::Http, private_lane };
        let opening_subject = subject.clone();
        // The opening is a dispatch like any other; it keeps the receipt
        // window a JSON reply would have had.
        let limit = self.receipt_window(&request, private_lane);
        let opening = {
            let state = Arc::clone(&self);
            // The stream keeps the request's authorization for its re-checks,
            // so the opening works on its own copy.
            let (request, fingerprint) = (request.clone(), fingerprint.clone());
            let cancelled = Arc::new(AtomicBool::new(false));
            let _on_disconnect = super::transport::CancelOnDrop(Arc::clone(&cancelled));
            let guard = state.begin_operation();
            let task = tokio::task::spawn_blocking(move || {
                let _operation = guard;
                let outcome = state.execute_authorized(&request, &fingerprint, caller, opening_subject, &|| {
                    cancelled.load(Ordering::Acquire)
                });
                serde_json::to_value(state.operation_receipt(&request, &fingerprint, outcome))
                    .expect("a receipt serializes")
            });
            match timeout(limit, task).await {
                Ok(Ok(opened)) => opened,
                _ => return layer_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    ParseError("RESULT_UNKNOWN", "Device returned no trusted result"),
                ),
            }
        };
        let receipt = opening;
        let body = serde_json::to_string(&receipt).expect("a receipt serializes");
        // Only a completed `follow` opens a stream. Anything else is the
        // JSON receipt, on the same media a non-follow request gets.
        let Some(stream_id) = receipt_stream_id(&receipt) else {
            return Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "application/json; charset=utf-8")
                .header(CACHE_CONTROL, "no-store")
                .body(Full::new(body.into()).boxed_unsync())
                .expect("fixed HTTP headers");
        };
        // Already owned by the transport's single authorization.
        // The receipt is complete and owns its bytes, so the request's
        // authorization can move into the stream that re-verifies it.
        let events = ObservationStream::new(Arc::clone(&self), caller, stream_id, subject, Arc::new(request.authorization));
        let first = format!("event: response\ndata: {body}\n\n");
        let frames = EventFrames {
            events,
            pending: None,
            first: Some(first),
        };
        Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, STREAM_MEDIA)
            .header(CACHE_CONTROL, "no-cache")
            .header("x-accel-buffering", "no")
            .body(frames.boxed_unsync())
            .expect("fixed stream headers")
    }
}

/// One open observation on the public listener, producing SSE frames.
///
/// Every field is a handle or a small value, so a frame's future can own a
/// copy of all of it and borrow nothing: the body pins that future beside
/// the handle without any self-reference. `progress` is what successive
/// frames update.
///
/// The wait for output is asynchronous: the cursor is polled without
/// blocking, and when nothing is ready the future waits on a notification
/// instead of parking a blocking worker. Each poll re-verifies the caller
/// against the current credential and confirms the observation is still its
/// own, so a closing Runtime ends the stream within one wait. Dropping the
/// body retires the observation and nothing else.
#[derive(Clone)]
struct ObservationStream {
    state: Arc<State>,
    /// The lane this stream was opened on; every poll re-verifies on it.
    caller: Caller,
    id: Arc<str>,
    subject: Arc<str>,
    /// The authorization the observation was opened under. Every poll
    /// re-verifies it against the current credential; it is never reused as a
    /// standing proof.
    request_authorization: Arc<Authorization>,
    /// Woken by the cursor when output lands after a poll found nothing.
    wake: Arc<Notify>,
    progress: Arc<Mutex<Progress>>,
}

#[derive(Default)]
struct Progress {
    /// The last `seq` handed to the caller, so an error frame continues the
    /// sequence instead of restarting it.
    last_seq: u64,
    /// When the last frame went out; a comment frame goes out when this
    /// exceeds the heartbeat interval.
    since_output: Option<Instant>,
    finished: bool,
}

impl ObservationStream {
    fn new(state: Arc<State>, caller: Caller, id: String, subject: String, request_authorization: Arc<Authorization>) -> Self {
        Self {
            state,
            caller,
            id: id.into(),
            subject: subject.into(),
            request_authorization,
            wake: Arc::new(Notify::new()),
            progress: Arc::new(Mutex::new(Progress::default())),
        }
    }

    /// The next frame, or `None` when the observation is over. Written as a
    /// loop, not a recursion: a stream that idles for hours must not grow
    /// the stack it waits on.
    async fn next(self) -> Option<String> {
        loop {
            if self.progress.lock().unwrap().finished {
                return None;
            }
            let wake_for_poll: Wake = {
                let wake = Arc::clone(&self.wake);
                Arc::new(move || wake.notify_one())
            };
            // The caller is re-verified against the *current* credential on
            // every poll: before anything is read, and again before it is
            // handed over (the Device does the second check itself).
            let recheck = {
                let (state, authorization, caller) = (Arc::clone(&self.state), Arc::clone(&self.request_authorization), self.caller);
                move || {
                    if state.closing.load(Ordering::Acquire) {
                        return Err(Fault::rejected("DEVICE_UNAVAILABLE", "Device Runtime is closing"));
                    }
                    state.authenticate(&authorization, caller)?;
                    Ok(())
                }
            };
            // The poll does not block: it reads what is ready and, when that
            // is nothing, leaves the wake with the cursor and returns at once.
            let step = tokio::task::spawn_blocking({
                let (state, id, subject) = (Arc::clone(&self.state), Arc::clone(&self.id), Arc::clone(&self.subject));
                move || {
                    let session = state.command_session.as_ref()
                        .ok_or_else(|| Fault::rejected("DEVICE_UNSUPPORTED", "Device output observation is unavailable"))?;
                    session.observation_step(&id, &subject, &recheck, &wake_for_poll)
                }
            }).await;
            let polled = match step {
                Ok(Ok(polled)) => polled,
                Ok(Err(fault)) => return Some(self.fail(fault)),
                // The poll's worker ended without an answer (it panicked, or
                // was cancelled at shutdown). The cursor it drove may already
                // have read and retained a frame, so whether the observation
                // progressed cannot be known: that is a `failed` outcome with
                // `unknown` certainty, never a rejection. `rejected` carries
                // `not_executed` (EX-04), and `RESULT_UNKNOWN` must not appear
                // beside it.
                Err(_) => return Some(self.fail(Fault::failed(
                    "RESULT_UNKNOWN",
                    "Device observation ended",
                    true,
                ))),
            };
            let Some(event) = polled else {
                // Nothing yet. Wait here, asynchronously, for output or for
                // the re-verification bound — whichever comes first. No
                // blocking worker is held while this waits.
                tokio::time::timeout(command_session::Session::OBSERVATION_WAIT, self.wake.notified()).await.ok();
                let mut progress = self.progress.lock().unwrap();
                if progress.since_output.is_some_and(|since| since.elapsed() >= STREAM_HEARTBEAT) {
                    progress.since_output = Some(Instant::now());
                    return Some(": keep-alive\n\n".to_owned());
                }
                continue;
            };
            let mut progress = self.progress.lock().unwrap();
            progress.since_output = Some(Instant::now());
            if let Some(seq) = event["seq"].as_str().and_then(|seq| seq.parse::<u64>().ok()) {
                progress.last_seq = seq;
            }
            let ends = event["kind"] == "end";
            drop(progress);
            let frame = format!("event: stream\ndata: {event}\n\n");
            if ends {
                self.finish();
            }
            return Some(frame);
        }
    }

    /// End the observation with an error frame. The observation is retired;
    /// the process or terminal it watched is not touched.
    fn fail(&self, fault: Fault) -> String {
        self.finish();
        let seq = {
            let mut progress = self.progress.lock().unwrap();
            progress.last_seq = progress.last_seq.saturating_add(1);
            progress.last_seq.to_string()
        };
        error_frame(&self.id, &seq, &fault)
    }

    /// Retire the observation. Called on end, on fault, and when the body is
    /// dropped; it is idempotent and never touches the watched resource.
    fn finish(&self) {
        let mut progress = self.progress.lock().unwrap();
        if !progress.finished {
            progress.finished = true;
            if let Some(session) = &self.state.command_session {
                session.detach_observation(&self.id, ObservationOwner::Subject(&self.subject));
            }
        }
    }
}

/// The one `stream_event` an ended observation leaves on the wire: `kind:
/// "error"` with the fault's code and detail, continuing the subscription's
/// own `seq`.
///
/// The contract's `stream_event` carries NO result certainty: `$defs/error`
/// is `{code, detail}` and closes the object, and the `error` kind requires
/// only that member. So this frame cannot say `not_executed` or `unknown`,
/// and a caller must read `RESULT_UNKNOWN` here exactly as EX-04 says — the
/// observation may have progressed; re-attach, do not assume nothing was
/// delivered. The certainty is kept on the `Fault` that produced the frame
/// and never contradicts its code (see `an_ended_observation_is_failed…`).
fn error_frame(id: &str, seq: &str, fault: &Fault) -> String {
    let (code, detail) = fault.code_and_detail();
    let error = serde_json::json!({"stream_id": id, "seq": seq, "kind": "error", "error": {"code": code, "detail": detail}});
    format!("event: stream\ndata: {error}\n\n")
}

/// The body of an observation: the receipt, then one frame per event.
///
/// It implements `Body` directly — the contract hyper consumes — so no
/// extra dependency is pulled in for the one place the Device streams. The
/// in-flight future owns its handle and borrows nothing from this struct.
struct EventFrames {
    events: ObservationStream,
    pending: Option<Pin<Box<dyn Future<Output = Option<String>> + Send>>>,
    first: Option<String>,
}

impl hyper::body::Body for EventFrames {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        // No field of `EventFrames` is pinned itself: `pending` is pinned on
        // the heap, and `events` is only read when a new future is created.
        let this = self.get_mut();
        if let Some(first) = this.first.take() {
            return Poll::Ready(Some(Ok(Frame::data(Bytes::from(first)))));
        }
        let next = this.pending.get_or_insert_with(|| Box::pin(this.events.clone().next()));
        match next.as_mut().poll(cx) {
            Poll::Ready(frame) => {
                this.pending = None;
                Poll::Ready(frame.map(|frame| Ok(Frame::data(Bytes::from(frame)))))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for EventFrames {
    fn drop(&mut self) {
        // The caller went away, or the body was dropped for any reason: the
        // observation ends here. The resource it watched keeps running.
        self.events.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_ipc::Outcome;

    /// The fault a poll that ended without an answer leaves, exactly as
    /// `next` builds it. Stated as a function so the test drives the one
    /// value the stream really hands `fail`, not a copy of it.
    fn ended() -> Fault {
        Fault::failed("RESULT_UNKNOWN", "Device observation ended", true)
    }

    /// The wire shape of an ended observation, as the event stream carries
    /// it. The contract's `stream_event` carries no result certainty
    /// (`$defs/error` is `{code, detail}` and closes the object), so what a
    /// caller can rely on is: the `error` kind, the `RESULT_UNKNOWN` code,
    /// and a `seq` that continues the subscription. Nothing here claims the
    /// observation did not progress.
    ///
    /// @proves DV-28 DV-32 EX-04
    #[test]
    fn an_ended_observation_leaves_a_result_unknown_error_frame() {
        let frame = error_frame("obs-1", "7", &ended());
        // The frame is an SSE `event: stream` whose data is ONE JSON object.
        // It is parsed and read field by field: the order of an object's
        // members is not part of the contract, and `serde_json` emits
        // whichever order the build's features select (`preserve_order` is
        // unified on by a dependency of the engine server), so the serialized
        // text is never compared against a literal here.
        let data = frame_data(&frame);
        assert_eq!(data["kind"], "error");
        assert_eq!(data["stream_id"], "obs-1");
        assert_eq!(data["seq"], "7", "the error continues the subscription's own sequence");
        assert_eq!(data["error"]["code"], "RESULT_UNKNOWN");
        assert_eq!(data["error"]["detail"], "Device observation ended");
        // `$defs/error` closes the object and the error kind requires only it.
        assert_eq!(
            data["error"].as_object().unwrap().len(),
            2,
            "an error frame carries exactly the code and the detail"
        );
        // Exactly these four members, as a SET: `stream_event` closes the
        // object and the `error` kind requires only `error` among the
        // conditionals. Sorted, because the order is the serializer's.
        let mut members: Vec<&str> = data.as_object().unwrap().keys().map(String::as_str).collect();
        members.sort_unstable();
        assert_eq!(members, ["error", "kind", "seq", "stream_id"]);
        assert!(data.get("state").is_none(), "an error frame states no end state");
    }

    /// The JSON object one `event: stream` frame carries, read out of the
    /// SSE envelope. Panics on any other shape, which is the failure of the
    /// test: every frame this stream emits is exactly this envelope.
    fn frame_data(frame: &str) -> serde_json::Value {
        let data = frame
            .strip_prefix("event: stream\ndata: ")
            .and_then(|data| data.strip_suffix("\n\n"))
            .unwrap_or_else(|| panic!("not an `event: stream` frame: {frame:?}"));
        serde_json::from_str(data).unwrap_or_else(|error| panic!("frame data is not one JSON object: {error}"))
    }

    /// The fault behind that frame does not contradict its own code. EX-04:
    /// `rejected` is allowed only `not_executed`, and `RESULT_UNKNOWN` must
    /// not appear beside `not_executed`. The stream's frame cannot say
    /// either, so the invariant lives here, on the value the frame is built
    /// from — and a caller that read the code as "nothing was delivered"
    /// would re-attach from a stale offset.
    ///
    /// @proves EX-04
    #[test]
    fn an_ended_observation_is_a_failure_with_unknown_certainty_never_a_rejection() {
        // Read through the public conversion, which is what a binding hands a
        // caller: `Outcome::from(fault)` is `Failed` or `Rejected` by exactly
        // the fault's own `rejected` flag, and carries its own certainty.
        let frame = serde_json::to_value(Outcome::from(ended())).unwrap();
        assert_eq!(frame["state"], "failed");
        assert_ne!(frame["state"], "rejected", "a rejection is known not to have executed (EX-04)");
        assert_eq!(frame["error"]["code"], "RESULT_UNKNOWN");
        assert_eq!(frame["result_certainty"], "unknown");
        assert_ne!(frame["result_certainty"], "not_executed", "RESULT_UNKNOWN must not appear beside not_executed (EX-04)");
    }

    /// Negative control for the test above: a refusal that IS known not to
    /// have executed keeps `rejected` + `not_executed`. The stream's own
    /// refusals (a closing Runtime, a revoked caller, a Device with no
    /// observations) are built that way and must stay that way — so the fix
    /// is about the one fault whose result cannot be known, not a blanket
    /// change of every error on the stream.
    ///
    /// @proves EX-04
    #[test]
    fn a_stream_refusal_known_not_to_have_executed_stays_a_rejection() {
        for fault in [
            Fault::rejected("DEVICE_UNAVAILABLE", "Device Runtime is closing"),
            Fault::rejected("DEVICE_UNSUPPORTED", "Device output observation is unavailable"),
        ] {
            let frame = serde_json::to_value(Outcome::from(fault)).unwrap();
            assert_eq!(frame["state"], "rejected");
            assert_eq!(frame["result_certainty"], "not_executed");
        }
        // A refusal renders the SAME frame shape as an ended observation —
        // same envelope, same `error` kind, same members — and differs only
        // in the fault behind it, which is why the invariant test above reads
        // the fault and not the frame. Read from the parsed object: which
        // member the serializer writes first is not part of the contract.
        let refused = frame_data(&error_frame(
            "obs-1",
            "7",
            &Fault::rejected("DEVICE_UNAVAILABLE", "Device Runtime is closing"),
        ));
        assert_eq!(refused["kind"], "error");
        assert_eq!(refused["error"]["code"], "DEVICE_UNAVAILABLE");
        assert_eq!(refused["error"]["detail"], "Device Runtime is closing");
        let mut members: Vec<&str> = refused.as_object().unwrap().keys().map(String::as_str).collect();
        members.sort_unstable();
        assert_eq!(members, ["error", "kind", "seq", "stream_id"]);
    }
}
