use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Wake, Waker};
use std::time::Instant;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HttpWaitKind {
    /// Request dispatch through response headers, including connection setup.
    ResponseHead,
    /// Waiting for more response body bytes.
    ResponseBody,
}

/// A monotonic interval during which the HTTP future was pending. End is the
/// first wake or the next poll/cancellation if no wake was observed. A buffered
/// read that completes on its first poll contributes no interval.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HttpWait {
    pub kind: HttpWaitKind,
    pub start: Instant,
    pub end: Instant,
}

/// The synchronous hook can run while an in-flight operation is being dropped.
/// It should record the sample with bounded work.
pub type HttpWaitHook<'a> = dyn Fn(HttpWait) + Send + Sync + 'a;

pub(super) async fn track<T>(
    kind: HttpWaitKind,
    hook: &HttpWaitHook<'_>,
    work: impl Future<Output = T>,
) -> T {
    let mut work = pin!(work);
    let clock = Arc::new(WakeClock::default());
    let waker = Waker::from(clock.clone());
    let mut wait = PendingWait {
        clock,
        kind,
        hook,
        start: None,
    };
    poll_fn(move |cx| {
        wait.resume(cx.waker());
        let result = work.as_mut().poll(&mut Context::from_waker(&waker));
        if result.is_pending() {
            wait.start = Some(Instant::now());
        }
        result
    })
    .await
}

// Recording the first wake excludes the queue delay between readiness and the
// Runtime's next poll. The clock is allocated only on the instrumented path.
#[derive(Default)]
struct WakeClock(Mutex<WakeState>);

#[derive(Default)]
struct WakeState {
    caller: Option<Waker>,
    first_wake: Option<Instant>,
}

impl Wake for WakeClock {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let now = Instant::now();
        let caller = {
            let mut state = self.0.lock().expect("HTTP wait wake clock");
            state.first_wake.get_or_insert(now);
            state.caller.clone()
        };
        if let Some(caller) = caller {
            caller.wake();
        }
    }
}

struct PendingWait<'a> {
    clock: Arc<WakeClock>,
    kind: HttpWaitKind,
    hook: &'a HttpWaitHook<'a>,
    start: Option<Instant>,
}

impl PendingWait<'_> {
    fn resume(&mut self, caller: &Waker) {
        let now = Instant::now();
        let end = {
            let mut state = self.clock.0.lock().expect("HTTP wait wake clock");
            if state
                .caller
                .as_ref()
                .is_none_or(|old| !old.will_wake(caller))
            {
                state.caller = Some(caller.clone());
            }
            state.first_wake.take().map_or(now, |wake| wake.min(now))
        };
        self.emit(end);
    }

    fn emit(&mut self, end: Instant) {
        if let Some(start) = self.start.take().filter(|start| *start < end) {
            (self.hook)(HttpWait {
                kind: self.kind,
                start,
                end,
            });
        }
    }
}

impl Drop for PendingWait<'_> {
    fn drop(&mut self) {
        let now = Instant::now();
        let end = {
            let mut state = self.clock.0.lock().expect("HTTP wait wake clock");
            // Reqwest may still hold the wrapper Waker. Detach the parent task.
            state.caller = None;
            state.first_wake.take().map_or(now, |wake| wake.min(now))
        };
        self.emit(end);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::future::{pending, ready};
    use std::task::Poll;

    #[test]
    fn ready_io_has_no_interval_and_a_wake_ends_pending_before_the_next_poll() {
        let intervals = Mutex::new(Vec::new());
        let hook = |wait| intervals.lock().unwrap().push(wait);
        let mut context = Context::from_waker(Waker::noop());
        let mut buffered = pin!(track(HttpWaitKind::ResponseBody, &hook, ready(())));
        assert!(buffered.as_mut().poll(&mut context).is_ready());
        assert!(intervals.lock().unwrap().is_empty());

        let ready = Cell::new(false);
        let signal = Cell::new(None);
        let work = poll_fn(|cx| {
            if ready.get() {
                Poll::Ready(())
            } else {
                signal.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        });
        let mut wait = pin!(track(HttpWaitKind::ResponseHead, &hook, work));
        assert!(wait.as_mut().poll(&mut context).is_pending());
        ready.set(true);
        // A wake in the same clock tick contributes no measurable I/O wait.
        let pending_tick = Instant::now();
        while Instant::now() <= pending_tick {
            std::hint::spin_loop();
        }
        let before_wake = Instant::now();
        signal.take().unwrap().wake();
        let after_wake = Instant::now();
        assert!(wait.as_mut().poll(&mut context).is_ready());
        let intervals = intervals.lock().unwrap();
        let [wait] = intervals.as_slice() else {
            panic!("expected one pending interval")
        };
        assert_eq!(wait.kind, HttpWaitKind::ResponseHead);
        assert!(before_wake <= wait.end && wait.end <= after_wake);
        assert!(wait.start < wait.end);
    }

    #[test]
    fn a_synchronous_self_wake_contributes_no_wait() {
        let hook = |_| panic!("a scheduled repoll is not external I/O");
        let mut context = Context::from_waker(Waker::noop());
        let mut polled = false;
        let work = poll_fn(|cx| {
            if std::mem::replace(&mut polled, true) {
                Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        });
        let mut wait = pin!(track(HttpWaitKind::ResponseBody, &hook, work));
        assert!(wait.as_mut().poll(&mut context).is_pending());
        assert!(wait.as_mut().poll(&mut context).is_ready());
    }

    #[test]
    fn dropping_pending_io_closes_its_interval_once() {
        let intervals = Mutex::new(Vec::new());
        let hook = |wait| intervals.lock().unwrap().push(wait);
        let mut context = Context::from_waker(Waker::noop());
        let mut wait = Box::pin(track(HttpWaitKind::ResponseBody, &hook, pending::<()>()));
        assert!(wait.as_mut().poll(&mut context).is_pending());
        assert!(intervals.lock().unwrap().is_empty());
        let pending_tick = Instant::now();
        while Instant::now() <= pending_tick {
            std::hint::spin_loop();
        }
        let before_cancel = Instant::now();
        drop(wait);
        let intervals = intervals.lock().unwrap();
        let [wait] = intervals.as_slice() else {
            panic!("expected one cancelled interval")
        };
        assert!(before_cancel <= wait.end);
    }
}
