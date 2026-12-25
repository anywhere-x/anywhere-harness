//! Per-Run, best-effort compaction diagnostics. Only counters, fixed codes and
//! opaque correlation tags cross the boundary to the process log.
use crate::run_state::RunIdentity;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use tokio::{sync::mpsc, time::Instant};

struct Trace {
    session: String,
    operation: String,
    started: Instant,
    attempt: u64,
}

tokio::task_local! {
    static LOG: (mpsc::Sender<String>, RefCell<Option<Trace>>);
}

pub fn scope<F: Future>(sender: mpsc::Sender<String>, run: F) -> impl Future<Output = F::Output> {
    LOG.scope((sender, RefCell::new(None)), run)
}

pub(crate) struct Guard {
    finished: bool,
}

impl Guard {
    pub(crate) fn finish(mut self, stage: &'static str, fields: Value) {
        self.finished = true;
        event(stage, fields);
    }
}

pub(crate) fn begin(run: &RunIdentity, operation: &str) -> Guard {
    let _ = LOG.try_with(|(_, current)| {
        let tag = |s: &str| format!("{:x}", Sha256::digest(s.as_bytes()))[..16].to_owned();
        *current.borrow_mut() = Some(Trace {
            session: tag(&run.session_id),
            operation: tag(operation),
            started: Instant::now(),
            attempt: 0,
        });
    });
    Guard { finished: false }
}

impl Drop for Guard {
    fn drop(&mut self) {
        if !self.finished {
            event("exited_early", json!({}));
        }
        let _ = LOG.try_with(|(_, current)| {
            current.borrow_mut().take();
        });
    }
}

pub(crate) fn attempt(number: u64) {
    let _ = LOG.try_with(|(_, current)| {
        if let Some(trace) = current.borrow_mut().as_mut() {
            trace.attempt = number;
        }
    });
}

pub(crate) fn event(stage: &'static str, mut fields: Value) {
    let _ = LOG.try_with(|(sender, current)| {
        let current = current.borrow();
        let Some(trace) = current.as_ref() else {
            return;
        };
        fields["session"] = json!(trace.session);
        fields["operation"] = json!(trace.operation);
        fields["elapsed_ms"] = json!(trace.started.elapsed().as_millis());
        fields["attempt"] = json!(trace.attempt);
        fields["stage"] = json!(stage);
        // A stalled log consumer must never stall lease renewal or a model stream.
        let _ = sender.try_send(format!("compaction_diag {fields}"));
    });
}

pub(crate) fn response(status: u16) {
    if LOG
        .try_with(|(_, current)| current.borrow().is_some())
        .unwrap_or(false)
    {
        event("response", json!({"status": status}));
    }
}
