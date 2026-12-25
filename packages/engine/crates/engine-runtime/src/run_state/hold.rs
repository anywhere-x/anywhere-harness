//! The ride-along model rows this process still holds (C-05).
//!
//! `RunState` owns the rows. This registry only keeps a handle to that same
//! mutex, keyed by the run, so a stop in this process can read them. A commit
//! copies the rows into its transaction and leaves this buffer in place until
//! that commit lands or the lease is lost. The registry does not keep a second
//! copy of the answer.

use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};
#[cfg(feature = "test-model-commit-pause")]
use std::sync::Weak;
#[cfg(feature = "test-model-commit-pause")]
use tokio::sync::{Notify, oneshot};

use anywhere_engine_store::store::{PartialSource, RunCommitRow, RunRowKind, StopPartialOutput};

use super::RunIdentity;

pub(crate) struct ModelHold {
    pub(crate) rows: Vec<RunCommitRow>,
    pub(crate) step: u64,
    pub(crate) config_seq: Option<NonZeroU64>,
    pub(crate) lease_witness: String,
}

impl ModelHold {
    pub(crate) fn empty() -> Arc<Mutex<Self>> {
        Arc::new(Mutex::new(Self {
            rows: Vec::new(),
            step: 0,
            config_seq: None,
            lease_witness: String::new(),
        }))
    }
}

struct Entry {
    session_id: String,
    agent_id: String,
    run_id: String,
    hold: Arc<Mutex<ModelHold>>,
}

impl Entry {
    fn matches(&self, session_id: &str, agent_id: &str, run_id: &str) -> bool {
        self.session_id == session_id && self.agent_id == agent_id && self.run_id == run_id
    }
}

static REGISTRY: Mutex<Vec<Entry>> = Mutex::new(Vec::new());

pub(crate) fn register(id: &RunIdentity, hold: Arc<Mutex<ModelHold>>) {
    let mut registry = REGISTRY.lock().expect("held model answer");
    registry.retain(|entry| !entry.matches(&id.session_id, &id.agent_id, &id.run_id));
    registry.push(Entry {
        session_id: id.session_id.clone(),
        agent_id: id.agent_id.clone(),
        run_id: id.run_id.clone(),
        hold,
    });
}

/// Drop the rows and the handle. Lease loss, renew failure, process drop and
/// a terminal go through here. A commit that landed clears the same rows only
/// when they are still the list it copied.
pub(crate) fn discard(id: &RunIdentity) {
    let mut registry = REGISTRY.lock().expect("held model answer");
    if let Some(index) = registry
        .iter()
        .position(|entry| entry.matches(&id.session_id, &id.agent_id, &id.run_id))
    {
        let entry = registry.swap_remove(index);
        let mut hold = entry.hold.lock().expect("model hold");
        hold.rows.clear();
        hold.config_seq = None;
    }
}

/// The buffered answer as read, with the row identity needed to drop only
/// this read after the stop commit succeeds (C-02).
pub struct StopPartialRead {
    pub output: StopPartialOutput,
    config_seq: Option<NonZeroU64>,
    identity: Vec<RunCommitRow>,
    session_id: String,
    agent_id: String,
    run_id: String,
}

impl StopPartialRead {
    /// CF-30: the effective configuration sequence that produced this buffered
    /// completed model answer (distinct from active-stop live snapshots).
    pub fn config_seq(&self) -> Option<NonZeroU64> {
        self.config_seq
    }

    /// Drop the rows this read saw. A holder that already replaced them keeps
    /// whatever is there now. The comparison is the whole row list.
    pub fn release_if_unchanged(&self) {
        let registry = REGISTRY.lock().expect("held model answer");
        let Some(entry) = registry
            .iter()
            .find(|entry| entry.matches(&self.session_id, &self.agent_id, &self.run_id))
        else {
            return;
        };
        let mut hold = entry.hold.lock().expect("model hold");
        clear_matching_rows(&mut hold, &self.identity);
    }
}

/// Same comparison as [`StopPartialRead::release_if_unchanged`]: clear only
/// when the buffered rows are still this list.
pub(crate) fn clear_matching_rows(hold: &mut ModelHold, identity: &[RunCommitRow]) {
    if hold.rows == identity {
        hold.rows.clear();
        hold.config_seq = None;
    }
}

/// Read this run's buffered answer and leave the rows in place (C-02, C-05).
/// The stop transaction clears them only after it commits. A different run,
/// an empty buffer, or a row without its attempt count does not match.
pub fn read_stop_partial(session_id: &str, agent_id: &str, run_id: &str) -> Option<StopPartialRead> {
    let registry = REGISTRY.lock().expect("held model answer");
    let entry = registry
        .iter()
        .find(|entry| entry.matches(session_id, agent_id, run_id))?;
    let hold = entry.hold.lock().expect("model hold");
    let output = partial_from(run_id, &hold)?;
    Some(StopPartialRead {
        output,
        config_seq: hold.config_seq,
        identity: hold.rows.clone(),
        session_id: session_id.to_owned(),
        agent_id: agent_id.to_owned(),
        run_id: run_id.to_owned(),
    })
}

fn partial_from(run_id: &str, hold: &ModelHold) -> Option<StopPartialOutput> {
    let row = hold.rows.iter().find(|row| row.kind == RunRowKind::ModelCall)?;
    let attempt = row.content.get("attempts").and_then(serde_json::Value::as_u64)?;
    if attempt == 0 || hold.step == 0 || hold.lease_witness.is_empty() {
        return None;
    }
    let message = row.content.get("message")?;
    let text = message.get("content").and_then(serde_json::Value::as_str).unwrap_or("").to_owned();
    let reasoning = message
        .get("reasoning")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_owned();
    let has_tool_delta = message
        .get("tool_calls")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|calls| !calls.is_empty());
    if text.is_empty() && reasoning.is_empty() && !has_tool_delta {
        return None;
    }
    Some(StopPartialOutput {
        run_id: run_id.to_owned(),
        step: hold.step,
        attempt,
        lease_witness: hold.lease_witness.clone(),
        text,
        reasoning,
        has_tool_delta,
        // CF-30: this process holds the buffered answer, so the capture is the
        // private original and the public cards mask it with their step's list.
        source: PartialSource::BufferedModel,
    })
}

/// Parks one session's commit after its ride-along model rows are staged and
/// before that commit calls the store. A same-process stop can then run while
/// the holder does not yet hold the session lock.
#[cfg(feature = "test-model-commit-pause")]
pub struct ModelCommitPause {
    session_id: String,
    arrived: Arc<Notify>,
    release_tx: Mutex<Option<oneshot::Sender<()>>>,
    release_rx: Mutex<Option<oneshot::Receiver<()>>>,
}

#[cfg(feature = "test-model-commit-pause")]
static PAUSES: Mutex<Vec<Weak<ModelCommitPause>>> = Mutex::new(Vec::new());

#[cfg(feature = "test-model-commit-pause")]
impl ModelCommitPause {
    pub fn arm(session_id: impl Into<String>) -> Arc<Self> {
        let (tx, rx) = oneshot::channel();
        let pause = Arc::new(Self {
            session_id: session_id.into(),
            arrived: Arc::new(Notify::new()),
            release_tx: Mutex::new(Some(tx)),
            release_rx: Mutex::new(Some(rx)),
        });
        let mut entries = PAUSES.lock().expect("model commit pause");
        entries.retain(|entry| entry.strong_count() > 0);
        entries.push(Arc::downgrade(&pause));
        pause
    }

    pub fn arrived(&self) -> &Notify {
        &self.arrived
    }

    /// Let the parked commit continue. Dropping the pause does the same, so a
    /// failed test cannot leave the holder parked.
    pub fn release(&self) {
        self.release_tx.lock().expect("model commit pause").take();
    }
}

#[cfg(feature = "test-model-commit-pause")]
pub(crate) async fn pause_model_commit(session_id: &str) {
    let pause = {
        let mut pauses = PAUSES.lock().expect("model commit pause");
        let mut matched = None;
        pauses.retain(|entry| {
            let Some(pause) = entry.upgrade() else { return false };
            if matched.is_none() && pause.session_id == session_id {
                matched = Some(pause);
                return false;
            }
            true
        });
        matched
    };
    let Some(pause) = pause else { return };
    let release = pause.release_rx.lock().expect("model commit pause").take();
    let arrived = Arc::clone(&pause.arrived);
    drop(pause);
    let Some(release) = release else { return };
    arrived.notify_one();
    let _ = release.await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registered_hold(
        run_id: &str,
        rows: Vec<RunCommitRow>,
        step: u64,
    ) -> (RunIdentity, Arc<Mutex<ModelHold>>) {
        let hold = Arc::new(Mutex::new(ModelHold {
            rows,
            step,
            config_seq: NonZeroU64::new(7),
            lease_witness: "witness".into(),
        }));
        let id = RunIdentity {
            session_id: format!("s-{run_id}"),
            agent_id: "m".into(),
            run_id: run_id.into(),
            product_id: "p".into(),
        };
        register(&id, Arc::clone(&hold));
        (id, hold)
    }

    fn model_row(run_id: &str, text: &str) -> RunCommitRow {
        RunCommitRow {
            kind: RunRowKind::ModelCall,
            source_key: format!("{run_id}:2:{text}"),
            content: serde_json::json!({
                "attempts": 1,
                "message": {"content": text},
            })
            .as_object()
            .unwrap()
            .clone(),
        }
    }

    // The rows this read saw survive when the holder replaced them in between:
    // a release that cannot prove the same rows clears nothing.
    #[test]
    fn a_release_after_the_holder_replaced_the_rows_keeps_the_new_rows() {
        let run = "r-hold-replaced";
        let (_id, hold) = registered_hold(run, vec![model_row(run, "old")], 2);
        let read = read_stop_partial(&format!("s-{run}"), "m", run).expect("the buffered answer");
        hold.lock().unwrap().rows = vec![model_row(run, "new")];
        read.release_if_unchanged();
        assert_eq!(
            hold.lock().unwrap().rows.iter().map(|row| row.source_key.clone()).collect::<Vec<_>>(),
            vec![format!("{run}:2:new")],
            "the holder's newer rows are not cleared by a stale read"
        );
        // The registry entry is dropped with its hold by the test's end.
        discard(&_id);
    }

    // The matching half: an unchanged buffer is cleared by its own read.
    #[test]
    fn a_release_of_unchanged_rows_clears_them() {
        let run = "r-hold-cleared";
        let (id, hold) = registered_hold(run, vec![model_row(run, "same")], 2);
        let read = read_stop_partial(&format!("s-{run}"), "m", run).expect("the buffered answer");
        assert_eq!(read.config_seq(), NonZeroU64::new(7));
        assert_eq!(read.output.source, PartialSource::BufferedModel);
        read.release_if_unchanged();
        assert!(
            hold.lock().unwrap().rows.is_empty(),
            "the read rows are cleared after the stop commit"
        );
        assert!(hold.lock().unwrap().config_seq.is_none());
        discard(&id);
    }

    // @proves S-05 CF-30
    // A stopped buffered answer keeps the private original and declares where it
    // came from; the row carries no second copy of the text.
    #[test]
    fn a_buffered_stop_keeps_the_original_and_declares_its_source() {
        let run = "r-hold-stop-source";
        let mut row = model_row(run, "raw SEKRIT answer");
        row.content["message"]["reasoning"] = serde_json::json!("raw SEKRIT thought");
        row.content["message"]["tool_calls"] = serde_json::json!([{"id": "c1", "name": "Read"}]);
        assert!(row.content.get("public_output").is_none());
        let (id, _hold) = registered_hold(run, vec![row], 2);
        let read = read_stop_partial(&format!("s-{run}"), "m", run).expect("the buffered answer");
        assert_eq!(read.output.text, "raw SEKRIT answer");
        assert_eq!(read.output.reasoning, "raw SEKRIT thought");
        assert!(read.output.has_tool_delta);
        assert_eq!(read.output.source, PartialSource::BufferedModel);
        discard(&id);
    }
}
