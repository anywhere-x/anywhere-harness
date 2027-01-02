//! R-09, SV-13, MB-06. Bounded model progress handoff and lease-bound publication.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    marker::PhantomData,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};

use anywhere_engine_runtime::{
    execution::{RunProgressEvent, RunProgressKind},
    run_state::RunIdentity,
};
use anywhere_engine_store::store::{
    CompactionScope, LeaseReadPurpose, LeaseStatus, LeaseStore, LeaseToken, RunVersion,
    average_output_rate, lease_read_scope,
    observe::docs::CommittedDocsStore,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch},
    task::JoinHandle,
    time::{Instant, sleep_until, timeout},
};

use crate::{
    bus_publication::Publications,
    committed_docs::{self, CommitCue},
    maintenance::ProgressRetirements,
    message_bus::{
        BusError, ConfirmedPreview, LiveBinding, ObservationEvent, PublishOutcome, SharedMessageBus, Target,
        live::{
            AppendField, LiveChange, LiveIdentity, LiveItem, LiveKind, LiveMutation, LiveOperation,
            LivePatch, LiveStats, McpPutPermit, tool_evidence_key,
        },
    },
    shutdown,
    secrets::redaction::{OutputRedactor, RedactionStream},
};

const PROGRESS_SLOTS: usize = 32;
const CONTROL_SLOTS: usize = 4;
// Bound best-effort MCP notices below the 128-item Live document limit.
const MAX_MCP_NOTICES: usize = 64;
const MAX_FRAGMENT_BYTES: usize = 32 * 1024;
const MAX_TOOL_CALL_PREVIEWS: usize = 16;
const MAX_TOOL_ARGUMENT_PREVIEW_BYTES: usize = 64 * 1024;
/// Matches the MCP declaration's own title bound, so a declaration title
/// reaches the live preview unchanged.
const MAX_TOOL_TITLE_BYTES: usize = 4096;
const HANDSHAKE_BUDGET: Duration = Duration::from_secs(5);
const MAX_HANDSHAKE_ATTEMPTS: usize = 3;
const OPERATION_BUDGET: Duration = Duration::from_secs(2);
const DRAIN_BUDGET: Duration = Duration::from_secs(6);
const COALESCE_INTERVAL: Duration = Duration::from_millis(200);
const REQUIRED_LEASE_SECONDS: f64 = 10.0;
const LEASE_RECHECK_INTERVAL: Duration = Duration::from_secs(1);
// Covers one bounded status call, the reuse interval, and one bounded publication.
const PUBLICATION_LEASE_MARGIN_SECONDS: f64 = 5.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunLiveCommit {
    None,
    Step(u64),
    Ended,
}

pub(crate) struct RunLive<S> {
    commands: mpsc::Sender<Command>,
    receipts: watch::Sender<ControlReceipts>,
    repair: Option<ObservationRepair>,
    attachment: OnceLock<Attachment>,
    slots: Arc<Semaphore>,
    progress_queue: Mutex<ProgressQueue>,
    tools: Mutex<HashMap<String, ToolObservation>>,
    overflowed_tool_commits: ToolCommits,
    muted: Arc<AtomicBool>,
    stopping: watch::Receiver<bool>,
    worker: JoinHandle<()>,
    /// CF-30: the Run's model-output replacer, installed by the scheduler before
    /// the first progress event. The consumer keeps its own reference (delivered
    /// with each attempt's `Started`) so a late install cannot race the queue.
    model_redactor: Arc<Mutex<Option<Arc<OutputRedactor>>>>,
    store: PhantomData<fn() -> S>,
}

#[derive(Clone)]
pub(crate) struct ObservationRepair {
    pub(crate) publications: Publications,
    pub(crate) retirements: ProgressRetirements,
}

impl ObservationRepair {
    fn request(&self, run: &RunIdentity, revision: i64, retire: RunLiveCommit, binding: Option<&LiveBinding>) {
        let through_step = match retire {
            RunLiveCommit::Step(step) => Some(step),
            RunLiveCommit::Ended => None,
            RunLiveCommit::None => return,
        };
        self.publications.observe(
            target(run),
            ObservationEvent::Docs { revision },
        );
        // A closed or unbound writer cannot authorize live cleanup.
        if let Some(binding) = binding {
            self.retirements.request_through(
                run.clone(),
                through_step,
                Some(binding.clone()),
            );
        }
    }
}

enum ToolObservation {
    Dispatched,
    Output { truncated: bool },
    /// A `tool_progress` entry for this call is in the live document and must
    /// be retired with the call (SV-13).
    Progress,
    Closed,
}

// At most one receipt per closed call, bounded by the Run's tracked call limit.
type ToolCommits = Arc<Mutex<Vec<(Vec<String>, ConfirmedCommit)>>>;

#[derive(Default)]
struct ControlReceipts {
    terminal: Option<ConfirmedCommit>,
    missed_step: Option<(i64, u64)>,
    mcp: HashMap<String, Arc<McpNotice>>,
    lease: Option<ConfirmedLease>,
    lease_revision: Option<i64>,
}

/// A same-claim Store fact, bounded by its original request time, never delivery time.
#[derive(Clone, Copy)]
struct ConfirmedLease {
    revision: i64,
    sampled_from: Instant,
    remaining_seconds: f64,
}

impl ConfirmedLease {
    fn usable_until(self, now: Instant) -> Option<Instant> {
        now.checked_duration_since(self.sampled_from)?;
        let remaining = self.remaining_seconds - PUBLICATION_LEASE_MARGIN_SECONDS;
        if !remaining.is_finite() || remaining <= 0.0 {
            return None;
        }
        let safe = self.sampled_from.checked_add(Duration::try_from_secs_f64(remaining).ok()?)?;
        let fresh = self.sampled_from.checked_add(LEASE_RECHECK_INTERVAL)?;
        let until = safe.min(fresh);
        (now < until).then_some(until)
    }
}

struct McpNotice {
    item: LiveItem,
    permit: Arc<McpPutPermit>,
}

#[derive(Clone)]
struct Attachment {
    run: RunIdentity,
    lease: LeaseToken,
    opened_revision: i64,
}

enum Command {
    Bind(Attachment, bool),
    Progress {
        progress: Arc<QueuedProgress>,
        _slot: OwnedSemaphorePermit,
    },
    ToolsCommitted { calls: Vec<String>, commit: ConfirmedCommit },
    CompactionDispatched(LiveItem),
    CompactionCommitted {
        step: u64,
        key: String,
        commit: ConfirmedCommit,
    },
    Committed(ConfirmedCommit),
}

struct QueuedProgress {
    step: u64,
    attempt: u64,
    event: Mutex<Option<Progress>>,
}

#[derive(Default)]
struct ProgressQueue {
    tail: Weak<QueuedProgress>,
    dropped_model_through: Option<(u64, u64)>,
}

/// Dropping the discovery future closes the permit and withdraws its exact notice.
pub(crate) struct McpPreparation {
    notice: Arc<McpNotice>,
    receipts: watch::Sender<ControlReceipts>,
}

impl Drop for McpPreparation {
    fn drop(&mut self) {
        self.notice.permit.finish();
        self.receipts.send_if_modified(|pending| {
            let key = &self.notice.item.key;
            if pending.mcp.get(key).is_some_and(|notice| Arc::ptr_eq(notice, &self.notice)) {
                pending.mcp.remove(key);
                true
            } else {
                false
            }
        });
    }
}

const COMPACTION_LABEL: &str = "Compacting Context";

fn compaction_key(run_id: &str, operation_id: &str) -> String {
    format!("live:{run_id}:compaction:{operation_id}")
}

#[derive(Clone)]
struct ConfirmedCommit {
    revision: i64,
    retire: RunLiveCommit,
    cue: Option<CommitCue>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fragment {
    Text,
    Thinking,
}

enum Progress {
    /// CF-30: the attempt opens with the Run's model-output replacer. Every text,
    /// thinking and tool-argument fragment of this attempt is redacted before it
    /// reaches the live document; `None` keeps the pre-CF-30 pass-through.
    Started(Instant, Option<Arc<OutputRedactor>>),
    Delta(Fragment, String),
    ToolCall {
        index: u64,
        call_id: Option<String>,
        name: Option<String>,
        arguments: String,
        title: Option<String>,
    },
    ToolOutput { call_id: String, text: String },
    ToolProgress { call_id: String, percent: u8, label: Option<String>, started: bool },
    Retry(Duration),
    Ended,
}

impl Progress {
    fn append(&mut self, next: &Self) -> bool {
        let (current, more, limit) = match (self, next) {
            (Self::Delta(kind, text), Self::Delta(next_kind, more)) if kind == next_kind => {
                (text, more, MAX_FRAGMENT_BYTES)
            }
            (
                Self::ToolCall { index, arguments, .. },
                Self::ToolCall {
                    index: next_index, arguments: more, call_id: None, name: None, title: None,
                },
            ) if index == next_index => (arguments, more, MAX_FRAGMENT_BYTES),
            (
                Self::ToolOutput { call_id, text },
                Self::ToolOutput { call_id: next_call, text: more },
            ) if call_id == next_call => (text, more, MAX_FRAGMENT_BYTES),
            _ => return false,
        };
        if more.len() > limit - current.len() {
            return false;
        }
        current.push_str(more);
        true
    }
}

impl<S: LeaseStore + CommittedDocsStore + Clone + 'static> RunLive<S> {
    #[cfg(test)]
    pub(crate) fn start(store: S, bus: SharedMessageBus, stopping: watch::Receiver<bool>) -> Self {
        Self::start_with_repair(store, bus, stopping, None)
    }

    /// Test-only: start with a repair hook. Production starts through `start`.
    #[cfg(test)]
    pub(crate) fn start_with_repair(
        store: S,
        bus: SharedMessageBus,
        stopping: watch::Receiver<bool>,
        repair: Option<ObservationRepair>,
    ) -> Self {
        Self::start_traced(store, bus, stopping, repair, None)
    }

    /// Like [`Self::start_with_repair`], with the benchmark trace that counts
    /// this writer's independent `held_for` lease reads (step 0.4).
    pub(crate) fn start_traced(
        store: S,
        bus: SharedMessageBus,
        stopping: watch::Receiver<bool>,
        repair: Option<ObservationRepair>,
        trace: Option<Arc<crate::bench_trace::Trace>>,
    ) -> Self {
        Self::start_inner(store, bus, stopping, repair, trace, None)
    }

    /// Test-only: start with the publisher held back until `resume` turns
    /// `true`, so a test can fill the command channel the way a stalled
    /// publication would and observe what the queue does under that pressure.
    #[cfg(test)]
    pub(crate) fn start_stalled(
        store: S,
        bus: SharedMessageBus,
        stopping: watch::Receiver<bool>,
        resume: watch::Receiver<bool>,
    ) -> Self {
        Self::start_inner(store, bus, stopping, None, None, Some(resume))
    }

    fn start_inner(
        store: S,
        bus: SharedMessageBus,
        stopping: watch::Receiver<bool>,
        repair: Option<ObservationRepair>,
        trace: Option<Arc<crate::bench_trace::Trace>>,
        stall: Option<watch::Receiver<bool>>,
    ) -> Self {
        let (commands, receive) = mpsc::channel(PROGRESS_SLOTS + CONTROL_SLOTS);
        let (receipts, controls) = watch::channel(ControlReceipts::default());
        let worker_repair = repair.clone();
        let muted = Arc::new(AtomicBool::new(false));
        let stopped = muted.clone();
        let worker_stop = stopping.clone();
        let overflowed_tool_commits = ToolCommits::default();
        let worker_commits = overflowed_tool_commits.clone();
        let model_redactor: Arc<Mutex<Option<Arc<OutputRedactor>>>> = Arc::new(Mutex::new(None));
        let worker_redactor = model_redactor.clone();
        let worker = tokio::spawn(async move {
            if let Some(mut resume) = stall {
                while !*resume.borrow_and_update() {
                    if resume.changed().await.is_err() {
                        return;
                    }
                }
            }
            consume(store, bus, receive, controls, worker_repair, &stopped, worker_commits, worker_stop, trace, worker_redactor).await;
            stopped.store(true, Ordering::Release);
        });
        Self {
            commands,
            receipts,
            repair,
            attachment: OnceLock::new(),
            slots: Arc::new(Semaphore::new(PROGRESS_SLOTS)),
            progress_queue: Mutex::default(),
            tools: Mutex::default(),
            overflowed_tool_commits,
            muted,
            stopping,
            worker,
            model_redactor,
            store: PhantomData,
        }
    }

    /// CF-30: install the Run's model-output replacer before any progress flows.
    /// The scheduler calls this once per Run with the redactor built from the
    /// Run's effective configuration (sealed values plus the optional declared
    /// term list). An empty redactor is installed as `None` (pass-through).
    pub(crate) fn set_model_redactor(&self, redactor: Arc<OutputRedactor>) {
        *self.model_redactor.lock().unwrap() = (!redactor.is_empty()).then_some(redactor);
    }

    #[cfg(test)]
    pub(crate) fn bind(&self, run: &RunIdentity, lease: &LeaseToken, opened: RunVersion) {
        self.bind_opening(run, lease, opened, false);
    }

    pub(crate) fn bind_opening(&self, run: &RunIdentity, lease: &LeaseToken, opened: RunVersion, opening_queued: bool) {
        let Ok(opened_revision) = i64::try_from(opened.revision) else {
            return;
        };
        let attachment = Attachment {
            run: run.clone(),
            lease: lease.clone(),
            opened_revision,
        };
        if self.attachment.set(attachment.clone()).is_ok()
            && self.send_control(Command::Bind(attachment, opening_queued)).is_err()
        {
            self.mute();
        }
    }

    pub(crate) fn mcp_prepare(&self, run_id: &str, step: u64, name: &str) -> Option<McpPreparation> {
        if self.attachment.get()?.run.run_id != run_id || self.receipts.is_closed() {
            return None;
        }
        let notice = Arc::new(McpNotice {
            item: LiveItem {
                key: format!("live:{run_id}:mcp:{name}"),
                run_id: run_id.to_owned(),
                step,
                started_at: epoch_seconds(),
                details: LiveKind::McpPrepare { name: name.to_owned() },
            },
            permit: Arc::new(McpPutPermit::new(self.muted.clone(), self.stopping.clone())),
        });
        self.receipts.send_if_modified(|pending| {
            if self.muted.load(Ordering::Acquire)
                || pending.mcp.len() >= MAX_MCP_NOTICES
                || pending.mcp.contains_key(&notice.item.key)
            {
                return false;
            }
            pending.mcp.insert(notice.item.key.clone(), notice.clone());
            true
        }).then(|| McpPreparation { notice, receipts: self.receipts.clone() })
    }

    pub(crate) fn compaction_dispatched(&self, scope: CompactionScope<'_>, operation_id: &str) {
        if self.muted.load(Ordering::Relaxed) || !self.matches_compaction_scope(scope) {
            return;
        }
        let item = LiveItem {
            key: compaction_key(scope.run_id, operation_id),
            run_id: scope.run_id.to_owned(),
            step: scope.step,
            started_at: epoch_seconds(),
            details: LiveKind::Compaction {
                label: COMPACTION_LABEL.to_owned(),
            },
        };
        let _ = self.send_control(Command::CompactionDispatched(item));
    }

    /// Returns false if the caller needs to publish docs without this live writer.
    pub(crate) fn compaction_committed(
        &self,
        scope: CompactionScope<'_>,
        operation_id: &str,
        previous: Option<RunVersion>,
        version: RunVersion,
    ) -> bool {
        if !self.matches_compaction_scope(scope) {
            return false;
        }
        let Ok(revision) = i64::try_from(version.revision) else {
            return false;
        };
        self.send_control(Command::CompactionCommitted {
            step: scope.step,
            key: compaction_key(scope.run_id, operation_id),
            commit: ConfirmedCommit {
                revision,
                retire: RunLiveCommit::None,
                cue: previous.and_then(|previous| CommitCue::from_receipt(previous, version)),
            },
        }).is_ok()
    }

    fn matches_compaction_scope(&self, scope: CompactionScope<'_>) -> bool {
        self.attachment.get().is_some_and(|attachment| {
            &attachment.lease == scope.lease
                && attachment.run.session_id == scope.session_id
                && attachment.run.agent_id == scope.agent_id
                && attachment.run.run_id == scope.run_id
        })
    }

    fn matches_run(&self, run: &RunIdentity) -> bool {
        self.attachment
            .get()
            .is_some_and(|attachment| &attachment.run == run)
    }

    /// A fresh, non-releasing Store commit has already checked this exact claim.
    /// This receipt hook never revives a muted writer or changes a lease.
    pub(crate) fn confirm_lease(
        &self,
        run: &RunIdentity,
        lease: &LeaseToken,
        version: RunVersion,
        sampled_from: std::time::Instant,
        remaining_seconds: f64,
    ) {
        let Some(attachment) = self.attachment.get().filter(|attachment| {
            self.matches_run(run) && &attachment.lease == lease
        }) else { return };
        let Ok(revision) = i64::try_from(version.revision) else { return };
        if self.muted.load(Ordering::Acquire) || revision <= attachment.opened_revision {
            return;
        }
        let sample = ConfirmedLease {
            revision, sampled_from: Instant::from_std(sampled_from), remaining_seconds,
        };
        self.receipts.send_if_modified(|pending| {
            if self.muted.load(Ordering::Acquire) || pending.terminal.is_some()
                || pending.lease_revision.is_some_and(|prior| prior >= revision)
            {
                return false;
            }
            // The committed revision remains a fact even when its authority
            // sample is stale. A later old receipt cannot move the window.
            pending.lease_revision = Some(revision);
            pending.lease = sample.usable_until(Instant::now()).map(|_| sample);
            true
        });
    }

    /// Test-only: a fixture hands the Run its own commit so a retirement or a
    /// repair is driven without a model loop.
    #[cfg(test)]
    pub(crate) fn committed(&self, run: &RunIdentity, version: RunVersion, retire: RunLiveCommit) {
        self.committed_with_cue(run, version, retire, None);
    }

    /// Only confirmed Store receipts enter this lane. The last notification has its own slot.
    pub(crate) fn committed_with_cue(
        &self,
        run: &RunIdentity,
        version: RunVersion,
        retire: RunLiveCommit,
        cue: Option<CommitCue>,
    ) {
        if !self.matches_run(run) {
            return;
        }
        let Ok(revision) = i64::try_from(version.revision) else {
            return;
        };
        let commit = ConfirmedCommit {
            revision,
            retire,
            cue,
        };
        if retire == RunLiveCommit::Ended {
            self.mute();
            if !self.receipts.is_closed() {
                self.receipts.send_if_modified(|pending| {
                    if pending.terminal.as_ref().is_some_and(|prior| prior.revision >= revision) {
                        return false;
                    }
                    pending.terminal = Some(commit);
                    true
                });
                return;
            }
        } else {
            match self.send_control(Command::Committed(commit)) {
                Ok(()) => return,
                Err(mpsc::error::TrySendError::Full(_)) if !self.receipts.is_closed() => {
                    if let RunLiveCommit::Step(step) = retire {
                        self.receipts.send_if_modified(|pending| {
                            if pending.missed_step.is_some_and(|(prior, _)| prior >= revision) {
                                return false;
                            }
                            pending.missed_step = Some((revision, step));
                            true
                        });
                    }
                    return;
                }
                Err(_) => (),
            }
        }
        if let Some(repair) = &self.repair {
            repair.request(run, revision, retire, None);
        }
    }

    pub(crate) fn progress(&self, event: RunProgressEvent<'_>) {
        let RunProgressEvent {
            run,
            step,
            attempt,
            kind,
        } = event;
        let step = step.get();
        match kind {
            RunProgressKind::AttemptStarted => {
                // CF-30: hand this attempt the Run's replacer. The control slot
                // carries it ahead of every queued fragment of the attempt.
                // Capture dispatch before the publication queue can delay the first fragment.
                let started = Instant::now();
                let redactor = self.model_redactor.lock().unwrap().clone();
                self.enqueue_progress(run, step, Some(attempt), true, || Progress::Started(started, redactor));
            }
            RunProgressKind::TextDelta(text) if !text.is_empty() => {
                self.enqueue_split(run, step, attempt, text, |piece| {
                    Progress::Delta(Fragment::Text, piece.to_owned())
                });
            }
            RunProgressKind::ReasoningDelta(text) if !text.is_empty() => {
                self.enqueue_split(run, step, attempt, text, |piece| {
                    Progress::Delta(Fragment::Thinking, piece.to_owned())
                });
            }
            RunProgressKind::ToolCallDelta { index, call_id, name, arguments, title } => {
                let call_id = call_id.filter(|id| !id.is_empty() && id.len() <= 480);
                let name = name.filter(|name| !name.is_empty() && name.len() <= 1024);
                // The declaration already bounds its title; this guard only keeps a
                // rogue producer from enlarging the live document. Same boundary rule.
                let title = title.filter(|title| !title.is_empty()).map(|title| {
                    let end = title.floor_char_boundary(title.len().min(MAX_TOOL_TITLE_BYTES));
                    title[..end].to_owned()
                });
                // Keep each queued fragment bounded without cutting off input
                // that may shrink when redacted. The worker caps the safe output.
                let (mut call_id, mut name, mut title) = (call_id, name, title);
                self.enqueue_split(run, step, attempt, arguments, |piece| Progress::ToolCall {
                        index,
                        call_id: call_id.take().map(str::to_owned),
                        name: name.take().map(str::to_owned),
                        arguments: piece.to_owned(),
                        title: title.take(),
                    });
            }
            RunProgressKind::AttemptEnded { .. } => {
                self.enqueue_progress(run, step, Some(attempt), true, || Progress::Ended);
            }
            RunProgressKind::RetryScheduled { delay } => {
                self.enqueue_progress(run, step, Some(attempt), true, || Progress::Retry(delay));
            }
            RunProgressKind::TextDelta(_) | RunProgressKind::ReasoningDelta(_) => (),
        }
    }

    pub(crate) fn tool_dispatched(&self, run: &RunIdentity, call_id: &str) {
        if !self.matches_run(run) || self.muted.load(Ordering::Relaxed) {
            return;
        }
        let mut tools = self.tools.lock().unwrap();
        // Retain closed identities for this run so an exact commit replay cannot reopen one.
        if tools.len() < 1024 {
            tools.entry(call_id.to_owned()).or_insert(ToolObservation::Dispatched);
        }
    }

    pub(crate) fn tools_committed<'a>(
        &self, run: &RunIdentity, calls: impl Iterator<Item = &'a str>,
        version: RunVersion, cue: Option<CommitCue>,
    ) -> bool {
        if !self.matches_run(run) {
            return false;
        }
        let Ok(revision) = i64::try_from(version.revision) else { return false; };
        let mut tools = self.tools.lock().unwrap();
        let mut closed = Vec::new();
        for call_id in calls {
            if let Some(active) = tools.get_mut(call_id) {
                if matches!(std::mem::replace(active, ToolObservation::Closed),
                    ToolObservation::Output { .. } | ToolObservation::Progress)
                {
                    closed.push(call_id.to_owned());
                }
            } else if tools.len() < 1024 {
                tools.insert(call_id.to_owned(), ToolObservation::Closed);
            }
        }
        if closed.is_empty() {
            return false;
        }
        let commit = ConfirmedCommit { revision, retire: RunLiveCommit::None, cue };
        match self.send_control(Command::ToolsCommitted { calls: closed, commit }) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(Command::ToolsCommitted { calls, commit }))
                if !self.receipts.is_closed() => {
                self.overflowed_tool_commits.lock().unwrap().push((calls, commit));
                self.receipts.send_modify(|_| {});
                true
            }
            Err(_) => false,
        }
    }

    pub(crate) fn tool_output(&self, run_id: &str, step: u64, call_id: &str, text: &str) {
        if text.is_empty() || step == 0 {
            return;
        }
        let Some(attachment) = self.attachment.get().filter(|attachment| attachment.run.run_id == run_id) else {
            return;
        };
        let mut tools = self.tools.lock().unwrap();
        if let Some(state @ (ToolObservation::Dispatched | ToolObservation::Output { truncated: false })) = tools.get_mut(call_id) {
            let accepted = self.enqueue_progress(&attachment.run, step, None, text.len() <= MAX_FRAGMENT_BYTES, || Progress::ToolOutput {
                call_id: call_id.to_owned(),
                text: text.to_owned(),
            });
            *state = ToolObservation::Output { truncated: !accepted };
        }
    }

    /// A foreground tool reports its own progress (SV-13). The first report
    /// puts the entry; later reports patch `percent`, which never moves
    /// backwards. The entry is retired with the call by `tools_committed`.
    pub(crate) fn tool_progress(&self, run_id: &str, step: u64, call_id: &str, percent: u8, label: Option<&str>) {
        if step == 0 || percent > 100 {
            return;
        }
        let Some(attachment) = self.attachment.get().filter(|attachment| attachment.run.run_id == run_id) else {
            return;
        };
        let mut tools = self.tools.lock().unwrap();
        // `Dispatched` puts the entry; `Progress` patches it. Anything else
        // (closed, or only ever an output entry) is not a progress-bearing call.
        let started = match tools.get(call_id) {
            Some(ToolObservation::Dispatched) => true,
            Some(ToolObservation::Progress) => false,
            _ => return,
        };
        let accepted = self.enqueue_progress(&attachment.run, step, None, true, || Progress::ToolProgress {
            call_id: call_id.to_owned(),
            percent,
            label: label.map(str::to_owned),
            started,
        });
        if accepted && started {
            tools.insert(call_id.to_owned(), ToolObservation::Progress);
        }
    }

    // Wake the publisher immediately. Subsequent fragments can extend only the
    // queued tail, within its byte limit, until the publisher takes it.
    fn enqueue_progress(
        &self,
        run: &RunIdentity,
        step: u64,
        model_attempt: Option<u64>,
        fits_fragment: bool,
        event: impl FnOnce() -> Progress,
    ) -> bool {
        if self.muted.load(Ordering::Relaxed) || !self.matches_run(run) {
            return false;
        }
        let mut queue = self.progress_queue.lock().unwrap();
        let model = model_attempt.map(|attempt| (step, attempt));
        if self.muted.load(Ordering::Relaxed)
            || model.is_some_and(|identity| Some(identity) <= queue.dropped_model_through)
        {
            return false;
        }
        let accepted = fits_fragment
            && self.try_queue_progress(&mut queue, step, model_attempt.unwrap_or_default(), event());
        if !accepted && model.is_some() {
            // A later model attempt starts a fresh preview, including retries of this step.
            queue.dropped_model_through = model;
        }
        accepted
    }

    /// Queue one model delta of any size as consecutive fragments of at most
    /// `MAX_FRAGMENT_BYTES` each, split only on UTF-8 character boundaries, so
    /// a large delta is neither dropped whole nor does it hide the deltas after
    /// it. The closure receives each piece in order; the identity fields of a
    /// tool-call delta ride on the first piece only.
    ///
    /// The first piece is queued even when `text` is empty: a tool call's
    /// identity (`call_id`, `name`, `title`) arrives on exactly such a delta,
    /// before any argument does, and the argument fragments after it carry no
    /// identity. Skipping it would lose the one message that names the call,
    /// so the `tool_call` entry could never be published (SV-13). Only the
    /// tool-call caller can reach this function with empty text; the text and
    /// reasoning callers return earlier on an empty delta. Do not add an
    /// empty-text shortcut here: it brought that regression back once.
    ///
    /// A piece that finds no free progress slot ends the loop, and
    /// `enqueue_progress` then drops the rest of this `(step, attempt)`: a
    /// stream cut in the middle leaves every later `append` offset wrong, so
    /// the attempt must restart rather than continue from a gap. The same
    /// bound already governs tool-argument deltas, and a piece never reaches
    /// the live document larger than `MAX_FRAGMENT_BYTES`.
    fn enqueue_split(
        &self,
        run: &RunIdentity,
        step: u64,
        attempt: u64,
        text: &str,
        fragment: impl FnMut(&str) -> Progress,
    ) {
        let mut remaining = text;
        let mut fragment = fragment;
        loop {
            let end = remaining.floor_char_boundary(MAX_FRAGMENT_BYTES);
            let (piece, rest) = remaining.split_at(end);
            if !self.enqueue_progress(run, step, Some(attempt), true, || fragment(piece))
                || rest.is_empty()
            {
                break;
            }
            remaining = rest;
        }
    }

    fn try_queue_progress(&self, queue: &mut ProgressQueue, step: u64, attempt: u64, event: Progress) -> bool {
        if let Some(queued) = queue.tail.upgrade()
            && (queued.step, queued.attempt) == (step, attempt)
            && queued.event.lock().unwrap().as_mut().is_some_and(|current| current.append(&event))
        {
            return true;
        }
        let Ok(slot) = self.slots.clone().try_acquire_owned() else {
            return false;
        };
        let Ok(permit) = self.commands.try_reserve() else {
            return false;
        };
        let progress = Arc::new(QueuedProgress { step, attempt, event: Mutex::new(Some(event)) });
        queue.tail = Arc::downgrade(&progress);
        permit.send(Command::Progress { progress, _slot: slot });
        true
    }

    fn send_control(&self, command: Command) -> Result<(), mpsc::error::TrySendError<Command>> {
        // A later fragment must stay behind this command in the publisher's queue.
        let mut queue = self.progress_queue.lock().unwrap();
        queue.tail = Weak::new();
        self.commands.try_send(command)
    }
}

impl<S> RunLive<S> {
    /// Stop accepting and publishing progress when the caller has lost execution authority.
    /// The worker still processes confirmed Store receipts.
    pub(crate) fn mute(&self) {
        self.muted.store(true, Ordering::Relaxed);
    }

    pub(crate) async fn join(self) {
        self.mute();
        let Self {
            commands,
            receipts,
            mut worker,
            ..
        } = self;
        drop(commands);
        if timeout(DRAIN_BUDGET, &mut worker).await.is_err() {
            worker.abort();
            let _ = worker.await;
        }
        drop(receipts);
    }
}

async fn consume<S: LeaseStore + CommittedDocsStore>(
    store: S,
    bus: SharedMessageBus,
    mut commands: mpsc::Receiver<Command>,
    mut receipts: watch::Receiver<ControlReceipts>,
    repair: Option<ObservationRepair>,
    muted: &AtomicBool,
    overflowed_tool_commits: ToolCommits,
    mut stopping: watch::Receiver<bool>,
    trace: Option<Arc<crate::bench_trace::Trace>>,
    _model_redactor: Arc<Mutex<Option<Arc<OutputRedactor>>>>,
) {
    let (attachment, opening_queued) = tokio::select! {
        biased;
        () = shutdown::wait(&mut stopping) => return,
        command = commands.recv() => match command {
            Some(Command::Bind(attachment, queued)) => (attachment, queued),
            _ => return,
        },
    };
    let binding = if muted.load(Ordering::Relaxed) {
        None
    } else {
        let activating = timeout(HANDSHAKE_BUDGET, activate(&store, &bus, &attachment, muted, trace.as_deref(), opening_queued));
        tokio::select! {
            biased;
            () = shutdown::wait(&mut stopping) => return,
            _ = receipts.wait_for(|pending| pending.terminal.is_some()) => None,
            binding = activating => binding.ok().flatten(),
        }
    };
    if binding.is_none() {
        muted.store(true, Ordering::Relaxed);
    }
    let lease_confirmed_from = Instant::now();
    let mut consumer = Consumer {
        store,
        bus,
        attachment,
        binding,
        repair,
        trace,
        recheck_at: lease_confirmed_from + LEASE_RECHECK_INTERVAL,
        lease_confirmed_from,
        muted,
        attempt: None,
        retired_step: 0,
        retry: None,
        pending: None,
        pending_call: None,
        confirmed_preview: None,
        tool_offsets: HashMap::new(),
        pending_tool: None,
        closed_tools: HashSet::new(),
        tool_repairs: VecDeque::new(),
        tool_retry_at: None,
        compaction: None,
        redactor: None,
        text_stream: None,
        thinking_stream: None,
    };
    let mut controls_open = true;
    let mut repaired_revision = -1;
    let mut observed_mcp: HashMap<String, Arc<McpNotice>> = HashMap::new();
    loop {
        let (terminal, missed_step, lease) = {
            let pending = receipts.borrow_and_update();
            (pending.terminal.clone(), pending.missed_step, pending.lease)
        };
        if let Some(commit) = terminal {
            // An already queued compaction conclusion precedes this Run's end.
            // Drop queued progress, but deliver its confirmed docs and exact retirement.
            while let Ok(command) = commands.try_recv() {
                if let Command::CompactionCommitted { step, key, commit } = command {
                    consumer.compaction_committed(step, &key, commit.clone()).await;
                }
            }
            consumer.committed(commit).await;
            return;
        }
        if *stopping.borrow() || stopping.has_changed().is_err() {
            muted.store(true, Ordering::Release);
            break;
        }
        if let Some(sample) = lease {
            consumer.reuse_lease(sample);
        }
        if let Some((revision, step)) = missed_step
            && revision > repaired_revision
        {
            repaired_revision = revision;
            // Seal queued progress from committed steps before handing off cleanup.
            consumer.seal_step(step);
            consumer.request_repair(revision, RunLiveCommit::Step(step));
            continue;
        }
        let overflowed = std::mem::take(&mut *overflowed_tool_commits.lock().unwrap());
        for (calls, commit) in overflowed {
            consumer.tools_committed(calls, commit).await;
        }
        let (retire, next_mcp) = {
            let pending = receipts.borrow();
            let muted = muted.load(Ordering::Acquire);
            let mut retire = Vec::new();
            observed_mcp.retain(|key, observed| {
                let current = pending.mcp.get(key).is_some_and(|notice| Arc::ptr_eq(notice, observed));
                if (!current || muted) && observed.permit.admitted() {
                    retire.push(LiveIdentity::from(&observed.item));
                }
                current && !muted
            });
            let next = (!muted).then(|| pending.mcp.iter()
                .find(|(key, _)| !observed_mcp.contains_key(*key))
                .map(|(_, notice)| notice.clone())).flatten();
            (retire, next)
        };
        if !retire.is_empty() {
            consumer.retire_mcp(retire).await;
            continue;
        }
        let deadline = consumer.next_deadline();
        let command = tokio::select! {
            biased;
            () = shutdown::wait(&mut stopping) => continue,
            changed = receipts.changed(), if controls_open => {
                controls_open = changed.is_ok();
                continue;
            }
            _ = wait_for_deadline(deadline) => {
                consumer.tick().await;
                continue;
            }
            command = commands.recv() => command,
            Some(notice) = std::future::ready(next_mcp) => {
                // Record the attempt even if its transport reply is lost. The
                // permit says whether the exact item might need retirement.
                observed_mcp.insert(notice.item.key.clone(), notice.clone());
                if consumer.progress_authorized().await {
                    consumer.emit_mutation(Some(notice.item.step), LiveChange::McpPut {
                        item: notice.item.clone(),
                        permit: notice.permit.clone(),
                    }).await;
                }
                continue;
            }
        };
        match command {
            Some(Command::Progress { progress, _slot }) => {
                let event = progress.event.lock().unwrap().take().expect("queued progress");
                consumer.progress(progress.step, progress.attempt, event).await;
            }
            Some(Command::ToolsCommitted { calls, commit }) => consumer.tools_committed(calls, commit).await,
            Some(Command::CompactionDispatched(item)) => consumer.compaction_dispatched(item).await,
            Some(Command::CompactionCommitted { step, key, commit }) => {
                consumer.compaction_committed(step, &key, commit).await;
            }
            Some(Command::Committed(commit)) => {
                consumer.flush().await;
                consumer.committed(commit).await;
            }
            Some(Command::Bind(..)) => unreachable!("a RunLive attaches once"),
            None if receipts.has_changed().unwrap_or(false) || receipts.borrow().terminal.is_some() => {
                continue;
            }
            None => break,
        }
    }
    // Shutdown or a lost claim may end without a terminal receipt. Use only
    // the old binding, in one bounded operation, for starts already admitted.
    consumer.retire_mcp(observed_mcp.values().filter(|notice| notice.permit.admitted())
        .map(|notice| LiveIdentity::from(&notice.item)).collect()).await;
}

async fn wait_for_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => std::future::pending::<()>().await,
    }
}

async fn activate(
    store: &impl LeaseStore,
    bus: &SharedMessageBus,
    attachment: &Attachment,
    muted: &AtomicBool,
    trace: Option<&crate::bench_trace::Trace>,
    opening_queued: bool,
) -> Option<LiveBinding> {
    let target = target(&attachment.run);
    let owner = attachment.lease.observation_owner();
    for attempt in 0..MAX_HANDSHAKE_ATTEMPTS {
        if muted.load(Ordering::Relaxed) {
            return None;
        }
        let challenge = bus.prepare_live(target).await.ok()?;
        if !held_for(store, attachment, REQUIRED_LEASE_SECONDS, trace).await {
            return None;
        }
        // Only the CAS for a newly created, empty binding cannot retire old
        // progress. Its queued opening batch already announces the revision.
        // Replacements, retries and takeovers keep the pre-reset fence.
        if !(opening_queued && attempt == 0 && challenge.created_empty) {
            let hint = ObservationEvent::Docs { revision: attachment.opened_revision };
            if !published_observation(bus.publish_observation(target, hint).await.ok()?) {
                return None;
            }
        }
        if muted.load(Ordering::Relaxed) {
            return None;
        }
        match bus.activate_live(target, &challenge, &owner).await {
            Ok(binding) => {
                // A producer that won the CAS too late yields immediately after the
                // lease check. It cannot repair binding state owned by a successor.
                return (held_for(store, attachment, REQUIRED_LEASE_SECONDS, trace).await
                    && !muted.load(Ordering::Relaxed))
                .then_some(binding);
            }
            Err(BusError::LiveUnavailable) => continue,
            Err(_) => return None,
        }
    }
    None
}

fn published_observation(outcome: PublishOutcome) -> bool {
    matches!(outcome, PublishOutcome::Published | PublishOutcome::Skipped)
}

async fn held_for(
    store: &impl LeaseStore,
    attachment: &Attachment,
    margin: f64,
    trace: Option<&crate::bench_trace::Trace>,
) -> bool {
    // Independent: the live publisher's lease check has no adjacent commit
    // of this Run to borrow from (step 0.4).
    if let Some(trace) = trace {
        trace.lease_read(&attachment.run.session_id, &attachment.run.agent_id, LeaseReadPurpose::Independent);
    }
    let mut read = std::pin::pin!(store.lease_status(
        &attachment.run.session_id, &attachment.run.agent_id, &attachment.lease,
    ));
    let status = std::future::poll_fn(|cx| {
        lease_read_scope(LeaseReadPurpose::Independent, || read.as_mut().poll(cx))
    }).await;
    matches!(status,
        Ok(LeaseStatus::Held { remaining_seconds }) if remaining_seconds.is_finite() && remaining_seconds > margin)
}

fn target(run: &RunIdentity) -> Target<'_> {
    Target {
        product_id: &run.product_id,
        session_id: &run.session_id,
        agent_id: &run.agent_id,
    }
}

struct Consumer<'a, S> {
    store: S,
    bus: SharedMessageBus,
    attachment: Attachment,
    binding: Option<LiveBinding>,
    repair: Option<ObservationRepair>,
    trace: Option<Arc<crate::bench_trace::Trace>>,
    recheck_at: Instant,
    lease_confirmed_from: Instant,
    muted: &'a AtomicBool,
    attempt: Option<Attempt>,
    retired_step: u64,
    retry: Option<Retry>,
    pending: Option<PendingDelta>,
    pending_call: Option<PendingToolCallAppend>,
    confirmed_preview: Option<ConfirmedPreview>,
    tool_offsets: HashMap<(u64, String), u64>,
    pending_tool: Option<PendingToolDelta>,
    closed_tools: HashSet<String>,
    tool_repairs: VecDeque<(Vec<String>, ConfirmedCommit)>,
    tool_retry_at: Option<Instant>,
    compaction: Option<LiveIdentity>,
    /// CF-30: the active attempt's model-output replacer and its per-channel
    /// hold-back streams. Installed by `Progress::Started`, flushed on settle.
    redactor: Option<Arc<OutputRedactor>>,
    text_stream: Option<RedactionStream<'static>>,
    thinking_stream: Option<RedactionStream<'static>>,
}

struct Attempt {
    step: u64,
    number: u64,
    started_at: f64,
    started: Instant,
    first_token_ms: Option<u64>,
    marker_retirement_started: bool,
    text: FragmentState,
    thinking: FragmentState,
    thinking_ended: bool,
    saw_tool: bool,
    tool_calls: HashMap<u64, ToolCallPreview>,
    settled: bool,
    /// CF-30: the attempt's replacer (shared with the Consumer) so per-call
    /// argument streams can be created lazily at preview time.
    redactor: Option<Arc<OutputRedactor>>,
}

#[derive(Default)]
struct ToolCallPreview {
    call_id: Option<String>,
    name: Option<String>,
    title: Option<String>,
    prefix: String,
    key: Option<String>,
    bytes: usize,
    chars: u64,
    truncated: bool,
    /// CF-30: hold-back stream for this call's argument fragments. Created with
    /// the attempt's replacer; the emitted (redacted) text drives `bytes`/`chars`.
    stream: Option<RedactionStream<'static>>,
}

struct PendingToolCallAppend {
    step: u64,
    key: String,
    offset: u64,
    text: String,
    flush_at: Instant,
}

#[derive(Default)]
struct FragmentState {
    chars: u64,
    bytes: u64,
}

struct PendingDelta {
    step: u64,
    attempt: u64,
    fragment: Fragment,
    text: String,
    flush_at: Instant,
}

struct PendingToolDelta {
    step: u64,
    call_id: String,
    text: String,
    flush_at: Instant,
}

struct Retry {
    step: u64,
    until: Instant,
    sample_at: Instant,
}

impl<S: LeaseStore + CommittedDocsStore> Consumer<'_, S> {
    fn next_deadline(&self) -> Option<Instant> {
        if self.muted.load(Ordering::Relaxed) {
            return self.tool_retry_at;
        }
        self.pending
            .iter()
            .map(|pending| pending.flush_at)
            .chain(self.pending_call.iter().map(|pending| pending.flush_at))
            .chain(self.pending_tool.iter().map(|pending| pending.flush_at))
            .chain(self.retry.iter().map(|retry| retry.sample_at))
            .chain(self.tool_retry_at)
            .min()
    }

    async fn tick(&mut self) {
        let now = Instant::now();
        if self.tool_retry_at.is_some_and(|retry| retry <= now) {
            self.tool_retry_at = None;
            if let Some((calls, commit)) = self.tool_repairs.pop_front() {
                self.publish_tool_commit(calls, commit).await;
            }
            if !self.tool_repairs.is_empty() {
                self.tool_retry_at.get_or_insert_with(|| Instant::now() + Duration::from_millis(250));
            }
        }
        if self.pending.as_ref().is_some_and(|pending| pending.flush_at <= now)
            || self.pending_call.as_ref().is_some_and(|pending| pending.flush_at <= now)
            || self.pending_tool.as_ref().is_some_and(|pending| pending.flush_at <= now)
        {
            self.flush().await;
        }
        if let Some(retry) = &mut self.retry
            && retry.sample_at <= now
        {
            let step = retry.step;
            let remaining_s = ceiling_seconds(retry.until.saturating_duration_since(now));
            if remaining_s == 0 {
                self.retry = None;
            } else {
                retry.sample_at = now + Duration::from_secs(1);
            }
            let key = self.key(step, "retry");
            self.apply(
                step,
                LiveOperation::Patch {
                    key,
                    set: LivePatch { remaining_s: Some(remaining_s), ..Default::default() },
                },
            )
            .await;
        }
    }

    async fn progress(&mut self, step: u64, number: u64, event: Progress) {
        if self.muted.load(Ordering::Relaxed) {
            return;
        }
        match event {
            Progress::ToolOutput { call_id, text }
                if step >= self.retired_step && !self.closed_tools.contains(&call_id) => {
                self.queue_tool(step, call_id, text).await;
            }
            Progress::ToolOutput { .. } => (),
            Progress::ToolProgress { call_id, percent, label, started }
                if step >= self.retired_step && !self.closed_tools.contains(&call_id) =>
            {
                self.publish_tool_progress(step, call_id, percent, label, started).await;
            }
            Progress::ToolProgress { .. } => (),
            _ if step <= self.retired_step => (),
            Progress::Delta(fragment, text) => self.queue_delta(step, number, fragment, text).await,
            Progress::ToolCall { index, call_id, name, arguments, title }
                if self.is_current(step, number) =>
            {
                self.preview_tool_call(step, index, call_id, name, arguments, title).await;
            }
            event => {
                self.flush().await;
                match event {
                    Progress::Started(started, redactor) => self.start_attempt(step, number, started, redactor).await,
                    Progress::Retry(wait) if self.is_current(step, number) => {
                        self.start_retry(step, number, wait).await
                    }
                    Progress::Ended if self.is_current(step, number) => self.settle_attempt(step).await,
                    _ => (),
                }
            }
        }
    }

    async fn start_attempt(&mut self, step: u64, number: u64, started: Instant, redactor: Option<Arc<OutputRedactor>>) {
        if self
            .attempt
            .as_ref()
            .is_some_and(|attempt| (attempt.step, attempt.number) >= (step, number))
        {
            return;
        }
        // CF-30: a replaced attempt's held-back tails are discarded with its preview
        // (the keys below are removed); only a settled attempt flushes them.
        self.confirmed_preview = None;
        self.redactor = redactor.clone();
        self.text_stream = redactor.clone().map(RedactionStream::owned);
        self.thinking_stream = redactor.clone().map(RedactionStream::owned);
        self.retry = None;
        let mut keys: Vec<_> = ["text", "thinking", "attempt", "retry"]
            .into_iter()
            .map(|suffix| self.key(step, suffix))
            .chain(std::iter::once(tool_evidence_key(
                &self.attachment.run.run_id,
                step,
            )))
            .collect();
        if let Some(previous) = self.attempt.take().filter(|attempt| attempt.step == step) {
            keys.extend(previous.tool_calls.into_values().filter_map(|preview| preview.key));
        }
        let started_at = epoch_seconds() - started.elapsed().as_secs_f64();
        self.attempt = Some(Attempt {
            step,
            number,
            started_at,
            started,
            first_token_ms: None,
            marker_retirement_started: false,
            text: FragmentState::default(),
            thinking: FragmentState::default(),
            thinking_ended: false,
            saw_tool: false,
            tool_calls: HashMap::new(),
            settled: false,
            redactor,
        });
        let item = self.item(
            step,
            "attempt",
            started_at,
            LiveKind::ModelAttempt { attempt: number },
        );
        self.replace_model_progress(keys, item, true).await;
    }

    async fn queue_delta(&mut self, step: u64, attempt: u64, fragment: Fragment, text: String) {
        if !self.attempt.as_ref().is_some_and(|current| {
            (current.step, current.number) == (step, attempt) && !current.settled
        }) {
            return;
        }
        // CF-30: redact before coalescing so the live document only ever holds
        // safe text. The hold-back stream keeps a trailing window; its emitted
        // pieces concatenate to the whole-text redaction of the attempt.
        let text = match (fragment, self.stream_mut(fragment)) {
            (Fragment::Text, Some(stream)) => stream.push(&text),
            (Fragment::Thinking, Some(stream)) => stream.push(&text),
            _ => text,
        };
        if text.is_empty() {
            return;
        }
        let current = self.attempt.as_ref().expect("active attempt");
        let seen = current.fragment(fragment).chars != 0;
        if let Some(pending) = &mut self.pending
            && (pending.step, pending.attempt, pending.fragment) == (step, attempt, fragment)
            && pending.text.len() + text.len() <= MAX_FRAGMENT_BYTES
        {
            pending.text.push_str(&text);
            return;
        }
        self.flush().await;
        let delta = PendingDelta {
            step,
            attempt,
            fragment,
            text,
            flush_at: Instant::now() + COALESCE_INTERVAL,
        };
        if seen {
            self.pending = Some(delta);
        } else {
            self.delta(delta).await;
        }
    }

    fn stream_mut(&mut self, fragment: Fragment) -> Option<&mut RedactionStream<'static>> {
        match fragment {
            Fragment::Text => self.text_stream.as_mut(),
            Fragment::Thinking => self.thinking_stream.as_mut(),
        }
    }

    /// First report puts the `tool_progress` entry; later ones patch `percent`
    /// (and `label`). The document itself refuses a `percent` that does not
    /// advance, so a stale queued report is a no-op.
    async fn publish_tool_progress(
        &mut self, step: u64, call_id: String, percent: u8, label: Option<String>, started: bool,
    ) {
        let key = format!("live:tool_progress:{call_id}");
        let operation = if started {
            LiveOperation::Put { item: LiveItem {
                key, run_id: self.attachment.run.run_id.clone(), step, started_at: epoch_seconds(),
                details: LiveKind::ToolProgress { call_id, percent, label },
            }}
        } else {
            LiveOperation::Patch { key, set: LivePatch { percent: Some(percent), label, ..Default::default() }}
        };
        self.apply(step, operation).await;
    }

    async fn queue_tool(&mut self, step: u64, call_id: String, text: String) {
        if let Some(pending) = &mut self.pending_tool
            && pending.step == step && pending.call_id == call_id
            && pending.text.len() + text.len() <= MAX_FRAGMENT_BYTES
        {
            pending.text.push_str(&text);
            return;
        }
        self.flush().await;
        let already_started = self.tool_offsets.contains_key(&(step, call_id.clone()));
        let delta = PendingToolDelta { step, call_id, text, flush_at: Instant::now() + COALESCE_INTERVAL };
        if already_started {
            self.pending_tool = Some(delta);
        } else {
            self.tool_delta(delta).await;
        }
    }

    async fn tool_delta(&mut self, delta: PendingToolDelta) {
        let PendingToolDelta { step, call_id, text, .. } = delta;
        let key = format!("live:tool_output:{call_id}");
        let next = text.chars().count() as u64;
        let operation = match self.tool_offsets.entry((step, call_id.clone())) {
            std::collections::hash_map::Entry::Occupied(mut offset) => {
                let previous = *offset.get();
                *offset.get_mut() += next;
                LiveOperation::Append { key, field: AppendField::Text, offset: previous, text, stats: None }
            }
            std::collections::hash_map::Entry::Vacant(offset) => {
                offset.insert(next);
                LiveOperation::Put { item: LiveItem {
                    key, run_id: self.attachment.run.run_id.clone(), step, started_at: epoch_seconds(),
                    details: LiveKind::ToolOutput { call_id, text, dropped: 0 },
                }}
            }
        };
        self.apply(step, operation).await;
    }

    async fn flush(&mut self) {
        if let Some(delta) = self.pending.take() {
            self.delta(delta).await;
        }
        if let Some(delta) = self.pending_call.take() {
            self.apply(delta.step, LiveOperation::Append {
                key: delta.key, field: AppendField::Arguments,
                offset: delta.offset, text: delta.text, stats: None,
            }).await;
        }
        if let Some(delta) = self.pending_tool.take() {
            self.tool_delta(delta).await;
        }
    }

    async fn delta(&mut self, delta: PendingDelta) {
        if self.muted.load(Ordering::Relaxed) || !self.is_current(delta.step, delta.attempt) {
            return;
        }
        let PendingDelta {
            step,
            attempt: number,
            fragment,
            text,
            ..
        } = delta;
        let current = self.attempt.as_mut().expect("active attempt");
        let first = current.first_token_ms.is_none();
        let elapsed = current.started.elapsed();
        let first_token_ms = *current.first_token_ms.get_or_insert(elapsed.as_millis() as u64);
        let end_thinking = matches!(fragment, Fragment::Text)
            && current.thinking.chars > 0
            && !current.thinking_ended;
        current.thinking_ended |= end_thinking;
        let started_at = current.started_at;
        let state = current.fragment_mut(fragment);
        let offset = state.chars;
        state.chars += text.chars().count() as u64;
        state.bytes += text.len() as u64;
        let output_tokens = (current.thinking.bytes + current.text.bytes).div_ceil(4);
        let tokens_per_s = average_output_rate(output_tokens, elapsed.as_secs_f64() * 1000.);
        let stats = LiveStats {
            first_token_ms: Some(first_token_ms),
            output_tokens,
            tokens_per_s,
            estimated: true,
        };
        let first_reasoning = first && matches!(fragment, Fragment::Thinking);
        let combine = first && offset == 0 && !end_thinking;
        if first && !first_reasoning && !combine {
            self.end_attempt(step).await;
        }
        if end_thinking {
            let key = self.key(step, "thinking");
            self.apply(
                step,
                LiveOperation::Patch {
                    key,
                    set: LivePatch { ended_at: Some(epoch_seconds()), ..Default::default() },
                },
            )
            .await;
        }
        let suffix = fragment.suffix();
        let operation = if offset == 0 {
            let details = match fragment {
                Fragment::Text => LiveKind::Text {
                    attempt: number,
                    text,
                    stats,
                },
                Fragment::Thinking => LiveKind::Thinking {
                    attempt: number,
                    text,
                    stats,
                    ended_at: None,
                },
            };
            LiveOperation::Put {
                item: self.item(step, suffix, started_at, details),
            }
        } else {
            LiveOperation::Append {
                key: self.key(step, suffix),
                field: AppendField::Text,
                offset,
                text,
                stats: Some(stats),
            }
        };
        if combine && let LiveOperation::Put { item } = operation {
            if let Some(key) = self.take_attempt_marker(step) {
                self.replace_model_progress(vec![key], item, !first_reasoning).await;
            } else {
                self.apply(step, LiveOperation::Put { item }).await;
            }
            return;
        }
        self.apply(step, operation).await;
        // Publish reasoning before retiring the preparation state so observers
        // can update the row without an intermediate empty snapshot.
        if first_reasoning {
            self.end_attempt(step).await;
        }
    }

    async fn preview_tool_call(
        &mut self,
        step: u64,
        index: u64,
        call_id: Option<String>,
        name: Option<String>,
        arguments: String,
        title: Option<String>,
    ) {
        let Some(current) = self.attempt.as_mut().filter(|current| !current.settled) else {
            return;
        };
        // A first, already identified call can publish the evidence, marker
        // removal and preview together. Never wait for a later identity.
        let identified_first = !current.saw_tool && current.tool_calls.is_empty()
            && call_id.is_some() && name.is_some();
        let mut first_delta_at = None;
        if !current.saw_tool {
            current.saw_tool = true;
            self.flush().await;
            let observed_at = Instant::now();
            if identified_first {
                first_delta_at = Some(observed_at);
            } else {
                self.record_tool_output(step, observed_at, None).await;
            }
        }
        let current = self.attempt.as_mut().expect("active attempt");
        if !current.tool_calls.contains_key(&index) && current.tool_calls.len() >= MAX_TOOL_CALL_PREVIEWS {
            return;
        }
        let redactor = current.redactor.clone();
        let draft = current.tool_calls.entry(index).or_default();
        if let Some(call_id) = call_id {
            draft.call_id.get_or_insert(call_id);
        }
        if let Some(name) = name {
            // CF-30: the declared name is model output too; mask it once on arrival.
            let masked = redactor.as_ref().map(|r| r.text(&name)).unwrap_or(name);
            draft.name.get_or_insert(masked);
        }
        // The declared title arrives with the call's first identity and is
        // stable for the call; a later fragment never rewrites it.
        if let Some(title) = title {
            let masked = redactor.as_ref().map(|r| r.text(&title)).unwrap_or(title);
            draft.title.get_or_insert(masked);
        }
        // Function-tool arguments are one JSON value delivered in pieces, so they use the
        // document stream. The custom apply_patch tool declares plain patch text, so it must
        // use the ordinary text stream or the JSON decoder will hold the patch until completion.
        if draft.stream.is_none() {
            draft.stream = redactor.clone().map(if draft.name.as_deref() == Some("apply_patch") {
                RedactionStream::owned
            } else {
                RedactionStream::owned_document
            });
        }
        let arguments = match &mut draft.stream {
            Some(stream) => stream.push(&arguments),
            None => arguments,
        };
        let end = if draft.truncated { 0 } else {
            arguments.floor_char_boundary(MAX_TOOL_ARGUMENT_PREVIEW_BYTES - draft.bytes)
        };
        draft.truncated |= end != arguments.len();
        let arguments = &arguments[..end];
        let offset = draft.chars;
        draft.bytes += end;
        draft.chars += arguments.chars().count() as u64;

        if let Some(key) = &draft.key {
            if arguments.is_empty() {
                return;
            }
            let key = key.clone();
            if let Some(pending) = &mut self.pending_call && pending.key == key {
                pending.text.push_str(arguments);
                return;
            }
            self.flush().await;
            self.pending_call = Some(PendingToolCallAppend {
                step, key, offset, text: arguments.to_owned(),
                flush_at: Instant::now() + COALESCE_INTERVAL,
            });
            return;
        }

        draft.prefix.push_str(arguments);
        let (Some(call_id), Some(name)) = (&draft.call_id, &draft.name) else {
            return;
        };
        let key = format!("live:tool_call:{call_id}");
        let draft_item = LiveItem {
            key: key.clone(),
            run_id: self.attachment.run.run_id.clone(),
            step,
            started_at: current.started_at,
            details: LiveKind::ToolCall {
                call_id: call_id.clone(), name: name.clone(), index,
                arguments: std::mem::take(&mut draft.prefix),
                title: draft.title.clone(),
            },
        };
        // Provider IDs need not be unique. Do not overwrite another index's preview;
        // the committed model result is canonicalized by Runtime.
        if current.tool_calls.values().any(|call| call.key.as_ref() == Some(&key)) {
            return;
        }
        current.tool_calls.get_mut(&index).expect("tracked call").key = Some(key);
        self.flush().await;
        if let Some(observed_at) = first_delta_at
            && self.record_tool_output(step, observed_at, Some(&draft_item)).await
        {
            return;
        }
        self.apply(step, LiveOperation::Put { item: draft_item }).await;
    }

    /// True when the supplied preview was part of the same transition.
    async fn record_tool_output(&mut self, step: u64, observed_at: Instant, tool: Option<&LiveItem>) -> bool {
        let Some(current) = self.attempt.as_mut().filter(|current| !current.settled) else {
            return false;
        };
        let first = current.first_token_ms.is_none();
        current
            .first_token_ms
            .get_or_insert_with(|| observed_at.saturating_duration_since(current.started).as_millis() as u64);
        let end_thinking = current.thinking.chars != 0 && !current.thinking_ended;
        current.thinking_ended |= end_thinking;
        let item = LiveItem {
            key: tool_evidence_key(&self.attachment.run.run_id, step),
            run_id: self.attachment.run.run_id.clone(),
            step,
            started_at: current.started_at,
            details: LiveKind::ModelToolEvidence {
                attempt: current.number,
            },
        };
        // Snapshot the evidence before retiring the visible model-attempt marker.
        if first && let Some(key) = self.take_attempt_marker(step) {
            if !end_thinking && let Some(tool) = tool && self.progress_authorized().await
                && let Some(binding) = &self.binding
            {
                let transition = self.bus.try_model_transition_with_tool(
                    target(&self.attachment.run), binding, std::slice::from_ref(&key), &item,
                    false, Some(tool), &mut self.confirmed_preview,
                );
                match timeout(OPERATION_BUDGET, transition).await {
                    Ok(Ok(None)) => {} // No writes: use the ordered individual operations.
                    Ok(Ok(Some(outcome))) if published_observation(outcome) => return true,
                    _ => {
                        self.muted.store(true, Ordering::Relaxed);
                        return false;
                    }
                }
            }
            self.replace_model_progress(vec![key], item, false).await;
        } else {
            self.apply(step, LiveOperation::Put { item }).await;
        }
        if end_thinking {
            let key = self.key(step, "thinking");
            self.apply(
                step,
                LiveOperation::Patch {
                    key,
                    set: LivePatch { ended_at: Some(epoch_seconds()), ..Default::default() },
                },
            )
            .await;
        }
        false
    }

    async fn start_retry(&mut self, step: u64, attempt: u64, wait: Duration) {
        self.settle_attempt(step).await;
        let now = Instant::now();
        self.retry = now.checked_add(wait).map(|until| Retry {
            step,
            until,
            sample_at: now + Duration::from_secs(1),
        });
        let details = LiveKind::ModelRetryWait {
            attempt,
            remaining_s: ceiling_seconds(wait),
        };
        let item = self.item(step, "retry", epoch_seconds(), details);
        self.apply(step, LiveOperation::Put { item }).await;
    }

    async fn settle_attempt(&mut self, step: u64) {
        if let Some(current) = &mut self.attempt
            && current.step == step
            && !std::mem::replace(&mut current.settled, true)
        {
            self.flush_redaction_tails(step).await;
            self.end_attempt(step).await;
        }
    }

    /// CF-30: the attempt settled normally — release every held-back tail through
    /// the replacer so an unmatched prefix is shown as itself and a complete term
    /// arrives as the mark. The concatenated live text then equals the redacted
    /// committed reply, character for character.
    async fn flush_redaction_tails(&mut self, step: u64) {
        self.flush().await;
        let Some(current) = self.attempt.as_mut().filter(|current| current.step == step) else {
            return;
        };
        let number = current.number;
        let started_at = current.started_at;
        let run_id = self.attachment.run.run_id.clone();
        let mut emitted = Vec::new();
        for (fragment, stream) in [
            (Fragment::Text, self.text_stream.as_mut()),
            (Fragment::Thinking, self.thinking_stream.as_mut()),
        ] {
            let Some(stream) = stream else { continue };
            let tail = stream.finish();
            if tail.is_empty() {
                continue;
            }
            let state = current.fragment_mut(fragment);
            let offset = state.chars;
            state.chars += tail.chars().count() as u64;
            state.bytes += tail.len() as u64;
            let suffix = fragment.suffix();
            let operation = if offset == 0 {
                let details = match fragment {
                    Fragment::Text => LiveKind::Text {
                        attempt: number,
                        text: tail,
                        stats: LiveStats { first_token_ms: None, output_tokens: 0, tokens_per_s: None, estimated: true },
                    },
                    Fragment::Thinking => LiveKind::Thinking {
                        attempt: number,
                        text: tail,
                        stats: LiveStats { first_token_ms: None, output_tokens: 0, tokens_per_s: None, estimated: true },
                        ended_at: None,
                    },
                };
                LiveOperation::Put { item: LiveItem {
                    key: format!("live:{run_id}:{step}:{suffix}"),
                    run_id: run_id.clone(),
                    step,
                    started_at,
                    details,
                } }
            } else {
                LiveOperation::Append {
                    key: format!("live:{run_id}:{step}:{suffix}"),
                    field: AppendField::Text,
                    offset,
                    text: tail,
                    stats: None,
                }
            };
            emitted.push(operation);
        }
        // Per-call argument tails: only calls whose preview already has a key can
        // append; a call that never reached its identity has no public preview.
        let keys: Vec<u64> = current.tool_calls.keys().copied().collect();
        for index in keys {
            let Some(draft) = current.tool_calls.get_mut(&index) else { continue };
            let Some(stream) = draft.stream.as_mut() else { continue };
            let tail = stream.finish();
            if tail.is_empty() {
                continue;
            }
            let Some(key) = draft.key.clone() else { continue };
            let end = if draft.truncated { 0 } else {
                tail.floor_char_boundary(MAX_TOOL_ARGUMENT_PREVIEW_BYTES - draft.bytes)
            };
            draft.truncated |= end != tail.len();
            let tail = &tail[..end];
            if tail.is_empty() {
                continue;
            }
            let offset = draft.chars;
            draft.bytes += tail.len();
            draft.chars += tail.chars().count() as u64;
            emitted.push(LiveOperation::Append {
                key, field: AppendField::Arguments, offset, text: tail.to_owned(), stats: None,
            });
        }
        for operation in emitted {
            self.apply(step, operation).await;
        }
    }

    async fn end_attempt(&mut self, step: u64) {
        if let Some(key) = self.take_attempt_marker(step) {
            self.apply(step, LiveOperation::Remove { keys: vec![key] }).await;
        }
    }

    fn take_attempt_marker(&mut self, step: u64) -> Option<String> {
        let attempt = self.attempt.as_mut().filter(|attempt| attempt.step == step)?;
        // Only this attempt creates its marker. A failed removal mutes the
        // writer, so settling after first output never needs a second removal.
        if std::mem::replace(&mut attempt.marker_retirement_started, true) {
            return None;
        }
        Some(self.key(step, "attempt"))
    }

    fn is_current(&self, step: u64, number: u64) -> bool {
        self.attempt
            .as_ref()
            .is_some_and(|attempt| (attempt.step, attempt.number) == (step, number))
    }

    fn key(&self, step: u64, suffix: &str) -> String {
        format!("live:{}:{step}:{suffix}", self.attachment.run.run_id)
    }

    fn item(&self, step: u64, suffix: &str, started_at: f64, details: LiveKind) -> LiveItem {
        LiveItem {
            key: self.key(step, suffix),
            run_id: self.attachment.run.run_id.clone(),
            step,
            started_at,
            details,
        }
    }

    fn reuse_lease(&mut self, sample: ConfirmedLease) {
        if self.muted.load(Ordering::Acquire) || sample.revision <= self.attachment.opened_revision {
            return;
        }
        if let Some(until) = sample.usable_until(Instant::now()) {
            if sample.sampled_from <= self.lease_confirmed_from {
                return;
            }
            self.lease_confirmed_from = sample.sampled_from;
            self.recheck_at = until;
        }
    }

    async fn progress_authorized(&mut self) -> bool {
        if self.muted.load(Ordering::Relaxed) || self.binding.is_none() {
            return false;
        }
        if Instant::now() >= self.recheck_at {
            let sampled_from = Instant::now();
            let result = timeout(
                OPERATION_BUDGET,
                held_for(
                    &self.store,
                    &self.attachment,
                    PUBLICATION_LEASE_MARGIN_SECONDS,
                    self.trace.as_deref(),
                ),
            )
            .await;
            if !matches!(result, Ok(true)) {
                self.muted.store(true, Ordering::Relaxed);
                return false;
            }
            self.lease_confirmed_from = sampled_from;
            self.recheck_at = Instant::now() + LEASE_RECHECK_INTERVAL;
        }
        !self.muted.load(Ordering::Relaxed)
    }

    async fn apply(&mut self, step: u64, operation: LiveOperation) {
        if self.progress_authorized().await {
            self.apply_authorized(step, operation).await;
        }
    }

    async fn apply_authorized(&mut self, step: u64, operation: LiveOperation) {
        let Some(binding) = &self.binding else { return; };
        let run = &self.attachment.run;
        let mutation = LiveMutation {
            binding: binding.clone(), run_id: run.run_id.clone(), step: Some(step),
            operation: LiveChange::Apply(operation),
        };
        let publish = self.bus.publish_progress(target(run), mutation, &mut self.confirmed_preview);
        if !matches!(timeout(OPERATION_BUDGET, publish).await, Ok(Ok(outcome)) if published_observation(outcome)) {
            self.muted.store(true, Ordering::Relaxed);
        }
    }

    async fn replace_model_progress(&mut self, keys: Vec<String>, item: LiveItem, remove_first: bool) {
        if !self.progress_authorized().await {
            return;
        }
        let Some(binding) = &self.binding else { return; };
        let result = timeout(OPERATION_BUDGET, self.bus.try_model_transition(
            target(&self.attachment.run), binding, &keys, &item, remove_first, &mut self.confirmed_preview,
        )).await;
        match result {
            Ok(Ok(None)) => {
                let step = item.step;
                let remove = LiveOperation::Remove { keys };
                let put = LiveOperation::Put { item };
                let operations = if remove_first { [remove, put] } else { [put, remove] };
                for operation in operations {
                    self.apply(step, operation).await;
                }
            }
            Ok(Ok(Some(outcome))) if published_observation(outcome) => (),
            _ => self.muted.store(true, Ordering::Relaxed),
        }
    }

    async fn retire_mcp(&self, identities: Vec<LiveIdentity>) {
        if !identities.is_empty() {
            self.emit_mutation(None, LiveChange::RetireItems { identities }).await;
        }
    }

    async fn emit_mutation(
        &self,
        step: Option<u64>,
        operation: LiveChange,
    ) -> Option<PublishOutcome> {
        let event = ObservationEvent::Live(LiveMutation {
            binding: self.binding.clone()?,
            run_id: self.attachment.run.run_id.clone(),
            step,
            operation,
        });
        self.emit(event).await
    }

    async fn emit(&self, event: ObservationEvent) -> Option<PublishOutcome> {
        timeout(
            OPERATION_BUDGET,
            self.bus
                .publish_observation(target(&self.attachment.run), event),
        )
        .await
        .ok()?
        .ok()
    }

    async fn compaction_dispatched(&mut self, item: LiveItem) {
        if self.muted.load(Ordering::Relaxed)
            || self
                .compaction
                .as_ref()
                .is_some_and(|active| active.key == item.key)
        {
            return;
        }
        self.flush().await;
        self.compaction = Some(LiveIdentity::from(&item));
        // A summary queued behind model progress still needs the original execution right.
        self.recheck_at = Instant::now();
        self.apply(item.step, LiveOperation::Put { item }).await;
    }

    async fn compaction_committed(&mut self, step: u64, key: &str, commit: ConfirmedCommit) {
        self.flush().await;
        if !self.publish_docs(&commit).await {
            return;
        }
        if self
            .compaction
            .as_ref()
            .is_some_and(|active| active.step == step && active.key == key)
            && let Some(identity) = self.compaction.take()
        {
            self.emit_mutation(
                Some(step),
                LiveChange::RetireItems {
                    identities: vec![identity],
                },
            )
            .await;
        }
    }

    async fn tools_committed(&mut self, calls: Vec<String>, commit: ConfirmedCommit) {
        self.flush().await;
        self.closed_tools.extend(calls.iter().cloned());
        self.publish_tool_commit(calls, commit).await;
    }

    async fn publish_tool_commit(&mut self, calls: Vec<String>, commit: ConfirmedCommit) {
        let cleaned = self.publish_docs(&commit).await && self.retire_tools(&calls).await;
        if cleaned {
            self.tool_offsets.retain(|(_, call), _| !calls.contains(call));
        } else {
            // Reuse the supported docs revision cue after a projection or bus failure.
            // The retry is local to this writer's binding and bounded by its tracked calls.
            self.tool_repairs.push_back((calls, ConfirmedCommit { cue: None, ..commit }));
            self.tool_retry_at.get_or_insert_with(|| Instant::now() + Duration::from_millis(250));
        }
    }

    async fn retire_tools(&self, calls: &[String]) -> bool {
        let Some(binding) = &self.binding else { return true; };
        let target = target(&self.attachment.run);
        let snapshot = timeout(OPERATION_BUDGET, self.bus.stop_snapshot(target)).await;
        let Ok(Ok(snapshot)) = snapshot else { return false; };
        let Some((current, snapshot)) = snapshot else { return true; };
        if &current != binding {
            return true;
        }
        let identities: Vec<_> = snapshot.items.values().filter(|item| {
            item.run_id == self.attachment.run.run_id && match &item.details {
                LiveKind::ToolOutput { call_id, .. } =>
                    calls.contains(call_id) && self.tool_offsets.contains_key(&(item.step, call_id.clone())),
                LiveKind::ToolProgress { call_id, .. } => calls.contains(call_id),
                _ => false,
            }
        }).map(LiveIdentity::from).collect();
        if identities.is_empty() {
            return true;
        }
        self.emit_mutation(None, LiveChange::RetireItems { identities })
            .await.is_some_and(published_observation)
    }

    async fn publish_docs(&self, commit: &ConfirmedCommit) -> bool {
        let published = match &commit.cue {
            Some(cue) => timeout(
                OPERATION_BUDGET,
                committed_docs::publish(
                    &self.store,
                    self.bus.as_ref(),
                    target(&self.attachment.run),
                    cue.clone(),
                ),
            )
            .await
            .ok()
            .and_then(Result::ok),
            None => {
                self.emit(ObservationEvent::Docs {
                    revision: commit.revision,
                })
                .await
            }
        };
        published.is_some_and(published_observation)
    }

    fn seal_step(&mut self, step: u64) {
        self.retired_step = self.retired_step.max(step);
        self.confirmed_preview = None;
        if self.pending.as_ref().is_some_and(|delta| delta.step <= self.retired_step) {
            self.pending = None;
        }
        if self.pending_call.as_ref().is_some_and(|delta| delta.step <= self.retired_step) {
            self.pending_call = None;
        }
        if self.retry.as_ref().is_some_and(|retry| retry.step <= self.retired_step) {
            self.retry = None;
        }
    }

    fn request_repair(&self, revision: i64, retire: RunLiveCommit) {
        if let Some(repair) = &self.repair {
            repair.request(&self.attachment.run, revision, retire, self.binding.as_ref());
        }
    }

    async fn committed(&mut self, commit: ConfirmedCommit) {
        if let RunLiveCommit::Step(step) = commit.retire {
            let preview = self.confirmed_preview.take();
            self.seal_step(step);
            if !self.commit_step(step, &commit, preview).await {
                self.request_repair(commit.revision, commit.retire);
            }
            return;
        }
        if commit.retire == RunLiveCommit::Ended
            && let Some(binding) = &self.binding
            && let Some(preview) = self.confirmed_preview.take()
        {
            let run = &self.attachment.run;
            let docs = commit.cue.as_ref()
                .and_then(|cue| cue.ready(target(run)))
                .filter(|docs| docs.coverage().to_rev == commit.revision);
            // The last acknowledgment is only a traffic hint. Redis checks
            // current interest before retiring anything without documents.
            if !preview.published || docs.is_some() {
                let packet = if preview.published { docs.map(AsRef::as_ref) } else { None };
                let finish = self.bus.try_finish_preview(target(run), binding, &run.run_id, &preview, packet);
                match timeout(OPERATION_BUDGET, finish).await {
                    Ok(Ok(true)) => return,
                    Ok(Ok(false)) => {}
                    _ => {
                        self.request_repair(commit.revision, commit.retire);
                        return;
                    }
                }
            }
        }
        if !self.publish_docs(&commit).await {
            self.request_repair(commit.revision, commit.retire);
        } else if commit.retire == RunLiveCommit::Ended {
            self.emit_mutation(None, LiveChange::RetireRun {
                run_id: self.attachment.run.run_id.clone(),
            }).await;
        }
    }

    async fn commit_step(&self, step: u64, commit: &ConfirmedCommit, preview: Option<ConfirmedPreview>) -> bool {
        use crate::message_bus::{StepCapture, StepRemoval};
        let run = &self.attachment.run;
        let Some(binding) = &self.binding else { return self.publish_docs(commit).await; };
        if let Some(base) = preview.as_ref().filter(|base| base.published)
            && let Some(cue) = &commit.cue
            && let Some(docs) = cue.ready(target(run))
            && docs.coverage().to_rev == commit.revision
        {
            let publish = self.bus.try_publish_step(target(run), binding, &run.run_id, step, base, docs);
            match timeout(OPERATION_BUDGET, publish).await {
                Ok(Ok(true)) => return true,
                Ok(Ok(false)) => {}
                _ => return false,
            }
        }
        let capture = self.bus.try_capture_step(target(run), binding, &run.run_id, step, preview);
        let identities = match timeout(OPERATION_BUDGET, capture).await {
            Ok(Ok(Some(StepCapture { watched, identities, remove }))) => {
                // A skipped preflight and the deferred removal cannot straddle
                // a first subscription. In that case the provider refuses the
                // write and we publish docs before retrying exact identities.
                if watched {
                    let published = if let Some(cue) = &commit.cue {
                        let publish = committed_docs::publish_watched(
                            &self.store, self.bus.as_ref(), target(run), cue.clone(),
                        );
                        matches!(timeout(OPERATION_BUDGET, publish).await,
                            Ok(Ok(result)) if published_observation(result.outcome))
                    } else {
                        self.publish_docs(commit).await
                    };
                    if !published { return false; }
                }
                let Some(remove) = remove else { return true; };
                match timeout(OPERATION_BUDGET, remove).await {
                    Ok(Ok(StepRemoval::Applied)) => return true,
                    Ok(Ok(StepRemoval::Conflict)) => {
                        if !watched && !self.publish_docs(commit).await { return false; }
                    }
                    _ => return false,
                }
                identities
            }
            Ok(Ok(None)) => {
                let identities = self.retirable_items(step).await;
                if !self.publish_docs(commit).await { return false; }
                identities
            }
            _ => return false,
        };
        identities.is_empty() || self.emit_mutation(Some(step), LiveChange::RetireItems { identities })
            .await.is_some_and(published_observation)
    }

    async fn retirable_items(&self, step: u64) -> Vec<LiveIdentity> {
        if self.binding.is_none() {
            return Vec::new();
        }
        let snapshot = timeout(
            OPERATION_BUDGET,
            self.bus.observation_snapshot(target(&self.attachment.run)),
        )
        .await;
        let Ok(Ok(snapshot)) = snapshot else {
            return Vec::new();
        };
        snapshot.model_identities(&self.attachment.run.run_id, step)
    }
}

impl Fragment {
    fn suffix(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Thinking => "thinking",
        }
    }
}

impl Attempt {
    fn fragment(&self, fragment: Fragment) -> &FragmentState {
        match fragment {
            Fragment::Text => &self.text,
            Fragment::Thinking => &self.thinking,
        }
    }

    fn fragment_mut(&mut self, fragment: Fragment) -> &mut FragmentState {
        match fragment {
            Fragment::Text => &mut self.text,
            Fragment::Thinking => &mut self.thinking,
        }
    }
}

fn epoch_seconds() -> f64 {
    SystemTime::UNIX_EPOCH
        .elapsed()
        .map_or(0.0, |elapsed| elapsed.as_secs_f64())
}

fn ceiling_seconds(duration: Duration) -> u64 {
    duration
        .as_secs()
        .saturating_add(u64::from(duration.subsec_nanos() != 0))
}

#[cfg(test)]
mod tests;
