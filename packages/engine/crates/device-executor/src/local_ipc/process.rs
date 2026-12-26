//! The registry owns background resource identity. Each worker exclusively owns
//! the original child and its merged output until observation and cleanup end.

#[path = "process_log.rs"]
mod process_log;
#[path = "process_stream.rs"]
mod process_stream;

pub(super) use process_stream::Streams;

use std::{
    collections::HashMap,
    io::{self, Read, Write},
    os::fd::OwnedFd,
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex, MutexGuard,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use rustix::event::PollFlags;
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};

use super::{
    Fault, exec_control::Execution, exit_fact::ExitFact, files, job,
    launch::{self, Started},
    process_end::{End, EndState, check_observation, epoch_seconds, invalid_cursor, not_found, status_fields, termination_fields, wait_fields},
    shell, valid_id,
};
use process_log::{Archive, Chunk, Inode, Sink, Window};

pub(super) const OPERATIONS: &[&str] = &[
    "process.status",
    "process.log",
    "process.wait",
    "process.terminate",
];
const RETAINED_LIMIT: usize = 32;
const ARCHIVE_LIMIT: usize = 4096;
const RETIRE_AFTER: Duration = Duration::from_secs(4);
const ARCHIVE_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const WAIT_TICK: Duration = Duration::from_millis(20);
const DRAIN: Duration = Duration::from_millis(350);
const CHECK_GROUP: Duration = Duration::from_millis(750);
const STOP_REPLY_LIMIT: Duration = Duration::from_secs(4);
const SHUTDOWN_LIMIT: Duration = Duration::from_secs(4);
const MAX_READ: usize = 256 * 1024;
const MAX_WAIT_MS: u64 = 30_000;
const OUTPUT_CHUNK: usize = 16 * 1024;

pub(super) use super::exec_control::Call;

struct Origin {
    runtime_instance_id: String,
    subject: String,
    start_request_id: String,
    log_root: PathBuf,
}

impl Origin {
    fn owns(&self, call: Call<'_>) -> bool {
        self.runtime_instance_id == call.runtime_instance_id
            && self.subject == call.subject
    }
}

pub(super) struct Start {
    id: String,
    origin: Origin,
    log_root_dir: Option<OwnedFd>,
}

#[derive(Default)]
pub(super) struct Processes {
    registry: Mutex<Registry>,
}

#[derive(Default)]
struct Registry {
    records: HashMap<String, Record>,
    archives: HashMap<String, Arc<Retired>>,
    unverified_groups: u64,
    closed: bool,
}

struct Record {
    origin: Origin,
    shared: Arc<Shared>,
    worker: JoinHandle<()>,
}

struct Retired {
    origin: Origin,
    archive: Archive,
    next: u64,
    result: End,
    started_at: f64,
    timing: (Option<f64>, Option<f64>),
    log_path: String,
    retired: Instant,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Control {
    Run,
    Terminate,
    Close,
}

struct View {
    control: Control,
    output: Window,
    stream_waiters: HashMap<String, super::observation_lane::Wake>,
    log_path: String,
    log_inode: Option<Inode>,
    log_complete: bool,
    archive: Option<Archive>,
    end: Option<End>,
    unverified: bool,
    signaled_on_close: bool,
}

struct Shared {
    view: Mutex<View>,
    changed: Condvar,
    wall_start: f64,
    monotonic_start: Instant,
    managed: bool,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, View> {
        self.view.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn wait<'a>(
        &'a self,
        view: MutexGuard<'a, View>,
        deadline: Option<Instant>,
    ) -> MutexGuard<'a, View> {
        let wait = deadline.map_or(WAIT_TICK, |deadline| {
            deadline
                .saturating_duration_since(Instant::now())
                .min(WAIT_TICK)
        });
        self.changed
            .wait_timeout(view, wait)
            .unwrap_or_else(|error| error.into_inner())
            .0
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProcessParams {
    process_id: String,
    #[serde(default, deserialize_with = "files::present")]
    original_runtime_instance_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogParams {
    process_id: String,
    offset: u64,
    max_bytes: usize,
    wait_ms: u64,
    follow: bool,
}

impl Processes {
    pub(super) fn prepare(&self, call: Call<'_>, root: &str) -> Result<Start, Fault> {
        {
            let mut registry = self.lock();
            registry.ensure_open()?;
            registry.prune();
        }
        let root = files::target(root, ".")?;
        let (log_root, log_root_dir) = match process_log::pin_root(&root) {
            Ok((canonical, directory)) => (canonical, Some(directory)),
            Err(_) => (root, None),
        };
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| {
            Fault::rejected(
                "DEVICE_UNAVAILABLE",
                "Device process identity is unavailable",
            )
        })?;
        let id = format!("lp-{:032x}", u128::from_be_bytes(nonce));
        let origin = Origin {
            runtime_instance_id: call.runtime_instance_id.to_owned(),
            subject: call.subject.to_owned(),
            start_request_id: call.request_id.to_owned(),
            log_root,
        };
        Ok(Start {
            id,
            origin,
            log_root_dir,
        })
    }

    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn foreground(
        &self,
        start: Start,
        mut launch: Started,
        budget: Duration,
        max_output: usize,
        execution: Option<&Execution<'_>>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let budget_deadline = Instant::now() + budget;
        let mut capture = Foreground {
            observation: execution.and_then(Execution::output),
            ..Foreground::default()
        };
        let mut chunk = [0_u8; OUTPUT_CHUNK];
        let mut eof = false;
        let unknown = |_| launch::unknown("Local command result or cleanup is unconfirmed");
        loop {
            if cancelled() {
                return Err(unknown(io::ErrorKind::ConnectionAborted));
            }
            if launch.job.exited().map_err(|error| unknown(error.kind()))? {
                let status = launch.job.reap().map_err(|error| unknown(error.kind()))?;
                capture
                    .drain(&mut launch.output, max_output)
                    .map_err(|error| unknown(error.kind()))?;
                return Ok(capture.result(max_output, Some(status)));
            }
            let (deadline, reason) = match execution.and_then(Execution::deadline) {
                Some(inbox) if inbox < budget_deadline => (inbox, "inbox"),
                _ => (budget_deadline, "budget"),
            };
            if Instant::now() >= deadline {
                let mut response = capture.result(max_output, None);
                let window = capture.into_window().map_err(|error| unknown(error.kind()))?;
                let (id, log) = self.adopt(start, launch, window, true, cancelled)?;
                response["process_id"] = json!(id);
                response["log_path"] = json!(log);
                response["reason"] = json!(reason);
                return Ok(response);
            }
            if eof {
                job::pause(deadline).map_err(|error| unknown(error.kind()))?;
                continue;
            }
            match launch.output.read(&mut chunk) {
                Ok(0) => eof = true,
                Ok(count) => capture
                    .push(&chunk[..count], max_output)
                    .map_err(|error| unknown(error.kind()))?,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    job::wait_io(&launch.output, PollFlags::IN, deadline)
                        .map_err(|error| unknown(error.kind()))?;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                Err(error) => return Err(unknown(error.kind())),
            }
        }
    }

    fn adopt(
        &self,
        start: Start,
        launch: Started,
        mut output: Window,
        managed: bool,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<(String, String), Fault> {
        debug_assert!(valid_id(&start.origin.start_request_id));
        // Serialize opening a log and publishing its active inode so retention
        // always protects the writers of concurrently admitted processes.
        let mut registry = self.lock();
        if registry.closed
            || cancelled()
            || registry.records.contains_key(&start.id)
            || registry.archives.contains_key(&start.id)
        {
            return Err(launch::unknown("Device process enrollment was interrupted"));
        }
        let active: Vec<_> = registry
            .records
            .values()
            .filter_map(|record| record.shared.lock().log_inode)
            .collect();
        let sink = start.log_root_dir.as_ref().and_then(|directory| {
            Sink::open(
                &start.origin.log_root,
                directory,
                &start.id,
                launch.wall_start,
                &active,
                &output,
            )
            .ok()
        });
        let inode = sink.as_ref().map(Sink::inode);
        let log_path = sink
            .as_ref()
            .and_then(|sink| sink.path().to_str())
            .unwrap_or_default()
            .to_owned();
        if cancelled() {
            return Err(launch::unknown("Local process enrollment was interrupted"));
        }
        output.retain_live();
        let shared = Arc::new(Shared {
            view: Mutex::new(View {
                control: Control::Run,
                output,
                stream_waiters: HashMap::new(),
                log_path: log_path.clone(),
                log_inode: inode,
                log_complete: sink.as_ref().is_some_and(Sink::complete),
                archive: None,
                end: None,
                unverified: false,
                signaled_on_close: false,
            }),
            changed: Condvar::new(),
            wall_start: epoch_seconds(launch.wall_start),
            monotonic_start: launch.monotonic_start,
            managed,
        });
        let slot = Arc::clone(&shared);
        let worker = thread::Builder::new()
            .name("local-device-process".into())
            .spawn(move || collect(launch, sink, &slot))
            .map_err(|_| launch::unknown("Local process enrollment or cleanup is unconfirmed"))?;
        let id = start.id;
        registry.records.insert(
            id.clone(),
            Record {
                origin: start.origin,
                shared,
                worker,
            },
        );
        Ok((id, log_path))
    }

    pub(super) fn operate(
        &self,
        operation: &str,
        raw: &RawValue,
        call: Call<'_>,
        streams: Option<&Streams>,
        recheck_admission: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        if operation == "process.log" {
            let input: LogParams = files::parse(raw)?;
            if !(1..=MAX_READ).contains(&input.max_bytes) || input.wait_ms > MAX_WAIT_MS {
                return Err(files::invalid(
                    "Device process log request is outside the contract bounds",
                ));
            }
            let record = self.lookup(&input.process_id, call)?;
            recheck_admission()?;
            if input.follow {
                return streams
                    .ok_or_else(|| files::unsupported("Process follow is unavailable on this Device binding"))?
                    .open(call.subject, input, record);
            }
            return record.log(&input, cancelled);
        }
        let input: ProcessParams = files::parse(raw)?;
        super::check_original_runtime(input.original_runtime_instance_id.as_deref(), call.runtime_instance_id)?;
        let record = self.lookup(&input.process_id, call)?;
        recheck_admission()?;
        match operation {
            "process.status" => record.status(&input.process_id),
            "process.wait" => record.wait(&input.process_id, cancelled),
            "process.terminate" => record.terminate(&input.process_id, cancelled),
            _ => Err(files::unsupported(
                "Device process operation is unavailable",
            )),
        }
    }

    fn lookup(&self, id: &str, call: Call<'_>) -> Result<Lookup, Fault> {
        // Clone the authority-checked view, then release the registry lock.
        // Lifecycle controls and fresh launches must be able to run during a wait.
        let mut registry = self.lock();
        registry.ensure_open()?;
        registry.prune();
        registry.find(id, call)
    }

    pub(super) fn finish(&self) -> bool {
        self.lock().finish()
    }
}

impl Registry {
    fn ensure_open(&self) -> Result<(), Fault> {
        if self.closed {
            return Err(Fault::rejected(
                "DEVICE_UNAVAILABLE",
                "Device process owner closed",
            ));
        }
        Ok(())
    }

    fn find(&self, id: &str, call: Call<'_>) -> Result<Lookup, Fault> {
        if !valid_id(id) {
            return Err(files::invalid("Invalid Device process identity"));
        }
        if let Some(record) = self.records.get(id) {
            return if record.origin.owns(call) {
                Ok(Lookup::Live(Arc::clone(&record.shared)))
            } else {
                Err(not_found())
            };
        }
        if let Some(record) = self.archives.get(id)
            && record.origin.owns(call)
        {
            return Ok(Lookup::Archived(Arc::clone(record)));
        }
        Err(not_found())
    }

    fn prune(&mut self) {
        let mut finished: Vec<_> = self
            .records
            .iter()
            .filter_map(|(id, record)| {
                if !record.worker.is_finished() {
                    return None;
                }
                Some((record.shared.lock().end.map(|end| end.retired), id.clone()))
            })
            .collect();
        finished.sort_unstable();
        let excess = finished.len().saturating_sub(RETAINED_LIMIT);
        for (index, (ended, id)) in finished.into_iter().enumerate() {
            if (index < excess || ended.is_none_or(|time| time.elapsed() >= RETIRE_AFTER))
                && let Some(record) = self.records.remove(&id)
            {
                self.retire(id, record);
            }
        }
        self.archives
            .retain(|_, entry| entry.retired.elapsed() < ARCHIVE_RETENTION);
        if self.archives.len() > ARCHIVE_LIMIT {
            let mut records: Vec<_> = self
                .archives
                .iter()
                .map(|(id, record)| (record.retired, id.clone()))
                .collect();
            records.sort_unstable();
            let excess = records.len() - ARCHIVE_LIMIT;
            for (_, id) in records.into_iter().take(excess) {
                self.archives.remove(&id);
            }
        }
    }

    fn retire(&mut self, id: String, record: Record) {
        let worker_panic = record.worker.join().is_err();
        let mut view = record.shared.lock();
        if record.shared.managed && (worker_panic || view.unverified) {
            self.unverified_groups = self.unverified_groups.saturating_add(1);
        }
        if let (Some(archive), Some(result)) = (view.archive.take(), view.end) {
            self.archives.insert(
                id,
                Arc::new(Retired {
                    origin: record.origin,
                    archive,
                    result,
                    next: view.output.next(),
                    started_at: record.shared.wall_start,
                    timing: result.timing(record.shared.monotonic_start),
                    log_path: view.log_path.clone(),
                    retired: result.retired,
                }),
            );
        }
    }

    pub(super) fn finish(&mut self) -> bool {
        if std::mem::replace(&mut self.closed, true) {
            return self.unverified_groups == 0;
        }
        for record in self.records.values() {
            let mut view = record.shared.lock();
            if view.control == Control::Run {
                view.control = Control::Close;
            }
            record.shared.changed.notify_all();
        }
        let deadline = Instant::now() + SHUTDOWN_LIMIT;
        while self
            .records
            .values()
            .any(|record| !record.worker.is_finished())
            && Instant::now() < deadline
        {
            if job::pause(deadline).is_err() {
                break;
            }
        }
        let mut signals_sent = 0;
        for (_, record) in self.records.drain() {
            let worker_unconfirmed = !record.worker.is_finished() || record.worker.join().is_err();
            if record.shared.managed {
                let view = record.shared.lock();
                signals_sent += u64::from(view.signaled_on_close);
                if worker_unconfirmed || view.unverified {
                    self.unverified_groups = self.unverified_groups.saturating_add(1);
                }
            }
        }
        self.archives.clear();
        if self.unverified_groups == 0 {
            return true;
        }
        let report = json!({
            "kind":"runtime_cleanup",
            "cleanup_status":"cleanup_unverified",
            "reason":"group_ownership_unverifiable",
            "unverified_groups":self.unverified_groups,
            "signals_sent":signals_sent,
        });
        let _ = writeln!(io::stderr().lock(), "{report}");
        false
    }
}

impl Drop for Processes {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

enum Lookup {
    Live(Arc<Shared>),
    Archived(Arc<Retired>),
}

impl Lookup {
    fn log(&self, input: &LogParams, cancelled: &dyn Fn() -> bool) -> Result<Value, Fault> {
        match self {
            Self::Live(shared) => {
                let mut view = shared.lock();
                if input.offset > view.output.next() {
                    return Err(invalid_cursor());
                }
                let deadline = Instant::now() + Duration::from_millis(input.wait_ms);
                while input.offset == view.output.next()
                    && view.end.is_none()
                    && Instant::now() < deadline
                {
                    check_observation(cancelled)?;
                    view = shared.wait(view, Some(deadline));
                }
                check_observation(cancelled)?;
                let chunk = view.output.read(input.offset, input.max_bytes);
                log_result(
                    &input.process_id,
                    chunk,
                    view.output.next(),
                    view.end,
                    view.log_complete,
                )
            }
            Self::Archived(record) => {
                if input.offset > record.next {
                    return Err(invalid_cursor());
                }
                check_observation(cancelled)?;
                let chunk = record
                    .archive
                    .read(input.offset, input.max_bytes, record.next)
                    .map_err(|_| not_found())?;
                log_result(
                    &input.process_id,
                    chunk,
                    record.next,
                    Some(record.result),
                    record.archive.complete,
                )
            }
        }
    }

    fn status(&self, id: &str) -> Result<Value, Fault> {
        match self {
            Self::Live(shared) => {
                let view = shared.lock();
                let timing = view
                    .end
                    .map_or((None, None), |end| end.timing(shared.monotonic_start));
                Ok(status_fields(
                    id,
                    view.end,
                    &view.log_path,
                    shared.wall_start,
                    timing,
                    (view.output.base(), view.output.next(), view.log_complete),
                ))
            }
            Self::Archived(record) => {
                record.archive.verify().map_err(|_| not_found())?;
                Ok(status_fields(
                    id,
                    Some(record.result),
                    &record.log_path,
                    record.started_at,
                    record.timing,
                    (
                        record.archive.base(record.next),
                        record.next,
                        record.archive.complete,
                    ),
                ))
            }
        }
    }

    fn wait(&self, id: &str, cancelled: &dyn Fn() -> bool) -> Result<Value, Fault> {
        match self {
            Self::Live(shared) => {
                let mut view = shared.lock();
                loop {
                    check_observation(cancelled)?;
                    if let Some(end) = view.end {
                        return Ok(wait_fields(
                            id,
                            Some(end),
                            &view.log_path,
                            shared.wall_start,
                            end.timing(shared.monotonic_start),
                        ));
                    }
                    view = shared.wait(view, None);
                }
            }
            Self::Archived(record) => {
                check_observation(cancelled)?;
                record.archive.verify().map_err(|_| not_found())?;
                Ok(wait_fields(
                    id,
                    Some(record.result),
                    &record.log_path,
                    record.started_at,
                    record.timing,
                ))
            }
        }
    }

    fn terminate(&self, id: &str, cancelled: &dyn Fn() -> bool) -> Result<Value, Fault> {
        check_observation(cancelled)?;
        match self {
            Self::Archived(record) => Ok(termination_fields(id, Some(record.result), false)),
            Self::Live(shared) => {
                let mut view = shared.lock();
                if view.end.is_some() {
                    return Ok(termination_fields(id, view.end, false));
                }
                view.control = Control::Terminate;
                shared.changed.notify_all();
                let deadline = Instant::now() + STOP_REPLY_LIMIT;
                while view.end.is_none() && Instant::now() < deadline {
                    if cancelled() {
                        return Err(launch::unknown(
                            "Local process termination acknowledgement was interrupted",
                        ));
                    }
                    view = shared.wait(view, Some(deadline));
                }
                Ok(termination_fields(id, view.end, true))
            }
        }
    }
}

fn log_result(
    id: &str,
    chunk: Chunk,
    next: u64,
    end: Option<End>,
    complete: bool,
) -> Result<Value, Fault> {
    let at_end = chunk.next() == next;
    if at_end && chunk.bytes.is_empty() && end.is_some_and(|end| end.observed.is_none()) {
        return Err(Fault::rejected(
            "PROCESS_NOT_FOUND",
            "Local process exit observation is no longer available",
        ));
    }
    let exited = at_end && end.is_some_and(|end| end.observed.is_some());
    Ok(
        json!({"mode":"snapshot", "process_id":id, "base_offset":chunk.base,
        "next_offset":chunk.next(), "data_b64":STANDARD.encode(chunk.bytes),
        "exited":exited,"log_complete":complete}),
    )
}


/// The same bounded window moves to the background process owner at handoff.
pub(super) struct ForegroundOutput {
    window: Mutex<Option<Window>>,
    changed: Condvar,
}

impl Default for ForegroundOutput {
    fn default() -> Self {
        Self {
            window: Mutex::new(Some(Window::default())),
            changed: Condvar::new(),
        }
    }
}

impl ForegroundOutput {
    pub(super) fn append(&self, bytes: &[u8]) -> io::Result<()> {
        let mut window = self.window.lock().unwrap();
        window.as_mut().ok_or(io::ErrorKind::BrokenPipe)?.append(bytes)?;
        self.changed.notify_all();
        Ok(())
    }

    pub(super) fn retire(&self) {
        drop(self.take_window());
    }

    fn take_window(&self) -> Option<Window> {
        let window = self.window.lock().unwrap().take();
        self.changed.notify_all();
        window
    }

    pub(super) fn read(
        &self,
        offset: u64,
        max_bytes: usize,
        deadline: Instant,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<(u64, Vec<u8>)>, Fault> {
        let mut current = self.window.lock().unwrap();
        loop {
            let Some(window) = current.as_ref().filter(|_| !cancelled()) else {
                return Ok(None);
            };
            if offset > window.next() {
                return Err(invalid_cursor());
            }
            let now = Instant::now();
            if window.next() > offset || now >= deadline {
                let chunk = window.read(offset, max_bytes);
                return Ok(Some((chunk.base, chunk.bytes)));
            }
            current = self.changed.wait_timeout(current, (deadline - now).min(WAIT_TICK)).unwrap().0;
        }
    }
}

#[derive(Default)]
struct Foreground<'a> {
    window: Window,
    observation: Option<&'a ForegroundOutput>,
    prefix: Vec<u8>,
    truncated: bool,
}

impl Foreground<'_> {
    fn push(&mut self, bytes: &[u8], limit: usize) -> io::Result<()> {
        match self.observation {
            Some(observation) => observation.append(bytes)?,
            None => self.window.append(bytes)?,
        }
        let keep = bytes.len().min(limit - self.prefix.len());
        self.prefix.extend_from_slice(&bytes[..keep]);
        self.truncated |= keep < bytes.len();
        Ok(())
    }

    fn into_window(self) -> io::Result<Window> {
        match self.observation {
            Some(observation) => observation.take_window().ok_or(io::ErrorKind::BrokenPipe.into()),
            None => Ok(self.window),
        }
    }

    fn drain(&mut self, reader: &mut impl Read, limit: usize) -> io::Result<()> {
        let mut bytes = [0_u8; OUTPUT_CHUNK];
        for _ in 0..128 {
            match reader.read(&mut bytes) {
                Ok(0) => return Ok(()),
                Ok(count) => self.push(&bytes[..count], limit)?,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                Err(error) => return Err(error),
            }
        }
        self.truncated = true;
        Ok(())
    }

    fn result(&self, limit: usize, status: Option<ExitFact>) -> Value {
        let text = String::from_utf8_lossy(&self.prefix);
        let clipped = shell::json_output_limit(&text, limit);
        json!({
            "outcome":status.map_or("backgrounded", |status| if status.success() { "completed" } else { "failed" }),
            "exit_code":status.and_then(ExitFact::shown_code), "output":&text[..clipped],
            "truncated":self.truncated || clipped != text.len(),
            "timed_out":false, "backgrounded":status.is_none(),
        })
    }
}

struct Collector<'a> {
    output: Option<io::PipeReader>,
    sink: Option<Sink>,
    shared: &'a Shared,
    output_ok: bool,
    buffer: [u8; OUTPUT_CHUNK],
}

impl Collector<'_> {
    fn read_once(&mut self, deadline: Instant) {
        let Some(reader) = self.output.as_mut() else {
            let _ = job::pause(deadline);
            return;
        };
        match reader.read(&mut self.buffer) {
            Ok(0) => {
                self.output.take();
            }
            Ok(count) => {
                let bytes = &self.buffer[..count];
                let fold = {
                    let mut view = self.shared.lock();
                    if view.output.append(bytes).is_err() {
                        self.output_ok = false;
                        self.output.take();
                        return;
                    }
                    self.sink
                        .as_ref()
                        .and_then(|sink| sink.fold_with(count, &view.output))
                };
                if let Some(sink) = self.sink.as_mut()
                    && sink.append(bytes, fold).is_err()
                {
                    self.sink.take();
                }
                let mut view = self.shared.lock();
                view.log_inode = self.sink.as_ref().map(Sink::inode);
                view.log_complete = self.sink.as_ref().is_some_and(Sink::complete);
                self.shared.changed.notify_all();
                let waiters = std::mem::take(&mut view.stream_waiters);
                drop(view);
                for wake in waiters.into_values() {
                    wake();
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                if job::wait_io(reader, PollFlags::IN, deadline).is_err() {
                    self.output.take();
                    self.output_ok = false;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(_) => {
                self.output.take();
                self.output_ok = false;
            }
        }
    }

    fn finalize(
        mut self,
        state: EndState,
        status: Option<ExitFact>,
        observed: Option<(SystemTime, Instant)>,
        unverified: bool,
    ) {
        let complete = self.output.take().is_none() && self.output_ok;
        let archive = self.sink.and_then(|sink| sink.seal(complete).ok());
        let mut view = self.shared.lock();
        view.log_inode = None;
        view.log_complete = archive.as_ref().is_some_and(|archive| archive.complete);
        view.archive = archive;
        view.end = Some(End {
            state,
            code: status.and_then(ExitFact::shown_code),
            observed,
            retired: Instant::now(),
        });
        view.unverified = unverified;
        self.shared.changed.notify_all();
        let waiters = std::mem::take(&mut view.stream_waiters);
        drop(view);
        for wake in waiters.into_values() {
            wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_ipc::exit_fact::of_status;
    use std::{fs, os::unix::process::ExitStatusExt, process::ExitStatus};

    // @scenario process-log-rewrite-io-error@34fac76a28fd3b58
    // @scenario process-log-archive@f5e88d2a7b5e12d1
    #[test]
    fn a_failed_log_rewrite_preserves_output_and_exit_facts() {
        const CAP: usize = 2 * 1024 * 1024;
        let fixture = tempfile::tempdir().unwrap();
        let (root, root_fd) = process_log::pin_root(fixture.path()).unwrap();
        let before = vec![b'a'; CAP - 1];
        let mut output = Window::default();
        output.append(&before).unwrap();
        let mut sink =
            Sink::open(&root, &root_fd, "fixture", SystemTime::now(), &[], &output).unwrap();
        let path = sink.path().to_owned();
        let inode = sink.inode();
        assert!(sink.complete());
        assert_eq!(fs::metadata(&path).unwrap().len(), (CAP - 1) as u64);
        sink.replace_writer_with_read_only_descriptor().unwrap();

        output.retain_live();
        let shared = Shared {
            view: Mutex::new(View {
                control: Control::Run,
                output,
                stream_waiters: HashMap::new(),
                log_path: path.to_str().unwrap().to_owned(),
                log_inode: Some(inode),
                log_complete: true,
                archive: None,
                end: None,
                unverified: false,
                signaled_on_close: false,
            }),
            changed: Condvar::new(),
            wall_start: 0.0,
            monotonic_start: Instant::now(),
            managed: false,
        };
        let (pipe, mut writer) = io::pipe().unwrap();
        let mut collector = Collector {
            output: Some(pipe),
            sink: Some(sink),
            shared: &shared,
            output_ok: true,
            buffer: [0; OUTPUT_CHUNK],
        };
        writer.write_all(b"b").unwrap();
        collector.read_once(Instant::now() + WAIT_TICK);
        assert!(collector.sink.is_none());
        assert!(collector.output_ok);
        {
            let view = shared.lock();
            assert_eq!(view.output.next(), CAP as u64);
            assert!(!view.log_complete);
            assert!(view.log_inode.is_none());
            assert_eq!(view.log_path, path.to_str().unwrap());
        }

        writer.write_all(b"cd").unwrap();
        drop(writer);
        collector.read_once(Instant::now() + WAIT_TICK);
        collector.read_once(Instant::now() + WAIT_TICK);
        assert!(collector.output.is_none());
        collector.finalize(
            EndState::Exited,
            Some(of_status(ExitStatus::from_raw(7 << 8))),
            Some((SystemTime::now(), Instant::now())),
            false,
        );
        let view = shared.lock();
        let tail = view.output.read((CAP - 2) as u64, 4);
        assert_eq!(tail.base, (CAP - 2) as u64);
        assert_eq!(tail.next(), (CAP + 2) as u64);
        assert_eq!(tail.bytes, b"abcd");
        let end = view.end.unwrap();
        assert!(matches!(end.state, EndState::Exited));
        assert_eq!(end.code, Some(7));
        assert_eq!(view.log_path, path.to_str().unwrap());
        assert!(view.archive.is_none());
        assert!(!view.log_complete);
        assert!(fs::read(&path).unwrap() == before);
    }
}

fn collect(launch: Started, sink: Option<Sink>, shared: &Shared) {
    let Started {
        mut job, output, ..
    } = launch;
    let mut collector = Collector {
        output: Some(output),
        sink,
        shared,
        output_ok: true,
        buffer: [0; OUTPUT_CHUNK],
    };
    let observation = job.observe_group();
    let mut exit = None;
    let mut stop = None;
    loop {
        let control = shared.lock().control;
        if control == Control::Close && !shared.managed {
            job.release();
            return;
        }
        if control != Control::Run && stop.is_none() {
            stop = Some(job.request_stop());
            if control == Control::Close && matches!(stop, Some(Ok(true))) {
                shared.lock().signaled_on_close = true;
            }
        }
        if exit.is_none() {
            match job.exited() {
                Ok(true) => exit = Some((SystemTime::now(), Instant::now())),
                Ok(false) => (),
                Err(_) => {
                    collector.finalize(
                        EndState::Lost,
                        None,
                        None,
                        shared.managed || stop.is_some(),
                    );
                    return;
                }
            }
        }
        if let Some(observed) = exit
            && (collector.output.is_none() || observed.1.elapsed() >= DRAIN)
        {
            let status = {
                let view = shared.lock();
                if stop.is_none() && view.control != Control::Run {
                    // A stop accepted before reaping still owns this group.
                    continue;
                }
                job.reap().ok()
            };
            // A sandbox wrapper can outlive the leader briefly even on natural exit.
            // After reaping, only observe the group with the same bounded cleanup budget.
            let unverified = (shared.managed || stop.is_some())
                && (status.is_none() || observation.is_none_or(|group| !group.absent(CHECK_GROUP)));
            // The reason a process ended is the stop call's own result. The
            // signal only confirms the stop landed as a kill; it never decides
            // the reason on its own.
            let state = if status.is_none() || (stop.is_some() && unverified) {
                EndState::Lost
            } else if matches!(stop, Some(Ok(true)))
                && status.is_some_and(|status| {
                    status.signal() == Some(rustix::process::Signal::KILL.as_raw())
                })
            {
                EndState::Stopped
            } else {
                EndState::Exited
            };
            let known_status = (!matches!(state, EndState::Lost))
                .then_some(status)
                .flatten();
            collector.finalize(state, known_status, Some(observed), unverified);
            return;
        }
        collector.read_once(Instant::now() + WAIT_TICK);
    }
}
