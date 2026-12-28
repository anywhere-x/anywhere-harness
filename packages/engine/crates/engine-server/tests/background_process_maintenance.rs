//! BP-02 BP-03 BP-07 BP-08 BP-09 BP-11
// @scenario process-log-archive@f5e88d2a7b5e12d1

#[path = "../src/maintenance/background_process.rs"]
mod background_process;

use std::{
    num::NonZeroU16,
    path::PathBuf,
    sync::{Arc, Condvar, Mutex, atomic::{AtomicUsize, Ordering}},
    time::Duration,
};

use anywhere_engine_store::{
    providers::sqlite::SqliteProvider,
    store::{
        CreateSessionWithBackground, CreationBackground,
        LeaseStore, NewSession, PreparedUserMessage, ProductSource, RunCommit,
        ScheduledAdmissionStore,
        RunCommitOutcome, RunCommitRow, RunCommitStore, RunIntakeStore, RunRowKind, SessionAdmission,
        background_process::{BackgroundProcess, BackgroundProcessKey, BackgroundProcessStore, BackgroundSettlementOutcome},
    },
};
use background_process::{
    AuthenticatedDevice, BackgroundProcesses, OBSERVER_SLOTS, ObservationUnavailable, Observe,
    ProcessDevice, ProcessReceipt, ProcessRequest, ProcessTransport, RpcSlot,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use tokio::{sync::{mpsc, watch}, time::timeout};

const AGENT: &str = "main";
const RUN: &str = "fixture-run";
const PRODUCT: ProductSource<'static> = ProductSource {
    product_id: "maintenance-fixture", product_auth_version: 1, product_key_version: 1, expires_at: f64::MAX,
};
const BUDGET: Duration = Duration::from_secs(5);
/// A small bound proves the saturation semantics as completely as the
/// production 512 without parking hundreds of workers.
const SLOTS: usize = 6;

struct Fixture {
    _temporary: tempfile::TempDir,
    path: PathBuf,
    store: SqliteProvider,
    session: String,
}

impl Fixture {
    async fn new() -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let path = temporary.path().join("watcher.db");
        let store = SqliteProvider::open(&path, NonZeroU16::new(4).unwrap()).await.unwrap();
        Connection::open(&path).unwrap().execute(
            "INSERT INTO products (id, name, public_key_pem, created_at)
             VALUES (?1, 'fixture', 'synthetic', '2026-01-01T00:00:00Z')",
            [PRODUCT.product_id],
        ).unwrap();
        let SessionAdmission::Created(session) = store.create_session_current(
            NewSession {
                product: PRODUCT, request_id: "new", main_agent_id: AGENT, metadata: None,
            },
            CreationBackground::default(),
        ).await.unwrap() else { panic!("expected a fresh session"); };
        Self { _temporary: temporary, path, store, session }
    }

    fn open(&self) -> Connection {
        Connection::open(&self.path).unwrap()
    }

    fn key(&self, process_id: &str) -> BackgroundProcessKey {
        BackgroundProcessKey {
            product_id: PRODUCT.product_id.to_owned(),
            session_id: self.session.clone(),
            agent_id: AGENT.into(),
            process_id: process_id.into(),
        }
    }

    async fn process(&self, process_id: &str) -> Option<BackgroundProcess> {
        self.store.background_process(&self.key(process_id)).await.unwrap()
    }

    fn seed_page(&self) {
        self.open().execute(
            "WITH RECURSIVE fixture(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM fixture WHERE n < 39)
             INSERT INTO background_process (product_id, session_id, agent_id, process_id, call_id, device_id,
                 stable_device_id, runtime_instance_id, workspace_id, note, registered_at)
             SELECT ?3, ?1, ?2, printf('p%03d', n), printf('call-%03d', n), 'resolved', 'stable',
                 'runtime-original', 'recorded-workspace', 'test', 1 FROM fixture",
            params![self.session, AGENT, PRODUCT.product_id],
        ).unwrap();
    }

    async fn declare(&self, ids: &[&str]) {
        self.store.submit_pending_message(PreparedUserMessage {
            product: PRODUCT, session_id: &self.session, agent_id: AGENT, request_id: "fixture-input",
            body: "start fixture", title: None, config: &pending_config(&Default::default()), metadata: None,
        }).await.unwrap();
        let lease = self.store.acquire_lease(&self.session, AGENT, "node").await.unwrap().unwrap().token;
        let opened = self.store.open_run(&self.session, AGENT, RUN, &lease).await.unwrap().unwrap();
        let mut rows = vec![
            row(RunRowKind::StepStarted, "step", json!({})),
            row(RunRowKind::ModelCall, "model", json!({
                "outcome":"completed", "attempts":1, "retries":[],
                "message":{"role":"assistant", "content":"", "tool_calls":ids.iter().map(|id| {
                    json!({"id":id, "name":"Bash", "arguments":{}})
                }).collect::<Vec<_>>()},
            })),
        ];
        for id in ids {
            rows.push(row(RunRowKind::ToolDispatched, &format!("dispatch-{id}"), json!({
                "call_id":id, "arguments":{}, "allow_basis":{"kind":"fixture"},
            })));
            rows.push(row(RunRowKind::ToolEnded, &format!("ended-{id}"), json!({
                "call_id":id, "outcome":"completed",
                "message":{"role":"tool", "tool_call_id":id, "content":"fixture backgrounded"},
                "background_process":{
                    "process_id":id, "execution_call_id":format!("{}/{AGENT}/{RUN}/{id}", self.session),
                    "device_id":"resolved", "stable_device_id":"stable", "runtime_instance_id":"runtime-original",
                    "workspace":"recorded-workspace", "note":"fixture", "log_path":"/device/fixture.log", "reason":"budget",
                },
            })));
        }
        let committed = self.store.commit_run(RunCommit {
            product_id: PRODUCT.product_id,
            session_id: &self.session, agent_id: AGENT, run_id: RUN, lease: &lease,
            expected: opened.snapshot.version, rows: &rows,
        }).await.unwrap();
        assert!(matches!(committed, RunCommitOutcome::Committed { .. }));
        assert!(self.store.release_lease(&self.session, AGENT, &lease).await.unwrap());
    }
}

fn row(kind: RunRowKind, key: &str, content: Value) -> RunCommitRow {
    RunCommitRow { kind, source_key: key.into(), content: content.as_object().unwrap().clone() }
}

fn route(runtime: &str) -> AuthenticatedDevice {
    AuthenticatedDevice { device_id: "resolved".into(), stable_device_id: "stable".into(), runtime_instance_id: runtime.into() }
}

fn runtime_ended(id: &str) -> Value {
    json!({"process_id":id, "device_id":"stable", "runtime_instance_id":"runtime-original",
           "reason":"runtime_ended", "wake":false})
}

fn status(id: &str) -> Value {
    json!({"process_id":id, "state":"running", "next_offset":9000})
}

fn log(id: &str, base: u64, next: u64, bytes: &[u8], exited: bool) -> Value {
    json!({"process_id":id, "mode":"snapshot", "base_offset":base, "next_offset":next,
           "data_b64":STANDARD.encode(bytes), "exited":exited})
}

const EXIT_RECEIPTS: [(&str, bool, Option<i64>, &str); 6] = [
    ("exit-zero", false, Some(0), "completed"),
    ("exit-nonzero", false, Some(143), "failed"),
    ("stop-nonzero", true, Some(143), "stopped"),
    ("stop-zero", true, Some(0), "stopped"),
    ("stop-unknown", true, None, "stopped"),
    ("exit-unknown", false, None, "lost"),
];

struct ScriptedDevice {
    blocked: AtomicUsize,
    calls: mpsc::UnboundedSender<(String, ProcessRequest)>,
}

impl ProcessDevice for ScriptedDevice {
    async fn request(
        &self, registered: &BackgroundProcess, binding: Option<&AuthenticatedDevice>,
        request: ProcessRequest, _slot: RpcSlot,
    ) -> Result<ProcessReceipt, ObservationUnavailable> {
        let id = registered.identity.key.process_id.as_str();
        let call = &registered.identity.call_id;
        assert!(call.ends_with(&format!("/{AGENT}/{RUN}/{id}")));
        assert_eq!(registered.workspace_id.as_deref(), Some("recorded-workspace"));
        assert_eq!(registered.identity.device_id, "resolved");
        self.calls.send((id.into(), request)).unwrap();
        let current = route("runtime-original");
        let replacement = route("runtime-successor");
        let (operation, params) = request.wire(&registered.identity, ProcessTransport::Network);
        assert_eq!(params["process_id"], id);
        if request == ProcessRequest::Status {
            assert_eq!(operation, "process.status");
            let (_, local) = request.wire(&registered.identity, ProcessTransport::Local);
            assert_eq!(local, json!({"process_id": id, "original_runtime_instance_id": "runtime-original"}));
            assert_eq!(params["original_device_id"], "stable");
            assert_eq!(params["original_runtime_instance_id"], "runtime-original");
        } else {
            assert_eq!(binding, Some(&current));
            assert!(params.get("original_runtime_instance_id").is_none());
        }
        if let Some(&(_, terminated, exit_code, outcome)) =
            EXIT_RECEIPTS.iter().find(|&&(process, ..)| process == id)
        {
            let output = misleading_log(outcome).as_bytes();
            return match request {
                ProcessRequest::Status => ProcessReceipt::completed(current, request, json!({
                    "process_id": id, "state": "exited", "next_offset": output.len(),
                })),
                ProcessRequest::Wait => ProcessReceipt::completed(current, request, json!({
                    "process_id": id, "terminated": terminated, "exit_code": exit_code,
                    "log_path": "/device/fixture.log",
                })),
                ProcessRequest::Log { offset: 0, max_bytes: 8192, wait_ms: 0 } => {
                    ProcessReceipt::completed(current, request, log(id, 0, output.len() as u64, output, true))
                }
                _ => panic!("unexpected terminal receipt request {id} {request:?}"),
            };
        }
        match (id, request) {
            ("missing", ProcessRequest::Status) => ProcessReceipt::failed(current, "PROCESS_NOT_FOUND"),
            ("quiet", ProcessRequest::Status) => ProcessReceipt::completed(replacement, request, runtime_ended(id)),
            ("transient", ProcessRequest::Status) => match self.blocked.fetch_add(1, Ordering::SeqCst) {
                0 => Err(ObservationUnavailable),
                1 => ProcessReceipt::failed(replacement, "RUNTIME_INSTANCE_MISMATCH"),
                2 => ProcessReceipt::failed(replacement, "PROCESS_NOT_FOUND"),
                3 => {
                    let mut foreign = replacement;
                    foreign.stable_device_id = "another-device".into();
                    ProcessReceipt::completed(foreign, request, runtime_ended(id))
                }
                _ => std::future::pending().await,
            },
            ("completed", ProcessRequest::Status) => ProcessReceipt::completed(current, request, status(id)),
            ("completed", ProcessRequest::Log { offset: 9000, max_bytes: 4096, wait_ms: 1..=30_000 }) => {
                assert_eq!(operation, "process.log");
                assert_eq!(params["follow"], false);
                ProcessReceipt::completed(current, request, log(id, 0, 9000, &[], true))
            }
            ("completed", ProcessRequest::Wait) => ProcessReceipt::completed(current, request, json!({
                "process_id":id, "terminated":false, "exit_code":0, "log_path":"/device/fixture.log",
                "started_at":4.0, "finished_at":3.0, "duration_ms":250.0,
            })),
            ("completed", ProcessRequest::Log { offset: 0, max_bytes: 8192, wait_ms: 0 }) => {
                ProcessReceipt::completed(current, request, log(id, 0, 8192, &vec![b'a'; 8192], false))
            }
            ("completed", ProcessRequest::Log { offset: 4904, max_bytes: 4096, wait_ms: 0 }) => {
                ProcessReceipt::completed(current, request, log(id, 0, 9000, &vec![b'z'; 4096], true))
            }
            _ => panic!("unexpected watcher request {id} {request:?}"),
        }
    }
}

// @scenario process-callback-loss@4dd8378410fe7b9d
#[tokio::test]
async fn recovered_registrations_settle_only_authenticated_terminal_facts() {
    let fixture = Fixture::new().await;
    fixture.declare(&["quiet", "completed", "transient"]).await;
    let (calls, mut requests) = mpsc::unbounded_channel();
    let (notice, mut notices) = mpsc::unbounded_channel();
    let manager = BackgroundProcesses::new(fixture.store.clone(), ScriptedDevice {
        blocked: AtomicUsize::new(0), calls,
    }, move |identity, settled| { notice.send((identity.clone(), settled)).unwrap(); });
    let (stopping, stop) = watch::channel(false);
    let (finish_recovery, recovered) = tokio::sync::oneshot::channel();
    let patrol = manager.start_patrol(
        async { recovered.await.unwrap_or(false) }, Duration::from_secs(60), stop,
    );
    assert!(timeout(Duration::from_millis(100), requests.recv()).await.is_err());
    finish_recovery.send(true).unwrap();
    let mut acknowledged = Vec::new();
    for _ in 0..2 {
        acknowledged.push(timeout(BUDGET, notices.recv()).await.unwrap().unwrap());
    }
    acknowledged.sort_by(|a, b| a.0.key.process_id.cmp(&b.0.key.process_id));
    for ((identity, outcome), (process, wake)) in acknowledged.into_iter().zip([("completed", true), ("quiet", false)]) {
        assert_eq!(identity.key.process_id, process);
        let BackgroundSettlementOutcome::Settled { wake: target, .. } = outcome else { panic!("fixture must settle"); };
        assert_eq!(target.is_some(), wake);
        assert!(fixture.process(process).await.is_none());
        let (name, body, stored_wake, origin): (String, String, bool, String) = fixture.open().query_row(
            "SELECT request_id, body, wake, origin FROM inbox WHERE json_extract(origin, '$.process_id') = ?1",
            [process], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        ).unwrap();
        let origin: Value = serde_json::from_str(&origin).unwrap();
        assert_eq!(stored_wake, wake);
        assert_eq!(origin["call_id"], identity.call_id);
        assert_eq!(origin["device_id"], "resolved");
        if wake {
            assert_eq!(origin["outcome"], "completed");
            assert_eq!(origin["duration_ms"], 250.0);
            assert!(body.contains("Log path: /device/fixture.log"));
            assert!(body.contains(&format!("{}\n[808 bytes omitted]\n{}", "a".repeat(4096), "z".repeat(4096))));
        } else {
            assert_eq!(origin["outcome"], "lost");
            assert_eq!(origin["reason"], "runtime_ended");
            assert_eq!(origin["stable_device_id"], "stable");
            assert_eq!(origin["runtime_instance_id"], "runtime-original");
        }
        assert_eq!(name, format!("process:{}", json!([identity.call_id, process, origin["outcome"]])));
    }
    timeout(BUDGET, async {
        let mut tries = 0;
        while tries < 5 {
            let (id, request) = requests.recv().await.unwrap();
            if id == "transient" {
                assert_eq!(request, ProcessRequest::Status);
                tries += 1;
            }
        }
    }).await.unwrap();
    assert_eq!(manager.observe(fixture.process("transient").await.unwrap()), Observe::AlreadyObserving);
    stopping.send_replace(true);
    timeout(BUDGET, patrol).await.unwrap().unwrap();
    timeout(BUDGET, manager.drained()).await.unwrap();
    let original = fixture.process("transient").await.unwrap();
    assert_eq!(original.identity.runtime_instance_id.as_deref(), Some("runtime-original"));
    assert_eq!(manager.observe(original), Observe::Closed);
    assert_eq!(manager.recover_once().await.unwrap(), 0);
    assert!(notices.try_recv().is_err());
}

fn misleading_log(outcome: &str) -> &'static str {
    if outcome == "completed" {
        "Process failed (exit code: 143)."
    } else {
        "Process completed (exit code: 0)."
    }
}

// @scenario process-summary-unreachable@7dae33406da09138
#[tokio::test]
async fn unreachable_summary_read_keeps_the_notified_outcome_and_log_path() {
    struct VanishingDevice {
        calls: mpsc::UnboundedSender<ProcessRequest>,
        /// Set once the exit facts are in hand: every later request is unreachable.
        gone: AtomicUsize,
    }

    impl ProcessDevice for VanishingDevice {
        async fn request(
            &self,
            registered: &BackgroundProcess,
            binding: Option<&AuthenticatedDevice>,
            request: ProcessRequest,
            _slot: RpcSlot,
        ) -> Result<ProcessReceipt, ObservationUnavailable> {
            self.calls.send(request.clone()).unwrap();
            let current = route("runtime-original");
            assert_eq!(
                binding,
                Some(&current).filter(|_| !matches!(request, ProcessRequest::Status))
            );
            match request {
                // The process has exited; its total output is larger than one summary.
                ProcessRequest::Status => Ok(ProcessReceipt::completed(
                    current,
                    request,
                    json!({
                        "process_id": registered.identity.key.process_id,
                        "state": "exited", "next_offset": 9000,
                    }),
                )
                .unwrap()),
                // Exit facts and log path arrive while the device is still reachable.
                ProcessRequest::Wait if self.gone.load(Ordering::SeqCst) == 0 => {
                    self.gone.store(1, Ordering::SeqCst);
                    Ok(ProcessReceipt::completed(
                        current,
                        request,
                        json!({
                            "process_id": registered.identity.key.process_id,
                            "terminated": false, "exit_code": 0, "log_path": "/device/fixture.log",
                        }),
                    )
                    .unwrap())
                }
                // The device becomes unreachable exactly when the summary is read.
                _ => Err(ObservationUnavailable),
            }
        }
    }

    let fixture = Fixture::new().await;
    fixture.declare(&["completed"]).await;
    let (calls, mut requests) = mpsc::unbounded_channel();
    let (notice, mut notices) = mpsc::unbounded_channel();
    let manager = BackgroundProcesses::new(
        fixture.store.clone(),
        VanishingDevice {
            calls,
            gone: AtomicUsize::new(0),
        },
        move |identity, settled| {
            notice.send((identity.clone(), settled)).unwrap();
        },
    );
    assert_eq!(manager.recover_once().await.unwrap(), 1);
    let (identity, outcome) = timeout(BUDGET, notices.recv()).await.unwrap().unwrap();
    assert_eq!(identity.key.process_id, "completed");
    let BackgroundSettlementOutcome::Settled { .. } = outcome else {
        panic!("fixture must settle");
    };
    timeout(BUDGET, manager.drained()).await.unwrap();
    manager.close();

    let mut seen = Vec::new();
    while let Ok(request) = requests.try_recv() {
        seen.push(request);
    }
    assert_eq!(
        seen.first(),
        Some(&ProcessRequest::Status),
        "the exit must be observed before the summary is read: {seen:?}"
    );
    assert!(
        seen.contains(&ProcessRequest::Wait),
        "exit facts must be fetched while the device is reachable: {seen:?}"
    );
    let summary_reads = seen
        .iter()
        .filter(|request| matches!(request, ProcessRequest::Log { wait_ms: 0, .. }))
        .count();
    assert_eq!(
        summary_reads, 1,
        "a failed summary read is not retried: {seen:?}"
    );

    assert!(
        fixture.process("completed").await.is_none(),
        "the registration must settle"
    );
    let (body, origin): (String, String) = fixture
        .open()
        .query_row(
            "SELECT body, origin FROM inbox WHERE json_extract(origin, '$.process_id') = ?1",
            ["completed"],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let origin: Value = serde_json::from_str(&origin).unwrap();
    assert_eq!(origin["outcome"], "completed");
    let notices: i64 = fixture
        .open()
        .query_row("SELECT count(*) FROM inbox", [], |r| r.get(0))
        .unwrap();
    assert_eq!(notices, 1, "exactly one notice");
    assert!(body.contains("Process completed (exit code: 0)."), "{body}");
    assert!(body.contains("Log path: /device/fixture.log"), "{body}");
    assert!(body.ends_with("Log summary unavailable."), "{body}");
    assert!(!body.contains("bytes omitted"), "{body}");
}

// @proves BP-10
// @scenario process-device-crash-restart@e7f5f3f91f1e8e63
#[tokio::test]
async fn terminal_outcomes_use_device_receipts_even_when_log_text_disagrees() {
    let fixture = Fixture::new().await;
    let cases = EXIT_RECEIPTS
        .map(|(id, _, _, outcome)| (id, outcome))
        .into_iter()
        .chain([("missing", "lost")]);
    let ids = cases.clone().map(|(id, _)| id).collect::<Vec<_>>();
    fixture.declare(&ids).await;
    let (calls, _requests) = mpsc::unbounded_channel();
    let manager = BackgroundProcesses::new(
        fixture.store.clone(),
        ScriptedDevice {
            blocked: AtomicUsize::new(0),
            calls,
        },
        |_, _| {},
    );
    assert_eq!(manager.recover_once().await.unwrap(), ids.len());
    timeout(BUDGET, manager.drained()).await.unwrap();
    manager.close();

    let database = fixture.open();
    let notices: i64 = database
        .query_row("SELECT count(*) FROM inbox", [], |r| r.get(0))
        .unwrap();
    assert_eq!(usize::try_from(notices).unwrap(), ids.len());
    for (id, expected) in cases {
        assert!(fixture.process(id).await.is_none(), "{id} must settle");
        let (body, outcome): (String, String) = database
            .query_row(
                "SELECT body, json_extract(origin, '$.outcome') FROM inbox
                 WHERE json_extract(origin, '$.process_id') = ?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(outcome, expected, "process {id}");
        if id == "missing" {
            assert_eq!(
                body,
                "The authenticated Device could no longer find the background process."
            );
        } else {
            assert!(
                body.contains(misleading_log(expected)),
                "process {id}: {body}"
            );
        }
    }
}

struct PendingDevice(mpsc::UnboundedSender<String>);

impl ProcessDevice for PendingDevice {
    async fn request(
        &self,
        registered: &BackgroundProcess,
        _binding: Option<&AuthenticatedDevice>,
        request: ProcessRequest,
        _slot: RpcSlot,
    ) -> Result<ProcessReceipt, ObservationUnavailable> {
        assert_eq!(request, ProcessRequest::Status);
        self.0.send(registered.identity.key.process_id.clone()).unwrap();
        std::future::pending().await
    }
}

#[tokio::test]
async fn commit_cues_discover_new_rows_on_the_same_patrol_before_the_timer() {
    let fixture = Fixture::new().await;
    fixture.seed_page();
    let (entered, mut calls) = mpsc::unbounded_channel();
    let manager = BackgroundProcesses::with_slots(fixture.store.clone(), PendingDevice(entered), |_, _| {}, SLOTS);
    let (stopping, stop) = watch::channel(false);
    let patrol = manager.start_patrol(async { true }, Duration::from_secs(60), stop);
    let mut identities = Vec::new();
    let mut after: Option<BackgroundProcessKey> = None;
    while identities.len() < SLOTS {
        let page = fixture.store.background_process_page(100, after.as_ref()).await.unwrap();
        let next = page.next_cursor;
        identities.extend(page.processes.into_iter().map(|process| process.identity));
        match next {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    identities.truncate(SLOTS);
    for _ in 0..identities.len() {
        timeout(BUDGET, calls.recv()).await.unwrap().unwrap();
    }
    manager.cancellation().cancel(&identities);
    timeout(BUDGET, manager.drained()).await.unwrap();

    // A fresh ToolEnded commits a registration that sorts immediately after
    // the refused cursor key (p005 < p005-new < p006), so the cue-driven
    // recovery admits it in its first batch — no 60s timer involved.
    fixture.declare(&["p005-new"]).await;
    let cue = manager.wake();
    cue.trigger();
    let mut found = false;
    for _ in 0..SLOTS {
        let id = timeout(BUDGET, calls.recv()).await.unwrap().unwrap();
        found |= id == "p005-new";
    }
    assert!(found, "the committed cue must re-discover the new row before the timer");
    stopping.send_replace(true);
    timeout(BUDGET, patrol).await.unwrap().unwrap();
    assert!(fixture.process("p005-new").await.is_some());
    assert_eq!(manager.recover_once().await.unwrap(), 0);
}

#[derive(Default)]
struct Gate {
    released: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn wait(&self) {
        drop(self.changed.wait_while(self.released.lock().unwrap(), |released| !*released).unwrap());
    }

    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

struct ReleaseOnDrop(Arc<Gate>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.release();
    }
}

struct NativeDevice {
    first: Arc<Gate>,
    entered: mpsc::UnboundedSender<String>,
    returned: mpsc::UnboundedSender<String>,
}

impl ProcessDevice for NativeDevice {
    async fn request(
        &self, registered: &BackgroundProcess, _binding: Option<&AuthenticatedDevice>,
        request: ProcessRequest, slot: RpcSlot,
    ) -> Result<ProcessReceipt, ObservationUnavailable> {
        assert_eq!(request, ProcessRequest::Status);
        let id = registered.identity.key.process_id.clone();
        let entered = self.entered.clone();
        let returned = self.returned.clone();
        let gate = self.first.clone();
        slot.run_native(move || {
            entered.send(id.clone()).unwrap();
            gate.wait();
            returned.send(id).unwrap();
            ProcessReceipt::failed(route("runtime-original"), "PROCESS_NOT_FOUND")
        }).await?
    }
}

// @scenario process-waiter-resource-capacity@68c1ba765c84d400
#[tokio::test]
async fn cancelled_native_calls_hold_slots_and_recovery_keeps_the_first_refused_key() {
    let fixture = Fixture::new().await;
    fixture.seed_page();
    let gate = Arc::new(Gate::default());
    let _release = ReleaseOnDrop(gate.clone());
    let (entered, mut entries) = mpsc::unbounded_channel();
    let (returned, mut returns) = mpsc::unbounded_channel();
    let manager = BackgroundProcesses::with_slots(fixture.store.clone(), NativeDevice {
        first: gate.clone(), entered, returned,
    }, |_, _| {}, SLOTS);
    // Recovery admits one page per pass; keep passing until saturation.
    let mut admitted = 0;
    while admitted < SLOTS {
        let started = manager.recover_once().await.unwrap();
        if started == 0 { break; }
        admitted += started;
    }
    assert_eq!(admitted, SLOTS, "the slot count is the admission bound");
    assert_eq!(OBSERVER_SLOTS, 512, "the production bound keeps the 100+ session scale");
    let mut started = Vec::new();
    for _ in 0..SLOTS {
        started.push(timeout(BUDGET, entries.recv()).await.unwrap().unwrap());
    }
    started.sort_by_key(|id| id[1..].parse::<u32>().unwrap());
    assert_eq!(started, (0..SLOTS as u32).map(|n| format!("p{n:03}")).collect::<Vec<_>>());
    let mut identities = Vec::new();
    let mut after: Option<BackgroundProcessKey> = None;
    while identities.len() < SLOTS {
        let page = fixture.store.background_process_page(100, after.as_ref()).await.unwrap();
        let next = page.next_cursor;
        identities.extend(page.processes.into_iter().map(|process| process.identity));
        match next {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    identities.truncate(SLOTS);
    manager.cancellation().cancel(&identities);
    timeout(BUDGET, manager.drained()).await.unwrap();
    assert_eq!(manager.recover_once().await.unwrap(), 0);
    assert!(entries.try_recv().is_err());
    assert!(returns.try_recv().is_err());
    assert!(fixture.process("p000").await.is_some());
    assert_eq!(fixture.open().query_row("SELECT count(*) FROM inbox", [], |row| row.get::<_, i64>(0)).unwrap(), 0);
    gate.release();
    for _ in 0..SLOTS {
        timeout(BUDGET, returns.recv()).await.unwrap().unwrap();
    }
    // BP-11: the scan resumes at the first refused key and admits the next
    // batch in key order. Each admission enters through spawn_blocking, so
    // channel arrival order is not the admission order.
    let started = timeout(BUDGET, async {
        loop {
            let started = manager.recover_once().await.unwrap();
            if started > 0 {
                return started;
            }
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    let mut resumed = Vec::with_capacity(started);
    for _ in 0..started {
        resumed.push(timeout(BUDGET, entries.recv()).await.unwrap().unwrap());
    }
    resumed.sort_by_key(|id| id[1..].parse::<u32>().unwrap());
    let expected = (SLOTS..SLOTS + started).map(|n| format!("p{n:03}")).collect::<Vec<_>>();
    assert_eq!(resumed, expected, "recovery resumes from the first refused key");
    assert_eq!(resumed.len(), started);
    assert!(resumed.contains(&format!("p{SLOTS:03}")));
    manager.close();
    timeout(BUDGET, manager.drained()).await.unwrap();
    assert!(fixture.process("p000").await.is_some());
    assert_eq!(manager.recover_once().await.unwrap(), 0);
}

use pending_fixture_config::pending_config;

#[path = "../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
