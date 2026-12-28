// @scenario environment-notice@d9a6a1f8e98c05af
// @scenario boundary-injection@af67b7f30b8e4674
// Crash semantics of the step-boundary environment notice's own commit, on
// the SQLite `single` engine (T1). The combined dispatch batch (T2, the
// SQLite form of `p0_cluster.rs`'s `dispatch_cut`) is not written yet; its
// bindings (`takeover-gap-table`, `step-close-batch`) are added with it, so
// that every binding above is backed by a test in this file.
//
// Owns its test target and is built only with `exact-fault-hooks`
// (`required-features` in Cargo.toml), so the engine child it spawns carries
// `anywhere_engine_store::exact_fault`. A default build neither builds nor
// runs this file.
//
// Every case kills the engine with SIGKILL at a cut the engine itself reports
// from inside, restarts a fresh process on the same database file, and lets
// the scheduler's own patrol resume the Run. All assertions read durable rows
// from an independent read-only connection or count model exchanges; none
// depends on statement order.
//
//! Scenario documents:
//! - semantic/scenarios/environment-notice.md
//! - semantic/scenarios/boundary-injection.md

use std::{
    env,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
    time::{Duration, Instant},
};

use rusqlite::OptionalExtension;
use serde_json::{Value, json};

const CHILD_BUDGET: Duration = Duration::from_secs(20);
const HTTP_BUDGET: Duration = Duration::from_secs(5);

/// Same shape as `process.rs`'s `command` (mirrored byte for byte so
/// `p0_fault_support`'s `super::` items resolve): spawn the engine built by this
/// very `cargo test` invocation, without inheriting any `ANYWHERE_*` knob.
fn command(data_dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
    for (key, _) in env::vars_os() {
        if key
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("ANYWHERE_")
        {
            command.env_remove(key);
        }
    }
    command
        .current_dir(data_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

struct Process {
    child: Child,
    ready: Receiver<String>,
}

impl Process {
    fn spawn(command: &mut Command) -> Self {
        let mut child = command.spawn().expect("spawn anywhere-engine");
        let stdout = child.stdout.take().expect("captured stdout");
        let (send, ready) = mpsc::sync_channel(1);
        thread::spawn(move || {
            let mut line = String::new();
            if let Ok(count) = BufReader::new(stdout).read_line(&mut line)
                && count != 0
            {
                let _ = send.send(line);
            }
        });
        Self { child, ready }
    }

    fn address(&mut self) -> SocketAddr {
        let line = match self.ready.recv_timeout(CHILD_BUDGET) {
            Ok(line) => line,
            Err(error) => {
                if let Some(status) = self.child.try_wait().expect("read child status") {
                    let mut stderr = String::new();
                    self.child
                        .stderr
                        .take()
                        .unwrap()
                        .read_to_string(&mut stderr)
                        .unwrap();
                    panic!("engine exited before announcement ({status}): {stderr}");
                }
                panic!("engine did not announce its address: {error}");
            }
        };
        assert!(line.ends_with('\n'));
        let address: SocketAddr = line
            .trim_end()
            .strip_prefix("Engine started: http://")
            .expect("SDK-compatible announcement")
            .parse()
            .expect("numeric bound address");
        assert!(address.ip().is_loopback(), "tests only use loopback");
        assert_ne!(address.port(), 0);
        address
    }

    fn expect_exit(&mut self) -> ExitStatus {
        let deadline = Instant::now() + CHILD_BUDGET;
        loop {
            if let Some(status) = self.child.try_wait().expect("read child status") {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "engine did not exit after shutdown"
            );
            thread::park_timeout(Duration::from_millis(10));
        }
    }

    fn stop(mut self) {
        let mut stdin = self.child.stdin.take().expect("captured stdin");
        stdin
            .write_all(b"shutdown\n")
            .expect("send parent shutdown frame");
        // Keep the write end open until exit so the test proves the frame works independently of EOF.
        assert!(self.expect_exit().success());
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

struct Reply {
    status: u16,
    body: Value,
}

fn connect(address: SocketAddr, budget: Duration) -> TcpStream {
    let socket = TcpStream::connect_timeout(&address, budget).unwrap();
    socket.set_read_timeout(Some(budget)).unwrap();
    socket.set_write_timeout(Some(budget)).unwrap();
    socket
}

fn request_with_budget(address: SocketAddr, method: &str, path: &str, budget: Duration) -> Reply {
    let mut socket = connect(address, budget);
    write!(
        socket,
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).unwrap();
    parse_reply(&response)
}

fn parse_reply(response: &str) -> Reply {
    let (headers, body) = response.split_once("\r\n\r\n").expect("HTTP response");
    assert!(headers.contains("content-type: application/json"));
    assert!(headers.contains("cache-control: no-store"));
    Reply {
        status: headers
            .split_ascii_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap(),
        body: serde_json::from_str(body).unwrap(),
    }
}

fn wait_for_ready(address: SocketAddr) {
    let deadline = Instant::now() + CHILD_BUDGET;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "engine never became ready");
        let reply = request_with_budget(address, "GET", "/readyz", remaining.min(HTTP_BUDGET));
        if reply.status == 200 {
            assert_eq!(reply.body["ok"], true);
            assert_eq!(
                reply.body["checks"],
                json!({
                    "store": true, "realtime": true, "patrol": true, "configuration": true,
                    "accepting": true, "mode_guard": true, "recovery": true,
                })
            );
            let diagnostics = &reply.body["diagnostics"];
            assert_eq!(diagnostics["missing"], json!([]));
            assert!(diagnostics["tokio_worker_threads"].as_u64().unwrap() >= 1);
            assert!(diagnostics["patrol_rounds"].as_u64().unwrap() > 0);
            assert!((0.0..=30.0).contains(&diagnostics["patrol_age_s"].as_f64().unwrap()));
            return;
        }
        assert_eq!(reply.status, 503);
        assert_eq!(reply.body["ok"], false);
        assert!(
            Instant::now() < deadline,
            "engine never became ready: {}",
            reply.body
        );
        thread::park_timeout(Duration::from_millis(50));
    }
}

// The shared fixture needs the crate-root items above through `super::`.
#[allow(dead_code)]
#[path = "p0_fault_support/mod.rs"]
mod p0_fault_support;

// ---------------------------------------------------------------------------
// Durable facts
// ---------------------------------------------------------------------------

fn count(facts: &[p0_fault_support::Fact], kind: &str) -> usize {
    facts.iter().filter(|fact| fact.kind == kind).count()
}

/// Environment notices: `input.received` rows whose declared source is
/// `environment` (R-11). Other boundary producers would be counted apart.
fn environment_notices(facts: &[p0_fault_support::Fact]) -> Vec<&p0_fault_support::Fact> {
    facts
        .iter()
        .filter(|fact| fact.kind == "input.received" && fact.content["source"] == "environment")
        .collect()
}

/// `view_tool_state` row for one key, or `None`: the durable environment
/// snapshot (CF-19).
fn tool_state(db: &rusqlite::Connection, session: &str, key: &str) -> Option<(Value, String, i64)> {
    db.query_row(
        "SELECT value, updated_run, updated_step FROM view_tool_state
         WHERE session_id = ?1 AND agent_id = 'm' AND key = ?2",
        [session, key],
        |row| {
            Ok((
                serde_json::from_str(&row.get::<_, String>(0)?).unwrap(),
                row.get(1)?,
                row.get(2)?,
            ))
        },
    )
    .optional()
    .unwrap()
}

/// The reminder kinds a model request body carries, in the order the model
/// reads them, one entry per reminder.
///
/// On the wire a reminder is not its own role: `model_http/request.rs`
/// renders every `SystemReminder` as a `user` entry whose content is an
/// envelope `<system-reminder kind="…" title="…" …>…</system-reminder>`, and
/// one notice's several reminders share one entry. So this counts the opening
/// tags by their `kind`, which is what the model actually reads -- one entry
/// per reminder, whether or not they were packed together.
fn reminder_kinds(request: &Value) -> Vec<String> {
    const OPEN: &str = "<system-reminder kind=\"";
    const CLOSE: &str = "</system-reminder>";
    let mut kinds = Vec::new();
    let input = request["input"]
        .as_array()
        .expect("the model request carries an input array");
    for entry in input {
        let Some(content) = entry["content"].as_str() else {
            continue;
        };
        for tail in content.split(OPEN).skip(1) {
            let (kind, body) = tail.split_once('"').expect("the reminder tag's kind is quoted");
            kinds.push(kind.to_owned());
            // Every opening tag is closed inside the same entry: an envelope
            // left open would be a different, broken shape.
            assert!(
                body.contains(CLOSE),
                "the `{kind}` reminder envelope is closed in the entry that opens it"
            );
        }
    }
    kinds
}

/// Poll a durable condition until it holds, or panic at `budget`. The probe
/// reads SQLite in-process, so the interval is 25 ms (the fixture's `POLL`).
async fn eventually(what: &str, budget: Duration, mut probe: impl FnMut() -> bool) {
    tokio::time::timeout(budget, async {
        loop {
            if probe() {
                return;
            }
            tokio::time::sleep(p0_fault_support::POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

// ---------------------------------------------------------------------------
// T1 -- the environment boundary notice's own commit
// ---------------------------------------------------------------------------

/// Scenario: semantic/scenarios/environment-notice.md
/// Scenario: semantic/scenarios/boundary-injection.md ("应该看到": the notice
/// row is committed, the step's `step.started` is still buffered, the node
/// dies; the successor finds no open step and re-enters `before_model`).
/// Proves: R-10 R-11 V-26 CF-19 C-05 C-07 S-07
///
/// The engine itself reports that it is parked **after the environment
/// boundary notice's COMMIT returned and before anything was announced**. At
/// that instant, from an independent read connection, the notice is the only
/// durable fact of the step: `step.started` is still in the Runtime's
/// ride-along buffer (C-05) and the model has not been asked yet, because the
/// notice is produced in `before_model`, which runs before the model call.
///
/// SIGKILL there discards the buffered `step.started` (C-07) and keeps the
/// notice. The restarted node resumes the same Run from `Between { 0 }`, reads
/// `environment_notice_step` off the committed view, sees the notice for this
/// step already exists, and does not inject it again (R-11, V-26). It asks
/// the model exactly once, and that one request carries the reminder exactly
/// once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn boundary_notice_committed_then_killed_before_step_close_delivers_exactly_one_notice() {
    use p0_fault_support::{
        Cut, LEASE_SECONDS, ORIGINAL_REPLY, TERMINAL_BUDGET, agent, facts, lease, now, only,
        queued_inputs, wait,
    };

    let model = p0_fault_support::HeldModel::start(&[ORIGINAL_REPLY]);
    let fixture = p0_fault_support::Fixture::create_through_http(&model).await;
    let session = fixture.session.clone();
    let gate = p0_fault_support::FaultGate::arm(&session, Cut::AfterBoundaryNotice);

    // ---- 1. The original node reads the input, produces the notice in
    //         `before_model`, commits it, and reports -- from inside -- that
    //         it is parked after that COMMIT. No model call has happened.
    let original = fixture.start_gated(&model, &gate);
    original.submit("p19-notice-after-commit");
    gate.wait_arrived(Cut::AfterBoundaryNotice);
    assert_eq!(
        model.calls(),
        0,
        "the notice is produced before the model call: the model was never asked"
    );
    let run_id = {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        let run_id = p0_fault_support::started_run(&facts);
        let notices = environment_notices(&facts);
        assert_eq!(
            notices.len(),
            1,
            "exactly one environment notice is durable at the cut"
        );
        assert_eq!(notices[0].run_id.as_deref(), Some(run_id.as_str()));
        assert_eq!(notices[0].content["kind"], "system_notice");
        assert_eq!(
            count(&facts, "step.started"),
            0,
            "the step's own start is still in the ride-along buffer (C-05)"
        );
        assert_eq!(count(&facts, "model.call"), 0);
        assert_eq!(count(&facts, "tool.dispatched"), 0, "no tool was dispatched");
        assert_eq!(count(&facts, "tool.ended"), 0, "so there is no half tool end");
        // CF-19: the snapshot the notice was computed from is durable with it.
        let (snapshot, updated_run, _) =
            tool_state(&db, &session, "environment").expect("the environment snapshot is durable");
        assert_eq!(updated_run, run_id);
        assert_eq!(snapshot["version"], 1);
        // CF-19: the identity is the display name form, never `provider/name`.
        assert_eq!(snapshot["model"]["identity"], "p0-fault");
        run_id
    };
    // The parked writer holds a *valid* lease: what follows is a recovery
    // from a live holder, not an expiry race.
    let (old_holder, old_token) = {
        let db = fixture.inspect();
        let (holder, token, expires_at) =
            lease(&db, &session).expect("the notice commit keeps the lease");
        assert!(
            expires_at > now(&db) + 5.0,
            "the writer's lease must outlive the park"
        );
        assert_eq!(agent(&db, &session).0, "running");
        (holder, token)
    };

    // ---- 2. Kill exactly there. The notice survives; the buffered
    //         `step.started` does not.
    let killed_at = now(&fixture.inspect());
    gate.assert_parked(Cut::AfterBoundaryNotice);
    original.kill();
    gate.reset(Cut::AfterBoundaryNotice);
    {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        assert_eq!(environment_notices(&facts).len(), 1, "the notice is durable");
        assert_eq!(count(&facts, "step.started"), 0, "the buffered start did not survive (C-07)");
        assert_eq!(count(&facts, "model.call"), 0);
        assert_eq!(agent(&db, &session).0, "running", "a crash is not an outcome");
        let (holder, token, _) = lease(&db, &session).expect("the lease row outlives the crash");
        assert_eq!((holder.as_str(), token.as_str()), (old_holder.as_str(), old_token.as_str()));
    }

    // ---- 3. New process, same file, no gate. Startup recovery revokes the
    //         dead holder; the patrol resumes the same Run and asks the model
    //         exactly once. The ungated node never reaches the cut again.
    let takeover = fixture.start(&model);
    wait("the takeover's lease row", TERMINAL_BUDGET, || {
        lease(&fixture.inspect(), &session).map(|_| ())
    });
    {
        let db = fixture.inspect();
        let (holder, token, expires_at) = lease(&db, &session).expect("a lease row after restart");
        assert_ne!(holder, old_holder, "the lease changed hands on recovery");
        assert_ne!(token, old_token, "the old credential was replaced");
        let granted_at = expires_at - LEASE_SECONDS;
        assert!(expires_at <= now(&db) || granted_at >= killed_at);
    }
    wait("the takeover's model exchange", TERMINAL_BUDGET, || {
        (model.calls() >= 1).then_some(())
    });
    assert_eq!(model.calls(), 1, "the takeover asks the model exactly once");
    {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        // Exactly-once: the notice was not re-injected by the successor.
        let notices = environment_notices(&facts);
        assert_eq!(
            notices.len(),
            1,
            "the committed notice is exactly once across the crash"
        );
        assert_eq!(notices[0].run_id.as_deref(), Some(run_id.as_str()));
        // Same Run: one start, never a second.
        assert_eq!(
            only(&facts, "run.started")
                .expect("still exactly one run.started")
                .run_id
                .as_deref(),
            Some(run_id.as_str())
        );
        // The reply is still held, so the step's own rows are not durable yet:
        // a finished answer carries its `step.started` in the ride-along
        // buffer until the next commit point (C-05;
        // `engine-runtime/src/execution/record.rs:242-249`). What must
        // already hold is that the successor persisted neither a second step
        // start nor a second notice; step 4 checks the step opens exactly once
        // once the reply has landed.
        assert_eq!(count(&facts, "step.started"), 0, "no step start is durable while the reply is held (C-05)");
        assert_eq!(count(&facts, "model.call"), 0, "no reply is durable while it is held");
        assert_eq!(queued_inputs(&db, &session), 0, "the input is not queued again");
        // CF-19: the snapshot is the same durable row, not rewritten by a
        // second notice.
        let (snapshot, updated_run, updated_step) =
            tool_state(&db, &session, "environment").expect("the snapshot is still there");
        assert_eq!(updated_run, run_id);
        assert_eq!(updated_step, 0, "the snapshot belongs to the step it was taken for");
        assert_eq!(snapshot["version"], 1);
    }
    // The one request the model received carries the baseline reminders
    // exactly once each (V-26 on the model side): not zero, not twice.
    {
        let request = model.request_body(0);
        let kinds = reminder_kinds(&request);
        assert_eq!(
            kinds,
            ["model_init", "permission_init", "workspace_init"],
            "the baseline reaches the model exactly once"
        );
    }
    assert!(
        !gate.arrived(Cut::AfterBoundaryNotice),
        "the ungated takeover never reached the cut"
    );

    // ---- 4. The takeover's reply is the one official result.
    model.complete(0);
    model.wait_released(0);
    wait("the resumed Run to end", TERMINAL_BUDGET, || {
        only(&facts(&fixture.inspect(), &session), "run.ended")
            .ok()
            .map(|_| ())
    });
    {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        assert_eq!(environment_notices(&facts).len(), 1, "still exactly one notice");
        assert_eq!(
            only(&facts, "run.ended").expect("exactly one official ending").run_id.as_deref(),
            Some(run_id.as_str())
        );
        assert_eq!(count(&facts, "step.started"), 1);
        assert_eq!(count(&facts, "model.call"), 1);
        assert_eq!(count(&facts, "tool.ended"), 0, "no tool ran, so none was cut");
        let (status, last_outcome, _) = agent(&db, &session);
        assert_eq!((status.as_str(), last_outcome.as_deref()), ("idle", Some("completed")));
        assert!(lease(&db, &session).is_none(), "the lease is released with the ending");
    }
    assert_eq!(model.calls(), 1, "exactly one model exchange in the whole Run");
    takeover.process.stop();
}

/// Scenario: semantic/scenarios/environment-notice.md
/// Proves: R-10 R-11 V-26 CF-19 C-05 C-07 S-07
///
/// The control for the case above: the engine reports that the notice batch
/// has written its row and re-checked the lease but **`COMMIT` has not run**.
/// SIGKILL there rolls the notice back with the transaction, so the successor
/// finds no notice for this step, produces it again from the same declared
/// environment (R-10) under the same source key (R-11), and the result is
/// still exactly one notice -- one produced, zero lost, zero duplicated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn boundary_notice_killed_before_commit_is_produced_once_by_the_successor() {
    use p0_fault_support::{
        Cut, ORIGINAL_REPLY, TERMINAL_BUDGET, agent, facts, lease, only, wait,
    };

    let model = p0_fault_support::HeldModel::start(&[ORIGINAL_REPLY]);
    let fixture = p0_fault_support::Fixture::create_through_http(&model).await;
    let session = fixture.session.clone();
    let gate = p0_fault_support::FaultGate::arm(&session, Cut::BeforeBoundaryNoticeCommit);

    // ---- 1. Parked before COMMIT: from outside, nothing of the notice exists.
    let original = fixture.start_gated(&model, &gate);
    original.submit("p19-notice-before-commit");
    gate.wait_arrived(Cut::BeforeBoundaryNoticeCommit);
    assert_eq!(model.calls(), 0, "the model was never asked");
    let run_id = {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        let run_id = p0_fault_support::started_run(&facts);
        assert_eq!(
            environment_notices(&facts).len(),
            0,
            "the uncommitted notice is invisible outside the transaction"
        );
        assert_eq!(count(&facts, "step.started"), 0);
        assert!(
            tool_state(&db, &session, "environment").is_none(),
            "the uncommitted snapshot is invisible too"
        );
        run_id
    };
    gate.assert_parked(Cut::BeforeBoundaryNoticeCommit);
    original.kill();
    gate.reset(Cut::BeforeBoundaryNoticeCommit);
    {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        assert_eq!(environment_notices(&facts).len(), 0, "the rolled-back notice did not survive");
        assert!(tool_state(&db, &session, "environment").is_none());
        assert_eq!(agent(&db, &session).0, "running");
        assert!(lease(&db, &session).is_some(), "the lease row outlives the crash");
    }

    // ---- 2. The successor produces the notice and asks the model once.
    let takeover = fixture.start(&model);
    wait("the takeover's lease row", TERMINAL_BUDGET, || {
        lease(&fixture.inspect(), &session).map(|_| ())
    });
    wait("the takeover's model exchange", TERMINAL_BUDGET, || {
        (model.calls() >= 1).then_some(())
    });
    assert_eq!(model.calls(), 1, "the takeover asks the model exactly once");
    {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        let notices = environment_notices(&facts);
        assert_eq!(notices.len(), 1, "exactly one notice, produced by the successor");
        assert_eq!(notices[0].run_id.as_deref(), Some(run_id.as_str()));
        assert_eq!(
            only(&facts, "run.started").expect("still exactly one start").run_id.as_deref(),
            Some(run_id.as_str())
        );
        // The reply is still held: the step's own rows are not durable yet
        // (`record.rs:242-249`, C-05).
        assert_eq!(count(&facts, "step.started"), 0);
        assert_eq!(count(&facts, "model.call"), 0);
        assert!(tool_state(&db, &session, "environment").is_some(), "the snapshot is durable now");
    }
    {
        let kinds = reminder_kinds(&model.request_body(0));
        assert_eq!(kinds, ["model_init", "permission_init", "workspace_init"]);
    }
    assert!(!gate.arrived(Cut::BeforeBoundaryNoticeCommit));
    model.complete(0);
    model.wait_released(0);
    wait("the resumed Run to end", TERMINAL_BUDGET, || {
        only(&facts(&fixture.inspect(), &session), "run.ended")
            .ok()
            .map(|_| ())
    });
    let facts = facts(&fixture.inspect(), &session);
    assert_eq!(environment_notices(&facts).len(), 1);
    assert_eq!(count(&facts, "step.started"), 1, "the step opens once");
    assert_eq!(count(&facts, "model.call"), 1);
    assert_eq!(agent(&fixture.inspect(), &session).0, "idle");
    assert_eq!(model.calls(), 1);
    takeover.process.stop();
}
