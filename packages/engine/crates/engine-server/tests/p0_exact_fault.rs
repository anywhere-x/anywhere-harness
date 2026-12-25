// @scenario p0-terminal-before-commit-takeover@9f5e6f20ab43564f
// @scenario p0-terminal-after-commit-notification-loss@f0f46e7bd96a4ff0
// P0 terminal faults at the exact cut point (SQLite `single`).
//
// Owns its test target and is built only with `exact-fault-hooks`
// (`required-features` in Cargo.toml), so the engine child it spawns carries
// `anywhere_engine_store::exact_fault`. A default build neither builds nor
// runs this file: the plain `process` target keeps the gate-only cases.
//
// The engine reports, from inside, which cut it is parked at. Only the named
// agent and the named cut pause; everything else passes through untouched.
//! Scenario documents:
//! - semantic/scenarios/p0-terminal-before-commit-takeover.md
//! - semantic/scenarios/p0-terminal-after-commit-notification-loss.md
//!
//! The isolated engine runs the next-generation creation, admission and
//! observation routes. Separate SQLite readers inspect the durable facts.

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

use serde_json::{Value, json};

const CHILD_BUDGET: Duration = Duration::from_secs(20);
const HTTP_BUDGET: Duration = Duration::from_secs(5);
/// Mirrors the fixture's `HOOK_WAIT_SECS`: the longest the engine-side hook
/// can park. Used to assert the parked writer's lease outlives the park.
const HOOK_WAIT: f64 = 10.0;

/// Same shape as `process.rs`'s `command`: spawn the engine built by this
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

// The shared fixture also serves the legacy `process` target.
#[allow(dead_code)]
#[path = "p0_fault_support/mod.rs"]
mod p0_fault_support;
#[path = "engine_fixture_support/session_events.rs"]
mod session_events;

fn run_item<'a>(items: &'a Value, run_id: &str) -> &'a Value {
    let mut runs = items.as_array().unwrap().iter().filter(|item| item["kind"] == "run");
    let item = runs.next().expect("one Run card");
    assert!(runs.next().is_none(), "only one Run card");
    assert_eq!(item["run_id"], run_id);
    item
}

fn assert_completed(page: &Value, run_id: &str, running_card: &Value, reply: &str) {
    assert_eq!(page["snapshot"]["activity"], "idle");
    assert_eq!(page["snapshot"]["queued_inputs"], json!([]));
    assert!(page["snapshot"]["agents"][0].get("run_id").is_none());
    let run = run_item(&page["items"], run_id);
    assert_eq!(run["item_id"], running_card["item_id"]);
    assert!(run["rev"].as_u64().unwrap() > running_card["rev"].as_u64().unwrap());
    assert_eq!(run["outcome"], "completed");
    let replies: Vec<_> = page["items"].as_array().unwrap().iter()
        .filter(|item| item["kind"] == "assistant_message").collect();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0]["run_id"], run_id);
    assert_eq!(replies[0]["text"], reply);
}

/// Scenario: semantic/scenarios/p0-terminal-before-commit-takeover.md
/// Proves: C-01 C-03 C-07 T-10 S-07 R-01 L-04 L-05
///
/// The engine itself reports that it is parked **after every closing row is
/// written into the open transaction and the lease has been re-checked, before
/// `COMMIT`**. From an independent read connection nothing of the closing is
/// visible yet (the transaction is uncommitted) and the lease row still carries
/// the writer's credential. SIGKILL there discards the whole batch by SQLite's
/// own recovery; the restarted node resumes the *same* Run and the takeover's
/// reply is the one official result.
///
/// What this proves that the model-gate case cannot: the closing transaction
/// **had executed all of its writes** when the process died, and still not one
/// of them became durable. The cut points are the ones `p0_fault_support`
/// names (`before-commit`, `before-publish`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p0_kill_after_closing_rows_written_before_commit_takes_over_the_same_run() {
    use p0_fault_support::{
        Cut, LEASE_SECONDS, ORIGINAL_REPLY, TAKEOVER_REPLY, TERMINAL_BUDGET, agent, facts, lease,
        now, only, queued_inputs, wait,
    };

    let model = p0_fault_support::HeldModel::start(&[ORIGINAL_REPLY, TAKEOVER_REPLY]);
    let fixture = p0_fault_support::Fixture::create_through_http(&model).await;
    let gate = p0_fault_support::FaultGate::arm(&fixture.session, Cut::BeforeCommit);
    let session = fixture.session.clone();

    // ---- 1. The original node runs the input and parks in the model call.
    let original = fixture.start_gated(&model, &gate);
    original.submit("p0-exact-before-commit");
    assert_eq!(original.wait_first_model_call(), ORIGINAL_REPLY);
    let run_id = p0_fault_support::started_run(&facts(&fixture.inspect(), &session));
    let running = original.session_timeline();
    let running_card = run_item(&running["items"], &run_id);
    assert_eq!(running["snapshot"]["agents"][0]["run_id"], run_id);

    // ---- 2. Release the reply. The engine builds the closing batch, enters
    //         the transaction, writes every row, re-checks the lease and then
    //         reports -- from inside -- that it is parked before COMMIT.
    model.complete(0);
    model.wait_released(0);
    gate.wait_arrived(Cut::BeforeCommit);
    assert_eq!(original.session_timeline(), running,
        "the public timeline and cursor must remain at the committed state while the batch is open");
    let (old_holder, old_token, old_expiry) = {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        assert!(
            only(&facts, "run.ended").is_err(),
            "an uncommitted terminal row is invisible outside the transaction"
        );
        assert!(
            only(&facts, "model.call").is_err(),
            "an uncommitted reply is invisible outside the transaction"
        );
        assert_eq!(
            only(&facts, "run.started").unwrap().run_id.as_deref(),
            Some(run_id.as_str())
        );
        assert_eq!(agent(&db, &session).0, "running");
        assert_eq!(queued_inputs(&db, &session), 0);
        let (holder, token, expires_at) =
            lease(&db, &session).expect("the lease is released inside the transaction only");
        // The parked writer holds a *valid* lease: with the whole park budget
        // still ahead of it, the lease outlives the park, so what follows is
        // a recovery from a live lease holder -- not an expiry race.
        let now = now(&db);
        assert!(
            expires_at > now + HOOK_WAIT,
            "the writer's lease must outlive the park: holder={holder} expires_at={expires_at} now={now}"
        );
        (holder, token, expires_at)
    };

    // ---- 3. Kill exactly there. The journal rolls the batch back on the next
    //         open; the committed lease row keeps the dead node's credential.
    let killed_at = now(&fixture.inspect());
    gate.assert_parked(Cut::BeforeCommit);
    original.kill();
    // The exchange already settled as `Released` above; the engine read the
    // whole reply before it entered the transaction, so there is nothing left
    // to wait for on the model side.
    gate.reset(Cut::BeforeCommit);
    {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        assert!(
            only(&facts, "run.ended").is_err(),
            "the written-but-uncommitted terminal row did not survive"
        );
        assert!(
            only(&facts, "model.call").is_err(),
            "the written-but-uncommitted reply did not survive"
        );
        assert!(!facts.iter().any(|fact| fact.content.to_string().contains(ORIGINAL_REPLY)));
        assert_eq!(agent(&db, &session).0, "running", "a crash is not an outcome");
        let (holder, token, _) = lease(&db, &session).expect("the lease row outlives the crash");
        assert_eq!((holder.as_str(), token.as_str()), (old_holder.as_str(), old_token.as_str()));
    }

    // ---- 4. New process, same file, **no gate**: the takeover is an ordinary
    //         node. Startup recovery replaces the lease; the patrol resumes the
    //         same Run and re-asks the model once. An ungated build-path with
    //         the switch unset must close normally -- no park, no second cut.
    let takeover = fixture.start(&model);
    // `start` returns once startup recovery has revoked the dead holder's
    // lease, which deletes that row; the patrol grants the takeover's own
    // lease a few milliseconds later. Wait for the durable row instead of
    // racing that window.
    wait("the takeover's lease row", TERMINAL_BUDGET, || {
        lease(&fixture.inspect(), &session).map(|_| ())
    });
    {
        let db = fixture.inspect();
        let (holder, token, expires_at) = lease(&db, &session).expect("a lease row after restart");
        assert_ne!(holder, old_holder, "the lease changed hands on recovery");
        assert_ne!(token, old_token, "the old credential was replaced");
        let granted_at = expires_at - LEASE_SECONDS;
        assert!(
            expires_at <= now(&db) || granted_at >= killed_at,
            "a live lease after restart was granted after the kill: granted_at={granted_at} killed_at={killed_at} old_expiry={old_expiry}"
        );
    }
    wait("the takeover's model exchange", TERMINAL_BUDGET, || {
        (model.calls() >= 2).then_some(())
    });
    assert_eq!(model.reply_of(1), TAKEOVER_REPLY);
    {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        assert_eq!(
            only(&facts, "run.started").expect("still exactly one start").run_id.as_deref(),
            Some(run_id.as_str())
        );
        assert!(only(&facts, "run.ended").is_err());
        assert_eq!(queued_inputs(&db, &session), 0, "the input is not queued again");
    }
    assert_eq!(takeover.session_status()["activity"], "running");
    let resumed = takeover.session_timeline();
    assert_eq!(resumed["snapshot"]["agents"][0]["run_id"], run_id);
    assert_eq!(resumed["snapshot"]["agents"][0]["model_id"], "p0-catalog");
    assert_eq!(resumed["snapshot"]["queued_inputs"], json!([]));
    assert_eq!(run_item(&resumed["items"], &run_id), running_card);
    assert!(resumed["items"].as_array().unwrap().iter().any(|item| {
        item["kind"] == "input" && item["run_id"] == run_id
            && item["request_id"] == "p0-exact-before-commit"
    }));
    assert!(!resumed["items"].as_array().unwrap().iter().any(|item| item["kind"] == "assistant_message"));

    // ---- 5. The takeover's reply is the one official result, closed by an
    //         ordinary commit: the Run ends exactly once, the lease is
    //         released, the agent is idle, and no cut was ever reached again.
    model.complete(1);
    model.wait_released(1);
    wait("the resumed Run to end", TERMINAL_BUDGET, || {
        only(&facts(&fixture.inspect(), &session), "run.ended").ok().map(|_| ())
    });
    assert!(
        !gate.arrived(Cut::BeforeCommit),
        "the ungated takeover never reached the cut"
    );
    {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        let started = only(&facts, "run.started").expect("exactly one start");
        let ending = only(&facts, "run.ended").expect("exactly one official ending");
        let call = only(&facts, "model.call").expect("only the takeover's reply became official");
        let step = only(&facts, "step.ended").expect("the takeover closed the step once");
        assert_eq!(call.content["message"]["content"], TAKEOVER_REPLY);
        assert_eq!(ending.content["outcome"], "completed");
        assert_eq!(ending.content["stop_reason"]["kind"], "model_completed");
        for fact in [started, call, step, ending] {
            assert_eq!(fact.run_id.as_deref(), Some(run_id.as_str()));
        }
        let (status, last_outcome, active) = agent(&db, &session);
        assert_eq!((status.as_str(), last_outcome.as_deref()), ("idle", Some("completed")));
        assert_eq!(active.as_deref(), Some(run_id.as_str()));
        assert!(lease(&db, &session).is_none(), "the lease is released with the ending");
    }

    // ---- 6. The public read surfaces agree with the durable facts.
    assert_eq!(takeover.session_status()["activity"], "idle");
    let completed = takeover.session_timeline();
    assert_completed(&completed, &run_id, running_card, TAKEOVER_REPLY);
    assert_ne!(completed["observation_cursor"], running["observation_cursor"]);
    assert_eq!(model.calls(), 2, "exactly two model exchanges: original + takeover");
    takeover.process.stop();
}

/// Scenario: semantic/scenarios/p0-terminal-after-commit-notification-loss.md
/// Proves: C-01 C-02 C-03 T-10 S-07 L-05 MB-02
///
/// The engine itself reports that it is parked **after the Store's COMMIT
/// returned, before any notification for that commit was published**. At that
/// instant an independent read connection already sees the terminal fact -- so
/// the commit is durable -- while no observer has been told. SIGKILL there
/// discards the in-memory notification only; the restarted node reads the one
/// official result straight from the durable view, and nothing re-runs.
///
/// What this proves that the equivalent reproduction cannot: the boundary
/// itself. `run.ended` durable **and** the notification not yet published are
/// both true at the moment of the kill.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p0_kill_after_commit_before_publish_keeps_the_one_official_result() {
    use p0_fault_support::{Cut, ORIGINAL_REPLY, agent, facts, lease, only};

    let model = p0_fault_support::HeldModel::start(&[ORIGINAL_REPLY]);
    let fixture = p0_fault_support::Fixture::create_through_http(&model).await;
    let gate = p0_fault_support::FaultGate::arm(&fixture.session, Cut::BeforePublish);
    let session = fixture.session.clone();

    let node = fixture.start_gated(&model, &gate);
    let opening = node.session_timeline();
    let client = reqwest::Client::builder().pool_max_idle_per_host(0).build().unwrap();
    let mut stream = session_events::SessionEvents::subscribe(
        &client, &format!("http://{}", node.address), node.product_token(),
        &session, &opening["observation_cursor"], CHILD_BUDGET,
    ).await;
    node.submit("p0-exact-before-publish");
    assert_eq!(node.wait_first_model_call(), ORIGINAL_REPLY);
    let (cursor, running) = stream.until(|event, data| {
        event == "update" && data["snapshot"]["activity"] == "running"
    }).await;
    let run_id = running["snapshot"]["agents"][0]["run_id"].as_str().unwrap();
    let running_card = run_item(&running["upsert_items"], run_id);
    let cursor = json!(cursor.expect("committed running update carries a cursor"));
    model.complete(0);
    model.wait_released(0);
    gate.wait_arrived(Cut::BeforePublish);

    // ---- 2. At the cut: the closing is durable, the lease is gone, the
    //         notification for it has not been published. The model was asked
    //         exactly once, so this is the commit that ended the Run.
    let (official_run, ending_content) = {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        let ending = only(&facts, "run.ended").expect("the terminal fact is durable at the cut");
        let call = only(&facts, "model.call").expect("the committed reply is durable at the cut");
        let step = only(&facts, "step.ended").expect("the step ending is durable at the cut");
        assert_eq!(call.run_id, ending.run_id);
        assert_eq!(step.run_id, ending.run_id);
        let (status, last_outcome, _) = agent(&db, &session);
        assert_eq!((status.as_str(), last_outcome.as_deref()), ("idle", Some("completed")));
        assert!(
            lease(&db, &session).is_none(),
            "the lease was released in the committed transaction"
        );
        (ending.run_id.clone().unwrap(), ending.content.clone())
    };
    assert_eq!(official_run, run_id);
    let committed = node.session_timeline();
    assert_completed(&committed, run_id, running_card, ORIGINAL_REPLY);
    gate.assert_parked(Cut::BeforePublish);
    node.kill();
    drop(stream);

    // ---- 3. Same file, new process, **no gate**. Nothing re-runs, nothing
    //         re-ends; the product reads the official result from the durable
    //         view alone. A committed ending is never re-written, so the
    //         ungated node has no terminal batch to close and never parks.
    let replacement = fixture.start(&model);
    assert_eq!(replacement.session_status()["activity"], "idle");
    let mut stream = session_events::SessionEvents::subscribe(
        &client, &format!("http://{}", replacement.address), replacement.product_token(),
        &session, &cursor, CHILD_BUDGET,
    ).await;
    let (end_cursor, update) = stream.until(|event, data| {
        event == "update" && data["snapshot"]["activity"] == "idle"
    }).await;
    let timeline = replacement.session_timeline();
    assert_eq!(timeline, committed);
    assert_eq!(timeline["observation_cursor"], end_cursor.unwrap());
    assert_eq!(timeline["snapshot"], update["snapshot"]);
    assert_completed(&json!({"snapshot": update["snapshot"], "items": update["upsert_items"]}),
        run_id, running_card, ORIGINAL_REPLY);
    assert!(update["upsert_items"].as_array().unwrap().iter()
        .all(|item| timeline["items"].as_array().unwrap().contains(item)));
    drop(stream);
    assert_eq!(model.calls(), 1, "a committed ending is never re-executed");
    {
        let db = fixture.inspect();
        let facts = facts(&db, &session);
        assert_eq!(only(&facts, "run.ended").expect("still exactly one ending").content, ending_content);
        assert_eq!(
            only(&facts, "run.started").expect("still exactly one start").run_id.as_deref(),
            Some(official_run.as_str())
        );
        assert!(lease(&db, &session).is_none(), "the lease stays released");
    }
    for _ in 0..3 {
        assert_eq!(replacement.session_timeline(), timeline);
    }
    // The restarted, ungated node closed nothing: the ending is byte-identical
    // to the one read at the cut, there is still one start, and the model was
    // never asked again.
    assert_eq!(
        only(&facts(&fixture.inspect(), &session), "run.ended")
            .expect("still exactly one ending")
            .content,
        ending_content
    );
    assert_eq!(model.calls(), 1, "the restart never re-executed the model");
    replacement.process.stop();
}
