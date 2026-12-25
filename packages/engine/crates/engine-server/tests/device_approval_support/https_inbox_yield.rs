//! DV-18 over the real HTTPS Device.
//!
//! A `Bash` command runs behind a file fence; a synthetic user message is admitted while it
//! runs; the Device declares the handoff in the original exec's own receipt, and the same
//! PID continues afterwards. Nothing here summarizes facts by text, and nothing here waits
//! on a duration.
//!
//! Everything real comes from this entry: `tls::LoopbackTls` (throwaway CA + `node:tls`
//! terminator), `Engine::start` with `engine.transport` and `encrypt` for the JWT and the
//! sealed `$enc` Device credential, `Model`, `Engine::{post,new_run,journal,database}`,
//! `WAIT`, `line`, `DEVICE_ID`, `DEVICE_REF`. No authentication is re-implemented.
//!
//! The one thing this module owns is the Device *start*: the entry's `Device::start` passes
//! no `--run-profile-file`, and a Run profile is what gives a host a Shell (`device-executor
//! /src/http.rs:358`). The profile is the operator's own declaration — a Run profile must put
//! managed STDIO MCP in scope, so it names a launch directory.
//! That grants nothing; it is the shape the Device itself requires of a Run host.

use super::*;

/// Half of the Engine's 30 000 ms Bash default budget. A yield is the 0.5 s inbox probe plus
/// at most a 5 s grace, so a correct handoff lands far inside this; a budget expiry, which
/// this fixture can only reach at the command's own 25 s self-limit, cannot.
const HANDOFF_BOUND: Duration = Duration::from_secs(15);

const CALL: &str = "https-inbox-yield";
const MESSAGE: &str = "https-inbox-followup";

/// The real `anywhere-device http` listener carrying a Run profile.
///
/// Device *startup* only: the same `--credential-sha256-file` the entry's `Device::start`
/// passes, plus the private profile file a Run host needs. The credential itself is still
/// produced by the entry's `encrypt`.
struct RunHost {
    child: Child,
    origin: String,
}

impl RunHost {
    async fn start(fixture: &Path, root: &Path, credential: &Path) -> Self {
        // A profile is private material: `RunProfile::load` reads it with the same 0600,
        // single-link rule as the credential digest.
        let profile = fixture.join("run-profile.json");
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&profile)
            .unwrap();
        // Unsandboxed launches are in scope because this fixture's `Bash` policy is
        // `no_boundary` (see `Fixture::config`), and the launch directory puts managed STDIO
        // MCP in scope while approving no launch — the smallest profile a Run host accepts.
        file.write_all(
            json!({"allow_unsandboxed":true,
                "stdio_cwd":root.to_str().expect("the fixture root is UTF-8")})
            .to_string()
            .as_bytes(),
        )
        .unwrap();
        drop(file);
        let executable =
            Path::new(env!("CARGO_BIN_EXE_anywhere-engine")).with_file_name("anywhere-device");
        let mut child = Command::new(executable)
            .args([
                "http",
                "--listen",
                "127.0.0.1:0",
                "--device-id",
                DEVICE_ID,
                "--credential-sha256-file",
            ])
            .arg(credential)
            .arg("--run-profile-file")
            .arg(&profile)
            .env_clear()
            .current_dir(root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect(
                "build the workspace's real anywhere-device binary before running this contract",
            );
        let listening: Value = serde_json::from_str(&line(&mut child).await).unwrap();
        assert_eq!(listening["type"], "listening");
        let origin = format!("http://{}", listening["address"].as_str().unwrap());
        Self { child, origin }
    }

    /// Retire the host the way its supervisor does — SIGTERM, then wait — so the Device's
    /// own shutdown path runs and the processes it owns are released by it.
    async fn stop(mut self) {
        use rustix::process::{Signal, kill_process};
        let pid = self.child.id().and_then(|id| rustix::process::Pid::from_raw(id as i32))
            .expect("the Device is still owned by the fixture");
        kill_process(pid, Signal::TERM).expect("SIGTERM reaches the Device");
        let status = self
            .child
            .wait()
            .await
            .expect("the Device exits on its own");
        assert!(
            status.success(),
            "the Device must exit cleanly, got {status}"
        );
    }
}

/// Everything one Run needs, so both cases below read as the story they tell.
struct Fixture {
    _directory: tempfile::TempDir,
    root: std::path::PathBuf,
    sealed: Value,
    host: RunHost,
    tls: tls::LoopbackTls,
    engine: Engine,
}

impl Fixture {
    async fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let fixture = directory.path().canonicalize().unwrap();
        // The Run's `cwd`, and where the command writes its fence files. Kept apart from
        // `fixture` so the credential and the CA never sit inside the Run root.
        let root = fixture.join("workspace");
        fs::create_dir(&root).unwrap();
        let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
        let credential = fixture.join("credential.sha256");
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&credential)
            .unwrap();
        writeln!(file, "{:x}", Sha256::digest(token.as_bytes())).unwrap();
        drop(file);
        let host = RunHost::start(&fixture, &root, &credential).await;
        // The fixture's TLS helper wants a primary and a replacement route; this Run only
        // ever uses the primary, so both terminate on the same real Device.
        let tls = tls::LoopbackTls::start(&fixture, &host.origin, &host.origin).await;
        let engine = Engine::start(&fixture).await;
        let sealed = encrypt(&engine.transport, token.as_str());
        Self {
            _directory: directory,
            root,
            sealed,
            host,
            tls,
            engine,
        }
    }

    /// The Device declaration and the Run config that reaches it.
    ///
    /// `write.allow: ["*"]` is the one shape that keeps the Engine's remote command policy
    /// at `no_boundary` (`bash/remote.rs`): the Device then launches with no sandbox asked
    /// for, which is what this host can honour. A policy fact, not a weaker identity.
    fn config(&self, model: &Model) -> Value {
        // `serde_json::json!` has no `Serialize` impl for `Path`, so paths go in as `str`.
        let root = self.root.to_str().expect("the fixture root is UTF-8");
        json!({
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["Bash"]},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":model.origin,"timeout_s":30,"max_retries":0}],
            "devices":{"list":[{"id":DEVICE_REF,"device_id":DEVICE_ID,"type":"http","root":root,
                "base_url":self.tls.origin,"tls_ca_pem":self.tls.ca_pem,"token":self.sealed}]},
            "workspaces":{"active":"fixture","list":[{"id":"fixture","device":DEVICE_REF,"path":root}]},
            "permission":{"presence":"unattended","attitude":"proceed","description":"HTTPS yield fixture",
                "rules":[],"paths":{"write":{"allow":["*"]},"read":{"deny":[]}}},
        })
    }

    /// Send one Bash call from the scripted model.
    async fn ask_bash(&self, model: &mut Model, intent: &str, command: &str) {
        model
            .answer(
                "response.output_item.done",
                json!({"output_index":0,"item":{
                    "type":"function_call","call_id":CALL,"name":"Bash",
                    "arguments":json!({"intent":intent,"command":command}).to_string(),
                }}),
            )
            .await;
    }

    /// The settled `tool.ended` for this call, with its journal position.
    fn ended(&self, session: &str) -> Option<(usize, Value)> {
        self.engine
            .journal(session)
            .into_iter()
            .enumerate()
            .find(|(_, row)| row.kind == "tool.ended" && row.content["call_id"] == CALL)
            .map(|(index, row)| (index, row.content))
    }

    /// Whether this exact message is durable in the inbox and still unread by the Run.
    ///
    /// The `inbox` row with this `request_id` proves admission; the absence of an
    /// `input.received` with the same id proves the Run has not taken it. Both are facts a
    /// product caller can see; no store-side content predicate is copied.
    fn message_waiting(&self, session: &str, request_id: &str) -> bool {
        let enqueued = self
            .engine
            .database
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM inbox WHERE session_id = ?1 AND agent_id = 'm' AND request_id = ?2)",
                params![session, request_id],
                |row| row.get::<_, bool>(0),
            )
            .unwrap();
        let consumed = self
            .engine
            .journal(session)
            .iter()
            .any(|row| row.kind == "input.received" && row.content["request_id"] == request_id);
        enqueued && !consumed
    }

    /// The registered background row joined to its own declaration.
    fn registration(&self, session: &str) -> [String; 6] {
        self.engine
            .database
            .query_row(
                "SELECT b.call_id, b.device_id, b.stable_device_id, b.runtime_instance_id,
                        b.workspace_id, b.note
                 FROM background_process AS b JOIN journal AS j USING (session_id, agent_id)
                 WHERE b.session_id = ?1 AND b.agent_id = 'm' AND j.type = 'tool.ended'
                   AND b.process_id = json_extract(j.content, '$.background_process.process_id')
                   AND b.call_id = json_extract(j.content, '$.background_process.execution_call_id')",
                [session],
                |row| {
                    Ok([
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ])
                },
            )
            .unwrap()
    }

    fn registered(&self, session: &str) -> i64 {
        self.engine
            .database
            .query_row(
                "SELECT count(*) FROM background_process WHERE session_id = ?1",
                [session],
                |row| row.get(0),
            )
            .unwrap()
    }

    async fn stop(self) {
        self.tls.stop().await;
        self.host.stop().await;
        self.engine.stop().await;
    }
}

/// Poll a fact until it holds or the fixture's own deadline passes.
async fn wait<T>(mut check: impl FnMut() -> Option<T>) -> T {
    timeout(WAIT, async {
        loop {
            if let Some(value) = check() {
                return value;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the HTTPS fixture did not reach the expected state")
}

/// Answer the model's next turn and wait for the Run's own terminal fact.
///
/// After a tool settles the Run reads the follow-up message at a step boundary and asks the
/// model once more, so the scripted model must answer before teardown. This is the entry's
/// own pattern (`model.finish()` then `wait_for("run.ended")`); only the journal decides
/// when the fixture may stop.
async fn settle(fixture: &Fixture, model: &mut Model, session: &str) {
    model.finish().await;
    fixture.engine.wait_for(session, "run.ended", false).await;
}

fn file_pid(path: &Path) -> impl FnMut() -> Option<i32> + '_ {
    move || {
        fs::read_to_string(path)
            .ok()
            .and_then(|text| text.trim().parse().ok())
    }
}

#[tokio::test]
async fn a_remote_bash_yields_to_an_inbox_message_over_https_and_the_same_process_finishes() {
    let fixture = Fixture::start().await;
    let mut model = Model::start_for("Bash").await;
    let session = fixture.engine.new_run("https-yield", &fixture.config(&model)).await;

    // Started marker, then a release fence. `SECONDS` only bounds a hung fixture; the loop
    // below polls a file, not a duration.
    let command = "printf '%s\\n' \"$$\" > started-pid || exit 11\n\
         printf 'started\\n' || exit 12\n\
         SECONDS=0\n\
         while [ ! -f release ] && [ \"$SECONDS\" -lt 25 ]; do /bin/sleep .05; done\n\
         test -f release || exit 15\n\
         printf '%s\\n' \"$$\" > resumed-pid || exit 16\n\
         printf 'finished\\n' || exit 17";
    fixture
        .ask_bash(&mut model, "Wait behind the HTTPS fixture fence", command)
        .await;

    // The command must really be running before a message can arrive "mid-run".
    let started_pid_file = fixture.root.join("started-pid");
    let original = wait(file_pid(&started_pid_file)).await;
    wait(|| {
        fixture
            .engine
            .journal(&session)
            .iter()
            .any(|row| row.kind == "tool.dispatched" && row.content["call_id"] == CALL)
            .then_some(())
    })
    .await;
    assert!(
        !fixture.message_waiting(&session, MESSAGE),
        "nothing may already be waiting"
    );
    assert!(
        fixture.ended(&session).is_none(),
        "the tool has not settled yet"
    );

    let receipt = fixture
        .engine
        .post(
            "/sessions/inputs/submit",
            json!({"session_id":session,"request_id":MESSAGE,
            "input":{"kind":"message","text":"A synthetic user message arrives while the HTTPS command runs."},
            "config":fixture.config(&model)}),
        )
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":MESSAGE}));

    // Durable proof the message is waiting while the tool holds the foreground.
    wait(|| fixture.message_waiting(&session, MESSAGE).then_some(())).await;
    assert!(
        fixture.ended(&session).is_none(),
        "the command still holds the foreground"
    );
    let observed_at = std::time::Instant::now();

    // The original exec's own receipt decides the outcome.
    let (_, end) = wait(|| fixture.ended(&session)).await;
    let elapsed = observed_at.elapsed();

    assert_eq!(end["outcome"], "completed", "{end}");
    let Some(background) = end
        .get("background_process")
        .filter(|value| value.is_object())
    else {
        panic!("a message admitted mid-run must produce a handoff declaration: {end}");
    };
    assert_eq!(
        background["reason"], "inbox",
        "the Device must declare the inbox reason, not a budget one: {end}"
    );
    assert!(
        elapsed < HANDOFF_BOUND,
        "a yield lands inside half the 30 s budget; took {elapsed:?}"
    );
    assert_eq!(end["message"]["metadata"]["backgrounded"], true);
    assert_eq!(end["message"]["metadata"]["timed_out"], false);

    // The text handed to the model states the reason and the process handle, nothing else.
    let content = end["message"]["content"].as_str().unwrap();
    assert!(
        content.contains("A new inbox message arrived. The command yielded to the background."),
        "{content}"
    );
    let process_id = background["process_id"]
        .as_str()
        .expect("an inbox yield declares the process");
    assert!(!process_id.is_empty());
    assert!(
        content.contains(&format!("Process ID {process_id}")),
        "{content}"
    );
    assert!(
        content.starts_with("started\n"),
        "output produced so far is kept: {content}"
    );

    // The same identity fields the local path asserts, now from the HTTPS Device.
    assert_eq!(background["execution_call_id"], CALL);
    assert_eq!(background["device_id"], DEVICE_REF);
    assert_eq!(background["workspace"], "fixture");
    assert_eq!(background["note"], "Wait behind the HTTPS fixture fence");
    assert_eq!(background["stable_device_id"], json!(DEVICE_ID));

    // BP-02: the registration a budget handoff also writes, joined by process and call id.
    assert_eq!(
        json!(fixture.registration(&session)),
        json!([
            CALL,
            DEVICE_REF,
            background["stable_device_id"],
            background["runtime_instance_id"],
            "fixture",
            background["note"]
        ])
    );
    assert_eq!(
        fixture.registered(&session),
        1,
        "one handoff, one registration"
    );

    // The handoff restarted nothing: the same PID continues after the fence opens.
    assert!(rustix::process::test_kill_process(rustix::process::Pid::from_raw(original).unwrap()).is_ok());
    fs::write(fixture.root.join("release"), "go").unwrap();
    let resumed_pid_file = fixture.root.join("resumed-pid");
    let resumed = wait(file_pid(&resumed_pid_file)).await;
    assert_eq!(
        resumed, original,
        "the backgrounded process is the original one"
    );

    // And it finishes on its own, into the log the Engine handed out.
    let log_path = background["log_path"].as_str().unwrap();
    assert!(
        !log_path.is_empty(),
        "a handoff always declares where the log is written"
    );
    wait(|| {
        fs::read_to_string(log_path)
            .unwrap_or_default()
            .contains("finished")
            .then_some(())
    })
    .await;

    // Exactly one tool result and one settlement for the original process.
    assert_eq!(
        fixture
            .engine
            .journal(&session)
            .iter()
            .filter(|row| row.kind == "tool.ended" && row.content["call_id"] == CALL)
            .count(),
        1
    );
    let notice = wait(|| {
        let mut query = fixture.engine.database.prepare(
            "SELECT origin FROM inbox WHERE session_id = ?1 AND kind = 'background_process'
             UNION ALL
             SELECT json_extract(m.value, '$.payload.origin')
               FROM journal AS j, json_each(j.content, '$.messages') AS m
              WHERE j.session_id = ?1 AND j.type = 'input.received'
                AND json_extract(m.value, '$.kind') = 'background_process'",
        ).unwrap();
        let notices = query.query_map([&session], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        if notices.is_empty() {
            return None;
        }
        assert_eq!(notices.len(), 1);
        Some(serde_json::from_str::<Value>(&notices[0]).unwrap())
    }).await;
    assert_eq!(notice["process_id"], process_id);
    assert_eq!(notice["call_id"], CALL);
    assert_eq!(notice["device_id"], DEVICE_REF);
    assert_eq!(notice["outcome"], "completed");
    assert_eq!(fixture.registered(&session), 0);

    settle(&fixture, &mut model, &session).await;
    fixture.stop().await;
}

#[tokio::test]
async fn a_remote_command_that_settles_before_the_message_arrives_reports_no_handoff() {
    // The deterministic control over the same HTTPS path: the tool settles first, so no
    // handoff may be declared and nothing may be registered. The message then shows up as an
    // `input.received` strictly after the tool's own `tool.ended` in the journal.
    let fixture = Fixture::start().await;
    let mut model = Model::start_for("Bash").await;
    let session = fixture.engine.new_run("https-settles-first", &fixture.config(&model)).await;
    fixture
        .ask_bash(
            &mut model,
            "Finish immediately over HTTPS",
            "printf 'done-first\\n'",
        )
        .await;

    let (tool_end_at, end) = wait(|| fixture.ended(&session)).await;
    assert_eq!(end["outcome"], "completed", "{end}");
    assert_eq!(end["message"]["content"], "done-first\n");
    assert_eq!(end["message"]["metadata"]["backgrounded"], false);
    assert!(end.get("background_process").is_none(), "{end}");
    assert_eq!(fixture.registered(&session), 0);
    settle(&fixture, &mut model, &session).await;

    let receipt = fixture
        .engine
        .post(
            "/sessions/inputs/submit",
            json!({"session_id":session,"request_id":MESSAGE,
            "input":{"kind":"message","text":"A message that arrives after the HTTPS command already finished."},
            "config":fixture.config(&model)}),
        )
        .await;
    assert_eq!(receipt, json!({"status":"accepted","request_id":MESSAGE}));

    let received_at = wait(|| {
        fixture
            .engine
            .journal(&session)
            .into_iter()
            .position(|row| row.kind == "input.received" && row.content["request_id"] == MESSAGE)
    })
    .await;
    assert!(
        tool_end_at < received_at,
        "the message was read after tool.ended ({tool_end_at} < {received_at})"
    );
    assert_eq!(fixture.registered(&session), 0);

    settle(&fixture, &mut model, &session).await;
    fixture.stop().await;
}
