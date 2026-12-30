//! Native Windows Run through the public loopback HTTP listener.

#![cfg(windows)]

use anywhere_device_executor::local_ipc::PROTOCOL_VERSION;
use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};

use anywhere_device_executor::http::admission_deadline;
use anywhere_device_job_windows::create_private_directory;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const DEVICE: &str = "windows-http-fixture";
const TOKEN: &str = "synthetic-windows-http-credential";

struct Listener(Child);

impl Drop for Listener {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Listener {
    fn start(private: &Path, profile: Option<&Path>, temp: &Path) -> (Self, String) {
        let credential = private.join("credential.digest");
        fs::write(&credential, format!("{:x}\n", Sha256::digest(TOKEN))).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-device"));
        command
            .args(["http", "--listen", "127.0.0.1:0", "--device-id", DEVICE])
            .arg("--credential-sha256-file")
            .arg(credential)
            .env("TEMP", temp)
            .env("TMP", temp)
            .stdin(Stdio::null())
            .stdout(Stdio::piped());
        if let Some(profile) = profile {
            command.arg("--run-profile-file").arg(profile);
        }
        let mut listener = Self(command.spawn().unwrap());
        let stdout = listener.0.stdout.take().unwrap();
        let (send, receive) = mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let ready = BufReader::new(stdout).lines().next().transpose();
            let _ = send.send(ready);
        });
        let ready = receive
            .recv_timeout(Duration::from_secs(20))
            .expect("Device listener readiness")
            .unwrap()
            .expect("listener exited before readiness");
        let ready: Value = serde_json::from_str(&ready).unwrap();
        assert_eq!(ready["type"], "listening");
        let endpoint = format!("http://{}/v1/device", ready["address"].as_str().unwrap());
        (listener, endpoint)
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(25))
        .build()
        .unwrap()
}

fn envelope(request_id: &str, operation: &str, params: Value, sample: Option<&Value>) -> Value {
    let mut envelope = json!({
        "protocol_version": PROTOCOL_VERSION,
        "device_id": DEVICE,
        "request_id": request_id,
        "operation": operation,
        "params": params,
        "authorization": {
            "stage": "device_dispatch", "transport": "http",
            "auth_context": {"kind": "direct_device", "authorization_context_id": "http-windows-run"},
            "device_auth": {"scheme": "bearer", "credential": TOKEN},
        },
    });
    if let Some(sample) = sample {
        envelope["runtime_instance_id"] = sample["runtime_instance_id"].clone();
        envelope["admission_clock_id"] = sample["clock_id"].clone();
        envelope["admission_sample_id"] = sample["sample_id"].clone();
        envelope["admission_deadline_at"] =
            json!(admission_deadline(sample["device_sent_at"].as_str().unwrap(), 30_000).unwrap());
    }
    envelope
}

async fn dispatch(
    client: &reqwest::Client,
    endpoint: &str,
    request_id: &str,
    operation: &str,
    params: Value,
    sample: Option<&Value>,
) -> Value {
    send(
        client,
        endpoint,
        &envelope(request_id, operation, params, sample),
    )
    .await
}

async fn send(client: &reqwest::Client, endpoint: &str, envelope: &Value) -> Value {
    let response = client
        .post(endpoint)
        .header("content-type", "application/json")
        .body(envelope.to_string())
        .send()
        .await
        .unwrap();
    let status = response.status();
    let body = response.text().await.unwrap();
    assert_eq!(
        status,
        reqwest::StatusCode::OK,
        "{}: {body}",
        envelope["operation"]
    );
    serde_json::from_str(&body).unwrap()
}

fn result(receipt: &Value) -> &Value {
    assert_eq!(receipt["state"], "completed", "{receipt}");
    assert_eq!(receipt["result_certainty"], "known", "{receipt}");
    &receipt["result"]
}

// @scenario rust-windows-sandbox-http@19e02d4657a1cab0
#[tokio::test]
// @scenario windows-private-temporary@1991b7c07e98c4ff
// @scenario windows-device-shell@9eccc62aac11e19f
async fn http_run_enforces_windows_sandbox_under_the_hosts_launch_authority() {
    let fixture = tempfile::tempdir().unwrap();
    // The listener and child processes use an actual owner-only fixture ACL.
    let canonical = fixture.path().canonicalize().unwrap();
    let encoded = canonical.to_str().unwrap();
    let root = std::path::Path::new(encoded.strip_prefix(r"\\?\").unwrap_or(encoded));
    let private = root.join("private");
    create_private_directory(&private).unwrap();
    let temp = private.join("runtime-temp");
    fs::create_dir(&temp).unwrap();
    // An inherited OWNER RIGHTS ACE is unusable to the restricted token. The
    // Device must build its own private command temp with an explicit user ACE.
    let system = PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join("System32");
    let owner_parent = Command::new(system.join("icacls.exe"))
        .arg(&temp)
        .args([
            "/inheritance:r",
            "/grant:r",
            "*S-1-3-4:(OI)(CI)F",
            "*S-1-5-18:(OI)(CI)F",
        ])
        .output()
        .unwrap();
    assert!(owner_parent.status.success(), "{:?}", owner_parent);
    let work = private.join("work");
    fs::create_dir(&work).unwrap();
    for name in ["allowed", "outside"] {
        fs::create_dir(work.join(name)).unwrap();
    }
    let profile = private.join("run.json");
    fs::write(
        &profile,
        json!({"stdio_cwd": work, "allow_unsandboxed": false, "allow_pty": true}).to_string(),
    )
    .unwrap();

    let (_listener, endpoint) = Listener::start(&private, Some(&profile), &temp);
    let client = client();
    let passive = dispatch(
        &client,
        &endpoint,
        "passive",
        "capabilities",
        json!({}),
        None,
    )
    .await;
    let facts = result(&passive);
    assert!(facts.get("kind").is_none());
    assert_eq!(facts["os"], "windows");
    assert!(
        facts["shell_syntax"]
            .as_str()
            .unwrap()
            .starts_with("PowerShell:")
    );
    assert_eq!(facts["sandbox"], "none");

    let sample = &facts["admission_clock"];
    let file = work.join("overwrite.txt");
    let original = b"original fixture content";
    let replacement = b"replacement fixture bytes";
    let file_args = |bytes: &[u8]| json!({"root":work,"path":"overwrite.txt","data_b64":STANDARD.encode(bytes)});
    let initial = dispatch(
        &client,
        &endpoint,
        "initial-file",
        "file.write",
        file_args(original),
        Some(sample),
    )
    .await;
    assert_eq!(
        result(&initial)["content_hash"],
        format!("{:x}", Sha256::digest(original))
    );
    let icacls = system.join("icacls.exe");
    let custom_acl = Command::new(&icacls)
        .arg(&file)
        .args(["/grant", "*S-1-5-32-545:R"])
        .output()
        .unwrap();
    assert!(custom_acl.status.success(), "{custom_acl:?}");
    let access = || {
        let acl = Command::new(&icacls).arg(&file).output().unwrap();
        assert!(acl.status.success(), "{acl:?}");
        acl.stdout
    };
    let original_acl = access();
    let mut create_only = file_args(replacement);
    create_only["create_new"] = json!(true);
    let refused = dispatch(
        &client,
        &endpoint,
        "new-file-conflict",
        "file.write",
        create_only,
        Some(sample),
    )
    .await;
    assert_eq!(refused["error"]["code"], "FILE_CONFLICT", "{refused}");
    assert_eq!(fs::read(&file).unwrap(), original);
    assert_eq!(access(), original_acl);

    let written = dispatch(
        &client,
        &endpoint,
        "compare-native-write-acl",
        "file.write",
        file_args(replacement),
        Some(sample),
    )
    .await;
    assert_eq!(
        result(&written)["content_hash"],
        format!("{:x}", Sha256::digest(replacement))
    );
    assert_eq!(fs::read(&file).unwrap(), replacement);
    assert_eq!(access(), original_acl);
    let file_caps = dispatch(&client, &endpoint, "file-operation-capabilities", "capabilities", json!({}), None).await;
    assert_eq!(result(&file_caps)["sandbox"], "none");

    let request = |command, policy| {
        json!({
            "root": work, "cwd": work, "command": command, "timeout_ms": 15_000,
            "max_output_bytes": 4096, "background_on_budget": false, "policy": policy,
        })
    };
    let refused = dispatch(
        &client,
        &endpoint,
        "unbounded",
        "exec",
        request(
            "Set-Content unbounded.txt ran",
            json!({"apply_sandbox":false,"outside_sandbox":false}),
        ),
        Some(&facts["admission_clock"]),
    )
    .await;
    assert_eq!(refused["state"], "rejected", "{refused}");
    assert_eq!(refused["result_certainty"], "not_executed");
    assert_eq!(refused["error"]["code"], "PERMISSION_DENIED");
    assert!(!work.join("unbounded.txt").exists());

    let probe = dispatch(
        &client,
        &endpoint,
        "probe",
        "capabilities",
        json!({"probe_sandbox":true}),
        None,
    )
    .await;
    let facts = result(&probe);
    let command_temp = PathBuf::from(facts["directories"]["tmp"].as_str().unwrap());
    assert_eq!(command_temp.parent(), Some(temp.as_path()));
    fs::write(command_temp.join("marker.txt"), "private-temp-readable\n").unwrap();
    assert_eq!(facts["sandbox"], "windows-acl-write", "{facts}");
    assert_eq!(
        facts["sandbox_features"],
        json!({
            "read_deny":false, "write_deny":false, "multiple_write_roots":true, "enforcement":"partial",
        })
    );
    let bounded = dispatch(&client, &endpoint, "bounded", "exec", request(
        "Get-Content -LiteralPath (Join-Path $env:TEMP 'marker.txt') -ErrorAction Stop; Set-Content allowed/marker.txt allowed -ErrorAction Stop; Set-Content outside/marker.txt denied -ErrorAction Stop",
        json!({"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{
            "writable":["allowed",facts["directories"]["tmp"]],
        }}),
    ), Some(&facts["admission_clock"])).await;
    let executed = result(&bounded);
    assert!(
        executed["output"]
            .as_str()
            .unwrap()
            .contains("private-temp-readable"),
        "{executed}"
    );
    assert!(
        executed["exit_code"].as_i64().is_some_and(|code| code != 0),
        "{executed}"
    );
    assert_eq!(
        fs::read_to_string(work.join("allowed/marker.txt"))
            .unwrap()
            .trim(),
        "allowed"
    );
    assert!(!work.join("outside/marker.txt").exists());

    let command = concat!(
        "$line = Read-Host; if ($line -ne 'fixture-input') { exit 2 }; ",
        "try { Set-Content outside/pty.txt denied -ErrorAction Stop; exit 3 } catch {}; ",
        "$child = Start-Process -FilePath (Join-Path $env:SystemRoot 'System32/PING.exe') ",
        "-ArgumentList '-n','30','127.0.0.1' -NoNewWindow -PassThru -ErrorAction Stop; ",
        "Set-Content allowed/terminal.pid ('{0},{1}' -f $PID,$child.Id) -ErrorAction Stop; ",
        "$null = Read-Host",
    );
    let terminal = dispatch(
        &client, &endpoint, "terminal-open", "terminal.open",
        json!({"root":work,"cwd":work,"cols":80,"rows":24,
            "command":command,
            "policy":{"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{"writable":["allowed",facts["directories"]["tmp"]]}},
        }), Some(&facts["admission_clock"]),
    ).await;
    let terminal_id = result(&terminal)["terminal_id"].as_str().unwrap();
    let input = dispatch(
        &client, &endpoint, "terminal-input", "terminal.input",
        json!({"terminal_id":terminal_id,"input_id":"fixture-input","data_b64":STANDARD.encode(b"fixture-input\r")}),
        Some(&facts["admission_clock"]),
    ).await;
    assert_eq!(result(&input)["accepted"], true, "{input}");
    let deadline = Instant::now() + Duration::from_secs(10);
    let pid_file = work.join("allowed/terminal.pid");
    let pids: (u32, u32) = loop {
        if let Ok(contents) = fs::read_to_string(&pid_file) {
            // Require the final newline so a partially written numeric PID cannot pass.
            if contents.ends_with('\n') {
                let (shell, child) = contents.trim().split_once(',').unwrap();
                break (shell.parse().unwrap(), child.parse().unwrap());
            }
        }
        assert!(
            Instant::now() < deadline,
            "terminal did not read input and write its marker"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(!work.join("outside/pty.txt").exists());
    let tasklist =
        PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join(r"System32\tasklist.exe");
    let alive = |pid| {
        let output = Command::new(&tasklist)
            .args(["/NH", "/FO", "CSV", "/FI", &format!("PID eq {pid}")])
            .output()
            .unwrap();
        assert!(output.status.success());
        String::from_utf8_lossy(&output.stdout).contains(&format!("\",\"{pid}\",\""))
    };
    assert_ne!(pids.0, pids.1);
    assert!(
        alive(pids.0),
        "PowerShell must be waiting for the next terminal input"
    );
    assert!(alive(pids.1), "the terminal child must still be running");
    let close = dispatch(
        &client,
        &endpoint,
        "terminal-close",
        "terminal.close",
        json!({"terminal_id":terminal_id}),
        Some(&facts["admission_clock"]),
    )
    .await;
    assert_eq!(result(&close)["state"], "closed", "{close}");
    assert!(
        !alive(pids.0),
        "terminal close must confirm that PowerShell is gone"
    );
    assert!(
        !alive(pids.1),
        "terminal close must reap the terminal child"
    );

    // Drive ConPTY beyond the retention window before reading a snapshot.
    let sample = dispatch(
        &client,
        &endpoint,
        "refresh-clock",
        "capabilities",
        json!({}),
        None,
    )
    .await;
    let sample = &result(&sample)["admission_clock"];
    let flood = dispatch(
        &client, &endpoint, "terminal-flood", "terminal.open",
        json!({"root":work,"cwd":work,"cols":80,"rows":24,
            "command":"1..384 | ForEach-Object { Write-Output ('Z' * 4096) }; Write-Output 'fixture-terminal-flood-end'; exit 0",
            "policy":{"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{"writable":[facts["directories"]["tmp"]]}},
        }), Some(sample),
    ).await;
    let flood_id = result(&flood)["terminal_id"].as_str().unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let status = dispatch(
            &client,
            &endpoint,
            "flood-status",
            "terminal.status",
            json!({"terminal_id":flood_id}),
            Some(sample),
        )
        .await;
        let status = result(&status);
        if status["state"] == "exited" {
            assert_eq!(status["exit_code"], 0, "{status}");
            break;
        }
        assert_eq!(status["state"], "running", "{status}");
        assert!(
            Instant::now() < deadline,
            "the terminal did not drain its output"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let snapshot = dispatch(
        &client,
        &endpoint,
        "flood-snapshot",
        "terminal.output",
        json!({"terminal_id":flood_id,"offset":0,"follow":false}),
        Some(sample),
    )
    .await;
    let snapshot = result(&snapshot);
    assert_eq!(snapshot["mode"], "snapshot");
    let events = snapshot["events"].as_array().unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0]["kind"], "gap");
    assert_eq!(events[1]["kind"], "data");
    assert_eq!(events[2]["kind"], "end");
    let base = events[0]["next_offset"].as_u64().unwrap();
    assert!(base > 0);
    assert_eq!(events[0]["base_offset"], base);
    assert_eq!(events[1]["base_offset"], base);
    let end = events[1]["next_offset"].as_u64().unwrap();
    let data = STANDARD
        .decode(events[1]["data_b64"].as_str().unwrap())
        .unwrap();
    assert_eq!(data.len(), 1024 * 1024);
    assert_eq!(end - base, data.len() as u64);
    assert!(
        data.windows(b"fixture-terminal-flood-end".len())
            .any(|bytes| bytes == b"fixture-terminal-flood-end")
    );
    assert_eq!(events[2]["exit_code"], 0);
    let stale = dispatch(
        &client,
        &endpoint,
        "flood-stale-snapshot",
        "terminal.output",
        json!({"terminal_id":flood_id,"offset":base - 1,"follow":false}),
        Some(sample),
    )
    .await;
    assert_eq!(result(&stale)["events"][0]["next_offset"], base);
    assert_eq!(
        result(&stale)["events"][1]["data_b64"],
        events[1]["data_b64"]
    );
}

async fn next_event(
    response: &mut reqwest::Response,
    pending: &mut Vec<u8>,
) -> Option<(String, Value)> {
    loop {
        if let Some(end) = pending.windows(2).position(|bytes| bytes == b"\n\n") {
            let frame: Vec<_> = pending.drain(..end + 2).collect();
            let frame = std::str::from_utf8(&frame).unwrap();
            if frame.starts_with(':') {
                continue;
            }
            let (kind, data) = frame.trim_end().split_once("\ndata: ").unwrap();
            return Some((
                kind.strip_prefix("event: ").unwrap().to_owned(),
                serde_json::from_str(data).unwrap(),
            ));
        }
        match response.chunk().await.unwrap() {
            Some(bytes) => pending.extend_from_slice(&bytes),
            None => {
                assert!(pending.is_empty(), "truncated SSE frame: {pending:?}");
                return None;
            }
        }
    }
}

// Windows counterpart to the device-host-environment scenario.
// @proves DV-06 DV-30 DV-33
#[tokio::test]
async fn windows_http_redelivery_and_restart_preserve_only_the_requested_files() {
    let fixture = tempfile::tempdir().unwrap();
    let private = fixture.path().join("private");
    create_private_directory(&private).unwrap();
    let temp = private.join("temp");
    let work = private.join("work");
    fs::create_dir(&temp).unwrap();
    fs::create_dir(&work).unwrap();
    let profile = private.join("run.json");
    fs::write(
        &profile,
        json!({"stdio_cwd":work,"allow_unsandboxed":true,"allow_pty":true}).to_string(),
    )
    .unwrap();
    let entries = || {
        let mut names: Vec<_> = work
            .read_dir()
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort_unstable();
        names
    };
    let (mut listener, endpoint) = Listener::start(&private, Some(&profile), &temp);
    let client = client();
    let facts = dispatch(&client, &endpoint, "facts", "capabilities", json!({}), None).await;
    let facts = result(&facts);
    assert!(facts.get("kind").is_none());
    assert_eq!(facts["request_dedupe"], false);
    assert_eq!(facts["terminal_input_dedupe_window"], 4096);
    let sample = &facts["admission_clock"];
    assert!(entries().is_empty());

    let written = dispatch(
        &client,
        &endpoint,
        "write",
        "file.write",
        json!({
            "root":work,"path":"saved","data_b64":STANDARD.encode(b"host data"),"create_new":true,
        }),
        Some(sample),
    )
    .await;
    assert_eq!(result(&written)["size"], 9);
    let read = dispatch(
        &client,
        &endpoint,
        "read",
        "file.read",
        json!({
            "root":work,"path":"saved","offset":0,
        }),
        Some(sample),
    )
    .await;
    assert_eq!(
        STANDARD
            .decode(result(&read)["data_b64"].as_str().unwrap())
            .unwrap(),
        b"host data"
    );

    let policy = json!({"apply_sandbox":false,"outside_sandbox":false});
    let exec = envelope(
        "redelivered",
        "exec",
        json!({
            "root":work,"cwd":work,
            "command":"[IO.File]::AppendAllText((Join-Path $PWD.ProviderPath 'count'), 'x'); exit 0",
            "policy":policy,"timeout_ms":10_000,"max_output_bytes":4096,"background_on_budget":false,
        }),
        Some(sample),
    );
    for expected in [b"x".as_slice(), b"xx".as_slice()] {
        let receipt = send(&client, &endpoint, &exec).await;
        assert_eq!(result(&receipt)["exit_code"], 0);
        assert_eq!(fs::read(work.join("count")).unwrap(), expected);
    }

    let opened = dispatch(
        &client,
        &endpoint,
        "open",
        "terminal.open",
        json!({
            "root":work,"cwd":work,"cols":80,"rows":24,"policy":policy,
            "command":"[Console]::WriteLine('restart-fixture-ready'); [void][Console]::ReadLine()",
        }),
        Some(sample),
    )
    .await;
    let terminal = result(&opened)["terminal_id"].as_str().unwrap();
    let request = envelope(
        "follow",
        "terminal.output",
        json!({"terminal_id":terminal,"offset":0,"follow":true}),
        Some(sample),
    );
    let mut follow = client
        .post(&endpoint)
        .header("content-type", "application/json")
        .header("accept", "text/event-stream")
        .body(request.to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(follow.status(), reqwest::StatusCode::OK);
    assert_eq!(
        follow.headers()[reqwest::header::CONTENT_TYPE],
        "text/event-stream"
    );
    let mut pending = Vec::new();
    let (event, attached) = next_event(&mut follow, &mut pending).await.unwrap();
    assert_eq!(event, "response");
    assert_eq!(result(&attached)["mode"], "follow");
    let stream = result(&attached)["stream_id"].as_str().unwrap();
    let mut output = Vec::new();
    let ready = b"restart-fixture-ready";
    while !output.windows(ready.len()).any(|bytes| bytes == ready) {
        let (event, frame) = next_event(&mut follow, &mut pending).await.unwrap();
        assert_eq!(event, "stream");
        assert_eq!(frame["stream_id"], stream);
        assert_eq!(frame["kind"], "data", "{frame}");
        output.extend(
            STANDARD
                .decode(frame["data_b64"].as_str().unwrap())
                .unwrap(),
        );
    }
    drop(follow);
    let status = envelope(
        "status",
        "terminal.status",
        json!({"terminal_id":terminal}),
        Some(sample),
    );
    assert_eq!(
        result(&send(&client, &endpoint, &status).await)["state"],
        "running"
    );
    assert_eq!(entries(), ["count", "saved"]);

    // Stop and reap this listener before rebinding the same Device identity.
    listener.0.kill().unwrap();
    listener.0.wait().unwrap();
    let (replacement, endpoint) = Listener::start(&private, Some(&profile), &temp);
    let rebound = dispatch(
        &client,
        &endpoint,
        "rebound",
        "capabilities",
        json!({}),
        None,
    )
    .await;
    assert_ne!(
        result(&rebound)["admission_clock"]["runtime_instance_id"],
        sample["runtime_instance_id"]
    );
    for request in [&exec, &status] {
        let stale = send(&client, &endpoint, request).await;
        rejects(&stale, "RUNTIME_INSTANCE_MISMATCH");
    }
    assert_eq!(fs::read(work.join("count")).unwrap(), b"xx");
    assert_eq!(fs::read(work.join("saved")).unwrap(), b"host data");
    drop(replacement);
    assert_eq!(entries(), ["count", "saved"]);
}

// @proves DV-02 DV-26
#[tokio::test]
async fn windows_http_default_session_supports_commands_and_mcp() {
    let fixture = tempfile::tempdir().unwrap();
    let private = fixture.path().join("private");
    create_private_directory(&private).unwrap();
    let work = private.join("work");
    let temp = private.join("temp");
    fs::create_dir(&work).unwrap();
    fs::create_dir(&temp).unwrap();
    let (_listener, endpoint) = Listener::start(&private, None, &temp);
    let client = client();
    let passive = dispatch(&client, &endpoint, "facts", "capabilities", json!({}), None).await;
    let facts = result(&passive);
    assert!(facts.get("kind").is_none());
    assert!(facts.get("terminal_input_dedupe_window").is_none());
    assert!(facts.get("root").is_none());
    assert!(facts.get("data_root").is_none());
    let sample = &facts["admission_clock"];

    let stat = dispatch(
        &client,
        &endpoint,
        "stat",
        "file.stat",
        json!({"root":work,"path":"."}),
        Some(sample),
    )
    .await;
    assert_eq!(result(&stat)["exists"], true);
    let probe = dispatch(
        &client,
        &endpoint,
        "probe",
        "capabilities",
        json!({"probe_sandbox":true}),
        Some(sample),
    )
    .await;
    assert_eq!(result(&probe)["shell"], facts["shell"]);
    assert!(!facts["shell"].as_str().unwrap().is_empty());
    let plain = json!({"apply_sandbox":false,"outside_sandbox":false});
    let exec = dispatch(&client, &endpoint, "exec", "exec", json!({
        "root": work, "cwd": work, "command":"Write-Host -NoNewline 'ready'", "timeout_ms":10_000,
        "max_output_bytes":4096,"background_on_budget":false,"policy":plain,
    }), Some(sample)).await;
    assert_eq!(result(&exec)["output"], "ready");
    let closed = dispatch(&client, &endpoint, "close", "mcp.close_owner",
        json!({"owner":"fixture"}), Some(sample)).await;
    assert_eq!(result(&closed)["ok"], true);
    let terminal = dispatch(&client, &endpoint, "terminal", "terminal.open",
        json!({"root":work,"cwd":work,"cols":80,"rows":24,"policy":plain}), Some(sample)).await;
    rejects(&terminal, "DEVICE_UNSUPPORTED");

    let request = envelope(
        "follow",
        "process.log",
        json!({"process_id":"lp-absent","offset":0,"max_bytes":4096,"wait_ms":0,"follow":true}),
        Some(sample),
    );
    let response = client
        .post(&endpoint)
        .header("content-type", "application/json")
        .header("accept", "text/event-stream")
        .body(request.to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let content_type = response.headers()[reqwest::header::CONTENT_TYPE]
        .to_str()
        .unwrap();
    assert_eq!(content_type.split(';').next(), Some("application/json"));
    rejects(
        &serde_json::from_str(&response.text().await.unwrap()).unwrap(),
        "PROCESS_NOT_FOUND",
    );
    assert!(work.read_dir().unwrap().next().is_none());
}

fn rejects(receipt: &Value, code: &str) {
    assert_eq!(receipt["state"], "rejected", "{receipt}");
    assert_eq!(receipt["result_certainty"], "not_executed", "{receipt}");
    assert_eq!(receipt["error"]["code"], code, "{receipt}");
    assert!(receipt.get("result").is_none(), "{receipt}");
}
