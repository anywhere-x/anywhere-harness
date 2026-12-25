use std::{
    fs::{self, OpenOptions},
    io::Write,
    net::SocketAddr,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::Stdio,
    time::Instant,
};

use anywhere_engine_store::store::background_process::{
    BackgroundProcessKey, BackgroundProcessStore,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    time::{sleep, timeout},
};
use zeroize::Zeroizing;

use super::{BUDGET, Kind, Mock, Node, Observer, POLL, PRODUCT, assert_idle, only, post, seal};

const MODEL: &str = "background-device";
const AGENT: &str = "m";
const DEVICE: &str = "fixture-device";
const STABLE_DEVICE: &str = "cluster-http-device";
const CALL: &str = "cluster-http-bash";
const DIRECTORY: &str = "/v1/sessions/processes/directory";

pub(super) async fn surviving_node_settles(
    store: &impl BackgroundProcessStore,
    sql: &mut Observer,
    launch: &impl Fn() -> Node,
    root: &Path,
    token: &str,
    transport_key: &str,
    mock: &Mock,
    kind: Kind,
) {
    let device = Device::start(root, transport_key).await;
    let node = launch();
    let created = post(
        &node,
        "/sessions/create",
        token,
        &json!({"request_id":"real-http-device", "main_agent_id":AGENT}),
        200,
    );
    let session = created["session_id"].as_str().unwrap();
    let target = json!({"session_id":session});
    let receipt = post(
        &node,
        "/sessions/inputs/submit",
        token,
        &json!({
            "session_id":session, "request_id":"start-real-http-process",
            "input":{"kind":"message", "text":"Start the isolated fixture"},
            "config":device.config(mock.address),
        }),
        200,
    );
    assert_eq!(
        receipt,
        json!({"status":"accepted", "request_id":"start-real-http-process"})
    );
    let first_call = mock.wait_state(MODEL, &["held"]);
    let (now, lease) = sql.lease(session).await;
    let lease = lease.expect("sole ready node holds the active Run");
    assert!(lease.expires_at > now);
    let facts = sql.facts(session).await;
    let original = only(&facts, "run.started")
        .run_id
        .as_deref()
        .unwrap()
        .to_owned();
    assert!(facts.iter().all(|fact| fact.kind != "tool.ended"));

    let mut survivor = launch();
    assert_ne!(survivor.pid(), node.pid());
    mock.release(first_call);
    let second_call = mock.wait_state(MODEL, &["released", "held"]);
    let (now, current) = sql.lease(session).await;
    let current = current.expect("original Run remains active after the Bash handoff");
    assert!(lease.same_owner(&current) && current.expires_at > now);
    let facts = sql.facts(session).await;
    let ended = only(&facts, "tool.ended");
    assert_eq!(ended.run_id.as_deref(), Some(original.as_str()));
    assert_eq!(ended.content["call_id"], CALL);
    let declared = &ended.content["background_process"];
    assert_eq!(declared["reason"], "budget");
    assert_eq!(declared["device_id"], DEVICE);
    assert_eq!(declared["stable_device_id"], STABLE_DEVICE);
    let key = BackgroundProcessKey {
        product_id: PRODUCT.into(),
        session_id: session.into(),
        agent_id: AGENT.into(),
        process_id: declared["process_id"].as_str().unwrap().into(),
    };
    let registration = store
        .background_process(&key)
        .await
        .unwrap()
        .expect("durable registration");
    let origin = &registration.identity;
    assert_eq!(
        origin.call_id,
        declared["execution_call_id"].as_str().unwrap()
    );
    assert_eq!(origin.device_id, DEVICE);
    assert_eq!(origin.stable_device_id.as_deref(), Some(STABLE_DEVICE));
    assert_eq!(
        origin.runtime_instance_id.as_deref(),
        declared["runtime_instance_id"].as_str()
    );
    let started_pid = fs::read_to_string(device.workspace.join("started")).unwrap();
    assert!(started_pid.parse::<u32>().is_ok());

    mock.release(second_call);
    timeout(BUDGET, async {
        loop {
            if sql
                .facts(session)
                .await
                .iter()
                .any(|fact| fact.kind == "run.ended")
            {
                break;
            }
            sleep(POLL).await;
        }
    })
    .await
    .expect("the original Run completes while the Device waits");
    assert_idle(&post(&survivor, "/sessions/timeline/read", token, &target, 200)["snapshot"]);
    let facts = sql.facts(session).await;
    let first_ending = only(&facts, "run.ended");
    assert_eq!(first_ending.run_id.as_deref(), Some(original.as_str()));
    assert_eq!(first_ending.content["outcome"], "completed");
    assert!(sql.lease(session).await.1.is_none());
    node.stop();
    assert!(!device.workspace.join("finished").exists());
    let still_registered = store.background_process(&key).await.unwrap().unwrap();
    assert_eq!(&still_registered.identity, origin);

    let released = Instant::now();
    fs::write(device.workspace.join("release"), "release").unwrap();
    let facts = timeout(BUDGET, async {
        loop {
            let facts = sql.facts(session).await;
            if facts.iter().filter(|fact| fact.kind == "run.ended").count() >= 2 {
                break facts;
            }
            sleep(POLL).await;
        }
    })
    .await
    .expect("the already ready survivor settles and runs the process notice");
    let elapsed = released.elapsed();
    assert_eq!(
        fs::read_to_string(device.workspace.join("finished")).unwrap(),
        started_pid
    );
    assert!(store.background_process(&key).await.unwrap().is_none());

    let mut notices = Vec::new();
    for fact in &facts {
        if fact.kind == "input.received" {
            for message in fact.content["messages"].as_array().into_iter().flatten() {
                if message["kind"] == "background_process" {
                    notices.push((fact, message));
                }
            }
        }
    }
    let [(consumed, message)] = notices.as_slice() else {
        panic!("expected one durable process notice, saw {}", notices.len());
    };
    let source = &message["payload"]["origin"];
    assert_eq!(source["call_id"], origin.call_id);
    assert_eq!(source["device_id"], origin.device_id);
    assert_eq!(source["process_id"], key.process_id);
    assert_eq!(source["outcome"], "completed");
    let followup = consumed.run_id.as_deref().unwrap();
    assert_ne!(followup, original);
    let starts = facts
        .iter()
        .filter(|fact| fact.kind == "run.started")
        .map(|fact| fact.run_id.as_deref().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(starts, [original.as_str(), followup]);
    let endings = facts
        .iter()
        .filter(|fact| fact.kind == "run.ended")
        .map(|fact| {
            (
                fact.run_id.as_deref().unwrap(),
                fact.content["outcome"].as_str().unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        endings,
        [(original.as_str(), "completed"), (followup, "completed")]
    );
    assert_eq!(mock.states(MODEL), ["released"; 3]);
    assert!(sql.lease(session).await.1.is_none());
    let directory = post(&survivor, DIRECTORY, token, &target, 200);
    assert_eq!(directory["registered"]["entries"], json!([]));
    let [entry] = directory["history"]["entries"]
        .as_array()
        .unwrap()
        .as_slice()
    else {
        panic!("expected one historic process outcome")
    };
    assert_eq!(entry["call_id"], origin.call_id);
    assert_eq!(entry["process_id"], key.process_id);
    assert_eq!(entry["state"], "completed");
    survivor.ready(kind.name());
    survivor.stop();
    assert!(device.stop().await, "the isolated Device must exit cleanly");
    eprintln!(
        "{} HTTP Device outcome run after release: {:.3}s",
        kind.name(),
        elapsed.as_secs_f64()
    );
}

struct Device {
    child: Child,
    _directory: tempfile::TempDir,
    workspace: PathBuf,
    address: SocketAddr,
    sealed: Value,
}

impl Device {
    async fn start(root: &Path, transport_key: &str) -> Self {
        let directory = tempfile::tempdir_in(root).unwrap();
        let path = directory.path().canonicalize().unwrap();
        let workspace = path.join("workspace");
        fs::create_dir(&workspace).unwrap();
        let credential = path.join("credential.sha256");
        let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
        private_file(
            &credential,
            format!("{:x}\n", Sha256::digest(token.as_bytes())).as_bytes(),
        );
        let profile = path.join("run-profile.json");
        private_file(
            &profile,
            &serde_json::to_vec(&json!({
                "allow_unsandboxed":true, "stdio_cwd":workspace,
            }))
            .unwrap(),
        );
        let binary = std::env::var_os("ANYWHERE_TEST_DEVICE_BIN")
            .expect("the cluster driver builds the real Device before running the contract");
        let mut child = Command::new(binary)
            .args([
                "http",
                "--listen",
                "127.0.0.1:0",
                "--device-id",
                STABLE_DEVICE,
                "--credential-sha256-file",
            ])
            .arg(credential)
            .arg("--run-profile-file")
            .arg(profile)
            .current_dir(path)
            .env_clear()
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("start the isolated Rust Device");
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        assert!(
            timeout(BUDGET, stdout.read_line(&mut line))
                .await
                .unwrap()
                .unwrap()
                > 0
        );
        let opening: Value = serde_json::from_str(line.trim_end()).unwrap();
        assert_eq!(opening["type"], "listening");
        let address: SocketAddr = opening["address"].as_str().unwrap().parse().unwrap();
        assert!(address.ip().is_loopback() && address.port() != 0);
        Self {
            child,
            _directory: directory,
            workspace,
            address,
            sealed: seal(transport_key, &token),
        }
    }

    fn config(&self, model: SocketAddr) -> Value {
        json!({
            "agent":{"name":AGENT, "model_policy":{"model_id":MODEL}, "tools":["Bash"]},
            "models":[{"id":MODEL, "name":MODEL, "provider":"openai-responses",
                "base_url":format!("http://{model}/v1"), "timeout_s":120, "max_retries":0}],
            "devices":{"list":[{"id":DEVICE, "device_id":STABLE_DEVICE, "type":"http",
                "root":self.workspace, "base_url":format!("http://{}", self.address), "token":self.sealed}]},
            "workspaces":{"active":"fixture", "list":[{"id":"fixture", "device":DEVICE, "path":self.workspace}]},
            "permission":{"presence":"unattended", "attitude":"proceed", "description":"Isolated HTTP Device",
                "rules":[], "paths":{"write":{"allow":["*"]}, "read":{"deny":[]}}},
        })
    }

    async fn stop(mut self) -> bool {
        let signalled = self.terminate();
        matches!(timeout(BUDGET, self.child.wait()).await, Ok(Ok(status)) if signalled && status.success())
    }

    fn terminate(&self) -> bool {
        use rustix::process::{Pid, Signal, kill_process};
        self.child
            .id()
            .and_then(|id| Pid::from_raw(id as i32))
            .is_some_and(|pid| kill_process(pid, Signal::TERM).is_ok())
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        if self.terminate() {
            let deadline = Instant::now() + BUDGET;
            while Instant::now() < deadline {
                if !matches!(self.child.try_wait(), Ok(None)) {
                    return;
                }
                std::thread::park_timeout(POLL);
            }
        }
    }
}

fn private_file(path: &Path, contents: &[u8]) {
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .unwrap()
        .write_all(contents)
        .unwrap();
}
