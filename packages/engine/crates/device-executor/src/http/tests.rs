use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};

use super::{
    clock,
    credentials::Credential,
    state::State,
    tls,
    transport::{CONNECTION_LIMIT, IDENTITY_PATH, OPERATION_PATH, serve},
};

#[cfg(any(target_os = "macos", target_os = "linux"))]
use super::{Config, StartupError, transport::{HEADER_LIMIT, MAX_PENDING_CONNECTIONS}};
// The wire gate is built on every host: `tests/chunked_append.rs` runs here too.
use super::wire::Schema;
use crate::local_ipc::PROTOCOL_VERSION;


#[cfg(any(target_os = "macos", target_os = "linux"))]
mod tls_posix;
#[path = "tests/chunked_append.rs"]
mod chunked_append;

const DEVICE: &str = "device-fixture";
const TOKEN: &str = "synthetic-device-credential";

struct Fixture {
    _temp: tempfile::TempDir,
    base: PathBuf,
    sibling: PathBuf,
    credential: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        #[cfg(windows)]
        let root = {
            let encoded = root.to_str().unwrap();
            PathBuf::from(encoded.strip_prefix(r"\\?\").unwrap_or(encoded))
        };
        let base = root.join("base");
        let sibling = root.join("sibling");
        fs::create_dir(&base).unwrap();
        fs::create_dir(&sibling).unwrap();
        fs::write(sibling.join("sample.bin"), b"abcdef").unwrap();
        let private = root.join("private");
        #[cfg(windows)]
        anywhere_device_job_windows::create_private_directory(&private).unwrap();
        #[cfg(unix)]
        fs::create_dir(&private).unwrap();
        let credential = private.join("digest");
        private_file(
            &credential,
            format!("{:x}\n", Sha256::digest(TOKEN)).as_bytes(),
        );
        Self {
            _temp: temp,
            base,
            sibling,
            credential,
        }
    }

    fn create_directory_alias(&self) {
        #[cfg(unix)]
        std::os::unix::fs::symlink(&self.sibling, self.base.join("alias")).unwrap();
        #[cfg(windows)]
        {
            let system = PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join("System32");
            // Both operands are fixed fixture names relative to its root.
            let junction = std::process::Command::new(system.join("cmd.exe"))
                .current_dir(self.base.parent().unwrap())
                .args(["/d", "/c", "mklink", "/J", r"base\alias", "sibling"])
                .output()
                .unwrap();
            assert!(junction.status.success(), "{junction:?}");
        }
    }

    fn state(&self) -> Arc<State> {
        Arc::new(State::new(DEVICE.into(), Credential::load(&self.credential).unwrap()).unwrap())
    }
}

fn private_file(path: &Path, bytes: &[u8]) {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

struct Service {
    host: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<()>>,
}

impl Service {
    async fn start(state: Arc<State>) -> Self {
        Self::listen(state, "127.0.0.1:0", None).await
    }

    /// A listener bound on `address`; `acceptor` selects TLS or plaintext.
    async fn listen(
        state: Arc<State>,
        address: &str,
        acceptor: Option<tls::Acceptor>,
    ) -> Self {
        let listener = TcpListener::bind(address).await.unwrap();
        let host = listener.local_addr().unwrap();
        let (stop, wait) = oneshot::channel();
        let task = tokio::spawn(serve(listener, state, acceptor, async {
            let _ = wait.await;
        }));
        Self { host, stop, task }
    }

    async fn admit(self, horizon_ms: u64) -> (Self, Value) {
        tokio::task::spawn_blocking(move || {
            let request = capabilities(TOKEN);
            let body = serde_json::to_vec(&request).unwrap();
            let (status, reply) = self.exchange("POST", OPERATION_PATH, "application/json", &body);
            (self, apply_admission_sample(request, status, reply, horizon_ms))
        }).await.unwrap()
    }

    async fn finish(self) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap().unwrap();
    }

    fn request(&self, method: &str, path: &str, media: &str, body: &[u8]) -> (u16, Value) {
        // These tests run the listener on a two-worker runtime and then block
        // in `std` socket IO. That occupies a worker, so the listener stops
        // being polled and a 20MiB body sits unread until the connection
        // budget drops the socket. `block_in_place` keeps a worker available
        // for the listener while this exchange blocks.
        tokio::task::block_in_place(|| self.exchange(method, path, media, body))
    }

    fn exchange(&self, method: &str, path: &str, media: &str, body: &[u8]) -> (u16, Value) {
        // Copy the body before connecting. The listener's header budget starts
        // at accept; doing this copy afterwards spends that budget, and on a
        // loaded machine the listener closes before the first byte is written.
        let mut packet = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: {media}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            self.host, body.len()
        ).into_bytes();
        packet.extend_from_slice(body);
        let mut socket = TcpStream::connect_timeout(&self.host, Duration::from_secs(2)).unwrap();
        // `connect_timeout` leaves the socket blocking. This read starts only
        // after the body is written; the Device still parses and decodes it
        // under the body budget and then the receipt budget. Darwin reports
        // `SO_RCVTIMEO` expiry as `EAGAIN` (os error 35, `WouldBlock`), so a
        // shorter deadline panics here instead of observing the receipt.
        socket
            .set_read_timeout(Some(
                CONNECTION_LIMIT.saturating_mul(2) + Duration::from_secs(2),
            ))
            .unwrap();
        socket.write_all(&packet).unwrap();
        let mut response = BufReader::new(socket);
        let mut headers = String::new();
        while !headers.ends_with("\r\n\r\n") {
            assert_ne!(response.read_line(&mut headers).unwrap(), 0);
        }
        let status = headers
            .split_ascii_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        assert!(headers.contains("cache-control: no-store"));
        let length = headers
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .unwrap()
            .parse()
            .unwrap();
        let mut content = vec![0; length];
        response.read_exact(&mut content).unwrap();
        assert!(
            !content
                .windows(TOKEN.len())
                .any(|bytes| bytes == TOKEN.as_bytes())
        );
        (status, serde_json::from_slice(&content).unwrap())
    }

    fn post(&self, wire: &Value) -> (u16, Value) {
        self.request(
            "POST",
            OPERATION_PATH,
            "application/json",
            &serde_json::to_vec(wire).unwrap(),
        )
    }
}

fn capabilities(token: &str) -> Value {
    json!({
        "protocol_version":PROTOCOL_VERSION, "device_id":DEVICE, "request_id":"fixture-request",
        "operation":"capabilities", "params":{}, "authorization":{
            "stage":"device_dispatch", "transport":"http",
            "auth_context":{"kind":"direct_device","authorization_context_id":"context-fixture"},
            "device_auth":{"scheme":"bearer", "credential":token},
        },
    })
}

fn rejects(reply: &Value, code: &str) {
    assert_eq!(reply["state"], "rejected");
    assert_eq!(reply["result_certainty"], "not_executed");
    assert_eq!(reply["error"]["code"], code);
    assert!(reply.get("result").is_none());
}

fn completed(service: &Service, request: &Value) -> Value {
    let (status, reply) = service.post(request);
    assert_eq!(status, 200);
    assert_eq!(
        reply["state"], "completed",
        "Device did not complete the fixture operation: {reply}"
    );
    assert_eq!(reply["result_certainty"], "known");
    assert_eq!(reply["request_id"], request["request_id"]);
    assert_eq!(reply["operation"], request["operation"]);
    assert_eq!(reply["runtime_instance_id"], request["runtime_instance_id"]);
    reply["result"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authenticated_capabilities_pin_identity_and_issue_a_production_sample() {
    let fixture = Fixture::new();
    let state = fixture.state();
    let server = Service::start(Arc::clone(&state)).await;
    let (status, identity) = server.request("GET", IDENTITY_PATH, "application/json", &[]);
    assert_eq!(status, 200);
    assert_eq!(
        identity,
        json!({
            "protocol_version":PROTOCOL_VERSION, "device_id":DEVICE,
            "runtime_instance_id":state.device.runtime_instance_id(),
        })
    );
    let (status, reply) = server.post(&capabilities(TOKEN));
    assert_eq!(status, 200);
    assert_eq!(reply["state"], "completed");
    assert!(reply["result"].get("kind").is_none());
    assert!(reply["result"]["directories"].is_object());
    assert!(reply["result"]["directory_status"].is_object());
    assert_eq!(
        reply["result"]["runtime_instance_id"],
        identity["runtime_instance_id"]
    );
    assert_eq!(
        reply["result"]["admission_clock"]["probe_request_id"],
        "fixture-request"
    );
    assert!(
        reply["result"]["credential_record"]
            .get("credential")
            .is_none()
    );
    let (status, invalid) = server.post(&capabilities("wrong-fixture"));
    assert_eq!(status, 200);
    rejects(&invalid, "CREDENTIAL_INVALID");
    assert_eq!(invalid["request_fingerprint"], reply["request_fingerprint"]);

    let mut local = capabilities(TOKEN);
    local["authorization"]["stage"] = json!("local_dispatch");
    local["authorization"]["transport"] = json!("local");
    local["authorization"]["device_auth"] =
        json!({"scheme":"local_process", "host_binding_id":"fixture"});
    let (status, local) = server.post(&local);
    assert_eq!(status, 200);
    rejects(&local, "CREDENTIAL_INVALID");

    let duplicate = serde_json::to_string(&capabilities(TOKEN))
        .unwrap()
        .replace(
            "\"params\":{}",
            "\"params\":{\"probe_sandbox\":true,\"probe_sandbox\":false}",
        );
    assert_eq!(
        server
            .request(
                "POST",
                OPERATION_PATH,
                "application/json",
                duplicate.as_bytes()
            )
            .0,
        400
    );
    assert_eq!(
        server
            .request("POST", OPERATION_PATH, "text/plain", b"{}")
            .0,
        415
    );
    assert_eq!(
        server
            .request(
                "GET",
                "/v1/device/identity?fixture=1",
                "application/json",
                &[]
            )
            .0,
        400
    );
    assert_eq!(
        server
            .request("POST", "/file/read", "application/json", b"{}")
            .0,
        404
    );
    server.finish().await;
}

/// The Windows receipt never names the shared system TEMP as `{tmp}` (DV-41):
/// the engine expands a directory fact into path grants, and the system TEMP
/// is every account's scratch space. Only the command host's private
/// directory stands for the name. A lane without one — no command host, or a
/// host whose private temp could not be made — says the name is missing, as
/// the local Ready frame does, and the two maps agree with each other.
///
/// @proves DV-41
#[cfg(windows)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_windows_receipt_never_names_the_shared_system_temp_as_tmp() {
    use crate::local_ipc::directories::Snapshot;

    /// One capabilities receipt for `run` and `private_tmp`, assembled the way
    /// `state` assembles it for a `capabilities` request.
    fn receipt(
        state: &State,
        run: Option<(&str, &str, (&str, &str), bool)>,
        private_tmp: Option<&str>,
    ) -> Value {
        let sample = state
            .clock
            .issue("fixture-subject", state.device.runtime_instance_id(), "fixture-request")
            .unwrap_or_else(|fault| panic!("admission sample: {:?}", fault.code_and_detail()));
        state.profile.describe(
            &state.device, DEVICE, &state.credential, sample, false, false, run, private_tmp,
        )
    }

    /// A path is named exactly where the status says `available`, for every
    /// registered name: the invariant the contract reads from the pair.
    fn agree_with_each_other(facts: &Value) {
        let directories = facts["directories"].as_object().expect("directories is an object");
        let status = facts["directory_status"].as_object().expect("directory_status is an object");
        for (name, _) in directories {
            assert_eq!(
                status.get(name.as_str()).and_then(Value::as_str),
                Some("available"),
                "{name} is named only where it is available"
            );
        }
        for (name, state) in status {
            assert_eq!(
                directories.contains_key(name),
                state.as_str() == Some("available"),
                "{name}: {state}"
            );
        }
    }

    fn tmp_is_missing(facts: &Value, shared: &str) {
        let directories = facts["directories"].as_object().expect("directories is an object");
        assert!(directories.get("tmp").is_none(), "the shared TEMP is not {{tmp}}: {directories:?}");
        assert!(
            !directories.values().any(|path| path.as_str() == Some(shared)),
            "the shared TEMP is named under no name: {directories:?}"
        );
        assert_eq!(facts["directory_status"]["tmp"], "missing", "{}", facts["directory_status"]);
        agree_with_each_other(facts);
    }

    // Precondition: the start-up snapshot the profile is built from found the
    // shared TEMP and calls it available. Without that, the assertions below
    // would pass on a host that simply has no TEMP to drop.
    let snapshot = Snapshot::discover();
    assert_eq!(snapshot.statuses()["tmp"], "available", "this host has a system TEMP");
    let shared = snapshot
        .into_paths()
        .find(|(name, _)| *name == "tmp")
        .and_then(|(_, path)| path)
        .expect("the snapshot names the system TEMP");
    assert!(Path::new(&shared).canonicalize().is_ok(), "{shared}");

    // A lane with no command host, as the listener serves it: the receipt
    // over the wire drops the name the start-up snapshot had.
    let fixture = Fixture::new();
    let server = Service::start(fixture.state()).await;
    let (status, reply) = server.post(&capabilities(TOKEN));
    assert_eq!(status, 200);
    assert_eq!(reply["state"], "completed", "{reply}");
    tmp_is_missing(&reply["result"], &shared);
    server.finish().await;

    let state = State::new(DEVICE.into(), Credential::load(&fixture.credential).unwrap()).unwrap();
    // No Run on the lane, and a host whose private temp could not be made:
    // the name stays missing, never the shared TEMP.
    let host = ("powershell.exe", "PowerShell", ("none", "fixture reason"), false);
    let lanes: [(Option<(&str, &str, (&str, &str), bool)>, Option<&str>); 2] =
        [(None, None), (Some(host), None)];
    for (run, private_tmp) in lanes {
        tmp_is_missing(&receipt(&state, run, private_tmp), &shared);
    }
    // A host with a private temp: that directory alone is `{tmp}`, and it is
    // the one name the receipt restores.
    let private = fixture.base.join("command-temp");
    let private = private.to_str().unwrap();
    let facts = receipt(&state, Some(host), Some(private));
    assert_eq!(facts["directories"]["tmp"], private, "{facts}");
    assert_eq!(facts["directory_status"]["tmp"], "available", "{facts}");
    assert_ne!(facts["directories"]["tmp"], shared, "the private temp is not the shared TEMP");
    agree_with_each_other(&facts);
}

fn signed_request(service: &Service) -> Value {
    admitted(service, 30_000)
}

/// A capabilities sample whose admission horizon is `horizon_ms`. The clock
/// starts when this returns, so callers do their own encoding first. The
/// horizon cannot exceed the Device's five-minute maximum.
fn admitted(service: &Service, horizon_ms: u64) -> Value {
    let request = capabilities(TOKEN);
    let (status, reply) = service.post(&request);
    apply_admission_sample(request, status, reply, horizon_ms)
}

fn apply_admission_sample(mut request: Value, status: u16, reply: Value, horizon_ms: u64) -> Value {
    assert_eq!(status, 200);
    assert_eq!(reply["state"], "completed");
    let sample = &reply["result"]["admission_clock"];
    let sent = clock::parse_time(sample["device_sent_at"].as_str().unwrap()).unwrap();
    request["runtime_instance_id"] = sample["runtime_instance_id"].clone();
    request["admission_clock_id"] = sample["clock_id"].clone();
    request["admission_sample_id"] = sample["sample_id"].clone();
    request["admission_deadline_at"] = json!(
        crate::local_ipc::timestamp(UNIX_EPOCH + Duration::from_millis(sent + horizon_ms),).unwrap()
    );
    request
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authenticated_files_use_os_paths_and_publish_only_after_admission() {
    let fixture = Fixture::new();
    fixture.create_directory_alias();
    let state = fixture.state();
    let network = Service::start(Arc::clone(&state)).await;
    let mut request = signed_request(&network);
    let absolute = fixture.sibling.join("sample.bin");
    request["operation"] = json!("file.read");
    for path in [
        absolute.to_str().unwrap(),
        "../sibling/sample.bin",
        "alias/sample.bin",
    ] {
        request["params"] = json!({"root":fixture.base,"path":path,"offset":1,"length":3});
        assert_eq!(
            completed(&network, &request),
            json!({
                "delivery":"inline", "size":6, "offset":1, "next_offset":4,
                "eof":false, "byte_length":3, "data_b64":"YmNk",
            })
        );
    }
    // The same endpoint accepts a line anchor without changing raw byte reads.
    fs::write(fixture.base.join("lines.txt"), b"first\r\nlast\n").unwrap();
    let mut lines = request.clone();
    for key in ["start_line", "tail_lines"] {
        lines["params"] = json!({"root":fixture.base,"path":"lines.txt","offset":0,"length":5,
            "with_metadata":true, key: if key == "start_line" { 2 } else { 1 }});
        let page = completed(&network, &lines);
        assert_eq!(page["offset"], 7);
        assert_eq!(page["next_offset"], 12);
        assert_eq!(page["data_b64"], "bGFzdAo=");
        assert!(page["modified_at"].is_string());
    }
    lines["params"]["start_line"] = json!(2);
    assert_eq!(network.post(&lines).0, 400);
    request["params"]["snapshot"] = json!(false);
    assert_eq!(network.post(&request).0, 400);
    request["operation"] = json!("file.stat");
    request["params"] = json!({"root":fixture.base,"path":"alias/sample.bin"});
    assert_eq!(
        Path::new(completed(&network, &request)["resolved_path"].as_str().unwrap()),
        absolute
    );

    request["operation"] = json!("file.write");
    request["params"] =
        json!({"root":fixture.base,"path":"../sibling/sample.bin","data_b64":"eA=="});
    let mut unauthenticated = request.clone();
    unauthenticated["authorization"]["device_auth"]["credential"] = json!("incorrect-fixture");
    rejects(&network.post(&unauthenticated).1, "CREDENTIAL_INVALID");
    let mut unverified = request.clone();
    unverified["admission_sample_id"] = json!("forged-sample");
    rejects(&network.post(&unverified).1, "ADMISSION_CLOCK_UNVERIFIABLE");
    let mut stale = request.clone();
    stale["runtime_instance_id"] = json!("retired-runtime");
    rejects(&network.post(&stale).1, "RUNTIME_INSTANCE_MISMATCH");
    assert_eq!(fs::read(&absolute).unwrap(), b"abcdef");

    assert_eq!(completed(&network, &request)["size"], 1);
    assert_eq!(fs::read(&absolute).unwrap(), b"x");
    request["params"]["data_b64"] = json!("eXo=");
    request["params"]["create_new"] = json!(false);
    assert_eq!(completed(&network, &request)["size"], 2);
    assert_eq!(fs::read(&absolute).unwrap(), b"yz");
    request["params"]["create_new"] = json!(true);
    request["params"]["data_b64"] = json!("eA==");
    let (status, conflict) = network.post(&request);
    assert_eq!(status, 200);
    assert_eq!(conflict["state"], "failed");
    assert_eq!(conflict["error"]["code"], "FILE_CONFLICT");
    assert_eq!(conflict["result_certainty"], "not_executed");
    assert_eq!(fs::read(&absolute).unwrap(), b"yz");
    request["params"]["expected_hash"] = json!("");
    assert_eq!(network.post(&request).0, 400);
    network.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_frame_carries_twenty_mib_and_the_write_limit_checks_decoded_bytes() {
    use crate::local_ipc::MAX_FILE_WRITE_BYTES;
    use base64::{Engine, engine::general_purpose::STANDARD};

    let fixture = Fixture::new();
    let state = fixture.state();
    let network = Service::start(Arc::clone(&state)).await;
    // The sample's default horizon is 30s and starts when it is taken. Encoding
    // 20MiB locally is outside that window. Serialization plus the body budget
    // and the receipt budget still have to fit before the clock rejects the
    // write. 240s stays under the five-minute maximum.
    const HORIZON_MS: u64 = 240_000;
    let mut bytes = vec![0xb7; MAX_FILE_WRITE_BYTES];
    let encoded = STANDARD.encode(&bytes);
    let encoded_len = encoded.len();
    let mut request = admitted(&network, HORIZON_MS);
    request["operation"] = json!("file.write");
    request["params"] =
        json!({"root":fixture.base, "path":"../sibling/at-limit.bin", "data_b64":encoded});
    assert_eq!(completed(&network, &request)["size"], MAX_FILE_WRITE_BYTES);
    assert!(fs::read(fixture.sibling.join("at-limit.bin")).unwrap() == bytes);

    bytes.push(0);
    let encoded = STANDARD.encode(&bytes);
    assert_eq!(encoded.len(), encoded_len);
    let mut request = admitted(&network, HORIZON_MS);
    request["operation"] = json!("file.write");
    request["params"] =
        json!({"root":fixture.base, "path":"../sibling/too-large.bin", "data_b64":encoded});
    let (status, reply) = network.post(&request);
    assert_eq!(status, 200);
    rejects(&reply, "RESOURCE_EXHAUSTED");
    assert!(!fixture.sibling.join("too-large.bin").exists());
    network.finish().await;
}

// @scenario device-body-budget-receipt@b221720328121062
#[tokio::test]
async fn a_body_near_its_budget_still_publishes_and_a_slower_body_does_not() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use tokio::{io::{AsyncReadExt, AsyncWriteExt}, sync::Semaphore, time::{advance, pause, resume}};

    const BODY_BUDGET: Duration = Duration::from_secs(8);
    const RECEIPT_BUDGET: Duration = Duration::from_secs(4);
    const SLACK: Duration = Duration::from_millis(400);
    let fixture = Fixture::new();
    let mut owned = State::new(DEVICE.into(), Credential::load(&fixture.credential).unwrap()).unwrap();
    owned.set_budgets(BODY_BUDGET, RECEIPT_BUDGET);
    owned.receipt_delay = SLACK * 2;
    let state = Arc::new(owned);
    let network = Service::start(Arc::clone(&state)).await;
    let (network, mut request) = network.admit(120_000).await;
    let raw = b"late body fixture";
    request["operation"] = json!("file.write");

    pause();
    for (name, arrives_in_time) in [("paced.bin", true), ("late.bin", false)] {
        request["params"] = json!({
            "root": fixture.base,
            "path": format!("../sibling/{name}"),
            "data_b64": STANDARD.encode(raw),
        });
        let body = serde_json::to_vec(&request).unwrap();
        let (prefix, last_byte) = body.split_at(body.len() - 1);
        let (mut client, server) = tokio::io::duplex(4096);
        let slots = Arc::new(Semaphore::new(1));
        let slot = slots.clone().try_acquire_owned().unwrap();
        let connection = tokio::spawn(super::transport::connection(server, Arc::clone(&state), slot));
        client.write_all(request_header(&network.host, body.len()).as_bytes()).await.unwrap();
        client.write_all(prefix).await.unwrap();
        // The real HTTP handler releases its header slot when the request enters
        // the body phase. The last byte stays with the client until the chosen time.
        let returned = slots.acquire().await.unwrap();
        let delay = if arrives_in_time { BODY_BUDGET - SLACK } else { BODY_BUDGET + SLACK };
        advance(delay).await;
        if arrives_in_time {
            client.write_all(last_byte).await.unwrap();
        }
        let mut response = Vec::new();
        client.read_to_end(&mut response).await.unwrap();
        connection.await.unwrap();
        drop(returned);

        let body_at = response.windows(4).position(|bytes| bytes == b"\r\n\r\n").unwrap() + 4;
        let reply: Value = serde_json::from_slice(&response[body_at..]).unwrap();
        let path = fixture.sibling.join(name);
        if arrives_in_time {
            assert_eq!(reply["state"], "completed", "{reply}");
            assert_eq!(reply["result_certainty"], "known", "{reply}");
            assert_eq!(reply["operation"], "file.write");
            assert_eq!(reply["result"]["size"], raw.len());
            assert_eq!(fs::read(path).unwrap(), raw);
        } else {
            assert_eq!(reply["error"]["code"], "REQUEST_EXPIRED", "{reply}");
            assert!(!path.exists());
        }
    }
    resume();
    network.finish().await;
}

// @scenario device-body-budget-receipt@b221720328121062
#[tokio::test]
async fn an_unread_receipt_is_closed_and_its_slot_returns() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const BUDGET: Duration = Duration::from_secs(8);
    const WINDOW: usize = 16 * 1024;
    let fixture = Fixture::new();
    let mut owned = State::new(DEVICE.into(), Credential::load(&fixture.credential).unwrap()).unwrap();
    owned.set_budgets(BUDGET, BUDGET);
    let state = Arc::new(owned);
    let network = Service::start(Arc::clone(&state)).await;
    let blob = vec![0xab; 6 * 1024 * 1024];
    fs::write(fixture.sibling.join("unread.bin"), blob).unwrap();

    let (network, mut read) = network.admit(120_000).await;
    read["operation"] = json!("file.read");
    read["params"] = json!({"root": fixture.base, "path": "../sibling/unread.bin", "offset": 0});
    let body = serde_json::to_vec(&read).unwrap();
    let header = request_header(&network.host, body.len());

    // Use the real HTTP connection handler with a bounded stream. The client
    // holds its reads while the server writes to a fixed-capacity buffer.
    let (mut client, server) = tokio::io::duplex(WINDOW);
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let slot = slots.clone().try_acquire_owned().unwrap();
    let waiting = tokio::spawn(super::transport::connection(server, state, slot));
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    client.write_all(header.as_bytes()).await.unwrap();
    client.write_all(&body).await.unwrap();
    let returned = tokio::time::timeout(Duration::from_secs(2), slots.acquire()).await
        .expect("the pending header slot returns while the receipt is held").unwrap();
    drop(returned);
    assert!(!waiting.is_finished());
    let bound = BUDGET.saturating_mul(2);
    tokio::time::timeout_at(started + bound + Duration::from_secs(2), waiting).await
        .expect("the unread connection closes at its receipt deadline").unwrap();
    assert!(started.elapsed() >= bound, "the unread connection closed early");

    let mut partial = Vec::new();
    client.read_to_end(&mut partial).await.unwrap();
    assert!(partial.starts_with(b"HTTP/1.1 200 OK\r\n"));
    assert_eq!(partial.len(), WINDOW);
    assert!(!complete_http(&partial), "a full receipt reached the held reader");
    tokio::time::resume();
    let network = tokio::task::spawn_blocking(move || {
        assert_eq!(network.exchange("POST", OPERATION_PATH, "application/json",
            &serde_json::to_vec(&capabilities(TOKEN)).unwrap()).1["state"], "completed");
        network
    }).await.unwrap();
    network.finish().await;
}

fn complete_http(bytes: &[u8]) -> bool {
    let Some(split) = bytes.windows(4).position(|mark| mark == b"\r\n\r\n") else {
        return false;
    };
    let header = String::from_utf8_lossy(&bytes[..split]);
    let Some(length) = header.lines().find_map(|line| {
        line.split_once(':')
            .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .and_then(|(_, value)| value.trim().parse::<usize>().ok())
    }) else {
        return false;
    };
    bytes.len() >= split + 4 + length
}

fn request_header(host: &SocketAddr, length: usize) -> String {
    format!(
        "POST {OPERATION_PATH} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        length
    )
}
