//! device-entry-transport: the product's `$enc` Device credential is opened at
//! the entry, sealed only for the outbound call, and never becomes a session
//! fact. Every Engine and Device here is the real isolated binary and every
//! credential is a random synthetic value that never leaves this process.

use reqwest::header::HeaderMap;

use super::*;

const CONTEXT: &str = "entry-transport-fixture";
const WRITE_REQUEST: &str = "entry-transport-upload";
const TOKEN_REJECTED: &str = "INVALID_ARGUMENT";
const TOKEN_DETAIL: &str = "Invalid or unavailable encrypted Device credential";
/// What a sandboxed PowerShell that is not in FullLanguage says before the caller's command runs,
/// when it is not PowerShell 7 either (DV-21): the Device's one fixed ASCII diagnosis, with exit 127.
const POWERSHELL_UTF8_DIAGNOSIS: &str =
    "BOM-free UTF-8 PowerShell requires an explicitly writable private temporary directory on this host";
/// Raw upload bytes: NUL, invalid UTF-8, a CRLF boundary look-alike and
/// multi-byte characters must all arrive on disk unchanged (DO-07).
const UPLOAD: &[u8] = b"uploaded raw bytes \0\xff\r\n--not-a-boundary\r\n\xC3\xA9\xE4\xB8\xAD";

/// Tables only a Run, a message or a tool can write. A Device operation must
/// leave every one of them exactly where it was (DO-03).
const SESSION_FACT_TABLES: [&str; 7] = [
    "journal", "inbox", "view_agent", "view_context", "view_timeline", "view_tool_state", "lease",
];

/// A real Engine process with its stderr captured, so the test can prove the
/// entry never logs a credential. The pipe is drained continuously: an
/// undrained stderr pipe would block the Engine once its buffer filled.
struct LoggedEngine {
    child: Child,
    origin: String,
    client: Client,
    bearer: Zeroizing<String>,
    transport: RsaPublicKey,
    database: Connection,
    stderr: Arc<Mutex<String>>,
    drain: JoinHandle<()>,
}

impl LoggedEngine {
    /// `seal`: a deployment with a master keyring can re-seal an opened
    /// credential; without one it must refuse the credential (CF-17).
    async fn start(directory: &Path, seal: bool, local_runtime: bool) -> Self {
        let config = directory.join("engine.json");
        let database = directory.join("engine.db");
        let mut server = json!({
            "deployment_mode":"single", "host":"127.0.0.1", "port":0,
            "transport_key":fixture_transport_key::TRANSPORT_KEY_PEM,
        });
        if local_runtime {
            // The restricted product command. The deployment scope never
            // allows an unsandboxed command (`allow_unsandboxed: false`), so
            // the product must send `apply_sandbox: true` and the Device's
            // own sandbox confines the command. Unix enables the shell with
            // unrestricted POSIX roots. Windows uses only the fixture tree.
            let scope_root = if cfg!(windows) { directory.parent().unwrap() } else { Path::new("/") };
            server["local_devices"] = json!("allow");
            server["local_runtime"] = json!({"profile_dir":directory.join("runtime-profile"),
                "device_executable":fixture_device_binary::device_binary(), "scope":{
                "operations":["capabilities", "file.stat", "exec"], "read_roots":[scope_root], "write_roots":[scope_root],
                "deny_roots":[], "allow_unsandboxed":false}});
        } else {
            server["local_devices"] = json!("deny");
        }
        let master = seal.then(|| Zeroizing::new(STANDARD.encode(rand::random::<[u8; 32]>())));
        if let Some(master) = &master {
            server["master_keys"] = json!({"active":"fixture", "keys":[{"kid":"fixture", "key":master.as_str()}]});
        }
        fs::write(&config, json!({
            "server":server,
            "components":{"store":{"type":"sqlite", "config":{"path":database}}, "message_bus":{"type":"in_process"}},
            "auth":{"allow_product_registration":true},
        }).to_string()).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_anywhere-engine"));
        command.env_clear().envs(fixture_environment::system_environment());
        #[cfg(windows)]
        command.env("TEMP", directory).env("TMP", directory).env("USERPROFILE", directory);
        let mut child = command
            .current_dir(directory)
            .arg("--config").arg(&config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("start isolated Engine");
        let stderr = Arc::new(Mutex::new(String::new()));
        let child_stderr = child.stderr.take().unwrap();
        let drain = {
            let stderr = stderr.clone();
            tokio::spawn(async move {
                let mut pipe = BufReader::new(child_stderr);
                let mut line = String::new();
                while let Ok(count) = pipe.read_line(&mut line).await {
                    if count == 0 {
                        break;
                    }
                    stderr.lock().unwrap().push_str(&line);
                    line.clear();
                }
            })
        };
        let announcement = line(&mut child).await;
        let origin = announcement.trim_end().strip_prefix("Engine started: ").unwrap().to_owned();
        let client = http_client();
        let registration = client.post(format!("{origin}/v1/products"))
            .json(&json!({"name":"Entry transport fixture", "product_id":PRODUCT}))
            .send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
        assert_eq!(registration["product_id"], PRODUCT);
        let private = RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap()).unwrap();
        let transport = RsaPublicKey::from_public_key_pem(registration["transport_public_key_pem"].as_str().unwrap()).unwrap();
        let bearer = jwt(private);
        let database = Connection::open(&database).unwrap();
        database.busy_timeout(Duration::from_secs(1)).unwrap();
        Self { child, origin, client, bearer, transport, database, stderr, drain }
    }

    fn url(&self, route: &str) -> String {
        format!("{}{route}", self.origin)
    }

    fn session_facts(&self) -> Vec<i64> {
        SESSION_FACT_TABLES.iter().map(|table| {
            self.database.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| row.get(0)).unwrap()
        }).collect()
    }

    fn journal_text(&self) -> String {
        self.database.prepare_cached("SELECT group_concat(content, char(10)) FROM journal")
            .unwrap().query_row([], |row| row.get::<_, String>(0)).unwrap()
    }

    /// Drain, stop the Engine, and hand back everything it wrote to stderr.
    async fn stop(mut self) -> String {
        self.child.stdin.take().unwrap().write_all(b"shutdown\n").await.unwrap();
        assert!(timeout(WAIT, self.child.wait()).await.unwrap().unwrap().success());
        timeout(WAIT, &mut self.drain).await.unwrap().unwrap();
        self.stderr.lock().unwrap().clone()
    }
}

/// One product-facing Device request, answered with the status, the headers
/// and the raw body so the caller can prove what the response did and did not
/// disclose. The body stays bytes: a read must be compared byte for byte.
async fn entry(engine: &LoggedEngine, route: &str, content_type: &str, body: Vec<u8>) -> (StatusCode, HeaderMap, Vec<u8>) {
    let reply = engine.client.post(engine.url(route))
        .bearer_auth(engine.bearer.as_str())
        .header("content-type", content_type)
        .body(body)
        .send().await.unwrap();
    let status = reply.status();
    let headers = reply.headers().clone();
    (status, headers, reply.bytes().await.unwrap().to_vec())
}

async fn json_entry(engine: &LoggedEngine, route: &str, payload: &Value) -> (StatusCode, HeaderMap, Vec<u8>) {
    entry(engine, route, "application/json", serde_json::to_vec(payload).unwrap()).await
}

/// A JSON response body as text, panicking if the Engine did not answer JSON.
fn text(label: &str, raw: &[u8]) -> String {
    String::from_utf8(raw.to_vec()).unwrap_or_else(|_| panic!("{label}: response is not UTF-8 JSON"))
}

fn multipart(meta: &Value, content: &[u8]) -> (String, Vec<u8>) {
    let boundary = format!("entry-transport-{:032x}", rand::random::<u128>());
    let mut body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"meta\"\r\nContent-Type: application/json\r\n\r\n"
    ).into_bytes();
    body.extend_from_slice(&serde_json::to_vec(meta).unwrap());
    body.extend_from_slice(format!(
        "\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"content\"; filename=\"upload.bin\"\r\nContent-Type: application/octet-stream\r\n\r\n"
    ).as_bytes());
    body.extend_from_slice(content);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    (format!("multipart/form-data; boundary={boundary}"), body)
}

/// The full workspace definition travels with every request (DO-01). `token`
/// is whatever shape the caller wants the entry to judge.
fn workspace(root: &Path, base_url: &str, token: Value) -> Value {
    json!({"id":"entry-transport", "path":root, "device":{
        "id":DEVICE_REF, "type":"http", "root":root, "device_id":DEVICE_ID,
        "base_url":base_url, "token":token,
    }})
}

fn read_request(root: &Path, base_url: &str, token: Value, path: &str) -> Value {
    json!({"authorization_context_id":CONTEXT, "workspace":workspace(root, base_url, token), "path":path})
}

fn write_meta(root: &Path, base_url: &str, token: Value, path: &str, create_new: bool) -> Value {
    json!({"authorization_context_id":CONTEXT, "workspace":workspace(root, base_url, token),
        "path":path, "request_id":WRITE_REQUEST, "create_new":create_new})
}

fn assert_refused(
    label: &str,
    status: StatusCode,
    raw: &[u8],
    bearer: &str,
    secrets: &[&str],
    upload: bool,
) {
    let raw = text(label, raw);
    assert!(!raw.contains(bearer), "{label}: response disclosed the product bearer");
    for secret in secrets {
        assert!(!raw.contains(secret), "{label}: response disclosed a credential");
    }
    let body: Value = serde_json::from_str(&raw).unwrap_or_else(|_| panic!("{label}: refusal is JSON"));
    assert_eq!(status, StatusCode::BAD_REQUEST, "{label}");
    assert_eq!(body["error"], TOKEN_REJECTED, "{label}");
    let expected_detail = if label.starts_with("damaged-") || label.starts_with("unsealed-") {
        TOKEN_DETAIL
    } else {
        "Invalid Device request fields or body"
    };
    assert_eq!(body["detail"], expected_detail, "{label}");
    if upload {
        assert_eq!(body["dispatch_stage"], "not_sent", "{label}");
        assert_eq!(body["result_certainty"], "not_executed", "{label}");
    }
    assert_eq!(body.as_object().unwrap().len(), if upload { 4 } else { 2 }, "{label}");
}

/// Byte-level damage to the fixture's own synthetic envelope: a flipped
/// authentication tag, a flipped nonce, a truncated tail, and a foreign
/// version byte. Each proves CF-17 refuses it closed before any dispatch.
fn damaged_envelopes(encrypted: &str, plaintext_len: usize) -> Vec<String> {
    let wire = URL_SAFE_NO_PAD.decode(encrypted).unwrap();
    // AH2\0 + RSA-2048 wrapped key + 12-byte nonce + ciphertext + 16-byte tag.
    assert_eq!(&wire[..4], b"AH2\0", "the fixture envelope carries the AH2 version");
    assert_eq!(wire.len(), 4 + 256 + 12 + plaintext_len + 16);
    let mut versions = Vec::new();
    let mut tag = wire.clone();
    *tag.last_mut().unwrap() ^= 0x01;
    versions.push(tag);
    let mut nonce = wire.clone();
    nonce[4 + 256] ^= 0x01;
    versions.push(nonce);
    versions.push(wire[..wire.len() - 17].to_vec());
    let mut foreign = wire.clone();
    foreign[2] = b'3';
    versions.push(foreign);
    versions.into_iter().map(|bytes| URL_SAFE_NO_PAD.encode(bytes)).collect()
}

/// The outbound ledger of one product call, as the Relay sees it. Identity is
/// anonymous. The `capabilities` call is the first to carry the credential the
/// entry opened from `$enc`; in the product dispatch context it carries no
/// runtime binding. A bound operation is pinned to the Device runtime that
/// answered discovery. See `http.rs::bind` and `request`.
#[cfg(windows)]
async fn restrict_credential_digest(path: &Path) {
    let system = PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join("System32");
    let mut whoami = Command::new(system.join("whoami.exe"));
    whoami.args(["/user", "/fo", "csv", "/nh"]).kill_on_drop(true);
    let user = timeout(WAIT, whoami.output()).await.unwrap().unwrap();
    assert!(user.status.success(), "whoami failed: {:?}", user.stderr);
    let user = String::from_utf8_lossy(&user.stdout);
    let (_, sid) = user.trim().rsplit_once(',').expect("whoami user row");
    let sid = sid.trim_matches('"');
    assert!(sid.starts_with("S-1-"), "whoami must report a user SID");
    let mut acl = Command::new(system.join("icacls.exe"));
    acl.arg(path)
        .args(["/inheritance:r", "/grant:r", &format!("*{sid}:F")])
        .kill_on_drop(true);
    let acl = timeout(WAIT, acl.output()).await.unwrap().unwrap();
    assert!(acl.status.success(), "credential ACL failed: {acl:?}");
}

fn observations(device: &Device, operation: Option<&'static str>) -> Vec<Observation> {
    let mut seen = vec![
        Observation { operation: "identity".into(), authenticated: false, runtime: None },
        Observation { operation: "capabilities".into(), authenticated: true, runtime: None },
    ];
    if let Some(operation) = operation {
        seen.push(Observation { operation: operation.into(), authenticated: true, runtime: Some(device.runtime.clone()) });
    }
    seen
}

// @proves CF-17 DO-01 DO-03 DO-07
// @scenario device-entry-transport@a7bbe4bf031fbad2
#[tokio::test]
async fn encrypted_device_credentials_open_at_the_entry_and_never_become_session_facts() {
    let directory = tempfile::tempdir().unwrap();
    let fixture = fixture_environment::fixture_root(directory.path());
    let root = fixture.join("workspace");
    fs::create_dir(&root).unwrap();
    let existing = root.join("existing.txt");
    let existing_bytes = b"existing bytes \0\xff\n".as_slice();
    fs::write(&existing, existing_bytes).unwrap();

    // A random synthetic Device credential; only its SHA-256 is on disk.
    let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>()));
    let credential = fixture.join("credential.sha256");
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options.open(&credential).unwrap();
    writeln!(file, "{:x}", Sha256::digest(token.as_bytes())).unwrap();
    drop(file);
    #[cfg(windows)]
    restrict_credential_digest(&credential).await;
    let plaintext = token.as_str();

    let device = Device::start(&root, &credential).await;
    let relay = Relay::start(&device).await;
    let sealed_dir = fixture.join("sealed-engine");
    fs::create_dir(&sealed_dir).unwrap();
    let engine = LoggedEngine::start(&sealed_dir, true, true).await;
    let sealed = encrypt(&engine.transport, plaintext);
    let encrypted = sealed["$enc"].as_str().unwrap().to_owned();
    let bearer = engine.bearer.as_str();
    let base_url = relay.origin.as_str();
    let secrets = [plaintext, encrypted.as_str()];
    // Every upload below is a side effect and must leave exactly one audit line.
    let mut uploads = 0usize;

    // ---- A real Run first, so the zero-delta check below is not vacuous:
    // the Engine already holds journal and view rows that a write would move.
    let mut model = Model::start_for("Read").await;
    let session = engine.new_run_with_model(&model, "entry-transport-seed", &root, base_url, &sealed).await;
    model.finish().await;
    let seeded = wait_for_run_end(&engine, &session).await;
    assert_eq!(fact(&seeded, "run.ended").content["outcome"], "completed");
    relay.take();
    let before = engine.session_facts();
    assert!(before.iter().any(|count| *count > 0), "the seed Run persisted session facts");
    let journal_before = engine.journal_text();

    // ---- Probe (DO-05): the sealed token is opened for one authenticated
    // capabilities call. `capabilities_only` keeps the ledger to discovery.
    let probe = json!({"authorization_context_id":CONTEXT, "workspace":workspace(&root, base_url, sealed.clone()),
        "capabilities_only":true});
    let (status, _, raw) = json_entry(&engine, "/v1/devices/probe", &probe).await;
    let probe_text = text("probe", &raw);
    assert_eq!(status, StatusCode::OK, "{probe_text}");
    let report: Value = serde_json::from_str(&probe_text).unwrap();
    assert_eq!(report["reachable"], true);
    assert_eq!(report["root"], json!(root));
    // Pairing is by version (DV-26): what the Engine reports to a product is the version the shipped
    // contract states, and no digest of it.
    let manifest: Value = serde_json::from_str(include_str!("../../../../../device-protocol/contracts/manifest.json"))
        .unwrap();
    assert_eq!(report["protocol_version"], manifest["protocol_version"]);
    assert!(report.get("contract_digest").is_none());
    assert_eq!(report["capabilities"]["device_id"], DEVICE_ID);
    assert_eq!(report["capabilities"]["runtime_instance_id"], device.runtime);
    assert!(report["capabilities"].get("kind").is_none());
    assert!(report.get("system_info").is_none(), "capabilities_only omits system_info");
    assert!(!probe_text.contains(plaintext) && !probe_text.contains(&encrypted), "probe disclosed the credential: {probe_text}");
    assert_eq!(relay.take(), observations(&device, None), "probe with capabilities_only must stop at discovery");
    let mut full_probe = probe;
    full_probe["capabilities_only"] = json!(false);
    let (status, _, raw) = json_entry(&engine, "/v1/devices/probe", &full_probe).await;
    let full: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(status, StatusCode::OK, "{full}");
    for key in ["os", "arch", "shell", "shell_syntax"] {
        assert_eq!(full["system_info"][key], full["capabilities"][key]);
    }
    assert_eq!(relay.take(), observations(&device, None), "both probe modes share the same discovery path");

    // ---- Read (DO-06): the exact file bytes come back through the same
    // sealed credential, with the Device's total size in the header.
    let (status, headers, raw) = json_entry(&engine, "/v1/devices/files/read",
        &read_request(&root, base_url, sealed.clone(), "existing.txt")).await;
    assert_eq!(status, StatusCode::OK, "read: {}", text("read", &raw));
    assert_eq!(raw, existing_bytes, "read must return the exact file bytes, NUL and invalid UTF-8 included");
    let size = existing_bytes.len().to_string();
    assert_eq!(headers.get("x-file-size").and_then(|value| value.to_str().ok()), Some(size.as_str()));
    assert_eq!(headers.get("cache-control").and_then(|value| value.to_str().ok()), Some("no-store"));
    assert_eq!(relay.take(), observations(&device, Some("file.read")));

    // ---- Upload (DO-07): the same sealed token travels in multipart metadata
    // and shares the JSON path's validation, decryption and temporary sealing.
    let (content_type, body) = multipart(&write_meta(&root, base_url, sealed.clone(), "uploaded.bin", false), UPLOAD);
    let (status, _, raw) = entry(&engine, "/v1/devices/files/write", &content_type, body).await;
    let receipt: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(status, StatusCode::OK, "upload: {receipt}");
    assert_eq!(receipt.as_object().unwrap().len(), 3, "{receipt}");
    assert_eq!(receipt["size"], json!(UPLOAD.len()));
    assert_eq!(receipt["content_hash"], json!(format!("{:x}", Sha256::digest(UPLOAD))));
    assert!(receipt["modified_at"].as_str().is_some_and(|value| value.contains('T')));
    assert_eq!(fs::read(root.join("uploaded.bin")).unwrap(), UPLOAD, "upload must publish the exact bytes");
    assert_eq!(relay.take(), observations(&device, Some("file.write")));
    uploads += 1;

    // Exclusive publication keeps the original entry (DV-16) with a paired receipt.
    let (content_type, body) = multipart(&write_meta(&root, base_url, sealed.clone(), "uploaded.bin", true), b"replace");
    let (status, _, raw) = entry(&engine, "/v1/devices/files/write", &content_type, body).await;
    let conflict: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!((status, conflict["error"].as_str(), conflict["dispatch_stage"].as_str(), conflict["result_certainty"].as_str()),
        (StatusCode::BAD_REQUEST, Some("FILE_CONFLICT"), Some("sent"), Some("not_executed")));
    assert_eq!(fs::read(root.join("uploaded.bin")).unwrap(), UPLOAD);
    assert_eq!(relay.take(), observations(&device, Some("file.write")));
    uploads += 1;

    // ---- No session fact moved: the operations above, including a real
    // write into the agent's workspace root, touched nothing a Run owns (DO-03).
    assert_eq!(engine.session_facts(), before, "a Device operation wrote a session fact");
    assert_eq!(engine.journal_text(), journal_before, "a Device operation wrote a journal row");

    // ---- Plaintext credential, both transports (DO-01 / CF-17). A product
    // bug that leaks the raw key is refused at the entry and never dispatched.
    for (label, token_shape) in [
        ("plaintext-string", json!(plaintext)),
        ("plaintext-in-object", json!({"value":plaintext})),
        ("engine-sealed-envelope", json!({"$secret":"fixture"})),
        ("empty-envelope", json!({"$enc":""})),
        ("envelope-with-sibling", json!({"$enc":encrypted,"note":plaintext})),
    ] {
        let (status, _, raw) = json_entry(&engine, "/v1/devices/files/read",
            &read_request(&root, base_url, token_shape.clone(), "existing.txt")).await;
        assert_refused(label, status, &raw, bearer, &secrets, false);
        assert!(relay.take().is_empty(), "{label} reached the Device");

        let (content_type, body) = multipart(&write_meta(&root, base_url, token_shape, "leaked.txt", false), b"leak");
        let (status, _, raw) = entry(&engine, "/v1/devices/files/write", &content_type, body).await;
        assert_refused(label, status, &raw, bearer, &secrets, true);
        assert!(relay.take().is_empty(), "{label} upload reached the Device");
        uploads += 1;
    }
    assert!(!root.join("leaked.txt").exists(), "a refused upload published a file");

    // ---- Damaged envelope: the authentication tag, the nonce, the envelope
    // length and the version byte each refuse closed (CF-17).
    for (index, damaged) in damaged_envelopes(&encrypted, plaintext.len()).into_iter().enumerate() {
        let (status, _, raw) = json_entry(&engine, "/v1/devices/files/read",
            &read_request(&root, base_url, json!({"$enc":damaged}), "existing.txt")).await;
        assert_refused(&format!("damaged-{index}"), status, &raw, bearer, &secrets, false);
        let (content_type, body) = multipart(&write_meta(&root, base_url, json!({"$enc":damaged}), "damaged.bin", false), b"damaged");
        let (status, _, raw) = entry(&engine, "/v1/devices/files/write", &content_type, body).await;
        assert_refused(&format!("damaged-{index}"), status, &raw, bearer, &secrets, true);
        assert!(relay.take().is_empty(), "damaged-{index} reached the Device");
        uploads += 1;
    }
    assert!(!root.join("damaged.bin").exists());
    assert_eq!(engine.session_facts(), before, "a refused credential wrote a session fact");

    // One sealed credential covers both file and command operations. Retain
    // the requested sandbox and check the verdict against the actual mechanism.
    let mut remote_writable = vec![json!(root)];
    if cfg!(windows) {
        remote_writable.push(full["capabilities"]["directories"]["tmp"].clone());
    }
    let remote_command = if cfg!(windows) { "Write-Host -NoNewline 'remote-ok'" } else { "printf remote-ok" };
    let exec = json!({"authorization_context_id":CONTEXT, "workspace":workspace(&root, base_url, sealed.clone()),
        "request_id":"entry-transport-exec", "command":remote_command, "apply_sandbox":true,
        "sandbox_paths":{"writable":remote_writable}, "outside_sandbox":false});
    let (status, _, raw) = json_entry(&engine, "/v1/devices/exec", &exec).await;
    let remote: Value = serde_json::from_slice(&raw).unwrap();
    let mechanism = relay.state.sandbox_probe.lock().unwrap().clone()
        .unwrap_or_else(|| full["capabilities"]["sandbox"].as_str().unwrap().to_owned());
    // Whether the Device's sandboxed PowerShell gave the DV-21 diagnosis instead of running the
    // command. A PowerShell outside FullLanguage may reuse BOM-free UTF-8 only as PowerShell 7's
    // verified default; any other sandboxed PowerShell fails before the caller's command runs, with
    // one fixed ASCII diagnosis and exit 127, and writes nothing. Both outcomes are the contract,
    // and which one a host gives is the Device's to say: everything below follows what it said.
    let said_diagnosis = |result: &Value| {
        cfg!(windows) && result["exit_code"] == 127
            && result["output"].as_str().is_some_and(|output| output.trim() == POWERSHELL_UTF8_DIAGNOSIS)
    };
    let constrained = mechanism != "none" && status == StatusCode::OK && said_diagnosis(&remote);
    let audit_code = if mechanism == "none" {
        assert_eq!(status, StatusCode::BAD_REQUEST, "{remote}");
        assert_eq!(remote["error"], "DEVICE_UNSUPPORTED");
        assert_eq!(remote["dispatch_stage"], "sent");
        assert_eq!(remote["result_certainty"], "not_executed");
        "DEVICE_UNSUPPORTED"
    } else {
        assert_eq!(status, StatusCode::OK, "{remote}");
        if !constrained {
            assert_eq!(remote, json!({"exit_code":0,"output":"remote-ok","truncated":false,"timed_out":false}));
        }
        "ok"
    };
    let mut expected = observations(&device, Some("exec"));
    if cfg!(windows) {
        // Before a sandboxed exec on Windows the Engine asks the Device whether its sandbox holds
        // (DO-10): one more authenticated capabilities call, bound to the runtime, ahead of the exec.
        expected.insert(2, Observation { operation: "capabilities".into(), authenticated: true, runtime: Some(device.runtime.clone()) });
    }
    assert_eq!(relay.take(), expected, "one authenticated dispatch");

    // ---- The restricted local command. This Engine admits `type: local` with
    // a scope that never allows an unsandboxed command, so the product must
    // send `apply_sandbox: true` and the Device enforces its sandbox (DO-10).
    let local = json!({"id":"entry-transport-local", "type":"local", "root":root});
    let mut writable = vec![json!(root)];
    if cfg!(windows) {
        let (status, _, raw) = json_entry(&engine, "/v1/devices/probe", &json!({
            "authorization_context_id":CONTEXT, "capabilities_only":true,
            "workspace":{"id":"entry-transport", "path":root, "device":local},
        })).await;
        let probe: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(status, StatusCode::OK, "{probe}");
        assert_eq!(probe["reachable"], true, "{probe}");
        let tmp = probe["capabilities"]["directories"]["tmp"].as_str()
            .expect("Windows PowerShell requires the Device's private command directory");
        writable.push(json!(tmp));
    }
    let local_exec = |command: &str, request_id: &str, apply: bool| json!({
        "authorization_context_id":CONTEXT,
        "workspace":{"id":"entry-transport", "path":root, "device":local},
        "request_id":request_id, "command":command, "cwd":root, "timeout_ms":30000,
        "apply_sandbox":apply, "sandbox_paths":{"writable":writable}, "outside_sandbox":false,
    });
    let command = if cfg!(windows) {
        "[IO.File]::WriteAllText((Join-Path (Get-Location) command-output.txt), 'entry-transport-command')"
    } else {
        "printf 'entry-transport-command' > command-output.txt"
    };
    let (status, _, raw) = json_entry(&engine, "/v1/devices/exec",
        &local_exec(command, "entry-transport-local-exec", true)).await;
    let result: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(status, StatusCode::OK, "{result}");
    if said_diagnosis(&result) {
        // The same diagnosis, before the caller's command: the command wrote nothing. Judged here on
        // this Device's own answer: the local Device is another process, and may say otherwise.
        assert!(!root.join("command-output.txt").exists(), "a refused command wrote its file");
    } else {
        assert_eq!(result, json!({"exit_code":0, "output":"", "truncated":false, "timed_out":false}));
        assert_eq!(fs::read_to_string(root.join("command-output.txt")).unwrap(), "entry-transport-command");
    }

    // The same command without the sandbox is the product asking to leave the
    // restricted policy: refused before dispatch, nothing executed.
    let command = if cfg!(windows) {
        "Set-Content unsandboxed-output.txt forbidden -ErrorAction Stop"
    } else {
        "printf forbidden > unsandboxed-output.txt"
    };
    let (status, _, raw) = json_entry(&engine, "/v1/devices/exec",
        &local_exec(command, "entry-transport-unsandboxed", false)).await;
    let denied: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    assert_eq!(denied["error"], "PERMISSION_DENIED");
    assert_eq!((denied["dispatch_stage"].as_str(), denied["result_certainty"].as_str()), (Some("not_sent"), Some("not_executed")));
    assert!(!root.join("unsandboxed-output.txt").exists(), "an unsandboxed command executed");
    assert_eq!(engine.session_facts(), before, "a product command wrote a session fact");

    // ---- Logs (DO-15): every upload and exec above produced exactly one
    // structured audit line; none of them, and no refusal, carries the
    // plaintext credential, its sealed form, a command body or upload content.
    let log = engine.stop().await;
    assert_eq!(log.matches("\"op\":\"write\"").count(), uploads, "one audit line per upload:\n{log}");
    assert_eq!(log.matches("\"op\":\"exec\"").count(), 3, "one audit line per exec");
    assert!(log.contains("\"result\":\"PERMISSION_DENIED\""));
    let remote_audit = log.lines().filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|event| event["request_id"] == "entry-transport-exec").unwrap();
    assert_eq!(remote_audit["result"], audit_code);
    assert!(!log.contains(remote_command));
    assert_eq!(log.matches("\"result\":\"INVALID_ARGUMENT\"").count(), uploads - 2, "the successful upload and file conflict have distinct audit results");
    for secret in secrets {
        assert!(!log.contains(secret), "the Engine log disclosed a Device credential:\n{log}");
    }
    // DO-15: the audit line carries caller, device, path, request_id and code.
    // It never carries a command body, a cwd-less path, or upload content, and
    // an upload refused at ingress has not decoded a path to record at all.
    assert!(!log.contains("entry-transport-command") && !log.contains("forbidden"), "DO-15: the audit log recorded a command body:\n{log}");
    assert!(!log.contains("uploaded raw bytes") && !log.contains("replace"), "DO-15: the audit log recorded upload content:\n{log}");
    assert!(!log.contains("leaked.txt") && !log.contains("damaged.bin"), "a refused upload must not decode a path to audit:\n{log}");
    assert!(log.contains("uploaded.bin"), "a decoded upload audits its path:\n{log}");
    assert!(!log.contains("command-output.txt"), "an exec audits only its cwd, never the files the command names:\n{log}");

    // ---- A deployment without a master keyring can still publish its
    // transport key but cannot seal an opened credential, so it refuses it.
    let unsealed_dir = fixture.join("unsealed-engine");
    fs::create_dir(&unsealed_dir).unwrap();
    let unsealed = LoggedEngine::start(&unsealed_dir, false, false).await;
    let sealed_elsewhere = encrypt(&unsealed.transport, plaintext);
    let encrypted_elsewhere = sealed_elsewhere["$enc"].as_str().unwrap().to_owned();
    let unsealed_secrets = [plaintext, encrypted_elsewhere.as_str()];
    let transport_key: Value = unsealed.client.get(unsealed.url("/v1/transport-key")).send().await.unwrap()
        .error_for_status().unwrap().json().await.unwrap();
    assert!(transport_key.to_string().contains("BEGIN PUBLIC KEY"), "the transport key must survive without a keyring");
    let (status, _, raw) = json_entry(&unsealed, "/v1/devices/probe",
        &json!({"authorization_context_id":CONTEXT, "workspace":workspace(&root, base_url, sealed_elsewhere.clone()),
            "capabilities_only":true})).await;
    assert_refused("unsealed-probe", status, &raw, unsealed.bearer.as_str(), &unsealed_secrets, false);
    let (content_type, body) = multipart(&write_meta(&root, base_url, sealed_elsewhere, "unsealed.bin", false), b"unsealed");
    let (status, _, raw) = entry(&unsealed, "/v1/devices/files/write", &content_type, body).await;
    assert_refused("unsealed-upload", status, &raw, unsealed.bearer.as_str(), &unsealed_secrets, true);
    assert!(relay.take().is_empty(), "a deployment that cannot seal reached the Device");
    assert!(!root.join("unsealed.bin").exists());
    assert!(unsealed.session_facts().iter().all(|count| *count == 0), "the unsealed Engine wrote a session fact");
    let log = unsealed.stop().await;
    assert!(log.contains("\"op\":\"write\"") && log.contains("\"result\":\"INVALID_ARGUMENT\""), "the unsealed Engine did not audit the refused upload:\n{log}");
    for secret in unsealed_secrets {
        assert!(!log.contains(secret), "the unsealed Engine log disclosed a Device credential:\n{log}");
    }

    device.stop().await;
}

/// The fixture's `Engine::new_run` speaks to the parent `Engine`; this is the
/// same admission against a `LoggedEngine`.
impl LoggedEngine {
    async fn new_run_with_model(&self, model: &Model, request: &str, root: &Path, base_url: &str, sealed: &Value) -> String {
        let created = self.client.post(self.url("/sessions/create"))
            .bearer_auth(self.bearer.as_str())
            .json(&json!({"request_id":request, "main_agent_id":"m"}))
            .send().await.unwrap().error_for_status().unwrap().json::<Value>().await.unwrap();
        let session = created["session_id"].as_str().unwrap().to_owned();
        let config = json!({
            "agent":{"name":"m","model_policy":{"model_id":"fixture"},"tools":["Read"]},
            "models":[{"id":"fixture","provider":"openai-responses","name":"fixture",
                "base_url":model.origin,"timeout_s":30,"max_retries":0}],
            "devices":{"list":[{"id":DEVICE_REF,"type":"http","root":root,"base_url":base_url, "token":sealed}]},
            "workspaces":{"active":"fixture","list":[{"id":"fixture","device":DEVICE_REF,"path":root}]},
            "permission":{"preset":"readonly"},
        });
        let receipt = self.client.post(self.url("/sessions/inputs/submit"))
            .bearer_auth(self.bearer.as_str())
            .json(&json!({"session_id":session,"request_id":"first",
                "input":{"kind":"message","text":"fixture request"},"config":config}))
            .send().await.unwrap();
        let status = receipt.status();
        let receipt: Value = receipt.json().await.unwrap();
        assert_eq!(status, StatusCode::OK, "fixture message admission: {:?}", receipt["error"]);
        assert_eq!(receipt, json!({"status":"accepted","request_id":"first"}));
        session
    }
}

async fn wait_for_run_end(engine: &LoggedEngine, session: &str) -> Vec<Fact> {
    timeout(WAIT, async {
        loop {
            let rows = engine.database.prepare_cached(
                "SELECT type, run_id, step, content FROM journal WHERE session_id = ?1 AND agent_id = 'm' ORDER BY seq",
            ).unwrap().query_map([session], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get::<_, String>(3)?))
            }).unwrap().map(|row| {
                let (kind, run, step, raw) = row.unwrap();
                Fact { kind, run, step, content: serde_json::from_str(&raw).unwrap(), raw }
            }).collect::<Vec<Fact>>();
            if rows.iter().any(|row| row.kind == "run.ended") {
                return rows;
            }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap_or_else(|_| panic!("fixture did not persist run.ended"))
}
