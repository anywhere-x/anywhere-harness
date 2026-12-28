use std::{
    fs, io,
    num::{NonZeroU16, NonZeroU64},
    path::Path,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};

use anywhere_engine_core::Attachment;
use anywhere_engine_runtime::{model_http::ModelAttachmentReader, run_state::RunIdentity};
use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Response,
    body::{Bytes, Incoming},
    header::AUTHORIZATION,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tempfile::TempDir;
use tokio::{net::TcpListener, task::JoinHandle};

use super::*;

#[path = "tests/inventory.rs"]
mod inventory;
#[path = "tests/read_paging.rs"]
mod read_paging;
#[path = "tests/read_image_paging.rs"]
mod read_image_paging;
#[path = "tests/bash_policy.rs"]
mod bash_policy;
#[path = "tests/bash_locator.rs"]
mod bash_locator;
#[path = "tests/device_locators.rs"]
mod device_locators;
#[path = "tests/exec_env.rs"]
mod exec_env;
#[path = "tests/notice_authority.rs"]
mod notice_authority;

const TOKEN: &str = "fixture-only-device-token";
const DEVICE: &str = "isolated-test-device";
const INSTANCE: &str = "isolated-test-runtime";
const SENT_AT: &str = "2030-01-01T00:00:00.000Z";
const DEADLINE: &str = "2030-01-01T00:00:30.000Z";

#[derive(Clone, Copy)]
enum WriteReply {
    Known,
    Disconnect,
    MissingCertainty,
    KnownFailure,
}

struct Fixture {
    endpoint: String,
    disk: Arc<TempDir>,
    operations: Arc<Mutex<Vec<String>>>,
    exec_policy: Arc<Mutex<Option<Value>>>,
    sandbox_claim: Arc<Mutex<(&'static str, Option<Value>)>>,
    /// Every `exec` params the fixture Device received, in arrival order (whole params,
    /// so a test can assert the presence, the content and the absence of `env`).
    exec_params: Arc<Mutex<Vec<Value>>>,
    task: JoinHandle<()>,
}

impl Fixture {
    async fn start(disconnect: WriteReply) -> Self {
        Self::for_session(disconnect, "session").await
    }

    async fn start_shell(disconnect: WriteReply, shell: &'static str) -> Self {
        Self::start_device(disconnect, shell, "").await
    }

    /// `shell` non-empty makes a run-capable Device. A non-empty `sandbox`
    /// overrides the host-derived sandbox so a fixture can report `none` (exec,
    /// but no confined sandbox, DV-09) while still advertising a shell.
    async fn start_device(
        disconnect: WriteReply,
        shell: &'static str,
        sandbox: &'static str,
    ) -> Self {
        Self::start_for_session(disconnect, "session", shell, sandbox).await
    }

    async fn start_for_session(
        disconnect: WriteReply,
        session: &str,
        shell: &'static str,
        sandbox: &'static str,
    ) -> Self {
        Self::start_for_os(disconnect, session, shell, sandbox, "posix").await
    }

    async fn start_for_os(
        disconnect: WriteReply,
        session: &str,
        shell: &'static str,
        sandbox: &'static str,
        os: &'static str,
    ) -> Self {
        let sandbox_claim = Arc::new(Mutex::new((sandbox, None)));
        let sandbox = sandbox_claim.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let disk = Arc::new(tempfile::tempdir().unwrap());
        fs::write(disk.path().join("hello.txt"), "é中\n").unwrap();
        let operations = Arc::new(Mutex::new(Vec::new()));
        let observed = operations.clone();
        let exec_policy = Arc::new(Mutex::new(None));
        let observed_policy = exec_policy.clone();
        let exec_params = Arc::new(Mutex::new(Vec::new()));
        let observed_params = exec_params.clone();
        let storage = disk.clone();
        let session: Arc<str> = session.into();
        let shell: Arc<str> = shell.into();
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let storage = storage.clone();
                let observed = observed.clone();
                let session = session.clone();
                let shell = shell.clone();
                let sandbox = sandbox.clone();
                let observed_policy = observed_policy.clone();
                let observed_params = observed_params.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request| {
                        respond(
                            request,
                            storage.clone(),
                            observed.clone(),
                            disconnect,
                            session.clone(),
                            shell.clone(),
                            sandbox.lock().unwrap().clone(),
                            Some((observed_policy.clone(), observed_params.clone())),
                            os,
                        )
                    });
                    let _ = http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        Self {
            endpoint,
            disk,
            operations,
            exec_policy,
            sandbox_claim,
            exec_params,
            task,
        }
    }

    async fn for_session(disconnect: WriteReply, session: &str) -> Self {
        let disk = Arc::new(tempfile::tempdir().unwrap());
        fs::write(disk.path().join("hello.txt"), "é中\n").unwrap();
        fs::create_dir(disk.path().join("letters")).unwrap();
        Self::with_disk(disconnect, session, disk).await
    }

    async fn with_disk(disconnect: WriteReply, session: &str, disk: Arc<TempDir>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let operations = Arc::new(Mutex::new(Vec::new()));
        let observed = operations.clone();
        let storage = disk.clone();
        let session: Arc<str> = session.into();
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let storage = storage.clone();
                let observed = observed.clone();
                let session = session.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request| {
                        respond(
                            request,
                            storage.clone(),
                            observed.clone(),
                            disconnect,
                            session.clone(),
                            "".into(),
                            ("", None),
                            None,
                            "posix",
                        )
                    });
                    let _ = http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        Self {
            endpoint,
            disk,
            operations,
            exec_policy: Arc::new(Mutex::new(None)),
            sandbox_claim: Arc::new(Mutex::new(("", None))),
            exec_params: Arc::new(Mutex::new(Vec::new())),
            task,
        }
    }

    fn operations(&self) -> Vec<String> {
        self.operations.lock().unwrap().clone()
    }

    fn config(&self, tools: &[&str]) -> EffectiveConfig {
        let config = json!({
            "tools": tools,
            "workspaces": { "active":"selected", "list":[{"id":"selected", "device":"ref", "path":"/workspace"}] },
            "devices": { "list":[{"id":"ref", "type":"http", "root":"/device-root", "base_url": self.endpoint,
                "device_id": DEVICE, "token":{"$secret":{"kid":"test", "nonce":"test", "ct":"test"}}}] },
            "permission": { "presence":"unattended", "attitude":"proceed", "description":"isolated contract fixture",
                "paths":{"write":{"allow":["{workspace}"]}} }
        });
        EffectiveConfig {
            source_seq: NonZeroU64::new(7).unwrap(),
            value: Arc::new(config.as_object().unwrap().clone()),
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn respond(
    request: Request<Incoming>,
    disk: Arc<TempDir>,
    operations: Arc<Mutex<Vec<String>>>,
    write_reply: WriteReply,
    session: Arc<str>,
    shell: Arc<str>,
    (sandbox_override, sandbox_features): (&str, Option<Value>),
    exec: Option<(Arc<Mutex<Option<Value>>>, Arc<Mutex<Vec<Value>>>)>,
    os: &str,
) -> io::Result<Response<Full<Bytes>>> {
    let mut identity = json!({"protocol_version":crate::device_contract::PROTOCOL_VERSION,"device_id":DEVICE,"runtime_instance_id":INSTANCE});
    if request.method() == Method::GET {
        assert_eq!(request.uri().path(), "/v1/device/identity");
        assert!(request.headers().get(AUTHORIZATION).is_none());
        operations.lock().unwrap().push("identity".into());
        return Ok(response(identity));
    }
    assert_eq!(request.method(), Method::POST);
    assert_eq!(request.uri().path(), "/v1/device");
    assert_eq!(
        request.headers()[AUTHORIZATION].to_str().unwrap(),
        format!("Bearer {TOKEN}")
    );
    let raw = request
        .into_body()
        .collect()
        .await
        .map_err(io::Error::other)?
        .to_bytes();
    let wire: Value = serde_json::from_slice(&raw).unwrap();
    assert_eq!(wire["protocol_version"], crate::device_contract::PROTOCOL_VERSION);
    assert_eq!(wire["device_id"], DEVICE);
    assert_eq!(
        wire["authorization"],
        json!({
            "stage":"device_dispatch","transport":"http", "device_auth":{"scheme":"bearer","credential":TOKEN},
            "auth_context":{"kind":"agent_session","product_id":"product","product_auth_version":"7",
                "product_key_version":"3","session_id":&*session,"agent_id":"agent"}
        })
    );
    let operation = wire["operation"].as_str().unwrap();
    let params = &wire["params"];
    operations.lock().unwrap().push(operation.into());
    let mut receipt = json!({"device_id":DEVICE,"runtime_instance_id":INSTANCE,"request_id":wire["request_id"],
        "operation":operation,"request_fingerprint":http::fingerprint(&wire).unwrap(),"state":"completed"});
    let result = if operation == "capabilities" {
        assert!(
            wire.get("runtime_instance_id").is_none() || wire["runtime_instance_id"] == INSTANCE
        );
        // DV-09: an ordinary capability read carries no parameters; only a command
        // that carries a sandbox policy asks the Device to verify its sandbox, and
        // that request is recorded so a test can assert it was or was not asked.
        let probing = match params.as_object() {
            Some(fields) if fields.is_empty() => false,
            Some(fields) if fields.len() == 1 && fields["probe_sandbox"] == json!(true) => true,
            _ => panic!("unexpected capabilities params {params}"),
        };
        operations.lock().unwrap().pop();
        operations.lock().unwrap().push(if probing {
            "capabilities!probe".into()
        } else {
            "capabilities".into()
        });
        let (sandbox, shell_syntax) = if shell.is_empty() {
            ("none", "")
        } else if os == "windows" {
            ("none", "PowerShell fixture syntax")
        } else if cfg!(target_os = "macos") {
            ("seatbelt", "posix")
        } else {
            ("bubblewrap", "posix")
        };
        // `none+probe:bubblewrap`: the ordinary read reports `none` (a Device that has not verified
        // its sandbox), the explicit probe reports `bubblewrap`. Lets a test tell the two answers
        // apart and prove a plan was built from the measured one (DV-09).
        let (sandbox_override, probed_sandbox) = sandbox_override
            .split_once("+probe:")
            .map_or((sandbox_override, None), |(standing, probed)| {
                (standing, Some(probed))
            });
        let sandbox = if sandbox_override.is_empty() { sandbox } else { sandbox_override };
        let sandbox = match (probed_sandbox, probing) {
            (Some(probed), true) => probed,
            _ => sandbox,
        };
        identity.as_object_mut().unwrap().extend(json!({
            "os":os, "arch":"fixture", "runtime_version":"11.0.0",
            "shell":&*shell, "shell_syntax":shell_syntax,
            "directory_status":{"home":"missing", "tmp":"missing", "desktop":"missing", "downloads":"missing",
                "documents":"missing", "pictures":"missing", "music":"missing", "movies":"missing"},
            "directories":{},
            "scan_no_follow_symlinks":true,"request_dedupe":false,"file_create_new":true,"file_append":true,"sandbox":sandbox,"sandbox_reason":"fixture",
            "admission_clock":{"domain":"device_runtime_monotonic", "clock_id":"clock-1", "sample_id":"sample-1",
                "runtime_instance_id":INSTANCE, "probe_request_id":wire["request_id"], "device_sent_at":SENT_AT,
                "sample_expires_at":"2030-01-01T00:05:30.000Z", "precision_ms":1,"max_rate_error_ppm":1000,
                "default_admission_horizon_ms":30000, "max_admission_horizon_ms":300000}
        }).as_object().unwrap().clone());
        if let Some(features) = sandbox_features {
            identity["sandbox_features"] = features;
        }
        identity
    } else {
        assert_eq!(wire["runtime_instance_id"], INSTANCE);
        assert_eq!(wire["admission_clock_id"], "clock-1");
        assert_eq!(wire["admission_sample_id"], "sample-1");
        assert_eq!(wire["admission_deadline_at"], DEADLINE);
        let device_root = if os == "windows" { "C:/device-root" } else { "/device-root" };
        assert_eq!(params["root"], device_root);
        if operation == "exec" {
            assert_eq!(params["cwd"], "/workspace");
            assert_eq!(params["command"], "printf remote-marker > dispatched.txt");
            let (policy, whole) = exec.as_ref().expect("shell fixture records the exec params");
            *policy.lock().unwrap() = Some(params["policy"].clone());
            whole.lock().unwrap().push(params.clone());
            if matches!(write_reply, WriteReply::KnownFailure) {
                let (code, detail) = if sandbox_override.starts_with("none") {
                    ("DEVICE_UNSUPPORTED", "Bubblewrap is not installed on this Device")
                } else {
                    ("PERMISSION_DENIED", "The Device denied access to the command working directory")
                };
                receipt["state"] = json!("rejected");
                receipt["result_certainty"] = json!("not_executed");
                receipt["error"] = json!({"code":code,"detail":detail});
                return Ok(response(receipt));
            }
            if sandbox_override.starts_with("none") {
                let shell = if cfg!(windows) {
                    std::env::var_os("ANYWHERE_TEST_POSIX_SHELL")
                        .map(std::path::PathBuf::from)
                        .expect("ANYWHERE_TEST_POSIX_SHELL must name the test POSIX shell on Windows")
                } else {
                    std::path::PathBuf::from("/bin/sh")
                };
                let status = tokio::process::Command::new(shell)
                    .args(["-c", params["command"].as_str().unwrap()])
                    .current_dir(disk.path())
                    .status()
                    .await?;
                assert!(status.success());
            } else {
                fs::write(disk.path().join("dispatched.txt"), "remote-marker")?;
            }
            receipt["result_certainty"] = json!("known");
            receipt["result"] = json!({"outcome":"completed", "output":"remote-marker",
                "exit_code":0, "truncated":false, "timed_out":false, "backgrounded":false});
            return Ok(response(receipt));
        }
        let path = params["path"].as_str().unwrap();
        // A remote alias fixture. The returned path need not exist on the Engine host.
        let resolved = match path {
            "/workspace/alias.txt" => "/workspace/.env",
            "/device-root/media/alias.png" => "/workspace/hello.txt",
            _ => path,
        };
        let local = resolve_fixture_path(disk.path(), resolved);
        // DV-36: a digest request (CopyFile's source end) returns the real
        // SHA-256 of the file; an ordinary stat carries no digest.
        match operation {
            "file.stat" if params["with_hash"] == json!(true) => match fs::metadata(&local) {
                Ok(meta) if meta.is_file() => {
                    let bytes = fs::read(&local)?;
                    json!({"exists":true,"resolved_path":resolved,"type":"file","size":bytes.len(),
                        "modified_at":SENT_AT,"content_hash":format!("{:x}",Sha256::digest(&bytes))})
                }
                Ok(meta) => json!({"exists":true,"resolved_path":resolved,"type":"dir","size":meta.len(),
                    "modified_at":SENT_AT}),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    json!({"exists":false,"resolved_path":resolved})
                }
                Err(error) => return Err(error),
            },
            "file.stat" => match fs::metadata(&local) {
                Ok(meta) => json!({"exists":true,"resolved_path":resolved,
                    "type": if meta.is_dir() {"dir"} else {"file"}, "size":meta.len(), "modified_at":SENT_AT}),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    json!({"exists":false,"resolved_path":resolved})
                }
                Err(error) => return Err(error),
            },
            "file.read" => {
                let data = fs::read(local)?;
                let offset = params["offset"].as_u64().unwrap();
                let length = params["length"].as_u64().unwrap();
                if path.starts_with("/device-root/media/") {
                    assert!(length > 0 && length <= 256 * 1024);
                }
                let size = data.len() as u64;
                let slice =
                    &data[(offset.min(size) as usize)..((offset + length).min(size) as usize)];
                let next = offset + slice.len() as u64;
                let offset_receipt = if path.ends_with("invalid.png") && offset > 0 {
                    next + 1
                } else {
                    next
                };
                json!({"delivery":"inline","modified_at":"2030-01-01T00:00:00.000Z","data_b64":STANDARD.encode(slice),"offset":offset,"size":size,
                    "byte_length":slice.len(),"next_offset":offset_receipt,"eof":next>=size})
            }
            "file.list" => {
                let mut entries = Vec::new();
                for entry in fs::read_dir(local)? {
                    let entry = entry?;
                    let meta = entry.metadata()?;
                    entries.push(json!({"name":entry.file_name().to_string_lossy(),"type":if meta.is_dir() {"dir"} else {"file"},
                        "size":meta.len(),"modified_at":SENT_AT}));
                }
                json!({"entries":entries})
            }
            "file.write" => {
                assert!(params.get("expected_hash").is_none());
                if let Some(mode) = params["mode"].as_str() {
                    // The chunked-append mode (DV-52), served off the real disk:
                    // the in-progress bytes live in a private file next to the
                    // target until `commit` renames them onto it.
                    let staging = local.with_extension("appending");
                    let result = match mode {
                        "begin" => {
                            assert!(!staging.exists(), "one append at a time per target in this fixture");
                            fs::write(&staging, Vec::new())?;
                            json!({"append_id": format!("fixture-append-{}", local.file_name().unwrap().to_string_lossy())})
                        }
                        "append" => {
                            let chunk = STANDARD.decode(params["data_b64"].as_str().unwrap()).unwrap();
                            let mut file = fs::OpenOptions::new().append(true).open(&staging)?;
                            std::io::Write::write_all(&mut file, &chunk)?;
                            drop(file);
                            let size = fs::metadata(&staging)?.len();
                            json!({"append_id": params["append_id"], "size": size})
                        }
                        "commit" => {
                            let held = fs::read(&staging)?;
                            let digest = format!("{:x}", Sha256::digest(&held));
                            if held.len() as u64 != params["size"].as_u64().unwrap() || digest != params["content_hash"].as_str().unwrap() {
                                receipt["state"] = json!("rejected");
                                receipt["result_certainty"] = json!("not_executed");
                                receipt["error"] = json!({"code":"FILE_CONFLICT","detail":"fixture: the declared whole disagrees"});
                                return Ok(response(receipt));
                            }
                            fs::rename(&staging, &local)?;
                            json!({"ok":true,"size":held.len(),"content_hash":digest,"modified_at":SENT_AT})
                        }
                        "abort" => {
                            let _ = fs::remove_file(&staging);
                            json!({"aborted": true})
                        }
                        other => panic!("unexpected chunked-append mode {other}"),
                    };
                    receipt["result"] = result;
                    // A completed write step is a confirmed result, like any
                    // other completed `file.write` this fixture answers.
                    receipt["result_certainty"] = json!("known");
                    return Ok(response(receipt));
                }
                if matches!(write_reply, WriteReply::KnownFailure) {
                    receipt["state"] = json!("failed");
                    receipt["result_certainty"] = json!("not_executed");
                    receipt["error"] = json!({"code":"PERMISSION_DENIED","detail":format!("synthetic upstream detail {TOKEN}")});
                    return Ok(response(receipt));
                }
                let bytes = STANDARD
                    .decode(params["data_b64"].as_str().unwrap())
                    .unwrap();
                if path.starts_with("/device-root/sessions/")
                    || path.starts_with("/device-root/media/")
                {
                    assert_eq!(params["create_new"], true);
                    fs::create_dir_all(local.parent().unwrap())?;
                    match fs::OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&local)
                    {
                        Ok(mut file) => std::io::Write::write_all(&mut file, &bytes)?,
                        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                            receipt["state"] = json!("failed");
                            receipt["result_certainty"] = json!("not_executed");
                            receipt["error"] =
                                json!({"code":"FILE_CONFLICT","detail":"fixture already exists"});
                            return Ok(response(receipt));
                        }
                        Err(error) => return Err(error),
                    }
                } else {
                    fs::write(&local, &bytes)?;
                }
                if matches!(write_reply, WriteReply::Disconnect) {
                    return Err(io::Error::other(
                        "simulated connection loss after file publication",
                    ));
                }
                if matches!(write_reply, WriteReply::Known) {
                    receipt["result_certainty"] = json!("known");
                }
                json!({"ok":true,"size":bytes.len(),"content_hash":format!("{:x}",Sha256::digest(&bytes)),"modified_at":SENT_AT})
            }
            _ => panic!("unexpected fixture operation {operation}"),
        }
    };
    receipt["result"] = result;
    Ok(response(receipt))
}

fn resolve_fixture_path(root: &Path, remote: &str) -> std::path::PathBuf {
    let remote = remote.strip_prefix("C:").unwrap_or(remote);
    let path = remote
        .strip_prefix("/workspace")
        .or_else(|| remote.strip_prefix("/device-root"))
        .unwrap();
    assert!(path.is_empty() || path.starts_with('/'));
    assert!(!path.split('/').any(|part| matches!(part, "." | "..")));
    root.join(path.trim_start_matches('/'))
}

fn response(value: Value) -> Response<Full<Bytes>> {
    Response::builder()
        .header("content-type", "application/json; charset=utf-8")
        .body(Full::new(Bytes::from(value.to_string())))
        .unwrap()
}

#[derive(Default)]
struct Opener(AtomicUsize);
impl OpenCredential for Opener {
    fn open(&self, sealed: &Value) -> Option<Zeroizing<String>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        assert_eq!(sealed["$secret"]["kid"], "test");
        Some(Zeroizing::new(TOKEN.into()))
    }
}

struct Authority(AtomicBool, AtomicUsize);
impl Authority {
    fn current() -> Self {
        Self(AtomicBool::new(true), AtomicUsize::default())
    }
}
impl DeviceAuthority for Authority {
    fn authorize<'a>(
        &'a self,
        config: &'a EffectiveConfig,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        self.1.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            assert_eq!(config.source_seq.get(), 7);
            self.0.load(Ordering::Relaxed).then(|| DevicePrincipal {
                product_id: "product".into(),
                product_auth_version: 7,
                product_key_version: 3,
            })
        })
    }

    fn authorize_run<'a>(
        &'a self,
        config: &'a EffectiveConfig,
        _is_main: bool,
    ) -> PortFuture<'a, Option<DevicePrincipal>> {
        self.authorize(config)
    }
}

impl DeviceTools {
    fn bind_opener<'a>(
        &'a self,
        product: &'a str,
        session: &'a str,
        agent: &'a str,
        opener: &'a dyn OpenCredential,
        authority: &'a dyn DeviceAuthority,
    ) -> BoundDeviceTools<'a> {
        let tools = self.bind_device_run(product, session, agent, opener, authority);
        tools.agent_role().set(true).unwrap();
        tools
    }
}

fn call(id: &str, name: &str, path: Option<&str>) -> ToolCall {
    let mut call = ToolCall {
        id: id.into(),
        name: name.into(),
        side_effect: name == "Write",
        ..ToolCall::default()
    };
    if let Some(path) = path {
        call.arguments
            .insert("path".into(), Arg::String(path.into()));
    }
    if name == "Write" {
        call.arguments
            .insert("content".into(), Arg::String("fixture write".into()));
    }
    call
}

fn message(completion: ToolCompletion, expected: ToolStatus) -> ToolMessage {
    // A completed write carries its TL-16 file-change declaration; the message
    // under it is what these fixtures assert on.
    let message = match completion {
        ToolCompletion::Result(message) => message,
        ToolCompletion::WithFileChange { result, .. } => result,
        _ => panic!("unexpected unknown tool result"),
    };
    assert_eq!(message.outcome, expected, "{}", message.content);
    message
}

// @scenario http-device-loop-progress@627aef6a18f9ca9f
// @scenario tool-param-order@c2c31babc3decbe6
#[tokio::test]
async fn declared_parameter_orders_lead_with_intent_and_path() {
    let fixture = Fixture::start_shell(WriteReply::Known, "/bin/sh").await;
    let config = fixture.config(&["Read", "Write", "Edit", "Bash"]);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let _ = bound.agent_role().set(true);
    let declarations = bound.declarations(&config).unwrap();
    let keys = |name: &str| -> Vec<String> {
        declarations
            .iter()
            .find(|tool| tool.name == name)
            .unwrap_or_else(|| panic!("{name} declared"))
            .parameters["properties"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    };
    assert_eq!(keys("Read"), ["path", "range"]);
    assert_eq!(keys("Write"), ["path", "content"]);
    assert_eq!(keys("Edit"), ["path", "old_text", "new_text"]);

    // The Bash declaration is part of the one static catalogue: no live probe,
    // no Device I/O, and the manifest keeps the declaration order intent,
    // command, then the remaining fields. `cwd` (device-locators.md) follows
    // `command`: it says where the command starts, and the schema is
    // `additionalProperties: false`, so a parameter withheld here is one the
    // model can never send validly.
    let declarations = bound.declarations(&config).unwrap();
    let bash = declarations
        .iter()
        .find(|tool| tool.name == "Bash")
        .unwrap_or_else(|| panic!("Bash is listed for a run-capable Device without a probe"));
    let fields: Vec<&str> = bash.parameters["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        fields,
        ["intent", "command", "cwd", "timeout_ms", "sandbox_escape_reason"]
    );
    assert_eq!(bash.parameters["required"], json!(["command"]));
    assert!(
        fixture.operations().is_empty(),
        "listing never contacts the Device: {:?}",
        fixture.operations()
    );
}

#[tokio::test]
// @scenario initial-tool-allowlist@49afd9bfcc366351
async fn reads_and_lists_over_verified_v11_loopback_only_after_prepare() {
    let fixture = Fixture::start(WriteReply::Known).await;
    let config = fixture.config(&["Read", "List", "Glob", "unconfigured"]);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let tools = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let declarations = tools.declarations(&config).unwrap();
    assert_eq!(
        declarations
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        // Glob is a core tool now, so the allowlist names it into existence;
        // the unknown name is still dropped.
        ["Read", "List", "Glob"]
    );
    assert!(declarations.iter().all(|tool| !tool.side_effect));
    assert_eq!(authority.1.load(Ordering::Relaxed), 0);
    assert!(fixture.operations().is_empty());
    let mut read = call("first", "Read", Some("hello.txt"));
    read.arguments.insert("range".into(), Arg::String("bytes=0-0".into()));
    message(tools.execute(&config, &read).await, ToolStatus::Denied);
    assert!(matches!(
        tools.prepare(&config, &read).await.unwrap(),
        ToolAuthorization::Allow { .. }
    ));
    assert_eq!(
        fixture.operations(),
        ["identity", "capabilities", "file.stat"]
    );
    let result = message(tools.execute(&config, &read).await, ToolStatus::Completed);
    assert_eq!(result.content, "é");
    assert_eq!(
        result.system_reminders[0].payload["next_offset"],
        Arg::Unsigned(2)
    );
    let list = call("second", "List", None);
    assert!(matches!(
        tools.prepare(&config, &list).await.unwrap(),
        ToolAuthorization::Allow { .. }
    ));
    let result = message(tools.execute(&config, &list).await, ToolStatus::Completed);
    assert!(result.content.lines().any(|line| line == "f hello.txt"));
    assert!(result.content.lines().any(|line| line == "d letters"));
    assert_eq!(
        fixture.operations(),
        [
            "identity",
            "capabilities",
            "file.stat",
            "file.read",
            "identity",
            "capabilities",
            "file.stat",
            "file.list"
        ]
    );
    assert_eq!(authority.1.load(Ordering::Relaxed), 4);
}

// @scenario http-device-loop-progress@627aef6a18f9ca9f
// @scenario http-device-expected-id@6bc425383b56e108
#[tokio::test]
async fn expected_identity_is_checked_before_secrets_and_revocation_before_execution() {
    let fixture = Fixture::start(WriteReply::Known).await;
    let config = fixture.config(&["Read"]);
    let mut wrong = config.clone();
    Arc::make_mut(&mut wrong.value).get_mut("devices").unwrap()["list"][0]["device_id"] =
        json!("wrong-device");
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let tools = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let read = call("read", "Read", Some("hello.txt"));
    let ToolAuthorization::Deny { basis, .. } = tools.prepare(&wrong, &read).await.unwrap() else {
        panic!("the anonymous Device did not match the declared identity");
    };
    assert_eq!(basis["code"], "DEVICE_PROTOCOL_VIOLATION");
    assert_eq!(fixture.operations(), ["identity"]);
    assert_eq!(opener.0.load(Ordering::Relaxed), 0);
    assert!(matches!(
        tools.prepare(&config, &read).await.unwrap(),
        ToolAuthorization::Allow { .. }
    ));
    authority.0.store(false, Ordering::Relaxed);
    message(tools.execute(&config, &read).await, ToolStatus::Denied);
    assert_eq!(
        fixture.operations(),
        ["identity", "identity", "capabilities", "file.stat"]
    );
}

// @scenario permission-rule-shapes@a91f23f3c938f590
// @scenario tool-adjudication@28ad1cd9d2aca6f9
// @scenario permission-redline-env@a28fa08ecdc13df0
#[tokio::test]
async fn configured_rules_and_local_binding_fail_closed() {
    let fixture = Fixture::start(WriteReply::Known).await;
    let mut config = fixture.config(&["Read", "List", "Write"]);
    Arc::make_mut(&mut config.value)
        .get_mut("permission")
        .unwrap()["rules"] = json!([
        {"tools":"Read", "agents":"main", "decision":"allow"},
        {"tools":"Read", "agents":"*", "decision":"deny", "match":{"path_matches":"hello.txt"}},
        {"tools":"List", "decision":"ask", "match":{"path_matches":""}}
    ]);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let tools = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let read = call("read", "Read", Some("./hello.txt"));
    let list = call("list", "List", None);
    let write = call("write", "Write", Some("alias.txt"));
    assert!(matches!(
        tools.prepare(&config, &read).await.unwrap(),
        ToolAuthorization::Deny { .. }
    ));
    assert!(fixture.operations().is_empty());
    assert!(matches!(
        tools.prepare(&config, &list).await.unwrap(),
        ToolAuthorization::Deny { .. }
    ));
    // The engine keeps no list of sensitive paths of its own: a write inside the declared scope that
    // no rule speaks about is allowed, `.env` included. Whether that file is protected is the
    // configuration's to say -- one `deny` rule refuses it like any other.
    let ToolAuthorization::Allow { basis, .. } = tools.prepare(&config, &write).await.unwrap() else {
        panic!("an in-scope write no rule speaks about must be allowed")
    };
    assert_eq!(basis["source"], "path");
    Arc::make_mut(&mut config.value)
        .get_mut("permission")
        .unwrap()["rules"]
        .as_array_mut()
        .unwrap()
        .insert(0, json!({"tools":"Write","decision":"deny","match":{"path_matches":".env"},"reason":"the env file is not the model's to write"}));
    let ToolAuthorization::Deny { basis, .. } = tools.prepare(&config, &write).await.unwrap() else {
        panic!("a deny rule must refuse the write")
    };
    assert_eq!(basis["source"], "argument_validation");
    // A `deny` rule that writes no reason still refuses, with one plain sentence for the model and
    // this rule's number kept in the basis: no internal identifier reaches the model (PM-11).
    Arc::make_mut(&mut config.value)["permission"]["rules"].as_array_mut().unwrap()[0]
        .as_object_mut().unwrap().remove("reason");
    let ToolAuthorization::Deny { basis, reason } =
        tools.prepare(&config, &call("write-bare", "Write", Some("./.env"))).await.unwrap()
    else {
        panic!("a deny rule without a reason must refuse the write")
    };
    assert_eq!(reason, "A permission rule denies this operation.");
    assert_eq!(basis["rule_index"], 0);
    assert!(fixture.operations().iter().all(|operation| operation != "file.write"));
    assert!(
        !fixture.operations().iter().any(|operation| matches!(
            operation.as_str(),
            "file.write" | "file.list" | "file.read"
        ))
    );
    let mut local = config.clone();
    Arc::make_mut(&mut local.value).get_mut("devices").unwrap()["list"][0]["type"] = json!("local");
    // Switching to a Local transport leaves the inventory intact (DV-01): the
    // missing Local runtime is a dispatch-time refusal, not a reason to hide tools.
    assert_eq!(
        tools.declarations(&local).unwrap().iter().map(|tool| tool.name.clone()).collect::<Vec<_>>(),
        tools.declarations(&config).unwrap().iter().map(|tool| tool.name.clone()).collect::<Vec<_>>(),
    );
    assert!(matches!(
        tools.prepare(&local, &read).await.unwrap(),
        ToolAuthorization::Deny { .. }
    ));
    assert!(matches!(
        tools
            .prepare(&config, &call("glob", "Glob", None))
            .await
            .unwrap(),
        ToolAuthorization::Deny { .. }
    ));
}

// @scenario permission-rule-shapes@a91f23f3c938f590
// @scenario tool-adjudication@28ad1cd9d2aca6f9
#[tokio::test]
async fn file_rules_match_the_claimed_agent_role() {
    let fixture = Fixture::start(WriteReply::Known).await;
    let mut config = fixture.config(&["Read", "Write"]);
    let permission = Arc::make_mut(&mut config.value).get_mut("permission").unwrap();
    permission["paths"]["write"]["allow"] = json!([]);
    permission["rules"] = json!([
        {"tools":"Read", "agents":"subagent", "decision":"deny"},
        {"tools":"Write", "agents":"main", "decision":"allow"}
    ]);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let child = tools.bind_device_run("product", "session", "agent", &opener, &authority);
    let read = call("read-role", "Read", Some("hello.txt"));
    let write = call("write-role", "Write", Some("new.txt"));
    assert!(matches!(child.prepare(&config, &read).await.unwrap(), ToolAuthorization::Deny { .. }));
    assert!(fixture.operations().is_empty());
    child.agent_role().set(false).unwrap();
    let ToolAuthorization::Deny { basis, .. } = child.prepare(&config, &read).await.unwrap() else {
        panic!("the child-specific rule must deny Read");
    };
    assert_eq!(basis["source"], "rule");
    assert!(fixture.operations().is_empty());
    let ToolAuthorization::Deny { basis, .. } = child.prepare(&config, &write).await.unwrap() else {
        panic!("a main-only rule must not authorize a child write");
    };
    assert_eq!(basis["source"], "path");

    let main = tools.bind_opener("product", "session", "agent", &opener, &authority);
    assert!(matches!(main.prepare(&config, &read).await.unwrap(), ToolAuthorization::Allow { .. }));
    assert!(matches!(main.prepare(&config, &write).await.unwrap(), ToolAuthorization::Allow { .. }));
}

// @scenario permission-rule-shapes@a91f23f3c938f590
#[tokio::test]
async fn device_scoped_denies_apply_to_the_real_target_and_scan_children() {
    let fixture = Fixture::start(WriteReply::Known).await;
    let mut config = fixture.config(&["Read", "List", "Write"]);
    let permission = Arc::make_mut(&mut config.value)
        .get_mut("permission")
        .unwrap();
    permission["paths"]["write"]["allow"] = json!(["*"]);
    permission["device_paths"] = json!({"ref":{
        "write":{"allow":["{workspace}/letters"],"deny":[]},
        "read":{"deny":["{workspace}/.env", "{workspace}/letters/private.txt"]}
    }});
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let tools = tools.bind_opener("product", "session", "agent", &opener, &authority);
    for call in [
        call("r", "Read", Some("alias.txt")),
        call("l", "List", None),
        call("w", "Write", Some("outside.txt")),
    ] {
        let ToolAuthorization::Deny { basis, .. } = tools.prepare(&config, &call).await.unwrap()
        else {
            panic!("device path boundary must deny dispatch");
        };
        assert_eq!(basis["source"], "path");
    }
    assert!(fixture.operations().iter().all(|operation| matches!(
        operation.as_str(),
        "identity" | "capabilities" | "file.stat"
    )));
    assert!(!fixture.disk.path().join("outside.txt").exists());
}

/// Require a path denial during preparation, with only metadata probes sent.
async fn assert_path_denial(
    fixture: &Fixture,
    bound: &BoundDeviceTools<'_>,
    config: &EffectiveConfig,
    call: &ToolCall,
    reason: &str,
) {
    let before = fixture.operations().len();
    let ToolAuthorization::Deny { basis, reason: denial } = bound.prepare(config, call).await.unwrap() else {
        panic!("{} must be refused before dispatch", call.name)
    };
    assert_eq!(basis["source"], "path", "{denial}");
    assert!(denial.contains(reason), "{}: {denial}", call.name);
    assert!(!bound.prepared.lock().unwrap().contains_key(&call.id));
    let operations = fixture.operations();
    assert!(
        operations[before..].iter().all(|operation| matches!(
            operation.as_str(),
            "identity" | "capabilities" | "file.stat"
        )),
        "{} dispatched more than metadata probes: {:?}",
        call.name,
        &operations[before..]
    );
}

fn copy_call(id: &str, source: &str, target: &str) -> ToolCall {
    let mut call = ToolCall {
        id: id.into(),
        name: "CopyFile".into(),
        side_effect: true,
        ..ToolCall::default()
    };
    for (name, value) in [
        ("source_path", source),
        ("target_path", target),
    ] {
        call.arguments.insert(name.into(), Arg::String(value.into()));
    }
    call
}

// @scenario windows-shell-profile-redline@8b22573c26378d39
#[tokio::test]
async fn a_powershell_profile_copy_is_decided_by_the_configuration() {
    // The engine keeps no list of sensitive paths of its own: the PowerShell profile is a file like
    // any other. With the whole disk writable and a rule that allows copying, every disposition
    // allows it; whether the profile is protected is the configuration's to say, and one `deny` rule
    // says so.
    let fixture = Fixture::start_for_os(WriteReply::Known, "session", "", "none", "windows").await;
    let mut config = fixture.config(&["CopyFile"]);
    let value = Arc::make_mut(&mut config.value);
    value["workspaces"]["list"][0]["path"] = json!("C:/workspace");
    value["devices"]["list"][0]["root"] = json!("C:/device-root");
    value["permission"]["paths"]["write"]["allow"] = json!(["*"]);
    value["permission"]["rules"] = json!([{"tools":"CopyFile","decision":"allow"}]);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);

    for basename in ["Microsoft.PowerShell_profile.ps1", "microsoft.powershell_profile.ps1", "MICROSOFT.POWERSHELL_PROFILE.PS1"] {
        for separator in ['/', '\\'] {
            let target = format!("C:{separator}workspace{separator}{basename}");
            // An allowed call is remembered under its id, and a later call with the same id and other
            // arguments is refused as a reuse. Every combination therefore carries its own id, built
            // from the name exactly as written: the three spellings of the name differ only in case,
            // and must not collapse onto one id.
            let stem = format!("copy-{separator}-{basename}");
            for (presence, attitude) in [("attended", "proceed"), ("unattended", "proceed"), ("attended", "ai_review")] {
                let copy = copy_call(&format!("{stem}-{presence}-{attitude}"), "hello.txt", &target);
                let mut config = config.clone();
                let value = Arc::make_mut(&mut config.value);
                value["permission"]["presence"] = json!(presence);
                value["permission"]["attitude"] = json!(attitude);
                let ToolAuthorization::Allow { .. } = bound.prepare(&config, &copy).await.unwrap() else {
                    panic!("a copy the configuration allows must be allowed, {target:?}, {presence}/{attitude}")
                };
            }
            // The same copy, with one rule that forbids writing the profile by name.
            let copy = copy_call(&format!("{stem}-denied"), "hello.txt", &target);
            let mut config = config.clone();
            let value = Arc::make_mut(&mut config.value);
            value["permission"]["presence"] = json!("attended");
            value["permission"]["attitude"] = json!("proceed");
            // A rule's glob is exact about case, so the configuration names the spelling it forbids:
            // this one forbids the name as written, and no other spelling of it.
            let forbidden = format!("**/{basename}");
            value["permission"]["rules"] = json!([
                {"tools":"CopyFile","decision":"allow"},
                {"tools":"CopyFile","decision":"deny","match":{"path_matches":forbidden},"reason":"the profile is not the model's to write"}
            ]);
            let result = bound.prepare(&config, &copy).await.unwrap();
            let ToolAuthorization::Deny { .. } = result else {
                panic!("a deny rule must refuse the copy, {target:?}")
            };
        }
    }
    assert!(!fixture.operations().iter().any(|op| matches!(op.as_str(), "file.read" | "file.write")));
}

const RESOLVED_DENIAL: &str = "A path rule denies the resolved Device path.";
const SOURCE_DENIAL: &str = "A path rule denies reading the resolved source path.";
const SCAN_DENIAL: &str = "This directory scan could enter a denied path.";

// @scenario permission-rule-shapes@a91f23f3c938f590
// @scenario agent-credential-directory-reads@341ac0bf55b9ec29
// @scenario sandbox-file-primitive-boundary@33f1d84e37bc69f6
#[tokio::test]
async fn read_and_list_follow_explicit_read_denies() {
    let fixture = Fixture::start(WriteReply::Known).await;
    let note = "synthetic fixture";
    let note_path = ".ssh/fixture.txt";
    // This name matches the sensitive-write classification within the fixture.
    fs::create_dir(fixture.disk.path().join(".ssh")).unwrap();
    fs::write(fixture.disk.path().join(note_path), note).unwrap();
    let config = fixture.config(&["Read", "List"]);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);

    let read = call("read-note", "Read", Some(note_path));
    let ToolAuthorization::Allow { basis, .. } = bound.prepare(&config, &read).await.unwrap()
    else {
        panic!("the request allows reading the note")
    };
    assert_eq!(basis["source"], "readonly");
    assert_eq!(basis["resolved_file"]["resolved_path"], "/workspace/.ssh/fixture.txt");
    let result = message(bound.execute(&config, &read).await, ToolStatus::Completed);
    assert_eq!(result.content, note);

    let list = call("list-fixture", "List", Some(".ssh"));
    assert!(matches!(bound.prepare(&config, &list).await.unwrap(), ToolAuthorization::Allow { .. }));
    let result = message(bound.execute(&config, &list).await, ToolStatus::Completed);
    assert!(result.content.lines().any(|line| line == "f fixture.txt"));

    // The denied directory contains the Read target and intersects the List scope.
    let mut denied = config.clone();
    Arc::make_mut(&mut denied.value)["permission"]["paths"]["read"] =
        json!({"deny":["{workspace}/.ssh"]});
    assert_path_denial(
        &fixture,
        &bound,
        &denied,
        &call("read-denied", "Read", Some(note_path)),
        RESOLVED_DENIAL,
    ).await;
    assert_path_denial(
        &fixture,
        &bound,
        &denied,
        &call("list-denied", "List", None),
        SCAN_DENIAL,
    ).await;
}

// @scenario permission-rule-shapes@a91f23f3c938f590
// @scenario agent-credential-directory-reads@341ac0bf55b9ec29
#[tokio::test]
async fn copy_file_follows_explicit_source_and_target_denies() {
    let fixture = Fixture::start(WriteReply::Known).await;
    let mut config = fixture.config(&["CopyFile"]);
    Arc::make_mut(&mut config.value)["workspaces"]["list"] = json!([
        {"id":"selected", "device":"ref", "path":"/workspace"},
        {"id":"origin", "device":"ref", "path":"/workspace"},
    ]);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);

    let copy = copy_call("copy-allowed", "hello.txt", "copied.txt");
    let ToolAuthorization::Allow { basis, .. } = bound.prepare(&config, &copy).await.unwrap()
    else {
        panic!("the request allows reading the source and writing the target")
    };
    assert_eq!(basis["resolved_paths"]["source"]["resolved_path"], "/workspace/hello.txt");
    assert_eq!(basis["resolved_paths"]["target"]["resolved_path"], "/workspace/copied.txt");
    let ToolCompletion::WithFileChange { result, .. } = bound.execute(&config, &copy).await else {
        panic!("a completed copy declares its file change")
    };
    assert_eq!(result.outcome, ToolStatus::Completed, "{}", result.content);
    assert!(result.content.starts_with("copied "), "{}", result.content);
    assert_eq!(fs::read_to_string(fixture.disk.path().join("copied.txt")).unwrap(), "é中\n");

    let mut source_denied = config.clone();
    Arc::make_mut(&mut source_denied.value)["permission"]["paths"]["read"] =
        json!({"deny":["{workspace}/hello.txt"]});
    assert_path_denial(
        &fixture,
        &bound,
        &source_denied,
        &copy_call("copy-read-denied", "hello.txt", "again.txt"),
        SOURCE_DENIAL,
    ).await;
    assert!(!fixture.disk.path().join("again.txt").exists());

    let mut target_denied = config.clone();
    Arc::make_mut(&mut target_denied.value)["permission"]["paths"]["write"]["deny"] =
        json!(["{workspace}/blocked.txt"]);
    assert_path_denial(
        &fixture,
        &bound,
        &target_denied,
        &copy_call("copy-write-denied", "hello.txt", "blocked.txt"),
        RESOLVED_DENIAL,
    ).await;
    assert!(!fixture.disk.path().join("blocked.txt").exists());
}

// @scenario execution-outcome-edges@e2b51916ca5de7d8
#[tokio::test]
async fn write_requires_bound_plan_and_never_replays_an_unknown_publication() {
    for reply in [
        WriteReply::Known,
        WriteReply::Disconnect,
        WriteReply::MissingCertainty,
        WriteReply::KnownFailure,
    ] {
        let fixture = Fixture::start(reply).await;
        let config = fixture.config(&["Write"]);
        let tools = DeviceTools::new().unwrap();
        let (opener, authority) = (Opener::default(), Authority::current());
        let tools = tools.bind_opener("product", "session", "agent", &opener, &authority);
        assert!(tools.declarations(&config).unwrap()[0].side_effect);
        let call = call("write", "Write", Some("published.txt"));
        assert!(matches!(
            tools.prepare(&config, &call).await.unwrap(),
            ToolAuthorization::Allow { .. }
        ));
        let completion = tools.execute(&config, &call).await;
        match reply {
            WriteReply::Known => assert_eq!(
                message(completion, ToolStatus::Completed).content,
                "written"
            ),
            WriteReply::Disconnect | WriteReply::MissingCertainty => {
                assert!(matches!(completion, ToolCompletion::Unknown))
            }
            WriteReply::KnownFailure => {
                let failed = message(completion, ToolStatus::Failed);
                assert!(!failed.content.contains(TOKEN));
                assert_eq!(
                    failed.metadata["code"],
                    Arg::String("PERMISSION_DENIED".into())
                );
            }
        }
        let file = fixture.disk.path().join("published.txt");
        if matches!(reply, WriteReply::KnownFailure) {
            assert!(!file.exists());
        } else {
            assert_eq!(fs::read_to_string(file).unwrap(), "fixture write");
        }
        message(tools.execute(&config, &call).await, ToolStatus::Denied);
        assert_eq!(
            fixture.operations(),
            [
                "identity",
                "capabilities",
                "file.stat",
                "file.stat",
                // The write shape reads the target's previous content before
                // publishing (TL-16); the fixture target does not exist, so no
                // body read follows.
                "file.stat",
                "file.write"
            ]
        );
    }
}

#[tokio::test]
async fn a_persisted_source_authorizes_http_and_a_key_rotation_closes_the_prepared_dispatch() {
    use anywhere_engine_store::{
        providers::sqlite::SqliteProvider,
        store::{
            CreateSessionWithBackground, CreationBackground,
            ConfigProvenanceScope, ConfigProvenanceStore, LeaseStore, NewSession,
            ScheduledAdmissionStore,
            PreparedUserMessage, ProductSource, RunIntakeStore, SessionAdmission,
        },
    };
    use rusqlite::Connection;

    const PRODUCT: ProductSource<'static> = ProductSource {
        product_id: "product",
        product_auth_version: 7,
        product_key_version: 3,
        expires_at: f64::MAX,
    };
    const AGENT: &str = "agent";

    struct DurableAuthority<'a> {
        store: &'a SqliteProvider,
        session_id: &'a str,
        lookups: AtomicUsize,
    }
    impl DeviceAuthority for DurableAuthority<'_> {
        fn authorize<'a>(
            &'a self,
            config: &'a EffectiveConfig,
        ) -> PortFuture<'a, Option<DevicePrincipal>> {
            self.lookups.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                let source = self
                    .store
                    .config_provenance(ConfigProvenanceScope {
                        session_id: self.session_id,
                        agent_id: AGENT,
                        product_id: PRODUCT.product_id,
                        config_seq: config.source_seq,
                    })
                    .await
                    .unwrap()?;
                Some(DevicePrincipal {
                    product_id: source.product_id,
                    product_auth_version: source.product_auth_version,
                    product_key_version: source.product_key_version,
                })
            })
        }
    }

    let data = tempfile::tempdir().unwrap();
    let database = data.path().join("source.db");
    let store = SqliteProvider::open(&database, NonZeroU16::MIN)
        .await
        .unwrap();
    let db = Connection::open(&database).unwrap();
    db.execute("INSERT INTO products (id, name, public_key_pem, created_at, product_auth_version, product_key_version)
        VALUES ('product', 'fixture', 'synthetic-public-material', '2030-01-01T00:00:00Z', 7, 3)", []).unwrap();
    let SessionAdmission::Created(session) = store
        .create_session_current(
            NewSession {
                product: PRODUCT,
                request_id: "fixture-session",
                main_agent_id: AGENT,
                metadata: None,
            },
            CreationBackground::default(),
        )
        .await
        .unwrap()
    else {
        panic!("new fixture session expected")
    };
    let fixture = Fixture::for_session(WriteReply::Known, &session).await;
    let config = fixture.config(&["Read", "Write"]);
    store
        .submit_pending_message(PreparedUserMessage {
            product: PRODUCT,
            session_id: &session,
            agent_id: AGENT,
            request_id: "durable-input",
            body: "fixture input",
            title: None,
            config: &pending_config(&config.value),
            metadata: None,
        })
        .await
        .unwrap();
    let lease = store
        .acquire_lease(&session, AGENT, "fixture-holder")
        .await
        .unwrap()
        .unwrap()
        .token;
    let opened = store
        .open_run(&session, AGENT, "fixture-run", &lease)
        .await
        .unwrap()
        .unwrap();
    let config = EffectiveConfig {
        source_seq: NonZeroU64::new(opened.snapshot.config_seq).unwrap(),
        value: opened.snapshot.config.into(),
    };
    let tools = DeviceTools::new().unwrap();
    let opener = Opener::default();
    let authority = DurableAuthority {
        store: &store,
        session_id: &session,
        lookups: AtomicUsize::default(),
    };
    let tools = tools.bind_opener(PRODUCT.product_id, &session, AGENT, &opener, &authority);

    assert_eq!(tools.declarations(&config).unwrap().iter().map(|tool| tool.name.as_str()).collect::<Vec<_>>(), ["Read", "Write", "Edit"]);
    assert_eq!(authority.lookups.load(Ordering::Relaxed), 0);
    let read = call("checkpoint", "Read", Some("hello.txt"));
    let wrong_seq = EffectiveConfig {
        source_seq: NonZeroU64::new(config.source_seq.get() + 1).unwrap(),
        value: config.value.clone(),
    };
    assert!(matches!(
        tools.prepare(&wrong_seq, &read).await.unwrap(),
        ToolAuthorization::Deny { .. }
    ));
    assert!(fixture.operations().is_empty());
    assert!(matches!(
        tools.prepare(&config, &read).await.unwrap(),
        ToolAuthorization::Allow { .. }
    ));
    assert_eq!(
        message(tools.execute(&config, &read).await, ToolStatus::Completed).content,
        "é中\n"
    );

    let write = call("withdrawn", "Write", Some("withdrawn.txt"));
    assert!(matches!(
        tools.prepare(&config, &write).await.unwrap(),
        ToolAuthorization::Allow { .. }
    ));
    let before_revoke = fixture.operations();
    db.execute(
        "UPDATE products SET product_key_version = 4 WHERE id = 'product'",
        [],
    )
    .unwrap();
    let denial = message(tools.execute(&config, &write).await, ToolStatus::Denied);
    assert!(denial.content.contains("authorization"));
    assert_eq!(fixture.operations(), before_revoke);
    assert!(!fixture.disk.path().join("withdrawn.txt").exists());
    assert!(matches!(
        tools.prepare(&config, &read).await.unwrap(),
        ToolAuthorization::Deny { .. }
    ));
    assert_eq!(authority.lookups.load(Ordering::Relaxed), 6);
    assert_eq!(fixture.operations(), before_revoke);
    assert_eq!(opener.0.load(Ordering::Relaxed), 2);
}

// @scenario execution-outcome-edges@e2b51916ca5de7d8
#[tokio::test]
async fn attachments_use_the_named_device_and_verify_every_http_page() {
    let fixture = Fixture::start(WriteReply::Known).await;
    let mut config = fixture.config(&["List"]);
    Arc::make_mut(&mut config.value).remove("workspaces");
    let media = fixture.disk.path().join("media");
    fs::create_dir(&media).unwrap();
    let bytes: Vec<_> = (0..(2 * 256 * 1024 + 7))
        .map(|index| (index % 251) as u8)
        .collect();
    fs::write(media.join("large.png"), &bytes).unwrap();
    fs::write(media.join("invalid.png"), &bytes).unwrap();
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), Authority::current());
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let run = RunIdentity {
        product_id: "product".to_owned(),
        session_id: "session".into(),
        agent_id: "agent".into(),
        run_id: "attachment-run".into(),
    };
    let mut attachment = Attachment {
        uri: None,
        device_id: "ref".into(),
        path: "/device-root/media/large.png".into(),
        mime_type: "image/png".into(),
        filename: "fixture.png".into(),
        size: bytes.len() as u64,
        ..Attachment::default()
    };
    let size = bytes.len();
    assert!(
        bound
            .read_attachment(&run, &config, &attachment, size - 1)
            .await
            .is_none()
    );
    attachment.device_id = "ref-suffix".into();
    assert!(
        bound
            .read_attachment(&run, &config, &attachment, size)
            .await
            .is_none()
    );
    assert!(fixture.operations().is_empty());

    attachment.device_id = "ref".into();
    assert_eq!(
        bound
            .read_attachment(&run, &config, &attachment, size)
            .await
            .as_deref(),
        Some(bytes.as_slice())
    );
    assert_eq!(authority.1.load(Ordering::Relaxed), 2);
    assert_eq!(
        fixture.operations(),
        [
            "identity",
            "capabilities",
            "file.stat",
            "file.stat",
            "file.read",
            "file.read",
            "file.read",
            "file.stat"
        ]
    );

    attachment.path = "/device-root/media/invalid.png".into();
    assert!(
        bound
            .read_attachment(&run, &config, &attachment, size)
            .await
            .is_none()
    );
    assert_eq!(
        fixture
            .operations()
            .iter()
            .filter(|op| *op == "file.read")
            .count(),
        5
    );
    attachment.path = "/device-root/media/alias.png".into();
    attachment.size = 0;
    assert!(
        bound
            .read_attachment(&run, &config, &attachment, size)
            .await
            .is_none()
    );
    assert_eq!(
        fixture
            .operations()
            .iter()
            .filter(|op| *op == "file.read")
            .count(),
        5
    );
}

#[tokio::test]
async fn attachment_rechecks_the_accepted_principal_before_reading_file_bytes() {
    struct RevokedOnRead(AtomicUsize);
    impl DeviceAuthority for RevokedOnRead {
        fn authorize<'a>(
            &'a self,
            _: &'a EffectiveConfig,
        ) -> PortFuture<'a, Option<DevicePrincipal>> {
            let before_revocation = self.0.fetch_add(1, Ordering::Relaxed) == 0;
            Box::pin(std::future::ready(before_revocation.then(|| {
                DevicePrincipal {
                    product_id: "product".into(),
                    product_auth_version: 7,
                    product_key_version: 3,
                }
            })))
        }
    }
    let fixture = Fixture::start(WriteReply::Known).await;
    let media = fixture.disk.path().join("media");
    fs::create_dir(&media).unwrap();
    fs::write(media.join("test.png"), b"test").unwrap();
    let config = fixture.config(&["Read"]);
    let tools = DeviceTools::new().unwrap();
    let (opener, authority) = (Opener::default(), RevokedOnRead(AtomicUsize::default()));
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let run = RunIdentity {
        product_id: "product".to_owned(),
        session_id: "session".into(),
        agent_id: "agent".into(),
        run_id: "attachment-run".into(),
    };
    let attachment = Attachment {
        uri: None,
        device_id: "ref".into(),
        path: "/device-root/media/test.png".into(),
        mime_type: "image/png".into(),
        filename: "test.png".into(),
        size: 4,
        ..Attachment::default()
    };
    assert!(
        bound
            .read_attachment(&run, &config, &attachment, 16)
            .await
            .is_none()
    );
    assert_eq!(authority.0.load(Ordering::Relaxed), 2);
    assert_eq!(
        fixture.operations(),
        ["identity", "capabilities", "file.stat", "file.stat"]
    );
}

// @scenario http-device-loop-progress@627aef6a18f9ca9f
#[tokio::test]
async fn immutable_archives_verify_conflicts_and_never_repeat_an_uncertain_write() {
    let opener = Opener::default();
    let authority = Authority::current();
    let tools = DeviceTools::new().unwrap();
    let bound = tools.bind_opener("product", "session", "agent", &opener, &authority);
    let key = "a".repeat(64);
    let relative = format!("sessions/session/compaction/{key}.md");
    let bytes = b"# Compaction archive\n\n## User\n\nfixture\n";

    let fixture = Fixture::start(WriteReply::Known).await;
    let config = fixture.config(&[]);
    let archive = bound
        .archive_compaction(&config, &key, bytes)
        .await
        .unwrap();
    assert_eq!(archive.device_id, "ref");
    assert_eq!(archive.path, format!("/device-root/{relative}"));
    let path = fixture.disk.path().join(&relative);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    let other = tools.bind_opener("product", "other-session", "agent", &opener, &authority);
    let other_fixture =
        Fixture::with_disk(WriteReply::Known, "other-session", fixture.disk.clone()).await;
    let other_config = other_fixture.config(&[]);
    let other_bytes = b"# Compaction archive\n\n## User\n\nother session\n";
    let other_archive = other
        .archive_compaction(&other_config, &key, other_bytes)
        .await
        .unwrap();
    let other_relative = format!("sessions/other-session/compaction/{key}.md");
    assert_eq!(other_archive.path, format!("/device-root/{other_relative}"));
    assert_eq!(fs::read(fixture.disk.path().join(other_relative)).unwrap(), other_bytes);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_eq!(
        bound
            .archive_compaction(&config, &key, bytes)
            .await
            .unwrap(),
        archive
    );
    assert!(
        fixture
            .operations()
            .iter()
            .any(|operation| operation == "file.read")
    );
    let different = vec![b'x'; bytes.len()];
    fs::write(&path, &different).unwrap();
    assert!(
        bound
            .archive_compaction(&config, &key, bytes)
            .await
            .is_err()
    );
    assert_eq!(fs::read(path).unwrap(), different);

    let dropped = Fixture::start(WriteReply::Disconnect).await;
    let config = dropped.config(&[]);
    let error = bound
        .archive_compaction(&config, &key, bytes)
        .await
        .unwrap_err();
    assert!(error.contains("RESULT_UNKNOWN"));
    assert_eq!(fs::read(dropped.disk.path().join(relative)).unwrap(), bytes);
    assert_eq!(
        dropped.operations(),
        ["identity", "capabilities", "file.stat", "file.write"]
    );
}

#[test]
fn the_fingerprint_matches_the_device_implementation() {
    let authorization = json!({"stage":"device_dispatch","transport":"http",
        "auth_context":{"kind":"agent_session","product_id":"product","product_auth_version":"7",
        "product_key_version":"3","session_id":"session","agent_id":"agent"},
        "device_auth":{"scheme":"bearer","credential":"fixture-only"}});
    // DV-29. The two pinned values are what the Device implementation computes for these same
    // requests (device-executor `fingerprint.rs`): Engine and Device must agree byte for byte.
    // Independently re-derived for protocol 2 by the Device's own projection (device-protocol
    // `fingerprintProjection` + `canonicalJson`, an RFC 8785 implementation): the `file.read`
    // value below is what that implementation returns for this exact request.
    let request = json!({"protocol_version":crate::device_contract::PROTOCOL_VERSION,"device_id":"test-device","runtime_instance_id":"test-instance",
        "request_id":"req-ä","operation":"file.read","params":{"root":"/fixture","path":"/fixture/中.txt",
        "offset":3,"length":9007199254740991_u64},"admission_clock_id":"clock-1","admission_sample_id":"sample-1",
        "admission_deadline_at":DEADLINE,"authorization":authorization});
    assert_eq!(
        http::fingerprint(&request).as_deref(),
        Some("b6939d4e0b5a9877f99b3976ec09823ce60260f770b5f53de3e2c7c9d32a8b41")
    );
    let mut capabilities = json!({"protocol_version":crate::device_contract::PROTOCOL_VERSION,"device_id":"test-device","request_id":"cap-1",
        "operation":"capabilities","params":{},"authorization":authorization});
    let expected = Some("856bc20ad1499c1e805ff3ec0ad1e9fe844045fc6ef2a2b19f0b04b39a40b233");
    assert_eq!(http::fingerprint(&capabilities).as_deref(), expected);
    capabilities["authorization"]["auth_context"]["product_auth_version"] = json!("8");
    capabilities["authorization"]["auth_context"]["product_key_version"] = json!("4");
    assert_eq!(http::fingerprint(&capabilities).as_deref(), expected);
}

use pending_fixture_config::pending_config;

#[path = "../../../engine-runtime/tests/support/pending_fixture_config.rs"]
mod pending_fixture_config;
