//! DV-29 on the private channel: the fingerprint a yield relies on must be the
//! digest of the frame that was sent — the same params, the same five-key
//! identity, the three admission clocks null.

use serde_json::json;

use super::{fixture_identity as identity, *};

fn runtime() -> Arc<LocalRuntime> {
    let (requests, _) = mpsc::unbounded_channel();
    let (observations, _) = mpsc::unbounded_channel();
    let (stop, _) = watch::channel(false);
    let (exec_stop, _) = watch::channel(false);
    Arc::new(LocalRuntime {
        device_id: Arc::from("engine-local-fixture"),
        directories: Default::default(),
        runtime_instance_id: Arc::from("runtime-fixture"),
        os: DeviceOs::Posix,
        runtime_version: String::new(),
        arch: String::new(),
        sandbox: String::new(),
        sandbox_reason: String::new(),
        shell: None,
        shell_syntax: None,
        allow_unsandboxed: false,
        file_stat_hash: false,
        file_create_new: false,
        file_append: false,
        max_frame_bytes: 1024 * 1024,
        max_file_bytes: 1024,
        max_file_write_bytes: 1024,
        scope: OnceLock::from(
            HostScope::new(
                &crate::config::LocalRuntimeSettings {
                    operations: vec![],
                    profile_dir: PathBuf::from("/fixture"),
                    // This fixture never starts a Device process, so the host-named executable is never read.
                    device_executable: PathBuf::from("/fixture/not-started-by-this-fixture"),

                    read_roots: vec![],
                    write_roots: vec![],
                    deny_roots: vec![],
                    allow_unsandboxed: false,
                },
                DeviceOs::Posix,
            )
            .unwrap(),
        ),
        live: Arc::new(AtomicBool::new(true)),
        requests,
        observations,
        exec_control: Arc::new(ExecControl {
            input: Arc::new(Mutex::new(DeviceInput(None))),
            routes: Arc::new(Router::default()),
            stop: exec_stop,
            sent: std::sync::Mutex::new(HashMap::new()),
        }),
        stop,
        task: Mutex::new(None),
    })
}

/// The three admission clocks are constant `null` and the identity is the same
/// five-key projection the frame carries.
#[test]
fn the_local_projection_has_three_null_clocks_and_the_five_key_identity() {
    let runtime = runtime();
    let identity = identity("product-a", "session-a", "agent-a");
    let params: Map<String, Value> = json!({
        "root":"/", "cwd":"/", "command":"true", "timeout_ms":1000,
        "max_output_bytes":1024, "background_on_budget":true,
        "policy":{"apply_sandbox":false,"outside_sandbox":false},
        "note":"fixture", "output_observation_key":"b".repeat(64),
    })
    .as_object()
    .unwrap()
    .clone();

    let fingerprint =
        local_fingerprint(&runtime, "exec-1", "exec", &params, &identity).expect("a digest");

    let projection = json!({
        "protocol_version": PROTOCOL_VERSION,
        "runtime_instance_id": "runtime-fixture",
        "request_id": "exec-1",
        "operation": "exec",
        "params": params,
        "admission_clock_id": Value::Null,
        "admission_sample_id": Value::Null,
        "admission_deadline_at": Value::Null,
        "auth_identity": identity.projection(),
    });
    let expected = format!(
        "{:x}",
        Sha256::digest(serde_json_canonicalizer::to_vec(&projection).unwrap())
    );
    assert_eq!(fingerprint, expected);

    let object = projection.as_object().unwrap();
    for key in ["admission_clock_id", "admission_sample_id", "admission_deadline_at"] {
        assert!(object[key].is_null(), "{key} is null on the private channel");
    }
    assert_eq!(object.len(), 9, "exactly the nine private DV-29 keys");
    assert!(!object.contains_key("device_id"));
}

/// The digest tracks the params, so a different observation key is a different
/// exec — the concrete failure a pre-mutation copy would cause.
#[test]
fn the_fingerprint_tracks_the_params_including_the_observation_key() {
    let runtime = runtime();
    let identity = identity("product-a", "session-a", "agent-a");
    let base: Map<String, Value> = json!({
        "root":"/", "command":"true", "output_observation_key":"a".repeat(64),
    })
    .as_object()
    .unwrap()
    .clone();
    let mut other = base.clone();
    other.insert("output_observation_key".into(), json!("c".repeat(64)));

    let first = local_fingerprint(&runtime, "exec-1", "exec", &base, &identity).unwrap();
    let second = local_fingerprint(&runtime, "exec-1", "exec", &other, &identity).unwrap();
    assert_ne!(first, second);
}

/// The five identity keys are the only identity input.
#[test]
fn the_fingerprint_is_scoped_by_the_five_key_identity() {
    let runtime = runtime();
    let first = identity("product-a", "session-a", "agent-a");
    let second = identity("product-a", "session-b", "agent-a");
    let params: Map<String, Value> = json!({"root":"/", "command":"true"})
        .as_object()
        .unwrap()
        .clone();
    assert_ne!(
        local_fingerprint(&runtime, "exec-1", "exec", &params, &first).unwrap(),
        local_fingerprint(&runtime, "exec-1", "exec", &params, &second).unwrap(),
    );
}