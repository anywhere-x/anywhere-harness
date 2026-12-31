//! The Engine runs only the Device executable the host named, never the one beside itself.
//!
//! The Engine executable is copied into a directory of its own, and a regular
//! executable file named `anywhere-device` is put beside it. That file is a
//! decoy: if anything ever runs it, it appends a line to a marker file, so
//! "the Engine did not fall back to the file beside it" is read off disk rather
//! than inferred from the absence of a message. The real Device binary of this
//! build is copied somewhere else under another name, and the host names that
//! path as `server.local_runtime.device_executable`.
//!
//! Two moments are told apart. A relative path and a missing key are refused
//! while the configuration is loaded, before anything is started and without
//! looking at the disk. A path that does not exist, a directory and a symbolic
//! link pass that string-level check and are refused when the local device is
//! about to start; the Engine has started by then, and it exits with a failure.

#[path = "engine_fixture_support/transport_key.rs"]
mod fixture_transport_key;
#[path = "engine_fixture_support/device_binary.rs"]
mod fixture_device_binary;
#[path = "engine_fixture_support/environment.rs"]
#[allow(dead_code)]
mod fixture_environment;

use std::{
    fs,
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::{Client, StatusCode};
use rsa::{
    RsaPrivateKey,
    pkcs1v15::SigningKey,
    pkcs8::DecodePrivateKey,
    signature::{SignatureEncoding, Signer},
};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, Command},
    time::timeout,
};

const BUDGET: Duration = Duration::from_secs(60);
const PRODUCT: &str = "fixture-device-executable";
const READY_LINE: &str = "Engine started: ";
const FAILED_LINE: &str = "Engine failed: ";
const KEY: &str = "server.local_runtime.device_executable";

fn executable_name(stem: &str) -> String {
    format!("{stem}{}", std::env::consts::EXE_SUFFIX)
}

/// One Engine directory with the decoy beside the Engine, and the real Device
/// somewhere else.
struct Layout {
    _temp: tempfile::TempDir,
    root: PathBuf,
    engine: PathBuf,
    /// Written by the decoy if, and only if, the decoy is ever run.
    decoy_marker: PathBuf,
    /// This build's real Device binary, copied elsewhere under another name.
    device: PathBuf,
}

impl Layout {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        // On Windows the root keeps ordinary drive spelling: a verbatim `\\?\` root handed to the
        // Device is one PowerShell cannot enter, and the local Device never becomes ready there.
        let root = fixture_environment::fixture_root(temp.path());
        let engine_directory = root.join("engine-alone");
        fs::create_dir(&engine_directory).unwrap();
        let engine = engine_directory.join(executable_name("anywhere-engine"));
        fs::copy(env!("CARGO_BIN_EXE_anywhere-engine"), &engine).unwrap();
        let elsewhere = root.join("somewhere-else");
        fs::create_dir(&elsewhere).unwrap();
        // Another name on purpose: a file name is not an identity.
        let device = elsewhere.join(executable_name("the-device-the-host-named"));
        fs::copy(fixture_device_binary::device_binary(), &device).unwrap();
        let decoy_marker = root.join("decoy-was-run");
        let layout = Self {
            _temp: temp,
            root,
            engine,
            decoy_marker,
            device,
        };
        layout.write_decoy();
        layout
    }

    fn decoy(&self) -> PathBuf {
        self.engine.with_file_name(executable_name("anywhere-device"))
    }

    /// A regular executable file named `anywhere-device` beside the Engine. It
    /// records every start and exits at once, so it would pair with nothing.
    fn write_decoy(&self) {
        let decoy = self.decoy();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::write(
                &decoy,
                format!(
                    "#!/bin/sh\nprintf 'run with: %s\\n' \"$*\" >> '{}'\nexit 0\n",
                    self.decoy_marker.display()
                ),
            )
            .unwrap();
            fs::set_permissions(&decoy, fs::Permissions::from_mode(0o755)).unwrap();
        }
        #[cfg(windows)]
        fs::write(&decoy, b"@echo off\r\n").unwrap();
        let entry = fs::symlink_metadata(&decoy).unwrap();
        assert!(
            entry.is_file() && !entry.file_type().is_symlink(),
            "the decoy must be a regular file the old lookup would have accepted"
        );
    }

    /// The declaration the host writes. `device_executable` is what the host
    /// names, or `None` to leave the key out altogether.
    fn declaration(&self, device_executable: Option<Value>) -> Value {
        let mut local_runtime = json!({"profile_dir": self.root.join("runtime-profile"), "scope": {
            "operations": ["file.stat", "file.read"],
            "read_roots": [self.root], "write_roots": [], "deny_roots": [],
            "allow_unsandboxed": false,
        }});
        if let Some(value) = device_executable {
            local_runtime["device_executable"] = value;
        }
        json!({
            "server": {
                "deployment_mode": "single", "host": "127.0.0.1", "port": 0,
                "transport_key": fixture_transport_key::TRANSPORT_KEY_PEM,
                "local_devices": "allow",
                "local_runtime": local_runtime,
            },
            "components": {
                "store": {"type": "sqlite", "config": {"path": self.root.join("engine.db")}},
                "message_bus": {"type": "in_process"},
            },
            "auth": {"allow_product_registration": true},
        })
    }

    /// Start the Engine from its own directory with the given declaration.
    fn launch(&self, declaration: Value, name: &str) -> Launch {
        let config = self.root.join(format!("engine-{name}.json"));
        fs::write(&config, declaration.to_string()).unwrap();
        let mut command = Command::new(&self.engine);
        command.env_clear();
        #[cfg(target_os = "windows")]
        {
            command.env("SystemRoot", std::env::var_os("SystemRoot").unwrap());
            command.env("TEMP", &self.root).env("TMP", &self.root).env("USERPROFILE", &self.root);
        }
        #[cfg(not(target_os = "windows"))]
        command.env("HOME", &self.root);
        let child = command
            .current_dir(&self.root)
            .arg("--config")
            .arg(&config)
            .arg("--parent-control")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("start the fixture Engine");
        // The control channel stays open while the Engine runs: an EOF on it
        // is a shutdown request, and would end the Engine before it started.
        let mut child = child;
        let control = child.stdin.take();
        Launch { child, control, name: name.to_owned() }
    }

    fn assert_decoy_was_not_run(&self, moment: &str) {
        assert!(
            !self.decoy_marker.exists(),
            "{moment}: the anywhere-device beside the Engine was run: {}",
            fs::read_to_string(&self.decoy_marker).unwrap_or_default()
        );
    }

    fn assert_no_device_process_is_left(&self, moment: &str) {
        for path in [self.decoy(), self.device.clone()] {
            assert!(
                !process_runs(&path),
                "{moment}: a Local Device process is still running from {}",
                path.display()
            );
        }
    }
}

struct Launch {
    child: Child,
    control: Option<ChildStdin>,
    name: String,
}

impl Launch {
    /// Let the Engine run to its own exit, keeping the control channel open
    /// until it has, and collect everything it wrote.
    async fn exit_by_itself(mut self) -> Exit {
        let stdout = self.child.stdout.take().unwrap();
        let stderr = self.child.stderr.take().unwrap();
        // Both pipes are drained for as long as the Engine lives: an undrained
        // pipe would block it once its buffer filled.
        let out = tokio::spawn(async move {
            let mut text = String::new();
            BufReader::new(stdout).read_to_string(&mut text).await.unwrap();
            text
        });
        let err = tokio::spawn(async move {
            let mut text = String::new();
            BufReader::new(stderr).read_to_string(&mut text).await.unwrap();
            text
        });
        let status = timeout(BUDGET, self.child.wait())
            .await
            .unwrap_or_else(|_| panic!("{}: the Engine did not exit by itself within the budget", self.name))
            .expect("the fixture Engine cannot be waited for");
        // The Engine has exited; releasing the control channel now is harmless.
        drop(self.control.take());
        Exit {
            code: status.code(),
            stdout: out.await.unwrap(),
            stderr: err.await.unwrap(),
        }
    }
}

struct Exit {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

/// Whether a process runs from exactly `executable`. POSIX reads the command lines; Windows has no
/// `ps`, so the system PowerShell lists the image path of every process of that name, which is the
/// file the Engine was told to run and not a name it could share with another.
#[cfg(not(windows))]
fn process_runs(executable: &Path) -> bool {
    let Ok(listing) = std::process::Command::new("ps").args(["-axo", "command="]).output() else {
        return false;
    };
    let listing = String::from_utf8_lossy(&listing.stdout);
    let executable = executable.as_os_str().to_string_lossy().to_string();
    listing.lines().any(|line| line.trim_start().starts_with(&executable))
}

#[cfg(windows)]
fn process_runs(executable: &Path) -> bool {
    let Some(name) = executable.file_stem().and_then(|stem| stem.to_str()) else {
        return false;
    };
    let powershell = Path::new(&std::env::var_os("SystemRoot").unwrap_or_default())
        .join("System32").join("WindowsPowerShell").join("v1.0").join("powershell.exe");
    let script = format!("Get-Process -Name '{name}' -ErrorAction SilentlyContinue | ForEach-Object {{ $_.Path }}");
    let Ok(listing) = std::process::Command::new(powershell)
        .args(["-NoLogo", "-NoProfile", "-NonInteractive", "-Command", &script])
        .output()
    else {
        return false;
    };
    let executable = executable.as_os_str().to_string_lossy().to_string();
    String::from_utf8_lossy(&listing.stdout)
        .lines()
        .any(|line| line.trim().eq_ignore_ascii_case(&executable))
}

/// One refused start, checked the way the story states it: the Engine never
/// became ready, its report names the path the host gave and says what was
/// wrong with it, the report never offers the file beside the Engine, that
/// file was never run, and no Local Device process is left behind.
async fn assert_refused(layout: &Layout, step: &str, declaration: Value, said: &[&str]) -> String {
    let launch = layout.launch(declaration, step);
    let exit = launch.exit_by_itself().await;
    assert_ne!(exit.code, Some(0), "{step}: the Engine must exit with a failure; stderr was {:?}", exit.stderr);
    assert_ne!(exit.code, None, "{step}: the Engine must exit with a status; stderr was {:?}", exit.stderr);
    assert!(
        !exit.stdout.lines().any(|line| line.starts_with(READY_LINE)),
        "{step}: the Engine became ready; stdout was {:?}",
        exit.stdout
    );
    let report = exit
        .stderr
        .lines()
        .filter(|line| line.starts_with(FAILED_LINE))
        .collect::<Vec<_>>();
    assert_eq!(report.len(), 1, "{step}: exactly one `{FAILED_LINE}` report; stderr was {:?}", exit.stderr);
    let report = report[0].to_owned();
    for text in said {
        assert!(report.contains(text), "{step}: the report must say {text:?}: {report}");
    }
    let decoy = layout.decoy().display().to_string();
    assert!(
        !report.contains(&decoy),
        "{step}: the report must not present the file beside the Engine as a substitute: {report}"
    );
    layout.assert_decoy_was_not_run(step);
    layout.assert_no_device_process_is_left(step);
    report
}

fn jwt(key: &SigningKey<Sha256>) -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    let head = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let body = URL_SAFE_NO_PAD.encode(
        json!({"iss": PRODUCT, "aud": "anywhere-engine", "iat": now, "exp": now + 120,
            "product_auth_version": "1", "product_key_version": "1"})
        .to_string(),
    );
    let payload = format!("{head}.{body}");
    format!("{payload}.{}", URL_SAFE_NO_PAD.encode(key.sign(payload.as_bytes()).to_bytes()))
}

// @scenario engine-local-device-executable-rejected@70a9ff8fee4cc27c
#[tokio::test]
async fn the_engine_runs_only_the_device_executable_the_host_named() {
    let layout = Layout::new();
    let device_file = layout.decoy();

    // 1. A path relative to the host working directory. The configuration is
    //    refused as it is loaded, and the report names the key. The refusal is
    //    about the string alone: this spelling resolves, from the Engine's
    //    working directory, to the very file beside the Engine, and that file
    //    is neither looked at nor run.
    let relative = Path::new("engine-alone").join(executable_name("anywhere-device"));
    assert!(
        layout.root.join(&relative) == device_file && device_file.is_file(),
        "the relative spelling must name the decoy on disk"
    );
    let relative_report = assert_refused(
        &layout,
        "a relative path",
        layout.declaration(Some(json!(relative))),
        // The loader's own sentence for any path setting that is not absolute,
        // the one `profile_dir` gets too.
        &[KEY, "expected an absolute path"],
    )
    .await;

    // 2. The key omitted altogether: the report names the key and says its
    //    value is missing, in a different sentence from a relative path.
    let missing_report = assert_refused(
        &layout,
        "the key omitted",
        layout.declaration(None),
        &[KEY, "nonempty string"],
    )
    .await;
    assert!(
        !missing_report.contains("absolute path") && !relative_report.contains("nonempty string"),
        "a missing key and a relative path must be told apart:\n{missing_report}\n{relative_report}"
    );
    // Neither lookup touched the disk: the file the relative spelling names
    // is still there, unrun, and nothing was created for the missing key.
    assert!(device_file.is_file());
    layout.assert_decoy_was_not_run("after the two refusals at configuration load");

    // 3. A path that does not exist. The configuration loads (its check is a
    //    string-level one); the local device start is what fails.
    let absent = layout.root.join("not-built").join(executable_name("anywhere-device"));
    assert!(!absent.exists());
    assert_refused(
        &layout,
        "a path that does not exist",
        layout.declaration(Some(json!(absent))),
        &[&absent.display().to_string(), "does not exist", "not a regular file"],
    )
    .await;

    // 4. A directory, carrying the expected name to show the name is not what
    //    is looked at.
    let directory = layout.root.join("a-directory").join(executable_name("anywhere-device"));
    fs::create_dir_all(&directory).unwrap();
    assert_refused(
        &layout,
        "a directory",
        layout.declaration(Some(json!(&directory))),
        &[&directory.display().to_string(), "is not a regular file"],
    )
    .await;

    // 5. A symbolic link to the real device executor. Its target is a good,
    //    executable Device that would pair; the refusal is because it is a link.
    #[cfg(unix)]
    {
        let link = layout.root.join("linked-device");
        std::os::unix::fs::symlink(&layout.device, &link).unwrap();
        assert!(
            fs::metadata(&link).unwrap().is_file(),
            "the link must resolve to a regular file, so the refusal is not about a broken link"
        );
        assert!(
            fs::symlink_metadata(&link).unwrap().file_type().is_symlink(),
            "the link must be a symbolic link"
        );
        assert_refused(
            &layout,
            "a symbolic link",
            layout.declaration(Some(json!(&link))),
            &[&link.display().to_string(), "is a symbolic link", "not a regular file"],
        )
        .await;
    }

    // In none of the five refused starts did the Engine become ready, and in
    // none of them was the `anywhere-device` beside the Engine run. Each start
    // said so above; this is the same fact read once more after all of them.
    layout.assert_decoy_was_not_run("after five refused starts");
    layout.assert_no_device_process_is_left("after five refused starts");

    // 6. The real device executable, from the path the host named.
    let fixture = "the local device read this through the Engine";
    fs::write(layout.root.join("read-me.txt"), fixture).unwrap();
    let mut launch = layout.launch(layout.declaration(Some(json!(&layout.device))), "the real device");
    let stdout = launch.child.stdout.take().unwrap();
    let stderr = launch.child.stderr.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let announcement = timeout(BUDGET, lines.next_line())
        .await
        .expect("the Engine did not announce within the budget")
        .expect("the Engine's stdout closed before it announced")
        .expect("the Engine wrote no announcement line");
    assert!(
        announcement.starts_with(READY_LINE),
        "with the real device the Engine must become ready; first line was {announcement:?}"
    );
    let base_url = announcement.trim_end().strip_prefix(READY_LINE).unwrap().to_owned();
    // The Engine has announced, so it is not blocked on an undrained pipe; the
    // stderr is drained in the background for as long as it runs.
    let drained = tokio::spawn(async move {
        let mut text = String::new();
        BufReader::new(stderr).read_to_string(&mut text).await.unwrap();
        text
    });
    let http = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .pool_max_idle_per_host(0)
        .timeout(BUDGET)
        .build()
        .unwrap();
    let registration = http
        .post(format!("{base_url}/v1/products"))
        .json(&json!({"name": "Isolated fixture", "product_id": PRODUCT}))
        .send()
        .await
        .unwrap();
    assert_eq!(registration.status(), StatusCode::OK);
    let registration: Value = registration.json().await.unwrap();
    let product_key = RsaPrivateKey::from_pkcs8_pem(registration["private_key_pem"].as_str().unwrap()).unwrap();
    let token = jwt(&SigningKey::<Sha256>::new(product_key));
    let identity = http
        .get(format!("{base_url}/v1/product-identity"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(identity.status(), StatusCode::OK);
    let identity: Value = identity.json().await.unwrap();
    // Paired: the Engine reports its local device as bound and available,
    // which it only does once the Ready frame's versions matched its own.
    assert_eq!(identity["local_devices"], json!({"allowed": true, "runtime_bound": true, "available": true}));
    let workspace = json!({"id": "fixture-space", "path": layout.root,
        "device": {"id": "fixture-device", "type": "local", "root": layout.root}});
    let read = http
        .post(format!("{base_url}/v1/devices/files/read"))
        .bearer_auth(&token)
        .json(&json!({
            "authorization_context_id": "fixture-device-executable",
            "workspace": workspace,
            "path": "read-me.txt",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(read.status(), StatusCode::OK);
    assert_eq!(read.text().await.unwrap(), fixture);
    // The paired process is the one the host named, and the file beside the
    // Engine took no part in it.
    assert!(
        process_runs(&layout.device),
        "the running Local Device must be the one the host named ({})",
        layout.device.display()
    );
    layout.assert_decoy_was_not_run("with the real device");
    // Stop the Engine through its control channel and confirm its exit.
    let mut control = launch.control.take().unwrap();
    timeout(BUDGET, control.write_all(b"shutdown\n"))
        .await
        .expect("the control channel did not accept the shutdown")
        .unwrap();
    drop(control);
    let status = timeout(BUDGET, launch.child.wait())
        .await
        .expect("the Engine did not stop within the budget")
        .unwrap();
    assert!(status.success(), "the Engine must stop cleanly; stderr was {:?}", drained.await.unwrap());
    layout.assert_no_device_process_is_left("after the Engine stopped");
}
