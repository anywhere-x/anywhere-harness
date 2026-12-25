//! The CA-bound upgrade authentication behind the real `anywhere-device`
//! HTTPS listener, and — on Linux — the `confirm-run` management subcommand
//! behind the real binary, the way a management transaction on a host with no
//! Node would run it.
//!
//! What is proven here, across a real process boundary:
//!
//! 1. **The anchor is ONE CA, bound by its fingerprint, from ONE read.**
//!    `Anchor::bind` admits exactly one certificate whose DER hashes to the
//!    caller's fingerprint, and the root store it builds holds that one DER
//!    and nothing else. A second block, a foreign CA, a bad fingerprint and
//!    an undecodable file are each refused.
//! 2. **A leaf signed by ANY OTHER CA is refused before a byte is written.**
//!    The bound anchor, not the system store and not "whatever was in the
//!    file", is what the handshake trusts.
//! 3. **The proof is the one the real Run listener gives**, over the bound
//!    anchor, with the bearer from the record spent only after the leaf is
//!    proved.
//! 4. **`confirm-run` (Linux): the real subcommand against a released-shape
//!    installation directory** — exit 0 and a proof line on success; 46 for
//!    a record, CA or device ID that is not the caller's; 60 for a Runtime
//!    that does not prove itself; 2 for a malformed line. The bearer never
//!    reaches stdout or stderr, and the installation is unchanged.
//!
//! The fixture uses Unix file modes and signals; the Device's HTTPS listener
//! is not built for other hosts.
#![cfg(any(target_os = "macos", target_os = "linux"))]

use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use anywhere_device_executor::http::active_leaf::{
    Refused,
    upgrade_auth::{Anchor, Bearer, Target},
};
use rustls::pki_types::{CertificateDer, pem::PemObject};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const DEVICE: &str = "confirm-run-fixture";
/// The released record's token shape: `dc1_` then 43 URL-safe base64 chars.
const TOKEN: &str = "dc1_synthetic-confirm-run-credential_0123456789";
// Pinned at compile time so the fixture can never drift off the released length.
const _: () = assert!(TOKEN.len() == 47);
/// The SAN on every leaf the fixture issues.
const LEAF_NAME: &str = "device.https.test";
/// The subcommand's exit statuses, used by the Linux-only cases below.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
const REFUSED: i32 = 46;
/// The released `authenticateUpgradeRuntime` failure.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
const UNPROVEN: i32 = 60;
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
const ARGUMENTS: i32 = 2;
/// A supervisor waits this long for a readiness line before giving up.
const READY_LIMIT: Duration = Duration::from_secs(20);
/// A supervisor waits this long for a SIGTERM exit before it kills.
const EXIT_LIMIT: Duration = Duration::from_secs(10);

fn device_binary() -> PathBuf {
    std::env::var_os("ANYWHERE_TEST_DEVICE_BIN").map_or_else(
        || PathBuf::from(env!("CARGO_BIN_EXE_anywhere-device")),
        |path| {
            let path = PathBuf::from(path);
            assert!(
                path.is_absolute(),
                "ANYWHERE_TEST_DEVICE_BIN must be absolute"
            );
            path
        },
    )
}

// ---------------------------------------------------------------------------
// Fixture: a private CA, the leaves it signs, and a listener that serves one
// ---------------------------------------------------------------------------

fn private_file(path: &Path, bytes: &[u8]) {
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

fn openssl(directory: &Path, arguments: &[&str]) {
    let output = Command::new("openssl")
        .args(arguments)
        .current_dir(directory)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .unwrap_or_else(|error| panic!("the test host must provide `openssl`: {error}"));
    assert!(
        output.status.success(),
        "ephemeral certificate generation failed: {}",
        output.status
    );
}

/// One private CA and the leaves it signs, in a private temporary directory.
/// A second `Authority` is the "foreign CA" case: its leaves verify against
/// its own root and against nothing else.
struct Authority {
    temp: tempfile::TempDir,
    pem: Vec<u8>,
    sha256: String,
}

impl Authority {
    fn new(label: &str) -> Self {
        let temp = tempfile::Builder::new()
            .prefix("device-confirm-run-sentinel-")
            .tempdir()
            .expect("a private temporary directory");
        let directory = fs::canonicalize(temp.path()).expect("the fixture directory exists");
        fs::write(
            directory.join("fixture.cnf"),
            "[req]\ndistinguished_name=dn\n[dn]\n\
             [ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n\
             subjectKeyIdentifier=hash\n\
             [leaf]\nbasicConstraints=critical,CA:FALSE\n\
             keyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n\
             subjectAltName=DNS:device.https.test,IP:127.0.0.1\n",
        )
        .unwrap();
        openssl(
            &directory,
            &[
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-sha256",
                "-days",
                "1",
                "-config",
                "fixture.cnf",
                "-extensions",
                "ca",
                "-subj",
                &format!("/CN=Device Confirm Run Fixture CA {label}"),
                "-keyout",
                "ca.key.pem",
                "-out",
                "ca.pem",
            ],
        );
        let pem = fs::read(directory.join("ca.pem")).unwrap();
        let der = CertificateDer::from_pem_slice(&pem).expect("the fixture CA is valid PEM");
        let sha256: [u8; 32] = Sha256::digest(der.as_ref()).into();
        Self {
            temp,
            pem,
            sha256: sha256.iter().map(|byte| format!("{byte:02x}")).collect(),
        }
    }

    fn root(&self) -> PathBuf {
        fs::canonicalize(self.temp.path()).expect("the fixture directory exists")
    }

    fn leaf(&self, tag: &str) -> Leaf {
        let directory = self.root();
        let work = directory.join(format!("leaf-{tag}"));
        fs::create_dir(&work).unwrap();
        fs::copy(directory.join("fixture.cnf"), work.join("fixture.cnf")).unwrap();
        openssl(
            &work,
            &[
                "req",
                "-new",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-config",
                "fixture.cnf",
                "-subj",
                "/CN=not-the-san.https.test",
                "-keyout",
                "leaf.key.pem",
                "-out",
                "leaf.csr.pem",
            ],
        );
        openssl(
            &work,
            &[
                "x509",
                "-req",
                "-in",
                "leaf.csr.pem",
                "-CA",
                "../ca.pem",
                "-CAkey",
                "../ca.key.pem",
                "-CAcreateserial",
                "-days",
                "1",
                "-sha256",
                "-extfile",
                "fixture.cnf",
                "-extensions",
                "leaf",
                "-out",
                "leaf.pem",
            ],
        );
        let certificate = fs::read(work.join("leaf.pem")).unwrap();
        let key = fs::read(work.join("leaf.key.pem")).unwrap();
        let der = CertificateDer::from_pem_slice(&certificate).expect("the leaf is valid PEM");
        let fingerprint: [u8; 32] = Sha256::digest(der.as_ref()).into();
        Leaf {
            certificate,
            key,
            fingerprint: fingerprint
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
        }
    }
}

struct Leaf {
    certificate: Vec<u8>,
    key: Vec<u8>,
    fingerprint: String,
}

impl Leaf {
    /// The installer's `tls.pem`: certificate then key.
    fn bundle(&self) -> Vec<u8> {
        [&self.certificate[..], &self.key[..]].concat()
    }
}

/// The Run profile the real installation gives its listener, so the Device
/// honestly reports `kind: "run"`. Approves no launch: `[]`.
fn run_profile(root: &Path) -> PathBuf {
    let path = root.join("run.profile");
    let work = root.join("work");
    fs::create_dir(&work).unwrap();
    private_file(
        &path,
        &serde_json::to_vec(&json!({
            "allow_unsandboxed": false, "stdio_cwd": work
        }))
        .unwrap(),
    );
    path
}

struct Device {
    child: Child,
    address: std::net::SocketAddr,
    stdout: Option<BufReader<std::process::ChildStdout>>,
    reaped: bool,
}

impl Device {
    /// Start the listener on a loopback port with `bundle` as its `tls.pem`
    /// and `device_id` as its identity, and wait for readiness.
    fn start(device_id: &str, bundle: &Path, credential: &Path, profile: Option<&Path>) -> Self {
        let mut command = Command::new(device_binary());
        command
            .arg("http")
            .arg("--listen")
            .arg("127.0.0.1:0")
            .arg("--device-id")
            .arg(device_id)
            .arg("--credential-sha256-file")
            .arg(credential)
            .arg("--tls-bundle-file")
            .arg(bundle);
        if let Some(profile) = profile {
            command.arg("--run-profile-file").arg(profile);
        }
        let mut child = command
            .env_clear()
            .current_dir(std::env::temp_dir())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the Device binary starts");
        let stdout = BufReader::new(child.stdout.take().expect("stdout is piped"));
        let mut device = Self {
            child,
            address: "127.0.0.1:0".parse().unwrap(),
            stdout: Some(stdout),
            reaped: false,
        };
        let line = device.readiness_line();
        let ready: Value = serde_json::from_str(&line)
            .unwrap_or_else(|_| panic!("the readiness line is one JSON object: {line:?}"));
        assert_eq!(ready["type"], "listening", "{ready}");
        device.address = ready["address"]
            .as_str()
            .expect("a bound address")
            .parse()
            .expect("an IP:PORT address");
        device
    }

    fn readiness_line(&mut self) -> String {
        let mut stdout = self.stdout.take().expect("stdout is still open");
        let (send, receive) = std::sync::mpsc::channel::<(std::io::Result<usize>, String)>();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut line = String::new();
                let read = stdout.read_line(&mut line);
                let _ = send.send((read, line));
            });
        });
        self.stdout = Some(stdout);
        match receive
            .recv_timeout(READY_LIMIT)
            .expect("the reader thread reports")
        {
            (Ok(count), line) if count > 0 => line,
            (result, _) => {
                let mut stderr = String::new();
                if let Some(mut pipe) = self.child.stderr.take() {
                    let _ = pipe.read_to_string(&mut stderr);
                }
                panic!("the Device exited before it was ready ({result:?}): {stderr}")
            }
        }
    }

    fn terminate(mut self) -> i32 {
        let Some((code, _)) = self.stop_and_reap() else {
            panic!("the Device did not exit within {EXIT_LIMIT:?} of SIGTERM");
        };
        code
    }

    fn stop_and_reap(&mut self) -> Option<(i32, String)> {
        use rustix::process::{Pid, Signal, kill_process};

        let _ = kill_process(Pid::from_child(&self.child), Signal::TERM);
        let deadline = Instant::now() + EXIT_LIMIT;
        let status = loop {
            match self.child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Ok(None) => {
                    let _ = self.child.kill();
                    let _ = self.child.wait();
                    return None;
                }
                Err(error) => panic!("waiting for the Device failed: {error}"),
            }
        };
        self.reaped = true;
        let mut stderr = String::new();
        if let Some(mut pipe) = self.child.stderr.take() {
            let _ = pipe.read_to_string(&mut stderr);
        }
        Some((status.code().unwrap_or(i32::MIN), stderr))
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        if !self.reaped {
            let _ = self.stop_and_reap();
        }
    }
}

fn credential(root: &Path) -> PathBuf {
    let path = root.join("digest");
    private_file(&path, format!("{:x}\n", Sha256::digest(TOKEN)).as_bytes());
    path
}

fn acceptor(leaf: &Leaf) -> tokio_rustls::TlsAcceptor {
    let chain = CertificateDer::pem_slice_iter(&leaf.certificate)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key =
        rustls::pki_types::PrivateKeyDer::from_pem_slice(&leaf.key).expect("the leaf key is PEM");
    let config = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(chain, key)
    .unwrap();
    tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config))
}

/// The listener's own contract digest, read the way the Device reads it.
fn manifest_digest() -> String {
    let manifest: Value = serde_json::from_str(include_str!(
        "../../../../device-protocol/contracts/manifest.json"
    ))
    .unwrap();
    manifest["contract_digest"].as_str().unwrap().to_owned()
}

// ---------------------------------------------------------------------------
// The anchor: one CA, bound by fingerprint, from one read
// ---------------------------------------------------------------------------

/// THE binding claim. The anchor admits exactly the CA whose DER hashes to
/// the fingerprint, and the root store it builds holds that one DER alone.
#[test]
fn the_anchor_is_one_ca_bound_by_its_fingerprint() {
    let authority = Authority::new("bound");
    let anchor = Anchor::bind(&authority.pem, &authority.sha256).expect("the CA binds");
    assert_eq!(anchor.anchors(), 1, "exactly one root, never a store");
    assert_eq!(
        anchor.sha256(),
        authority.sha256,
        "the same bytes are hashed and trusted"
    );

    // A second certificate in the file is a second CA: refused, even when the
    // first one is the right one.
    let other = Authority::new("extra");
    let doubled = [&authority.pem[..], &other.pem[..]].concat();
    assert_eq!(
        Anchor::bind(&doubled, &authority.sha256).err(),
        Some(Refused::Arguments)
    );

    // A foreign CA under the right fingerprint: the hash does not match.
    assert_eq!(
        Anchor::bind(&other.pem, &authority.sha256).err(),
        Some(Refused::Arguments)
    );
    // The right CA under a foreign fingerprint.
    assert_eq!(
        Anchor::bind(&authority.pem, &other.sha256).err(),
        Some(Refused::Arguments)
    );
    // Malformed fingerprints: uppercase, short, with colons.
    for bad in [
        authority.sha256.to_uppercase(),
        "a".repeat(63),
        format!("{}:", &authority.sha256[..63]),
    ] {
        assert_eq!(
            Anchor::bind(&authority.pem, &bad).err(),
            Some(Refused::Arguments)
        );
    }
    // Not a certificate at all, or nothing.
    for bad in [
        b"".to_vec(),
        b"not a certificate".to_vec(),
        authority.pem[..40].to_vec(),
    ] {
        assert_eq!(
            Anchor::bind(&bad, &authority.sha256).err(),
            Some(Refused::Arguments)
        );
    }
}

// ---------------------------------------------------------------------------
// The proof over the bound anchor
// ---------------------------------------------------------------------------

/// THE claim. Through the bound anchor the real Run listener authenticates
/// and the proof is complete, on the very path the management subcommand
/// takes: `authenticate_blocking`, a runtime built and dropped inside the
/// call. A plain `#[test]` on purpose — this is the synchronous caller.
#[test]
fn the_bound_anchor_authenticates_the_real_run_listener() {
    use anywhere_device_executor::http::active_leaf::upgrade_auth;

    let authority = Authority::new("proof");
    let root = authority.root();
    let tls = root.join("tls.pem");
    let credential = credential(&root);
    let profile = run_profile(&root);
    let leaf = authority.leaf("ok");
    private_file(&tls, &leaf.bundle());
    let device = Device::start(DEVICE, &tls, &credential, Some(&profile));

    let anchor = Anchor::bind(&authority.pem, &authority.sha256).expect("the CA binds");
    let target = Target::anchored(
        device.address,
        anchor,
        LEAF_NAME,
        DEVICE,
        &leaf.fingerprint,
        &manifest_digest(),
    )
    .expect("a well-formed target");
    assert_eq!(target.anchors(), 1);
    let bearer = Bearer::new(TOKEN.to_owned()).expect("the fixture token has the released shape");

    let proof = upgrade_auth::authenticate_blocking(&target, bearer)
        .expect("the real Run listener authenticates");
    assert_eq!(proof.leaf_sha256, leaf.fingerprint);
    assert_eq!(proof.device_id, DEVICE);
    assert_eq!(proof.contract_digest, manifest_digest());
    assert_eq!(proof.kind, "run");
    assert!(
        proof
            .runtime_instance_id
            .chars()
            .all(|c| c.is_ascii_graphic())
    );

    // The proof carries public facts only: never the credential.
    let printed = format!("{proof:?}");
    assert!(!printed.contains(TOKEN));
    assert!(!printed.contains("dc1_"));
    assert_eq!(device.terminate(), 0);
}

/// THE safety claim. A peer presenting a leaf signed by a DIFFERENT CA — a
/// chain that would verify against that CA's root — is refused, and its
/// socket reads ZERO bytes: the bound anchor is what the handshake trusts,
/// so the bearer never reaches a peer the caller did not name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leaf_from_another_ca_is_refused_before_any_byte_is_written() {
    use anywhere_device_executor::http::active_leaf::upgrade_auth;

    let authority = Authority::new("anchor");
    let foreign = Authority::new("foreign");
    let expected = authority.leaf("expected");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let acceptor = acceptor(&foreign.leaf("served"));
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        // The bound anchor refuses the foreign chain DURING the handshake and
        // sends `unknown_ca`; the server's accept then fails with that alert.
        // That alert IS the proof: count the application bytes that got
        // through despite it, which must be none.
        let mut seen = Vec::new();
        if let Ok(mut tls) = acceptor.clone().accept(tcp).await {
            use tokio::io::AsyncReadExt;
            let _ = tls.read_to_end(&mut seen).await;
        }
        seen
    });

    let anchor = Anchor::bind(&authority.pem, &authority.sha256).expect("the CA binds");
    let target = Target::anchored(
        address,
        anchor,
        LEAF_NAME,
        DEVICE,
        &expected.fingerprint,
        &manifest_digest(),
    )
    .expect("a well-formed target");
    let refused = upgrade_auth::authenticate(&target, Bearer::new(TOKEN.to_owned()).unwrap()).await;
    assert_eq!(
        refused.as_ref().err(),
        Some(&Refused::Unverified),
        "a chain that verifies against a foreign CA is Unverified to the bound anchor"
    );
    let seen = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("the probe closes the connection")
        .unwrap();
    assert!(
        seen.is_empty(),
        "the foreign leaf must never receive an HTTP byte, got {}",
        seen.len()
    );
}

// ---------------------------------------------------------------------------
// confirm-run, the real subcommand (Linux only: the module is compiled
// nowhere else, so the binary has no such subcommand on macOS)
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
mod subcommand {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// The state directory name the released `layout(deviceId).state` yields.
    fn state_name() -> String {
        format!("anywhere-device-{:x}", Sha256::digest(DEVICE.as_bytes()))
    }

    /// A released installation in the released shape: a `0700`
    /// `anywhere-device-<sha256(deviceId)>` holding a `0600` `identity.json`
    /// whose `token` is the listener's credential and whose port is the
    /// listener's, and a `0600` `ca.pem`. Every later case changes exactly
    /// one thing about it.
    fn installation(root: &Path, authority: &Authority, port: u16, bind_host: &str) -> PathBuf {
        let state = root.join(state_name());
        fs::create_dir(&state).unwrap();
        fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
        record(&state, authority, port, bind_host);
        state
    }

    /// The record and the CA of a released installation.
    fn record(state: &Path, authority: &Authority, port: u16, bind_host: &str) {
        private_file(
            &state.join("identity.json"),
            &serde_json::to_vec(&json!({
                "schema": 1,
                "artifactDigest": "ab".repeat(32),
                "deviceId": DEVICE,
                "endpointHost": LEAF_NAME,
                "port": port,
                "root": "/srv/workspace",
                "bindHost": bind_host,
                "token": TOKEN,
            }))
            .unwrap(),
        );
        private_file(&state.join("ca.pem"), &authority.pem);
    }

    /// Run `anywhere-device confirm-run` once, return `(exit, stdout, stderr)`.
    fn confirm_run(arguments: &[String]) -> (i32, String, String) {
        let output = Command::new(device_binary())
            .arg("confirm-run")
            .args(arguments)
            .env_clear()
            .current_dir(std::env::temp_dir())
            .stdin(Stdio::null())
            .output()
            .expect("the Device binary runs");
        (
            output.status.code().unwrap_or(i32::MIN),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    }

    /// The well-formed line: the caller's five trusted expectations. Each
    /// case below changes exactly one of them.
    fn arguments(state: &Path, authority: &Authority, leaf: &Leaf) -> Vec<String> {
        [
            "--state",
            &state.to_string_lossy(),
            "--device-id",
            DEVICE,
            "--ca-sha256",
            &authority.sha256,
            "--expect-leaf-sha256",
            &leaf.fingerprint,
            "--contract-digest",
            &manifest_digest(),
        ]
        .map(str::to_owned)
        .to_vec()
    }

    /// No stream carries the credential, on any path.
    fn assert_no_credential(stdout: &str, stderr: &str, case: &str) {
        for (name, stream) in [("stdout", stdout), ("stderr", stderr)] {
            assert!(
                !stream.contains(TOKEN) && !stream.contains("dc1_"),
                "{case}: {name} carries the credential: {stream:?}"
            );
        }
    }

    /// The installation's entries and their bytes, sorted by name.
    fn snapshot(state: &Path) -> Vec<(std::ffi::OsString, Vec<u8>)> {
        let mut entries: Vec<(std::ffi::OsString, Vec<u8>)> = fs::read_dir(state)
            .expect("list")
            .map(|e| {
                let e = e.expect("entry");
                (e.file_name(), fs::read(e.path()).expect("read"))
            })
            .collect();
        entries.sort();
        entries
    }

    /// THE end-to-end claim, on the released installation shape. The real
    /// binary opens the installation, binds the CA by fingerprint through
    /// the verified directory, connects to the RECORD's own loopback port,
    /// proves the leaf from the handshake, spends the bearer and prints the
    /// proof: exit 0, one JSON line of public facts, nothing of the
    /// credential anywhere, and the installation unchanged.
    #[test]
    fn the_subcommand_proves_the_real_run_listener_from_a_released_installation() {
        let authority = Authority::new("subcommand");
        let root = authority.root();
        let tls = root.join("tls.pem");
        let credential = credential(&root);
        let profile = run_profile(&root);
        let leaf = authority.leaf("subcommand");
        private_file(&tls, &leaf.bundle());
        let device = Device::start(DEVICE, &tls, &credential, Some(&profile));

        let state = installation(&root, &authority, device.address.port(), "0.0.0.0");
        let before = snapshot(&state);
        let (exit, stdout, stderr) = confirm_run(&arguments(&state, &authority, &leaf));
        assert_no_credential(&stdout, &stderr, "success");
        assert_eq!(exit, 0, "the running Run is confirmed: {stderr}");
        assert_eq!(stderr, "", "success prints nothing on stderr");
        let proof: Value = serde_json::from_str(stdout.trim()).expect("one JSON line");
        assert_eq!(proof["device_id"], DEVICE);
        assert_eq!(proof["leaf_sha256"], leaf.fingerprint);
        assert_eq!(proof["contract_digest"], manifest_digest());
        assert_eq!(proof["kind"], "run");
        assert!(proof.get("credential").is_none() && proof.get("token").is_none());
        let mut after = arguments(&state, &authority, &leaf);
        after.extend([
            "--previous-instance".into(),
            proof["runtime_instance_id"].as_str().unwrap().to_owned(),
        ]);
        let (exit, stdout, stderr) = confirm_run(&after);
        assert_no_credential(&stdout, &stderr, "old instance");
        assert_eq!((exit, stdout.as_str(), stderr.as_str()), (60, "", ""));
        *after.last_mut().unwrap() = "previous-fixture-instance".into();
        assert_eq!(confirm_run(&after).0, 0);
        assert_eq!(snapshot(&state), before, "the installation changed");
        assert_eq!(device.terminate(), 0);
    }

    #[test]
    fn the_disk_leaf_must_be_private_and_match_the_serving_leaf() {
        let authority = Authority::new("disk-leaf");
        let root = authority.root();
        let served_leaf = authority.leaf("served");
        let served_bundle = root.join("serving-bundle.pem");
        private_file(&served_bundle, &served_leaf.bundle());
        let credential = credential(&root);
        let profile = run_profile(&root);
        let device = Device::start(DEVICE, &served_bundle, &credential, Some(&profile));
        let state = installation(&root, &authority, device.address.port(), "0.0.0.0");
        let mut args = arguments(&state, &authority, &served_leaf);
        let leaf_flag = args.iter().position(|word| word == "--expect-leaf-sha256").unwrap();
        args.splice(leaf_flag..leaf_flag + 2, ["--disk-leaf".into()]);
        assert_eq!(confirm_run(&args).0, 46, "missing installed bundle");
        let bundle = state.join("tls.pem");
        private_file(&bundle, &authority.leaf("different").bundle());
        assert_eq!(confirm_run(&args).0, 60, "listener and installed leaves differ");
        std::fs::write(&bundle, served_leaf.bundle()).unwrap();
        let (code, report, stderr) = confirm_run(&args);
        assert_no_credential(&report, &stderr, "installed leaf matched");
        assert_eq!(code, 0);
        assert_eq!(serde_json::from_str::<Value>(&report).unwrap()["leaf_sha256"], served_leaf.fingerprint);
        std::fs::set_permissions(&bundle, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(confirm_run(&args).0, 46, "public installed bundle");
        assert_eq!(device.terminate(), 0);
    }

    /// The caller names the installation and the record confirms it. Another
    /// device ID, another CA fingerprint, or a foreign CA on disk is 46
    /// BEFORE any connection is made — there is no listener here at all, so
    /// a subcommand that tried to connect would answer 60 instead.
    #[test]
    fn a_record_ca_or_device_that_is_not_the_caller_s_is_refused_before_any_connection() {
        let authority = Authority::new("refused");
        let other = Authority::new("other");
        let root = authority.root();
        let leaf = authority.leaf("refused");
        let state = installation(&root, &authority, 1, "0.0.0.0");

        // Another device ID.
        let mut line = arguments(&state, &authority, &leaf);
        line[3] = "another-device".to_owned();
        let (exit, stdout, stderr) = confirm_run(&line);
        assert_eq!(
            (exit, stdout.as_str(), stderr.as_str()),
            (REFUSED, "", ""),
            "another device id"
        );

        // Another CA: the file holds the right one, the fingerprint names another.
        let (exit, stdout, stderr) = confirm_run(&arguments(&state, &other, &leaf));
        assert_eq!(
            (exit, stdout.as_str(), stderr.as_str()),
            (REFUSED, "", ""),
            "another CA fingerprint"
        );

        // A foreign CA on disk under the right fingerprint.
        fs::remove_file(state.join("ca.pem")).unwrap();
        private_file(&state.join("ca.pem"), &other.pem);
        let (exit, stdout, stderr) = confirm_run(&arguments(&state, &authority, &leaf));
        assert_eq!(
            (exit, stdout.as_str(), stderr.as_str()),
            (REFUSED, "", ""),
            "a foreign CA on disk"
        );

        // A CA file holding two certificates: the right one first.
        fs::remove_file(state.join("ca.pem")).unwrap();
        private_file(
            &state.join("ca.pem"),
            &[&authority.pem[..], &other.pem[..]].concat(),
        );
        let (exit, stdout, stderr) = confirm_run(&arguments(&state, &authority, &leaf));
        assert_eq!(
            (exit, stdout.as_str(), stderr.as_str()),
            (REFUSED, "", ""),
            "two CAs in the file"
        );
    }

    /// The installation's own rules are the record reader's: a CA that is
    /// not owner-private `0600`, or a state directory that is not `0700`, is
    /// refused as unreadable — 46, with nothing printed.
    #[test]
    fn a_ca_that_is_not_owner_private_is_refused() {
        let authority = Authority::new("mode");
        let root = authority.root();
        let leaf = authority.leaf("mode");
        let state = installation(&root, &authority, 1, "0.0.0.0");
        for mode in [0o644u32, 0o640, 0o400, 0o700] {
            fs::set_permissions(state.join("ca.pem"), fs::Permissions::from_mode(mode)).unwrap();
            let (exit, stdout, stderr) = confirm_run(&arguments(&state, &authority, &leaf));
            assert_eq!(
                (exit, stdout.as_str(), stderr.as_str()),
                (REFUSED, "", ""),
                "ca.pem mode {mode:o}"
            );
        }
        // A link standing where the CA must be.
        fs::set_permissions(state.join("ca.pem"), fs::Permissions::from_mode(0o600)).unwrap();
        let elsewhere = root.join("elsewhere.pem");
        fs::rename(state.join("ca.pem"), &elsewhere).unwrap();
        std::os::unix::fs::symlink(&elsewhere, state.join("ca.pem")).unwrap();
        let (exit, _, _) = confirm_run(&arguments(&state, &authority, &leaf));
        assert_eq!(exit, REFUSED, "a symlinked CA");

        // And the state directory itself.
        fs::remove_file(state.join("ca.pem")).unwrap();
        private_file(&state.join("ca.pem"), &authority.pem);
        fs::set_permissions(&state, fs::Permissions::from_mode(0o750)).unwrap();
        let (exit, _, _) = confirm_run(&arguments(&state, &authority, &leaf));
        assert_eq!(exit, REFUSED, "a group-readable state directory");
    }

    /// A listener serving a leaf the caller did not name — signed by the
    /// right CA, name valid, chain complete — is refused by the probe before
    /// a byte is written; the subcommand reports 60 and nothing else.
    #[test]
    fn a_listener_serving_another_leaf_is_unproven() {
        let authority = Authority::new("leaf");
        let root = authority.root();
        let tls = root.join("tls.pem");
        let credential = credential(&root);
        let profile = run_profile(&root);
        let served = authority.leaf("served");
        private_file(&tls, &served.bundle());
        let device = Device::start(DEVICE, &tls, &credential, Some(&profile));
        let state = installation(&root, &authority, device.address.port(), "0.0.0.0");

        let expected = authority.leaf("expected");
        let (exit, stdout, stderr) = confirm_run(&arguments(&state, &authority, &expected));
        assert_no_credential(&stdout, &stderr, "another leaf");
        assert_eq!(
            (exit, stdout.as_str()),
            (UNPROVEN, ""),
            "another leaf is unproven: {stderr}"
        );
        assert_eq!(device.terminate(), 0);
    }

    /// No deployment policy is needed to authenticate a standard Device.
    #[test]
    fn default_listener_is_proven_without_a_profile() {
        let authority = Authority::new("file");
        let root = authority.root();
        let tls = root.join("tls.pem");
        let credential = credential(&root);
        let leaf = authority.leaf("file");
        private_file(&tls, &leaf.bundle());
        let device = Device::start(DEVICE, &tls, &credential, None);
        let state = installation(&root, &authority, device.address.port(), "0.0.0.0");
        let (exit, stdout, stderr) = confirm_run(&arguments(&state, &authority, &leaf));
        assert_no_credential(&stdout, &stderr, "default listener");
        assert_eq!(exit, 0, "{stderr}");
        let proof: Value = serde_json::from_str(stdout.trim()).unwrap();
        assert_eq!(proof["device_id"], DEVICE);
        assert_eq!(proof["leaf_sha256"], leaf.fingerprint);
        assert_eq!(proof["contract_digest"], manifest_digest());
        assert_eq!(device.terminate(), 0);
    }

    /// Another contract digest is not the contract the caller upgrades to:
    /// 60, over a leaf that was proved, with a receipt that was checked.
    #[test]
    fn another_contract_is_unproven() {
        let authority = Authority::new("contract");
        let root = authority.root();
        let tls = root.join("tls.pem");
        let credential = credential(&root);
        let profile = run_profile(&root);
        let leaf = authority.leaf("contract");
        private_file(&tls, &leaf.bundle());
        let device = Device::start(DEVICE, &tls, &credential, Some(&profile));
        let state = installation(&root, &authority, device.address.port(), "0.0.0.0");
        let mut line = arguments(&state, &authority, &leaf);
        line[9] = "a".repeat(64);
        let (exit, stdout, _) = confirm_run(&line);
        assert_eq!(
            (exit, stdout.as_str()),
            (UNPROVEN, ""),
            "another contract is unproven"
        );
        assert_eq!(device.terminate(), 0);
    }

    /// A stopped listener is 60, never 0 and never 46: the record was fine,
    /// the CA bound, and nothing answered. A caller must not read it as a
    /// bad installation nor as a confirmed one.
    #[test]
    fn a_stopped_listener_is_unproven() {
        let authority = Authority::new("stopped");
        let root = authority.root();
        let tls = root.join("tls.pem");
        let credential = credential(&root);
        let leaf = authority.leaf("stopped");
        private_file(&tls, &leaf.bundle());
        let device = Device::start(DEVICE, &tls, &credential, None);
        let state = installation(&root, &authority, device.address.port(), "0.0.0.0");
        assert_eq!(device.terminate(), 0);
        let (exit, stdout, stderr) = confirm_run(&arguments(&state, &authority, &leaf));
        assert_eq!(
            (exit, stdout.as_str(), stderr.as_str()),
            (UNPROVEN, "", ""),
            "nothing answers"
        );
    }

    /// A malformed line is 2 with the usage line, and it names no path,
    /// host, fingerprint or material. The installation is never opened.
    #[test]
    fn a_malformed_line_is_the_usage_line() {
        let authority = Authority::new("usage");
        let root = authority.root();
        let leaf = authority.leaf("usage");
        let state = installation(&root, &authority, 1, "0.0.0.0");
        let well = arguments(&state, &authority, &leaf);
        let colonned = authority
            .sha256
            .as_bytes()
            .chunks(2)
            .map(|pair| std::str::from_utf8(pair).expect("hex"))
            .collect::<Vec<_>>()
            .join(":");
        for case in [
            ("no arguments", Vec::new()),
            ("a relative directory", {
                let mut l = well.clone();
                l[1] = "relative/path".to_owned();
                l
            }),
            ("an uppercase CA digest", {
                let mut l = well.clone();
                l[5] = authority.sha256.to_uppercase();
                l
            }),
            ("a CA digest with colons", {
                let mut l = well.clone();
                l[5] = colonned;
                l
            }),
            ("a port flag", {
                let mut l = well.clone();
                l.extend(["--port".to_owned(), "18443".to_owned()]);
                l
            }),
            ("a repeated flag", {
                let mut l = well.clone();
                l.extend(["--device-id".to_owned(), DEVICE.to_owned()]);
                l
            }),
        ] {
            let (exit, stdout, stderr) = confirm_run(&case.1);
            assert_eq!(exit, ARGUMENTS, "{}", case.0);
            assert_eq!(stdout, "", "{}: nothing on stdout", case.0);
            assert!(
                stderr.contains("confirm-run --state"),
                "{}: the usage line",
                case.0
            );
            for hidden in [
                state.to_string_lossy().to_string(),
                "BEGIN".to_owned(),
                LEAF_NAME.to_owned(),
                authority.sha256.clone(),
                leaf.fingerprint.clone(),
            ] {
                assert!(
                    !stderr.contains(&hidden),
                    "{}: stderr leaked {hidden:?}",
                    case.0
                );
            }
        }
    }
}
