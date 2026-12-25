//! The upgrade-authentication probe (`http::active_leaf::upgrade_auth`)
//! against the REAL `anywhere-device` HTTPS listener process, the way a
//! management transaction on a host with no Node would run it.
//!
//! What is proven here, across a real process boundary:
//!
//! 1. **The bearer is sent only after the exact leaf is proved.** Against a
//!    peer that presents a different leaf — same CA, same name, valid chain
//!    — the probe refuses, and the peer's accepted socket reads ZERO bytes
//!    before it is closed: the probe never wrote an HTTP request, so a wrong
//!    leaf never learns a credential exists.
//! 2. **Anonymous identity and authenticated receipt are ONE Runtime.** A
//!    listener restart between the two connections (a new
//!    `runtime_instance_id`) is refused. The instance id in the `Proof` is
//!    the one the real process generated.
//! 3. **Everything the released `authenticateUpgradeRuntime` checks.** Device
//!    id, protocol, contract digest, `kind: "run"`, request id echo, and the
//!    DV-29 request fingerprint — compared with what the listener itself
//!    reports.
//! 4. **The credential never surfaces.** Not in the `Proof`, not in any
//!    `Debug` output, and the `Bearer` type has no `Debug` to print.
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
    upgrade_auth::{self, Bearer, Target},
};
use rustls::pki_types::{CertificateDer, pem::PemObject};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const DEVICE: &str = "upgrade-auth-fixture";
/// The released record's token shape: `dc1_` then 43 URL-safe base64 chars.
const TOKEN: &str = "dc1_synthetic-upgrade-auth-credential_012345678";
// Pinned at compile time so the fixture can never drift off the released length.
const _: () = assert!(TOKEN.len() == 47);
/// The SAN on every leaf the fixture issues.
const LEAF_NAME: &str = "device.https.test";
/// A supervisor waits this long for a readiness line before giving up.
const READY_LIMIT: Duration = Duration::from_secs(20);
/// A supervisor waits this long for a SIGTERM exit before it kills.
const EXIT_LIMIT: Duration = Duration::from_secs(10);

fn device_binary() -> PathBuf {
    // A cross-built test can be staged beside its paired Device on the target host.
    // Cargo uses its own bound binary when the test runs in the build workspace.
    std::env::var_os("ANYWHERE_TEST_DEVICE_BIN").map_or_else(
        || PathBuf::from(env!("CARGO_BIN_EXE_anywhere-device")),
        |path| {
            let path = PathBuf::from(path);
            assert!(path.is_absolute(), "ANYWHERE_TEST_DEVICE_BIN must be absolute");
            path
        },
    )
}

// ---------------------------------------------------------------------------
// Fixture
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

/// One private CA and the leaves it signs. A second leaf from the SAME CA
/// is the "wrong leaf" case: the chain and name verify, only the exact leaf
/// differs — which is exactly what the probe must refuse before writing.
struct Authority {
    /// Held for its lifetime: the directory and every key in it go away
    /// with the authority.
    temp: tempfile::TempDir,
    pem: PathBuf,
}

impl Authority {
    fn new() -> Self {
        let temp = tempfile::Builder::new()
            .prefix("device-upgrade-auth-sentinel-")
            .tempdir()
            .expect("a private temporary directory");
        let directory = Self::root_of(&temp);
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
                "/CN=Device Upgrade Auth Fixture CA",
                "-keyout",
                "ca.key.pem",
                "-out",
                "ca.pem",
            ],
        );
        let pem = directory.join("ca.pem");
        Self { temp, pem }
    }

    /// The fixture directory, canonicalized once so comparisons with paths
    /// are of like form.
    fn root_of(temp: &tempfile::TempDir) -> PathBuf {
        fs::canonicalize(temp.path()).expect("the fixture directory exists")
    }

    /// The directory this authority's material lives in. Reads `temp`, which
    /// is what keeps that directory alive for as long as the authority is.
    fn root(&self) -> PathBuf {
        Self::root_of(&self.temp)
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

fn install_tls(path: &Path, bundle: &[u8]) {
    let _ = fs::remove_file(path);
    private_file(path, bundle);
}

fn credential(root: &Path) -> PathBuf {
    let path = root.join("digest");
    private_file(&path, format!("{:x}\n", Sha256::digest(TOKEN)).as_bytes());
    path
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

// ---------------------------------------------------------------------------
// The listener process: started, awaited with a real deadline, always reaped
// ---------------------------------------------------------------------------

struct Device {
    child: Child,
    address: std::net::SocketAddr,
    stdout: Option<BufReader<std::process::ChildStdout>>,
    reaped: bool,
}

impl Device {
    /// Start the listener with `bundle` as its `tls.pem`, `device_id` as its
    /// identity, and an optional deployment policy.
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

    /// SIGTERM, wait up to `EXIT_LIMIT`, return the exit code. Always reaped.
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

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn target(
    address: std::net::SocketAddr,
    authority: &Authority,
    device_id: &str,
    leaf: &Leaf,
    contract: &str,
) -> Target {
    Target::new(
        address,
        &authority.pem,
        LEAF_NAME,
        device_id,
        &leaf.fingerprint,
        contract,
    )
    .expect("a well-formed target")
}

fn bearer() -> Bearer {
    Bearer::new(TOKEN.to_owned()).expect("the fixture token has the released shape")
}

/// A well-formed token that is NOT the listener's: same shape, different body.
fn foreign_bearer() -> Bearer {
    Bearer::new("dc1_0000000000000000000000000000000000000000000".to_owned())
        .expect("a well-formed token")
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
// Tests
// ---------------------------------------------------------------------------

/// THE claim. Against the real listener over the real leaf, the probe
/// returns a `Proof` whose every field is the expected one — and whose
/// `runtime_instance_id` is the real process's, proven by an independent
/// anonymous read of the identity route over the same TLS.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_probe_authenticates_the_real_run_listener_and_binds_one_instance() {
    let authority = Authority::new();
    let root = &authority.root();
    let tls = root.join("tls.pem");
    let credential = credential(root);
    let profile = run_profile(root);
    let leaf = authority.leaf("ok");
    install_tls(&tls, &leaf.bundle());
    let device = Device::start(DEVICE, &tls, &credential, Some(&profile));

    let proof = upgrade_auth::authenticate(
        &target(
            device.address,
            &authority,
            DEVICE,
            &leaf,
            &manifest_digest(),
        ),
        bearer(),
    )
    .await
    .expect("the real Run listener authenticates");

    assert_eq!(proof.leaf_sha256, leaf.fingerprint);
    assert_eq!(proof.device_id, DEVICE);
    assert_eq!(proof.contract_digest, manifest_digest());
    assert_eq!(proof.kind, "run");
    assert!(proof.request_id.starts_with("anywhere-upgrade-"));
    assert_eq!(proof.request_id.len(), "anywhere-upgrade-".len() + 32);
    assert_eq!(proof.request_fingerprint.len(), 64);

    // Independently: the same instance id, read anonymously over TLS.
    let independent = anonymous_instance(device.address, &authority).await;
    assert_eq!(
        proof.runtime_instance_id, independent,
        "the proof names the instance the real process generated"
    );
    assert_ne!(proof.runtime_instance_id, "", "a real instance id");

    // The Proof carries public facts only: never the credential.
    let printed = format!("{proof:?}");
    assert!(!printed.contains(TOKEN));
    assert!(!printed.contains("dc1_"));
    assert!(!printed.contains("credential"));

    assert_eq!(device.terminate(), 0);
}

/// THE safety claim. A peer presenting a DIFFERENT leaf — same CA, same
/// name, a chain webpki accepts — is refused, and its socket reads ZERO
/// bytes: the probe never wrote an HTTP request, so the wrong leaf never
/// learns that a credential exists. This is the fact the rule "compare the
/// leaf before sending the bearer" exists for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_different_leaf_is_refused_before_any_byte_is_written() {
    let authority = Authority::new();
    let expected = authority.leaf("expected");
    let other = authority.leaf("other");

    // A raw TCP listener with the OTHER leaf. It counts the bytes it reads
    // on the accepted socket before the client closes, and answers nothing.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let acceptor = acceptor(&other);
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut tls = acceptor.clone().accept(tcp).await.unwrap();
        let mut seen = Vec::new();
        use tokio::io::AsyncReadExt;
        let _ = tls.read_to_end(&mut seen).await;
        seen
    });

    let refused = upgrade_auth::authenticate(
        &target(address, &authority, DEVICE, &expected, &manifest_digest()),
        bearer(),
    )
    .await;
    assert_eq!(
        refused.as_ref().err(),
        Some(&Refused::Unverified),
        "a verified chain with the wrong leaf is Unverified, nothing else"
    );
    let seen = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("the probe closes the connection")
        .unwrap();
    assert!(
        seen.is_empty(),
        "the wrong leaf must never receive an HTTP byte, got {}",
        seen.len()
    );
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

/// The anonymous identity document, read over TLS with the same trust the
/// probe uses. An independent observation of the instance id.
async fn anonymous_instance(address: std::net::SocketAddr, authority: &Authority) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(&fs::read(&authority.pem).unwrap()).unwrap())
        .unwrap();
    let config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config));
    let stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let mut stream = connector
        .connect(
            rustls::pki_types::ServerName::try_from(LEAF_NAME).unwrap(),
            stream,
        )
        .await
        .unwrap();
    stream
        .write_all(b"GET /v1/device/identity HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let (_, body) = response.split_once("\r\n\r\n").unwrap();
    serde_json::from_str::<Value>(body).unwrap()["runtime_instance_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// The probe pins the anonymous identity's instance into the authenticated
/// request. A listener that restarted in between sees a request for an
/// instance it is not, and refuses it with `RUNTIME_INSTANCE_MISMATCH`. The
/// probe turns that into `WrongDevice`, never a `Proof`.
///
/// Exercised deterministically against the real listener: the exact request
/// shape the probe sends, pinned to an instance the process is NOT.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pinned_instance_that_changed_is_refused_by_the_listener() {
    let authority = Authority::new();
    let root = &authority.root();
    let tls = root.join("tls.pem");
    let profile = run_profile(root);
    let credential = credential(root);
    let leaf = authority.leaf("pinned");
    install_tls(&tls, &leaf.bundle());
    let device = Device::start(DEVICE, &tls, &credential, Some(&profile));

    // The instance id of a process that is NOT this one.
    let stale = "0".repeat(32);

    // Send the exact request shape the probe sends, with the stale instance
    // pinned, over the real TLS listener, and read the real refusal.
    let receipt = post_capabilities(
        device.address,
        &authority,
        &stale,
        TOKEN,
        "anywhere-upgrade-00000000000000000000000000000000",
    )
    .await;
    assert_eq!(receipt["state"], "rejected", "{receipt}");
    assert_eq!(
        receipt["error"]["code"], "RUNTIME_INSTANCE_MISMATCH",
        "the listener itself refuses a request pinned to another instance: {receipt}"
    );
    assert_eq!(device.terminate(), 0);
}

/// One authenticated `capabilities` POST over TLS, in the probe's shape.
async fn post_capabilities(
    address: std::net::SocketAddr,
    authority: &Authority,
    instance: &str,
    token: &str,
    request_id: &str,
) -> Value {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(&fs::read(&authority.pem).unwrap()).unwrap())
        .unwrap();
    let config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config));
    let stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let mut stream = connector
        .connect(
            rustls::pki_types::ServerName::try_from(LEAF_NAME).unwrap(),
            stream,
        )
        .await
        .unwrap();
    let body = serde_json::to_vec(&json!({
        "protocol_version": 11, "device_id": DEVICE, "runtime_instance_id": instance,
        "request_id": request_id, "operation": "capabilities",
        "params": {"probe_sandbox": true}, "authorization": {
            "stage": "device_dispatch", "transport": "http",
            "auth_context": {"kind": "direct_device", "authorization_context_id": request_id},
            "device_auth": {"scheme": "bearer", "credential": token},
        },
    }))
    .unwrap();
    let head = format!(
        "POST /v1/device HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&body).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let text = String::from_utf8(response).unwrap();
    let (_, body) = text.split_once("\r\n\r\n").unwrap();
    serde_json::from_str(body).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_listener_proves_the_same_runtime_without_a_profile() {
    let authority = Authority::new();
    let root = &authority.root();
    let tls = root.join("tls.pem");
    let credential = credential(root);
    let leaf = authority.leaf("file");
    install_tls(&tls, &leaf.bundle());
    let device = Device::start(DEVICE, &tls, &credential, None);

    let proof = upgrade_auth::authenticate(
        &target(
            device.address,
            &authority,
            DEVICE,
            &leaf,
            &manifest_digest(),
        ),
        bearer(),
    )
    .await.expect("default listener must support a verified sandbox probe");
    assert_eq!(proof.leaf_sha256, leaf.fingerprint);
    assert_eq!(proof.device_id, DEVICE);
    assert_eq!(proof.runtime_instance_id, anonymous_instance(device.address, &authority).await);
    assert_eq!(device.terminate(), 0);
}

/// Every mismatch the released `authenticateUpgradeRuntime` refuses is
/// refused here too: another device id, another contract digest, a wrong
/// leaf, a wrong CA, a wrong name. None produces a `Proof`, and none writes
/// to the listener when the leaf is the thing that is wrong.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_other_mismatch_is_refused() {
    let authority = Authority::new();
    let other = Authority::new();
    let root = &authority.root();
    let tls = root.join("tls.pem");
    let credential = credential(root);
    let profile = run_profile(root);
    let leaf = authority.leaf("mismatch");
    install_tls(&tls, &leaf.bundle());
    let device = Device::start(DEVICE, &tls, &credential, Some(&profile));

    // Another device id: the anonymous identity names another Device.
    let wrong_device = upgrade_auth::authenticate(
        &target(
            device.address,
            &authority,
            "some-other-device",
            &leaf,
            &manifest_digest(),
        ),
        bearer(),
    )
    .await;
    assert_eq!(wrong_device.as_ref().err(), Some(&Refused::WrongDevice));

    // Another contract digest: not the contract the caller upgrades to.
    let wrong_contract = upgrade_auth::authenticate(
        &target(device.address, &authority, DEVICE, &leaf, &"a".repeat(64)),
        bearer(),
    )
    .await;
    assert_eq!(wrong_contract.as_ref().err(), Some(&Refused::WrongDevice));

    // A wrong leaf: refused on the first connection, before any byte.
    let wrong_leaf = upgrade_auth::authenticate(
        &target(
            device.address,
            &authority,
            DEVICE,
            &authority.leaf("unused"),
            &manifest_digest(),
        ),
        bearer(),
    )
    .await;
    assert_eq!(wrong_leaf.as_ref().err(), Some(&Refused::Unverified));

    // A foreign CA and a wrong name: the handshake itself does not verify.
    let foreign_ca = upgrade_auth::authenticate(
        &target(device.address, &other, DEVICE, &leaf, &manifest_digest()),
        bearer(),
    )
    .await;
    assert_eq!(foreign_ca.as_ref().err(), Some(&Refused::Unverified));
    let wrong_name = Target::new(
        device.address,
        &authority.pem,
        "not-the-san.https.test",
        DEVICE,
        &leaf.fingerprint,
        &manifest_digest(),
    )
    .unwrap();
    assert_eq!(
        upgrade_auth::authenticate(&wrong_name, bearer())
            .await
            .as_ref()
            .err(),
        Some(&Refused::Unverified)
    );
    assert_eq!(device.terminate(), 0);
}

/// A credential that is not the listener's is refused by the listener with
/// `CREDENTIAL_INVALID`; the probe reports `WrongDevice`, never a `Proof`.
/// The wrong bearer is still only ever sent over a verified exact leaf.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wrong_credential_is_refused() {
    let authority = Authority::new();
    let root = &authority.root();
    let tls = root.join("tls.pem");
    let credential = credential(root);
    let profile = run_profile(root);
    let leaf = authority.leaf("credential");
    install_tls(&tls, &leaf.bundle());
    let device = Device::start(DEVICE, &tls, &credential, Some(&profile));

    let wrong = foreign_bearer();
    let refused = upgrade_auth::authenticate(
        &target(
            device.address,
            &authority,
            DEVICE,
            &leaf,
            &manifest_digest(),
        ),
        wrong,
    )
    .await;
    assert_eq!(refused.as_ref().err(), Some(&Refused::WrongDevice));
    assert_eq!(device.terminate(), 0);
}

/// The inputs are validated before any connection exists: a non-loopback
/// address, a malformed fingerprint or contract digest, a malformed name,
/// and a credential that is not the released token shape.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_inputs_are_refused_before_any_connection() {
    let authority = Authority::new();
    let leaf = authority.leaf("inputs");

    let remote = Target::new(
        "203.0.113.1:443".parse().unwrap(),
        &authority.pem,
        LEAF_NAME,
        DEVICE,
        &leaf.fingerprint,
        &manifest_digest(),
    );
    assert_eq!(remote.as_ref().err(), Some(&Refused::Arguments));
    assert!(remote.is_err());

    let uppercase = Target::new(
        "127.0.0.1:9".parse().unwrap(),
        &authority.pem,
        LEAF_NAME,
        DEVICE,
        &leaf.fingerprint.to_uppercase(),
        &manifest_digest(),
    );
    assert_eq!(uppercase.err(), Some(Refused::Arguments));

    let short_contract = Target::new(
        "127.0.0.1:9".parse().unwrap(),
        &authority.pem,
        LEAF_NAME,
        DEVICE,
        &leaf.fingerprint,
        &"a".repeat(63),
    );
    assert_eq!(short_contract.err(), Some(Refused::Arguments));

    // The token shape: the released rule, applied before any connection.
    for bad in [
        "",
        "dc1_",
        "dc1_short",
        "xx_0000000000000000000000000000000000000000000",
    ] {
        assert_eq!(
            Bearer::new(bad.to_owned()).err(),
            Some(Refused::Arguments),
            "{bad:?}"
        );
    }
    assert!(Bearer::accepts(TOKEN));
    assert!(!Bearer::accepts("dc1_short"));
}

/// "The receipt is about THIS request" means the listener's
/// `request_fingerprint` equals the DV-29 digest of the request it received.
/// The probe checks that internally; here it is proven against the real
/// listener by replaying the probe's EXACT envelope (same request id, same
/// instance, same credential) and reading the fingerprint the listener
/// reports for it — which must equal the `Proof`'s, and must differ the
/// moment one field of the projection changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_proof_fingerprint_is_the_one_the_listener_computes_for_that_request() {
    let authority = Authority::new();
    let root = &authority.root();
    let tls = root.join("tls.pem");
    let credential = credential(root);
    let profile = run_profile(root);
    let leaf = authority.leaf("fingerprint");
    install_tls(&tls, &leaf.bundle());
    let device = Device::start(DEVICE, &tls, &credential, Some(&profile));

    let proof = upgrade_auth::authenticate(
        &target(
            device.address,
            &authority,
            DEVICE,
            &leaf,
            &manifest_digest(),
        ),
        bearer(),
    )
    .await
    .unwrap();

    // The same envelope: the listener reports the same fingerprint.
    let same = post_capabilities(
        device.address,
        &authority,
        &proof.runtime_instance_id,
        TOKEN,
        &proof.request_id,
    )
    .await;
    assert_eq!(same["state"], "completed", "{same}");
    assert_eq!(
        same["request_fingerprint"].as_str().unwrap(),
        proof.request_fingerprint,
        "the proof's fingerprint is the listener's, for the same request"
    );

    // One field of the projection changed (the request id): a different
    // fingerprint, so the comparison is not vacuous.
    let other = post_capabilities(
        device.address,
        &authority,
        &proof.runtime_instance_id,
        TOKEN,
        "anywhere-upgrade-ffffffffffffffffffffffffffffffff",
    )
    .await;
    assert_ne!(
        other["request_fingerprint"].as_str().unwrap(),
        proof.request_fingerprint
    );
    assert_eq!(device.terminate(), 0);
}
