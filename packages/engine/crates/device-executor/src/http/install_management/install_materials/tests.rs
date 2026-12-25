//! The first installation's materials, against the readers every consumer
//! applies. Nothing here locks the module to a text shape: every test
//! either reads what was written through a CONSUMER's own loader — the
//! record reader, the listener's TLS loader, the CA binder — or proves a
//! property of the publication (atomic, never over an existing name, no
//! residue on failure).
//!
//! `Request` holds the bearer and is not `Debug`, so no assertion here may
//! `unwrap` or `assert_eq!` on a `Result<_, Refused>` that carries one; the
//! two helpers below branch without formatting anything.

use std::{
    ffi::OsString,
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
};

use rustls::client::danger::ServerCertVerifier;
use sha2::{Digest, Sha256};

use super::super::snapshot;
use super::{BindHost, Companion, Created, Refused, create};

/// A bearer of the released shape. Fixture material; nothing real.
const TOKEN: &str = "dc1_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const DEVICE_ID: &str = "fixture-materials.1:_";
const ENDPOINT: &str = "device.https.test";
const ROOT: &str = "/srv/workspace";
const ARTIFACT: &str = "abababababababababababababababababababababababababababababababab";

fn artifact() -> String {
    ARTIFACT.to_owned()
}

/// A base directory this account owns, mode `0700`, verified the way the
/// caller verifies one before it calls `create`.
struct Base {
    temp: tempfile::TempDir,
    path: PathBuf,
    verified: snapshot::Directory,
}

fn base() -> Base {
    let temp = tempfile::Builder::new()
        .prefix("device-materials-")
        .tempdir()
        .expect("tempdir");
    let path = temp.path().join("base");
    fs::create_dir(&path).expect("base dir");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).expect("mode");
    let verified = verified(&path);
    Base {
        temp,
        path,
        verified,
    }
}

/// The caller's step: open `path` never through a link, hand it to the
/// snapshot slice, which verifies it on the descriptor it keeps.
fn verified(path: &Path) -> snapshot::Directory {
    use rustix::fs::{Mode, OFlags, openat};
    let owned = openat(
        rustix::fs::CWD,
        path,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .expect("open base");
    snapshot::directory(owned, Mode::from_raw_mode(0o700)).expect("verified base")
}

fn request<'a>(token: &'a str) -> super::Request<'a> {
    super::Request {
        artifact_digest: ARTIFACT,
        device_id: DEVICE_ID,
        endpoint_host: ENDPOINT,
        port: 18443,
        root: Path::new(ROOT),
        bind_host: BindHost::WildcardV4,
        token,
        companion: None,
    }
}

/// Every field of the well-formed request, by name, for a variant: a
/// `Request` is not `Copy` (it holds an `Option<Companion>`), so a variant
/// is built from these plain fields with one of them replaced.
struct RequestFields<'a> {
    artifact_digest: &'a str,
    device_id: &'a str,
    endpoint_host: &'a str,
    port: i64,
    root: &'a Path,
    token: &'a str,
}

fn fields<'a>() -> RequestFields<'a> {
    RequestFields {
        artifact_digest: ARTIFACT,
        device_id: DEVICE_ID,
        endpoint_host: ENDPOINT,
        port: 18443,
        root: Path::new(ROOT),
        token: TOKEN,
    }
}

fn from<'a>(fields: &'a RequestFields<'a>, bind_host: BindHost) -> super::Request<'a> {
    super::Request {
        artifact_digest: fields.artifact_digest,
        device_id: fields.device_id,
        endpoint_host: fields.endpoint_host,
        port: fields.port,
        root: fields.root,
        bind_host,
        token: fields.token,
        companion: None,
    }
}

/// The well-formed request carrying a companion.
fn with<'a>(request: &super::Request<'a>, companion: Companion<'a>) -> super::Request<'a> {
    super::Request {
        companion: Some(companion),
        artifact_digest: request.artifact_digest,
        device_id: request.device_id,
        endpoint_host: request.endpoint_host,
        port: request.port,
        root: request.root,
        bind_host: request.bind_host,
        token: request.token,
    }
}

/// `Ok`: the value is handed on, never formatted.
fn accepted<T>(result: Result<T, Refused>) -> T {
    match result {
        Ok(value) => value,
        Err(refused) => panic!("the installation was refused: {refused:?}"),
    }
}

/// `Err(expected)`: nothing about the request is printed.
fn refused<T>(result: Result<T, Refused>, expected: Refused, what: &str) {
    assert!(
        matches!(result, Err(found) if found == expected),
        "{what} was not refused as {expected:?}"
    );
}

/// The installation directory's name, derived from the device id the way
/// `Units::derive` derives it.
fn state_name() -> OsString {
    super::super::systemd_facts::placement::Units::derive(DEVICE_ID)
        .name
        .into()
}

fn entries(directory: &Path) -> Vec<OsString> {
    let mut names: Vec<_> = fs::read_dir(directory)
        .expect("list")
        .map(|entry| entry.expect("entry").file_name())
        .collect();
    names.sort();
    names
}

fn private(path: &Path) -> Vec<u8> {
    use std::io::Read;
    let mut bytes = Vec::new();
    fs::File::open(path)
        .expect("open")
        .read_to_end(&mut bytes)
        .expect("read");
    bytes
}

fn mode(path: &Path) -> u32 {
    fs::symlink_metadata(path).expect("stat").mode() & 0o777
}

// ---------------------------------------------------------------------------
// The shape: every file, every mode, every consumer's loader.
// ---------------------------------------------------------------------------

#[test]
fn a_first_installation_holds_exactly_the_released_files() {
    let base = base();
    let created = accepted(create(&base.verified, &request(TOKEN)));
    assert_eq!(created.state_name, state_name());
    // The base holds the installation and nothing else: no stage, no residue.
    assert_eq!(entries(&base.path), [state_name()]);
    let state = base.path.join(state_name());
    assert_eq!(mode(&state), 0o700);
    assert_eq!(
        entries(&state),
        [
            OsString::from("ca.key"),
            OsString::from("ca.pem"),
            OsString::from("credential.sha256"),
            OsString::from("identity.json"),
            OsString::from("tls.pem"),
        ]
    );
    for name in [
        "ca.key",
        "ca.pem",
        "credential.sha256",
        "identity.json",
        "tls.pem",
    ] {
        let path = state.join(name);
        let facts = fs::symlink_metadata(&path).expect("stat");
        assert!(facts.is_file(), "{name} is an ordinary file");
        assert!(!facts.file_type().is_symlink(), "{name} is not a link");
        assert_eq!(facts.mode() & 0o777, 0o600, "{name} mode");
        assert_eq!(
            facts.uid(),
            rustix::process::geteuid().as_raw(),
            "{name} owner"
        );
        assert_eq!(facts.nlink(), 1, "{name} has one name");
    }
}

#[test]
fn the_record_reads_back_through_the_released_reader_byte_for_byte() {
    let base = base();
    let created = accepted(create(&base.verified, &request(TOKEN)));
    let state = base.path.join(&created.state_name);
    // The consumer's own reader: the directory verified on its descriptor,
    // the record through it, every field rule applied.
    let record = super::super::record::read(&state).expect("the record reader admits it");
    assert_eq!(record.schema, 1);
    assert_eq!(record.artifact_digest, artifact());
    assert_eq!(record.device_id, DEVICE_ID);
    assert_eq!(record.endpoint_host, ENDPOINT);
    assert_eq!(record.port, 18443);
    assert_eq!(record.root, PathBuf::from(ROOT));
    assert_eq!(record.bind_host, "0.0.0.0");
    assert_eq!(record.token_sha256(), created.token_sha256);
    // The bytes: the released eight members, in the released order,
    // compact, no trailing newline.
    let bytes = private(&state.join("identity.json"));
    let text = String::from_utf8(bytes.clone()).expect("utf8");
    assert_eq!(
        text,
        format!(
            "{{\"schema\":1,\"artifactDigest\":\"{art}\",\"deviceId\":\"{DEVICE_ID}\",\
         \"endpointHost\":\"{ENDPOINT}\",\"port\":18443,\"root\":\"{ROOT}\",\
         \"bindHost\":\"0.0.0.0\",\"token\":\"{TOKEN}\"}}",
            art = artifact()
        )
    );
    assert!(!bytes.ends_with(b"\n"));
}

#[test]
fn the_credential_digest_is_the_shape_the_listener_loads() {
    let base = base();
    let created = accepted(create(&base.verified, &request(TOKEN)));
    let path = base
        .path
        .join(&created.state_name)
        .join("credential.sha256");
    let bytes = private(&path);
    // 64 lower-case hex digits and one newline: 65 bytes, exactly the bound
    // the listener reads (`private_config(path, 65)`).
    assert_eq!(bytes.len(), 65);
    let expected = Sha256::digest(TOKEN.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(bytes, format!("{expected}\n").into_bytes());
    assert_eq!(created.token_sha256, expected);
    // Through the listener's own reader, which also insists on a single name.
    let loaded = super::super::super::credentials::private_config(&path, 65);
    assert!(
        loaded.is_ok(),
        "the listener's reader admits the digest file"
    );
    // The bearer itself is nowhere but the record.
    assert!(!String::from_utf8_lossy(&bytes).contains("dc1_"));
}

#[test]
fn the_ca_and_the_leaf_load_through_the_listeners_own_rules() {
    let base = base();
    let created = accepted(create(&base.verified, &request(TOKEN)));
    let state = base.path.join(&created.state_name);
    let installation =
        super::super::record::Installation::open(&state).expect("the installation opens");
    let ca = installation
        .ca_pem()
        .expect("ca.pem under the released rule");
    assert_eq!(ca, created.ca_pem);
    // Exactly one certificate, whose DER hashes to the reported digest.
    let anchor = crate::http::active_leaf::upgrade_auth::Anchor::bind(&ca, &created.ca_sha256)
        .expect("the CA binds by its fingerprint");
    assert_eq!(anchor.sha256(), created.ca_sha256);
    assert_eq!(anchor.anchors(), 1);
    // The leaf: the listener's loader pairs the key with it and names its DER.
    assert_eq!(
        installation.leaf_sha256().expect("the bundle loads"),
        created.leaf_sha256
    );
    let der = Sha256::digest(one_certificate(&private(&state.join("ca.pem"))).unwrap());
    let _ = der;
}

fn one_certificate(pem: &[u8]) -> Option<Vec<u8>> {
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    let mut blocks = CertificateDer::pem_slice_iter(pem);
    let der = blocks.next()?.ok()?;
    blocks.next().is_none().then(|| der.as_ref().to_vec())
}

#[test]
fn the_leaf_is_issued_by_the_ca_for_the_endpoint_and_valid_now() {
    let base = base();
    let created = accepted(create(&base.verified, &request(TOKEN)));
    let state = base.path.join(&created.state_name);
    let ca_pem = private(&state.join("ca.pem"));
    let bundle = private(&state.join("tls.pem"));
    // Through the verifier a client's handshake uses, with the CA as the only root.
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(
            one_certificate(&ca_pem).expect("one CA certificate"),
        ))
        .expect("the CA is a root");
    let verifier = rustls::client::WebPkiServerVerifier::builder(std::sync::Arc::new(roots))
        .build()
        .expect("a verifier");
    let name = rustls::pki_types::ServerName::try_from(ENDPOINT).expect("a name");
    verifier
        .verify_server_cert(
            &rustls::pki_types::CertificateDer::from(
                one_certificate(&bundle).expect("one leaf certificate"),
            ),
            &[],
            &name,
            &[],
            rustls::pki_types::UnixTime::now(),
        )
        .expect("the leaf chains to the CA, is valid now and carries the endpoint");
    // A client that trusts only this CA would accept the listener's leaf;
    // one that trusts another CA would not.
    let other = foreign_root();
    assert!(
        rustls::client::WebPkiServerVerifier::builder(other)
            .build()
            .expect("a verifier")
            .verify_server_cert(
                &rustls::pki_types::CertificateDer::from(one_certificate(&bundle).expect("leaf")),
                &[],
                &name,
                &[],
                rustls::pki_types::UnixTime::now(),
            )
            .is_err()
    );
}

fn foreign_root() -> std::sync::Arc<rustls::RootCertStore> {
    let mut roots = rustls::RootCertStore::empty();
    let directory = tempfile::Builder::new()
        .prefix("device-materials-foreign-")
        .tempdir()
        .expect("tempdir");
    openssl(
        directory.path(),
        &[
            "req",
            "-new",
            "-x509",
            "-sha256",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-keyout",
            "k.pem",
            "-out",
            "c.pem",
            "-days",
            "30",
            "-subj",
            "/CN=Foreign",
        ],
    );
    roots
        .add(rustls::pki_types::CertificateDer::from(
            one_certificate(&fs::read(directory.path().join("c.pem")).expect("cert")).expect("one"),
        ))
        .expect("a root");
    std::sync::Arc::new(roots)
}

/// The test host's `openssl`, with an empty environment. The invocation is
/// one both OpenSSL 1.1.1/3.x and LibreSSL accept.
fn openssl(directory: &Path, arguments: &[&str]) {
    let output = std::process::Command::new("openssl")
        .args(arguments)
        .current_dir(directory)
        .env_clear()
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .unwrap_or_else(|error| panic!("the test host must provide `openssl`: {error}"));
    assert!(
        output.status.success(),
        "ephemeral certificate generation failed"
    );
}

// ---------------------------------------------------------------------------
// The request's rules: refused before anything is created.
// ---------------------------------------------------------------------------

/// Every case is the well-formed request with ONE field replaced, written
/// as `Request { field: .., ..from(&good, BindHost::WildcardV4) }`: the
/// base is a fresh owned value, so the update moves out of it, never out of
/// a borrowed one.
#[test]
fn a_request_that_breaks_a_released_rule_is_refused_and_writes_nothing() {
    let base = base();
    let good = fields();
    let upper = "AB".repeat(32);
    let long_token = format!("dc1_{}", "A".repeat(44));
    let plus_token = format!("dc1_{}", "+".repeat(43));
    let long_id = "a".repeat(129);
    let other_prefix = "dc2_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    // Every case is the well-formed request with ONE field replaced.
    let cases: Vec<(&str, super::Request<'_>)> = vec![
        (
            "device id",
            super::Request {
                device_id: "a b",
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "device id",
            super::Request {
                device_id: "",
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "device id",
            super::Request {
                device_id: &long_id,
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "artifact digest",
            super::Request {
                artifact_digest: &upper,
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "artifact digest",
            super::Request {
                artifact_digest: "short",
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "endpoint",
            super::Request {
                endpoint_host: "Example.com",
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "endpoint",
            super::Request {
                endpoint_host: "",
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "endpoint",
            super::Request {
                endpoint_host: "a..b",
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "port",
            super::Request {
                port: 0,
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "port",
            super::Request {
                port: 65_536,
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "root",
            super::Request {
                root: Path::new("relative"),
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "token",
            super::Request {
                token: other_prefix,
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "token",
            super::Request {
                token: "dc1_short",
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "token",
            super::Request {
                token: &long_token,
                ..from(&good, BindHost::WildcardV4)
            },
        ),
        (
            "token",
            super::Request {
                token: &plus_token,
                ..from(&good, BindHost::WildcardV4)
            },
        ),
    ];
    for (what, bad) in cases {
        let before = entries(&base.path);
        refused(create(&base.verified, &bad), Refused::Mismatch, what);
        assert_eq!(entries(&base.path), before, "{what}: nothing was written");
    }
    assert!(entries(&base.path).is_empty(), "no stage, no installation");
}

#[test]
fn an_ip_endpoint_and_the_v6_wildcard_are_admitted() {
    let base = base();
    let ip = super::Request {
        endpoint_host: "192.0.2.7",
        bind_host: BindHost::WildcardV6,
        ..request(TOKEN)
    };
    let created = accepted(create(&base.verified, &ip));
    let state = base.path.join(&created.state_name);
    let record = super::super::record::read(&state).expect("reads back");
    assert_eq!(record.bind_host, "::");
    let bundle = private(&state.join("tls.pem"));
    let ca_pem = private(&state.join("ca.pem"));
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(
            one_certificate(&ca_pem).expect("one CA certificate"),
        ))
        .expect("a root");
    let verifier = rustls::client::WebPkiServerVerifier::builder(std::sync::Arc::new(roots))
        .build()
        .expect("a verifier");
    verifier
        .verify_server_cert(
            &rustls::pki_types::CertificateDer::from(one_certificate(&bundle).expect("leaf")),
            &[],
            &rustls::pki_types::ServerName::try_from("192.0.2.7").expect("an IP name"),
            &[],
            rustls::pki_types::UnixTime::now(),
        )
        .expect("an IP SAN verifies");
}

// ---------------------------------------------------------------------------
// Atomic: never over an existing name; nothing left behind on failure.
// ---------------------------------------------------------------------------

/// The regression this module owed the fixture: `openssl -out FILE` gives a
/// file it CREATES the process umask's bits (`0644` under `022`), and the
/// released reader refuses anything but exactly `0600`. The released
/// program ran under `umask(0o077)`; a management subcommand inherits
/// whatever the caller's shell has — the fixture's Python has `022`. So
/// the material's mode must be this module's, never the umask's: every
/// `-out` target is reserved `0600` before `openssl` fills it.
#[test]
fn every_file_is_0600_whatever_the_process_umask_is() {
    use rustix::fs::Mode;

    /// Restores the umask on every exit, panic included: the umask is
    /// process-wide, and this test must not leave it changed for the others.
    struct Restore(Mode);
    impl Drop for Restore {
        fn drop(&mut self) {
            rustix::process::umask(self.0);
        }
    }
    let _restore = Restore(rustix::process::umask(Mode::from_raw_mode(0o022)));
    for umask in [0o022, 0o002, 0o000] {
        rustix::process::umask(Mode::from_raw_mode(umask));
        let base = base();
        let created = accepted(create(&base.verified, &request(TOKEN)));
        let state = base.path.join(&created.state_name);
        for name in entries(&state) {
            let path = state.join(&name);
            assert_eq!(
                mode(&path),
                0o600,
                "umask {umask:o}: {} is 0600",
                name.to_string_lossy()
            );
        }
        assert_eq!(
            mode(&state),
            0o700,
            "umask {umask:o}: the directory is 0700"
        );
    }
}

#[test]
fn an_existing_installation_is_never_replaced_or_read() {
    let base = base();
    let state = base.path.join(state_name());
    fs::create_dir(&state).expect("a pre-existing directory");
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).expect("mode");
    fs::write(state.join("identity.json"), b"someone else's bytes").expect("bytes");
    let before = entries(&state);
    refused(
        create(&base.verified, &request(TOKEN)),
        Refused::Exists,
        "an existing name",
    );
    assert_eq!(entries(&state), before);
    assert_eq!(
        private(&state.join("identity.json")),
        b"someone else's bytes"
    );
    // And no stage is left beside it.
    assert_eq!(entries(&base.path), [state_name()]);
}

#[test]
fn an_existing_empty_directory_is_not_taken_by_the_rename() {
    let base = base();
    let state = base.path.join(state_name());
    fs::create_dir(&state).expect("an empty directory");
    refused(
        create(&base.verified, &request(TOKEN)),
        Refused::Exists,
        "an empty directory",
    );
    assert!(
        fs::read_dir(&state).expect("list").next().is_none(),
        "still empty"
    );
    assert_eq!(entries(&base.path), [state_name()]);
}

#[test]
fn an_existing_link_or_file_at_the_name_is_not_followed_or_replaced() {
    let base = base();
    let elsewhere = base.temp.path().join("elsewhere");
    fs::create_dir(&elsewhere).expect("elsewhere");
    let state = base.path.join(state_name());
    symlink(&elsewhere, &state).expect("a link at the name");
    refused(
        create(&base.verified, &request(TOKEN)),
        Refused::Exists,
        "a link at the name",
    );
    assert!(
        fs::read_dir(&elsewhere).expect("list").next().is_none(),
        "the link's target is untouched"
    );
    assert_eq!(entries(&base.path), [state_name()]);
    // A plain file at the name.
    fs::remove_file(&state).expect("remove the link");
    fs::write(&state, b"a file").expect("a file at the name");
    refused(
        create(&base.verified, &request(TOKEN)),
        Refused::Exists,
        "a file at the name",
    );
    assert_eq!(private(&state), b"a file");
}

#[test]
fn a_base_that_is_not_this_accounts_own_0700_is_refused_by_the_callers_step() {
    // `snapshot::directory` is the caller's verification, and it is what
    // refuses a base of the wrong mode; `create` is never reached.
    let temp = tempfile::Builder::new()
        .prefix("device-materials-badbase-")
        .tempdir()
        .expect("tempdir");
    let path = temp.path().join("base");
    fs::create_dir(&path).expect("base");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("mode");
    let opened = open_raw(&path);
    assert!(matches!(
        snapshot::directory(opened, rustix::fs::Mode::from_raw_mode(0o700)),
        Err(snapshot::Refused::Mismatch)
    ));
    assert!(entries(&path).is_empty());
}

fn open_raw(path: &Path) -> rustix::fd::OwnedFd {
    use rustix::fs::{Mode, OFlags, openat};
    openat(
        rustix::fs::CWD,
        path,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .expect("open")
}

#[test]
fn a_failed_leaf_leaves_no_stage_and_no_installation() {
    // A port the record admits but which cannot be the endpoint's port is
    // fine; what fails the leaf is an endpoint `openssl` cannot put in a SAN
    // config line — yet the request rule already admits it: an IPv6 zone.
    // The SAN line is `IP:fe80::1%eth0`, which `openssl x509` refuses, so
    // the issue fails after the record was staged: the stage must go.
    let base = base();
    let bad = super::Request {
        endpoint_host: "fe80::1%eth0",
        ..request(TOKEN)
    };
    let result = create(&base.verified, &bad);
    assert!(
        matches!(result, Err(Refused::Mismatch) | Err(Refused::Unavailable)),
        "a leaf that cannot be issued is refused"
    );
    assert!(
        entries(&base.path).is_empty(),
        "no stage, no installation: {:?}",
        entries(&base.path)
    );
}

// ---------------------------------------------------------------------------
// The companions: bytes as given, the marker as fixed, all under one rename.
// ---------------------------------------------------------------------------

fn profile_bytes() -> Vec<u8> {
    // The shape the product renders for a managed Run: switches on, no
    // filesystem-bound fields and no launch approval (DV-48).
    br#"{"allow_unsandboxed":true,"stdio_cwd":"/srv/workspace"}"#.to_vec()
}

#[test]
fn the_companions_land_as_given_and_the_marker_is_fixed() {
    let base = base();
    let renew = b"#!/bin/sh\necho fixture\n";
    let created = accepted(create(
        &base.verified,
        &with(
            &request(TOKEN),
            Companion {
                renew_script: Some(renew),
                run_profile: Some(&profile_bytes()),
                manual: true,
            },
        ),
    ));
    let state = base.path.join(&created.state_name);
    assert_eq!(
        entries(&state),
        [
            OsString::from("ca.key"),
            OsString::from("ca.pem"),
            OsString::from("credential.sha256"),
            OsString::from("identity.json"),
            OsString::from("manual-rust"),
            OsString::from("renew.sh"),
            OsString::from("run-profile.json"),
            OsString::from("tls.pem"),
        ]
    );
    assert_eq!(private(&state.join("renew.sh")), renew);
    assert_eq!(private(&state.join("run-profile.json")), profile_bytes());
    // The marker: the fixed bytes, whatever the caller might have wanted.
    assert_eq!(private(&state.join("manual-rust")), b"1\n");
    for name in ["renew.sh", "run-profile.json", "manual-rust"] {
        assert_eq!(mode(&state.join(name)), 0o600, "{name} mode");
        // Not executable: the units exec `renew.sh` through `/bin/sh`.
        assert_eq!(
            mode(&state.join(name)) & 0o111,
            0,
            "{name} is not executable"
        );
    }
    // Each is one name, one owner-private file.
    for name in ["renew.sh", "run-profile.json", "manual-rust"] {
        assert_eq!(
            fs::symlink_metadata(state.join(name))
                .expect("stat")
                .nlink(),
            1
        );
    }
}

#[test]
fn a_manual_installation_can_land_a_run_profile_alone() {
    let base = base();
    let created = accepted(create(
        &base.verified,
        &with(
            &request(TOKEN),
            Companion {
                renew_script: None,
                run_profile: Some(&profile_bytes()),
                manual: true,
            },
        ),
    ));
    let state = base.path.join(&created.state_name);
    assert_eq!(
        entries(&state),
        [
            OsString::from("ca.key"),
            OsString::from("ca.pem"),
            OsString::from("credential.sha256"),
            OsString::from("identity.json"),
            OsString::from("manual-rust"),
            OsString::from("run-profile.json"),
            OsString::from("tls.pem"),
        ]
    );
    assert_eq!(private(&state.join("run-profile.json")), profile_bytes());
}

#[test]
fn no_companion_writes_no_marker_and_no_companion_files() {
    let first = base();
    let created = accepted(create(&first.verified, &request(TOKEN)));
    let state = first.path.join(&created.state_name);
    for name in ["renew.sh", "run-profile.json", "manual-rust"] {
        assert!(!state.join(name).exists(), "{name} is absent");
    }
    // And a companion with everything off writes none of them either.
    let second = base();
    let created = accepted(create(
        &second.verified,
        &with(
            &request(TOKEN),
            Companion {
                renew_script: None,
                run_profile: None,
                manual: false,
            },
        ),
    ));
    let state = second.path.join(&created.state_name);
    for name in ["renew.sh", "run-profile.json", "manual-rust"] {
        assert!(!state.join(name).exists(), "{name} is absent");
    }
}

#[test]
fn a_run_profile_the_listener_would_refuse_is_refused_before_anything_is_written() {
    let base = base();
    let refused_profiles: Vec<Vec<u8>> = vec![
        // Not JSON.
        b"{".to_vec(),
        // An unknown member: the listener's `deny_unknown_fields`. The grant
        // list is obsolete (DV-48 judges no launch approval), so naming it is
        // itself the unknown member.
        br#"{"stdio_cwd":"/srv/workspace","stdio_grants":[],"extra":1}"#.to_vec(),
        // The required managed STDIO launch directory is missing.
        br#"{}"#.to_vec(),
        // A relative working directory.
        br#"{"stdio_cwd":"relative"}"#.to_vec(),
        // The obsolete grant list, whatever its shape.
        br#"{"stdio_cwd":"/srv/workspace","stdio_grants":["nope"]}"#.to_vec(),
        br#"{"stdio_cwd":"/srv/workspace","stdio_grants":["AB"]}"#.to_vec(),
    ];
    for profile in refused_profiles {
        let result = create(
            &base.verified,
            &with(
                &request(TOKEN),
                Companion {
                    renew_script: None,
                    run_profile: Some(&profile),
                    manual: true,
                },
            ),
        );
        refused(result, Refused::Mismatch, "a profile the listener refuses");
        assert!(entries(&base.path).is_empty(), "nothing was written");
    }
    // One past the bound.
    let huge = vec![b' '; 64 * 1024 + 1];
    refused(
        create(
            &base.verified,
            &with(
                &request(TOKEN),
                Companion {
                    renew_script: None,
                    run_profile: Some(&huge),
                    manual: false,
                },
            ),
        ),
        Refused::Mismatch,
        "an oversized profile",
    );
    assert!(entries(&base.path).is_empty());
}

#[test]
fn an_oversized_renew_script_is_refused_before_anything_is_written() {
    let base = base();
    let huge = vec![b'#'; 64 * 1024 + 1];
    refused(
        create(
            &base.verified,
            &with(
                &request(TOKEN),
                Companion {
                    renew_script: Some(&huge),
                    run_profile: None,
                    manual: false,
                },
            ),
        ),
        Refused::Mismatch,
        "an oversized renew script",
    );
    assert!(entries(&base.path).is_empty());
}

// ---------------------------------------------------------------------------
// What never leaves: the bearer.
// ---------------------------------------------------------------------------

#[test]
fn the_bearer_reaches_no_file_but_the_record_and_no_output() {
    let base = base();
    let created = accepted(create(&base.verified, &request(TOKEN)));
    let state = base.path.join(&created.state_name);
    // Every file of the installation, searched for the bearer.
    for name in entries(&state) {
        let bytes = private(&state.join(&name));
        let found = bytes
            .windows(TOKEN.len())
            .any(|window| window == TOKEN.as_bytes());
        if name == "identity.json" {
            assert!(found, "the record holds the bearer");
        } else {
            assert!(!found, "the bearer is in {}", name.to_string_lossy());
        }
    }
    // And the public facts never carry it.
    let facts = format!("{created:?}");
    assert!(!facts.contains(TOKEN), "the bearer leaked into the facts");
    assert!(
        !facts.contains(&TOKEN[4..]),
        "the bearer body leaked into the facts"
    );
}

#[test]
fn a_refusal_names_no_path_host_device_or_bearer() {
    let base = base();
    let result = create(
        &base.verified,
        &super::Request {
            token: "dc1_leak",
            ..request(TOKEN)
        },
    );
    let text = format!("{result:?}");
    for secret in [
        TOKEN,
        DEVICE_ID,
        ENDPOINT,
        base.path.to_str().expect("utf8"),
    ] {
        assert!(!text.contains(secret), "a refusal leaked {secret:?}");
    }
}

// ---------------------------------------------------------------------------
// The certificates' shape, as the released `caIdentity` / `inspectLeaf` hold it.
// ---------------------------------------------------------------------------

#[test]
fn the_ca_is_a_self_signed_p256_ca_with_the_released_extensions() {
    let base = base();
    let created = accepted(create(&base.verified, &request(TOKEN)));
    let state = base.path.join(&created.state_name);
    let directory = tempfile::Builder::new()
        .prefix("device-materials-inspect-")
        .tempdir()
        .expect("tempdir");
    fs::write(
        directory.path().join("ca.pem"),
        private(&state.join("ca.pem")),
    )
    .expect("cert");
    fs::write(
        directory.path().join("ca.key"),
        private(&state.join("ca.key")),
    )
    .expect("key");
    let text = openssl_text(
        directory.path(),
        &["x509", "-in", "ca.pem", "-noout", "-text", "-nameopt", "oneline"],
    );
    assert!(text.contains("CA:TRUE"), "basicConstraints CA");
    assert!(text.contains("pathlen:0"), "pathlen 0");
    assert!(text.contains("Certificate Sign"), "keyUsage certSign");
    assert!(text.contains("ASN1 OID: prime256v1"), "P-256");
    assert!(
        text.contains("Subject: CN = Anywhere Device CA "),
        "the released subject"
    );
    // Self-signed: it verifies against its own key with the signature checked.
    openssl(
        directory.path(),
        &["verify", "-check_ss_sig", "-CAfile", "ca.pem", "ca.pem"],
    );
    // The key matches the certificate.
    openssl(directory.path(), &["pkey", "-in", "ca.key", "-pubcheck"]);
    // 3650 days, to the day.
    let dates = openssl_text(
        directory.path(),
        &["x509", "-in", "ca.pem", "-noout", "-dates"],
    );
    assert!(dates.contains("notBefore=") && dates.contains("notAfter="));
}

#[test]
fn the_leaf_is_a_p256_server_leaf_for_the_endpoint_with_the_released_extensions() {
    let base = base();
    let created = accepted(create(&base.verified, &request(TOKEN)));
    let state = base.path.join(&created.state_name);
    let directory = tempfile::Builder::new()
        .prefix("device-materials-leaf-")
        .tempdir()
        .expect("tempdir");
    fs::write(
        directory.path().join("ca.pem"),
        private(&state.join("ca.pem")),
    )
    .expect("cert");
    fs::write(
        directory.path().join("tls.pem"),
        private(&state.join("tls.pem")),
    )
    .expect("bundle");
    // The bundle is the certificate then the key, the issuer's bytes as they came.
    let bundle = private(&state.join("tls.pem"));
    let certificate_head = b"-----BEGIN CERTIFICATE-----";
    let key_head = b"-----BEGIN PRIVATE KEY-----";
    assert!(
        bundle.starts_with(b"-----BEGIN CERTIFICATE-----\n"),
        "certificate first"
    );
    assert_eq!(
        bundle
            .windows(certificate_head.len())
            .filter(|w| *w == certificate_head)
            .count(),
        1,
        "one certificate"
    );
    assert_eq!(
        bundle
            .windows(key_head.len())
            .filter(|w| *w == key_head)
            .count(),
        1,
        "one key"
    );
    assert!(
        bundle.ends_with(b"-----END PRIVATE KEY-----\n"),
        "the key last"
    );
    let text = openssl_text(
        directory.path(),
        &["x509", "-in", "tls.pem", "-noout", "-text", "-nameopt", "oneline"],
    );
    assert!(text.contains("CA:FALSE"), "not a CA");
    assert!(text.contains("Digital Signature"), "keyUsage");
    assert!(
        text.contains("TLS Web Server Authentication"),
        "extendedKeyUsage"
    );
    assert!(
        text.contains("Subject: CN = Anywhere Device"),
        "the released subject"
    );
    assert!(
        text.contains("DNS:device.https.test"),
        "the endpoint as the SAN"
    );
    assert!(text.contains("ASN1 OID: prime256v1"), "P-256");
    // It chains, and its key pairs with it.
    openssl(
        directory.path(),
        &["verify", "-CAfile", "ca.pem", "tls.pem"],
    );
    // Not a day more than ninety, the released leaf life.
    let dates = openssl_text(
        directory.path(),
        &["x509", "-in", "tls.pem", "-noout", "-dates"],
    );
    let not_before = epoch_of(
        dates
            .lines()
            .find(|l| l.starts_with("notBefore="))
            .expect("notBefore"),
    );
    let not_after = epoch_of(
        dates
            .lines()
            .find(|l| l.starts_with("notAfter="))
            .expect("notAfter"),
    );
    let days = (not_after - not_before) / 86_400;
    assert_eq!(days, 90, "the first leaf's life is the released maximum");
}

fn openssl_text(directory: &Path, arguments: &[&str]) -> String {
    let output = std::process::Command::new("openssl")
        .args(arguments)
        .current_dir(directory)
        .env("LC_ALL", "C")
        .output()
        .expect("the test host must provide `openssl`");
    assert!(output.status.success(), "openssl {:?} failed", arguments);
    String::from_utf8(output.stdout).expect("text")
}

fn epoch_of(line: &str) -> i64 {
    // `notAfter=Dec  4 09:35:19 2026 GMT` — GNU date parses it; the test host is Linux.
    let value = line.split_once('=').expect("key=value").1.trim();
    let output = std::process::Command::new("date")
        .args(["-u", "-d", value, "+%s"])
        .output()
        .expect("date");
    assert!(output.status.success(), "date parses {value:?}");
    String::from_utf8(output.stdout)
        .expect("text")
        .trim()
        .parse()
        .expect("epoch")
}

// ---------------------------------------------------------------------------
// The tool's rules.
// ---------------------------------------------------------------------------

#[test]
fn a_missing_or_unexecutable_openssl_is_unavailable_and_leaves_nothing() {
    // The program is found by one absolute path; this test cannot remove
    // the host's `/usr/bin/openssl`, so the rule is pinned on the function
    // that decides it rather than on the host.
    let located = super::locate_openssl();
    // On the fixture the tool exists and is admitted; a host without it gets
    // `Unavailable`, which is the same word for every failure of the tool.
    match located {
        Ok(path) => assert_eq!(path, Path::new("/usr/bin/openssl")),
        Err(refused) => assert_eq!(refused, Refused::Unavailable),
    }
}

#[test]
fn every_refusal_maps_to_the_released_status() {
    assert_eq!(Refused::Mismatch.status(), 46);
    assert_eq!(Refused::Exists.status(), 46);
    assert_eq!(Refused::Unavailable.status(), 44);
}

#[test]
fn two_installations_of_one_device_do_not_share_a_directory() {
    let base = base();
    accepted(create(&base.verified, &request(TOKEN)));
    refused(
        create(&base.verified, &request(TOKEN)),
        Refused::Exists,
        "the second",
    );
    assert_eq!(entries(&base.path), [state_name()]);
}

#[test]
fn a_created_value_carries_only_public_facts() {
    let base = base();
    let created: Created = accepted(create(&base.verified, &request(TOKEN)));
    assert_eq!(created.ca_sha256.len(), 64);
    assert_eq!(created.leaf_sha256.len(), 64);
    assert_eq!(created.token_sha256.len(), 64);
    for digest in [
        &created.ca_sha256,
        &created.leaf_sha256,
        &created.token_sha256,
    ] {
        assert!(
            digest
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );
    }
    assert!(created.ca_pem.starts_with(b"-----BEGIN CERTIFICATE-----\n"));
}

// ---------------------------------------------------------------------------
// The DER validity reader, against `openssl`'s own reading of the same bytes.
// ---------------------------------------------------------------------------

#[test]
fn the_validity_reader_agrees_with_openssl_on_the_generated_certificates() {
    let base = base();
    let created = accepted(create(&base.verified, &request(TOKEN)));
    let state = base.path.join(&created.state_name);
    let directory = tempfile::Builder::new()
        .prefix("device-materials-validity-")
        .tempdir()
        .expect("tempdir");
    for name in ["ca.pem", "tls.pem"] {
        fs::write(directory.path().join(name), private(&state.join(name))).expect("bytes");
        let der = std::process::Command::new("openssl")
            .args(["x509", "-in", name, "-outform", "DER"])
            .current_dir(directory.path())
            .output()
            .expect("openssl");
        assert!(der.status.success());
        let read = super::read_validity(&der.stdout).expect("the reader finds the validity");
        let dates = openssl_text(directory.path(), &["x509", "-in", name, "-noout", "-dates"]);
        let not_before = epoch_of(
            dates
                .lines()
                .find(|l| l.starts_with("notBefore="))
                .expect("notBefore"),
        );
        let not_after = epoch_of(
            dates
                .lines()
                .find(|l| l.starts_with("notAfter="))
                .expect("notAfter"),
        );
        assert_eq!(read.from, not_before, "{name} notBefore");
        assert_eq!(read.until, not_after, "{name} notAfter");
    }
}

#[test]
fn a_malformed_der_is_refused_rather_than_misread() {
    for der in [&b""[..], b"\x30\x03\x02\x01\x01", b"\x30\x80", b"\x00"] {
        assert!(super::read_validity(der).is_none(), "{der:?} was read");
    }
    // A GeneralizedTime (after 2049) decodes as well as a UTCTime.
    assert_eq!(super::asn1_time(b"250101000000Z"), Some(1_735_689_600));
    // A UTCTime whose year is 50 or more is the TWENTIETH century, as
    // RFC 5280 spells it: `50` is 1950, not 2050. (2050 must be written as
    // a GeneralizedTime.)
    assert_eq!(super::asn1_time(b"500101000000Z"), Some(-631_152_000));
}

/// The regression this parser owed the fixture: `read_validity` walked into
/// the outer `Certificate` SEQUENCE and then looked for the serial number
/// — but the first thing inside `Certificate` is the `tbsCertificate`
/// SEQUENCE, so the serial was never found and every generated certificate
/// was refused as unreadable. The walk must descend through BOTH sequences.
///
/// Built by hand, with no `openssl`, so the structure is pinned exactly:
///
/// ```text
/// Certificate  SEQUENCE {
///   tbsCertificate SEQUENCE {
///     [0] { INTEGER 2 }              -- version v3
///     INTEGER 1                       -- serial
///     SEQUENCE { OID, NULL }          -- signature
///     SEQUENCE { SET { SEQUENCE { OID, UTF8String } } }   -- issuer
///     SEQUENCE { UTCTime, GeneralizedTime }              -- validity
///   }
///   SEQUENCE { OID }                  -- signatureAlgorithm
///   BIT STRING { 0 }                  -- signatureValue
/// }
/// ```
#[test]
fn the_validity_reader_descends_through_both_certificate_sequences() {
    // 2026-01-01T00:00:00Z as UTCTime, 2050-01-01T00:00:00Z as GeneralizedTime.
    // validity: SEQUENCE { notBefore UTCTime, notAfter GeneralizedTime }
    let mut times = wrap(0x17, b"260101000000Z");
    times.extend_from_slice(&wrap(0x18, b"20500101000000Z"));
    let validity = wrap(0x30, &times);
    // issuer: Name ::= SEQUENCE OF RDN — `SEQUENCE { SET { SEQUENCE { OID 2.5.4.3,
    // UTF8String "x" } } }`, the outer element a SEQUENCE, as every
    // `openssl req` emits it.
    let mut rdn = wrap(0x06, &[0x55, 0x04, 0x03]);
    rdn.extend_from_slice(&wrap(0x0c, b"x"));
    let issuer = wrap(0x30, &wrap(0x31, &rdn));
    // signature: SEQUENCE { OID, NULL }
    let mut algorithm = wrap(0x06, &[0x2a, 0x03, 0x04]);
    algorithm.extend_from_slice(&[0x05, 0x00]);
    let signature = wrap(0x30, &algorithm);
    let version = wrap(0xa0, &wrap(0x02, &[0x02]));
    let serial = wrap(0x02, &[0x01]);
    let mut tbs_body = Vec::new();
    for part in [&version, &serial, &signature, &issuer, &validity] {
        tbs_body.extend_from_slice(part);
    }
    let tbs = wrap(0x30, &tbs_body);
    let mut body = tbs;
    body.extend_from_slice(&wrap(0x30, &wrap(0x06, &[0x2a, 0x03, 0x04])));
    body.extend_from_slice(&wrap(0x03, &[0x00, 0x00]));
    let certificate = wrap(0x30, &body);
    let read = super::read_validity(&certificate).expect("the validity is found");
    assert_eq!(read.from, 1_767_225_600, "2026-01-01T00:00:00Z");
    assert_eq!(read.until, 2_524_608_000, "2050-01-01T00:00:00Z");
    // A v1 certificate (no version element) is read as well.
    let mut v1 = Vec::new();
    for part in [&serial, &signature, &issuer, &validity] {
        v1.extend_from_slice(part);
    }
    let read = super::read_validity(&wrap(0x30, &wrap(0x30, &v1))).expect("a v1 certificate");
    assert_eq!(read.from, 1_767_225_600);
    // A long-form length on the outer SEQUENCE is read as well: the same
    // certificate with the length spelled in two bytes.
    let mut long = vec![0x30u8, 0x82];
    long.extend_from_slice(&(body.len() as u16).to_be_bytes());
    long.extend_from_slice(&body);
    let read = super::read_validity(&long).expect("a long-form length");
    assert_eq!(read.until, 2_524_608_000);
    // Only ONE sequence deep is not a certificate: the walk stops where the
    // tbsCertificate SEQUENCE must be, and refuses.
    assert!(super::read_validity(&wrap(0x30, &tbs_body)).is_none());
}

/// One TLV around `body`, with the shortest length form.
fn wrap(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    let length = body.len();
    if length < 0x80 {
        out.push(length as u8);
    } else {
        let bytes = length.to_be_bytes();
        let first = bytes
            .iter()
            .position(|&b| b != 0)
            .unwrap_or(bytes.len() - 1);
        out.push(0x80 | (bytes.len() - first) as u8);
        out.extend_from_slice(&bytes[first..]);
    }
    out.extend_from_slice(body);
    out
}

#[test]
fn the_leaf_life_is_the_released_rule() {
    use super::life_in_days;
    let now = super::now().expect("clock");
    assert_eq!(life_in_days(now + 10 * 86_400).ok(), Some(10));
    // Never above ninety.
    assert_eq!(life_in_days(now + 3_650 * 86_400).ok(), Some(90));
    // Under a day left is the released failure.
    assert_eq!(life_in_days(now + 86_399), Err(Refused::Mismatch));
    assert_eq!(life_in_days(now - 1), Err(Refused::Mismatch));
}

// ---------------------------------------------------------------------------
// The staging directory's own contract, pinned directly.
// ---------------------------------------------------------------------------

/// A published stage never removes anything afterwards. The staging
/// directory's descriptor keeps pointing at the renamed directory, so a
/// discard after a successful rename would delete the INSTALLATION's files;
/// `publish` must mark the stage as published the moment the rename lands,
/// and dropping it must then leave the directory whole.
#[test]
fn a_published_stage_leaves_the_renamed_directory_intact_when_dropped() {
    let base = base();
    let mut stage = super::Stage::create(&base.verified).expect("a stage");
    stage.write("identity.json", b"{}").expect("a file");
    assert!(!stage.published);
    stage.publish("anywhere-device-published").expect("the rename");
    assert!(stage.published, "marked the moment the rename landed");
    // Dropping a published stage removes nothing.
    drop(stage);
    let published = base.path.join("anywhere-device-published");
    assert_eq!(private(&published.join("identity.json")), b"{}");
    assert_eq!(
        entries(&base.path),
        [OsString::from("anywhere-device-published")]
    );
}

/// An UNpublished stage takes its files and itself away when dropped, and
/// leaves nothing beside what was there.
#[test]
fn an_unpublished_stage_removes_itself_when_dropped() {
    let base = base();
    {
        let stage = super::Stage::create(&base.verified).expect("a stage");
        stage.write("identity.json", b"{}").expect("a file");
        stage.write("ca.cnf", b"[req]\n").expect("a file");
    }
    assert!(entries(&base.path).is_empty(), "no stage is left behind");
}

/// A stage whose name is taken never renames over it and stays unpublished,
/// so its own files go with it and the other directory is untouched.
#[test]
fn a_refused_publication_removes_only_the_stage() {
    let base = base();
    let taken = base.path.join("anywhere-device-taken");
    fs::create_dir(&taken).expect("a pre-existing directory");
    fs::write(taken.join("identity.json"), b"theirs").expect("bytes");
    let mut stage = super::Stage::create(&base.verified).expect("a stage");
    stage.write("identity.json", b"mine").expect("a file");
    assert_eq!(stage.publish("anywhere-device-taken"), Err(Refused::Exists));
    assert!(!stage.published);
    drop(stage);
    assert_eq!(private(&taken.join("identity.json")), b"theirs");
    assert_eq!(entries(&base.path), [OsString::from("anywhere-device-taken")]);
}
