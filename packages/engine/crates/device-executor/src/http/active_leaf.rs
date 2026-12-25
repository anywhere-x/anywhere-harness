//! The active leaf of a RUNNING HTTPS Device, taken from the handshake.
//!
//! Under a direct `ExecStart` no supervisor stands between systemd and the
//! Device, so nothing is left to answer the one question renewal has: is the
//! leaf this process loaded still the leaf on disk? The listener reads its
//! pair once at start-up and never re-reads it, so the file on disk and the
//! certificate a caller actually sees can drift apart. This is the client
//! that sees what a caller sees.
//!
//! It is a one-shot MANAGEMENT SUBCOMMAND for the same account, run beside
//! the listener by whoever renews the leaf. It is not a v11 operation, adds
//! nothing to the contract digest, and is reached by no engine or runtime.
//!
//! What it proves, and only what it proves:
//!
//! ```text
//! anywhere-device active-leaf --address LOOPBACK_IP:PORT --ca-file PATH
//!                         --endpoint-host NAME --device-id ID
//!                         --expect-leaf-sha256 SHA256
//! ```
//!
//! It connects to `address` (loopback only: renewal runs on the same host),
//! completes a TLS handshake trusting ONLY the CA in `ca-file`, and verifies
//! the name `endpoint-host` against the presented leaf. It then reads the
//! leaf **from the completed handshake** — never from a file on disk — and
//! compares its SHA-256 with the expected fingerprint. A bare `GET
//! /v1/device/identity` must name `device-id`, so another service on the
//! same port cannot be mistaken for the Device.
//!
//! # Three outcomes, kept apart on purpose
//!
//! | Exit | Meaning | What a caller may conclude |
//! |---|---|---|
//! | `0` | The service presents exactly the expected leaf. | Nothing to do. |
//! | [`MISMATCH`] | Handshake, CA, name and identity ALL held, and the leaf is a DIFFERENT one. | The running leaf is stale: a restart would load the expected one. |
//! | [`UNCONFIRMED`] | Anything else: no connection, wrong CA, wrong name, wrong identity, timeout, bad arguments. | **Nothing.** The service may be healthy; do not restart on this. |
//!
//! A caller MUST NOT treat a nonzero exit as "needs restart". Only
//! [`MISMATCH`] is a confirmed fact about which leaf is serving;
//! [`UNCONFIRMED`] means this command could not establish one.
//!
//! # What this does NOT guarantee (a caller's obligation)
//!
//! The name check here is webpki's, which **accepts a wildcard SAN** such as
//! `*.example.com`. (It never falls back to the common name: webpki reads
//! the SAN alone, so that is structural.) The released installer's
//! `inspectLeaf` is stricter — `checkHost(host, { subject: 'never',
//! wildcards: false })`. So the EXPECTED fingerprint a caller passes must
//! come from a leaf whose name was already verified exactly, by the
//! installer's own rule. A wildcard leaf can then never be the expected
//! fingerprint, and can never satisfy the equality this command is built on.
//! This command confirms an expected leaf; it does not replace that
//! verification, and must never be the only name check a leaf receives.

use std::{
    ffi::OsString,
    io::Read,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

// The upgrade-authentication probe a management transaction runs against the
// SAME running HTTPS listener. It lives under this module because it is the
// same client (same connector, same roots rule, same leaf-from-the-handshake
// read) with one more step: an authenticated `capabilities` call. Its
// production callers are the management subcommands (`confirm-run`, `upgrade`,
// `install-manual`, `manual-start/stop/upgrade`), reached through
// `install_management`; it is not reached by this subcommand's `dispatch`, and
// adds nothing to the contract digest.
pub mod upgrade_auth;

use super::wire::hex;
use rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Exit status of a CONFIRMED mismatch: the service is up, authenticated
/// against the fixed CA, named correctly, the right Device — and serving a
/// different leaf than the one expected.
pub const MISMATCH: i32 = 3;
/// Exit status of every outcome that establishes nothing.
pub const UNCONFIRMED: i32 = 4;

/// One bound for the connect, the handshake, the identity read and the
/// whole exchange together: the listener's own handshake limit, so renewal
/// waits no longer than a caller would.
pub const LIMIT: Duration = Duration::from_secs(10);

pub const USAGE: &str = "anywhere-device active-leaf --address LOOPBACK_IP:PORT --ca-file PATH \
--endpoint-host NAME --device-id ID --expect-leaf-sha256 SHA256";

/// The identity document is four short fields; anything larger is not one.
const MAX_IDENTITY_BYTES: usize = 4096;
const IDENTITY_PATH: &str = "/v1/device/identity";

/// One fixed line per way this can end without a confirmed fact. None names
/// a path, a host or a fingerprint: a log learns that the check could not be
/// made, never what the material was.
///
/// [`upgrade_auth`] reports through the same four variants, so a caller maps
/// one vocabulary for both checks and neither learns anything about the
/// other's material.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    /// A malformed command line, an unusable CA file, or a non-loopback
    /// address: answered with the usage line.
    Arguments,
    /// The listener could not be reached, or the exchange exceeded [`LIMIT`].
    Unreachable,
    /// The handshake did not complete against the fixed CA and name.
    Unverified,
    /// A completed handshake, but not with the expected Device.
    WrongDevice,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Arguments => USAGE,
            Self::Unreachable => "Device active leaf could not be reached within its limit",
            Self::Unverified => "Device active leaf was not verified against the given CA and name",
            Self::WrongDevice => "Device active leaf belongs to a different Device",
        })
    }
}

/// The caller's fixed expectations. Every field is required; nothing has a
/// default, because a default would be a guess about which leaf is expected.
#[derive(Debug)]
pub struct Expectation {
    address: SocketAddr,
    /// The one CA the leaf must chain to.
    roots: Arc<rustls::RootCertStore>,
    /// The name the leaf must be valid for.
    name: ServerName<'static>,
    device_id: String,
    /// The SHA-256 of the DER of the leaf the caller already verified.
    expected: [u8; 32],
}

impl Expectation {
    /// Parse and validate the whole command line, reading the CA file, before
    /// any connection exists.
    pub fn parse(
        address: Option<OsString>,
        ca_file: Option<OsString>,
        endpoint_host: Option<OsString>,
        device_id: Option<OsString>,
        expected: Option<OsString>,
    ) -> Result<Self, Refused> {
        let (Some(address), Some(ca_file), Some(host), Some(device_id), Some(expected)) =
            (address, ca_file, endpoint_host, device_id, expected)
        else {
            return Err(Refused::Arguments);
        };
        // Loopback only. Renewal runs on the listener's own host, and an
        // address anywhere else would turn a management check into a client
        // for arbitrary peers.
        let address: SocketAddr = address
            .to_str()
            .and_then(|text| text.parse().ok())
            .filter(|address: &SocketAddr| address.ip().is_loopback())
            .ok_or(Refused::Arguments)?;
        // An IP literal becomes `IpAddress`; anything else a `DnsName`. Both
        // are verified against the SAN alone (see the module comment).
        let name =
            ServerName::try_from(host.into_string().map_err(|_| Refused::Arguments)?.as_str())
                .map_err(|_| Refused::Arguments)?
                .to_owned();
        let device_id = device_id.into_string().map_err(|_| Refused::Arguments)?;
        if !super::wire::id(&device_id) {
            return Err(Refused::Arguments);
        }
        let expected = expected.into_string().map_err(|_| Refused::Arguments)?;
        if !super::wire::digest(&expected) {
            return Err(Refused::Arguments);
        }
        let mut digest = [0u8; 32];
        for (index, byte) in digest.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&expected[index * 2..index * 2 + 2], 16)
                .map_err(|_| Refused::Arguments)?;
        }
        Ok(Self {
            address,
            roots: Arc::new(roots(&PathBuf::from(ca_file))?),
            name,
            device_id,
            expected: digest,
        })
    }

    /// The fingerprint the caller asked to confirm, as 64 lower-case hex
    /// digits: the text the installer publishes for a leaf (its
    /// `fingerprint256` without colons, lower case).
    pub fn expected(&self) -> String {
        hex(&self.expected)
    }
}

/// The outcome of one check, carrying the running leaf's fingerprint on
/// every path: the leaf was seen in both cases, and a caller that records
/// what it confirmed should record what it saw.
#[derive(Debug, PartialEq, Eq)]
pub enum Observed {
    /// The service presents the expected leaf; this is its fingerprint.
    Matches([u8; 32]),
    /// The service is verified and presents ANOTHER leaf: this one.
    Differs([u8; 32]),
}

impl Observed {
    /// The exit status the caller branches on. Only [`Self::Differs`] is a
    /// confirmed fact that the running leaf is stale.
    pub fn exit(&self) -> i32 {
        match self {
            Self::Matches(_) => 0,
            Self::Differs(_) => MISMATCH,
        }
    }

    /// The fingerprint that was seen, as 64 lower-case hex digits.
    pub fn fingerprint(&self) -> String {
        match self {
            Self::Matches(seen) | Self::Differs(seen) => hex(seen),
        }
    }
}

/// Run the check and return what was established, or why nothing was.
pub async fn check(expectation: &Expectation) -> Result<Observed, Refused> {
    let verified = tokio::time::timeout(LIMIT, exchange(expectation))
        .await
        .map_err(|_| Refused::Unreachable)??;
    Ok(if verified == expectation.expected {
        Observed::Matches(verified)
    } else {
        Observed::Differs(verified)
    })
}

/// Connect, handshake, read the leaf from the handshake, and confirm the
/// Device identity — under one deadline, so a peer that stalls at any step
/// costs the caller exactly [`LIMIT`] and no more.
async fn exchange(expectation: &Expectation) -> Result<[u8; 32], Refused> {
    let connector = connector(Arc::clone(&expectation.roots))?;
    let stream = tokio::net::TcpStream::connect(expectation.address)
        .await
        .map_err(|_| Refused::Unreachable)?;
    let mut stream = connector
        .connect(expectation.name.clone(), stream)
        .await
        .map_err(|_| Refused::Unverified)?;
    // The leaf exactly as the peer presented it in THIS handshake: the first
    // certificate of the chain rustls received and verified. Nothing here
    // opens a file.
    let (_, state) = stream.get_ref();
    let leaf = state
        .peer_certificates()
        .and_then(|chain| chain.first())
        .ok_or(Refused::Unverified)?;
    let verified: [u8; 32] = Sha256::digest(leaf.as_ref()).into();
    // Only now, with the peer authenticated, ask it who it is.
    if identity(&mut stream, expectation.address).await?.device_id != expectation.device_id {
        return Err(Refused::WrongDevice);
    }
    Ok(verified)
}

/// A client that trusts exactly the given roots, and otherwise applies
/// webpki's standard validity, usage and name checks.
///
/// Shared with [`upgrade_auth`], which must trust exactly what this check
/// trusts before it ever sends a bearer.
pub(crate) fn connector(
    roots: Arc<rustls::RootCertStore>,
) -> Result<tokio_rustls::TlsConnector, Refused> {
    let verifier = rustls::client::WebPkiServerVerifier::builder(roots)
        .build()
        .map_err(|_| Refused::Unverified)?;
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| Refused::Unverified)?
    .dangerous()
    .with_custom_certificate_verifier(verifier)
    .with_no_client_auth();
    Ok(tokio_rustls::TlsConnector::from(Arc::new(config)))
}

/// The identity document, with only the field this check reads.
#[derive(serde::Deserialize)]
struct Identity {
    device_id: String,
}

/// The identity route and its byte bound, shared with [`upgrade_auth`],
/// which reads the same anonymous document with more fields bound to it.
pub(crate) const IDENTITY_ROUTE: &str = IDENTITY_PATH;
pub(crate) const IDENTITY_BYTES: usize = MAX_IDENTITY_BYTES;

/// One anonymous `GET /v1/device/identity`, bounded in bytes. No bearer is
/// sent: this command holds no credential, and the identity route needs none.
async fn identity(
    stream: &mut tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
    address: SocketAddr,
) -> Result<Identity, Refused> {
    let request =
        format!("GET {IDENTITY_PATH} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|_| Refused::Unreachable)?;
    // Read to EOF: the Device answers and closes, so the document is whole
    // exactly when the stream ends. Past the bound it is not an identity.
    let mut response = Vec::new();
    stream
        .take(MAX_IDENTITY_BYTES as u64 + 1)
        .read_to_end(&mut response)
        .await
        .map_err(|_| Refused::Unreachable)?;
    if response.len() > MAX_IDENTITY_BYTES {
        return Err(Refused::Unreachable);
    }
    let text = std::str::from_utf8(&response).map_err(|_| Refused::WrongDevice)?;
    let (head, body) = text.split_once("\r\n\r\n").ok_or(Refused::WrongDevice)?;
    if !head.starts_with("HTTP/1.1 200") {
        return Err(Refused::WrongDevice);
    }
    serde_json::from_str(body).map_err(|_| Refused::WrongDevice)
}

/// Read a public certificate file with the listener's own rule for public
/// material: an ordinary file, not a link, not writable by group or other —
/// whoever could replace the CA could vouch for any leaf. Checked on the
/// descriptor that is read, so a concurrent swap is not what gets parsed.
///
/// Shared with [`upgrade_auth`]: the CA a management transaction trusts for
/// the authenticated call is held to the same rule as the one renewal trusts.
pub(crate) fn roots(path: &Path) -> Result<rustls::RootCertStore, Refused> {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        use rustix::fs::{Mode, OFlags, open};
        use std::os::unix::fs::MetadataExt;

        let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
        let file =
            std::fs::File::from(open(path, flags, Mode::empty()).map_err(|_| Refused::Arguments)?);
        let facts = file.metadata().map_err(|_| Refused::Arguments)?;
        if !facts.is_file() || facts.mode() & 0o022 != 0 {
            return Err(Refused::Arguments);
        }
        let mut bytes = Vec::new();
        file.take(super::tls::MAX_CERTIFICATE_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| Refused::Arguments)?;
        if bytes.len() as u64 > super::tls::MAX_CERTIFICATE_BYTES {
            return Err(Refused::Arguments);
        }
        let mut roots = rustls::RootCertStore::empty();
        // Every CERTIFICATE block is an anchor. A file with none, or with a
        // block that does not decode, names no CA and is refused.
        let mut any = false;
        for section in CertificateDer::pem_slice_iter(&bytes) {
            roots
                .add(section.map_err(|_| Refused::Arguments)?)
                .map_err(|_| Refused::Arguments)?;
            any = true;
        }
        if !any {
            return Err(Refused::Arguments);
        }
        Ok(roots)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        // The write-by-group-or-other refusal is a POSIX mode-bit fact; a
        // host without those bits cannot make that check, so the CA is
        // refused rather than read unchecked.
        let _ = path;
        Err(Refused::Arguments)
    }
}


/// The binary's dispatch for this subcommand: every argument after
/// `active-leaf`, consumed as flag/value pairs exactly as given. Public for
/// the one caller that owns process dispatch (`bin/anywhere-device.rs`) and
/// for nothing else; the module itself stays private to `http`.
///
/// On a confirmed fact stdout carries exactly one line — the fingerprint of
/// the leaf actually serving — and the exit status says which fact it is. On
/// a refusal stdout stays empty and the status is [`UNCONFIRMED`].
pub fn dispatch(mut args: impl Iterator<Item = OsString>) -> ExitCode {
    let fields = from_arguments(&mut args);
    let outcome = fields.and_then(|[address, ca_file, endpoint_host, device_id, expected]| {
        Expectation::parse(address, ca_file, endpoint_host, device_id, expected)
    });
    let outcome = match outcome {
        Err(error) => Err(error),
        Ok(expectation) => block_on(check(&expectation)),
    };
    report(outcome)
}

/// The command line as five named slots, before any value is validated. An
/// unknown flag, a repeated flag, or a flag without a value is refused here,
/// exactly as the listener refuses a malformed line of its own.
fn from_arguments(
    args: &mut impl Iterator<Item = OsString>,
) -> Result<[Option<OsString>; 5], Refused> {
    let mut fields: [Option<OsString>; 5] = Default::default();
    while let Some(flag) = args.next() {
        let slot = match flag.to_str() {
            Some("--address") => &mut fields[0],
            Some("--ca-file") => &mut fields[1],
            Some("--endpoint-host") => &mut fields[2],
            Some("--device-id") => &mut fields[3],
            Some("--expect-leaf-sha256") => &mut fields[4],
            _ => return Err(Refused::Arguments),
        };
        if slot.is_some() {
            return Err(Refused::Arguments);
        }
        *slot = Some(args.next().ok_or(Refused::Arguments)?);
    }
    Ok(fields)
}

/// One bounded exchange on a runtime that lives exactly as long as it does,
/// built the way the listener builds its own.
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a current-thread runtime with every driver always builds")
        .block_on(future)
}

/// The one place this subcommand writes. A confirmed fact is one line on
/// stdout with the status that names it; a refusal is one fixed line on
/// stderr and nothing on stdout. The three statuses become the process's
/// exit code here, once, and nowhere else.
fn report(result: Result<Observed, Refused>) -> ExitCode {
    let status = match result {
        Ok(observed) => {
            println!("{}", observed.fingerprint());
            observed.exit()
        }
        Err(error) => {
            eprintln!("{error}");
            UNCONFIRMED
        }
    };
    // The statuses are the three constants above, all of which fit; a status
    // that did not would be a programming error, not an outcome to encode.
    ExitCode::from(u8::try_from(status).expect("an active-leaf status is 0, 3 or 4"))
}
