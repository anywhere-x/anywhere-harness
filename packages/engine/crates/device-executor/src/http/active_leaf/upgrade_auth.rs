//! The upgrade-authentication probe: ONE authenticated `capabilities` call
//! against the running HTTPS Device, made only after the listener has proved
//! which leaf and which Runtime instance it is.
//!
//! This is the Rust form of the installer's own `authenticateUpgradeRuntime`
//! step (`ssh-device-persistent-runtime.ts`, `manualRuntimeAuthenticationProgram`), for a host
//! that runs no Node. A management transaction runs it after it has started
//! — or switched, or rolled back to — a Runtime and is about to declare the
//! result. What it establishes, and only what it establishes:
//!
//! 1. **The peer is the one the caller already trusts.** The connection is
//!    loopback only, the handshake trusts ONLY the CA the caller names, and
//!    the leaf must carry the name the caller expects. Then, and this is the
//!    rule the whole module is built around: the leaf's SHA-256 — read from
//!    the completed handshake, never from a file — must equal the fingerprint
//!    of the leaf the caller read from disk. **That comparison completes
//!    before any HTTP byte, let alone the bearer, leaves this process.** A
//!    peer presenting any other leaf is refused without ever learning that a
//!    credential exists.
//! 2. **The anonymous identity and the authenticated receipt come from ONE
//!    Runtime.** The anonymous `GET /v1/device/identity` names a
//!    `runtime_instance_id`; the authenticated `capabilities` request pins
//!    that very id, and the listener itself refuses the request if the
//!    instance behind the port changed in between. The receipt is checked
//!    against the anonymous identity again on the way out. A restart between
//!    the two calls is therefore refused, never mistaken for success.
//! 3. **The receipt is about the request this probe made.** Same `request_id`
//!    (a fresh id), same `operation`, and the `request_fingerprint` the
//!    listener reports equals the DV-29 fingerprint this crate computes from
//!    the same original request (`crate::fingerprint`).
//! 4. **The Runtime is the one the caller is about to declare.** Expected
//!    device id, protocol 11, the contract digest the anonymous identity
//!    announced (and the one this build carries), and a non-empty Shell declaration.
//!
//! # The management subcommands are its callers
//!
//! Every management subcommand that proves a Runtime — `confirm-run`,
//! `install-manual`, `manual-start`/`manual-stop`/`manual-upgrade` and
//! `upgrade` — reaches [`authenticate`] (or its blocking sibling) through
//! [`Target::anchored`], which binds the trust anchor to a CA the caller
//! already trusts by fingerprint. No engine, runtime or v11 operation calls
//! this module, and it adds nothing to the contract digest.
//!
//! # The one CA, bound by its fingerprint
//!
//! [`Target::new`] trusts whatever `active_leaf::roots` finds in a file: every
//! CERTIFICATE block becomes an anchor, and nothing checks WHICH CA it is.
//! That is right for `active-leaf`, whose caller has just read the file and
//! whose question is only "which leaf is serving". It is not enough before a
//! bearer is sent. A management transaction that authenticates against the
//! installation must trust exactly the CA the product already trusts, so
//! [`Anchor::bind`] holds the installation to three things at once, all on
//! ONE set of bytes: the material holds exactly one certificate; the SHA-256
//! of that certificate's DER equals the fingerprint the caller supplied; and
//! the root store the handshake trusts is built from that same DER, so the CA
//! that is hashed is the CA that vouches, with no second read between them.
//!
//! `Anchor::bind` takes BYTES, not a path, on purpose. The caller owns how
//! the installation's material is read — `install_management` opens `ca.pem`
//! through the very descriptor it validated the state directory on, under
//! the released owner-private `0600` rule — and this module never re-opens a
//! path, so the bytes that are hashed and trusted are the bytes that were
//! read under that rule.
//!
//! # The bearer never leaves this module's inputs
//!
//! `Bearer` holds the credential. It derives neither `Debug` nor `Clone`,
//! has no accessor, and is consumed by the call: there is nothing to print,
//! log, clone into a task or put on a command line. `Target` and `Proof`
//! carry only public facts. Nothing here writes to stdout or stderr; the
//! caller decides what to report, and every refusal is a fixed word.

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};

use getrandom::fill;
use rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::{Refused, connector, roots};
use crate::http::wire::hex;
use crate::{
    fingerprint::{AuthIdentity, Projection},
    strict_json::{self, Numbers},
};

/// The one bound on every network step: connect, handshake, the anonymous
/// read, the authenticated write and read. The listener's own handshake
/// limit, so a transaction waits no longer than a caller would.
pub const LIMIT: std::time::Duration = std::time::Duration::from_secs(10);

/// The released program's bound on a `capabilities` receipt: 64 KiB.
pub(crate) const MAX_RECEIPT_BYTES: usize = 64 * 1024;
/// The released program's prefix for an upgrade request id.
const REQUEST_PREFIX: &str = "anywhere-upgrade-";
/// The released record's token rule: `dc1_` then 43 URL-safe base64 characters.
const TOKEN_PREFIX: &str = "dc1_";
const TOKEN_BODY: usize = 43;

const OPERATION_PATH: &str = "/v1/device";
const PROTOCOL_VERSION: u32 = 11;

/// The credential a management transaction holds, and nothing else.
///
/// Constructed from the caller's private input only. It is moved into
/// [`authenticate`], which is the only code that ever sees it, and it is
/// dropped there: nothing returns it, logs it or copies it.
pub struct Bearer {
    credential: String,
}

/// The ONE CA a management transaction trusts, bound to the fingerprint the
/// caller already trusts it by.
///
/// Built from bytes the caller read under its own rule ([`Anchor::bind`]);
/// this type never opens a path. It holds the parsed certificate and the root
/// store made from it, so a [`Target`] built with it trusts exactly this CA
/// and nothing else — not a second block in the file, not the system store.
pub struct Anchor {
    der: CertificateDer<'static>,
    roots: Arc<rustls::RootCertStore>,
}

impl Anchor {
    /// Bind installation material to `expected_sha256`: the material must be
    /// PEM holding EXACTLY one CERTIFICATE, whose DER hashes to the given
    /// 64 lower-case hex digits. The same DER is then the root store.
    ///
    /// Every refusal is [`Refused::Arguments`]: the material or the
    /// fingerprint is not what the caller said it was, and nothing here
    /// names which, so a caller's report cannot leak either.
    pub fn bind(pem: &[u8], expected_sha256: &str) -> Result<Self, Refused> {
        if !super::super::wire::digest(expected_sha256) {
            return Err(Refused::Arguments);
        }
        let mut expected = [0u8; 32];
        for (index, byte) in expected.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&expected_sha256[index * 2..index * 2 + 2], 16)
                .map_err(|_| Refused::Arguments)?;
        }
        // Exactly one certificate, and it must decode: a file with none, with
        // a block that does not parse, or with a second block (which would be
        // a second CA) names no single CA and is refused.
        let mut blocks = CertificateDer::pem_slice_iter(pem);
        let der = blocks
            .next()
            .ok_or(Refused::Arguments)?
            .map_err(|_| Refused::Arguments)?;
        if blocks.next().is_some() {
            return Err(Refused::Arguments);
        }
        // The fingerprint is of the DER that was just decoded, and the root
        // store is built from that same value: there is no second read.
        let served: [u8; 32] = Sha256::digest(der.as_ref()).into();
        if served != expected {
            return Err(Refused::Arguments);
        }
        let mut roots = rustls::RootCertStore::empty();
        roots.add(der.clone()).map_err(|_| Refused::Arguments)?;
        Ok(Self {
            der,
            roots: Arc::new(roots),
        })
    }

    /// The SHA-256 of the bound CA's DER, as 64 lower-case hex digits. Equal
    /// to the fingerprint it was bound to, by construction.
    pub fn sha256(&self) -> String {
        hex(<Sha256 as Digest>::digest(self.der.as_ref()))
    }

    /// Verify the installed bundle against the same trust anchor and name
    /// used by the listener confirmation. This does not contact the Runtime.
    #[cfg(target_os = "linux")]
    pub(crate) fn verify_bundle(&self, bundle: &[u8], endpoint_host: &str) -> Result<(), Refused> {
        use rustls::{client::danger::ServerCertVerifier, pki_types::UnixTime};

        super::super::tls::installed_leaf_sha256(bundle).map_err(|_| Refused::Unverified)?;
        let mut chain = CertificateDer::pem_slice_iter(bundle);
        let leaf = chain.next().ok_or(Refused::Unverified)?.map_err(|_| Refused::Unverified)?;
        let intermediates = chain.collect::<Result<Vec<_>, _>>().map_err(|_| Refused::Unverified)?;
        let name = ServerName::try_from(endpoint_host).map_err(|_| Refused::Arguments)?;
        let verifier = rustls::client::WebPkiServerVerifier::builder_with_provider(
            Arc::clone(&self.roots), Arc::new(rustls::crypto::ring::default_provider()),
        ).build().map_err(|_| Refused::Unverified)?;
        verifier.verify_server_cert(&leaf, &intermediates, &name, &[], UnixTime::now())
            .map(|_| ()).map_err(|_| Refused::Unverified)
    }

    /// How many anchors the handshake will trust. Always exactly one for an
    /// `Anchor`; exposed so a caller can assert it without reaching in.
    pub fn anchors(&self) -> usize {
        self.roots.len()
    }
}

/// Where the probe connects and what it must find there. Every field is
/// supplied by the caller; nothing has a default, because a default would be
/// a guess about which Runtime the caller is about to declare.
pub struct Target {
    address: SocketAddr,
    /// The one CA the leaf must chain to.
    roots: Arc<rustls::RootCertStore>,
    /// The name the leaf must be valid for.
    name: ServerName<'static>,
    device_id: String,
    /// The SHA-256 of the DER of the leaf on disk, the one a restart would load.
    expected_leaf: [u8; 32],
    /// The contract digest the caller is upgrading to, which the anonymous
    /// identity must announce and the receipt must confirm.
    expected_contract: String,
    /// The authenticated instance observed before the switch, when known.
    previous_instance: Option<String>,
}

/// What the probe established: public facts only, for a transaction to
/// compare or print. Never a credential. `Serialize` so a management
/// subcommand can print it as one JSON line; every field is public, so
/// serialization cannot carry anything the type does not already show.
#[derive(Debug, PartialEq, Eq, serde::Serialize)]
pub struct Proof {
    /// The leaf that served, as 64 lower-case hex digits.
    pub leaf_sha256: String,
    pub device_id: String,
    pub runtime_instance_id: String,
    pub contract_digest: String,
    pub kind: String,
    /// The request id the probe generated, which the receipt echoed.
    pub request_id: String,
    /// The DV-29 fingerprint, which the receipt echoed.
    pub request_fingerprint: String,
}

impl Bearer {
    /// The listener verifies the SHA-256 of what is sent, so the text here
    /// must be the bearer itself — the `token` of the installation record.
    /// The released token rule is applied before any connection exists: a
    /// text that breaks it could never authenticate.
    pub fn new(credential: String) -> Result<Self, Refused> {
        if !(credential.len() == TOKEN_PREFIX.len() + TOKEN_BODY
            && credential.starts_with(TOKEN_PREFIX)
            && credential[TOKEN_PREFIX.len()..]
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')))
        {
            return Err(Refused::Arguments);
        }
        Ok(Self { credential })
    }

    /// Whether `text` is a shape this build could ever send, for a caller
    /// that wants to know before it decides to hold one.
    pub fn accepts(text: &str) -> bool {
        text.len() == TOKEN_PREFIX.len() + TOKEN_BODY
            && text.starts_with(TOKEN_PREFIX)
            && text[TOKEN_PREFIX.len()..]
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    }
}

impl Target {
    /// Validate and load everything before any connection exists, exactly as
    /// `active_leaf::Expectation::parse` does: loopback only, a well-formed
    /// name, the listener's own id and digest rules, and a CA file held to
    /// the listener's rule for public material.
    pub fn new(
        address: SocketAddr,
        ca_file: &Path,
        endpoint_host: &str,
        device_id: &str,
        expected_leaf_sha256: &str,
        expected_contract_digest: &str,
    ) -> Result<Self, Refused> {
        // Loopback only. The transaction runs on the listener's own host, and
        // an address anywhere else would turn a management probe into a
        // client that sends a bearer to an arbitrary peer.
        let (name, device_id, expected_leaf, expected_contract) = validated(
            address,
            endpoint_host,
            device_id,
            expected_leaf_sha256,
            expected_contract_digest,
        )?;
        // The CA file is read by the listener's rule for public material; the
        // argument rules above are shared with `anchored`.
        Ok(Self {
            address,
            roots: Arc::new(roots(&PathBuf::from(ca_file))?),
            name,
            device_id,
            expected_leaf,
            expected_contract,
            previous_instance: None,
        })
    }

    /// Validate everything but the CA, and bind the ONE CA the caller already
    /// trusts by fingerprint ([`Anchor`]). This is the constructor a
    /// management transaction uses before it sends a bearer: the address is
    /// still loopback only, the name, device id and both digests are held to
    /// the same rules as [`Self::new`], and nothing can be trusted beyond the
    /// anchor — no file is opened here at all.
    pub fn anchored(
        address: SocketAddr,
        anchor: Anchor,
        endpoint_host: &str,
        device_id: &str,
        expected_leaf_sha256: &str,
        expected_contract_digest: &str,
    ) -> Result<Self, Refused> {
        let (name, device_id, expected_leaf, expected_contract) = validated(
            address,
            endpoint_host,
            device_id,
            expected_leaf_sha256,
            expected_contract_digest,
        )?;
        Ok(Self {
            address,
            roots: anchor.roots,
            name,
            device_id,
            expected_leaf,
            expected_contract,
            previous_instance: None,
        })
    }

    /// Require the serving Runtime to differ from the one observed before a switch.
    #[cfg(target_os = "linux")]
    pub(crate) fn after_instance(mut self, previous: String) -> Result<Self, Refused> {
        if !super::super::wire::id(&previous) {
            return Err(Refused::Arguments);
        }
        self.previous_instance = Some(previous);
        Ok(self)
    }

    /// The leaf the caller expects to be serving, as 64 lower-case hex digits.
    pub fn expected_leaf(&self) -> String {
        hex(&self.expected_leaf)
    }

    /// The contract digest the caller expects the Runtime to carry.
    pub fn expected_contract(&self) -> &str {
        &self.expected_contract
    }

    /// How many roots this target's handshake trusts. One for a target built
    /// through [`Self::anchored`]; a caller asserts it rather than assuming.
    pub fn anchors(&self) -> usize {
        self.roots.len()
    }
}

/// The argument rules every [`Target`] holds, CA aside: loopback only, a
/// well-formed name, the listener's own id and digest rules. Shared by both
/// constructors so neither can be looser than the other.
fn validated(
    address: SocketAddr,
    endpoint_host: &str,
    device_id: &str,
    expected_leaf_sha256: &str,
    expected_contract_digest: &str,
) -> Result<(ServerName<'static>, String, [u8; 32], String), Refused> {
    // Loopback only. The transaction runs on the listener's own host, and
    // an address anywhere else would turn a management probe into a client
    // that sends a bearer to an arbitrary peer.
    if !address.ip().is_loopback() {
        return Err(Refused::Arguments);
    }
    let name = ServerName::try_from(endpoint_host.to_owned()).map_err(|_| Refused::Arguments)?;
    if !super::super::wire::id(device_id)
        || !super::super::wire::digest(expected_leaf_sha256)
        || !super::super::wire::digest(expected_contract_digest)
    {
        return Err(Refused::Arguments);
    }
    let mut expected_leaf = [0u8; 32];
    for (index, byte) in expected_leaf.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&expected_leaf_sha256[index * 2..index * 2 + 2], 16)
            .map_err(|_| Refused::Arguments)?;
    }
    Ok((
        name,
        device_id.to_owned(),
        expected_leaf,
        expected_contract_digest.to_owned(),
    ))
}

/// One fresh request id in the released program's shape: its prefix and 32
/// hex digits from the operating system's random source.
fn request_id() -> Result<String, Refused> {
    let mut nonce = [0u8; 16];
    fill(&mut nonce).map_err(|_| Refused::Arguments)?;
    Ok(format!(
        "{REQUEST_PREFIX}{:032x}",
        u128::from_be_bytes(nonce)
    ))
}

/// The v11 request exactly as the released program builds it, with the
/// instance the anonymous identity named pinned into it. The caller's
/// credential is placed in the envelope and nowhere else.
fn request(target: &Target, bearer: &Bearer, instance: &str, request_id: &str) -> Value {
    Value::Object(Map::from_iter([
        ("protocol_version".to_owned(), PROTOCOL_VERSION.into()),
        ("device_id".to_owned(), target.device_id.clone().into()),
        ("runtime_instance_id".to_owned(), instance.to_owned().into()),
        ("request_id".to_owned(), request_id.to_owned().into()),
        ("operation".to_owned(), "capabilities".to_owned().into()),
        ("params".to_owned(), serde_json::json!({"probe_sandbox": true})),
        (
            "authorization".to_owned(),
            Value::Object(Map::from_iter([
                ("stage".to_owned(), "device_dispatch".into()),
                ("transport".to_owned(), "http".into()),
                (
                    "auth_context".to_owned(),
                    Value::Object(Map::from_iter([
                        ("kind".to_owned(), "direct_device".into()),
                        (
                            "authorization_context_id".to_owned(),
                            request_id.to_owned().into(),
                        ),
                    ])),
                ),
                (
                    "device_auth".to_owned(),
                    Value::Object(Map::from_iter([
                        ("scheme".to_owned(), "bearer".into()),
                        ("credential".to_owned(), bearer.credential.clone().into()),
                    ])),
                ),
            ])),
        ),
    ]))
}

/// The DV-29 fingerprint of the request this probe sends, computed by the
/// one projection both Device bindings use, so the comparison with the
/// receipt is against the listener's own algorithm rather than a copy.
///
/// The request is this module's own [`request`], so every key is present by
/// construction; a key that is not is refused rather than defaulted.
fn fingerprint(request: &Value) -> Result<String, Refused> {
    let text = |key: &str| {
        request
            .get(key)
            .and_then(Value::as_str)
            .ok_or(Refused::Arguments)
    };
    let params = match request.get("params") {
        Some(Value::Object(params)) => params,
        _ => return Err(Refused::Arguments),
    };
    let context = || {
        request
            .get("authorization")
            .and_then(|authorization| authorization.get("auth_context"))
            .and_then(|context| context.get("authorization_context_id"))
            .and_then(Value::as_str)
            .ok_or(Refused::Arguments)
    };
    Projection {
        protocol_version: PROTOCOL_VERSION,
        device_id: Some(text("device_id")?),
        runtime_instance_id: Some(text("runtime_instance_id")?),
        request_id: text("request_id")?,
        operation: text("operation")?,
        params,
        admission_clock_id: None,
        admission_sample_id: None,
        admission_deadline_at: None,
        auth_identity: AuthIdentity::direct_device(context()?, None),
    }
    .digest()
    .map_err(|_| Refused::Arguments)
}


/// The anonymous identity, with every field the probe binds.
#[derive(serde::Deserialize)]
struct Handshake {
    protocol_version: u32,
    device_id: String,
    runtime_instance_id: String,
    contract_digest: String,
}

/// Run the probe once: connect, prove the leaf, read the anonymous identity,
/// then send the bearer in one authenticated `capabilities` request and
/// check the receipt against everything already established. One deadline
/// covers the whole exchange.
pub async fn authenticate(target: &Target, bearer: Bearer) -> Result<Proof, Refused> {
    tokio::time::timeout(LIMIT, exchange(target, bearer))
        .await
        .map_err(|_| Refused::Unreachable)?
}

/// [`authenticate`] for a synchronous caller — the one-shot management
/// subcommand, which has no runtime of its own. One bounded exchange on a
/// runtime that lives exactly as long as it does, built the way the listener
/// builds its own. The future is not `Send`-bound beyond what it needs, and
/// the runtime is dropped, with every connection it held, before this
/// returns: nothing outlives the call.
pub fn authenticate_blocking(target: &Target, bearer: Bearer) -> Result<Proof, Refused> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a current-thread runtime with every driver always builds")
        .block_on(authenticate(target, bearer))
}

async fn exchange(target: &Target, bearer: Bearer) -> Result<Proof, Refused> {
    // ---- The anonymous identity ----------------------------------------
    // A first connection: the leaf is proved before a byte is written, then
    // the anonymous route is asked who it is. No bearer yet.
    let (handshake, served) = anonymous(target).await?;
    if handshake.device_id != target.device_id
        || handshake.protocol_version != PROTOCOL_VERSION
        || handshake.contract_digest != target.expected_contract
        || target.previous_instance.as_deref() == Some(handshake.runtime_instance_id.as_str())
    {
        return Err(Refused::WrongDevice);
    }

    // ---- The authenticated call ----------------------------------------
    // The listener closes after one reply, so the authenticated call is a
    // SECOND connection — a second handshake, whose leaf is proved again
    // before the bearer leaves this process. It must be the same leaf the
    // anonymous identity was read over; a listener that changed its leaf
    // between the two calls is not the one that was just asked.
    let mut stream = connect(target).await?;
    let (second, _) = leaf_of(&stream);
    if second != served {
        return Err(Refused::Unverified);
    }
    let request_id = request_id()?;
    let wire = request(target, &bearer, &handshake.runtime_instance_id, &request_id);
    let fingerprint = fingerprint(&wire)?;
    let receipt = authenticated(&mut stream, target.address, &wire).await?;
    verify(
        receipt,
        target,
        &handshake,
        &request_id,
        &fingerprint,
        served,
    )
}

/// Connect, complete the handshake against the fixed CA and name, and read
/// the leaf from that handshake.
///
/// The leaf exactly as the peer presented it in THIS handshake: the first
/// certificate of the chain rustls received and verified. Nothing here opens
/// a file. It is compared with the caller's expected fingerprint HERE,
/// before the stream is returned, so no caller can write to a peer that has
/// not already proved it serves the expected leaf.
async fn connect(
    target: &Target,
) -> Result<tokio_rustls::client::TlsStream<tokio::net::TcpStream>, Refused> {
    let connector = connector(Arc::clone(&target.roots))?;
    let stream = tokio::net::TcpStream::connect(target.address)
        .await
        .map_err(|_| Refused::Unreachable)?;
    let stream = connector
        .connect(target.name.clone(), stream)
        .await
        .map_err(|_| Refused::Unverified)?;
    let (served, _) = leaf_of(&stream);
    if served != target.expected_leaf {
        return Err(Refused::Unverified);
    }
    Ok(stream)
}

/// The SHA-256 of the DER of the leaf the peer presented in the completed
/// handshake behind `stream`, and the leaf itself.
fn leaf_of(
    stream: &tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
) -> ([u8; 32], rustls::pki_types::CertificateDer<'static>) {
    let (_, state) = stream.get_ref();
    let leaf = state
        .peer_certificates()
        .and_then(|chain| chain.first())
        .cloned()
        .expect("a completed rustls client handshake always carries the peer's leaf");
    (Sha256::digest(leaf.as_ref()).into(), leaf)
}

/// The anonymous identity over one fresh verified connection.
async fn anonymous(target: &Target) -> Result<(Handshake, [u8; 32]), Refused> {
    let mut stream = connect(target).await?;
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        super::IDENTITY_ROUTE,
        target.address
    );
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|_| Refused::Unreachable)?;
    let served = leaf_of(&stream).0;
    let handshake: Handshake = read(&mut stream, super::IDENTITY_BYTES)
        .await?
        .ok_or(Refused::WrongDevice)?;
    Ok((handshake, served))
}

/// One `POST /v1/device` with the caller's bearer, bounded in bytes.
async fn authenticated(
    stream: &mut tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
    address: SocketAddr,
    wire: &Value,
) -> Result<Value, Refused> {
    let body = serde_json::to_vec(wire).map_err(|_| Refused::Arguments)?;
    let head = format!(
        "POST {OPERATION_PATH} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream
        .write_all(head.as_bytes())
        .await
        .map_err(|_| Refused::Unreachable)?;
    stream
        .write_all(&body)
        .await
        .map_err(|_| Refused::Unreachable)?;
    read(stream, MAX_RECEIPT_BYTES)
        .await?
        .ok_or(Refused::WrongDevice)
}

/// Read one HTTP/1.1 response to EOF under `limit` bytes and return its JSON
/// body, or `None` when the status is not 200. Reading to EOF is what the
/// listener's `Connection: close` makes exact: the body is whole exactly
/// when the stream ends. Past the limit it is not a document this probe reads.
async fn read<T: serde::de::DeserializeOwned>(
    stream: &mut tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
    limit: usize,
) -> Result<Option<T>, Refused> {
    let mut response = Vec::new();
    stream
        .take(limit as u64 + 1)
        .read_to_end(&mut response)
        .await
        .map_err(|_| Refused::Unreachable)?;
    if response.len() > limit {
        return Err(Refused::Unreachable);
    }
    let text = std::str::from_utf8(&response).map_err(|_| Refused::WrongDevice)?;
    let (head, body) = text.split_once("\r\n\r\n").ok_or(Refused::WrongDevice)?;
    if !head.starts_with("HTTP/1.1 200") {
        return Ok(None);
    }
    // The Device's own JSON rules: a duplicate member is refused, where a
    // lenient parser would silently keep the last one. The document is then
    // decoded from the validated value, so `T` sees exactly what the wire said.
    let raw: &serde_json::value::RawValue =
        serde_json::from_str(body).map_err(|_| Refused::WrongDevice)?;
    let value = strict_json::decode(raw, Numbers::Device).map_err(|_| Refused::WrongDevice)?;
    serde_json::from_value(value)
        .map(Some)
        .map_err(|_| Refused::WrongDevice)
}

/// Hold the receipt to everything the probe already established.
fn verify(
    receipt: Value,
    target: &Target,
    handshake: &Handshake,
    request_id: &str,
    fingerprint: &str,
    served: [u8; 32],
) -> Result<Proof, Refused> {
    let text = |key: &str| receipt.get(key).and_then(Value::as_str);
    if receipt.get("state").and_then(Value::as_str) != Some("completed")
        || text("device_id") != Some(target.device_id.as_str())
        || text("runtime_instance_id") != Some(handshake.runtime_instance_id.as_str())
        || text("request_id") != Some(request_id)
        || text("operation") != Some("capabilities")
        || text("request_fingerprint") != Some(fingerprint)
    {
        return Err(Refused::WrongDevice);
    }
    let Some(facts) = receipt.get("result") else {
        return Err(Refused::WrongDevice);
    };
    let fact = |key: &str| facts.get(key).and_then(Value::as_str);
    if fact("device_id") != Some(target.device_id.as_str())
        || fact("runtime_instance_id") != Some(handshake.runtime_instance_id.as_str())
        || fact("contract_digest") != Some(target.expected_contract.as_str())
        || fact("shell").is_none_or(|shell| shell.trim().is_empty() || shell.chars().any(char::is_control))
    {
        return Err(Refused::WrongDevice);
    }
    Ok(Proof {
        leaf_sha256: hex(&served),
        device_id: target.device_id.clone(),
        runtime_instance_id: handshake.runtime_instance_id.clone(),
        contract_digest: target.expected_contract.clone(),
        kind: "run".to_owned(),
        request_id: request_id.to_owned(),
        request_fingerprint: fingerprint.to_owned(),
    })
}
