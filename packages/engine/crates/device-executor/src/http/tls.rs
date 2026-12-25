//! The Device HTTPS listener. TLS terminates here; the v11 request that comes
//! out is routed and authorized exactly like a loopback plaintext request, so
//! the transport adds no identity of its own.
//!
//! The pair comes to the listener in one of two shapes, and the two are kept
//! apart on purpose:
//!
//! * **Two files** (`--tls-cert-file`, `--tls-key-file`). The certificate is
//!   public material and may be installed world-readable; the private key is
//!   read with the same owner-private rules as the credential digest. The
//!   certificate file may hold `CERTIFICATE` blocks only and the key file
//!   exactly one key and nothing else, so a combined file can never pose as
//!   "the certificate" and publish a key with it.
//! * **One bundle** (`--tls-bundle-file`): the leaf, any chain above it, and
//!   exactly one private key matching the leaf, in one OWNER-PRIVATE file, read
//!   through one descriptor. There is no public file in this shape, which is
//!   the only reason a combined file is acceptable here. It is what an
//!   installation already keeps as `tls.pem`: the certificate then its key,
//!   byte for byte as the issuer wrote them.
//!
//! The two shapes are mutually exclusive: naming both is an argument error, and
//! accepting the bundle never loosens what the two-file shape refuses.
//!
//! No failure names a path or quotes file content: a supervisor learns that the
//! material is unusable, never what it contained.

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::{fs::File, io::Read, os::unix::fs::MetadataExt};

use rustls::pki_types::{
    CertificateDer, PrivateKeyDer,
    pem::{PemObject, SectionKind},
};
use tokio_rustls::{Accept, TlsAcceptor};

use super::{StartupError, credentials::private_config};

/// A handshake that has not completed by this point is a stalled or hostile
/// peer. It loses its connection slot instead of holding it.
pub(super) const HANDSHAKE_LIMIT: Duration = Duration::from_secs(10);
/// Matches the largest `tls_ca_pem` a caller may declare (DV-39).
pub(super) const MAX_CERTIFICATE_BYTES: u64 = 64 * 1024;
pub(super) const MAX_KEY_BYTES: u64 = 16 * 1024;
/// A bundle is one certificate (plus any chain) and one key, so it is bounded
/// by what those two are bounded by together.
pub(super) const MAX_BUNDLE_BYTES: u64 = MAX_CERTIFICATE_BYTES + MAX_KEY_BYTES;

/// Where the listener's certificate and private key come from.
#[derive(Debug)]
pub(super) enum Materials {
    /// A public certificate file and an owner-private key file.
    Pair { cert: PathBuf, key: PathBuf },
    /// One owner-private file holding the leaf, any chain, and the key.
    Bundle(PathBuf),
}

impl Materials {
    /// `None` when no TLS argument was supplied. The two shapes are mutually
    /// exclusive and each must be complete: a half-written pair, or a bundle
    /// beside a pair, is an argument error like any other.
    pub(super) fn parse(
        cert: Option<OsString>,
        key: Option<OsString>,
        bundle: Option<OsString>,
    ) -> Result<Option<Self>, StartupError> {
        match (cert, key, bundle) {
            (None, None, None) => Ok(None),
            (None, None, Some(bundle)) => Ok(Some(Self::Bundle(PathBuf::from(bundle)))),
            (Some(cert), Some(key), None) => Ok(Some(Self::Pair {
                cert: PathBuf::from(cert),
                key: PathBuf::from(key),
            })),
            _ => Err(StartupError::Arguments),
        }
    }
}

/// A loaded acceptor. Construction performs every check that can fail, so a
/// listener that starts accepting never fails per connection for configuration.
#[derive(Clone)]
pub(super) struct Acceptor(Arc<TlsAcceptor>);

/// Names the type only. The configuration holds the private key and is never
/// printed, not even by a debugger-style `{:?}` in a test assertion.
impl std::fmt::Debug for Acceptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Acceptor")
    }
}

impl Acceptor {
    pub(super) fn load(materials: &Materials) -> Result<Self, LoadError> {
        let (chain, key) = match materials {
            Materials::Pair { cert, key } => {
                let certificate = public_file(cert, MAX_CERTIFICATE_BYTES)?;
                let key = private_config(key, MAX_KEY_BYTES).map_err(|_| LoadError)?;
                (chain(&certificate)?, private_key(&key)?)
            }
            Materials::Bundle(path) => bundle(&private_config(path, MAX_BUNDLE_BYTES).map_err(|_| LoadError)?)?,
        };
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| LoadError)?
        .with_no_client_auth()
        // rustls pairs the key with the END-ENTITY certificate, `chain[0]`, and
        // fails when the two do not match. That is the mismatch refusal for both
        // shapes, and it is why neither parser has to compare keys itself.
        .with_single_cert(chain, key)
        .map_err(|_| LoadError)?;
        Ok(Self(Arc::new(TlsAcceptor::from(Arc::new(config)))))
    }

    pub(super) fn accept(&self, stream: tokio::net::TcpStream) -> Accept<tokio::net::TcpStream> {
        self.0.accept(stream)
    }
}

/// Every way loading can fail. The single variant carries no data on purpose:
/// there is nothing a supervisor could act on that is safe to print.
#[derive(Debug)]
pub(super) struct LoadError;

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Device HTTP TLS requires a valid certificate and its matching private key")
    }
}

/// Only `CERTIFICATE` blocks, leaf first. Anything else in the file, including
/// a bundled private key, makes the certificate unusable.
fn chain(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, LoadError> {
    let chain: Vec<CertificateDer<'static>> = blocks(pem)?
        .into_iter()
        .map(|(kind, der)| match kind {
            SectionKind::Certificate => Ok(CertificateDer::from(der)),
            _ => Err(LoadError),
        })
        .collect::<Result<_, _>>()?;
    if chain.is_empty() {
        return Err(LoadError);
    }
    Ok(chain)
}

/// Exactly one private key and nothing else. The key file is held to a strict
/// shape on purpose: if it could also carry the certificate, an operator could
/// install one combined world-readable file as "the certificate" and publish
/// the private key with it.
fn private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, LoadError> {
    let mut key = None;
    for (kind, der) in blocks(pem)? {
        let parsed = match kind {
            SectionKind::RsaPrivateKey => PrivateKeyDer::Pkcs1(der.into()),
            SectionKind::PrivateKey => PrivateKeyDer::Pkcs8(der.into()),
            SectionKind::EcPrivateKey => PrivateKeyDer::Sec1(der.into()),
            _ => return Err(LoadError),
        };
        if key.replace(parsed).is_some() {
            return Err(LoadError);
        }
    }
    key.ok_or(LoadError)
}

/// One owner-private bundle: the leaf certificate first, any chain above it,
/// and exactly one private key. The key may come before or after the
/// certificates — an installation writes certificate then key, but PEM does
/// not order sections and the listener has no reason to care — and text
/// between sections is ignored as PEM permits. Anything else is refused: a
/// second key, a section that is neither certificate nor key, or a bundle
/// with no certificate or no key at all.
///
/// This is deliberately NOT a loosening of [`chain`] or [`private_key`]. Those
/// two still refuse a combined file, because the two-file shape has a public
/// certificate file. A bundle has none: the whole file is owner-private, so a
/// combined file here publishes nothing.
fn bundle(pem: &[u8]) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), LoadError> {
    let mut chain = Vec::new();
    let mut key = None;
    for (kind, der) in blocks(pem)? {
        match kind {
            SectionKind::Certificate => chain.push(CertificateDer::from(der)),
            SectionKind::RsaPrivateKey
            | SectionKind::PrivateKey
            | SectionKind::EcPrivateKey => {
                let parsed = match kind {
                    SectionKind::RsaPrivateKey => PrivateKeyDer::Pkcs1(der.into()),
                    SectionKind::PrivateKey => PrivateKeyDer::Pkcs8(der.into()),
                    _ => PrivateKeyDer::Sec1(der.into()),
                };
                if key.replace(parsed).is_some() {
                    return Err(LoadError);
                }
            }
            _ => return Err(LoadError),
        }
    }
    match (chain.is_empty(), key) {
        (false, Some(key)) => Ok((chain, key)),
        _ => Err(LoadError),
    }
}

/// Identify the exact leaf of a released installation, validating the pair
/// with the same key loader as the listener before it can be used for a probe.
#[cfg(target_os = "linux")]
pub(super) fn installed_leaf_sha256(pem: &[u8]) -> Result<String, LoadError> {
    use sha2::{Digest, Sha256};

    let (chain, key) = bundle(pem)?;
    let [leaf] = chain.as_slice() else { return Err(LoadError) };
    let digest = format!("{:x}", Sha256::digest(leaf.as_ref()));
    rustls::sign::CertifiedKey::from_der(chain, key, &rustls::crypto::ring::default_provider())
        .map_err(|_| LoadError)?;
    Ok(digest)
}

/// Decode every PEM section with its label. Text outside sections is ignored,
/// as PEM permits; a section that fails to decode fails the whole file.
fn blocks(pem: &[u8]) -> Result<Vec<(SectionKind, Vec<u8>)>, LoadError> {
    <(SectionKind, Vec<u8>)>::pem_slice_iter(pem)
        .map(|section| section.map_err(|_| LoadError))
        .collect()
}

/// Read a public ordinary file. Unlike [`private_config`] the owner is not
/// restricted and the group and other bits may grant reads: a certificate is
/// installed world-readable, often by another account, like any CA bundle.
/// What a certificate must never allow is a write by the group or anyone
/// else, because whoever can replace it can replace the Device's identity.
/// The checks describe the descriptor that is read, so a concurrent swap of
/// the path is not what gets parsed.
fn public_file(path: &Path, limit: u64) -> Result<Vec<u8>, LoadError> {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        use rustix::fs::{Mode, OFlags, open};

        let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
        let file = File::from(open(path, flags, Mode::empty()).map_err(|_| LoadError)?);
        let facts = file.metadata().map_err(|_| LoadError)?;
        if !facts.is_file() || facts.mode() & 0o022 != 0 {
            return Err(LoadError);
        }
        let mut bytes = Vec::new();
        file.take(limit + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| LoadError)?;
        if bytes.len() as u64 > limit {
            return Err(LoadError);
        }
        Ok(bytes)
    }
    // The write-by-group-or-other refusal is a security-descriptor fact on a
    // host without POSIX mode bits: a certificate may be readable by every
    // account (it is public material) but must not be writable by any but its
    // owner. The Job crate's one descriptor reader answers "private", which
    // is a stricter question and would refuse a legitimate world-readable
    // certificate; so until a second, exact "not writable by others" reader
    // exists there, the certificate is refused rather than read unchecked or
    // refused for the wrong reason. A bundle needs no certificate file and is
    // not affected: it goes through `private_config` alone.
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (path, limit);
        Err(LoadError)
    }
}

/// Kept next to the loader so a reader can see the pairing was checked here.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_certificate_file_holds_only_certificates() {
        assert!(chain(b"").is_err());
        assert!(chain(b"not pem").is_err());
        assert_eq!(chain(CERTIFICATE).unwrap().len(), 1);
        assert!(chain(KEY).is_err(), "a key in the certificate file is refused");
        assert!(chain(&[CERTIFICATE, KEY].concat()).is_err());
    }

    #[test]
    fn a_key_file_holds_exactly_one_private_key_and_nothing_else() {
        assert!(private_key(b"").is_err());
        assert!(private_key(CERTIFICATE).is_err());
        assert!(private_key(KEY).is_ok());
        assert!(private_key(&[KEY, KEY].concat()).is_err());
        assert!(
            private_key(&[KEY, CERTIFICATE].concat()).is_err(),
            "a certificate in the key file would let one combined file pose as both"
        );
    }

    // Synthetic, structure-only PEM: real material is generated per test run.
    const CERTIFICATE: &[u8] = b"-----BEGIN CERTIFICATE-----\nMAA=\n-----END CERTIFICATE-----\n";
    const KEY: &[u8] = b"-----BEGIN PRIVATE KEY-----\nMAA=\n-----END PRIVATE KEY-----\n";

    #[test]
    fn a_bundle_holds_certificates_and_exactly_one_key() {
        // The shape an installation writes: certificate, then key.
        let (chain, key) = bundle(&[CERTIFICATE, KEY].concat()).unwrap();
        assert_eq!(chain.len(), 1);
        assert!(matches!(key, PrivateKeyDer::Pkcs8(_)));
        // Key first is just as acceptable: PEM does not order its sections.
        assert!(bundle(&[KEY, CERTIFICATE].concat()).is_ok());
        // A chain above the leaf: leaf first, then its issuer, then the key.
        let chained = bundle(&[CERTIFICATE, CERTIFICATE, KEY].concat()).unwrap();
        assert_eq!(chained.0.len(), 2);
    }

    #[test]
    fn a_bundle_refuses_what_the_pair_shape_refuses() {
        assert!(bundle(b"").is_err(), "empty");
        assert!(bundle(CERTIFICATE).is_err(), "no key");
        assert!(bundle(KEY).is_err(), "no certificate");
        assert!(
            bundle(&[CERTIFICATE, KEY, KEY].concat()).is_err(),
            "two keys: which one is the listener's would be a guess"
        );
        let crl = b"-----BEGIN X509 CRL-----\nMAA=\n-----END X509 CRL-----\n";
        assert!(
            bundle(&[CERTIFICATE, KEY, crl].concat()).is_err(),
            "a section that is neither certificate nor key"
        );
    }

    #[test]
    fn the_pair_shape_is_not_loosened_by_the_bundle_shape() {
        // The two-file parsers still refuse a combined file, bundle or not.
        assert!(chain(&[CERTIFICATE, KEY].concat()).is_err());
        assert!(private_key(&[CERTIFICATE, KEY].concat()).is_err());
        // And the two shapes may not be named together.
        let path = |text: &str| Some(OsString::from(text));
        assert!(matches!(
            Materials::parse(path("c"), path("k"), path("b")),
            Err(StartupError::Arguments)
        ));
        assert!(matches!(
            Materials::parse(path("c"), None, path("b")),
            Err(StartupError::Arguments)
        ));
        assert!(matches!(
            Materials::parse(None, path("k"), path("b")),
            Err(StartupError::Arguments)
        ));
        assert!(matches!(Materials::parse(None, None, path("b")), Ok(Some(Materials::Bundle(_)))));
        assert!(matches!(Materials::parse(None, None, None), Ok(None)));
    }
}
