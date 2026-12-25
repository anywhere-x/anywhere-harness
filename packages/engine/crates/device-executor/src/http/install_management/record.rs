//! The identity record of a released persistent HTTPS installation, read only.
//!
//! A released installation keeps its identity in `<state>/identity.json`,
//! written once by the installer and read back by every later management
//! action. The released reader is `loadRecord` in the Node management program
//! (`ssh-device-persistent-runtime.ts`): it opens the file with the
//! owner-private rules of `readPrivate`, parses it, and holds it to eight
//! field rules. This module is that reader for a host with no Node, so a
//! management transaction can learn what is installed before it changes
//! anything. It reads; it never writes, and it decides nothing about units,
//! services or packages.
//!
//! # Compatibility is the contract
//!
//! Every rule here is the released one, neither relaxed nor narrowed. Where
//! the released rule and a reused helper disagree, the released rule wins and
//! the helper is wrapped:
//!
//! * **The file.** `credentials::released_private_file` is the released
//!   `readPrivate` on one descriptor: the open flags of `private_config`
//!   (`RDONLY | CLOEXEC | NOFOLLOW | NONBLOCK`), then an ordinary file owned
//!   by the effective uid, mode **exactly** `0600`, size within the bound,
//!   and the read, all on the descriptor that was opened. Hard links are not
//!   counted, as the released reader did not count them: a second name for
//!   a released record is still that record. (`private_config` itself, which
//!   the Run profile loads through, keeps its own wider mode and stricter
//!   single-name rules; neither reader is changed to match the other.)
//! * **The JSON.** `strict_json` refuses a duplicate member name where the
//!   released `JSON.parse` keeps the last one. A file the installer wrote
//!   comes from `JSON.stringify` and cannot hold a duplicate; one that does
//!   was not written by the installer. Numbers keep their wire type, as the
//!   Device's own JSON does.
//! * **Unknown members.** `loadRecord` reads its eight fields and ignores any
//!   other member. So does this reader. (The released *upgrade* path later
//!   insists on exactly eight members; that is a rule of the transaction, not
//!   of the record, and belongs to the batch that implements one.)
//!
//! # The same record for both released layouts
//!
//! The legacy (account-home) and data-root installations write the same
//! record through the same `loadRecord`. What differs is where the state
//! directory lies and what `root` must resolve to, both of which the caller
//! knows and passes as `expected_state`: the reader refuses a record whose
//! `deviceId` does not hash to the directory it was read from, as the
//! released `state !== layout(record.deviceId).state` does.
//!
//! # No credential leaves this module
//!
//! `IdentityRecord` derives no `Debug` and offers no accessor for the bearer
//! token. The one thing a caller may learn about it is its SHA-256, which is
//! what the Rust listener consumes (`--credential-sha256-file`) and what the
//! released upgrade compares (`timingSafeEqual` on the digest). Every refusal
//! is a fixed word that names no path, host, device or digest.
//!
//! The bearer can leave in exactly ONE way, and only as the thing it is for:
//! [`IdentityRecord::into_bearer`] consumes the record by value and hands its
//! token to `upgrade_auth::Bearer`, the sealed type that `authenticate`
//! spends over a proved leaf. There is no text to print, log or put on a
//! command line, and no way to get the token back out again.

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
};

use serde_json::{Map, Value, value::RawValue};
use sha2::{Digest, Sha256};

use super::super::{credentials::released_private_file_at, wire};
use super::super::wire::hex;
use crate::strict_json::{self, Numbers};

/// The released reader's bound on `identity.json`.
const MAX_RECORD_BYTES: u64 = 64 * 1024;
const SCHEMA: i64 = 1;
const MAX_PORT: i64 = 65_535;
const TOKEN_PREFIX: &str = "dc1_";
const TOKEN_BODY: usize = 43;

/// Every way a record can be refused, as one status the caller maps.
///
/// The released reader fails with 46 for every malformed record and lets a
/// missing or unsafe file surface as its own error; a caller that needs the
/// split can match here. No variant carries data, so the type can safely
/// be `Debug`: printing it can never print a path, a host or a credential.
/// (The record itself is deliberately NOT `Debug`; see `IdentityRecord`.)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecordError {
    /// The file is absent, unreadable, not an ordinary owner-private file,
    /// linked more than once, or larger than the bound.
    Unreadable,
    /// Not JSON, a duplicate member, a non-object, or a field that breaks
    /// its released rule.
    Invalid,
}

/// The device id rule of the released reader: `/^[\w.:-]{1,128}$/` with the
/// ASCII `\w` of a regular expression without the `u` flag.
pub(super) fn device_id(value: &str) -> bool {
    // Length in bytes: every permitted byte is ASCII, so a non-ASCII
    // character fails the byte test below and can never pass by length.
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b':' | b'-'))
}

/// The bearer rule: `dc1_` then 43 characters of the URL-safe base64 alphabet.
fn token(value: &str) -> bool {
    value.len() == TOKEN_PREFIX.len() + TOKEN_BODY
        && value.starts_with(TOKEN_PREFIX)
        && value[TOKEN_PREFIX.len()..]
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

/// The released `isValidHost`: an IP literal, or every dot-separated label
/// `[a-z\d]([a-z\d-]{0,61}[a-z\d])?`, with the whole name at most 253 long.
///
/// "An IP literal" is Node's `net.isIP`, which this mirrors rather than
/// replaces. Its IPv4 side is strictly four decimal octets, so the spellings
/// a browser would accept (`1.2.3.04`, `0x7f.1.1.1`, three parts) are NOT
/// addresses to it; the released reader still admits those strings, through
/// the label branch, and so does this. The one place the two standard
/// parsers part is an IPv6 zone id (`fe80::1%eth0`), which `net.isIP` admits
/// and `IpAddr::from_str` refuses; it is admitted here too, after the same
/// address parses without it.
pub(super) fn endpoint_host(value: &str) -> bool {
    if value.is_empty() || value.len() > 253 {
        return false;
    }
    if is_ip_literal(value) {
        return true;
    }
    value.split('.').all(|label| {
        let bytes = label.as_bytes();
        match bytes {
            [] => false,
            [single] => single.is_ascii_lowercase() || single.is_ascii_digit(),
            [first, .., last] => {
                bytes.len() <= 63
                    && (first.is_ascii_lowercase() || first.is_ascii_digit())
                    && (last.is_ascii_lowercase() || last.is_ascii_digit())
                    && bytes[1..bytes.len() - 1].iter().all(|byte| {
                        byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-'
                    })
            }
        }
    })
}

/// Node's `net.isIP` as a predicate: 4 or 6 on a literal, 0 otherwise.
fn is_ip_literal(value: &str) -> bool {
    if value.parse::<IpAddr>().is_ok() {
        return true;
    }
    // An IPv6 literal with a zone id. The zone is split once from the end,
    // so the address part is the longest prefix that parses; a zone is
    // non-empty and names an interface, never an address or another zone.
    let Some((address, zone)) = value.rsplit_once('%') else {
        return false;
    };
    address.contains(':')
        && !zone.is_empty()
        && !zone.contains([':', '%'])
        && matches!(address.parse::<IpAddr>(), Ok(IpAddr::V6(_)))
}

/// The record as the released reader returns it: the eight fields, typed,
/// with the token reachable only through its digest.
///
/// Deliberately not `Debug`: a derived implementation would print the bearer
/// through any `{:?}`, `unwrap` or `assert_eq` that touches a record, and
/// the whole point of this type is that the bearer never reaches an output.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct IdentityRecord {
    pub(crate) schema: i64,
    pub(crate) artifact_digest: String,
    pub(crate) device_id: String,
    pub(crate) endpoint_host: String,
    pub(crate) port: i64,
    pub(crate) root: PathBuf,
    pub(crate) bind_host: String,
    token: String,
}

impl IdentityRecord {
    /// The SHA-256 of the bearer, as 64 lower-case hex digits. The Rust
    /// listener takes the credential in exactly this form, and the released
    /// upgrade compares this digest; the bearer itself is never handed out.
    pub(crate) fn token_sha256(&self) -> String {
        hex(&Sha256::digest(self.token.as_bytes()))
    }

    /// Hand the bearer to the one consumer it exists for, by consuming this
    /// record. The token is moved — never copied — into `upgrade_auth::Bearer`,
    /// which has no accessor and no `Debug`, and which `authenticate` spends
    /// over a leaf it has already proved. This is the only way the text of the
    /// token leaves this type, and after it does the record is gone.
    ///
    /// The released token rule was already applied when the record was
    /// parsed, so `Bearer::new` cannot refuse here; its refusal is mapped to
    /// `Invalid` rather than unwrapped so that no path prints a record.
    pub(crate) fn into_bearer(
        self,
    ) -> Result<crate::http::active_leaf::upgrade_auth::Bearer, RecordError> {
        crate::http::active_leaf::upgrade_auth::Bearer::new(self.token)
            .map_err(|_| RecordError::Invalid)
    }

    /// Serialize the private on-disk identity with only its artifact changed.
    /// The returned bytes must only be published as a private state file.
    pub(crate) fn for_artifact(&self, artifact_digest: &str) -> Vec<u8> {
        PrivateIdentity {
            schema: self.schema,
            artifact_digest,
            device_id: &self.device_id,
            endpoint_host: &self.endpoint_host,
            port: self.port,
            root: self.root.to_str().expect("validated installation root"),
            bind_host: &self.bind_host,
            token: &self.token,
        }
        .serialize()
    }

    /// The facts a management transaction may print: every field but the
    /// bearer, with the bearer represented by its digest. One object, the
    /// released member names, nothing else.
    pub(crate) fn facts(&self) -> Map<String, serde_json::Value> {
        let mut facts = Map::new();
        facts.insert("schema".into(), self.schema.into());
        facts.insert("artifactDigest".into(), self.artifact_digest.clone().into());
        facts.insert("deviceId".into(), self.device_id.clone().into());
        facts.insert("endpointHost".into(), self.endpoint_host.clone().into());
        facts.insert("port".into(), self.port.into());
        facts.insert(
            "root".into(),
            self.root
                .to_str()
                .map_or(serde_json::Value::Null, Into::into),
        );
        facts.insert("bindHost".into(), self.bind_host.clone().into());
        facts.insert("tokenSha256".into(), self.token_sha256().into());
        facts
    }

    /// The loopback address this installation is reached on — the released
    /// `requestUpgradeRuntime` rule: the listener binds the wildcard the
    /// record names, and the management program connects to that wildcard's
    /// loopback side, on the record's port. The port and the name are the
    /// record's; a caller cannot steer the connection anywhere else, because
    /// no argument supplies either. `None` for a port outside `u16`, which
    /// the record's own reader already refuses.
    pub(crate) fn loopback(&self) -> Option<SocketAddr> {
        let port = u16::try_from(self.port).ok()?;
        let ip: IpAddr = match self.bind_host.as_str() {
            "::" => IpAddr::V6(Ipv6Addr::LOCALHOST),
            "0.0.0.0" => IpAddr::V4(Ipv4Addr::LOCALHOST),
            _ => return None,
        };
        Some(SocketAddr::new(ip, port))
    }
}

/// Private identity files use the released field order and no trailing newline.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PrivateIdentity<'a> {
    pub(super) schema: i64,
    pub(super) artifact_digest: &'a str,
    pub(super) device_id: &'a str,
    pub(super) endpoint_host: &'a str,
    pub(super) port: i64,
    pub(super) root: &'a str,
    pub(super) bind_host: &'a str,
    pub(super) token: &'a str,
}

impl PrivateIdentity<'_> {
    pub(super) fn serialize(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("an identity record serializes")
    }
}


/// Hold parsed bytes to the released eight field rules.
///
/// `expected_state` is the directory the bytes were read from; the record's
/// `deviceId` must hash to its name (`anywhere-device-<64 hex>`), which is the
/// released `state === layout(record.deviceId).state`.
pub(crate) fn parse(bytes: &[u8], expected_state: &Path) -> Result<IdentityRecord, RecordError> {
    let raw: Box<RawValue> = serde_json::from_slice(bytes).map_err(|_| RecordError::Invalid)?;
    let value = strict_json::decode(&raw, Numbers::Device).map_err(|_| RecordError::Invalid)?;
    let object = match value {
        Value::Object(object) => object,
        _ => return Err(RecordError::Invalid),
    };
    let member = |name: &str| object.get(name);
    let text = |name: &str| member(name).and_then(Value::as_str);

    let schema = match member("schema") {
        Some(Value::Number(number)) => number.as_i64(),
        _ => None,
    };
    let port = match member("port") {
        Some(Value::Number(number)) => number.as_i64(),
        _ => None,
    };
    let (Some(schema), Some(port)) = (schema, port) else {
        return Err(RecordError::Invalid);
    };
    if schema != SCHEMA || !(1..=MAX_PORT).contains(&port) {
        return Err(RecordError::Invalid);
    }
    let artifact_digest = text("artifactDigest").filter(|value| wire::digest(value));
    let device_id = text("deviceId").filter(|value| device_id(value));
    let endpoint_host = text("endpointHost").filter(|value| endpoint_host(value));
    let bind_host = text("bindHost").filter(|value| matches!(*value, "::" | "0.0.0.0"));
    let token = text("token").filter(|value| token(value));
    let root = text("root").filter(|value| Path::new(value).is_absolute());
    let (
        Some(artifact_digest),
        Some(device_id),
        Some(endpoint_host),
        Some(bind_host),
        Some(token),
        Some(root),
    ) = (
        artifact_digest,
        device_id,
        endpoint_host,
        bind_host,
        token,
        root,
    )
    else {
        return Err(RecordError::Invalid);
    };
    if expected_state.file_name().and_then(|name| name.to_str()) != Some(&layout_name(device_id)) {
        return Err(RecordError::Invalid);
    }
    Ok(IdentityRecord {
        schema,
        artifact_digest: artifact_digest.to_owned(),
        device_id: device_id.to_owned(),
        endpoint_host: endpoint_host.to_owned(),
        port,
        root: PathBuf::from(root),
        bind_host: bind_host.to_owned(),
        token: token.to_owned(),
    })
}

/// The released `layout(deviceId).state` basename: `anywhere-device-` and the
/// SHA-256 of the device id as lower-case hex.
pub(super) fn layout_name(device_id: &str) -> String {
    format!(
        "anywhere-device-{}",
        hex(&Sha256::digest(device_id.as_bytes()))
    )
}

/// Read and validate `<state>/identity.json` with the released rules.
///
/// The state directory must belong to this account and have mode 0700. Open
/// and verify it first, then open the record relative to that descriptor.
/// The record is verified and read through its own descriptor. Neither the
/// state directory nor the record is changed.
pub(crate) fn read(state: &Path) -> Result<IdentityRecord, RecordError> {
    Ok(Installation::open(state)?.record)
}

/// A released installation, opened the way the released program opens it:
/// the state directory is verified to be this account's own `0700` directory
/// ON ITS DESCRIPTOR, and every file of the installation is then opened
/// relative to that same descriptor. Whoever can rename the path afterwards
/// changes nothing about the directory this handle already holds.
///
/// Not `Debug`: it holds a record, and printing it would print the bearer's
/// neighbours. No accessor exposes the record's token; see
/// [`IdentityRecord::into_bearer`].
pub(crate) struct Installation {
    /// The verified `0700` state directory. Kept open for the handle's life
    /// so that `ca.pem` is read through the directory that was verified.
    directory: rustix::fd::OwnedFd,
    record: IdentityRecord,
}

impl Installation {
    /// Open the installation at `state` with the released rules and read its
    /// record. One `open` of the directory, verified on the descriptor; one
    /// `openat` of the record through it. Nothing is written.
    pub(crate) fn open(state: &Path) -> Result<Self, RecordError> {
        use rustix::fs::{Mode, OFlags, open};

        // Strip trailing separators so NOFOLLOW applies to the state entry itself.
        let state: PathBuf = state.components().collect();
        let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let directory = open(&state, flags, Mode::empty()).map_err(|_| RecordError::Unreadable)?;
        Self::read_from(directory, &state)
    }

    /// Read a derived state directory directly under an already held store.
    pub(super) fn open_at(parent: impl rustix::fd::AsFd, name: &std::ffi::OsStr) -> Result<Self, RecordError> {
        use rustix::fs::{Mode, OFlags, openat};
        let state = Path::new(name);
        if state.file_name() != Some(name) {
            return Err(RecordError::Invalid);
        }
        let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let directory = openat(parent, name, flags, Mode::empty()).map_err(|_| RecordError::Unreadable)?;
        Self::read_from(directory, state)
    }

    fn read_from(directory: rustix::fd::OwnedFd, state: &Path) -> Result<Self, RecordError> {
        let facts = rustix::fs::fstat(&directory).map_err(|_| RecordError::Unreadable)?;
        if facts.st_uid != rustix::process::geteuid().as_raw() || facts.st_mode & 0o777 != 0o700 {
            return Err(RecordError::Unreadable);
        }
        let bytes =
            released_private_file_at(&directory, Path::new("identity.json"), MAX_RECORD_BYTES)
                .map_err(|_| RecordError::Unreadable)?;
        let record = parse(&bytes, state)?;
        Ok(Self { directory, record })
    }

    /// The record, for its public facts and for `into_bearer`. The caller
    /// borrows it; it cannot take the token out through this reference.
    pub(crate) fn record(&self) -> &IdentityRecord {
        &self.record
    }

    /// The installation's CA, `ca.pem`, read THROUGH the verified state
    /// directory descriptor under the released owner-private rule: an
    /// ordinary file, owned by this account, mode exactly `0600`, within the
    /// bound — the same `readPrivate` the Node management program applies to
    /// `ca.pem` (`caIdentity`). A link standing where it must be, a mode
    /// that lets the group or another account at it, or a file that is not
    /// there, is refused without saying which.
    pub(crate) fn ca_pem(&self) -> Result<Vec<u8>, RecordError> {
        released_private_file_at(&self.directory, Path::new("ca.pem"), MAX_RECORD_BYTES)
            .map_err(|_| RecordError::Unreadable)
    }

    /// Identify the leaf in this installation's owner-private TLS bundle.
    pub(crate) fn leaf_sha256(&self) -> Result<String, RecordError> {
        let pem = released_private_file_at(
            &self.directory,
            Path::new("tls.pem"),
            super::super::tls::MAX_BUNDLE_BYTES,
        )
        .map_err(|_| RecordError::Unreadable)?;
        super::super::tls::installed_leaf_sha256(&pem).map_err(|_| RecordError::Invalid)
    }

    /// Consume the installation and hand its bearer to `upgrade_auth`, the
    /// one consumer it exists for. The verified directory is closed with it.
    pub(crate) fn into_bearer(
        self,
    ) -> Result<crate::http::active_leaf::upgrade_auth::Bearer, RecordError> {
        self.record.into_bearer()
    }
}
