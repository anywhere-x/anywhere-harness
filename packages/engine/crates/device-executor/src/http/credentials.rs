use std::path::Path;

use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use super::{StartupError, wire};
use crate::{fingerprint::AuthIdentity, local_ipc::Fault};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Authorization {
    stage: Stage,
    transport: Transport,
    auth_context: Context,
    device_auth: Material,
}

#[derive(Clone, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Stage {
    ProductToEngine,
    EnginePersisted,
    DeviceDispatch,
    LocalDispatch,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Transport {
    Local,
    Http,
    Ws,
}

#[derive(Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Context {
    AgentSession {
        product_id: String,
        product_auth_version: String,
        product_key_version: String,
        session_id: String,
        agent_id: String,
    },
    DirectDevice {
        authorization_context_id: String,
        #[serde(default, deserialize_with = "wire::present")]
        product_id: Option<String>,
        #[serde(default, deserialize_with = "wire::present")]
        product_auth_version: Option<String>,
        #[serde(default, deserialize_with = "wire::present")]
        product_key_version: Option<String>,
    },
}

#[derive(Clone, Deserialize)]
#[serde(tag = "scheme", rename_all = "snake_case", deny_unknown_fields)]
enum Material {
    Bearer {
        credential: Value,
        #[serde(default, deserialize_with = "wire::present")]
        credential_id: Option<String>,
        #[serde(default, deserialize_with = "wire::present")]
        credential_version: Option<String>,
    },
    LocalProcess {
        host_binding_id: String,
    },
}

impl Authorization {
    pub(super) fn is_valid(&self) -> bool {
        let context_valid = match &self.auth_context {
            Context::AgentSession {
                product_id,
                product_auth_version,
                product_key_version,
                session_id,
                agent_id,
            } => {
                [product_id, session_id, agent_id]
                    .into_iter()
                    .all(|id| wire::id(id))
                    && version(product_auth_version)
                    && version(product_key_version)
            }
            Context::DirectDevice {
                authorization_context_id,
                product_id,
                product_auth_version,
                product_key_version,
            } => {
                wire::id(authorization_context_id)
                    && match (product_id, product_auth_version, product_key_version) {
                        (None, None, None) => self.transport != Transport::Ws,
                        (Some(id), Some(auth), Some(key)) => {
                            wire::id(id) && version(auth) && version(key)
                        }
                        _ => false,
                    }
            }
        };
        context_valid
            && match &self.device_auth {
                Material::LocalProcess { host_binding_id } => {
                    self.stage == Stage::LocalDispatch
                        && self.transport == Transport::Local
                        && wire::id(host_binding_id)
                }
                Material::Bearer {
                    credential,
                    credential_id,
                    credential_version,
                } => {
                    let record_valid = match (credential_id, credential_version) {
                        (None, None) => true,
                        (Some(id), Some(revision)) => wire::id(id) && version(revision),
                        _ => false,
                    };
                    record_valid
                        && match self.stage {
                            Stage::DeviceDispatch => nonempty(credential),
                            Stage::ProductToEngine => matches_one(credential, "$enc", nonempty),
                            Stage::EnginePersisted => matches_one(credential, "$secret", sealed),
                            Stage::LocalDispatch => false,
                        }
                }
            }
    }

    #[cfg(all(target_os = "macos", feature = "private-http-shell-test"))]
    pub(super) fn product_session(&self) -> Option<(&str, &str)> {
        match &self.auth_context {
            Context::AgentSession { product_id, session_id, .. } => Some((product_id, session_id)),
            Context::DirectDevice { .. } => None,
        }
    }

    pub(super) fn mcp_namespace(&self, subject: &str) -> String {
        match &self.auth_context {
            Context::AgentSession { product_id, session_id, .. } => {
                serde_json::json!([subject, "agent_session", product_id, session_id]).to_string()
            }
            Context::DirectDevice { product_id, authorization_context_id, .. } => {
                serde_json::json!([subject, "direct_device", product_id, authorization_context_id]).to_string()
            }
        }
    }

    pub(super) fn mcp_authorization_domain(&self, subject: &str, scope: &str) -> String {
        match &self.auth_context {
            Context::AgentSession { product_id, .. } => {
                serde_json::json!([subject, scope, "agent_product", product_id]).to_string()
            }
            Context::DirectDevice { product_id, authorization_context_id, .. } => {
                serde_json::json!([subject, scope, "direct_device", product_id, authorization_context_id]).to_string()
            }
        }
    }

    /// The five identity keys of the DV-29 projection, taken from the
    /// original validated authorization. Derived hash projection only: the
    /// product auth/key versions and the device credential never enter it.
    pub(super) fn context_projection(&self) -> AuthIdentity<'_> {
        match &self.auth_context {
            Context::AgentSession {
                product_id,
                session_id,
                agent_id,
                ..
            } => AuthIdentity::agent_session(product_id, session_id, agent_id),
            Context::DirectDevice {
                authorization_context_id,
                product_id,
                ..
            } => AuthIdentity::direct_device(authorization_context_id, product_id.as_deref()),
        }
    }
}

pub(super) struct Credential {
    digest: [u8; 32],
    id: String,
}

impl Credential {
    pub(super) fn load(path: &Path) -> Result<Self, StartupError> {
        let bytes = private_config(path, 65).map_err(|_| StartupError::Credential)?;
        let text = std::str::from_utf8(&bytes).map_err(|_| StartupError::Credential)?;
        Self::from_digest_hex(text.strip_suffix('\n').unwrap_or(text))
    }

    pub(super) fn from_digest_hex(digest: &str) -> Result<Self, StartupError> {
        if !wire::digest(digest) {
            return Err(StartupError::Credential);
        }
        let mut decoded = [0; 32];
        for (index, byte) in decoded.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&digest[index * 2..index * 2 + 2], 16)
                .map_err(|_| StartupError::Credential)?;
        }
        Self::new(decoded)
    }

    pub(super) fn new(digest: [u8; 32]) -> Result<Self, StartupError> {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| StartupError::Random)?;
        Ok(Self {
            digest,
            id: format!("{:032x}", u128::from_be_bytes(nonce)),
        })
    }

    pub(super) fn record(&self, device_id: &str) -> Value {
        serde_json::json!({
            "device_id":device_id, "credential_id":self.id, "credential_version":"1",
            "authorization_subject_id":self.id, "policy_version":"1",
            "status":"active", "expires_at":null,
        })
    }

    pub(super) fn verify(
        &self,
        authorization: &Authorization,
        transport: Transport,
    ) -> Result<&str, Fault> {
        let invalid = || Fault::rejected("CREDENTIAL_INVALID", "Device credential is invalid");
        if authorization.stage != Stage::DeviceDispatch || authorization.transport != transport {
            return Err(invalid());
        }
        let Material::Bearer {
            credential,
            credential_id,
            credential_version,
        } = &authorization.device_auth
        else {
            return Err(invalid());
        };
        let token = credential.as_str().ok_or_else(invalid)?;
        let supplied: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        if !bool::from(self.digest.ct_eq(&supplied)) {
            return Err(invalid());
        }
        if let (Some(id), Some(revision)) = (credential_id, credential_version)
            && (id != &self.id || revision != "1")
        {
            return Err(Fault::rejected(
                "CREDENTIAL_ROTATED",
                "Device credential version is no longer current",
            ));
        }
        Ok(&self.id)
    }
}

/// Read only an owner-private ordinary file. The open flags and checks refer
/// to the same descriptor, including when an entry is replaced concurrently.
pub(super) fn private_config(path: &Path, limit: u64) -> std::io::Result<Vec<u8>> {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        use rustix::{
            fs::{Mode, OFlags, open},
            process::geteuid,
        };
        use std::{
            fs::File,
            io::{self, Read},
            os::unix::fs::MetadataExt,
        };

        let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
        let file = File::from(open(path, flags, Mode::empty())?);
        let facts = file.metadata()?;
        if !facts.is_file()
            || facts.uid() != geteuid().as_raw()
            || facts.mode() & 0o077 != 0
            || facts.nlink() != 1
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let mut bytes = Vec::new();
        file.take(limit + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > limit {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(bytes)
    }
    #[cfg(windows)]
    {
        // The Windows shape of the same rule, read on the one descriptor that
        // is verified and then read. `FILE_FLAG_OPEN_REPARSE_POINT` opens the
        // entry itself when the last component is a symbolic link or a
        // junction, so nothing is followed and such an entry is refused as
        // not an ordinary file. The owner and access list are verified
        // through the handle, which is what `READ_CONTROL` is for. The read
        // is bounded.
        //
        // What POSIX checks and this does not: the link count. A second hard
        // link to the key is not refused on Windows yet — the count lives in
        // the file's own information block, which `std` does not expose and
        // the Job crate does not read. A known gap in DV-44's list, not a
        // check that passed.
        use std::{io, io::Read, os::windows::fs::OpenOptionsExt};

        const GENERIC_READ: u32 = 0x8000_0000;
        const READ_CONTROL: u32 = 0x0002_0000;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;

        let file = std::fs::OpenOptions::new()
            .read(true)
            .access_mode(GENERIC_READ | READ_CONTROL)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?;
        // Every check below is made on the descriptor that is read.
        let facts = file.metadata()?;
        if !facts.is_file() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        anywhere_device_job_windows::file_access::verify_private(&file)?
            .ensure_private()?;
        let mut bytes = Vec::new();
        file.take(limit + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > limit {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(bytes)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
    {
        let _ = (path, limit);
        Err(std::io::ErrorKind::Unsupported.into())
    }
}


/// Read a file the released installer wrote, with the released reader's own
/// rules and on ONE descriptor: open, verify, read, close.
///
/// This is the reader of a released installation's private files on Linux
/// (`identity.json` and its kin), held to what the released `readPrivate`
/// accepts and to nothing else. It stands beside [`private_config`] rather
/// than replacing it, because the two rules differ on purpose and neither
/// may drift toward the other:
///
/// * **Mode.** The released reader accepts exactly `0600`; `private_config`
///   accepts any mode without group or other bits. Here: exactly `0600`.
/// * **Hard links.** The released reader never counted names, and a second
///   link to a released record is still that record: the installation's
///   identity is its inode, which a product binds on (`dev`+`ino`). Here: not
///   checked. `private_config` refuses a second name because a host may swap
///   a profile it is asked to load; that reasoning is about a file the host
///   writes, not one the installer wrote.
/// * **Size.** Checked on the descriptor before a byte is read, as the
///   released reader does, and again on the bytes actually read.
///
/// Every check refers to the descriptor that is read. A file replaced after
/// the `open` is never the file that is verified or read, which is the
/// property a path-based re-check does not have.
///
/// Linux only, where a released installation exists.
#[cfg(target_os = "linux")]
pub(super) fn released_private_file_at(
    directory: impl rustix::fd::AsFd,
    path: &Path,
    limit: u64,
) -> std::io::Result<Vec<u8>> {
    use rustix::{
        fs::{Mode, OFlags, openat},
        process::geteuid,
    };
    use std::{
        fs::File,
        io::{self, Read},
        os::unix::fs::MetadataExt,
    };

    // The same flags as `private_config`, which must stay in step with this
    // reader's open: read only, close on exec, refuse a link at the final
    // component, and never block on a file that is not ordinary.
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
    let file = File::from(openat(directory, path, flags, Mode::empty())?);
    let facts = file.metadata()?;
    let refused = || io::Error::from(io::ErrorKind::PermissionDenied);
    if !facts.is_file()
        || facts.uid() != geteuid().as_raw()
        || facts.mode() & 0o777 != RELEASED_PRIVATE_MODE
        || facts.size() > limit
    {
        return Err(refused());
    }
    let mut bytes = Vec::new();
    // One more byte than allowed tells "grew past the bound" from "at it".
    file.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(io::Error::from(io::ErrorKind::InvalidData));
    }
    Ok(bytes)
}

/// The mode the released installer writes every private file with, and the
/// only mode its reader accepts.
#[cfg(target_os = "linux")]
const RELEASED_PRIVATE_MODE: u32 = 0o600;

fn version(text: &str) -> bool {
    !text.starts_with('0')
        && text.bytes().all(|byte| byte.is_ascii_digit())
        && text.parse::<i64>().is_ok_and(|number| number > 0)
}

fn nonempty(value: &Value) -> bool {
    value.as_str().is_some_and(|value| !value.is_empty())
}

fn matches_one(value: &Value, key: &str, valid: fn(&Value) -> bool) -> bool {
    value
        .as_object()
        .is_some_and(|fields| fields.len() == 1 && fields.get(key).is_some_and(valid))
}

fn sealed(value: &Value) -> bool {
    value.as_object().is_some_and(|fields| {
        fields.len() == 3
            && fields
                .get("kid")
                .and_then(Value::as_str)
                .is_some_and(wire::id)
            && fields.get("nonce").is_some_and(nonempty)
            && fields.get("ct").is_some_and(nonempty)
    })
}
