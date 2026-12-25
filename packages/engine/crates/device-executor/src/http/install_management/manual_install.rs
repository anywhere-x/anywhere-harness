//! First installation for the SSH-managed, manually started HTTPS Device.

use std::{
    ffi::OsString,
    io::{self, Read, Write},
    net::{IpAddr, Ipv6Addr, TcpListener},
    path::{Path, PathBuf},
    process::ExitCode,
};

use rustix::fs::{self, CWD, Mode, OFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use super::{install_materials, manual_process, record, snapshot, systemd_facts::placement, transaction};

const REQUEST_BYTES: u64 = 16 * 1024;
const MAX_STATES: usize = 1024;
const STORE: &str = ".anywhere-device-runtime";
const MARKER: &str = "manual-rust";
const MARKER_BYTES: &[u8] = b"1\n";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    device_id: String,
    endpoint_host: String,
    port: u16,
    artifact_digest: String,
    token: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Receipt<'a> {
    device_id: &'a str,
    root: &'a Path,
    ca_pem: String,
    autostart: bool,
}

pub(super) fn install(mut args: impl Iterator<Item = OsString>) -> ExitCode {
    if args.next().is_some() {
        return ExitCode::from(2);
    }
    match install_from(io::stdin().lock(), io::stdout().lock()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(status) => ExitCode::from(status),
    }
}

fn install_from(input: impl Read, mut output: impl Write) -> Result<(), u8> {
    let request = read_request(input)?;
    let scope = LockedStorage::open()?;
    let ca_pem = prepare(&request, &scope.root, &scope.directory)?;
    let receipt = Receipt {
        device_id: &request.device_id,
        root: &scope.root,
        ca_pem,
        autostart: false,
    };
    let mut line = serde_json::to_vec(&receipt).map_err(|_| 44u8)?;
    line.push(b'\n');
    output.write_all(&line).and_then(|()| output.flush()).map_err(|_| 44u8)
}

pub(super) struct LockedStorage {
    pub(super) root: PathBuf,
    pub(super) base: PathBuf,
    pub(super) directory: snapshot::Directory,
    _lock: transaction::Lock,
}

impl LockedStorage {
    pub(super) fn open() -> Result<Self, u8> {
        let root = std::env::var_os("ANYWHERE_DEVICE_DATA_ROOT").map(PathBuf::from).ok_or(65u8)?;
        let home = crate::local_ipc::account_home()
            .and_then(|home| home.canonicalize().ok()).ok_or(68u8)?;
        let root = checked_root(&root, &home)?;
        let base = root.join(STORE);
        let lock = transaction::Lock::open(&home, Some(&base)).map_err(transaction::Refused::status)?;
        lock.hold(&home, Some(&base), &placement::System).map_err(transaction::Refused::status)?;
        let directory = private_directory(&base)?;
        Ok(Self { root, base, directory, _lock: lock })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ManagementRequest {
    device_id: String,
    endpoint_host: String,
    port: u16,
    ca_sha256: String,
    token_sha256: String,
}

pub(super) fn manage(mut args: impl Iterator<Item = OsString>, start: bool) -> ExitCode {
    if args.next().is_some() {
        return ExitCode::from(2);
    }
    match manage_from(io::stdin().lock(), start) {
        Ok(Some(proof)) => super::report(&proof),
        Ok(None) => ExitCode::SUCCESS,
        Err(status) => ExitCode::from(status),
    }
}

fn manage_from(input: impl Read, start: bool) -> Result<Option<crate::http::active_leaf::upgrade_auth::Proof>, u8> {
    let request: ManagementRequest = read_json(input)?;
    if !record::device_id(&request.device_id) || !record::endpoint_host(&request.endpoint_host)
        || !crate::http::wire::digest(&request.ca_sha256) || !crate::http::wire::digest(&request.token_sha256)
        || request.port == 0
    {
        return Err(2);
    }
    let scope = LockedStorage::open()?;
    let name = record::layout_name(&request.device_id);
    let state = scope.base.join(&name);
    let directory = private_directory_at(scope.directory.as_fd(), name.as_ref())?;
    require_manual(&directory)?;
    let installation = record::Installation::open_at(scope.directory.as_fd(), name.as_ref())
        .map_err(|_| 46u8)?;
    let record = installation.record();
    if record.device_id != request.device_id || record.endpoint_host != request.endpoint_host
        || record.port != i64::from(request.port) || record.root != scope.root
    {
        return Err(61);
    }
    if !bool::from(record.token_sha256().as_bytes().ct_eq(request.token_sha256.as_bytes())) {
        return Err(62);
    }
    let ca = installation.ca_pem().map_err(|_| 61u8)?;
    crate::http::active_leaf::upgrade_auth::Anchor::bind(&ca, &request.ca_sha256).map_err(|_| 61u8)?;
    let expected = manual_process::Target {
        device_id: request.device_id,
        endpoint_host: request.endpoint_host,
        port: i64::from(request.port),
        ca_sha256: request.ca_sha256,
        token_sha256: request.token_sha256,
    };
    if start {
        manual_process::start(&state, &expected).map(Some).map_err(manual_process::Refused::status)
    } else {
        manual_process::stop(&state, &expected).map(|()| None).map_err(manual_process::Refused::status)
    }
}

pub(super) fn read_json<T: serde::de::DeserializeOwned>(input: impl Read) -> Result<T, u8> {
    let mut bytes = Vec::new();
    input.take(REQUEST_BYTES + 1).read_to_end(&mut bytes).map_err(|_| 2u8)?;
    if bytes.len() as u64 > REQUEST_BYTES {
        return Err(2);
    }
    serde_json::from_slice(&bytes).map_err(|_| 2u8)
}

fn read_request(input: impl Read) -> Result<Request, u8> {
    let request: Request = read_json(input)?;
    if !record::device_id(&request.device_id)
        || !record::endpoint_host(&request.endpoint_host)
        || !crate::http::wire::digest(&request.artifact_digest)
        || !crate::http::active_leaf::upgrade_auth::Bearer::accepts(&request.token)
        || request.port == 0
    {
        return Err(2);
    }
    Ok(request)
}

fn checked_root(root: &Path, home: &Path) -> Result<PathBuf, u8> {
    use std::path::Component;
    let account_store = home.join(".local/share/anywhere-device-runtime");
    let default_registry = home.join(".config/systemd/user");
    let reserved = [
        account_store.as_path(), default_registry.as_path(),
        Path::new("/dev"), Path::new("/run"), Path::new("/sys"), Path::new("/proc"),
    ];
    // Root runs only when the operator's acceptance rides this call; without it the refusal stands.
    if (rustix::process::geteuid().is_root() && !super::root_risk_accepted()) || !root.is_absolute()
        || root.components().any(|c| matches!(c, Component::Normal(name) if name == STORE))
        || reserved.iter().any(|p| root.starts_with(p) || p.starts_with(root))
        || root.canonicalize().ok().as_deref() != Some(root)
    {
        return Err(65);
    }
    fs::accessat(CWD, root, fs::Access::READ_OK | fs::Access::WRITE_OK | fs::Access::EXEC_OK,
        fs::AtFlags::EACCESS).map_err(|_| 65u8)?;
    Ok(root.to_path_buf())
}

fn private_directory(path: &Path) -> Result<snapshot::Directory, u8> {
    private_directory_at(CWD, path.as_os_str())
}

fn private_directory_at(parent: impl rustix::fd::AsFd, path: &std::ffi::OsStr) -> Result<snapshot::Directory, u8> {
    let directory = fs::openat(parent, path, OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty()).map_err(|_| 52u8)?;
    snapshot::directory(directory, Mode::from_raw_mode(0o700)).map_err(|_| 52u8)
}

fn prepare(request: &Request, root: &Path, base_dir: &snapshot::Directory) -> Result<String, u8> {
    let name = record::layout_name(&request.device_id);
    check_conflicts(base_dir, &name, request.port)?;
    match fs::statat(base_dir.as_fd(), &name, fs::AtFlags::SYMLINK_NOFOLLOW) {
        Ok(_) => return read_prepared(request, root, base_dir, name.as_ref()),
        Err(rustix::io::Errno::NOENT) => {}
        Err(_) => return Err(46),
    }
    let run_profile = serde_json::to_vec(&serde_json::json!({
        "allow_unsandboxed": true,
        "allow_http_mcp": true,
        "allow_pty": true,
        "stdio_cwd": root,
    })).map_err(|_| 44u8)?;
    let materials = install_materials::Request {
        artifact_digest: &request.artifact_digest,
        device_id: &request.device_id,
        endpoint_host: &request.endpoint_host,
        port: i64::from(request.port),
        root,
        bind_host: bind_host(&request.endpoint_host),
        token: &request.token,
        companion: Some(install_materials::Companion {
            renew_script: None,
            run_profile: Some(&run_profile),
            manual: true,
        }),
    };
    let created = install_materials::create(base_dir, &materials).map_err(|error| match error {
        install_materials::Refused::Mismatch | install_materials::Refused::Exists => 46u8,
        install_materials::Refused::Unavailable => 44u8,
    })?;
    String::from_utf8(created.ca_pem).map_err(|_| 46u8)
}

fn bind_host(endpoint: &str) -> install_materials::BindHost {
    match endpoint.parse() {
        Ok(IpAddr::V6(_)) => install_materials::BindHost::WildcardV6,
        Ok(IpAddr::V4(_)) => install_materials::BindHost::WildcardV4,
        Err(_) if TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).is_ok() => install_materials::BindHost::WildcardV6,
        Err(_) => install_materials::BindHost::WildcardV4,
    }
}

fn read_prepared(request: &Request, root: &Path, base: &snapshot::Directory, name: &std::ffi::OsStr) -> Result<String, u8> {
    let dir = private_directory_at(base.as_fd(), name)?;
    require_manual(&dir)?;
    let installation = record::Installation::open_at(base.as_fd(), name).map_err(|_| 46u8)?;
    let record = installation.record();
    let token_digest = format!("{:x}", Sha256::digest(request.token.as_bytes()));
    if record.device_id != request.device_id || record.endpoint_host != request.endpoint_host
        || record.port != i64::from(request.port) || record.root != root
        || record.artifact_digest != request.artifact_digest
        || !bool::from(record.token_sha256().as_bytes().ct_eq(token_digest.as_bytes()))
    {
        return Err(46);
    }
    installation.leaf_sha256().map_err(|_| 46u8)?;
    String::from_utf8(installation.ca_pem().map_err(|_| 46u8)?).map_err(|_| 46u8)
}

pub(super) fn require_manual(directory: &snapshot::Directory) -> Result<(), u8> {
    let marker = crate::http::credentials::released_private_file_at(directory.as_fd(), Path::new(MARKER), MARKER_BYTES.len() as u64)
        .map_err(|_| 46u8)?;
    if marker != MARKER_BYTES {
        return Err(46);
    }
    Ok(())
}

fn check_conflicts(dir: &snapshot::Directory, own: &str, port: u16) -> Result<(), u8> {
    // The two published identity formats share the port field.
    #[derive(Deserialize)]
    struct Port { port: u16 }
    let entries = fs::Dir::read_from(dir.as_fd()).map_err(|_| 50u8)?;
    for (index, entry) in entries.enumerate() {
        if index >= MAX_STATES { return Err(50); }
        let entry = entry.map_err(|_| 50u8)?;
        let Ok(name) = entry.file_name().to_str() else { continue; };
        if name == own || !name.strip_prefix("anywhere-device-").is_some_and(crate::http::wire::digest) {
            continue;
        }
        let state = private_directory_at(dir.as_fd(), name.as_ref()).map_err(|_| 50u8)?;
        let bytes = crate::http::credentials::released_private_file_at(state.as_fd(), Path::new("identity.json"), 64 * 1024)
            .map_err(|_| 50u8)?;
        let registered: Port = serde_json::from_slice(&bytes).map_err(|_| 50u8)?;
        if registered.port == port { return Err(47); }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn install_input_rejects_unknown_fields_and_oversized_payloads() {
        let input = serde_json::json!({
            "deviceId": "fixture.1",
            "endpointHost": "127.0.0.1",
            "port": 8443,
            "artifactDigest": "a".repeat(64),
            "token": format!("dc1_{}", "a".repeat(43)),
        });
        let encoded = serde_json::to_vec(&input).expect("fixture JSON");
        assert!(read_request(encoded.as_slice()).is_ok());
        let mut extra = input;
        extra["root"] = "/tmp/another-root".into();
        let encoded = serde_json::to_vec(&extra).expect("fixture JSON");
        assert_eq!(read_request(encoded.as_slice()).err(), Some(2));
        let oversized = vec![b' '; REQUEST_BYTES as usize + 1];
        assert_eq!(read_request(oversized.as_slice()).err(), Some(2));
    }

    #[test]
    fn a_neighboring_legacy_installation_keeps_its_port() {
        let base = tempfile::tempdir().expect("isolated store");
        std::fs::set_permissions(base.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let base_dir = private_directory(base.path()).expect("private directory");
        let neighbor = base.path().join(record::layout_name("neighbor"));
        std::fs::create_dir(&neighbor).unwrap();
        std::fs::set_permissions(&neighbor, std::fs::Permissions::from_mode(0o700)).unwrap();
        let identity = neighbor.join("identity.json");
        std::fs::write(&identity, b"{\"schema\":2,\"port\":8443}").unwrap();
        std::fs::set_permissions(&identity, std::fs::Permissions::from_mode(0o600)).unwrap();
        let own = record::layout_name("fixture.1");
        assert_eq!(check_conflicts(&base_dir, &own, 8443), Err(47));
        assert_eq!(check_conflicts(&base_dir, &own, 8444), Ok(()));
        assert_eq!(std::fs::read(identity).unwrap(), b"{\"schema\":2,\"port\":8443}");
    }
}
