use std::{net::IpAddr, num::NonZeroU32, path::PathBuf};

use hyper::Uri;
use serde_json::Value;

use super::{
    ConfigResult, Object, boolean, expand_placeholders, object, optional_text, required_text, text,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeploymentMode {
    Single,
    Cluster,
}

pub(crate) enum StoreSettings {
    Sqlite {
        path: PathBuf,
    },
    Postgres {
        dsn: String,
        schema: String,
        min_pool_size: u32,
        max_pool_size: NonZeroU32,
        statement_cache_size: usize,
    },
    Mysql {
        dsn: String,
        min_pool_size: u32,
        max_pool_size: NonZeroU32,
        statement_cache_size: usize,
    },
}

pub(crate) enum BusSettings {
    InProcess,
    Redis {
        host: String,
        port: u16,
        db: i64,
        password: Option<String>,
    },
}

#[derive(Clone)]
pub(crate) struct LocalRuntimeSettings {
    pub(crate) profile_dir: PathBuf,
    /// The Local Device executable the host names, exactly as it was written:
    /// an absolute path, read here as a string alone. Whether the file exists
    /// is checked when the Device is about to start, never while the
    /// configuration is loaded (RS-02).
    pub(crate) device_executable: PathBuf,
    pub(crate) operations: Vec<String>,
    pub(crate) read_roots: Vec<PathBuf>,
    pub(crate) write_roots: Vec<PathBuf>,
    pub(crate) deny_roots: Vec<PathBuf>,
    pub(crate) allow_unsandboxed: bool,
}

#[derive(Clone)]
pub(crate) struct AdminSettings {
    pub(crate) origin: String,
    pub(crate) initial_password: String,
    pub(crate) allow_insecure_loopback: bool,
    pub(crate) allow_insecure_http: bool,
    pub(crate) trusted_proxy_cidrs: Vec<String>,
}

pub(super) fn mode(raw: &str) -> ConfigResult<DeploymentMode> {
    match raw {
        "single" => Ok(DeploymentMode::Single),
        "cluster" => Ok(DeploymentMode::Cluster),
        _ => Err("server.deployment_mode: expected single or cluster".into()),
    }
}

pub(super) fn store_settings(
    raw: Option<&Value>,
    mode: DeploymentMode,
) -> ConfigResult<StoreSettings> {
    let store = object(raw, "components.store", &["type", "config"])?;
    let kind = required_text(store, "type", "components.store.type")?;
    let options = store.get("config");
    match (mode, kind.as_str()) {
        (DeploymentMode::Single, "sqlite") => {
            let options = object(options, "components.store.config", &["path"])?;
            let path = text(options, "path", "components.store.config.path")?
                .unwrap_or_else(|| ":memory:".into());
            if path.contains('\0') {
                return Err(
                    "components.store.config.path: expected a valid filesystem path".into(),
                );
            }
            Ok(StoreSettings::Sqlite { path: path.into() })
        }
        (DeploymentMode::Cluster, "postgres") => {
            let options = object(
                options,
                "components.store.config",
                &["dsn", "schema", "min_pool_size", "max_pool_size", "statement_cache_size"],
            )?;
            let dsn = postgres_dsn(required_text(
                options,
                "dsn",
                "components.store.config.dsn",
            )?)?;
            let schema = text(options, "schema", "components.store.config.schema")?
                .filter(|schema| !schema.is_empty())
                .unwrap_or_else(|| "public".into());
            if schema.len() > 63
                || !schema.bytes().enumerate().all(|(index, byte)| {
                    byte == b'_' || byte.is_ascii_alphabetic() || index > 0 && byte.is_ascii_digit()
                })
            {
                return Err("components.store.config.schema: expected a PostgreSQL identifier of at most 63 bytes".into());
            }
            let (min_pool_size, max_pool_size) = pool(options)?;
            Ok(StoreSettings::Postgres {
                dsn,
                schema,
                min_pool_size,
                max_pool_size,
                statement_cache_size: statement_cache_size(options)?,
            })
        }
        (DeploymentMode::Cluster, "mysql") => {
            let options = object(
                options,
                "components.store.config",
                &["dsn", "min_pool_size", "max_pool_size", "statement_cache_size"],
            )?;
            let dsn = mysql_dsn(required_text(
                options,
                "dsn",
                "components.store.config.dsn",
            )?)?;
            let (min_pool_size, max_pool_size) = pool(options)?;
            Ok(StoreSettings::Mysql {
                dsn,
                min_pool_size,
                max_pool_size,
                statement_cache_size: statement_cache_size(options)?,
            })
        }
        (DeploymentMode::Single, _) => Err("components.store.type: single requires sqlite".into()),
        (DeploymentMode::Cluster, _) => {
            Err("components.store.type: cluster requires postgres or mysql".into())
        }
    }
}

pub(super) fn postgres_dsn(dsn: String) -> ConfigResult<String> {
    let value = dsn.trim();
    let expected_format = match value.split_once("://") {
        Some(("postgres" | "postgresql", rest)) => !rest.is_empty(),
        _ => value.split_once('=').is_some_and(|(first, _)| {
            let first = first.trim();
            !first.is_empty()
                && first
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        }),
    };
    if !expected_format || value.contains('\0') {
        return Err("components.store.config.dsn: expected a PostgreSQL connection string".into());
    }
    // Preserve libpq-format declarations for the assembly boundary.
    Ok(dsn)
}

fn mysql_dsn(input: String) -> ConfigResult<String> {
    const INVALID: &str =
        "components.store.config.dsn: expected a MySQL URL with an explicit database name";
    let (scheme, tail) = input.split_once("://").ok_or(INVALID)?;
    if !matches!(scheme, "mysql" | "mysql+pymysql") || tail.contains('#') {
        return Err(INVALID.into());
    }
    let (location, query) = tail.split_once('?').unwrap_or((tail, ""));
    let (address, database) = location.split_once('/').ok_or(INVALID)?;
    let database = database.trim_start_matches('/');
    if database.is_empty()
        || database.len() > 64
        || !database
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(INVALID.into());
    }
    let address = if address.is_empty() {
        "127.0.0.1"
    } else {
        address
    };
    let mut normalized = format!("mysql://{address}/{database}");
    let uri = normalized.parse::<Uri>().map_err(|_| INVALID)?;
    if uri.host().is_none_or(str::is_empty) {
        return Err(INVALID.into());
    }
    if !query.is_empty() {
        let mut socket_seen = false;
        let mut options = Vec::new();
        for pair in query.split('&') {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            if matches!(name, "unix_socket" | "socket") {
                if socket_seen || value.is_empty() {
                    return Err(
                        "components.store.config.dsn: expected one nonempty MySQL socket option"
                            .into(),
                    );
                }
                socket_seen = true;
                options.push(format!("socket={value}"));
            } else {
                options.push(pair.to_owned());
            }
        }
        normalized.push('?');
        normalized.push_str(&options.join("&"));
    }
    Ok(normalized)
}

fn pool(options: &Object) -> ConfigResult<(u32, NonZeroU32)> {
    let min = bounded_integer(
        options,
        "min_pool_size",
        "components.store.config.min_pool_size",
        1,
        0..=u32::MAX,
    )?;
    let max = bounded_integer(
        options,
        "max_pool_size",
        "components.store.config.max_pool_size",
        super::DEFAULT_MAX_POOL_SIZE.get(),
        1..=u32::MAX,
    )?;
    if min > max {
        return Err("components.store.config.min_pool_size must not exceed max_pool_size".into());
    }
    Ok((
        min,
        NonZeroU32::new(max).expect("pool size is strictly positive"),
    ))
}

fn statement_cache_size(options: &Object) -> ConfigResult<usize> {
    let size = bounded_integer(
        options,
        "statement_cache_size",
        "components.store.config.statement_cache_size",
        super::DEFAULT_STATEMENT_CACHE_SIZE as u32,
        1..=super::STATEMENT_CACHE_SIZE_LIMIT as u32,
    )?;
    Ok(size as usize)
}

pub(super) fn bus_settings(raw: Option<&Value>, mode: DeploymentMode) -> ConfigResult<BusSettings> {
    let bus = object(raw, "components.message_bus", &["type", "config"])?;
    let kind = required_text(bus, "type", "components.message_bus.type")?;
    match (mode, kind.as_str()) {
        (DeploymentMode::Single, "in_process") => {
            object(bus.get("config"), "components.message_bus.config", &[])?;
            Ok(BusSettings::InProcess)
        }
        (DeploymentMode::Cluster, "redis") => {
            let options = object(
                bus.get("config"),
                "components.message_bus.config",
                &["host", "port", "db", "password"],
            )?;
            let host = required_text(options, "host", "components.message_bus.config.host")?;
            let port = options
                .get("port")
                .and_then(Value::as_u64)
                .and_then(|n| u16::try_from(n).ok())
                .filter(|n| *n != 0)
                .ok_or("components.message_bus.config.port: expected an integer in 1..65535")?;
            let db = match options.get("db") {
                None => 0,
                Some(value) => value
                    .as_i64()
                    .filter(|n| *n >= 0)
                    .ok_or("components.message_bus.config.db: expected a nonnegative integer")?,
            };
            redis(
                host,
                port,
                db,
                optional_text(
                    options,
                    "password",
                    "components.message_bus.config.password",
                )?,
            )
        }
        (DeploymentMode::Single, _) => {
            Err("components.message_bus.type: single requires in_process".into())
        }
        (DeploymentMode::Cluster, _) => {
            Err("components.message_bus.type: cluster requires redis".into())
        }
    }
}

pub(super) fn redis(
    host: String,
    port: u16,
    db: i64,
    password: Option<String>,
) -> ConfigResult<BusSettings> {
    let host = normalize_host(&host)
        .ok_or("components.message_bus.config.host: expected a hostname or IP address")?;
    if port == 0 {
        return Err("components.message_bus.config.port: expected an integer in 1..65535".into());
    }
    Ok(BusSettings::Redis {
        host,
        port,
        db,
        password: password.filter(|p| !p.is_empty()),
    })
}

pub(super) fn normalize_host(host: &str) -> Option<String> {
    let address = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    if let Ok(ip) = address.parse::<IpAddr>() {
        return Some(ip.to_string());
    }
    if host.eq_ignore_ascii_case("localhost") {
        return Some("127.0.0.1".into());
    }
    let hostname = host.strip_suffix('.').unwrap_or(host);
    (hostname.len() <= 253
        && hostname.split('.').all(|part| {
            !part.is_empty()
                && part.len() <= 63
                && !part.starts_with('-')
                && !part.ends_with('-')
                && part
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        }))
    .then(|| host.to_owned())
}

pub(super) fn absolute_path(value: String, field: &str) -> ConfigResult<PathBuf> {
    let invalid = value.contains('\0');
    let value = PathBuf::from(value);
    if invalid || !value.is_absolute() {
        return Err(format!("{field}: expected an absolute path"));
    }
    Ok(value)
}

pub(super) fn device_rpc_url(value: String) -> ConfigResult<String> {
    const INVALID: &str =
        "server.device_rpc_url: expected an HTTP(S) origin with an explicit literal IP and port";
    let origin = value.strip_suffix('/').unwrap_or(&value);
    let uri = http_uri(origin).ok_or(INVALID)?;
    let (_, authority) = origin.split_once("://").ok_or(INVALID)?;
    if authority.contains('/')
        || uri.port_u16().is_none_or(|port| port == 0)
        || ip_host(uri.host()).is_none()
    {
        return Err(INVALID.into());
    }
    Ok(origin.to_owned())
}

pub(super) fn admin_settings(raw: Option<&Value>) -> ConfigResult<Option<AdminSettings>> {
    let settings = object(
        raw,
        "auth.admin",
        &[
            "origin",
            "initial_password",
            "allow_insecure_loopback",
            "allow_insecure_http",
            "trusted_proxy_cidrs",
        ],
    )?;
    let origin = text(settings, "origin", "auth.admin.origin")?.unwrap_or_default();
    let initial_password =
        text(settings, "initial_password", "auth.admin.initial_password")?.unwrap_or_default();
    let loopback = boolean(
        settings,
        "allow_insecure_loopback",
        "auth.admin.allow_insecure_loopback",
    )?
    .unwrap_or(false);
    let insecure = boolean(
        settings,
        "allow_insecure_http",
        "auth.admin.allow_insecure_http",
    )?
    .unwrap_or(false);
    let proxies = strings(
        settings.get("trusted_proxy_cidrs"),
        "auth.admin.trusted_proxy_cidrs",
    )?
    .unwrap_or_default();
    validate_admin(AdminSettings {
        origin,
        initial_password,
        allow_insecure_loopback: loopback,
        allow_insecure_http: insecure,
        trusted_proxy_cidrs: proxies,
    })
}

pub(super) fn validate_admin(settings: AdminSettings) -> ConfigResult<Option<AdminSettings>> {
    if !settings.origin.is_empty() {
        const INVALID: &str = "auth.admin.origin: expected an exact credential-free HTTP(S) origin";
        let uri = http_uri(&settings.origin).ok_or(INVALID)?;
        if settings
            .origin
            .split_once("://")
            .is_none_or(|(_, tail)| tail.contains('/'))
        {
            return Err(INVALID.into());
        }
        if uri.scheme_str() == Some("http") && !settings.allow_insecure_http {
            let local = uri.host().is_some_and(|host| host == "localhost")
                || ip_host(uri.host()).is_some_and(|ip| ip.is_loopback());
            if !settings.allow_insecure_loopback || !local {
                return Err(
                    "auth.admin.origin: HTTP requires explicit insecure permission for this origin"
                        .into(),
                );
            }
        }
    }
    if !settings
        .trusted_proxy_cidrs
        .iter()
        .all(|cidr| network_cidr(cidr))
    {
        return Err("auth.admin.trusted_proxy_cidrs: expected a list of network CIDRs".into());
    }
    let used = !settings.origin.is_empty()
        || !settings.initial_password.is_empty()
        || settings.allow_insecure_loopback
        || settings.allow_insecure_http
        || !settings.trusted_proxy_cidrs.is_empty();
    Ok(used.then_some(settings))
}

fn network_cidr(value: &str) -> bool {
    let (address, bits) = match value.split_once('/') {
        Some((address, bits)) => match bits.parse::<u32>() {
            Ok(bits) => (address, Some(bits)),
            Err(_) => return false,
        },
        None => (value, None),
    };
    match address.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) => {
            let bits = bits.unwrap_or(32);
            bits <= 32 && u32::from(ip).trailing_zeros() >= 32 - bits
        }
        Ok(IpAddr::V6(ip)) => {
            let bits = bits.unwrap_or(128);
            bits <= 128 && u128::from(ip).trailing_zeros() >= 128 - bits
        }
        Err(_) => false,
    }
}

fn http_uri(value: &str) -> Option<Uri> {
    let uri = value.parse::<Uri>().ok()?;
    let authority = uri.authority()?.as_str();
    let host = uri.host()?;
    let suffix = authority.strip_prefix(host)?;
    if !matches!(uri.scheme_str(), Some("http" | "https"))
        || uri.query().is_some()
        || host.is_empty()
        || authority.contains('@')
        || (!suffix.is_empty() && uri.port_u16().is_none())
        || value.contains('#')
        || value.chars().any(char::is_whitespace)
    {
        return None;
    }
    Some(uri)
}

fn ip_host(host: Option<&str>) -> Option<IpAddr> {
    let host = host?;
    host.strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host)
        .parse()
        .ok()
}

pub(super) fn local_runtime(raw: Option<&Value>) -> ConfigResult<Option<LocalRuntimeSettings>> {
    let Some(raw) = raw.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let settings = object(
        Some(raw),
        "server.local_runtime",
        &["profile_dir", "device_executable", "scope"],
    )?;
    let scope = object(
        settings.get("scope"),
        "server.local_runtime.scope",
        &[
            "operations",
            "read_roots",
            "write_roots",
            "deny_roots",
            "allow_unsandboxed",
        ],
    )?;
    let profile_field = "server.local_runtime.profile_dir";
    let profile_dir = absolute_path(
        required_text(settings, "profile_dir", profile_field)?,
        profile_field,
    )?;
    // Required: a `local_runtime` without a Device executable is refused here,
    // as the configuration is loaded, rather than left as a deployment that
    // asked for a local device and silently has none.
    let device_field = "server.local_runtime.device_executable";
    let device_executable = absolute_path(
        required_text(settings, "device_executable", device_field)?,
        device_field,
    )?;
    let operations = strings(
        scope.get("operations"),
        "server.local_runtime.scope.operations",
    )?
    .filter(|values| !values.is_empty() && values.iter().all(|v| !v.is_empty()))
    .ok_or("server.local_runtime.scope.operations: expected a nonempty list of operation names")?;
    let roots = |name, field| -> ConfigResult<Vec<PathBuf>> {
        strings(scope.get(name), field)?
            .ok_or_else(|| format!("{field}: expected a list of absolute paths"))?
            .into_iter()
            .map(|path| absolute_path(path, field))
            .collect()
    };
    let field = "server.local_runtime.scope.allow_unsandboxed";
    let allow_unsandboxed = boolean(scope, "allow_unsandboxed", field)?
        .ok_or_else(|| format!("{field}: expected an explicit boolean"))?;
    Ok(Some(LocalRuntimeSettings {
        profile_dir,
        device_executable,
        operations,
        read_roots: roots("read_roots", "server.local_runtime.scope.read_roots")?,
        write_roots: roots("write_roots", "server.local_runtime.scope.write_roots")?,
        deny_roots: roots("deny_roots", "server.local_runtime.scope.deny_roots")?,
        allow_unsandboxed,
    }))
}

pub(super) fn bounded_integer(
    options: &Object,
    key: &str,
    field: &str,
    default: u32,
    allowed: std::ops::RangeInclusive<u32>,
) -> ConfigResult<u32> {
    match options.get(key) {
        None => Ok(default),
        Some(value) => value
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .filter(|n| allowed.contains(n))
            .ok_or_else(|| {
                format!(
                    "{field}: expected an integer in {}..{}",
                    allowed.start(),
                    allowed.end()
                )
            }),
    }
}

fn strings(raw: Option<&Value>, field: &str) -> ConfigResult<Option<Vec<String>>> {
    raw.map(|value| {
        value
            .as_array()
            .ok_or_else(|| format!("{field}: expected a list of strings"))?
            .iter()
            .map(|value| {
                let value = value
                    .as_str()
                    .ok_or_else(|| format!("{field}: expected a list of strings"))?;
                expand_placeholders(value, field)
            })
            .collect()
    })
    .transpose()
}

/// Admission of `auth.admin.trusted_proxy_cidrs` (AM-02). The request path
/// trusts whatever gets through here, so the boundary it accepts is part of
/// the contract: a `/0` prefix is a legitimate "every address" network, and
/// an over-long prefix or a non-zero host part is refused rather than masked.
#[cfg(test)]
mod trusted_proxy_admission_tests {
    use super::*;

    fn admitted(cidrs: &[&str]) -> bool {
        validate_admin(AdminSettings {
            origin: "https://example.invalid".into(),
            initial_password: String::new(),
            allow_insecure_loopback: false,
            allow_insecure_http: false,
            trusted_proxy_cidrs: cidrs.iter().map(|cidr| (*cidr).to_owned()).collect(),
        })
        .is_ok()
    }

    #[test]
    fn a_zero_prefix_network_is_admitted() {
        assert!(admitted(&["0.0.0.0/0"]));
        assert!(admitted(&["::/0"]));
        assert!(admitted(&["0.0.0.0/0", "::/0", "127.0.0.1/32", "2001:db8::/64"]));
    }

    #[test]
    fn an_overlong_prefix_is_refused() {
        assert!(!network_cidr("192.0.2.0/33"));
        assert!(!network_cidr("2001:db8::/129"));
        assert!(!network_cidr("192.0.2.0/4294967296"));
        assert!(!admitted(&["192.0.2.0/33"]));
        assert!(!admitted(&["2001:db8::/129"]));
    }

    #[test]
    fn a_non_zero_host_part_is_refused_not_masked() {
        // `192.0.2.1/24` names a network with a host part set; the admission
        // wants the canonical network address and refuses to guess.
        assert!(!network_cidr("192.0.2.1/24"));
        assert!(!network_cidr("2001:db8::1/64"));
        // The `/0` family is no exception: only the all-zero network is canonical.
        assert!(!network_cidr("192.0.2.0/0"));
        assert!(!network_cidr("::1/0"));
        assert!(!admitted(&["192.0.2.1/24"]));
    }

    #[test]
    fn a_bare_address_takes_its_host_prefix() {
        assert!(network_cidr("192.0.2.7"));
        assert!(network_cidr("2001:db8::7"));
        assert!(!network_cidr("not-an-address"));
        assert!(!network_cidr("192.0.2.7/abc"));
        assert!(!network_cidr(""));
    }
}
