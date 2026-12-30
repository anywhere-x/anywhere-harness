mod deployment;

use std::{
    collections::HashSet,
    env, fs,
    io::Read,
    net::IpAddr,
    num::NonZeroU32,
    path::{Path, PathBuf},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use rsa::{
    RsaPrivateKey, pkcs1::DecodeRsaPrivateKey, pkcs8::DecodePrivateKey, traits::PublicKeyParts,
};
use serde_json::{Map, Value};
use zeroize::Zeroizing;

pub(crate) use deployment::{
    AdminSettings, BusSettings, DeploymentMode, LocalRuntimeSettings, StoreSettings,
};

use crate::cli::Cli;

const DEFAULT_HOST: &str = "127.0.0.1";
const DEFAULT_PORT: u16 = 8787;
const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
const DEFAULT_RETENTION_S: f64 = 604_800.0;
pub(crate) const DEFAULT_MAX_POOL_SIZE: NonZeroU32 = NonZeroU32::new(16).unwrap();
pub(crate) use anywhere_engine_store::providers::DEFAULT_STATEMENT_CACHE_SIZE;
pub(crate) const STATEMENT_CACHE_SIZE_LIMIT: usize = 4096;
/// In-flight Run advancement tasks per node (EW-01). A concurrency limit on Runs,
/// not a process count: the retired `server.execution_workers` sized a worker pool.
pub(crate) const DEFAULT_MAX_ACTIVE_RUNS: usize = 256;
/// Concurrent `$enc` preparations at the session entry. Each holds one blocking thread
/// while it decrypts and reseals a request configuration (CF-17).
pub(crate) const DEFAULT_SECRET_PREPARATION_SLOTS: usize = 8;
/// Independent node-wide guard against excessive in-flight Run resource use.
pub(crate) const MAX_ACTIVE_RUNS_LIMIT: usize = 512;
/// Upper bound aligned with the process's 32 blocking threads. Deployments size
/// the actual value to their CPU budget.
pub(crate) const SECRET_PREPARATION_SLOTS_LIMIT: usize = 32;

type Object = Map<String, Value>;
type ConfigResult<T> = Result<T, String>;

pub(crate) struct Config {
    pub(crate) deployment_mode: DeploymentMode,
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) store: StoreSettings,
    pub(crate) bus: BusSettings,
    pub(crate) registration_requested: bool,
    pub(crate) transport_private_key_pem: Option<String>,
    pub(crate) master_keys: Option<MasterKeys>,
    pub(crate) local_devices_allowed: bool,
    pub(crate) log_dir: Option<PathBuf>,
    pub(crate) session_idle_retry_interval: Duration,
    pub(crate) device_rpc_url: Option<String>,
    pub(crate) archive_retention_s: f64,
    pub(crate) allow_archive_delete: bool,
    pub(crate) max_active_runs: usize,
    pub(crate) secret_preparation_slots: usize,
    pub(crate) local_runtime: Option<LocalRuntimeSettings>,
    pub(crate) admin: Option<AdminSettings>,
}

pub(crate) struct MasterKeys {
    pub(crate) active: String,
    pub(crate) keys: Vec<(String, String)>,
}

impl Config {
    pub(crate) fn load(cli: &Cli) -> ConfigResult<Self> {
        let mut config = match cli.config.as_deref() {
            Some(path) if !path.as_os_str().is_empty() => Self::from_file(path)?,
            _ => Self::from_env()?,
        };
        let host = cli.host.as_deref().unwrap_or(&config.host);
        config.host = deployment::normalize_host(host)
            .ok_or("server.host: expected an IP address or hostname")?;
        if let Some(port) = cli.port {
            config.port = port;
        }
        if config.registration_requested {
            if !config
                .host
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
            {
                return Err(
                    "server.host: open product registration requires a loopback listener".into(),
                );
            }
            if config.admin.is_some() {
                return Err("auth.admin: administrator settings are unavailable when product registration is enabled".into());
            }
        }
        Ok(config)
    }

    fn from_env() -> ConfigResult<Self> {
        let mode = env_string("ANYWHERE_DEPLOYMENT")?;
        let mode = deployment::mode(mode.as_deref().unwrap_or("single"))
            .map_err(|_| "ANYWHERE_DEPLOYMENT: expected single or cluster")?;
        for (name, reason) in [
            (
                "ANYWHERE_DEPLOYMENT_ID",
                "ANYWHERE_DEPLOYMENT_ID is retired",
            ),
            (
                "ANYWHERE_EXECUTION_WORKERS",
                "ANYWHERE_EXECUTION_WORKERS is retired; Tokio schedules execution within one process",
            ),
        ] {
            if env::var_os(name).is_some() {
                return Err(reason.into());
            }
        }
        let port = env_port("ANYWHERE_PORT", DEFAULT_PORT)?;
        let local = env_string("ANYWHERE_LOCAL_DEVICES")?;
        let registration = env_boolean("ANYWHERE_ALLOW_PRODUCT_REGISTRATION")?;
        let keys = master_keys_from_env()?;
        let primary_pem = env_string("ANYWHERE_TRANSPORT_PRIVATE_KEY_PEM")?;
        let pem = match primary_pem {
            Some(_) => primary_pem,
            None => env_string("ANYWHERE_TRANSPORT_KEY")?,
        }
        .filter(|pem| !pem.is_empty());
        let local_devices_allowed = local_devices(local.as_deref())?;
        if mode == DeploymentMode::Cluster {
            require_cluster(
                registration,
                local.as_deref(),
                pem.as_deref(),
                keys.as_ref(),
            )?;
        }
        let (store, bus) = match mode {
            DeploymentMode::Single => {
                let path =
                    env::var_os("ANYWHERE_DB").map_or_else(|| "engine.db".into(), PathBuf::from);
                (StoreSettings::Sqlite { path }, BusSettings::InProcess)
            }
            DeploymentMode::Cluster => {
                let dsn = deployment::postgres_dsn(env_string("ANYWHERE_DB")?.ok_or(
                    "ANYWHERE_DB: PostgreSQL connection string is required in cluster mode",
                )?)?;
                let redis_host =
                    env_string("ANYWHERE_REDIS_HOST")?.unwrap_or_else(|| DEFAULT_HOST.into());
                let redis_port = env_port("ANYWHERE_REDIS_PORT", 6379)?;
                let redis = deployment::redis(
                    redis_host,
                    redis_port,
                    0,
                    env_string("ANYWHERE_REDIS_PASSWORD")?,
                )?;
                (
                    StoreSettings::Postgres {
                        dsn,
                        schema: "public".into(),
                        min_pool_size: 1,
                        max_pool_size: DEFAULT_MAX_POOL_SIZE,
                        statement_cache_size: DEFAULT_STATEMENT_CACHE_SIZE,
                    },
                    redis,
                )
            }
        };
        let registration_requested = registration.unwrap_or(false);
        let admin = if registration_requested {
            None
        } else {
            deployment::validate_admin(AdminSettings {
                origin: env_string("ANYWHERE_ADMIN_ORIGIN")?.unwrap_or_default(),
                initial_password: env_string("ANYWHERE_ADMIN_INITIAL_PASSWORD")?
                    .unwrap_or_default(),
                allow_insecure_http: env_boolean("ANYWHERE_ADMIN_ALLOW_INSECURE_HTTP")?
                    .unwrap_or(false),
                allow_insecure_loopback: false,
                trusted_proxy_cidrs: Vec::new(),
            })?
        };
        Ok(Self {
            deployment_mode: mode,
            host: DEFAULT_HOST.into(),
            port,
            store,
            bus,
            registration_requested,
            transport_private_key_pem: pem,
            master_keys: keys,
            local_devices_allowed,
            log_dir: env_string("ANYWHERE_LOG_DIR")?
                .map(|path| deployment::absolute_path(path, "server.log_dir"))
                .transpose()?,
            session_idle_retry_interval: match env_string("ANYWHERE_SESSION_IDLE_RETRY_INTERVAL_S")? {
                Some(value) => session_idle_retry_interval(value.parse().ok())?,
                None => crate::notify::RETRY_INTERVAL,
            },
            device_rpc_url: env_string("ANYWHERE_DEVICE_RPC_URL")?
                .map(deployment::device_rpc_url)
                .transpose()?,
            archive_retention_s: DEFAULT_RETENTION_S,
            allow_archive_delete: false,
            max_active_runs: DEFAULT_MAX_ACTIVE_RUNS,
            secret_preparation_slots: DEFAULT_SECRET_PREPARATION_SLOTS,
            local_runtime: None,
            admin,
        })
    }

    fn from_file(path: &Path) -> ConfigResult<Self> {
        let path = expand_home(path)?;
        if !fs::metadata(&path).is_ok_and(|meta| meta.is_file()) {
            return Err("deployment config must be a readable regular file".into());
        }
        let file = fs::File::open(path).map_err(|_| "cannot read deployment config")?;
        let mut contents = Zeroizing::new(String::new());
        file.take(MAX_CONFIG_BYTES + 1)
            .read_to_string(&mut contents)
            .map_err(|_| "deployment config must be readable UTF-8")?;
        if contents.len() as u64 > MAX_CONFIG_BYTES {
            return Err("deployment config is larger than 1 MiB".into());
        }
        Self::from_text(&contents)
    }

    fn from_text(contents: &str) -> ConfigResult<Self> {
        let options = serde_saphyr::Options {
            with_snippet: false,
            ..Default::default()
        };
        let root: Value = serde_saphyr::from_str_with_options(contents, options).map_err(
            |_| "invalid deployment config syntax (expected JSON or YAML, without duplicate keys)",
        )?;
        let root = object(Some(&root), "deployment", &["server", "components", "auth"])?;
        if root
            .get("server")
            .and_then(Value::as_object)
            .is_some_and(|server| server.contains_key("execution_workers"))
        {
            return Err(
                "server.execution_workers is retired; Tokio schedules execution within one process"
                    .into(),
            );
        }
        let server = object(
            root.get("server"),
            "server",
            &[
                "host",
                "port",
                "deployment_mode",
                "local_devices",
                "local_runtime",
                "master_keys",
                "transport_key",
                "archive_retention_s",
                "allow_archive_delete",
                "max_active_runs",
                "secret_preparation_slots",
                "log_dir",
                "session_idle_retry_interval_s",
                "device_rpc_url",
            ],
        )?;
        let auth = object(
            root.get("auth"),
            "auth",
            &["allow_product_registration", "admin"],
        )?;
        let components = object(
            root.get("components"),
            "components",
            &["store", "message_bus"],
        )?;
        let mode = text(server, "deployment_mode", "server.deployment_mode")?;
        let mode = deployment::mode(mode.as_deref().unwrap_or("cluster"))?;
        let store = deployment::store_settings(components.get("store"), mode)?;
        let bus = deployment::bus_settings(components.get("message_bus"), mode)?;
        let registration = boolean(
            auth,
            "allow_product_registration",
            "auth.allow_product_registration",
        )?;
        let local = text(server, "local_devices", "server.local_devices")?;
        let local_devices_allowed = local_devices(local.as_deref())?;
        let transport =
            text(server, "transport_key", "server.transport_key")?.filter(|pem| !pem.is_empty());
        let keys = parse_master_keys(server.get("master_keys"))?;
        if mode == DeploymentMode::Cluster {
            require_cluster(
                registration,
                local.as_deref(),
                transport.as_deref(),
                keys.as_ref(),
            )?;
            if server
                .get("local_runtime")
                .is_some_and(|raw| !raw.is_null())
            {
                return Err(
                    "server.local_runtime: local device runtime is unavailable in cluster mode"
                        .into(),
                );
            }
        }
        let port = match server.get("port") {
            None => DEFAULT_PORT,
            Some(value) => value
                .as_u64()
                .and_then(|n| u16::try_from(n).ok())
                .ok_or("server.port: expected an integer in 0..65535")?,
        };
        let archive_retention_s = match server.get("archive_retention_s") {
            None => DEFAULT_RETENTION_S,
            Some(value) => value
                .as_f64()
                .filter(|seconds| seconds.is_finite() && *seconds > 0.0)
                .ok_or("server.archive_retention_s: expected positive finite seconds")?,
        };
        // At least one slot keeps the dispatcher able to advance work at all.
        let max_active_runs = usize::try_from(deployment::bounded_integer(
            server,
            "max_active_runs",
            "server.max_active_runs",
            DEFAULT_MAX_ACTIVE_RUNS as u32,
            1..=MAX_ACTIVE_RUNS_LIMIT as u32,
        )?)
        .expect("the in-flight limit fits the platform's pointer width");
        let secret_preparation_slots = usize::try_from(deployment::bounded_integer(
            server,
            "secret_preparation_slots",
            "server.secret_preparation_slots",
            DEFAULT_SECRET_PREPARATION_SLOTS as u32,
            1..=SECRET_PREPARATION_SLOTS_LIMIT as u32,
        )?)
        .expect("the preparation limit fits the platform's pointer width");
        Ok(Self {
            deployment_mode: mode,
            host: text(server, "host", "server.host")?.unwrap_or_else(|| DEFAULT_HOST.into()),
            port,
            store,
            bus,
            registration_requested: registration.unwrap_or(false),
            transport_private_key_pem: transport,
            master_keys: keys,
            local_devices_allowed,
            log_dir: optional_text(server, "log_dir", "server.log_dir")?
                .map(|path| deployment::absolute_path(path, "server.log_dir"))
                .transpose()?,
            session_idle_retry_interval: match server.get("session_idle_retry_interval_s") {
                Some(value) => session_idle_retry_interval(value.as_f64())?,
                None => crate::notify::RETRY_INTERVAL,
            },
            device_rpc_url: optional_text(server, "device_rpc_url", "server.device_rpc_url")?
                .map(deployment::device_rpc_url)
                .transpose()?,
            archive_retention_s,
            allow_archive_delete: boolean(
                server,
                "allow_archive_delete",
                "server.allow_archive_delete",
            )?
            .unwrap_or(false),
            max_active_runs,
            secret_preparation_slots,
            local_runtime: deployment::local_runtime(server.get("local_runtime"))?,
            admin: deployment::admin_settings(auth.get("admin"))?,
        })
    }
}

fn session_idle_retry_interval(seconds: Option<f64>) -> ConfigResult<Duration> {
    seconds
        .and_then(|value| Duration::try_from_secs_f64(value).ok())
        .filter(|interval| !interval.is_zero())
        .ok_or_else(|| "server.session_idle_retry_interval_s: expected positive finite seconds".into())
}

fn require_cluster(
    registration: Option<bool>,
    local: Option<&str>,
    pem: Option<&str>,
    keys: Option<&MasterKeys>,
) -> ConfigResult<()> {
    if registration != Some(false) {
        return Err("auth.allow_product_registration: cluster requires explicit false".into());
    }
    if local != Some("deny") {
        return Err("server.local_devices: cluster requires explicit deny".into());
    }
    let pem = pem
        .filter(|pem| !pem.trim().is_empty())
        .ok_or("server.transport_key: cluster requires a persistent transport private key")?;
    let key = RsaPrivateKey::from_pkcs8_pem(pem.trim())
        .or_else(|_| RsaPrivateKey::from_pkcs1_pem(pem.trim()))
        .map_err(
            |_| "server.transport_key: expected an RSA private PEM key of at least 2048 bits",
        )?;
    if key.n().bits() < 2048 || key.validate().is_err() {
        return Err(
            "server.transport_key: expected an RSA private PEM key of at least 2048 bits".into(),
        );
    }
    if keys.is_none() {
        return Err("server.master_keys: cluster requires a master keyring".into());
    }
    Ok(())
}

fn parse_master_keys(raw: Option<&Value>) -> ConfigResult<Option<MasterKeys>> {
    let Some(raw) = raw.filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let map = object(Some(raw), "server.master_keys", &["active", "keys"])?;
    let entries = map
        .get("keys")
        .and_then(Value::as_array)
        .filter(|entries| !entries.is_empty())
        .ok_or("server.master_keys.keys: expected a nonempty array")?;
    let keys = entries
        .iter()
        .map(|entry| {
            let entry = object(Some(entry), "server.master_keys.keys[]", &["kid", "key"])?;
            Ok((
                required_text(entry, "kid", "server.master_keys.keys[].kid")?,
                required_text(entry, "key", "server.master_keys.keys[].key")?,
            ))
        })
        .collect::<ConfigResult<Vec<_>>>()?;
    let active =
        text(map, "active", "server.master_keys.active")?.unwrap_or_else(|| keys[0].0.clone());
    checked_master_keys(active, keys).map(Some)
}

fn master_keys_from_env() -> ConfigResult<Option<MasterKeys>> {
    let active_id = env_string("ANYWHERE_MASTER_KEY_ACTIVE_KID")?;
    let active_key = env_string("ANYWHERE_MASTER_KEY_ACTIVE")?;
    let previous_id = env_string("ANYWHERE_MASTER_KEY_PREVIOUS_KID")?;
    let previous_key = env_string("ANYWHERE_MASTER_KEY_PREVIOUS")?;
    let active = match (active_id, active_key) {
        (Some(id), Some(key)) => Some((id, key)),
        (None, None) => env_string("ANYWHERE_MASTER_KEY")?.map(|key| ("current".into(), key)),
        _ => {
            return Err(
                "server.master_keys: active key and key identifier must both be set".into(),
            );
        }
    };
    let previous = match (previous_id, previous_key) {
        (Some(id), Some(key)) if active.is_some() => Some((id, key)),
        (None, None) => None,
        _ => {
            return Err(
                "server.master_keys: a previous key requires its identifier and an active key"
                    .into(),
            );
        }
    };
    let Some((id, key)) = active else {
        return Ok(None);
    };
    let mut entries = vec![(id.clone(), key)];
    entries.extend(previous);
    checked_master_keys(id, entries).map(Some)
}

fn checked_master_keys(active: String, keys: Vec<(String, String)>) -> ConfigResult<MasterKeys> {
    let mut seen = HashSet::new();
    for (kid, key) in &keys {
        if kid.len() > 64
            || kid.trim().is_empty()
            || !kid.bytes().all(|byte| (b' '..=b'~').contains(&byte))
        {
            return Err("server.master_keys.keys[].kid: expected a nonempty ASCII key identifier of at most 64 bytes".into());
        }
        if !seen.insert(kid) {
            return Err("server.master_keys.keys[].kid: duplicate key identifier".into());
        }
        let mut decoded = Zeroizing::new([0; 33]);
        if key.len() != 44 || STANDARD.decode_slice(key, &mut *decoded).ok() != Some(32) {
            return Err(
                "server.master_keys.keys[].key: expected a base64-encoded 32-byte key".into(),
            );
        }
    }
    if !seen.contains(&active) {
        return Err("server.master_keys.active: must identify an entry in keys".into());
    }
    Ok(MasterKeys { active, keys })
}

fn object<'a>(value: Option<&'a Value>, field: &str, allowed: &[&str]) -> ConfigResult<&'a Object> {
    static EMPTY: std::sync::LazyLock<Object> = std::sync::LazyLock::new(Object::new);
    let map = match value {
        None | Some(Value::Null) if field != "deployment" => &EMPTY,
        Some(Value::Object(map)) => map,
        _ => return Err(format!("{field}: expected an object")),
    };
    if map.keys().any(|key| !allowed.contains(&key.as_str())) {
        if allowed.is_empty() {
            return Err(format!("{field}: no settings are accepted"));
        }
        return Err(format!(
            "{field}: unknown setting (expected {})",
            allowed.join(", ")
        ));
    }
    Ok(map)
}

fn text(map: &Object, key: &str, field: &str) -> ConfigResult<Option<String>> {
    map.get(key)
        .map(|value| {
            let value = value
                .as_str()
                .ok_or_else(|| format!("{field}: expected a string"))?;
            expand_placeholders(value, field)
        })
        .transpose()
}

fn optional_text(map: &Object, key: &str, field: &str) -> ConfigResult<Option<String>> {
    if map.get(key).is_some_and(Value::is_null) {
        Ok(None)
    } else {
        text(map, key, field)
    }
}

fn boolean(map: &Object, key: &str, field: &str) -> ConfigResult<Option<bool>> {
    map.get(key)
        .map(|value| {
            value
                .as_bool()
                .ok_or_else(|| format!("{field}: expected a boolean"))
        })
        .transpose()
}

fn env_string(name: &str) -> ConfigResult<Option<String>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(format!("{name}: expected UTF-8")),
    }
}

fn env_port(name: &str, fallback: u16) -> ConfigResult<u16> {
    match env_string(name)?.as_deref() {
        None | Some("") => Ok(fallback),
        Some(port) => port
            .trim()
            .parse()
            .map_err(|_| format!("{name}: expected an integer in 0..65535")),
    }
}

fn env_boolean(name: &str) -> ConfigResult<Option<bool>> {
    match env_string(name)?.as_deref() {
        None => Ok(None),
        Some("true") => Ok(Some(true)),
        Some("false") => Ok(Some(false)),
        _ => Err(format!("{name}: expected true or false")),
    }
}

fn expand_placeholders(value: &str, field: &str) -> ConfigResult<String> {
    let mut expanded = String::new();
    let mut tail = value;
    while let Some((prefix, reference)) = tail.split_once("${") {
        expanded.push_str(prefix);
        let Some((name, rest)) = reference.split_once('}') else {
            return Err(format!("{field}: unterminated environment placeholder"));
        };
        if name.is_empty()
            || !name.bytes().enumerate().all(|(index, byte)| {
                byte == b'_' || byte.is_ascii_alphabetic() || index > 0 && byte.is_ascii_digit()
            })
        {
            return Err(format!("{field}: invalid environment placeholder"));
        }
        let resolved = env_string(name)?
            .ok_or_else(|| format!("{field}: environment variable {name} is not set"))?;
        expanded.push_str(&resolved);
        if expanded.len() as u64 > MAX_CONFIG_BYTES {
            return Err(format!("{field}: expanded string is larger than 1 MiB"));
        }
        tail = rest;
    }
    expanded.push_str(tail);
    if expanded.len() as u64 > MAX_CONFIG_BYTES {
        return Err(format!("{field}: expanded string is larger than 1 MiB"));
    }
    Ok(expanded)
}

fn required_text(map: &Object, key: &str, field: &str) -> ConfigResult<String> {
    text(map, key, field)?
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("{field}: expected a nonempty string"))
}

fn local_devices(value: Option<&str>) -> ConfigResult<bool> {
    match value {
        Some("allow") => Ok(true),
        None | Some("deny") => Ok(false),
        _ => Err("server.local_devices: expected allow or deny".into()),
    }
}

pub(crate) fn expand_home(path: &Path) -> ConfigResult<PathBuf> {
    if let Ok(tail) = path.strip_prefix("~") {
        return env::home_dir()
            .map(|home| home.join(tail))
            .ok_or_else(|| "cannot resolve the home directory".into());
    }
    Ok(path.to_owned())
}

#[cfg(test)]
mod tests {
    use std::sync::OnceLock;

    use rand::rngs::OsRng;
    use rsa::pkcs8::{EncodePrivateKey, LineEnding};
    use serde_json::json;

    use super::*;

    fn cluster_fixture() -> Value {
        static TRANSPORT: OnceLock<Zeroizing<String>> = OnceLock::new();
        let transport = TRANSPORT.get_or_init(|| {
            RsaPrivateKey::new(&mut OsRng, 2048)
                .unwrap()
                .to_pkcs8_pem(LineEnding::LF)
                .unwrap()
        });
        json!({
            "server": {
                "deployment_mode": "cluster", "local_devices": "deny",
                "transport_key": transport.as_str(),
                "master_keys": {"active": "first", "keys":[{"kid":"first", "key": STANDARD.encode([0; 32])}]},
                "device_rpc_url": "https://[::1]:5678/",
            },
            "components": {
                "store": {"type": "postgres", "config": {"dsn": "postgresql://test@127.0.0.1:1/fixture", "schema": ""}},
                "message_bus": {"type": "redis", "config": {"host": "127.0.0.1", "port": 6379, "db": 8, "password": "fixture-only"}},
            },
            "auth": {"allow_product_registration": false, "admin": {
                "origin": "https://example.invalid", "trusted_proxy_cidrs": ["127.0.0.1/32", "2001:db8::/64"],
            }},
        })
    }

    #[test]
    fn deployment_returns_typed_cloud_settings_without_opening_connections() {
        let fixture = cluster_fixture();
        let config = Config::from_text(&fixture.to_string()).unwrap();
        assert!(config.deployment_mode == DeploymentMode::Cluster);
        assert!(
            matches!(config.store, StoreSettings::Postgres { schema, min_pool_size: 1, max_pool_size, .. }
            if schema == "public" && max_pool_size == DEFAULT_MAX_POOL_SIZE)
        );
        assert!(
            matches!(config.bus, BusSettings::Redis { host, port: 6379, db: 8, password: Some(password) }
            if host == "127.0.0.1" && password == "fixture-only")
        );
        assert_eq!(config.device_rpc_url.as_deref(), Some("https://[::1]:5678"));
        assert_eq!(config.admin.unwrap().origin, "https://example.invalid");
        assert!(!config.registration_requested);
        assert!(!config.local_devices_allowed);

        let mut mysql = fixture;
        mysql["components"]["store"] = json!({"type":"mysql", "config": {
            "dsn":"mysql+pymysql://u:p@127.0.0.1/fixture?unix_socket=/tmp/mock.sock", "max_pool_size":2,
        }});
        let config = Config::from_text(&mysql.to_string()).unwrap();
        assert!(
            matches!(config.store, StoreSettings::Mysql { dsn, max_pool_size, .. }
            if dsn == "mysql://u:p@127.0.0.1/fixture?socket=/tmp/mock.sock" && max_pool_size.get() == 2)
        );
    }

    #[test]
    // @scenario config-invalid@87281c2701f0be3e
// @scenario deployment-mode-guard@98d1fce92de6bbc4
fn invalid_cloud_options_and_retired_worker_setting_do_not_echo_values() {
        let changed = [
            (
                "auth",
                "allow_product_registration",
                json!(true),
                "cluster requires explicit false",
            ),
            (
                "server",
                "local_devices",
                json!("allow"),
                "cluster requires explicit deny",
            ),
            (
                "server",
                "transport_key",
                json!("synthetic-private"),
                "server.transport_key",
            ),
            (
                "server",
                "master_keys",
                Value::Null,
                "cluster requires a master keyring",
            ),
            (
                "server",
                "execution_workers",
                json!(1),
                "execution_workers is retired",
            ),
            (
                "server",
                "local_runtime",
                json!({}),
                "local device runtime is unavailable in cluster mode",
            ),
        ];
        let mut fixture = cluster_fixture();
        for (section, key, value, expected) in changed {
            let previous = fixture[section]
                .as_object_mut()
                .unwrap()
                .insert(key.into(), value);
            assert!(matches!(Config::from_text(&fixture.to_string()), Err(error)
                if error.contains(expected) && !error.contains("synthetic-private") && !error.contains("fixture-only")));
            let scope = fixture[section].as_object_mut().unwrap();
            if let Some(previous) = previous {
                scope.insert(key.into(), previous);
            } else {
                scope.remove(key);
            }
        }
    }

    #[test]
    // @scenario config-invalid@87281c2701f0be3e
fn unknown_server_fields_are_rejected_in_json_and_yaml() {
        const MARKER: &str = "synthetic-value-not-for-diagnostics";
        let sample = include_str!("../../../config/single.yaml");
        let yaml = sample.replace("  port: 8787", &format!("  prt: {MARKER}"));
        let json = json!({
            "server": {"deployment_mode": "single", "prt": MARKER},
            "components": {"store": {"type": "sqlite"}, "message_bus": {"type": "in_process"}},
        });
        for source in [yaml, json.to_string()] {
            assert!(matches!(Config::from_text(&source), Err(error)
                if error.starts_with("server: unknown setting") && !error.contains(MARKER)));
        }
    }

    #[test]
    fn concurrency_limits_default_and_accept_only_bounded_integers() {
        const MARKER: u64 = 987_654_321;
        let contract: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../../semantic/specs/01-foundation/contracts/server-concurrency.schema.json"
        )))
        .unwrap();
        for (key, default, maximum) in [
            ("max_active_runs", DEFAULT_MAX_ACTIVE_RUNS, MAX_ACTIVE_RUNS_LIMIT),
            ("secret_preparation_slots", DEFAULT_SECRET_PREPARATION_SLOTS, SECRET_PREPARATION_SLOTS_LIMIT),
        ] {
            let field = &contract["properties"][key];
            assert_eq!(field["type"], "integer");
            assert_eq!(field["minimum"], 1);
            assert_eq!(field["default"], default);
            assert_eq!(field["maximum"], maximum);
        }
        assert_eq!(contract["properties"]["execution_workers"], false);
        let mut fixture = cluster_fixture();
        let config = Config::from_text(&fixture.to_string()).unwrap();
        assert_eq!(config.max_active_runs, DEFAULT_MAX_ACTIVE_RUNS);
        assert_eq!(config.secret_preparation_slots, DEFAULT_SECRET_PREPARATION_SLOTS);
        assert_eq!((DEFAULT_MAX_ACTIVE_RUNS, DEFAULT_SECRET_PREPARATION_SLOTS), (256, 8));

        // The two limits are independent: a deployment can raise either one alone.
        fixture["server"]["max_active_runs"] = json!(384);
        let config = Config::from_text(&fixture.to_string()).unwrap();
        assert_eq!((config.max_active_runs, config.secret_preparation_slots), (384, 8));
        fixture["server"]["max_active_runs"] = json!(MAX_ACTIVE_RUNS_LIMIT);
        fixture["server"]["secret_preparation_slots"] = json!(SECRET_PREPARATION_SLOTS_LIMIT);
        let config = Config::from_text(&fixture.to_string()).unwrap();
        assert_eq!(
            (config.max_active_runs, config.secret_preparation_slots),
            (MAX_ACTIVE_RUNS_LIMIT, SECRET_PREPARATION_SLOTS_LIMIT)
        );
        fixture["server"]["max_active_runs"] = json!(1);
        fixture["server"]["secret_preparation_slots"] = json!(1);
        let config = Config::from_text(&fixture.to_string()).unwrap();
        assert_eq!((config.max_active_runs, config.secret_preparation_slots), (1, 1));

        // Zero would strand every hint or every sealed request; the upper bound is the loader's.
        for (key, upper) in [("max_active_runs", MAX_ACTIVE_RUNS_LIMIT), ("secret_preparation_slots", SECRET_PREPARATION_SLOTS_LIMIT)] {
            let mut fixture = fixture.clone();
            for invalid in [json!(0), json!(upper + 1), json!(-1), json!(1.5), json!("8"), json!(true), json!(MARKER)] {
                fixture["server"][key] = invalid.clone();
                assert!(
                    matches!(Config::from_text(&fixture.to_string()), Err(error)
                        if error.starts_with(&format!("server.{key}:")) && !error.contains(&MARKER.to_string())),
                    "{key} must reject {invalid}"
                );
            }
        }
    }

    #[test]
    fn store_connection_settings_default_and_accept_only_bounded_integers() {
        const MARKER: u64 = 987_654_321;
        let contract: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../../semantic/specs/01-foundation/contracts/store-connections.schema.json"
        )))
        .unwrap();
        let fields = &contract["properties"];
        assert_eq!(fields["min_pool_size"]["default"], 1);
        assert_eq!(fields["max_pool_size"]["default"], DEFAULT_MAX_POOL_SIZE.get());
        assert_eq!(fields["statement_cache_size"]["default"], DEFAULT_STATEMENT_CACHE_SIZE);
        assert_eq!(fields["statement_cache_size"]["minimum"], 1);
        assert_eq!(fields["statement_cache_size"]["maximum"], STATEMENT_CACHE_SIZE_LIMIT);
        assert_eq!((DEFAULT_MAX_POOL_SIZE.get(), DEFAULT_STATEMENT_CACHE_SIZE), (16, 256));

        let mut fixture = cluster_fixture();
        let config = Config::from_text(&fixture.to_string()).unwrap();
        assert!(matches!(config.store, StoreSettings::Postgres {
            min_pool_size: 1, max_pool_size, statement_cache_size: DEFAULT_STATEMENT_CACHE_SIZE, ..
        } if max_pool_size == DEFAULT_MAX_POOL_SIZE));

        fixture["components"]["store"] = json!({"type": "mysql", "config": {
            "dsn": "mysql://u:p@127.0.0.1/fixture", "statement_cache_size": STATEMENT_CACHE_SIZE_LIMIT,
        }});
        let config = Config::from_text(&fixture.to_string()).unwrap();
        assert!(matches!(config.store, StoreSettings::Mysql {
            min_pool_size: 1, max_pool_size, statement_cache_size: STATEMENT_CACHE_SIZE_LIMIT, ..
        } if max_pool_size == DEFAULT_MAX_POOL_SIZE));

        for invalid in [json!(0), json!(STATEMENT_CACHE_SIZE_LIMIT + 1), json!(-1), json!(1.5), json!("8"), json!(true), json!(MARKER)] {
            fixture["components"]["store"]["config"]["statement_cache_size"] = invalid.clone();
            assert!(
                matches!(Config::from_text(&fixture.to_string()), Err(error)
                    if error.starts_with("components.store.config.statement_cache_size:") && !error.contains(&MARKER.to_string())),
                "statement_cache_size must reject {invalid}"
            );
        }
    }

    // @scenario archive-delete-policy@d26790392da9547e
    #[test]
    fn archive_policy_defaults_and_rejects_invalid_values() {
        let mut fixture = json!({
            "server": {"deployment_mode":"single", "local_devices":"allow"},
            "components": {"store":{"type":"sqlite"}, "message_bus":{"type":"in_process"}},
        });
        let config = Config::from_text(&fixture.to_string()).unwrap();
        assert_eq!(config.archive_retention_s, 604_800.0);
        assert!(!config.allow_archive_delete);

        fixture["server"]["archive_retention_s"] = json!(86_400.0);
        fixture["server"]["allow_archive_delete"] = json!(true);
        let config = Config::from_text(&fixture.to_string()).unwrap();
        assert_eq!(config.archive_retention_s, 86_400.0);
        assert!(config.allow_archive_delete);

        fixture["server"]["allow_archive_delete"] = json!("yes");
        assert!(matches!(Config::from_text(&fixture.to_string()),
            Err(error) if error.contains("server.allow_archive_delete") && !error.contains("yes")));
        fixture["server"]["allow_archive_delete"] = json!(true);

        for invalid in [0.0, -5.0, f64::NAN, f64::INFINITY] {
            fixture["server"]["archive_retention_s"] = json!(invalid);
            assert!(matches!(Config::from_text(&fixture.to_string()),
                Err(error) if error.contains("server.archive_retention_s")));
        }
        fixture["server"]["archive_retention_s"] = json!(true);
        assert!(matches!(Config::from_text(&fixture.to_string()),
            Err(error) if error.contains("server.archive_retention_s")));
    }

    #[test]
    fn session_idle_retry_interval_is_configurable() {
        let mut config = json!({
            "server": {"deployment_mode":"single"},
            "components": {"store":{"type":"sqlite"}, "message_bus":{"type":"in_process"}},
        });
        assert_eq!(
            Config::from_text(&config.to_string()).unwrap().session_idle_retry_interval,
            Duration::from_secs(1),
        );
        config["server"]["session_idle_retry_interval_s"] = json!(0.125);
        assert_eq!(
            Config::from_text(&config.to_string()).unwrap().session_idle_retry_interval,
            Duration::from_millis(125),
        );
        for invalid in [json!(0), json!(-1), json!("0.1"), Value::Null] {
            config["server"]["session_idle_retry_interval_s"] = invalid;
            assert!(matches!(Config::from_text(&config.to_string()),
                Err(error) if error.starts_with("server.session_idle_retry_interval_s:")));
        }
    }

    // @scenario optional-log-directory@bbcdd0e071809617
    #[test]
    fn parsing_preserves_single_local_runtime_with_no_filesystem_side_effects() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("missing-profile");
        let log = temp.path().join("missing-log-dir");
        let database = temp.path().join("missing-sqlite-dir/engine.db");
        // The device executable is the one the host names. Loading the
        // configuration only reads the string (RS-02): the file is not looked
        // at here, so a path that does not exist still loads.
        let device_executable = temp.path().join("missing-device/anywhere-device");
        let mut fixture = json!({
            "server": {"deployment_mode":"single", "local_devices":"allow", "log_dir":log,
                "local_runtime": {"profile_dir":root, "device_executable":device_executable, "scope":{
                    "operations":["read"], "read_roots":[root], "write_roots":[], "deny_roots":[],
                    "allow_unsandboxed":false,
                }},
            },
            "components": {"store":{"type":"sqlite", "config":{"path":database}}, "message_bus":{"type":"in_process"}},
        });
        let config = Config::from_text(&fixture.to_string()).unwrap();
        let local = config.local_runtime.unwrap();
        assert_eq!(local.profile_dir, root);
        assert_eq!(local.device_executable, device_executable);
        assert_eq!(local.operations, ["read"]);
        assert_eq!(local.read_roots, [root]);
        assert!(
            local.write_roots.is_empty() && local.deny_roots.is_empty() && !local.allow_unsandboxed
        );
        assert_eq!(config.log_dir.as_deref(), Some(log.as_path()));
        assert!(matches!(config.store, StoreSettings::Sqlite { path } if path == database));
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 0);

        fixture["server"]["local_runtime"]["scope"]
            .as_object_mut()
            .unwrap()
            .remove("deny_roots");
        assert!(
            matches!(Config::from_text(&fixture.to_string()), Err(error) if error.contains("server.local_runtime.scope.deny_roots"))
        );
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 0);

        fixture["server"].as_object_mut().unwrap().remove("local_runtime");
        fixture["components"]["store"]["config"]["path"] = json!("engine.db");
        for invalid in [json!("relative-log-dir"), json!(""), json!(7)] {
            fixture["server"]["log_dir"] = invalid;
            assert!(matches!(Config::from_text(&fixture.to_string()),
                Err(error) if error.contains("server.log_dir") && !error.contains("relative-log-dir")));
        }
        fixture["server"].as_object_mut().unwrap().remove("log_dir");
        let config = Config::from_text(&fixture.to_string()).unwrap();
        assert_eq!(config.log_dir, None);
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 0);
    }

    /// `server.local_runtime.device_executable` is the path of the Local Device
    /// executable the host names. It is required whenever `local_runtime` is
    /// written, and loading it is a string-level check alone: the report names
    /// the key, and nothing on disk is looked at to produce it (RS-02).
    #[test]
    fn local_runtime_requires_an_absolute_device_executable_without_looking_at_disk() {
        const KEY: &str = "server.local_runtime.device_executable";
        // An absolute path has the host platform's shape: a leading slash is not one on Windows, where
        // the same refusal would then be about the drive and not about what this case varies.
        let (named_by_host, with_a_nul) = if cfg!(windows) {
            ("C:\\named-by-host\\anywhere-device", "C:\\named-by-host\\anywhere\0-device")
        } else {
            ("/named-by-host/anywhere-device", "/named-by-host/anywhere\0-device")
        };
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("profile");
        let mut fixture = json!({
            "server": {"deployment_mode":"single", "local_devices":"allow",
                "local_runtime": {"profile_dir":root, "device_executable":named_by_host, "scope":{
                    "operations":["file.read"], "read_roots":[root], "write_roots":[], "deny_roots":[],
                    "allow_unsandboxed":false,
                }},
            },
            "components": {"store":{"type":"sqlite", "config":{"path":"engine.db"}}, "message_bus":{"type":"in_process"}},
        });
        fn named(fixture: &Value) -> ConfigResult<PathBuf> {
            Ok(Config::from_text(&fixture.to_string())?.local_runtime.unwrap().device_executable)
        }
        assert_eq!(named(&fixture).unwrap(), PathBuf::from(named_by_host));

        // Missing: the report names the key and asks for a value. It is a
        // different sentence from the one a present-but-relative value gets.
        fixture["server"]["local_runtime"].as_object_mut().unwrap().remove("device_executable");
        let missing = match Config::from_text(&fixture.to_string()) {
            Err(error) => error,
            Ok(_) => panic!("a local_runtime without device_executable must be refused"),
        };
        assert!(missing.contains(KEY), "the missing key must be named: {missing}");
        assert!(missing.contains("nonempty string"), "{missing}");
        for blank in [json!(""), json!("   ")] {
            fixture["server"]["local_runtime"]["device_executable"] = blank;
            assert!(matches!(Config::from_text(&fixture.to_string()), Err(error)
                if error.contains(KEY) && error.contains("nonempty string")));
        }

        // Present but not a string, not absolute, or carrying a NUL byte.
        for not_a_string in [json!(7), json!(true), json!(["/abs"]), json!({"path":"/abs"}), Value::Null] {
            fixture["server"]["local_runtime"]["device_executable"] = not_a_string.clone();
            assert!(
                matches!(Config::from_text(&fixture.to_string()), Err(error)
                    if error.contains(KEY) && error.contains("expected a string")),
                "{not_a_string} must be refused as a non-string"
            );
        }
        for relative in [json!("anywhere-device"), json!("./bin/anywhere-device"), json!("../bin/anywhere-device")] {
            fixture["server"]["local_runtime"]["device_executable"] = relative.clone();
            assert!(
                matches!(Config::from_text(&fixture.to_string()), Err(error)
                    if error.starts_with(KEY) && error.contains("expected an absolute path")),
                "{relative} must be refused as a relative path"
            );
        }
        fixture["server"]["local_runtime"]["device_executable"] = json!(with_a_nul);
        assert!(matches!(Config::from_text(&fixture.to_string()), Err(error)
            if error.starts_with(KEY) && error.contains("expected an absolute path")));

        // No disk was looked at: a path to a file that does not exist loads,
        // and nothing was created beside it. Whether the file exists is
        // checked when the Device is started, not when the config is loaded.
        let absent = temp.path().join("not-built/anywhere-device");
        fixture["server"]["local_runtime"]["device_executable"] = json!(absent);
        assert_eq!(named(&fixture).unwrap(), absent);
        assert!(!absent.exists());
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 0);

        // The key is spelled exactly; a misspelling is an unknown setting.
        fixture["server"]["local_runtime"].as_object_mut().unwrap().remove("device_executable");
        fixture["server"]["local_runtime"]["device_executable_path"] = json!("/named-by-host/anywhere-device");
        assert!(matches!(Config::from_text(&fixture.to_string()), Err(error)
            if error.starts_with("server.local_runtime: unknown setting")));

        fixture["server"]["local_runtime"].as_object_mut().unwrap().remove("device_executable_path");
        // A `${VARIABLE}` placeholder is not exercised here: setting a variable
        // needs `unsafe`, which this workspace forbids even in tests. The key
        // is read through the same `required_text` → `absolute_path` pair as
        // `profile_dir`, so it takes the same expansion path as that setting.
        fixture["server"]["local_runtime"]["device_executable"] = json!(named_by_host);
        assert_eq!(named(&fixture).unwrap(), PathBuf::from(named_by_host));
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 0);
    }
}
