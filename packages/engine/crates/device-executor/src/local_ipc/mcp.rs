//! Runtime-owned MCP. Bindings supply verified authorization domains and session namespaces.
//!
//! Both transports are built on macOS and Linux from one implementation: the
//! STDIO pool and the fixed-endpoint HTTP pool. A binding decides which it
//! will authorize — HTTP needs a separate authenticated domain — and neither
//! transport answers for the other.
//!
//! Both pools use the same implementation on Windows, macOS and Linux.
//! STDIO uses one native process adapter per platform.

mod http;
mod instance;
pub(in crate::local_ipc) mod local;
mod managed;
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[path = "mcp/pipe_posix.rs"]
mod pipe;
#[cfg(target_os = "windows")]
#[path = "mcp/pipe_windows.rs"]
mod pipe;
#[cfg(target_os = "windows")]
mod input_windows;
mod rpc;

#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod tests;

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::process::{Command, Stdio};

#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
use std::{env, fs};

use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use sha2::{Digest, Sha256};

use super::{Fault, files, valid_id};
use instance::{Activity, Instance};

pub(crate) const OPERATIONS: &[&str] = &["mcp.open", "mcp.send", "mcp.close_owner"];
const MAX_LAUNCH_BYTES: usize = 160 * 1024;
const MAX_NAMESPACE_BYTES: usize = 8192;
const OPEN_LIMIT: Duration = Duration::from_secs(30);
const IDLE_LEASE: Duration = Duration::from_secs(120);
const CLOSE_LIMIT: Duration = Duration::from_secs(4);

pub(crate) struct Invocation<'a> {
    pub(crate) runtime_instance_id: &'a str,
    pub(crate) request_id: &'a str,
    /// An opaque, verified authority and session namespace from the binding.
    pub(crate) namespace: &'a str,
    /// Required for HTTP. This is the authenticated authorization domain, not
    /// a URL, upstream credential, or request-supplied session/owner name.
    pub(crate) authorization_domain: Option<&'a str>,
    pub(crate) operation: &'a str,
    pub(crate) params: &'a RawValue,
}

#[derive(PartialEq, Eq)]
struct Origin {
    runtime_instance_id: String,
    namespace: String,
    owner: String,
}

impl Origin {
    fn matches(&self, call: &Invocation<'_>) -> bool {
        self.runtime_instance_id == call.runtime_instance_id
            && self.namespace == call.namespace
    }
}

#[cfg_attr(test, derive(Default))]
pub(crate) struct McpPool {
    managed: Option<managed::ManagedLaunch>,
    registry: Mutex<Registry>,
        http_io: http::Io,
}

#[derive(Clone)]
enum Entry {
    Stdio(Arc<Instance>),
        Http(Arc<http::Instance>),
}

impl Entry {
    fn owned_by(&self, call: &Invocation<'_>, owner: &str) -> bool {
        match self {
            Self::Stdio(entry) => entry.origin.matches(call) && entry.origin.owner == owner,
            Self::Http(entry) => entry.origin.owned_by(call, owner),
        }
    }

    fn stop(&self) {
        match self {
            Self::Stdio(entry) => entry.stop(),
            Self::Http(entry) => entry.stop(),
        }
    }

    fn cleaned(&self) -> Option<bool> {
        match self {
            Self::Stdio(entry) => entry.cleaned(),
            Self::Http(entry) => entry.cleaned(),
        }
    }

    fn wait_until_cleaned(&self, deadline: Instant, cancelled: &dyn Fn() -> bool) -> bool {
        match self {
            Self::Stdio(entry) => entry.wait_until_cleaned(deadline, cancelled),
            Self::Http(entry) => entry.wait_until_cleaned(deadline, cancelled),
        }
    }
}

enum Active {
    Stdio(Arc<Instance>, Activity),
        Http(Arc<http::Instance>, http::Activity),
}

#[derive(Default)]
struct Registry {
    entries: Vec<Entry>,
    closed: bool,
    cleanup_failed: bool,
}

impl Registry {
    fn check_open(&mut self) -> Result<(), Fault> {
        if self.closed {
            return Err(Fault::rejected(
                "DEVICE_UNAVAILABLE",
                "Device MCP pool is closing",
            ));
        }
        self.prune();
        Ok(())
    }

    fn prune(&mut self) {
        self.entries.retain(|entry| match entry.cleaned() {
            Some(confirmed) => {
                self.cleanup_failed |= !confirmed;
                // Preserve unconfirmed process cleanup. HTTP always releases locally.
                !confirmed && matches!(entry, Entry::Stdio(_))
            }
            None => true,
        });
    }

    fn new_id(&self) -> Result<String, Fault> {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce)
            .map_err(|_| Fault::rejected("DEVICE_UNAVAILABLE", "MCP identity is unavailable"))?;
        Ok(format!("mcp-{:032x}", u128::from_be_bytes(nonce)))
    }
}

impl McpPool {
    /// The managed STDIO MCP entry point of a Run binding. Every Run serves
    /// STDIO MCP (DV-02, DV-48); it pins no launch directory, because the
    /// caller declares `cwd` on each `mcp.open` and the device verifies that
    /// directory then.
    pub(crate) fn managed() -> Result<Self, Fault> {
        Ok(Self::with_managed(Some(managed::ManagedLaunch::capture()?)))
    }

    fn with_managed(managed: Option<managed::ManagedLaunch>) -> Self {
        Self {
            managed,
            registry: Mutex::default(),
                        http_io: http::Io::default(),
        }
    }

    pub(crate) fn dispatch(
        &self,
        call: Invocation<'_>,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        if !valid_namespace(call.namespace)
            || call
                .authorization_domain
                .is_some_and(|domain| !valid_namespace(domain))
        {
            return Err(Fault::rejected(
                "PERMISSION_DENIED",
                "MCP requires verified caller scope",
            ));
        }
        if !valid_id(call.runtime_instance_id)
            || !valid_id(call.request_id)
        {
            return Err(files::invalid("Invalid MCP invocation identity"));
        }
        match call.operation {
            "mcp.open" => self.open(&call, recheck, cancelled),
            "mcp.send" => self.send(&call, recheck, cancelled),
            "mcp.close_owner" => self.close_owner(&call, recheck, cancelled),
            _ => Err(files::unsupported("MCP operation is unavailable")),
        }
    }

    fn open(
        &self,
        call: &Invocation<'_>,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        preflight(recheck, cancelled)?;
        if call.params.get().len() > MAX_LAUNCH_BYTES {
            return Err(Fault::rejected(
                "RESOURCE_EXHAUSTED",
                "Device MCP setup exceeds its byte limit",
            ));
        }
        #[derive(Deserialize)]
        struct Variant {
            transport: Option<String>,
        }
        if files::parse::<Variant>(call.params)?.transport.as_deref() == Some("http") {
            let domain = call
                .authorization_domain
                .ok_or_else(|| files::unsupported("HTTP MCP is unavailable on this binding"))?;
            let (owner, endpoint) = http::Endpoint::parse(call.params)?;
            let io = self.http_io.runtime()?;
            let (entry, _activity) = self.acquire_http(call, domain, owner, &endpoint)?;
            return entry.open(endpoint, io, recheck, cancelled);
        }
        let start = Instant::now();
        let (owner, launch) = Launch::prepare(call.params, self.managed.as_ref())?;
        self.open_stdio(call, owner, &launch, start + launch.initialize_timeout, recheck, cancelled)
    }

    fn open_stdio(
        &self,
        call: &Invocation<'_>,
        owner: String,
        launch: &Launch,
        deadline: Instant,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let (entry, _activity) = self.acquire_stdio(call, owner, launch)?;
        let recheck_launch = || {
            recheck()?;
            if launch.package.is_some() {
                let expired = || cancelled() || Instant::now() >= deadline;
                if expired() {
                    return Err(not_sent());
                }
                // A packaged launch re-verifies the directory it runs from.
                managed::package_directory(Path::new(&launch.root), &launch.cwd)?;
                recheck()?;
            }
            Ok(())
        };
        entry.open(launch, deadline, &recheck_launch, cancelled)
    }

    fn send(
        &self,
        call: &Invocation<'_>,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let request: SendParams<'_> = files::parse(call.params)?;
        if !valid_id(&request.instance_id)
            || !request.timeout_s.is_finite()
            || request.timeout_s <= 0.0
            || request.timeout_s > 300.0
        {
            return Err(files::invalid("Invalid MCP instance identity or timeout"));
        }
        let deadline = Instant::now() + Duration::from_secs_f64(request.timeout_s);
        preflight(recheck, cancelled)?;
        let message = rpc::parse_request(request.message)?;
        let active = self.lookup(call, &request.instance_id)?;
        let response_shape = match &active {
            Active::Stdio(..) => rpc::ReplyShape::Object,
                        Active::Http(..) => rpc::ReplyShape::for_method(
                message["method"].as_str().expect("validated MCP method"),
            ),
        };
        let reply = match active {
            Active::Stdio(entry, _activity) => {
                let recheck_stdio = || recheck();
                entry.send(message, deadline, &recheck_stdio, cancelled)?
            }
                        Active::Http(entry, _activity) => entry.send(
                message,
                deadline,
                call.namespace,
                self.http_io.runtime()?,
                recheck,
                cancelled,
            )?,
        };
        if let Some(reply) = &reply {
            // Restoring the caller ID must leave space for the Device envelope.
            rpc::encode_response(reply, response_shape)
                .map_err(|_| unknown("MCP response exceeds its byte limit"))?;
        }
        Ok(json!({"message": reply}))
    }

    fn close_owner(
        &self,
        call: &Invocation<'_>,
        recheck: &dyn Fn() -> Result<(), Fault>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let request: CloseParams = files::parse(call.params)?;
        if !valid_id(&request.owner) {
            return Err(files::invalid("Invalid MCP owner"));
        }
        let closing = {
            let mut registry = self.registry.lock().unwrap();
            registry.check_open()?;
            preflight(recheck, cancelled)?;
            let mut closing = Vec::new();
            for entry in &registry.entries {
                if entry.owned_by(call, &request.owner) {
                    entry.stop();
                    closing.push(entry.clone());
                }
            }
            closing
        };
        if !finish_entries(&closing, cancelled) {
            return Err(unknown("MCP owner cleanup is unconfirmed"));
        }
        Ok(json!({"ok": true}))
    }

    fn acquire_stdio(
        &self,
        call: &Invocation<'_>,
        owner: String,
        launch: &Launch,
    ) -> Result<(Arc<Instance>, Activity), Fault> {
        let mut registry = self.registry.lock().unwrap();
        registry.check_open()?;
        for entry in &registry.entries {
            if let Entry::Stdio(entry) = entry
                && entry.origin.matches(call)
                && entry.origin.owner == owner
                && entry.key == launch.key
                && let Some(activity) = entry.acquire(false)
            {
                return Ok((Arc::clone(entry), activity));
            }
        }
        let origin = Origin {
            runtime_instance_id: call.runtime_instance_id.to_owned(),
            namespace: call.namespace.to_owned(),
            owner,
        };
        let entry = Arc::new(Instance::new(
            registry.new_id()?, origin, launch.key,
        ));
        let activity = entry
            .acquire(false)
            .expect("new instance accepts its first open");
        registry.entries.push(Entry::Stdio(Arc::clone(&entry)));
        Ok((entry, activity))
    }

        fn acquire_http(
        &self,
        call: &Invocation<'_>,
        domain: &str,
        owner: String,
        endpoint: &http::Endpoint,
    ) -> Result<(Arc<http::Instance>, http::Activity), Fault> {
        let mut registry = self.registry.lock().unwrap();
        registry.check_open()?;
        for entry in &registry.entries {
            if let Entry::Http(entry) = entry
                && entry.origin.matches_open(call, &owner)
                && entry.key == endpoint.key
                && let Some(activity) = entry.acquire(false)
            {
                return Ok((Arc::clone(entry), activity));
            }
        }
        let origin = http::Origin::new(call, domain, owner, endpoint.stateful);
        let entry = Arc::new(http::Instance::new(
            registry.new_id()?,
            origin,
            endpoint.key,
        ));
        let activity = entry
            .acquire(false)
            .expect("new instance accepts its first open");
        registry.entries.push(Entry::Http(Arc::clone(&entry)));
        Ok((entry, activity))
    }

    fn lookup(
        &self,
        call: &Invocation<'_>,
        id: &str,
    ) -> Result<Active, Fault> {
        let mut registry = self.registry.lock().unwrap();
        registry.check_open()?;
        for entry in &registry.entries {
            match entry {
                Entry::Stdio(entry) if entry.id == id && entry.origin.matches(call) => {
                    if let Some(activity) = entry.acquire(true) {
                        return Ok(Active::Stdio(Arc::clone(entry), activity));
                    }
                }
                                Entry::Http(entry) if entry.id == id && entry.origin.matches(call) => {
                    if let Some(activity) = entry.acquire(true) {
                        return Ok(Active::Http(Arc::clone(entry), activity));
                    }
                }
                _ => (),
            }
        }
        Err(Fault::rejected(
            "MCP_INSTANCE_NOT_FOUND",
            "No live MCP instance belongs to this caller",
        ))
    }

    pub(crate) fn finish(&self) -> bool {
        let entries = {
            let mut registry = self.registry.lock().unwrap();
            registry.closed = true;
            registry.prune();
            for entry in &registry.entries {
                entry.stop();
            }
            registry.entries.clone()
        };
        let ok = finish_entries(&entries, &|| false);
        let mut registry = self.registry.lock().unwrap();
        registry.prune();
        ok && !registry.cleanup_failed
    }
}

impl Drop for McpPool {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

fn finish_entries(entries: &[Entry], cancelled: &dyn Fn() -> bool) -> bool {
    let deadline = Instant::now() + CLOSE_LIMIT;
    let mut confirmed = true;
    for entry in entries {
        confirmed &= entry.wait_until_cleaned(deadline, cancelled);
    }
    confirmed
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenParams {
    root: String,
    cwd: String,
    owner: String,
    name: String,
    command: Vec<String>,
    #[serde(deserialize_with = "rpc::strict_message")]
    env: Value,
    #[serde(default, deserialize_with = "initialize_timeout")]
    initialize_timeout_s: Option<Duration>,
    #[serde(default, deserialize_with = "package_present")]
    package: Option<LaunchPackage>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
/// A packaged STDIO launch: `{name, version}`. Both are checked as single
/// path segments and the version is what the launch is approved over (with
/// `name`, `command` and the env entries). Neither field is used to spell a
/// path: the directory the program runs in is the `cwd` the caller declares
/// in full, and the device checks that directory's own safety facts (DV-48).
struct LaunchPackage {
    name: String,
    version: String,
}

fn package_present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<LaunchPackage>, D::Error> {
    LaunchPackage::deserialize(deserializer).map(Some)
}

fn initialize_timeout<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let seconds = f64::deserialize(deserializer)?;
    if !(seconds > 0.0 && seconds <= 300.0) {
        return Err(serde::de::Error::custom("invalid MCP initialization timeout"));
    }
    Ok(Some(Duration::from_secs_f64(seconds)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SendParams<'a> {
    instance_id: String,
    #[serde(borrow)]
    message: &'a RawValue,
    timeout_s: f64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CloseParams {
    owner: String,
}

struct Launch {
    root: String,
    cwd: PathBuf,
    #[cfg(target_os = "windows")]
    program_path: PathBuf,
    key: [u8; 32],
    argv: Vec<String>,
    environment: BTreeMap<String, String>,
    initialize_timeout: Duration,
    package: Option<LaunchPackage>,
}

impl Launch {
    fn prepare(
        raw: &RawValue,
        managed: Option<&managed::ManagedLaunch>,
    ) -> Result<(String, Self), Fault> {
        let params: OpenParams = files::parse(raw)?;
        if !valid_id(&params.owner)
            || !valid_id(&params.name)
            || !Path::new(&params.root).is_absolute()
            || params.root.contains('\0')
            || !Path::new(&params.cwd).is_absolute()
            || params.cwd.contains('\0')
            || params.command.is_empty()
            || params
                .command
                .iter()
                .any(|arg| arg.is_empty() || arg.contains('\0'))
        {
            return Err(files::invalid("Invalid STDIO MCP launch parameters"));
        }
        let mut environment = BTreeMap::new();
        for (key, value) in params.env.as_object().ok_or_else(rpc::invalid_request)? {
            let value = value
                .as_str()
                .filter(|value| !value.contains('\0'))
                .ok_or_else(rpc::invalid_request)?;
            if key.is_empty() || key.contains(['\0', '=']) {
                return Err(rpc::invalid_request());
            }
            environment.insert(key.clone(), value.to_owned());
        }
        let cwd = match managed {
            Some(managed) => managed.authorize(&params, &mut environment)?,
            #[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
            None if params.package.is_none() => fixture_cwd(&params, &mut environment)?,
            None => return Err(launch_denied()),
        };
        let pwd = cwd.to_str().ok_or_else(location_error)?;
        environment.insert("PWD".to_owned(), pwd.to_owned());
        let encoded = serde_json::to_vec(&(&params.name, &params.command, &environment, pwd))
            .map_err(|_| rpc::invalid_request())?;
        let key = Sha256::digest(encoded).into();
        #[cfg(target_os = "windows")]
        let program_path = cwd.join(&params.command[0]);
        Ok((
            params.owner,
            Self {
                root: params.root,
                cwd,
                #[cfg(target_os = "windows")]
                program_path,
                key,
                argv: params.command,
                environment,
                initialize_timeout: params.initialize_timeout_s.unwrap_or(OPEN_LIMIT),
                package: params.package,
            },
        ))
    }

    /// The POSIX launch: a `Command` in its own process group. A relative
    /// program containing a separator is taken from the working directory.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    fn command(&self) -> Command {
        let exe = &self.argv[0];
        let mut command = if exe.contains('/') && !Path::new(exe).is_absolute() {
            Command::new(self.cwd.join(exe))
        } else {
            Command::new(exe)
        };
        command
            .args(&self.argv[1..])
            .current_dir(&self.cwd)
            .env_clear()
            .envs(&self.environment)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        command
    }

    /// The Windows launch, as the Job crate starts it: the approved program
    /// by its absolute path (never searched for), the working directory as
    /// its own parameter, and the whole environment with uppercase names in
    /// sorted order — the shape `CreateProcessW` is given.
    ///
    /// The environment is the one `authorize` admitted, entry for entry:
    /// every caller name was checked against the trusted names and no two of
    /// them fold to the same Windows name, so uppercasing here renames and
    /// orders without ever merging two entries. A name that would collide
    /// is not resolved here — it makes no launch, because there is no value
    /// this function could choose for it.
    #[cfg(target_os = "windows")]
    fn program(&self) -> Option<anywhere_device_job_windows::Program<'_>> {
        let mut environment = BTreeMap::new();
        for (name, value) in &self.environment {
            let folded = name.to_ascii_uppercase();
            if environment.insert(folded, value.clone()).is_some() {
                return None;
            }
        }
        Some(anywhere_device_job_windows::Program {
            program: &self.program_path,
            arguments: self.argv.clone(),
            directory: &self.cwd,
            environment: environment.into_iter().collect(),
        })
    }
}

fn valid_namespace(namespace: &str) -> bool {
    !namespace.trim().is_empty()
        && !namespace.contains('\0')
        && namespace.len() <= MAX_NAMESPACE_BYTES
}

fn location_error() -> Fault {
    Fault::rejected(
        "MCP_LOCATION_FAILED",
        "MCP working directory is unavailable",
    )
}

fn launch_denied() -> Fault {
    Fault::rejected(
        "PERMISSION_DENIED",
        "STDIO MCP launch is not approved for this Runtime",
    )
}

#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
fn fixture_cwd(
    params: &OpenParams,
    environment: &mut BTreeMap<String, String>,
) -> Result<PathBuf, Fault> {
    let cwd = fs::canonicalize(&params.cwd).map_err(|_| location_error())?;
    if !cwd.is_dir() {
        return Err(location_error());
    }
    environment
        .entry("PATH".to_owned())
        .or_insert_with(|| "/usr/bin:/bin:/usr/sbin:/sbin".to_owned());
    let paths = env::split_paths(&environment["PATH"]).map(|path| {
        if path.is_absolute() {
            path
        } else {
            cwd.join(path)
        }
    });
    let search = env::join_paths(paths)
        .ok()
        .and_then(|value| value.into_string().ok())
        .ok_or_else(rpc::invalid_request)?;
    environment.insert("PATH".to_owned(), search);
    Ok(cwd)
}

fn preflight(
    recheck: &dyn Fn() -> Result<(), Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Result<(), Fault> {
    if cancelled() {
        return Err(not_sent());
    }
    recheck()?;
    if cancelled() { Err(not_sent()) } else { Ok(()) }
}

fn not_sent() -> Fault {
    Fault::rejected("DEVICE_UNAVAILABLE", "MCP request ended before dispatch")
}

fn unknown(detail: &'static str) -> Fault {
    Fault::failed("RESULT_UNKNOWN", detail, true)
}
