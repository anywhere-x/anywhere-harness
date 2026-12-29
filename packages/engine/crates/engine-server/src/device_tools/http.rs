//! Remote Device protocol binding. HTTP and reverse WS share identity, clock and receipt validation.

use std::{
    collections::BTreeMap,
    error::Error,
    io,
    sync::{Arc, atomic::{AtomicBool, Ordering}},
    time::{Duration, Instant},
};

use anywhere_engine_core::PortFuture;
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{
    Certificate, Client, RequestBuilder, Url,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::time::Instant as DispatchInstant;
use zeroize::Zeroizing;

use crate::device_endpoint::{Certainty, DispatchStage, ProductGeneration};

/// Durable dispatch authority the reverse transport re-verifies at its send
/// head; a plain HTTP Device checks the same gate once before the request.
pub(super) type DeviceGate<'a> =
    &'a (dyn Fn() -> PortFuture<'a, Result<(), DeviceError>> + Send + Sync);

/// The admission sample a transfer is currently on (DV-36, DV-31). Each chunk
/// is an independent device request under a recently verified sample; a
/// transfer may outlive the sample its binding was opened with, so a fresh
/// one is taken from the same verified Device once that one is spent. The
/// state lives exactly as long as one transfer and is shared by every remote
/// end of it.
#[derive(Default)]
pub(in crate::device_tools) struct TransferClock {
    /// The sample the transfer took itself, once it has taken one; before
    /// that the binding's own sample is used.
    refreshed: Option<Clock>,
    /// The Device refused a request as expired under the sample the transfer
    /// was on, so that sample is spent on the Device whatever the engine's
    /// own estimate of its age says.
    spent: bool,
}

impl TransferClock {
    /// How many fresh samples a single request may go through. The first
    /// replaces a sample the Device refused; if the Device refuses that one
    /// the same way the clocks disagree by more than a refresh mends, and the
    /// refusal stands.
    const REFUSALS_ALLOWED: u8 = 1;

    fn with(clock: Clock) -> Self {
        Self { refreshed: Some(clock), spent: false }
    }

    /// The sample the transfer is on, if it is still admissible: the one it
    /// took itself, or else the binding's own. `None` when a fresh one is
    /// needed, whichever of the two it was on -- including when the Device
    /// has refused the current one as expired.
    fn admissible<'a>(&'a self, binding: &'a Clock) -> Option<&'a Clock> {
        if self.spent {
            return None;
        }
        match &self.refreshed {
            Some(refreshed) if refreshed.admissible_for_transfer() => Some(refreshed),
            Some(_) => None,
            None => binding.admissible_for_transfer().then_some(binding),
        }
    }
}

enum SendGate<'a> {
    Transport(Option<DeviceGate<'a>>),
    // A direct read has no preceding probe or queue. Its single check must
    // also precede a local preparation error, even if nothing can be sent.
    DirectRead(PortFuture<'a, Result<(), DeviceError>>),
}

use super::{
    DevicePrincipal, Failure, FILE_READ_REPLY_BYTES, MAX_SAFE_INTEGER,
    clock::{Clock, Sample},
    config::{DeviceConfig, HttpConfig, WsConfig},
    local::Payload,
    paths::DeviceOs,
    product::ProductAdmission,
    reverse::{ReverseDeviceClient, Route},
    skill::{ASSET_PACK_REPLY_BYTES, AssetPackReceipt, PackedAsset},
    workspace_device::{Observations, ObservationTarget},
};
// Only the whole-package `asset_unpack` names these two, and it is built for
// the tests alone (see its own note).
#[cfg(test)]
use super::skill::{AssetTarget, AssetUnpackReceipt};

/// The protocol version, as the number the HTTP contract states it (u64 in every receipt).
const PROTOCOL: u64 = crate::device_contract::PROTOCOL_VERSION as u64;
use crate::device_contract::MANIFEST;
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESPONSE: usize = 1024 * 1024;
const MCP_TOOL_CALL_REPLY_BYTES: usize = 73 * 1024 * 1024;

pub(super) struct HttpClient {
    client: Client,
    observations: Observations,
    /// The Engine's own Local Runtime, when this deployment has one. An MCP
    /// source that names a `local` device reaches this same Runtime.
    local: Option<Arc<super::local::LocalRuntimeSlot>>,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Identity {
    protocol_version: u64,
    device_id: String,
    runtime_instance_id: String,
}

impl Identity {
    /// Build an identity from verified local-runtime facts (same fields the
    /// HTTP receipt verifies) for approval snapshots of private bindings.
    pub(super) fn local(
        protocol_version: u64,
        device_id: String,
        runtime_instance_id: String,
    ) -> Self {
        Self {
            protocol_version,
            device_id,
            runtime_instance_id,
        }
    }

    /// Whether this snapshot identity and a live Local runtime are the same
    /// Device for an approved operation (D-06). A Local runtime is rebuilt on
    /// every Engine start: its `runtime_instance_id` is a fresh nonce each
    /// time, so it cannot take part in the comparison, while the `device_id`
    /// (derived from the runtime profile) and the protocol version are stable
    /// across restarts. Those two are the whole of "the same Device": they name
    /// one Device speaking one protocol, and no digest of the contract is
    /// compared (DV-26). Only the identity is compared here; the approved path
    /// and the directory facts still come from the snapshot.
    pub(super) fn same_local_device(&self, protocol_version: u64, device_id: &str) -> bool {
        self.protocol_version == protocol_version && self.device_id == device_id
    }
}

#[derive(Deserialize)]
struct Facts {
    #[serde(flatten)]
    identity: Identity,
    os: DeviceOs,
    request_dedupe: bool,
    directories: BTreeMap<String, String>,
    directory_status: BTreeMap<String, DirectoryStatus>,
    scan_no_follow_symlinks: bool,
    #[serde(default)]
    file_create_new: bool,
    /// The Device's own declaration of the chunked-append mode (DV-52); a
    /// Device that says nothing about it does not have it.
    #[serde(default)]
    file_append: bool,
    admission_clock: Sample,
}

impl Facts {
    fn decode(value: &Value) -> Result<Self, DeviceError> {
        if !value.as_object().is_some_and(crate::device_endpoint::capability_keys_match) {
            return Err(DeviceError::invalid_receipt());
        }
        Self::deserialize(value).map_err(|_| DeviceError::invalid_receipt())
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum DirectoryStatus {
    Available,
    Missing,
    Unsupported,
    Error,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Sandbox {
    Seatbelt,
    Bubblewrap,
    WindowsAclWrite,
    None,
}

pub(super) struct Connected {
    wire: Wire,
    token: Zeroizing<String>,
    identity: Identity,
    clock: Clock,
    root: String,
    pub(super) os: DeviceOs,
    pub(super) directories: BTreeMap<String, String>,
    directory_status: BTreeMap<String, DirectoryStatus>,
    sandbox: Option<Sandbox>,
    remote_shell: Result<super::bash::remote::Claims, &'static str>,
    pub(super) scan_no_follow_symlinks: bool,
    pub(super) file_create_new: bool,
    pub(super) file_append: bool,
}

pub(super) struct ExecTarget {
    id: String,
    fingerprint: String,
    at_send_head: AtomicBool,
}

enum Wire {
    Http {
        endpoint: Url,
        client: Client,
        authorization: HeaderValue,
    },
    Reverse(Route),
    /// A Local Run binding: the private IPC pipes this Engine already holds.
    /// A Run serves STDIO MCP by itself (DV-02), so an MCP source naming it
    /// reaches the same Runtime the file and command operations use.
    Local(Arc<super::local::LocalDevice>),
}

pub(super) struct Scope<'a> {
    pub(super) principal: &'a DevicePrincipal,
    pub(super) session_id: &'a str,
    pub(super) agent_id: &'a str,
}

impl Scope<'_> {
    pub(super) fn auth_context(&self) -> Value {
        json!({
            "kind":"agent_session",
            "product_id":self.principal.product_id,
            "product_auth_version":self.principal.product_auth_version.to_string(),
            "product_key_version":self.principal.product_key_version.to_string(),
            "session_id":self.session_id,
            "agent_id":self.agent_id,
        })
    }
}

#[derive(Clone, Copy)]
pub(super) struct ProcessAdmission<'a> {
    pub(super) scope: &'a Scope<'a>,
    pub(super) current: &'a (dyn Fn() -> PortFuture<'a, bool> + Sync),
}

#[derive(Clone, Copy)]
pub(super) struct McpAdmission<'a> {
    pub(super) scope: &'a Scope<'a>,
    pub(super) send_by: DispatchInstant,
    pub(super) current: &'a (dyn Fn() -> PortFuture<'a, Result<(), DeviceError>> + Sync),
}

impl McpAdmission<'_> {
    pub(super) async fn check(self) -> Result<(), DeviceError> {
        let expired = || DeviceError::before_send("REQUEST_EXPIRED");
        if DispatchInstant::now() >= self.send_by {
            return Err(expired());
        }
        let current = tokio::time::timeout_at(self.send_by, (self.current)()).await.map_err(|_| expired())?;
        if DispatchInstant::now() >= self.send_by {
            return Err(expired());
        }
        current
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(super) struct DeviceError {
    pub(super) code: &'static str,
    pub(super) detail: Option<String>,
    pub(super) dispatch_stage: DispatchStage,
    pub(super) result_certainty: Certainty,
    pub(super) receipt_verified: bool,
}

impl DeviceError {
    pub(super) fn before_send(code: &'static str) -> Self {
        Self {
            code,
            detail: None,
            dispatch_stage: DispatchStage::NotSent,
            result_certainty: Certainty::NotExecuted,
            receipt_verified: false,
        }
    }

    pub(super) fn sent(code: &'static str, result_certainty: Certainty) -> Self {
        Self {
            code,
            detail: None,
            dispatch_stage: DispatchStage::Sent,
            result_certainty,
            receipt_verified: false,
        }
    }

    pub(super) fn verified_failure(code: &'static str, result_certainty: Certainty) -> Self {
        Self {
            receipt_verified: true,
            ..Self::sent(code, result_certainty)
        }
    }

    pub(super) fn unconfirmed(code: &'static str) -> Self {
        Self::sent(code, Certainty::Unknown)
    }

    pub(super) fn invalid_receipt() -> Self {
        Self::unconfirmed("DEVICE_PROTOCOL_VIOLATION")
    }

    pub(super) fn with_exec_refusal_detail(mut self, operation: &str, detail: Option<String>) -> Self {
        if operation == "exec" && self.receipt_verified && self.result_certainty == Certainty::NotExecuted {
            self.detail = detail.filter(|text| !text.trim().is_empty());
        }
        self
    }

    pub(super) fn uncertain(&self) -> bool {
        self.result_certainty == Certainty::Unknown
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Response<T> {
    device_id: String,
    runtime_instance_id: String,
    request_id: String,
    operation: String,
    request_fingerprint: String,
    state: State,
    result: Option<T>,
    error: Option<RemoteError>,
    stream_id: Option<String>,
    result_certainty: Option<Certainty>,
}

#[derive(Copy, Clone, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Rejected,
    Accepted,
    Running,
    Completed,
    Failed,
    Cancelled,
    Unknown,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteError {
    code: String,
    detail: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Stat {
    pub(super) exists: bool,
    pub(super) resolved_path: String,
    #[serde(rename = "type")]
    pub(super) kind: Option<EntryType>,
    pub(super) size: Option<u64>,
    pub(super) modified_at: Option<String>,
    /// Present when the Device supports `file.stat` digests and the request
    /// asked for one (DV-36).
    #[serde(rename = "content_hash")]
    pub(super) content_hash: Option<String>,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(super) enum EntryType {
    File,
    Dir,
    Symlink,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ListResult {
    pub(super) entries: Vec<Entry>,
}

/// The Device `glob` receipt: paths relative to the search start, plus the
/// partiality facts the tool layer must pass on.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GlobResult {
    pub(super) paths: Vec<String>,
    pub(super) truncated: bool,
    pub(super) budget_exceeded: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SearchHit {
    pub(super) path: String,
    pub(super) line_number: u64,
    pub(super) line: String,
}

/// The Device `search` receipt: line-level hits relative to the search start,
/// plus the partiality facts the tool layer must pass on.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SearchResult {
    pub(super) matches: Vec<SearchHit>,
    pub(super) truncated: bool,
    pub(super) skipped_oversized: Vec<String>,
    pub(super) budget_exceeded: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Entry {
    pub(super) name: String,
    #[serde(rename = "type")]
    pub(super) kind: EntryType,
    #[serde(rename = "size")]
    _size: u64,
    #[serde(rename = "modified_at")]
    _modified_at: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReadResult {
    delivery: String,
    pub(super) size: u64,
    byte_length: u64,
    pub(super) offset: u64,
    pub(super) modified_at: Option<String>,
    next_offset: u64,
    eof: bool,
    data_b64: Option<String>,
    stream_id: Option<String>,
    #[serde(rename = "content_hash")]
    _content_hash: Option<String>,
}

pub(super) struct InlineRead {
    pub(super) bytes: Vec<u8>,
    pub(super) size: u64,
    pub(super) next_offset: u64,
    pub(super) eof: bool,
}

impl InlineRead {
    /// Whether this page is exactly the chunk `[offset, offset + length)` of
    /// a file still `size` bytes long: the read must not have been cut short,
    /// and the handle's declared total must still agree with the length the
    /// copy started from (DV-36).
    pub(super) fn joins(&self, offset: u64, length: u64, size: u64) -> bool {
        self.size == size && self.next_offset == offset + length && self.eof == (offset + length >= size)
    }
}

impl ReadResult {
    pub(super) fn into_inline(
        self,
        requested_offset: u64,
        requested_length: u64,
    ) -> Option<InlineRead> {
        let data = self.data_b64?;
        if self.delivery != "inline"
            || self.stream_id.is_some()
            || self.size > MAX_SAFE_INTEGER
            || self.offset != requested_offset
            || self.byte_length > requested_length
            || self.byte_length > self.size.saturating_sub(self.offset)
            || self.offset.checked_add(self.byte_length) != Some(self.next_offset)
            || self.eof != (self.next_offset >= self.size)
            || (!self.eof && self.byte_length == 0)
            || data.len() as u64 != self.byte_length.div_ceil(3) * 4
        {
            return None;
        }
        let bytes = STANDARD.decode(data).ok()?;
        if bytes.len() as u64 != self.byte_length {
            return None;
        }
        Some(InlineRead {
            bytes,
            size: self.size,
            next_offset: self.next_offset,
            eof: self.eof,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WriteResult {
    pub(super) ok: bool,
    pub(super) size: u64,
    pub(super) content_hash: String,
    pub(super) modified_at: String,
}

impl HttpClient {
    pub(super) fn new() -> Result<Self, &'static str> {
        // The embedded contract must state the version this Engine is compiled to speak. The
        // version is read from that same text as a constant, so this holds by construction; it is
        // checked because a receipt is trusted against it, and nothing else about the contract is.
        #[derive(Deserialize)]
        struct Manifest {
            protocol_version: u64,
        }
        let manifest: Manifest =
            serde_json::from_str(MANIFEST).map_err(|_| "invalid embedded Device contract")?;
        if manifest.protocol_version != PROTOCOL {
            return Err("invalid embedded Device contract");
        }
        let client = client(None).ok_or("cannot initialize Device HTTP client")?;
        Ok(Self {
            client,
            observations: Observations::new()?,
            local: None,
        })
    }

    /// Attach this deployment's Local Runtime, the one the file, command and
    /// process operations already use.
    pub(super) fn with_local(mut self, runtime: Arc<super::local::LocalRuntimeSlot>) -> Self {
        self.local = Some(runtime);
        self
    }

    pub(super) async fn workspace_observation(
        &self,
        declaration: &DeviceConfig,
        principal: &DevicePrincipal,
        credentials: &dyn super::OpenCredential,
        reverse: Option<&dyn ReverseDeviceClient>,
    ) -> Option<super::WorkspaceDeviceInfo> {
        let target = ObservationTarget::from_config(declaration)?;
        self.observations.read(target, generation(principal), credentials, reverse).await
    }

    /// The same observation for an HTTP Device, read from memory with nothing
    /// to await. Any other declaration answers `None`: the caller then takes
    /// the asynchronous read.
    pub(super) fn workspace_observation_sync(
        &self,
        declaration: &DeviceConfig,
        principal: &DevicePrincipal,
        credentials: &dyn super::OpenCredential,
    ) -> Option<Option<super::WorkspaceDeviceInfo>> {
        // `Some(None)` is a definite "no fact" from the in-memory cache;
        // `None` is "this declaration cannot be read here".
        match declaration {
            DeviceConfig::Http(config) => Some(self.observations.read_http(config, &generation(principal), credentials)),
            _ => None,
        }
    }

    /// Whether any observation of this product exists on the Device's route.
    /// It reads the cache only: no credential is opened and nothing is sent.
    /// A `false` means a workspace reminder cannot learn anything from the
    /// cache, so its caller must not spend an authority read to find out.
    /// A `true` is not evidence of anything; the exact, authority-keyed read
    /// above still decides whether facts are returned.
    pub(super) fn has_workspace_observation(&self, product_id: &str, declaration: &DeviceConfig) -> bool {
        ObservationTarget::from_config(declaration)
            .is_some_and(|target| self.observations.has_candidate(target, product_id))
    }

    pub(super) fn endpoint(config: &HttpConfig) -> Option<Url> {
        let raw = &config.base_url;
        if raw.chars().any(char::is_whitespace) || raw.contains('\\') {
            return None;
        }
        let mut url = Url::parse(raw).ok()?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || (config.tls_ca_pem.is_some() && url.scheme() != "https")
            || config.device_id.as_ref().is_some_and(|id| !expected_id(id))
        {
            return None;
        }
        let path = format!("{}/v1/device", url.path().trim_end_matches('/'));
        url.set_path(&path);
        Some(url)
    }

    pub(super) async fn connect(
        &self,
        config: &HttpConfig,
        scope: &Scope<'_>,
        probe: &str,
        approved: Option<&Identity>,
        open: impl FnOnce() -> Option<Zeroizing<String>>,
    ) -> Result<Connected, Failure> {
        let (wire, identity, token) = self
            .discover_http(config, approved, None, open)
            .await
            .map_err(Failure::discovery)?;
        self.bind(
            wire,
            identity,
            token,
            &config.root,
            Some(ObservationTarget::Http(config)),
            DispatchContext::agent(scope, approved),
            probe,
        )
        .await
        .map(|(device, _)| device)
        .map_err(Failure::discovery)
    }

    pub(super) async fn connect_process(
        &self,
        declaration: &DeviceConfig,
        reverse: Option<Arc<dyn ReverseDeviceClient>>,
        admission: ProcessAdmission<'_>,
        probe: &str,
        secrets: &dyn super::OpenCredential,
    ) -> Result<Connected, DeviceError> {
        self.connect_process_access(declaration, reverse, admission, probe, secrets, None).await
    }

    pub(super) async fn connect_process_access(
        &self,
        declaration: &DeviceConfig,
        reverse: Option<Arc<dyn ReverseDeviceClient>>,
        admission: ProcessAdmission<'_>,
        probe: &str,
        secrets: &dyn super::OpenCredential,
        original_device: Option<&str>,
    ) -> Result<Connected, DeviceError> {
        let (wire, identity, token) = self.discover_scoped_device(
            declaration, reverse, admission.scope.principal, admission.scope, secrets, original_device,
        ).await?;
        let (device, _) = self.bind(
            wire, identity, token, declaration.root(), ObservationTarget::from_config(declaration),
            DispatchContext::Process(admission), probe,
        ).await?;
        Ok(device)
    }

    async fn discover_scoped_device(
        &self,
        declaration: &DeviceConfig,
        reverse: Option<Arc<dyn ReverseDeviceClient>>,
        principal: &DevicePrincipal,
        scope: &Scope<'_>,
        secrets: &dyn super::OpenCredential,
        original_device: Option<&str>,
    ) -> Result<(Wire, Identity, Zeroizing<String>), DeviceError> {
        match declaration {
            DeviceConfig::Http(config) => {
                self.discover_http(config, None, original_device, || secrets.open(&config.token)).await
            }
            DeviceConfig::Ws(config) => {
                let client = reverse.ok_or_else(|| DeviceError::before_send("DEVICE_UNAVAILABLE"))?;
                let product = ProductGeneration {
                    id: principal.product_id.clone(),
                    auth_version: principal.product_auth_version,
                    key_version: principal.product_key_version,
                };
                let (route, identity) = Route::discover(client, &config.endpoint, product).await?;
                self.validate_identity(&identity, original_device)?;
                self.validate_identity(&identity, config.device_id.as_deref())?;
                let token = open_token(|| secrets.open(&config.token))?;
                Ok((Wire::Reverse(route), identity, token))
            }
            DeviceConfig::Local { id, .. } => {
                let _ = id;
                let runtime = self
                    .local
                    .as_ref()
                    .ok_or_else(|| {
                        DeviceError::before_send("DEVICE_UNSUPPORTED")
                    })?
                    .current();
                // The scope this Engine verified for the caller is the identity
                // the Local binding sends with every frame.
                let device = runtime.bind_mcp(scope, declaration.root()).map_err(|e| {
                    e
                })?;
                let identity = Identity {
                    protocol_version: PROTOCOL,
                    device_id: device.device_id().to_owned(),
                    runtime_instance_id: device.runtime_instance_id().to_owned(),
                };
                // The Local binding has no bearer: its authority is the private
                // pipe this process owns, and every frame carries the caller's
                // own verified identity instead.
                Ok((Wire::Local(Arc::new(device)), identity, Zeroizing::new(String::new())))
            }
        }
    }

    pub(super) async fn connect_mcp(
        &self,
        declaration: &DeviceConfig,
        reverse: Option<Arc<dyn ReverseDeviceClient>>,
        admission: McpAdmission<'_>,
        probe: &str,
        secrets: &dyn super::OpenCredential,
    ) -> Result<super::http_mcp::fixed::McpDevice, DeviceError> {
        admission.check().await?;
        // Anonymous identity supplies the connection clock sample before an
        // authenticated request can carry the original cutoff to its owner.
        let (wire, identity, token) = tokio::time::timeout_at(
            admission.send_by,
            self.discover_scoped_device(declaration, reverse, admission.scope.principal, admission.scope, secrets, None),
        ).await.map_err(|_| DeviceError::before_send("REQUEST_EXPIRED"))??;
        // A Local Run has no `Connected`: its capability facts live in the
        // Runtime this Engine already holds, so there is nothing to probe.
        if let Wire::Local(device) = wire {
            let root = device
                .os()
                .absolute(declaration.root())
                .ok_or_else(|| DeviceError::before_send("INVALID_ARGUMENT"))?;
            let binding_id = format!("local-{}", device.device_id());
            return Ok(super::http_mcp::fixed::McpDevice::Local { device, binding_id, root });
        }
        let (device, _) = self.bind(
            wire, identity, token, declaration.root(), ObservationTarget::from_config(declaration),
            DispatchContext::Mcp(admission), probe,
        ).await?;
        Ok(super::http_mcp::fixed::McpDevice::Bound(Arc::new(device)))
    }

    async fn discover_http(
        &self,
        config: &HttpConfig,
        approved: Option<&Identity>,
        original_device: Option<&str>,
        open: impl FnOnce() -> Option<Zeroizing<String>>,
    ) -> Result<(Wire, Identity, Zeroizing<String>), DeviceError> {
        let invalid = || DeviceError::before_send("INVALID_ARGUMENT");
        let endpoint = Self::endpoint(config).ok_or_else(invalid)?;
        let client = match config.tls_ca_pem.as_deref() {
            Some(pem) => client(Some(pem)).ok_or_else(invalid)?,
            None => self.client.clone(),
        };
        let mut identity_url = endpoint.clone();
        let path = format!("{}/identity", endpoint.path());
        identity_url.set_path(&path);
        let identity: Identity = receive(client.get(identity_url))
            .await
            .map_err(|error| DeviceError::before_send(error.code))?;
        self.validate_identity(&identity, original_device)?;
        if config.device_id.as_deref().is_some_and(|id| id != identity.device_id) {
            return Err(DeviceError::before_send("DEVICE_PROTOCOL_VIOLATION"));
        }
        identity.require_approved(approved)?;
        // DV-40: opening the token follows a matching anonymous identity.
        let token = open_token(open)?;
        let bearer = Zeroizing::new(format!("Bearer {}", &**token));
        let mut authorization = HeaderValue::from_str(&bearer).map_err(|_| invalid())?;
        authorization.set_sensitive(true);
        Ok((
            Wire::Http {
                endpoint,
                client,
                authorization,
            },
            identity,
            token,
        ))
    }

    pub(super) async fn product_http(
        &self,
        config: &HttpConfig,
        admission: ProductAdmission<'_>,
        probe: &str,
        open: impl FnOnce() -> Option<Zeroizing<String>>,
    ) -> Result<(Connected, Value, Value), DeviceError> {
        let (wire, identity, token) = self.discover_http(config, None, None, open).await?;
        let (device, facts) = self
            .bind(
                wire,
                identity,
                token,
                &config.root,
                Some(ObservationTarget::Http(config)),
                DispatchContext::Product(admission),
                probe,
            )
            .await?;
        let identity =
            serde_json::to_value(&device.identity).map_err(|_| DeviceError::invalid_receipt())?;
        Ok((device, identity, facts))
    }

    pub(super) async fn product_reverse(
        &self,
        client: Arc<dyn ReverseDeviceClient>,
        config: &WsConfig,
        admission: ProductAdmission<'_>,
        probe: &str,
        open: impl FnOnce() -> Option<Zeroizing<String>>,
    ) -> Result<(Connected, Value, Value), DeviceError> {
        let (route, identity) =
            Route::discover(client, &config.endpoint, admission.generation()).await?;
        self.validate_identity(&identity, config.device_id.as_deref())?;
        let token = open_token(open)?;
        let (device, facts) = self
            .bind(
                Wire::Reverse(route),
                identity,
                token,
                &config.root,
                Some(ObservationTarget::Ws(config)),
                DispatchContext::Product(admission),
                probe,
            )
            .await?;
        let identity =
            serde_json::to_value(&device.identity).map_err(|_| DeviceError::invalid_receipt())?;
        Ok((device, identity, facts))
    }

    pub(super) async fn connect_reverse(
        &self,
        client: Arc<dyn ReverseDeviceClient>,
        config: &WsConfig,
        scope: &Scope<'_>,
        probe: &str,
        approved: Option<&Identity>,
        open: impl FnOnce() -> Option<Zeroizing<String>>,
    ) -> Result<Connected, Failure> {
        let product = ProductGeneration {
            id: scope.principal.product_id.clone(),
            auth_version: scope.principal.product_auth_version,
            key_version: scope.principal.product_key_version,
        };
        let (route, identity) = Route::discover(client, &config.endpoint, product)
            .await
            .map_err(Failure::discovery)?;
        self.validate_identity(&identity, config.device_id.as_deref())
            .map_err(Failure::discovery)?;
        identity
            .require_approved(approved)
            .map_err(Failure::discovery)?;
        let token = open_token(open).map_err(Failure::discovery)?;
        self.bind(
            Wire::Reverse(route),
            identity,
            token,
            &config.root,
            Some(ObservationTarget::Ws(config)),
            DispatchContext::agent(scope, approved),
            probe,
        )
        .await
        .map(|(device, _)| device)
        .map_err(Failure::discovery)
    }

    fn validate_identity(
        &self,
        identity: &Identity,
        expected_id: Option<&str>,
    ) -> Result<(), DeviceError> {
        let error = if identity.protocol_version < PROTOCOL {
            Some("DEVICE_PROTOCOL_TOO_OLD")
        } else if identity.protocol_version != PROTOCOL {
            Some("DEVICE_PROTOCOL_INCOMPATIBLE")
        } else if !identifier(&identity.device_id) || !identifier(&identity.runtime_instance_id) {
            Some("DEVICE_PROTOCOL_VIOLATION")
        } else if expected_id.is_some_and(|id| id != identity.device_id) {
            Some("DEVICE_NOT_FOUND")
        } else {
            None
        };
        error.map_or(Ok(()), |code| Err(DeviceError::before_send(code)))
    }

    async fn bind(
        &self,
        wire: Wire,
        identity: Identity,
        token: Zeroizing<String>,
        declared_root: &str,
        observation: Option<ObservationTarget<'_>>,
        context: DispatchContext<'_>,
        probe: &str,
    ) -> Result<(Connected, Value), DeviceError> {
        let mut request = request(
            context,
            &token,
            &identity.device_id,
            None,
            probe,
            "capabilities",
            json!({}),
        );
        if matches!(context, DispatchContext::ApprovedAgent(_)) {
            request["runtime_instance_id"] = json!(&identity.runtime_instance_id);
        }
        let started = Instant::now();
        let facts_value: Value = wire.exchange(&identity, request, context).await?;
        let facts = Facts::decode(&facts_value).map_err(|e| {
            e
        })?;
        if facts.identity.protocol_version != PROTOCOL
            || facts.identity.device_id != identity.device_id
            || facts.identity.runtime_instance_id != identity.runtime_instance_id
            || facts.request_dedupe
        {
            return Err(DeviceError::invalid_receipt());
        }
        let clock = facts
            .admission_clock
            .verify(&identity.runtime_instance_id, probe, started)
            .ok_or(DeviceError::unconfirmed("ADMISSION_CLOCK_UNVERIFIABLE"))?;
        let root = facts
            .os
            .absolute(declared_root)
            .ok_or(DeviceError::before_send("INVALID_ARGUMENT"))?;
        let directories = valid_directories(facts.directories, &facts.directory_status, facts.os)
            .ok_or_else(DeviceError::invalid_receipt)?;
        let sandbox = facts_value
            .get("sandbox")
            .and_then(|sandbox| serde_json::from_value(sandbox.clone()).ok());
        let remote_shell = super::bash::remote::Claims::read(&facts_value, facts.os);
        if let Some(target) = observation {
            let connection = match &wire {
                Wire::Reverse(route) => Some(route.generation().clone()),
                _ => None,
            };
            let (shell, shell_syntax) = remote_shell.as_ref().ok()
                .map(|claims| claims.interpreter()).unwrap_or_default();
            let info = super::WorkspaceDeviceInfo {
                os: facts.os.as_str().to_owned(),
                shell: shell.to_owned(),
                shell_syntax: shell_syntax.to_owned(),
            };
            self.observations.record(target, context.generation(), &token, &identity.device_id, connection, info);
        }
        Ok((
            Connected {
                wire,
                token,
                identity,
                clock,
                root,
                os: facts.os,
                directories,
                directory_status: facts.directory_status,
                sandbox,
                remote_shell,
                scan_no_follow_symlinks: facts.scan_no_follow_symlinks,
                file_create_new: facts.file_create_new,
                file_append: facts.file_append,
            },
            facts_value,
        ))
    }
}

pub(super) fn open_token(
    open: impl FnOnce() -> Option<Zeroizing<String>>,
) -> Result<Zeroizing<String>, DeviceError> {
    open()
        .filter(|token| !token.is_empty() && token.len() <= 8_192)
        .ok_or(DeviceError::before_send("CREDENTIAL_INVALID"))
}

impl Identity {
    fn require_approved(&self, expected: Option<&Self>) -> Result<(), DeviceError> {
        if expected.is_some_and(|expected| expected != self) {
            return Err(DeviceError::before_send("RUNTIME_INSTANCE_MISMATCH"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum DispatchContext<'a> {
    Agent(&'a Scope<'a>),
    ApprovedAgent(&'a Scope<'a>),
    Process(ProcessAdmission<'a>),
    Mcp(McpAdmission<'a>),
    Product(ProductAdmission<'a>),
}

fn generation(principal: &DevicePrincipal) -> ProductGeneration {
    ProductGeneration {
        id: principal.product_id.clone(),
        auth_version: principal.product_auth_version,
        key_version: principal.product_key_version,
    }
}

impl<'a> DispatchContext<'a> {
    fn generation(self) -> ProductGeneration {
        match self {
            Self::Agent(scope) | Self::ApprovedAgent(scope) => generation(scope.principal),
            Self::Process(admission) => generation(admission.scope.principal),
            Self::Mcp(admission) => generation(admission.scope.principal),
            Self::Product(admission) => admission.generation(),
        }
    }

    fn agent(scope: &'a Scope<'a>, approved: Option<&Identity>) -> Self {
        if approved.is_some() {
            Self::ApprovedAgent(scope)
        } else {
            Self::Agent(scope)
        }
    }

    fn auth_context(self) -> Value {
        let scope = match self {
            Self::Agent(scope) | Self::ApprovedAgent(scope) => scope,
            Self::Process(admission) => admission.scope,
            Self::Mcp(admission) => admission.scope,
            Self::Product(admission) => return admission.auth_context(),
        };
        scope.auth_context()
    }

    async fn check(self) -> Result<(), DeviceError> {
        match self {
            Self::Process(admission) if !(admission.current)().await => {
                Err(DeviceError::before_send("AUTHORIZATION_REVOKED"))
            }
            Self::Mcp(admission) => admission.check().await,
            Self::Product(admission) => admission.check().await,
            _ => Ok(()),
        }
    }
}

impl Connected {
    pub(super) fn device_id(&self) -> &str {
        &self.identity.device_id
    }

    pub(super) fn identity(&self) -> &Identity {
        &self.identity
    }

    pub(super) fn mcp_binding_id(&self) -> String {
        match &self.wire {
            Wire::Reverse(route) => route.endpoint().to_owned(),
            Wire::Http { endpoint, .. } => {
                format!("http-{:x}", Sha256::digest(endpoint.as_str().as_bytes()))
            }
            Wire::Local(device) => format!("local-{}", device.device_id()),
        }
    }

    pub(super) async fn refresh_mcp_clock(
        &mut self,
        admission: McpAdmission<'_>,
        probe: &str,
    ) -> Result<(), DeviceError> {
        if self.clock.admissible() {
            return Ok(());
        }
        let context = DispatchContext::Mcp(admission);
        let mut request = request(context, &self.token, self.device_id(), None, probe, "capabilities", json!({}));
        request["runtime_instance_id"] = json!(self.identity.runtime_instance_id);
        let started = Instant::now();
        let facts_value: Value = self.wire.exchange(&self.identity, request, context).await?;
        let facts = Facts::decode(&facts_value)?;
        if facts.identity != self.identity {
            return Err(DeviceError::invalid_receipt());
        }
        self.clock = facts.admission_clock.verify(&self.identity.runtime_instance_id, probe, started)
            .ok_or_else(|| DeviceError::unconfirmed("ADMISSION_CLOCK_UNVERIFIABLE"))?;
        Ok(())
    }

    /// DV-09: only a command that carries a sandbox policy needs to know whether
    /// the Device has a sandbox *now*. The ordinary `capabilities` read a binding
    /// opens with reports the standing result, or that it was never verified; this
    /// one request asks the Device to verify the mechanism, on the same Wire, the
    /// same verified identity and the same auth context as every other call. The
    /// receipt is checked like the binding's own (envelope, identity, Run kind,
    /// a fresh admission sample bound to this request), so the facts the command
    /// is planned and approved with are the Device's measured ones. Nothing else
    /// reaches this: files, MCP, processes and an unbounded or released-escape
    /// command never ask, and never start a probe.
    pub(super) async fn refresh_sandbox(
        &mut self,
        scope: &Scope<'_>,
        id: &str,
    ) -> Result<(), DeviceError> {
        self.refresh_sandbox_for(DispatchContext::Agent(scope), id).await
    }

    // Product discovery is passive. Prepare the Windows mechanism only for an
    // explicitly restricted exec on a Run Device. A verified sandbox is shared
    // by the Device runtime, so subsequent product calls need only discovery.
    pub(super) async fn prepare_product_sandbox(
        &mut self,
        admission: ProductAdmission<'_>,
        discovery_id: &str,
    ) -> Result<(), DeviceError> {
        if self.os != DeviceOs::Windows
            || self.sandbox != Some(Sandbox::None)
        {
            return Ok(());
        }
        self.refresh_sandbox_for(DispatchContext::Product(admission), &format!("sandbox-{discovery_id}")).await
    }

    async fn refresh_sandbox_for(
        &mut self,
        context: DispatchContext<'_>,
        id: &str,
    ) -> Result<(), DeviceError> {
        let mut request = request(
            context,
            &self.token,
            self.device_id(),
            None,
            id,
            "capabilities",
            json!({"probe_sandbox": true}),
        );
        request["runtime_instance_id"] = json!(self.identity.runtime_instance_id);
        let started = Instant::now();
        let facts_value: Value = self.wire.exchange(&self.identity, request, context).await?;
        let facts = Facts::decode(&facts_value)?;
        // `Identity` carries the contract digest, so this one comparison also
        // refuses a reply made under a different Device contract.
        if facts.identity != self.identity
            || facts.identity.protocol_version != PROTOCOL
            || facts.request_dedupe
        {
            return Err(DeviceError::invalid_receipt());
        }
        // The same measured fact the binding requires of a Run, nothing looser: a
        // reply that hides or malforms `sandbox` is not a capability report.
        let sandbox = facts_value
            .get("sandbox")
            .and_then(|sandbox| serde_json::from_value(sandbox.clone()).ok())
            .ok_or_else(DeviceError::invalid_receipt)?;
        let remote_shell = super::bash::remote::Claims::read(&facts_value, facts.os)
            .map_err(|code| DeviceError::before_send(code))?;
        if facts.os != self.os {
            return Err(DeviceError::invalid_receipt());
        }
        let clock = facts
            .admission_clock
            .verify(&self.identity.runtime_instance_id, id, started)
            .ok_or_else(|| DeviceError::unconfirmed("ADMISSION_CLOCK_UNVERIFIABLE"))?;
        self.clock = clock;
        self.sandbox = Some(sandbox);
        self.remote_shell = Ok(remote_shell);
        Ok(())
    }

    pub(super) async fn mcp_call<T: DeserializeOwned, F: Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        scope: &Scope<'_>,
        id: &str,
        operation: &'static str,
        params: Value,
        deadline: Option<DispatchInstant>,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<T, DeviceError> {
        debug_assert!(matches!(operation, "mcp.open" | "mcp.send" | "mcp.close_owner"));
        self.agent_operation(scope, id, operation, params, deadline, authorize).await
    }

    pub(super) fn approval_facts(
        &self,
    ) -> Option<(&Identity, &BTreeMap<String, DirectoryStatus>, Sandbox)> {
        Some((&self.identity, &self.directory_status, self.sandbox?))
    }

    pub(super) async fn stat(
        &self,
        scope: &Scope<'_>,
        id: &str,
        path: &str,
    ) -> Result<Stat, DeviceError> {
        self.stat_fenced(scope, id, path, None, || std::future::ready(Ok(()))).await
    }

    /// A stat with the Device-declared SHA-256 of a regular file (DV-36). A
    /// Device that answers without the digest did not declare support for it.
    pub(super) async fn stat_hashed(
        &self,
        scope: &Scope<'_>,
        id: &str,
        path: &str,
    ) -> Result<Stat, DeviceError> {
        let mut stat: Stat = self
            .call_fenced(
                scope,
                id,
                "file.stat",
                path,
                json!({"with_hash": true}),
                None,
                || std::future::ready(Ok(())),
            )
            .await?;
        if stat.exists
            && (stat.kind.is_none()
                || stat.size.is_none_or(|n| n > MAX_SAFE_INTEGER)
                || stat
                    .modified_at
                    .as_ref()
                    .is_none_or(|value| !super::clock::valid_timestamp(value)))
        {
            return Err(DeviceError::invalid_receipt());
        }
        stat.resolved_path = self
            .os
            .absolute(&stat.resolved_path)
            .ok_or_else(DeviceError::invalid_receipt)?;
        if stat.exists
            && stat.kind == Some(EntryType::File)
            && !stat
                .content_hash
                .as_deref()
                .is_some_and(|digest| {
                    digest.len() == 64
                        && digest
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                })
        {
            return Err(DeviceError::before_send("DEVICE_UNSUPPORTED"));
        }
        Ok(stat)
    }

    pub(super) async fn stat_fenced<F: Future<Output = Result<(), DeviceError>> + Send>(
        &self, scope: &Scope<'_>, id: &str, path: &str,
        deadline: Option<DispatchInstant>, authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<Stat, DeviceError> {
        let result: Stat = self.call_fenced(scope, id, "file.stat", path, json!({}), deadline, authorize).await?;
        self.checked_stat(result)
    }

    /// A `file.stat` receipt as the copy and the read paths rely on it: an
    /// existing entry declares its kind, a safe length and a valid timestamp,
    /// and its real path is absolute on this Device's operating system.
    fn checked_stat(&self, mut result: Stat) -> Result<Stat, DeviceError> {
        if result.exists
            && (result.kind.is_none()
                || result.size.is_none_or(|n| n > MAX_SAFE_INTEGER)
                || result
                    .modified_at
                    .as_ref()
                    .is_none_or(|value| !super::clock::valid_timestamp(value)))
        {
            return Err(DeviceError::invalid_receipt());
        }
        result.resolved_path = self
            .os
            .absolute(&result.resolved_path)
            .ok_or_else(DeviceError::invalid_receipt)?;
        Ok(result)
    }

    pub(super) async fn call<T: DeserializeOwned>(
        &self,
        scope: &Scope<'_>,
        id: &str,
        operation: &'static str,
        path: &str,
        params: Value,
    ) -> Result<T, DeviceError> {
        self.call_fenced(scope, id, operation, path, params, None, || std::future::ready(Ok(())))
            .await
    }

    pub(super) async fn call_fenced<T: DeserializeOwned, F: Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        scope: &Scope<'_>,
        id: &str,
        operation: &'static str,
        path: &str,
        mut params: Value,
        deadline: Option<DispatchInstant>,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<T, DeviceError> {
        params["root"] = json!(&self.root);
        params["path"] = json!(path);
        self.agent_operation(scope, id, operation, params, deadline, authorize)
            .await
    }

    /// A chunked-append step of `file.write` (DV-52): the params carry `mode`
    /// and what that mode needs, and each mode has its own receipt shape, so
    /// the caller names the type it expects. Gated like any other write.
    pub(super) async fn append_gated<T: DeserializeOwned>(
        &self,
        scope: &Scope<'_>,
        id: &str,
        path: &str,
        params: Value,
        gate: Option<DeviceGate<'_>>,
    ) -> Result<T, DeviceError> {
        self.call_gated(scope, id, "file.write", path, params, gate).await
    }

    /// File operations carry their Run's durable dispatch authority as the
    /// transport gate instead of a one-shot pre-send authorization.
    pub(super) async fn call_gated<T: DeserializeOwned>(
        &self,
        scope: &Scope<'_>,
        id: &str,
        operation: &'static str,
        path: &str,
        params: Value,
        gate: Option<DeviceGate<'_>>,
    ) -> Result<T, DeviceError> {
        if !self.clock.admissible() {
            return Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN"));
        }
        let context = DispatchContext::Agent(scope);
        let request = self.file_request(context, id, operation, path, params);
        self.wire
            .exchange_gated(&self.identity, request, context, None, SendGate::Transport(gate))
            .await
    }

    /// A file request of a transfer that may outlive the binding's admission
    /// sample (DV-36, DV-31). Each chunk is an independent device request
    /// under a recently verified sample, so the caller holds the sample the
    /// transfer is currently on: while it is still admissible the request goes
    /// out under it, and once it has left its horizon a fresh one is taken
    /// from the same verified Device, exactly as a long execution's log read
    /// does. The refreshed sample is bound to this request's probe and to the
    /// runtime instance the binding verified, so a reply from another Device
    /// is refused rather than used.
    ///
    /// A sample the Device has already refused as expired is not used again,
    /// whatever the engine's own estimate of its age: the Device's clock
    /// decides when a sample has expired, and it may run ahead of that
    /// estimate by more than the margin the estimate keeps. The transfer
    /// then takes a fresh sample and sends the refused request again.
    pub(super) async fn file_call_current<T: DeserializeOwned>(
        &self,
        scope: &Scope<'_>,
        clock: &tokio::sync::Mutex<TransferClock>,
        id: &str,
        operation: &'static str,
        path: &str,
        params: Value,
        gate: Option<DeviceGate<'_>>,
    ) -> Result<T, DeviceError> {
        let context = DispatchContext::Agent(scope);
        // The refresh and the request are one critical section: two chunks
        // of the same transfer never race for a sample.
        let mut current = clock.lock().await;
        let mut refusals = 0u8;
        loop {
            if current.admissible(&self.clock).is_none() {
                // The probe for a fresh sample passes the transfer's own
                // authority gate at its send head, like every other frame of
                // the transfer. The probe is its own request; whatever it
                // learned about the Device, the frame this call was for has
                // not left the engine, so its failure is a confirmed "not
                // sent" for that frame, under the code the probe was refused
                // with, and never an unknown outcome of a step that did not
                // take place (EX-04).
                let authorize = || async {
                    if let Some(check) = gate {
                        check().await?;
                    }
                    Ok::<(), DeviceError>(())
                };
                let fresh = self
                    .command_clock(context, id, None, &authorize)
                    .await
                    .map_err(|error| DeviceError::before_send(error.code))?;
                *current = TransferClock::with(fresh);
            }
            let sample = current
                .admissible(&self.clock)
                .expect("the transfer holds an admissible sample");
            let mut request = self.file_request(context, id, operation, path, params.clone());
            request["admission_clock_id"] = json!(&sample.clock_id);
            request["admission_sample_id"] = json!(&sample.sample_id);
            request["admission_deadline_at"] = json!(&sample.deadline);
            // At the send head the authority and the sample are both checked
            // again, immediately before the frame's first byte. The guard is
            // held across the exchange, so the sample checked is the sample
            // the frame carries.
            let send = move || {
                Box::pin(async move {
                    if let Some(check) = gate {
                        check().await?;
                    }
                    if !sample.admissible() {
                        return Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN"));
                    }
                    Ok::<(), DeviceError>(())
                }) as PortFuture<'_, Result<(), DeviceError>>
            };
            let sent = self
                .wire
                .exchange_gated(&self.identity, request, context, None, SendGate::Transport(Some(&send)))
                .await;
            // A refusal the Device itself issued before executing anything
            // is a fact about the sample it names: that sample is spent on
            // the Device, so the transfer drops it. One more round takes a
            // fresh one; a fresh sample that is refused the same way is not
            // retried again.
            if let Err(error) = &sent
                && error.code == "REQUEST_EXPIRED"
                && !error.uncertain()
                && error.dispatch_stage == DispatchStage::Sent
                && refusals < TransferClock::REFUSALS_ALLOWED
            {
                refusals += 1;
                current.spent = true;
                continue;
            }
            return sent;
        }
    }

    /// A `file.stat` of a transfer that may outlive the binding's admission
    /// sample: the same request and the same receipt checks as `stat`, under
    /// the sample the transfer is currently on.
    pub(super) async fn stat_current(
        &self,
        scope: &Scope<'_>,
        clock: &tokio::sync::Mutex<TransferClock>,
        id: &str,
        path: &str,
    ) -> Result<Stat, DeviceError> {
        let result: Stat = self
            .file_call_current(scope, clock, id, "file.stat", path, json!({}), None)
            .await?;
        self.checked_stat(result)
    }

    fn file_request(
        &self, context: DispatchContext<'_>, id: &str, operation: &'static str, path: &str, mut params: Value,
    ) -> Value {
        params["root"] = json!(&self.root);
        params["path"] = json!(path);
        request(
            context,
            &self.token,
            &self.identity.device_id,
            Some((&self.identity.runtime_instance_id, &self.clock)),
            id,
            operation,
            params,
        )
    }

    pub(super) fn is_direct_http(&self) -> bool {
        matches!(self.wire, Wire::Http { .. })
    }

    /// A single direct Read has no route or prerequisite Device I/O between
    /// the dispatch authority read and handing the request to HTTP.
    pub(super) async fn read_direct<F: Future<Output = bool> + Send>(
        &self, scope: &Scope<'_>, id: &str, path: &str, params: Value,
        deadline: DispatchInstant, authorize: impl FnOnce() -> F + Send,
    ) -> Result<ReadResult, DeviceError> {
        let context = DispatchContext::Agent(scope);
        let request = self.file_request(context, id, "file.read", path, params);
        let check = Box::pin(async move {
            if !authorize().await {
                return Err(DeviceError::before_send("AUTHORIZATION_REVOKED"));
            }
            if DispatchInstant::now() >= deadline {
                return Err(DeviceError::before_send("REQUEST_EXPIRED"));
            }
            if !self.clock.admissible() {
                return Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN"));
            }
            Ok(())
        });
        self.wire.exchange_gated(&self.identity, request, context, None, SendGate::DirectRead(check)).await
    }

    pub(super) async fn unlink(&self, scope: &Scope<'_>, id: &str, path: &str, gate: Option<DeviceGate<'_>>) -> Result<Value, DeviceError> {
        let params = json!({"root":self.root,"file_mutation":{"action":"unlink","path":path}});
        self.agent_operation(scope, id, "exec", params, None, || async {
            if let Some(check) = gate { check().await?; }
            Ok(())
        }).await
    }

    pub(super) fn asset_root(&self) -> &str {
        &self.root
    }

    /// `path` is the source directory already authorized on this binding.
    pub(super) async fn asset_pack<F: Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        scope: &Scope<'_>,
        id: &str,
        path: &str,
        deadline: DispatchInstant,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<PackedAsset, DeviceError> {
        let path = self
            .os
            .absolute(path)
            .ok_or(DeviceError::before_send("INVALID_ARGUMENT"))?;
        let receipt: AssetPackReceipt = self
            .call_fenced(scope, id, "asset.pack", &path, json!({}), Some(deadline), authorize)
            .await?;
        receipt.verify()
    }

    /// The whole-package landing (no `mode`): the `asset_whole_params`
    /// variant of `asset.unpack` in the Device contract, which the Device
    /// still serves. No Engine path sends it in production (a Skill sync
    /// lands through `asset_step` by chunked append, DV-52), so it is built
    /// for the tests only; they lock that the Engine can still form a
    /// request the contract admits and the Device accepts.
    #[cfg(test)]
    pub(super) async fn asset_unpack<F: Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        scope: &Scope<'_>,
        id: &str,
        target: &AssetTarget<'_>,
        pack: &PackedAsset,
        deadline: DispatchInstant,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<String, DeviceError> {
        if !target.matches_remote(self) {
            return Err(DeviceError::before_send("INVALID_ARGUMENT"));
        }
        let receipt: AssetUnpackReceipt = self
            .agent_operation(
                scope,
                id,
                "asset.unpack",
                // `name` is the complete relative path the Engine declares
                // under the data root; no format (DV-14).
                json!({"root":target.root(), "name":target.namespace(), "data_b64":pack.encode()}),
                Some(deadline),
                authorize,
            )
            .await?;
        target.verify(self.os, receipt, &pack.content_hash())
    }

    /// One step of a chunked asset operation (DV-52): `asset.pack` with a
    /// `mode` (`begin`, `read`, `abort`) or `asset.unpack` with a `mode`
    /// (`begin`, `append`, `commit`, `abort`). The params carry `mode` and what that
    /// mode needs, `root` is the data root the contract declares, and each
    /// mode has its own receipt shape, so the caller names the type it
    /// expects. Authorized and deadlined like the one-shot operations.
    pub(super) async fn asset_step<
        T: DeserializeOwned,
        F: Future<Output = Result<(), DeviceError>> + Send,
    >(
        &self,
        scope: &Scope<'_>,
        id: &str,
        operation: &'static str,
        root: &str,
        params: Value,
        deadline: DispatchInstant,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<T, DeviceError> {
        if !matches!(operation, "asset.pack" | "asset.unpack") {
            return Err(DeviceError::before_send("INVALID_ARGUMENT"));
        }
        let mut params = params;
        params["root"] = json!(root);
        self.agent_operation(scope, id, operation, params, Some(deadline), authorize)
            .await
    }

    pub(super) fn remote_shell(&self) -> Result<&super::bash::remote::Claims, &'static str> {
        self.remote_shell.as_ref().map_err(|code| *code)
    }

    pub(super) fn prepare_exec(&self, scope: &Scope<'_>, id: &str, params: Value) -> Result<(Value, ExecTarget), DeviceError> {
        let wire = request(DispatchContext::Agent(scope), &self.token, self.device_id(),
            Some((&self.identity.runtime_instance_id, &self.clock)), id, "exec", params);
        let fingerprint = fingerprint(&wire).ok_or_else(|| DeviceError::before_send("INVALID_ARGUMENT"))?;
        Ok((wire, ExecTarget { id: id.into(), fingerprint, at_send_head: AtomicBool::new(false) }))
    }

    pub(super) async fn execute_prepared<F: Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        scope: &Scope<'_>,
        body: Value,
        target: &ExecTarget,
        deadline: DispatchInstant,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<Value, DeviceError> {
        if !self.clock.admissible() {
            return Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN"));
        }
        self.wire.exchange_fenced(&self.identity, body, DispatchContext::Agent(scope), Some(deadline), || async {
            authorize().await?;
            if !self.clock.admissible() {
                return Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN"));
            }
            target.at_send_head.store(true, Ordering::Release);
            Ok(())
        }).await
    }

    /// The control has its own send window. A new clock sample belongs only
    /// to this control and never changes the original execution's identity.
    pub(super) async fn exec_yield<F: Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        scope: &Scope<'_>,
        target: &ExecTarget,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<Value, DeviceError> {
        if !target.at_send_head.load(Ordering::Acquire) {
            return Err(DeviceError::before_send("REQUEST_CONFLICT"));
        }
        let deadline = DispatchInstant::now() + Duration::from_secs(5);
        let id = format!("yield-{:032x}", rand::random::<u128>());
        let context = DispatchContext::Agent(scope);
        let control = async {
            let refreshed = if self.clock.admissible() {
                None
            } else {
                Some(self.command_clock(context, &id, Some(deadline), &authorize).await?)
            };
            let clock = refreshed.as_ref().unwrap_or(&self.clock);
            let params = json!({"original_request_id":target.id,"request_fingerprint":target.fingerprint,"yield_grace_ms":5000});
            let body = request(context, &self.token, self.device_id(),
                Some((&self.identity.runtime_instance_id, clock)), &id, "exec.yield", params);
            let receipt = self.wire.exchange_fenced(&self.identity, body, context, Some(deadline), || async {
                authorize().await?;
                if !clock.admissible() {
                    return Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN"));
                }
                Ok(())
            }).await?;
            verify_exec_yield(&target.id, receipt)
        };
        tokio::time::timeout_at(deadline, control).await
            .map_err(|_| DeviceError::unconfirmed("RESULT_UNKNOWN"))?
    }

    async fn command_clock<F: Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        context: DispatchContext<'_>,
        id: &str,
        deadline: Option<DispatchInstant>,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<Clock, DeviceError> {
        let probe = format!("{id}-clock");
        let mut discovery = request(context, &self.token, self.device_id(), None, &probe, "capabilities", json!({}));
        discovery["runtime_instance_id"] = json!(self.identity.runtime_instance_id);
        let started = Instant::now();
        let value: Value = self.wire.exchange_fenced(&self.identity, discovery, context, deadline, authorize).await?;
        let facts = Facts::decode(&value)?;
        if facts.identity != self.identity || facts.request_dedupe {
            return Err(DeviceError::invalid_receipt());
        }
        facts.admission_clock.verify(&self.identity.runtime_instance_id, &probe, started)
            .ok_or_else(|| DeviceError::unconfirmed("ADMISSION_CLOCK_UNVERIFIABLE"))
    }

    /// A read may outlive the exec's admission sample. Refresh against the same
    /// verified Device and subject without touching the original exec request.
    pub(super) async fn exec_log<F: Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        scope: &Scope<'_>,
        id: &str,
        params: Value,
        observe_clock: &tokio::sync::Mutex<Option<Clock>>,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<Value, DeviceError> {
        let context = DispatchContext::Agent(scope);
        let mut refreshed = observe_clock.lock().await;
        if !refreshed.as_ref().unwrap_or(&self.clock).admissible() {
            *refreshed = Some(self.command_clock(context, id, None, &authorize).await?);
        }
        let clock = refreshed.as_ref().unwrap_or(&self.clock);
        let wire = request(context, &self.token, self.device_id(),
            Some((&self.identity.runtime_instance_id, clock)), id, "exec.log", params);
        self.wire.exchange_fenced(&self.identity, wire, context, None, || async {
            authorize().await?;
            if !clock.admissible() {
                return Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN"));
            }
            Ok(())
        }).await
    }

    pub(super) async fn agent_operation<T: DeserializeOwned, F: Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        scope: &Scope<'_>,
        id: &str,
        operation: &'static str,
        params: Value,
        deadline: Option<DispatchInstant>,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<T, DeviceError> {
        if !self.clock.admissible() {
            return Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN"));
        }
        let context = DispatchContext::Agent(scope);
        let request = request(
            context,
            &self.token,
            &self.identity.device_id,
            Some((&self.identity.runtime_instance_id, &self.clock)),
            id,
            operation,
            params,
        );
        self.wire.exchange_fenced(&self.identity, request, context, deadline, || async {
            authorize().await?;
            if !self.clock.admissible() {
                return Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN"));
            }
            Ok(())
        }).await
    }

    pub(super) fn os(&self) -> DeviceOs {
        self.os
    }

    pub(super) fn process_identity(&self) -> (&str, &str) {
        (&self.identity.device_id, &self.identity.runtime_instance_id)
    }

    pub(super) async fn observe_process(
        &self,
        admission: ProcessAdmission<'_>,
        id: &str,
        operation: &'static str,
        params: Value,
    ) -> Result<Value, DeviceError> {
        if !process_observation(operation) || !identifier(id) {
            return Err(DeviceError::before_send("INVALID_ARGUMENT"));
        }
        if !self.clock.admissible() {
            return Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN"));
        }
        let context = DispatchContext::Process(admission);
        let request = request(
            context,
            &self.token,
            &self.identity.device_id,
            Some((&self.identity.runtime_instance_id, &self.clock)),
            id,
            operation,
            params,
        );
        self.wire.exchange(&self.identity, request, context).await
    }

    pub(super) async fn session_process_call(
        &self,
        admission: ProcessAdmission<'_>,
        id: &str,
        operation: &'static str,
        params: Value,
        deadline: Option<DispatchInstant>,
    ) -> Result<Value, DeviceError> {
        if !self.clock.admissible() {
            return Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN"));
        }
        let context = DispatchContext::Process(admission);
        let request = request(
            context, &self.token, &self.identity.device_id,
            Some((&self.identity.runtime_instance_id, &self.clock)), id, operation, params,
        );
        self.wire.exchange_fenced(&self.identity, request, context, deadline, || async {
            if self.clock.admissible() { Ok(()) }
            else { Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN")) }
        }).await
    }

    pub(super) async fn product_call(
        &self,
        admission: ProductAdmission<'_>,
        id: &str,
        operation: &'static str,
        params: Map<String, Value>,
    ) -> Result<Value, DeviceError> {
        if !self.clock.admissible() {
            return Err(DeviceError::before_send("ADMISSION_TIME_UNCERTAIN"));
        }
        let context = DispatchContext::Product(admission);
        let (operation, params) = super::product::device_operation(operation, Value::Object(params));
        let request = request(
            context,
            &self.token,
            &self.identity.device_id,
            Some((&self.identity.runtime_instance_id, &self.clock)),
            id,
            operation,
            params,
        );
        self.wire.exchange(&self.identity, request, context).await
    }
}

impl Wire {
    async fn exchange<T: DeserializeOwned>(
        &self,
        identity: &Identity,
        request: Value,
        context: DispatchContext<'_>,
    ) -> Result<T, DeviceError> {
        let deadline = match context {
            DispatchContext::Mcp(admission) => Some(admission.send_by),
            _ => None,
        };
        self.exchange_fenced(identity, request, context, deadline, || std::future::ready(Ok(())))
            .await
    }

    async fn exchange_fenced<T: DeserializeOwned, F: Future<Output = Result<(), DeviceError>> + Send>(
        &self,
        identity: &Identity,
        request: Value,
        context: DispatchContext<'_>,
        deadline: Option<DispatchInstant>,
        authorize: impl Fn() -> F + Send + Sync,
    ) -> Result<T, DeviceError> {
        // A plain HTTP Device checks this authority once before the request.
        // The reverse transport keeps the same gate at its send head, after any
        // queue wait and immediately before the frame's first byte is written.
        let checked = context;
        let authorized = &authorize;
        let gated = move || -> PortFuture<'_, Result<(), DeviceError>> {
            Box::pin(async move {
                checked.check().await?;
                authorized().await?;
                Ok(())
            })
        };
        self.exchange_gated(identity, request, context, deadline, SendGate::Transport(Some(&gated)))
            .await
    }

    async fn exchange_gated<T: DeserializeOwned>(
        &self,
        identity: &Identity,
        mut request: Value,
        context: DispatchContext<'_>,
        deadline: Option<DispatchInstant>,
        admission: SendGate<'_>,
    ) -> Result<T, DeviceError> {
        let (gate, direct) = match admission {
            SendGate::Transport(gate) => (gate, None),
            SendGate::DirectRead(check) if matches!(self, Self::Http { .. }) => (None, Some(check)),
            SendGate::DirectRead(_) => return Err(DeviceError::before_send("DEVICE_UNSUPPORTED")),
        };
        let dispatch_current = || {
            if deadline.is_some_and(|deadline| DispatchInstant::now() >= deadline) {
                Err(DeviceError::before_send("REQUEST_EXPIRED"))
            } else {
                Ok(())
            }
        };
        dispatch_current()?;
        if matches!(self, Self::Reverse(_)) {
            request["authorization"]["transport"] = json!("ws");
        }
        let Some(fingerprint) = fingerprint(&request) else {
            if let Some(check) = direct { check.await?; }
            return Err(DeviceError::before_send("INVALID_ARGUMENT"));
        };
        let (request_id, operation) = request["request_id"]
            .as_str()
            .zip(request["operation"].as_str())
            .map(|(id, op)| (id.to_owned(), op.to_owned()))
            .ok_or(DeviceError::before_send("INVALID_ARGUMENT"))?;
        let reply: Response<T> = match self {
            Self::Http {
                endpoint,
                client,
                authorization,
            } => {
                let mut builder = client
                    .post(endpoint.clone())
                    .header(AUTHORIZATION, authorization.clone());
                let limit = match (&context, operation.as_str()) {
                    (DispatchContext::Agent(_), "asset.pack") => ASSET_PACK_REPLY_BYTES,
                    (DispatchContext::Product(_), "file.read") => 24 * 1024 * 1024,
                    // A CopyFile source or an Edit original arrives as one
                    // bounded read (DV-36); the ordinary receipt limit would
                    // refuse it as a protocol violation.
                    (DispatchContext::Agent(_) | DispatchContext::ApprovedAgent(_), "file.read") => {
                        FILE_READ_REPLY_BYTES
                    }
                    (DispatchContext::Product(_) | DispatchContext::Agent(_), "exec") => {
                        let millis = request["params"]["timeout_ms"]
                            .as_u64()
                            .unwrap_or(30_000)
                            .min(600_000);
                        builder = builder.timeout(Duration::from_millis(millis + 10_000));
                        8 * 1024 * 1024
                    }
                    (DispatchContext::Process(_), "process.log" | "process.wait") => {
                        builder = builder.timeout(Duration::from_secs(35));
                        MAX_RESPONSE
                    }
                    (DispatchContext::Process(_), "file.read") => {
                        (super::session_process::LOG_SNAPSHOT_BYTES as usize + 1).div_ceil(3) * 4 + 4096
                    }
                    (_, "mcp.open") => {
                        let params = &request["params"];
                        let seconds = params["initialize_timeout_s"]
                            .as_f64()
                            .unwrap_or_else(|| {
                                if params["transport"] == "http" {
                                    2.0 * params["timeout_s"].as_f64().unwrap_or_default()
                                } else {
                                    HTTP_TIMEOUT.as_secs_f64()
                                }
                            });
                        let wait = Duration::from_secs_f64(seconds.clamp(0.0, 600.0));
                        builder = builder.timeout(HTTP_TIMEOUT.max(wait + Duration::from_secs(10)));
                        MAX_RESPONSE
                    }
                    (_, "mcp.send") => {
                        let params = &request["params"];
                        if let Some(seconds) = params["timeout_s"].as_f64()
                            .filter(|seconds| *seconds > 0.0 && *seconds <= 300.0)
                        {
                            let wait = Duration::from_secs_f64(seconds) + Duration::from_secs(10);
                            builder = builder.timeout(HTTP_TIMEOUT.max(wait));
                        }
                        if params["message"]["method"] == "tools/call" {
                            MCP_TOOL_CALL_REPLY_BYTES
                        } else {
                            MAX_RESPONSE
                        }
                    }
                    _ => MAX_RESPONSE,
                };
                let builder = builder.json(&request);
                context.check().await?;
                dispatch_current()?;
                if let Some(check) = direct { check.await?; }
                if let Some(gate) = gate {
                    gate().await?;
                }
                dispatch_current()?;
                receive_bounded(builder, limit).await?
            }
            Self::Reverse(route) => {
                let Value::Object(body) = request else {
                    return Err(DeviceError::before_send("INVALID_ARGUMENT"));
                };
                context.check().await?;
                dispatch_current()?;
                route.exchange(body, deadline, gate).await?
            }
            Self::Local(device) => {
                // The Local binding carries the caller's own verified identity
                // on every frame, so the operation and params go across the
                // same private pipe the file and command operations use.
                let params = request["params"].clone();
                context.check().await?;
                dispatch_current()?;
                if let Some(gate) = gate {
                    gate().await?;
                }
                dispatch_current()?;
                let page = None;
                let receipt: Payload = device
                    .call_local(
                        &request_id,
                        match operation.as_str() {
                            "mcp.open" => "mcp.open",
                            "mcp.send" => "mcp.send",
                            "mcp.close_owner" => "mcp.close_owner",
                            // The binding's own capability probe answers the
                            // same way every other operation does: over the
                            // private pipe, with this caller's identity.
                            "capabilities" => "capabilities",
                            _ => return Err(DeviceError::before_send("DEVICE_UNSUPPORTED")),
                        },
                        params,
                        page,
                    )
                    .await?;
                // The Local reply is already the operation's own result: the
                // binding answered this request over its private pipe, so there
                // is no transport envelope to unwrap.
                return receipt.decode::<T>();
            }
        };
        validate_reply(identity, &request_id, &operation, &fingerprint, reply)
    }
}

fn client(pem: Option<&str>) -> Option<Client> {
    let mut builder = Client::builder()
        .use_rustls_tls()
        .http1_only()
        .no_proxy()
        .referer(false)
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .timeout(HTTP_TIMEOUT);
    if let Some(pem) = pem {
        if !certificates_only(pem) {
            return None;
        }
        let certificates = Certificate::from_pem_bundle(pem.as_bytes()).ok()?;
        if certificates.is_empty() {
            return None;
        }
        builder = builder.tls_built_in_root_certs(false);
        for certificate in certificates {
            builder = builder.add_root_certificate(certificate);
        }
    }
    builder.build().ok()
}

fn certificates_only(mut pem: &str) -> bool {
    const BEGIN: &str = "-----BEGIN CERTIFICATE-----";
    const END: &str = "-----END CERTIFICATE-----";
    if pem.len() > 65_536 || pem.trim().is_empty() {
        return false;
    }
    while !pem.trim().is_empty() {
        let Some(body) = pem.trim_start().strip_prefix(BEGIN).and_then(|rest| {
            rest.strip_prefix("\r\n")
                .or_else(|| rest.strip_prefix('\n'))
        }) else {
            return false;
        };
        let Some((body, rest)) = body.split_once(END) else {
            return false;
        };
        if !body.ends_with('\n')
            || !body.bytes().all(|byte| {
                byte.is_ascii_alphanumeric()
                    || matches!(byte, b'+' | b'/' | b'=')
                    || byte.is_ascii_whitespace()
            })
        {
            return false;
        }
        pem = rest;
    }
    true
}

pub(super) const DIRECTORY_NAMES: &[&str] = &[
    "home",
    "tmp",
    "desktop",
    "downloads",
    "documents",
    "pictures",
    "music",
    "movies",
];

fn valid_directories(
    directories: BTreeMap<String, String>,
    status: &BTreeMap<String, DirectoryStatus>,
    os: DeviceOs,
) -> Option<BTreeMap<String, String>> {
    if status.len() != DIRECTORY_NAMES.len()
        || !DIRECTORY_NAMES.iter().all(|name| {
            status.get(*name).is_some_and(|status| {
                (*status == DirectoryStatus::Available) == directories.contains_key(*name)
            })
        })
        || directories
            .keys()
            .any(|key| !DIRECTORY_NAMES.contains(&key.as_str()))
    {
        return None;
    }
    directories
        .into_iter()
        .map(|(key, path)| Some((key, os.absolute(&path)?)))
        .collect()
}

fn request(
    context: DispatchContext<'_>,
    token: &str,
    device: &str,
    instance: Option<(&str, &Clock)>,
    request_id: &str,
    operation: &'static str,
    params: Value,
) -> Value {
    let mut request = json!({
        "protocol_version": PROTOCOL,
        "device_id": device,
        "request_id": request_id,
        "operation": operation,
        "params": params,
        "authorization": {
            "stage": "device_dispatch",
            "transport": "http",
            "auth_context": context.auth_context(),
            "device_auth": { "scheme": "bearer", "credential": token },
        },
    });
    if let Some((instance_id, clock)) = instance {
        request["runtime_instance_id"] = json!(instance_id);
        request["admission_clock_id"] = json!(&clock.clock_id);
        request["admission_sample_id"] = json!(&clock.sample_id);
        request["admission_deadline_at"] = json!(&clock.deadline);
    }
    request
}

/// Check the operation-specific receipt after the transport has verified its envelope.
pub(super) fn verify_exec_yield(original: &str, value: Value) -> Result<Value, DeviceError> {
    let invalid = DeviceError::invalid_receipt;
    let fields = value.as_object().ok_or_else(invalid)?;
    if fields.get("original_request_id").and_then(Value::as_str) != Some(original)
        || fields.get("requested_reason").and_then(Value::as_str) != Some("inbox")
    {
        return Err(invalid());
    }
    match fields.get("status").and_then(Value::as_str) {
        Some("yield_requested" | "already_ended" | "not_found") if fields.len() == 3 => Ok(value),
        Some("already_backgrounded") if fields.len() == 5
            && fields.get("process_id").and_then(Value::as_str).is_some_and(identifier)
            && matches!(fields.get("effective_reason").and_then(Value::as_str), Some("budget" | "inbox")) => Ok(value),
        _ => Err(invalid()),
    }
}

fn validate_reply<T>(
    identity: &Identity,
    request_id: &str,
    operation: &str,
    fingerprint: &str,
    reply: Response<T>,
) -> Result<T, DeviceError> {
    if reply.device_id != identity.device_id
        || reply.runtime_instance_id != identity.runtime_instance_id
        || reply.request_id != request_id
        || reply.operation != operation
        || reply.request_fingerprint != fingerprint
        || reply.stream_id.is_some()
    {
        return Err(DeviceError::invalid_receipt());
    }
    let certainty = reply.result_certainty;
    let starts_command = matches!(operation, "exec" | "terminal.open");
    if reply.state == State::Completed {
        let requires_certainty = starts_command || matches!(operation, "file.write" | "asset.unpack" | "process.terminate")
            || process_observation(operation);
        let invalid_certainty =
            certainty.map_or(requires_certainty, |value| value != Certainty::Known);
        if reply.error.is_some() || invalid_certainty {
            return Err(DeviceError::invalid_receipt());
        }
        return reply.result.ok_or_else(DeviceError::invalid_receipt);
    }
    if reply.result.is_some() {
        return Err(DeviceError::invalid_receipt());
    }
    let terminal_error = matches!(reply.state, State::Failed | State::Rejected);
    let (code, detail) = match reply.error {
        Some(error) if error.detail.chars().count() <= 2048 => {
            (code(&error.code).ok_or_else(DeviceError::invalid_receipt)?, Some(error.detail))
        }
        None if !terminal_error => ("RESULT_UNKNOWN", None),
        _ => return Err(DeviceError::invalid_receipt()),
    };
    if starts_command {
        let valid = match reply.state {
            State::Rejected => matches!(certainty, None | Some(Certainty::NotExecuted)),
            State::Failed => matches!(certainty, None | Some(Certainty::NotExecuted | Certainty::Unknown)),
            State::Accepted | State::Running | State::Cancelled | State::Unknown => {
                matches!(certainty, None | Some(Certainty::Unknown))
            }
            State::Completed => unreachable!("handled above"),
        };
        if !valid || (certainty == Some(Certainty::NotExecuted) && code == "RESULT_UNKNOWN") {
            return Err(DeviceError::invalid_receipt());
        }
    }
    if operation == "asset.unpack" && terminal_error {
        return match (reply.state, certainty, code) {
            (State::Failed | State::Rejected, Some(Certainty::NotExecuted), code)
                if code != "RESULT_UNKNOWN" =>
            {
                Err(DeviceError::verified_failure(code, Certainty::NotExecuted))
            }
            (State::Failed, Some(Certainty::Unknown), code) => {
                Err(DeviceError::verified_failure(code, Certainty::Unknown))
            }
            _ => Err(DeviceError::unconfirmed("RESULT_UNKNOWN")),
        };
    }
    if terminal_error {
        Err(DeviceError::verified_failure(code, certainty.unwrap_or(Certainty::Unknown))
            .with_exec_refusal_detail(operation, detail))
    } else {
        Err(DeviceError::unconfirmed(code))
    }
}

fn tls_verification_failed(error: &reqwest::Error) -> bool {
    let mut source = error.source();
    while let Some(cause) = source {
        if matches!(
            cause.downcast_ref::<rustls::Error>(),
            Some(rustls::Error::InvalidCertificate(_) | rustls::Error::NoCertificatesPresented)
        ) {
            return true;
        }
        // Tokio Rustls stores its error directly inside io::Error. Calling
        // source() on that wrapper can skip the stored error itself.
        source = cause
            .downcast_ref::<io::Error>()
            .and_then(io::Error::get_ref)
            .map(|inner| inner as &(dyn Error + 'static))
            .or_else(|| cause.source());
    }
    false
}

async fn receive<T: DeserializeOwned>(request: RequestBuilder) -> Result<T, DeviceError> {
    receive_bounded(request, MAX_RESPONSE).await
}

async fn receive_bounded<T: DeserializeOwned>(
    request: RequestBuilder,
    limit: usize,
) -> Result<T, DeviceError> {
    #[cfg(feature = "database-contract-tests")]
    use {
        crate::bench_trace::device::await_io,
        anywhere_engine_runtime::model_http::HttpWaitKind,
    };

    let send = request.header(ACCEPT, "application/json").send();
    #[cfg(feature = "database-contract-tests")]
    let send = await_io(HttpWaitKind::ResponseHead, send);
    let mut response = send.await.map_err(|error| {
        if tls_verification_failed(&error) {
            // DV-39: HTTP bytes cannot be sent before server certificate verification.
            DeviceError::before_send("DEVICE_TLS_VERIFICATION_FAILED")
        } else if error.is_connect() || error.is_builder() {
            DeviceError::before_send("DEVICE_UNREACHABLE")
        } else {
            DeviceError::unconfirmed("DEVICE_UNREACHABLE")
        }
    })?;
    if !response.status().is_success() {
        return Err(DeviceError::unconfirmed("DEVICE_UNREACHABLE"));
    }
    let is_json = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';')
                .next()
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/json"))
        });
    if !is_json
        || response
            .content_length()
            .is_some_and(|size| size > limit as u64)
    {
        return Err(DeviceError::invalid_receipt());
    }
    let mut bytes = Vec::new();
    loop {
        let chunk = response.chunk();
        #[cfg(feature = "database-contract-tests")]
        let chunk = await_io(HttpWaitKind::ResponseBody, chunk);
        let Some(chunk) = chunk.await.map_err(|_| DeviceError::unconfirmed("DEVICE_UNREACHABLE"))? else {
            break;
        };
        if chunk.len() > limit - bytes.len() {
            return Err(DeviceError::invalid_receipt());
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| DeviceError::invalid_receipt())
}

/// DV-29. This adapter constructs only JCS null, booleans, strings, objects and
/// nonnegative safe integers. The numeric restriction means decimal integers
/// are exactly RFC 8785 ECMAScript number serialization for these requests.
pub(super) fn fingerprint(request: &Value) -> Option<String> {
    let mut projection = BTreeMap::new();
    for field in [
        "protocol_version",
        "device_id",
        "runtime_instance_id",
        "request_id",
        "operation",
        "params",
        "admission_clock_id",
        "admission_sample_id",
        "admission_deadline_at",
    ] {
        projection.insert(field, request[field].clone());
    }
    projection.insert(
        "auth_identity",
        auth_identity_projection(&request["authorization"]["auth_context"]),
    );
    let projection = json!(projection);
    if matches!(request["operation"].as_str(), Some("mcp.open" | "mcp.send")) {
        // MCP carries arbitrary JSON arguments and fractional timeouts.
        let bytes = serde_json_canonicalizer::to_vec(&projection).ok()?;
        return Some(format!("{:x}", Sha256::digest(bytes)));
    }
    let mut digest = Sha256::new();
    append_jcs(&projection, &mut digest)?;
    Some(format!("{:x}", digest.finalize()))
}

pub(super) fn auth_identity_projection(context: &Value) -> Value {
    json!({
        "kind": context["kind"],
        "product_id": context["product_id"],
        "session_id": context["session_id"],
        "agent_id": context["agent_id"],
        "authorization_context_id": context["authorization_context_id"],
    })
}

fn append_jcs(value: &Value, digest: &mut Sha256) -> Option<()> {
    match value {
        Value::Null => digest.update(b"null"),
        Value::Bool(true) => digest.update(b"true"),
        Value::Bool(false) => digest.update(b"false"),
        Value::String(text) => digest.update(serde_json::to_string(text).ok()?.as_bytes()),
        Value::Number(number) => digest.update(
            number
                .as_u64()
                .filter(|n| *n <= MAX_SAFE_INTEGER)?
                .to_string()
                .as_bytes(),
        ),
        Value::Object(fields) => {
            let mut fields: Vec<_> = fields.iter().collect();
            fields.sort_by(|(left, _), (right, _)| left.encode_utf16().cmp(right.encode_utf16()));
            digest.update(b"{");
            for (index, (name, value)) in fields.into_iter().enumerate() {
                if index != 0 {
                    digest.update(b",");
                }
                digest.update(serde_json::to_string(name).ok()?.as_bytes());
                digest.update(b":");
                append_jcs(value, digest)?;
            }
            digest.update(b"}");
        }
        Value::Array(values) => {
            digest.update(b"[");
            for (index, value) in values.iter().enumerate() {
                if index != 0 {
                    digest.update(b",");
                }
                append_jcs(value, digest)?;
            }
            digest.update(b"]");
        }
    }
    Some(())
}

pub(super) fn identifier(text: &str) -> bool {
    !text.is_empty()
        && text.chars().count() <= 256
        && !text.bytes().any(|byte| byte <= 0x1f || byte == 0x7f)
}

fn expected_id(text: &str) -> bool {
    (1..=128).contains(&text.len()) && text.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
}

fn process_observation(operation: &str) -> bool {
    matches!(operation, "process.status" | "process.log" | "process.wait")
}

pub(super) fn code(value: &str) -> Option<&'static str> {
    // Closed subset meaningful to these tools. Never echo opaque upstream diagnostics.
    [
        "INVALID_ARGUMENT",
        "DEVICE_PROTOCOL_TOO_OLD",
        "DEVICE_PROTOCOL_INCOMPATIBLE",
        "DEVICE_PROTOCOL_VIOLATION",
        "DEVICE_UNSUPPORTED",
        "DEVICE_UNREACHABLE",
        "DEVICE_UNAVAILABLE",
        "DEVICE_NOT_FOUND",
        "CREDENTIAL_INVALID",
        "CREDENTIAL_ROTATED",
        "PERMISSION_DENIED",
        "AUTHORIZATION_REVOKED",
        "PATH_NOT_FOUND",
        "PROCESS_NOT_FOUND",
        "PATH_EXISTS",
        "NOT_A_FILE",
        "NOT_A_DIRECTORY",
        "FILE_CONFLICT",
        "REQUEST_CONFLICT",
        "REQUEST_EXPIRED",
        "ADMISSION_TIME_UNCERTAIN",
        "ADMISSION_CLOCK_UNVERIFIABLE",
        "RESULT_UNKNOWN",
        "RUNTIME_INSTANCE_MISMATCH",
        "MCP_INSTANCE_NOT_FOUND",
        "MCP_INITIALIZE_FAILED",
        "MCP_START_FAILED",
        "MCP_LOCATION_FAILED",
        "MCP_UNREACHABLE",
        "MCP_INVALID_RESPONSE",
        "RESOURCE_EXHAUSTED",
        "PAYLOAD_TOO_LARGE",
        "CROSS_DEVICE_MOVE_UNSUPPORTED",
    ]
    .into_iter()
    .find(|code| *code == value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local_identity(instance: &str, device: &str) -> Identity {
        Identity {
            protocol_version: PROTOCOL,
            device_id: device.into(),
            runtime_instance_id: instance.into(),
        }
    }

    #[test]
    fn agent_request_fingerprint_excludes_authority_versions() {
        let principal = DevicePrincipal {
            product_id: "product-a".into(),
            product_auth_version: 1,
            product_key_version: 2,
        };
        let scope = Scope { principal: &principal, session_id: "session-a", agent_id: "agent-a" };
        let mut request = json!({
            "protocol_version": PROTOCOL,
            "device_id": "local-a",
            "runtime_instance_id": "runtime-a",
            "request_id": "request-a",
            "operation": "exec",
            "params": {"command":"printf ready", "root":"/workspace", "timeout_ms":1500},
            "admission_clock_id": "clock-a",
            "admission_sample_id": "sample-a",
            "admission_deadline_at": "2026-11-29T01:00:30Z",
            "authorization": {"auth_context": DispatchContext::Agent(&scope).auth_context()}
        });
        // Pinned for protocol 2; the projection covers `protocol_version`, so
        // a version bump moves every fingerprint (DV-29).
        let expected = Some("b53d01739e11096ea660e7ad6c15ca811b709c26fff10314ed4b9e78a755516d");
        assert_eq!(
            auth_identity_projection(&request["authorization"]["auth_context"]),
            json!({
                "kind":"agent_session", "product_id":"product-a", "session_id":"session-a",
                "agent_id":"agent-a", "authorization_context_id":null
            })
        );
        assert_eq!(fingerprint(&request).as_deref(), expected);
        request["authorization"]["auth_context"]["product_auth_version"] = json!("3");
        assert_eq!(fingerprint(&request).as_deref(), expected);
        request["authorization"]["auth_context"]["agent_id"] = json!("agent-b");
        assert_ne!(fingerprint(&request).as_deref(), expected);
    }

    // The stable-identity comparison only; the recovery behaviour itself (D-06)
    // is proven end to end by the dispatch_subagent approval-recovery test.
    #[test]
    fn a_rebuilt_local_runtime_is_the_same_device_by_its_stable_identity() {
        let approved = local_identity("nonce-at-approval", "engine-local-abc");
        // A restart rebuilds the runtime with a fresh nonce over the same profile.
        assert!(approved.same_local_device(PROTOCOL, "engine-local-abc"),
            "the runtime instance nonce must not take part in the comparison");
        // A different profile is a different Device: the approval must not carry over.
        assert!(!approved.same_local_device(PROTOCOL, "engine-local-other"));
        // Another protocol version is another Device, in either direction. A changed contract
        // raises the version (DV-26), so this one comparison also covers a changed contract.
        assert!(!approved.same_local_device(PROTOCOL + 1, "engine-local-abc"));
        if let Some(older) = PROTOCOL.checked_sub(1).filter(|version| *version > 0) {
            assert!(!approved.same_local_device(older, "engine-local-abc"));
        }
    }

    #[test]
    fn paired_terminal_errors_preserve_code_and_absent_certainty() {
        let identity = Identity {
            protocol_version: PROTOCOL,
            device_id: "fixture-device".into(),
            runtime_instance_id: "fixture-instance".into(),
        };
        let fingerprint = "a".repeat(64);
        let mut response = json!({
            "device_id": identity.device_id,
            "runtime_instance_id": identity.runtime_instance_id,
            "request_id": "fixture-request",
            "operation": "file.move",
            "request_fingerprint": fingerprint,
            "state": "failed",
            "error": {"code":"PATH_EXISTS", "detail":"The fixture entry already exists"},
        });
        let parse = |value| {
            let reply = serde_json::from_value::<Response<Value>>(value).unwrap();
            validate_reply(
                &identity,
                "fixture-request",
                "file.move",
                &fingerprint,
                reply,
            )
            .unwrap_err()
        };
        let paired = parse(response.clone());
        assert_eq!(paired.code, "PATH_EXISTS");
        assert_eq!(paired.dispatch_stage, DispatchStage::Sent);
        assert_eq!(paired.result_certainty, Certainty::Unknown);
        assert!(paired.receipt_verified);

        response["request_fingerprint"] = json!("c".repeat(64));
        let unpaired = parse(response);
        assert_eq!(unpaired, DeviceError::invalid_receipt());
        assert!(!unpaired.receipt_verified);
    }

    // EX-04: an omitted failure declaration stays unknown.
    // @scenario command-receipt-certainty@d87656115e0ecd4d
    #[test]
    fn exec_terminal_errors_take_their_certainty_only_from_the_verified_receipt() {
        let identity = Identity {
            protocol_version: PROTOCOL,
            device_id: "fixture-device".into(),
            runtime_instance_id: "fixture-instance".into(),
        };
        let fingerprint = "a".repeat(64);
        let response = json!({
            "device_id": identity.device_id,
            "runtime_instance_id": identity.runtime_instance_id,
            "request_id": "fixture-request",
            "operation": "exec",
            "request_fingerprint": fingerprint,
            "state": "rejected",
            "error": {"code":"PERMISSION_DENIED","detail":"Explicit write boundaries are required"},
        });
        let parse = |value: Value| {
            let reply = serde_json::from_value::<Response<Value>>(value).unwrap();
            validate_reply(&identity, "fixture-request", "exec", &fingerprint, reply).unwrap_err()
        };

        // A Node Device after the producer fix: a refusal raised before any spawn says so.
        let mut fixed = response.clone();
        fixed["result_certainty"] = json!("not_executed");
        let declared = parse(fixed);
        assert_eq!(declared.code, "PERMISSION_DENIED");
        assert_eq!(declared.dispatch_stage, DispatchStage::Sent);
        assert_eq!(declared.result_certainty, Certainty::NotExecuted);
        assert!(declared.receipt_verified);
        assert!(!declared.uncertain(), "a declared refusal ends as a known failure");
        assert_eq!(declared.detail.as_deref(), Some("Explicit write boundaries are required"));

        // An older Node Device omits the field. It stays unknown: never promoted, never retried.
        let absent = parse(response.clone());
        assert_eq!(absent.result_certainty, Certainty::Unknown);
        assert!(absent.uncertain());
        assert_eq!(absent.detail, None);
        assert!(absent.receipt_verified, "the receipt is authentic; its outcome is not declared");

        // A failure after the spawn frontier is unknown even when the producer states it.
        let mut after_spawn = response.clone();
        after_spawn["state"] = json!("failed");
        after_spawn["error"] = json!({"code":"DEVICE_UNAVAILABLE","detail":"Process owner closed"});
        after_spawn["result_certainty"] = json!("unknown");
        assert!(parse(after_spawn).uncertain());

        // An unpaired receipt is untrusted whatever it declares: `not_executed` cannot ride a
        // receipt that does not match the request, device or runtime.
        for (field, value) in [
            ("request_id", json!("other-request")),
            ("request_fingerprint", json!("c".repeat(64))),
            ("runtime_instance_id", json!("other-runtime")),
            ("device_id", json!("other-device")),
            ("operation", json!("file.write")),
        ] {
            let mut unpaired = response.clone();
            unpaired["result_certainty"] = json!("not_executed");
            unpaired[field] = value;
            let error = parse(unpaired);
            assert_eq!(error, DeviceError::invalid_receipt(), "{field}");
            assert!(error.uncertain(), "{field}: an unpaired refusal must not become a known failure");
        }

        // A declared refusal still has to carry a code from the closed set.
        let mut opaque = response.clone();
        opaque["result_certainty"] = json!("not_executed");
        opaque["error"]["code"] = json!("UPSTREAM_DIAGNOSTIC_X");
        assert_eq!(parse(opaque), DeviceError::invalid_receipt());

        for (state, certainty, code) in [
            ("rejected", "known", "PERMISSION_DENIED"),
            ("rejected", "unknown", "PERMISSION_DENIED"),
            ("failed", "known", "DEVICE_UNAVAILABLE"),
            ("failed", "not_executed", "RESULT_UNKNOWN"),
        ] {
            let mut contradictory = response.clone();
            contradictory["state"] = json!(state);
            contradictory["result_certainty"] = json!(certainty);
            contradictory["error"]["code"] = json!(code);
            assert_eq!(parse(contradictory), DeviceError::invalid_receipt());
        }
    }
}

#[cfg(test)]
mod yield_tests;

#[cfg(test)]
mod copy_clock_tests;
